//go:build linux || darwin

package db

import (
	"fmt"
	"os"
	"sync"
	"syscall"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

const sqliteInspectionOption = "mcpjungle_open_token"

var sqliteInspections sync.Map // temporary URI token -> *sqliteNativeConnection

type sqliteNativeConnection struct {
	tls    *libc.TLS
	handle uintptr
}

// SQLite's auto-extension hook supplies the native connection without depending on
// private Go driver fields. Register it before any concurrent opens can start.
var sqliteInspectionError = registerSQLiteInspection()

func registerSQLiteInspection() error {
	tls := libc.NewTLS()
	defer tls.Close()
	// Use the callback representation expected by the translated SQLite library.
	entry := struct {
		fn func(*libc.TLS, uintptr, uintptr, uintptr) int32
	}{captureSQLiteConnection}
	if code := sqlite3.Xsqlite3_auto_extension(tls, *(*uintptr)(unsafe.Pointer(&entry))); code != sqlite3.SQLITE_OK {
		return fmt.Errorf("register SQLite connection inspection: SQLite code %d", code)
	}
	return nil
}

func captureSQLiteConnection(tls *libc.TLS, handle, _, _ uintptr) int32 {
	const option = sqliteInspectionOption + "\x00"
	name := sqlite3.Xsqlite3_db_filename(tls, handle, 0)
	token := sqlite3.Xsqlite3_uri_parameter(tls, name, uintptr(unsafe.Pointer(unsafe.StringData(option))))
	if token != 0 {
		if target, ok := sqliteInspections.LoadAndDelete(libc.GoString(token)); ok {
			*target.(*sqliteNativeConnection) = sqliteNativeConnection{tls: tls, handle: handle}
		}
	}
	return sqlite3.SQLITE_OK
}

func (c sqliteNativeConnection) filename() string {
	return libc.GoString(sqlite3.Xsqlite3_db_filename(c.tls, c.handle, 0))
}

func (c sqliteNativeConnection) mainFileControl(op int32) uintptr {
	const size = int(unsafe.Sizeof(uintptr(0)))
	result := c.tls.Alloc(size)
	defer c.tls.Free(size)
	if sqlite3.Xsqlite3_file_control(c.tls, c.handle, 0, op, result) != sqlite3.SQLITE_OK {
		return 0
	}
	return libc.AtomicLoadPUintptr(result)
}

func (c sqliteNativeConnection) verifyMain(heldFile *os.File) error {
	const unixVFSName = "unix\x00"
	const openOffset = unsafe.Offsetof(sqlite3.Sqlite3_vfs{}.FxOpen)
	vfs := c.mainFileControl(sqlite3.SQLITE_FCNTL_VFS_POINTER)
	unixVFS := sqlite3.Xsqlite3_vfs_find(c.tls, uintptr(unsafe.Pointer(unsafe.StringData(unixVFSName))))
	// Only the built-in Unix open implementation supplies the UnixFile layout.
	if vfs == 0 || unixVFS == 0 || libc.AtomicLoadPUintptr(vfs+openOffset) != libc.AtomicLoadPUintptr(unixVFS+openOffset) {
		return fmt.Errorf("cannot inspect the registration database file on this SQLite VFS")
	}
	main := c.mainFileControl(sqlite3.SQLITE_FCNTL_FILE_POINTER)
	if main == 0 || libc.AtomicLoadPUintptr(main) == 0 {
		return fmt.Errorf("SQLite main database has no open file")
	}
	fd := int(libc.AtomicLoadPInt32(main + unsafe.Offsetof(sqlite3.UnixFile{}.Fh)))
	var opened syscall.Stat_t
	// Stat SQLite's own descriptor. Opening and closing another descriptor for the inode may release SQLite's POSIX locks.
	if err := syscall.Fstat(fd, &opened); err != nil {
		return fmt.Errorf("stat opened registration database: %w", err)
	}
	held, err := heldFile.Stat()
	if err != nil {
		return err
	}
	locked := held.Sys().(*syscall.Stat_t)
	if opened.Dev != locked.Dev || opened.Ino != locked.Ino {
		return fmt.Errorf("registration database identity changed")
	}
	if sqlite3.Xsqlite3_db_readonly(c.tls, c.handle, 0) != 0 {
		return fmt.Errorf("registration database is read-only (SQLite main database)")
	}
	return nil
}
