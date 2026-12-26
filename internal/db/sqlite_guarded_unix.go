//go:build linux || darwin

package db

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"syscall"

	gosqlite "github.com/glebarez/go-sqlite"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// NewGuardedSQLiteConnection opens the existing file held by the lifetime writer guard.
func NewGuardedSQLiteConnection(configuredPath string, heldFile *os.File, verifyPath func(string) error) (*gorm.DB, error) {
	source, err := parseSQLiteSource(configuredPath)
	if err != nil {
		return nil, err
	}
	if err := source.requireWritable(); err != nil {
		return nil, err
	}
	if source.inMemory() || heldFile == nil || verifyPath == nil {
		return nil, fmt.Errorf("registration writer guard requires an on-disk SQLite database")
	}
	if sqliteInspectionError != nil {
		return nil, sqliteInspectionError
	}
	filename, err := filepath.EvalSymlinks(source.filename)
	if err != nil {
		return nil, fmt.Errorf("resolve guarded SQLite database: %w", err)
	}
	source.filename = filename
	pragmas := source.pragmas()
	source.options.Del("_pragma")
	source.options.Del(sqliteInspectionOption)
	// The guard already opened the file. Reconnects must not create it or reuse another connection's pager.
	source.options.Set("mode", "rw")
	source.options.Set("cache", "private")
	pool := sql.OpenDB(&guardedSQLiteConnector{
		filename: filename, dsn: source.dsn(), pragmas: pragmas, heldFile: heldFile, verifyPath: verifyPath,
	})
	pool.SetMaxOpenConns(1)
	pool.SetMaxIdleConns(1)
	log.Printf("[db] Using sqlite database at %s", filename)
	conn, err := openDB(&sqlite.Dialector{Conn: pool})
	if err != nil {
		_ = pool.Close()
		return nil, err
	}
	return conn, nil
}

type guardedSQLiteConnector struct {
	filename   string
	dsn        string
	pragmas    []string
	heldFile   *os.File
	verifyPath func(string) error
}

func (c *guardedSQLiteConnector) Driver() driver.Driver { return &gosqlite.Driver{} }

func (c *guardedSQLiteConnector) verifyFile(filename string) error {
	if err := c.verifyPath(filename); err != nil {
		return err
	}
	info, err := c.heldFile.Stat()
	if err != nil {
		return fmt.Errorf("stat guarded SQLite database: %w", err)
	}
	// SQLite finds its WAL by pathname, even when two hard links share the writer lock.
	if info.Sys().(*syscall.Stat_t).Nlink > 1 {
		return fmt.Errorf("registration database has multiple hard links (SQLite WAL requires a single pathname)")
	}
	return nil
}

// Preserve the pinned driver's context-aware methods on database/sql's normal paths.
type sqliteDriverConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
}

type guardedSQLiteConn struct {
	sqliteDriverConn
	connector *guardedSQLiteConnector
	native    sqliteNativeConnection
}

func (c *guardedSQLiteConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// database/sql can discard a connection after a canceled transaction even without a lifetime limit.
	if err := c.verifyFile(c.filename); err != nil {
		return nil, err
	}
	token := rand.Text()
	var native sqliteNativeConnection
	sqliteInspections.Store(token, &native)
	defer sqliteInspections.Delete(token)
	// The driver applies only its built-in busy timeout during this open.
	raw, err := c.Driver().Open(c.dsn + "&" + sqliteInspectionOption + "=" + token)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = raw.Close()
		}
	}()
	conn, ok := raw.(sqliteDriverConn)
	if !ok || native.handle == 0 {
		return nil, fmt.Errorf("cannot inspect the opened registration database")
	}
	guarded := &guardedSQLiteConn{sqliteDriverConn: conn, connector: c, native: native}
	if err := guarded.verifyWriter(ctx); err != nil {
		return nil, err
	}
	for _, pragma := range c.pragmas {
		if _, err := conn.ExecContext(ctx, "PRAGMA "+pragma, nil); err != nil {
			return nil, fmt.Errorf("configure guarded SQLite database: %w", err)
		}
	}
	journal, err := guarded.pragma(ctx, "main.journal_mode")
	if err != nil {
		return nil, err
	}
	if journal != "wal" {
		return nil, fmt.Errorf("registration database requires SQLite WAL mode")
	}
	if err := guarded.verifyWriter(ctx); err != nil {
		return nil, err
	}
	keep = true
	return guarded, nil
}

func (c *guardedSQLiteConn) pragma(ctx context.Context, name string) (driver.Value, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := c.QueryContext(ctx, "PRAGMA "+name, nil)
	if err != nil {
		return nil, fmt.Errorf("read SQLite %s: %w", name, err)
	}
	defer rows.Close()
	var value [1]driver.Value
	if err := rows.Next(value[:]); err != nil {
		return nil, fmt.Errorf("read SQLite %s: %w", name, err)
	}
	return value[0], nil
}

func (c *guardedSQLiteConn) verifyWriter(ctx context.Context) error {
	if err := c.connector.verifyFile(c.native.filename()); err != nil {
		return err
	}
	if err := c.native.verifyMain(c.connector.heldFile); err != nil {
		return err
	}
	queryOnly, err := c.pragma(ctx, "query_only")
	if err != nil {
		return err
	}
	if queryOnly != int64(0) {
		return fmt.Errorf("registration database is read-only (SQLite query_only)")
	}
	return nil
}

// VerifyGuardedSQLiteConnection checks the exact physical connection borrowed from the writer pool.
func VerifyGuardedSQLiteConnection(db *gorm.DB, heldFile *os.File) error {
	pool, err := db.DB()
	if err != nil {
		return err
	}
	ctx := db.Statement.Context
	conn, err := pool.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return conn.Raw(func(raw any) error {
		guarded, ok := raw.(*guardedSQLiteConn)
		if !ok || guarded.connector.heldFile != heldFile {
			return fmt.Errorf("registration database connection does not hold its writer guard")
		}
		return guarded.verifyWriter(ctx)
	})
}
