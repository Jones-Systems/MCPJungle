//go:build linux || darwin

package cmd

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/mcpjungle/mcpjungle/internal/db"
)

func TestRegistrationGuardSameDatabaseInode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.db")
	first, err := acquireRegistrationGuard("", path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.close()
	if err = first.verify(path); err != nil {
		t.Fatal(err)
	}
	for _, alias := range []string{path, filepath.Join(filepath.Dir(path), "alias.db"), filepath.Join(filepath.Dir(path), "hard.db")} {
		if alias != path {
			if filepath.Base(alias) == "hard.db" {
				err = os.Link(path, alias)
			} else {
				err = os.Symlink(path, alias)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		second, err := acquireRegistrationGuard("", alias)
		if err == nil {
			_ = second.close()
			t.Fatal("second lifetime writer acquired same database")
		}
	}
	if err = first.close(); err != nil {
		t.Fatal(err)
	}
	replacement, err := acquireRegistrationGuard("", path)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.close()
	if pg, err := acquireRegistrationGuard("postgres://fixture", path); err != nil || pg != nil {
		t.Fatal("Postgres advertised supported guard")
	}
}

func TestRegistrationGuardDoesNotClaimDurabilityForMemoryOrURI(t *testing.T) {
	for _, path := range []string{":memory:", "file:gateway.db?mode=memory", "gateway.db?mode=memory"} {
		guard, err := acquireRegistrationGuard("", path)
		if err != nil || guard != nil {
			t.Fatalf("unsupported path acquired durable guard: %q", path)
		}
	}
}

func TestRegistrationGuardDiskURIAliases(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	filename := filepath.Join(root, "gateway +#?%.db")
	absURI := url.URL{Scheme: "file", Path: filename}
	firstURI := "file:gateway%20+%23%3F%25.db?mode=rwc&_pragma=foreign_keys(1)"
	guard, err := acquireRegistrationGuard("", firstURI)
	if err != nil || guard == nil {
		t.Fatalf("relative disk URI did not acquire a guard: %v", err)
	}
	defer guard.close()
	conn, err := db.NewDBConnection("", firstURI)
	if err != nil {
		t.Fatal(err)
	}
	sql, err := conn.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sql.Close()
	var actual struct{ File string }
	if err = conn.Raw("PRAGMA database_list").Scan(&actual).Error; err != nil {
		t.Fatal(err)
	}
	if err = guard.verify(actual.File); err != nil {
		t.Fatalf("SQLite opened a different inode: %v", err)
	}
	var foreignKeys int
	if err = conn.Raw("PRAGMA foreign_keys").Scan(&foreignKeys).Error; err != nil || foreignKeys != 1 {
		t.Fatalf("SQLite URI pragma was lost: foreign_keys=%d, %v", foreignKeys, err)
	}
	if err = os.Link(filename, filepath.Join(root, "hard.db")); err != nil {
		t.Fatal(err)
	}
	for _, alias := range []string{absURI.String() + "?mode=rw#ignored", "file://localhost" + absURI.EscapedPath(), "hard.db?_pragma=foreign_keys(1)"} {
		second, err := acquireRegistrationGuard("", alias)
		if second != nil {
			_ = second.close()
		}
		if err == nil {
			t.Fatalf("second writer was allowed for %q", alias)
		}
	}
}

func TestRegistrationGuardVerifiesOpenedDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.db")
	guard, err := acquireRegistrationGuard("", path)
	if err != nil || guard == nil {
		t.Fatalf("guard: %v", err)
	}
	defer guard.close()
	if err = os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	uri := url.URL{Scheme: "file", Path: path}
	conn, err := db.NewDBConnection("", uri.String()+"?mode=rwc")
	if err != nil {
		t.Fatal(err)
	}
	sql, err := conn.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sql.Close()
	if err = verifyRegistrationDatabase(guard, conn); err == nil {
		t.Fatal("SQLite opened a replacement file without its writer guard")
	}
}
