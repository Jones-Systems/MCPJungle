package db

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRegistrationStorageMemoryModeHasNoDiskFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.db")
	for _, source := range []string{":memory:", "file::memory:?cache=shared", path + "?mode=memory", "file:" + path + "?mode=m%65mory"} {
		conn, err := NewDBConnection("", source)
		if err != nil {
			t.Fatal(err)
		}
		sql, err := conn.DB()
		if err != nil {
			t.Fatal(err)
		}
		defer sql.Close()
		filename, err := SQLiteMainFile(conn)
		if err != nil || filename != "" {
			t.Fatalf("%q opened a disk database: %q, %v", source, filename, err)
		}
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("memory mode created a database file: %v", err)
	}
}

func TestRegistrationStorageDurablePragmas(t *testing.T) {
	conn, err := NewDBConnection("", filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	sql, err := conn.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sql.Close()
	var journal string
	if err = conn.Raw("PRAGMA journal_mode").Scan(&journal).Error; err != nil {
		t.Fatal(err)
	}
	var synchronous int
	if err = conn.Raw("PRAGMA synchronous").Scan(&synchronous).Error; err != nil {
		t.Fatal(err)
	}
	var busy int
	if err = conn.Raw("PRAGMA busy_timeout").Scan(&busy).Error; err != nil {
		t.Fatal(err)
	}
	if journal != "wal" || synchronous != 2 || busy != 5000 {
		t.Fatalf("storage durability journal=%s synchronous=%d busy=%d", journal, synchronous, busy)
	}
}
