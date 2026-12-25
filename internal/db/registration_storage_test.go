package db

import (
	"path/filepath"
	"testing"
	"time"
)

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

// Retirement reads a server's rows and then deletes them in one transaction, while other requests write.
func TestRegistrationStorageReadThenWriteTransactionWaitsForOtherWriter(t *testing.T) {
	conn, err := NewDBConnection("", filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer Close(conn)
	if err = conn.Exec("CREATE TABLE fixture (id INTEGER PRIMARY KEY, writer TEXT)").Error; err != nil {
		t.Fatal(err)
	}
	tx := conn.Begin()
	var count int
	if err = tx.Raw("SELECT COUNT(*) FROM fixture").Scan(&count).Error; err != nil {
		t.Fatal(err)
	}
	other := make(chan error, 1)
	go func() { other <- conn.Exec("INSERT INTO fixture (writer) VALUES ('other')").Error }()
	// The other writer must queue behind the open transaction instead of committing in the middle of it.
	select {
	case err = <-other:
		t.Errorf("another writer committed inside the transaction: %v", err)
		other <- err
	case <-time.After(200 * time.Millisecond):
	}
	if err = tx.Exec("INSERT INTO fixture (writer) VALUES ('transaction')").Error; err != nil {
		tx.Rollback()
		t.Fatalf("write after read failed despite busy_timeout: %v", err)
	}
	if err = tx.Commit().Error; err != nil {
		t.Fatal(err)
	}
	if err = <-other; err != nil {
		t.Fatalf("queued writer failed: %v", err)
	}
}
