package cmd

import (
	"context"
	"fmt"

	"github.com/mcpjungle/mcpjungle/internal/db"
	"gorm.io/gorm"
)

func openRegistrationDatabase(dsn, path string, guard *registrationGuard) (*gorm.DB, error) {
	if guard == nil {
		return db.NewDBConnection(dsn, path)
	}
	return db.NewGuardedSQLiteConnection(path, guard.verify)
}

func registrationDatabaseVerifier(guard *registrationGuard, conn *gorm.DB) func(context.Context) error {
	if guard == nil {
		return nil
	}
	return func(ctx context.Context) error {
		return verifyRegistrationDatabase(guard, conn.WithContext(ctx))
	}
}

func verifyRegistrationDatabase(guard *registrationGuard, conn *gorm.DB) error {
	if guard == nil {
		return nil
	}
	filename, err := db.SQLiteMainFile(conn)
	if err != nil {
		return fmt.Errorf("identify the opened registration database: %w", err)
	}
	if filename == "" {
		return fmt.Errorf("registration writer guard requires an on-disk SQLite database")
	}
	if err := guard.verify(filename); err != nil {
		return err
	}
	var queryOnly int
	if err := conn.Raw("PRAGMA query_only").Scan(&queryOnly).Error; err != nil {
		return fmt.Errorf("check registration database write mode: %w", err)
	}
	if queryOnly != 0 {
		return fmt.Errorf("registration database is read-only (SQLite query_only)")
	}
	return nil
}
