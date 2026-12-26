package cmd

import (
	"context"
	"os"

	"github.com/mcpjungle/mcpjungle/internal/db"
	"gorm.io/gorm"
)

type registrationGuard struct{ file *os.File }

func openRegistrationDatabase(dsn, path string, guard *registrationGuard) (*gorm.DB, error) {
	if guard == nil {
		return db.NewDBConnection(dsn, path)
	}
	return db.NewGuardedSQLiteConnection(path, guard.file, guard.verify)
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
	return db.VerifyGuardedSQLiteConnection(conn, guard.file)
}
