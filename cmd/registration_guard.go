package cmd

import (
	"fmt"

	"github.com/mcpjungle/mcpjungle/internal/db"
	"gorm.io/gorm"
)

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
	return guard.verify(filename)
}
