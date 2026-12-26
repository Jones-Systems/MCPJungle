// Package db provides database functionality for the MCPJungle application.
package db

import (
	"fmt"
	"log"
	"os"

	"github.com/glebarez/sqlite"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TODO: Turn this into a singleton class.
// Only one database connection should be created and used throughout the application.

const (
	dbFilename           = "mcpjungle.db"
	deprecatedDBFilename = "mcp.db"
)

// getSQLiteDBPath determines which SQLite database file to use.
// It prioritizes the new mcpjungle.db file, but falls back to the old mcp.db file for backward compatibility.
func getSQLiteDBPath() string {
	// Check if the new database file exists
	if _, err := os.Stat(dbFilename); err == nil {
		return dbFilename
	}

	// Check if the old database file exists (backward compatibility)
	if _, err := os.Stat(deprecatedDBFilename); err == nil {
		log.Printf("[db] WARNING: Using deprecated database file '%s'. Please consider renaming it to '%s' for future compatibility.", deprecatedDBFilename, dbFilename)
		return deprecatedDBFilename
	}

	// Neither exists, use the new file name
	return dbFilename
}

// resolveSQLiteDBPath determines the SQLite database path to use based on the provided configuration.
// If a configured path is provided, it uses that. Otherwise, it falls back to the default filename in the current directory.
func resolveSQLiteDBPath(configuredPath string) string {
	if configuredPath != "" {
		return configuredPath
	}
	return getSQLiteDBPath()
}

// ResolveSQLiteDBPath selects the configured SQLite path or the default filename.
func ResolveSQLiteDBPath(configuredPath string) string { return resolveSQLiteDBPath(configuredPath) }

// NewDBConnection creates a new database connection based on the provided DSN.
// If the DSN is empty, it falls back to an embedded SQLite database.
// For backward compatibility, it will use an existing "mcp.db" file if present,
// otherwise it creates/uses "mcpjungle.db".
func NewDBConnection(dsn string, sqliteDBPath string) (*gorm.DB, error) {
	var dialector gorm.Dialector
	if dsn == "" {
		source, err := parseSQLiteSource(sqliteDBPath)
		if err != nil {
			return nil, err
		}
		// Match the writer guard's creation mode without changing existing
		// databases or creating a file for memory or existing-only DSNs.
		mode := source.options.Get("mode")
		if !source.inMemory() && (mode == "" || mode == "rwc") && source.requireWritable() == nil {
			f, err := os.OpenFile(source.filename, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
			if err == nil {
				if err := f.Close(); err != nil {
					return nil, err
				}
			} else if !os.IsExist(err) {
				return nil, fmt.Errorf("create SQLite database: %w", err)
			}
		}
		source.options["_pragma"] = source.pragmas()
		log.Printf("[db] Using sqlite database at %s", source.filename)
		dialector = sqlite.Open(source.dsn())
	} else {
		log.Printf("[db] Using postgres database")
		dialector = postgres.Open(dsn)
	}

	return openDB(dialector)
}

func openDB(dialector gorm.Dialector) (*gorm.DB, error) {
	c := &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	}
	db, err := gorm.Open(dialector, c)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}
	return db, nil
}
