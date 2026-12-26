package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	gosqlite "github.com/glebarez/go-sqlite"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

type sqliteSource struct {
	filename string
	options  url.Values
	uri      bool
}

func parseSQLiteSource(configuredPath string) (sqliteSource, error) {
	path, uri := strings.CutPrefix(resolveSQLiteDBPath(configuredPath), "file:")
	if uri {
		path, _, _ = strings.Cut(path, "#")
	}
	// The Go driver also accepts a query suffix on plain filenames.
	filename, query, _ := strings.Cut(path, "?")
	if uri {
		if authorityPath, ok := strings.CutPrefix(filename, "//"); ok {
			authority, _, hasPath := strings.Cut(authorityPath, "/")
			if (authority != "" && authority != "localhost") || !hasPath {
				return sqliteSource{}, fmt.Errorf("invalid SQLite file URI authority or path")
			}
			filename = authorityPath[len(authority):]
		}
		var err error
		filename, err = url.PathUnescape(filename)
		if err != nil {
			return sqliteSource{}, fmt.Errorf("invalid SQLite file URI path: %w", err)
		}
		if drivePath, ok := strings.CutPrefix(filename, "/"); ok && filepath.VolumeName(drivePath) != "" {
			filename = drivePath
		}
	}
	if filename == "" || strings.ContainsRune(filename, 0) {
		return sqliteSource{}, fmt.Errorf("SQLite filename is empty or contains a NUL byte")
	}
	if strings.ContainsRune(query, 0) || strings.Contains(query, "%00") {
		return sqliteSource{}, fmt.Errorf("SQLite connection options contain a NUL byte")
	}
	options, err := url.ParseQuery(query)
	if err != nil {
		return sqliteSource{}, fmt.Errorf("invalid SQLite connection options: %w", err)
	}
	if len(options["mode"]) > 1 {
		return sqliteSource{}, fmt.Errorf("SQLite connection has multiple mode options")
	}
	if options.Has("mode") {
		switch options.Get("mode") {
		case "ro", "rw", "rwc", "memory":
		default:
			return sqliteSource{}, fmt.Errorf("invalid SQLite connection mode")
		}
	}
	source := sqliteSource{filename: filename, options: options, uri: uri || options.Has("mode")}
	if !source.inMemory() && !filepath.IsAbs(filename) {
		if os.PathSeparator == '\\' {
			source.filename, err = filepath.Abs(filename)
		} else {
			// Preserve path components so '..' is resolved after any preceding symlink.
			var cwd string
			cwd, err = os.Getwd()
			source.filename = cwd + "/" + filename
		}
	}
	return source, err
}

func (s sqliteSource) inMemory() bool {
	return s.filename == ":memory:" || s.options.Get("mode") == "memory"
}

func (s sqliteSource) dsn() string {
	filename := s.filename
	if s.uri || !s.inMemory() {
		path := filepath.ToSlash(filename)
		if filepath.VolumeName(filename) != "" && !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		u := url.URL{Path: path}
		prefix := "file:"
		if strings.HasPrefix(path, "/") {
			prefix = "file://"
		}
		filename = prefix + u.EscapedPath()
	}
	for _, pragma := range []string{"busy_timeout(5000)", "journal_mode(WAL)", "synchronous(FULL)"} {
		s.options.Add("_pragma", pragma)
	}
	return filename + "?" + s.options.Encode()
}

func (s sqliteSource) requireWritable() error {
	if s.options.Get("mode") == "ro" {
		return fmt.Errorf("registration database is read-only (SQLite mode=ro)")
	}
	for _, value := range s.options["immutable"] {
		switch strings.ToLower(value) {
		case "", "0", "no", "false", "off":
			continue
		}
		return fmt.Errorf("registration database is read-only (SQLite immutable option)")
	}
	return nil
}

// SQLiteDatabaseFile returns the path the writer guard must lock, or an empty path for memory databases.
func SQLiteDatabaseFile(configuredPath string) (path string, create bool, err error) {
	source, err := parseSQLiteSource(configuredPath)
	if err != nil {
		return "", false, err
	}
	if err := source.requireWritable(); err != nil || source.inMemory() {
		return "", false, err
	}
	mode := source.options.Get("mode")
	return source.filename, mode == "" || mode == "rwc", nil
}

// NewGuardedSQLiteConnection opens the existing file held by the lifetime writer guard.
func NewGuardedSQLiteConnection(configuredPath string, verifyFile func(string) error) (*gorm.DB, error) {
	source, err := parseSQLiteSource(configuredPath)
	if err != nil {
		return nil, err
	}
	if err := source.requireWritable(); err != nil {
		return nil, err
	}
	if source.inMemory() || verifyFile == nil {
		return nil, fmt.Errorf("registration writer guard requires an on-disk SQLite database")
	}
	filename, err := filepath.EvalSymlinks(source.filename)
	if err != nil {
		return nil, fmt.Errorf("resolve guarded SQLite database: %w", err)
	}
	source.filename = filename
	// The guard already opened the file. A later connection must never recreate it.
	source.options.Set("mode", "rw")
	pool := sql.OpenDB(&guardedSQLiteConnector{filename: filename, dsn: source.dsn(), verifyFile: verifyFile})
	pool.SetMaxOpenConns(1)
	pool.SetMaxIdleConns(1)
	pool.SetConnMaxIdleTime(0)
	pool.SetConnMaxLifetime(0)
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
	verifyFile func(string) error
}

func (c *guardedSQLiteConnector) Driver() driver.Driver { return &gosqlite.Driver{} }

func (c *guardedSQLiteConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// database/sql can discard a connection after a canceled transaction even without a lifetime limit.
	if err := c.verifyFile(c.filename); err != nil {
		return nil, err
	}
	conn, err := c.Driver().Open(c.dsn)
	if err != nil {
		return nil, err
	}
	if err := c.verifyFile(c.filename); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// SQLiteMainFile reports the main filename from the open connection. SQLite leaves it empty for memory databases.
func SQLiteMainFile(conn *gorm.DB) (string, error) {
	var databases []struct{ Name, File string }
	if err := conn.Raw("PRAGMA database_list").Scan(&databases).Error; err != nil {
		return "", err
	}
	for _, database := range databases {
		if database.Name == "main" {
			return database.File, nil
		}
	}
	return "", fmt.Errorf("SQLite connection has no main database")
}
