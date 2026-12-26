//go:build linux || darwin

package cmd

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/db"
	"github.com/mcpjungle/mcpjungle/internal/migrations"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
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
	conn, err := openRegistrationDatabase("", firstURI, guard)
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
		if err == nil || !strings.Contains(err.Error(), "registration database already has a writer") {
			t.Fatalf("expected lock contention for %q, got %v", alias, err)
		}
	}
}

func TestRegistrationGuardRejectsReadOnlySQLite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.db")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	uri := url.URL{Scheme: "file", Path: path}
	for _, query := range []string{"mode=ro", "immutable=1", "immutable=on"} {
		t.Run(query, func(t *testing.T) {
			guard, err := acquireRegistrationGuard("", uri.String()+"?"+query)
			if guard != nil {
				_ = guard.close()
			}
			if err == nil || guard != nil || !strings.Contains(err.Error(), "read-only") {
				t.Fatalf("expected a read-only configuration error, got %v", err)
			}
		})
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

func TestRegistrationGuardRejectsSwappedOpenBeforeWritingPragmas(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "gateway.db")
	original := filepath.Join(root, "original.db")
	replacement := filepath.Join(root, "replacement.db")
	guard, err := acquireRegistrationGuard("", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = guard.close() })
	other, err := sql.Open("sqlite", replacement)
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close() })
	_, err = other.Exec("CREATE TABLE fixture (id INTEGER)")
	require.NoError(t, err)
	require.NoError(t, other.Close())
	before, err := os.ReadFile(replacement)
	require.NoError(t, err)

	checks := 0
	verify := func(filename string) error {
		checks++
		if checks == 2 {
			// Restore the pathname before the second path check. Only the open handle reveals the swap.
			require.NoError(t, os.Rename(path, replacement))
			require.NoError(t, os.Rename(original, path))
		}
		require.NoError(t, guard.verify(filename))
		if checks == 1 {
			require.NoError(t, os.Rename(path, original))
			require.NoError(t, os.Rename(replacement, path))
		}
		return nil
	}
	conn, err := db.NewGuardedSQLiteConnection(path+"?_pragma=user_version(42)", guard.file, verify)
	if conn != nil {
		pool, poolErr := conn.DB()
		require.NoError(t, poolErr)
		t.Cleanup(func() { _ = pool.Close() })
	}
	require.ErrorContains(t, err, "registration database identity changed")
	require.Equal(t, 2, checks)
	after, err := os.ReadFile(replacement)
	require.NoError(t, err)
	require.Equal(t, before, after)
	for _, suffix := range []string{"-journal", "-wal", "-shm"} {
		_, err := os.Stat(path + suffix)
		require.ErrorIs(t, err, os.ErrNotExist)
	}
}

func TestRegistrationGuardRejectsRetargetedDatabase(t *testing.T) {
	root := t.TempDir()
	alias := filepath.Join(root, "active.db")
	original := filepath.Join(root, "original.db")
	replacement := filepath.Join(root, "replacement.db")
	require.NoError(t, os.Symlink(original, alias))
	guard, err := acquireRegistrationGuard("", alias)
	require.NoError(t, err)
	t.Cleanup(func() { _ = guard.close() })
	conn, err := openRegistrationDatabase("", alias, guard)
	require.NoError(t, err)
	pool, err := conn.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	require.NoError(t, verifyRegistrationDatabase(guard, conn))
	require.Equal(t, 1, pool.Stats().MaxOpenConnections)
	require.Equal(t, 1, pool.Stats().Idle)
	require.NoError(t, migrations.Migrate(conn))
	svc, err := mcp.NewMCPService(&mcp.ServiceConfig{
		DB:                         conn,
		RegistrationWriterVerifier: registrationDatabaseVerifier(guard, conn),
		McpProxyServer:             server.NewMCPServer("fixture", "1"),
		SseMcpProxyServer:          server.NewMCPServer("fixture-sse", "1"),
		SessionManager:             mcp.NewSessionManager(&mcp.SessionManagerConfig{DB: conn, IdleTimeoutSec: 0}),
	})
	require.NoError(t, err)
	t.Cleanup(svc.Shutdown)
	require.True(t, svc.RegistrationContractAvailable())

	ctx := context.Background()
	// Force the pool to discard its connection, as it can do after a canceled transaction.
	pool.SetMaxIdleConns(0)
	pool.SetMaxIdleConns(1)
	require.NoError(t, pool.PingContext(ctx))
	newAlias := filepath.Join(root, "next.db")
	require.NoError(t, os.Symlink(replacement, newAlias))
	require.NoError(t, os.Rename(newAlias, alias))
	second, err := acquireRegistrationGuard("", alias)
	require.NoError(t, err)
	t.Cleanup(func() { _ = second.close() })
	secondDB, err := openRegistrationDatabase("", alias, second)
	require.NoError(t, err)
	secondPool, err := secondDB.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = secondPool.Close() })
	require.NoError(t, migrations.Migrate(secondDB))

	require.False(t, svc.RegistrationContractAvailable())
	input := &types.RegisterServerInput{
		Name: "test-server", Transport: string(types.TransportStdio),
		Command: filepath.Join(root, "fixture"), SessionMode: string(types.SessionModeStateless),
	}
	_, err = svc.ResolveRegistration(ctx, input.Name, input)
	require.ErrorContains(t, err, "registration database identity changed")
	var originalRows, replacementRows int64
	require.NoError(t, conn.Model(&model.RegistrationLifecycle{}).Count(&originalRows).Error)
	require.NoError(t, secondDB.Model(&model.RegistrationLifecycle{}).Count(&replacementRows).Error)
	require.Zero(t, originalRows)
	require.Zero(t, replacementRows)

	pool.SetMaxIdleConns(0)
	require.ErrorContains(t, pool.PingContext(ctx), "registration database identity changed")
}

func TestRegistrationGuardRejectsReadOnlyReconnect(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.db")
	guard, err := acquireRegistrationGuard("", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = guard.close() })
	conn, err := openRegistrationDatabase("", path, guard)
	require.NoError(t, err)
	pool, err := conn.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	require.NoError(t, migrations.Migrate(conn))
	require.NoError(t, verifyRegistrationDatabase(guard, conn))
	svc, err := mcp.NewMCPService(&mcp.ServiceConfig{
		DB:                         conn,
		RegistrationWriterVerifier: registrationDatabaseVerifier(guard, conn),
		McpProxyServer:             server.NewMCPServer("fixture", "1"),
		SseMcpProxyServer:          server.NewMCPServer("fixture-sse", "1"),
		SessionManager:             mcp.NewSessionManager(&mcp.SessionManagerConfig{DB: conn, IdleTimeoutSec: 0}),
	})
	require.NoError(t, err)
	t.Cleanup(svc.Shutdown)
	require.True(t, svc.RegistrationContractAvailable())

	pool.SetMaxIdleConns(0)
	pool.SetMaxIdleConns(1)
	require.NoError(t, os.Chmod(path, 0444))
	if file, err := os.OpenFile(path, os.O_RDWR, 0); err == nil {
		_ = file.Close()
		t.Skip("test user can reopen a 0444 database for writing")
	} else {
		require.ErrorIs(t, err, os.ErrPermission)
	}
	require.ErrorContains(t, verifyRegistrationDatabase(guard, conn), "read-only")
	require.False(t, svc.RegistrationContractAvailable())
	require.ErrorContains(t, pool.PingContext(context.Background()), "read-only")

	require.NoError(t, os.Chmod(path, 0600))
	require.True(t, svc.RegistrationContractAvailable())
}
