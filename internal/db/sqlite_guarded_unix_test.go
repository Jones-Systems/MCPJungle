//go:build linux || darwin

package db

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGuardedSQLiteRejectsHardLinks(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "gateway.db")
	held, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = held.Close() })
	alias := filepath.Join(root, "alias.db")
	require.NoError(t, os.Link(path, alias))

	heldInfo, err := held.Stat()
	require.NoError(t, err)
	verifyPath := func(filename string) error {
		info, err := os.Stat(filename)
		if err != nil {
			return err
		}
		if !os.SameFile(heldInfo, info) {
			return fmt.Errorf("fixture database identity changed")
		}
		return nil
	}
	conn, err := NewGuardedSQLiteConnection(alias, held, verifyPath)
	if conn != nil {
		pool, poolErr := conn.DB()
		require.NoError(t, poolErr)
		t.Cleanup(func() { _ = pool.Close() })
	}
	require.ErrorContains(t, err, "multiple hard links")
	info, err := held.Stat()
	require.NoError(t, err)
	require.Zero(t, info.Size(), "guarded open initialized the rejected database")
}
