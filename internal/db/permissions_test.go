package db

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrivateSQLiteCreation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.db")
	_, err := NewDBConnection("", path+"?mode=rw")
	require.Error(t, err)
	require.NoFileExists(t, path)
	conn, err := NewDBConnection("", path)
	require.NoError(t, err)
	db, err := conn.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
}
