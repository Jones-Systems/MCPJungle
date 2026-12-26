package cmd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExportPrivatePermissions(t *testing.T) {
	original := exportCmdTargetDir
	t.Cleanup(func() { exportCmdTargetDir = original })
	exportCmdTargetDir = filepath.Join(t.TempDir(), "output")
	require.NoError(t, os.Mkdir(exportCmdTargetDir, 0755))
	dir, err := resolveTargetDirForExport()
	require.NoError(t, err)
	info, err := os.Stat(dir)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0700), info.Mode().Perm())
	require.NoError(t, writeJSONConfigFile(dir, "example", map[string]string{"value": "fixture"}))
	file, err := os.Stat(filepath.Join(dir, "example.json"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), file.Mode().Perm())
}
