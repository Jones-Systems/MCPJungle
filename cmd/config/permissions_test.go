package config

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSavePrivateReplacement(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	path, err := AbsPath()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, []byte("old"), 0644))
	before, err := os.Stat(path)
	require.NoError(t, err)
	cfg := &ClientConfig{RegistryURL: "https://example.org", AccessToken: "fixture"}
	require.NoError(t, Save(cfg))
	after, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), after.Mode().Perm())
	require.False(t, os.SameFile(before, after))
	require.Equal(t, cfg, Load())
}
