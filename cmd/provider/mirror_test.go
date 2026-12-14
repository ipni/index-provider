package main

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/stretchr/testify/require"
)

func TestReadPrivateKey(t *testing.T) {
	dir := t.TempDir()
	key, _, err := crypto.GenerateEd25519Key(rand.Reader)
	require.NoError(t, err)
	b, err := crypto.MarshalPrivateKey(key)
	require.NoError(t, err)
	path := filepath.Join(dir, "key")
	require.NoError(t, os.WriteFile(path, b, 0o600))

	got, err := readPrivateKey(path)
	require.NoError(t, err)
	require.True(t, key.Equals(got))

	_, err = readPrivateKey(filepath.Join(dir, "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)

	bad := filepath.Join(dir, "bad")
	require.NoError(t, os.WriteFile(bad, []byte("fish"), 0o600))
	_, err = readPrivateKey(bad)
	require.Error(t, err)
}
