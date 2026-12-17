package mirror

import (
	"errors"
	"fmt"
	"testing"

	provider "github.com/ipni/index-provider"
	"github.com/stretchr/testify/require"
)

func TestStuckHint(t *testing.T) {
	// The errors as mirror returns them, wrapped.
	changes := fmt.Errorf("mirroring ad %s: %w", "bafy", ErrChangesAd)
	require.Contains(t, stuckHint(changes), "--providerKeyPath")
	require.Contains(t, stuckHint(changes), "empty datastore")

	notSigned := fmt.Errorf("ad %s, provider %s, signer %s: %w", "bafy", "12D3a", "12D3b", provider.ErrNotSignedByProvider)
	require.Contains(t, stuckHint(notSigned), "--unsafeSignWithPublisherKey")

	// Failures that retrying may fix get no hint.
	require.Empty(t, stuckHint(errors.New("no address for source")))
}
