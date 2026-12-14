package provider_test

import (
	"errors"
	"fmt"
	"testing"

	provider "github.com/ipni/index-provider"
	"github.com/stretchr/testify/require"
)

func TestPermanentErrors(t *testing.T) {
	for _, err := range []error{provider.ErrNoProviderKey, provider.ErrNotSignedByProvider} {
		require.ErrorIs(t, err, provider.ErrPermanent)
		wrapped := fmt.Errorf("context: %w", err)
		require.ErrorIs(t, wrapped, provider.ErrPermanent)
		require.ErrorIs(t, wrapped, err)
		require.NotContains(t, err.Error(), "permanent")
	}
	require.NotErrorIs(t, provider.ErrAlreadyAdvertised, provider.ErrPermanent)
	require.NotErrorIs(t, errors.New("other"), provider.ErrPermanent)
}
