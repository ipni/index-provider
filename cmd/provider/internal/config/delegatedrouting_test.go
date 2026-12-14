package config

import (
	"crypto/rand"
	"encoding/base64"
	"testing"

	ic "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

func newKey(t *testing.T) (ic.PrivKey, peer.ID, string) {
	t.Helper()
	key, _, err := ic.GenerateEd25519Key(rand.Reader)
	require.NoError(t, err)
	id, err := peer.IDFromPrivateKey(key)
	require.NoError(t, err)
	b, err := ic.MarshalPrivateKey(key)
	require.NoError(t, err)
	return key, id, base64.StdEncoding.EncodeToString(b)
}

func TestDelegatedRoutingSigningKey(t *testing.T) {
	_, ownID, _ := newKey(t)
	nodeKey, nodeID, nodeKeyStr := newKey(t)
	_, otherID, _ := newKey(t)
	const listen = "/ip4/127.0.0.1/tcp/50617"

	tests := []struct {
		name       string
		cfg        DelegatedRouting
		wantKey    ic.PrivKey
		wantOnly   peer.ID
		wantUnsafe bool
		wantErr    string
	}{
		{
			name: "delegated routing off",
			cfg:  DelegatedRouting{ProviderID: nodeID.String()},
		},
		{
			name:     "node key",
			cfg:      DelegatedRouting{ListenMultiaddr: listen, ProviderKey: nodeKeyStr},
			wantKey:  nodeKey,
			wantOnly: nodeID,
		},
		{
			name:     "node key matching provider ID",
			cfg:      DelegatedRouting{ListenMultiaddr: listen, ProviderKey: nodeKeyStr, ProviderID: nodeID.String()},
			wantKey:  nodeKey,
			wantOnly: nodeID,
		},
		{
			name:     "node key matching provider ID as CID",
			cfg:      DelegatedRouting{ListenMultiaddr: listen, ProviderKey: nodeKeyStr, ProviderID: peer.ToCid(nodeID).String()},
			wantKey:  nodeKey,
			wantOnly: nodeID,
		},
		{
			name:    "node key not matching provider ID",
			cfg:     DelegatedRouting{ListenMultiaddr: listen, ProviderKey: nodeKeyStr, ProviderID: otherID.String()},
			wantErr: "does not match the peer ID of ProviderKey",
		},
		{
			name:     "node key wins over unsafe",
			cfg:      DelegatedRouting{ListenMultiaddr: listen, ProviderKey: nodeKeyStr, UnsafeSignWithPublisherKey: true},
			wantKey:  nodeKey,
			wantOnly: nodeID,
		},
		{
			name:     "own identity is the node's",
			cfg:      DelegatedRouting{ListenMultiaddr: listen, ProviderID: ownID.String()},
			wantOnly: ownID,
		},
		{
			name:     "own identity as CID",
			cfg:      DelegatedRouting{ListenMultiaddr: listen, ProviderID: peer.ToCid(ownID).String()},
			wantOnly: ownID,
		},
		{
			name:     "own identity without provider ID",
			cfg:      DelegatedRouting{ListenMultiaddr: listen},
			wantOnly: ownID,
		},
		{
			name:       "unsafe",
			cfg:        DelegatedRouting{ListenMultiaddr: listen, ProviderID: nodeID.String(), UnsafeSignWithPublisherKey: true},
			wantUnsafe: true,
		},
		{
			name:       "unsafe without provider ID",
			cfg:        DelegatedRouting{ListenMultiaddr: listen, UnsafeSignWithPublisherKey: true},
			wantUnsafe: true,
		},
		{
			name:    "no key",
			cfg:     DelegatedRouting{ListenMultiaddr: listen, ProviderID: nodeID.String()},
			wantErr: "delegated routing needs ProviderKey",
		},
		{
			name:    "key not base64",
			cfg:     DelegatedRouting{ListenMultiaddr: listen, ProviderKey: "not base64!"},
			wantErr: "cannot decode delegated routing ProviderKey",
		},
		{
			name:    "key not a private key",
			cfg:     DelegatedRouting{ListenMultiaddr: listen, ProviderKey: base64.StdEncoding.EncodeToString([]byte("fish"))},
			wantErr: "cannot decode delegated routing ProviderKey",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := tt.cfg
			key, only, unsafe, err := tt.cfg.SigningKey(ownID)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantUnsafe, unsafe)
			require.Equal(t, tt.wantOnly, only)
			if tt.wantKey == nil {
				require.Nil(t, key)
			} else {
				require.True(t, tt.wantKey.Equals(key))
			}
			// The configuration, ProviderID in particular, is left as it is:
			// with ProviderID empty, the listener takes the node's addresses
			// from its provide requests.
			require.Equal(t, before, tt.cfg)
		})
	}
}
