package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	ic "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

const (
	defaultDelegatedRoutingReadTimeout  = Duration(10 * time.Minute)
	defaultDelegatedRoutingWriteTimeout = Duration(10 * time.Minute)
	defaultDelegatedRoutingCidTtl       = Duration(24 * time.Hour)
	defaultAdFlushFrequency             = Duration(10 * time.Minute)
	defaultDelegatedRoutingChunkSize    = 1_000
	defaultDelegatedRoutingSnapshotSize = 10_000
	defaultPageSize                     = 5_000
)

// DelegatedRouting tracks the configuration of delegated routing server. If specified, index provider will expose a delegated routing server that will
// allow an IPFS node to advertise their CIDs through the delegated routing protocol.
type DelegatedRouting struct {
	ListenMultiaddr string
	ReadTimeout     Duration
	WriteTimeout    Duration
	// CidTtl is a lifetime of a cid after which it is considered expired
	CidTtl Duration
	// AdFlushFrequency defines a frequency of a flush operation that is going to be performed on the current chunk. In other words a non empty
	// current chunk will be converted to an advertisement and published if it's older than this value. Set to 0 to disable.
	AdFlushFrequency Duration
	// ChunkSize is size of a chunk before it gets advertised to an indexer.
	// In other words it's a number of CIDs per advertisement
	ChunkSize int
	// SnapshotSize is the maximum number of records in the Provide payload after which it is considered a snapshot.
	// Snapshots don't have individual timestamps recorded into the datastore. Instead, timestamps are recorded as a binary blob after processing is done.
	SnapshotSize int
	// ProviderID is a Peer ID of the IPFS node that the delegated routing server is expecting advertisements from.
	// It may be omitted, as it is the peer ID of ProviderKey.
	ProviderID string
	// ProviderKey is the base64-encoded private key of the IPFS node, the
	// Identity.PrivKey value of its configuration. Advertisements are signed
	// by the key of their provider, so it is required, unless ProviderID is
	// the peer ID of this index-provider's own Identity, or
	// UnsafeSignWithPublisherKey is set.
	ProviderKey string `json:",omitempty"`
	// UnsafeSignWithPublisherKey makes index-provider sign the IPFS node's
	// advertisements with its own Identity key when ProviderKey is not set,
	// as it did before it required the node's key. This does not conform to
	// the IPNI specification, which requires advertisements to be signed by
	// their provider, and indexers reject such advertisements unless they are
	// explicitly configured to accept them. It exists only for setups that
	// already publish this way, and will be removed.
	UnsafeSignWithPublisherKey bool `json:",omitempty"`
	// DsPageSize is a size of the database page that is going to be used on delegated routing server initialisation.
	DsPageSize int
	// Addrs is a list of multiaddresses of the IPFS node that the delegated routing server is expecting advertisements from.
	// When empty, advertisements carry the addresses from the node's provide requests.
	Addrs []string
}

// NewDelegatedRouting instantiates a new delegated routing config with default values.
func NewDelegatedRouting() DelegatedRouting {
	return DelegatedRouting{
		// we would like this functionality to be off by default
		ProviderID:       "",
		ListenMultiaddr:  "",
		ReadTimeout:      defaultDelegatedRoutingReadTimeout,
		WriteTimeout:     defaultDelegatedRoutingWriteTimeout,
		CidTtl:           defaultDelegatedRoutingCidTtl,
		ChunkSize:        defaultDelegatedRoutingChunkSize,
		SnapshotSize:     defaultDelegatedRoutingSnapshotSize,
		AdFlushFrequency: defaultAdFlushFrequency,
		DsPageSize:       defaultPageSize,
	}
}

// PopulateDefaults replaces zero-values in the config with default values.
func (c *DelegatedRouting) PopulateDefaults() {
	if c.ReadTimeout == 0 {
		c.ReadTimeout = defaultDelegatedRoutingReadTimeout
	}
	if c.WriteTimeout == 0 {
		c.WriteTimeout = defaultDelegatedRoutingWriteTimeout
	}
	if c.CidTtl == 0 {
		c.CidTtl = defaultDelegatedRoutingCidTtl
	}
	if c.AdFlushFrequency == 0 {
		c.AdFlushFrequency = defaultAdFlushFrequency
	}
	if c.ChunkSize == 0 {
		c.ChunkSize = defaultDelegatedRoutingChunkSize
	}
	if c.SnapshotSize == 0 {
		c.SnapshotSize = defaultDelegatedRoutingSnapshotSize
	}
	if c.DsPageSize == 0 {
		c.DsPageSize = defaultPageSize
	}
}

func (as *DelegatedRouting) ListenNetAddr() (string, error) {
	maddr, err := multiaddr.NewMultiaddr(as.ListenMultiaddr)
	if err != nil {
		return "", err
	}

	netAddr, err := manet.ToNetAddr(maddr)
	if err != nil {
		return "", err
	}
	return netAddr.String(), nil
}

// SigningKey returns the key that signs the IPFS node's advertisements, the
// provider whose provide requests index-provider accepts, and whether the
// advertisements are to be signed with index-provider's own key instead,
// which is unsafe. ownID is the peer ID of index-provider's own identity. It
// does not change the configuration. With delegated routing off, it returns
// none of them. Otherwise:
//   - with ProviderKey set, it returns the decoded key, and the key's peer ID
//     as the accepted provider;
//   - without ProviderKey, no key is needed if ProviderID is ownID or empty:
//     the node's identity is index-provider's own, and so is its key. The
//     accepted provider is ownID. With ProviderID empty, the node's peer ID is
//     only known from its provide requests, which are then accepted only for
//     ownID;
//   - without ProviderKey, if UnsafeSignWithPublisherKey is set, it returns
//     unsafe as true, and no accepted provider;
//   - otherwise it returns an error.
//
// UnsafeSignWithPublisherKey is checked before an empty ProviderID, so that
// setups using it keep publishing for the node.
func (c *DelegatedRouting) SigningKey(ownID peer.ID) (key ic.PrivKey, acceptedProvider peer.ID, unsafe bool, err error) {
	if len(c.ListenMultiaddr) == 0 {
		return nil, "", false, nil
	}
	if c.ProviderKey == "" {
		if isPeerID(c.ProviderID, ownID) {
			return nil, ownID, false, nil
		}
		if c.UnsafeSignWithPublisherKey {
			return nil, "", true, nil
		}
		if c.ProviderID == "" {
			return nil, ownID, false, nil
		}
	}
	key, id, err := c.DecodeProviderKey()
	if err != nil {
		return nil, "", false, err
	}
	return key, id, false, nil
}

// DecodeProviderKey decodes ProviderKey and returns the key with its peer ID.
// The peer ID must match ProviderID, if ProviderID is set.
func (c *DelegatedRouting) DecodeProviderKey() (ic.PrivKey, peer.ID, error) {
	if c.ProviderKey == "" {
		return nil, "", errors.New("delegated routing needs ProviderKey, the private key of the IPFS node, to sign advertisements (or the unsafe UnsafeSignWithPublisherKey, see the README)")
	}
	pkb, err := base64.StdEncoding.DecodeString(c.ProviderKey)
	if err != nil {
		return nil, "", fmt.Errorf("cannot decode delegated routing ProviderKey: %w", err)
	}
	key, err := ic.UnmarshalPrivateKey(pkb)
	if err != nil {
		return nil, "", fmt.Errorf("cannot decode delegated routing ProviderKey: %w", err)
	}
	id, err := peer.IDFromPrivateKey(key)
	if err != nil {
		return nil, "", fmt.Errorf("cannot get peer ID from delegated routing ProviderKey: %w", err)
	}
	if c.ProviderID != "" && !isPeerID(c.ProviderID, id) {
		return nil, "", fmt.Errorf("delegated routing ProviderID %s does not match the peer ID of ProviderKey %s", c.ProviderID, id)
	}
	return key, id, nil
}

// isPeerID reports whether s is a peer ID, in any of its string forms, equal
// to id.
func isPeerID(s string, id peer.ID) bool {
	decoded, err := peer.Decode(s)
	return err == nil && decoded == id
}
