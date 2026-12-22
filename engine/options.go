package engine

import (
	"errors"
	"fmt"
	"net/url"

	"github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	"github.com/ipld/go-ipld-prime"
	_ "github.com/ipni/go-libipni/maurl"
	provider "github.com/ipni/index-provider"
	"github.com/ipni/index-provider/engine/chunker"
	"github.com/ipni/index-provider/engine/policy"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"github.com/multiformats/go-multicodec"
)

const (
	// NoPublisher indicates that no announcements are made to the network and
	// all advertisements are only stored locally.
	NoPublisher PublisherKind = ""

	// HttpPublisher exposes an HTTP server that serves advertisements using an
	// HTTP server.
	HttpPublisher PublisherKind = "http"

	// Libp2pPublisher serves advertisements using the engine's libp2p host.
	Libp2pPublisher PublisherKind = "libp2p"

	// Libp2pHttpPublisher serves advertisements using both an HTTP server and
	// engine's libp2p host. This is just the combination of HttpPublisher and
	// Libp2pPublisher configurable as a single option.
	Libp2pHttpPublisher PublisherKind = "libp2phttp"

	// Deprecated. Use Libp2pPublisher.
	DataTransferPublisher PublisherKind = "dtsync"
)

type (
	// PublisherKind represents the kind of publisher to use in order to announce a new
	// advertisement to the network.
	// See: WithPublisherKind
	PublisherKind string

	// Option sets a configuration parameter for the provider engine.
	Option func(*options) error

	options struct {
		ds datastore.Batching
		h  host.Host

		// publisherKey is the publisher's private key, given with
		// WithPublisherPrivateKey or taken from the host's peerstore. It signs the
		// head of the advertisement chain, and the advertisements of its own
		// provider.
		publisherKey crypto.PrivKey

		// It is important to not to change this parameter when running against
		// existing datastores. The reason for that is to maintain backward
		// compatibility. Older records from previous library versions aren't
		// indexed by provider ID as there could have been only one provider in
		// the previous versions. Provider host and retrieval addresses can be
		// overidden from the NotifyPut and Notify Remove method, otherwise the
		// default configured provider will be assumed.
		provider peer.AddrInfo

		// providerKeys holds the private key of each provider the engine
		// signs advertisements for, by provider ID. It always holds
		// publisherKey.
		providerKeys map[peer.ID]crypto.PrivKey
		// publisherID is the publisher's peer ID, derived from
		// publisherKey.
		publisherID peer.ID
		// unsafeSignWithPublisherKey makes the engine sign advertisements
		// with publisherKey for providers it has no key for.
		unsafeSignWithPublisherKey bool

		// ---- publisher config ----

		pubKind PublisherKind
		// pubHttpAnnounceAddrs are the addresses that are put into announce
		// messages to tell indexers the addresses to fetch advertisements
		// from.
		pubHttpAnnounceAddrs []multiaddr.Multiaddr
		pubHttpListenAddr    string
		pubHttpWithoutServer bool
		pubHttpHandlerPath   string
		pubTopicName         string
		pubTopic             *pubsub.Topic

		// ---- announce sender config ----

		// announceURLs enables sending direct announcements via HTTP. This is
		// the list of indexer URLs to send direct HTTP announce messages to.
		announceURLs []*url.URL
		// pubsubAnnounce enables broadcasting announcements via gossip pubsub.
		pubsubAnnounce bool
		// pubsubExtraGossipData supplies extra data to include in pubsub
		// announcements.
		pubsubExtraGossipData []byte

		entCacheCap int
		purgeCache  bool
		chunker     chunker.NewChunkerFunc

		syncPolicy *policy.Policy

		storageReadOpenerErrorHook func(lctx ipld.LinkContext, lnk ipld.Link, err error) error
	}
)

func newOptions(o ...Option) (*options, error) {
	opts := &options{
		pubKind:           NoPublisher,
		pubHttpListenAddr: "0.0.0.0:3104",
		pubTopicName:      "/indexer/ingest/mainnet",
		pubsubAnnounce:    true,
		// Keep 1024 ad entry DAG in cache; note, the size on disk depends on DAG format and
		// multihash code.
		entCacheCap: 1024,
		// By default use chained Entry Chunk as the format of advertisement entries, with maximum
		// 16384 multihashes per chunk.
		chunker:    chunker.NewChainChunkerFunc(16384),
		purgeCache: false,
	}

	for _, apply := range o {
		if err := apply(opts); err != nil {
			return nil, err
		}
	}

	if opts.syncPolicy == nil {
		var err error
		opts.syncPolicy, err = policy.New(true, nil)
		if err != nil {
			return nil, err
		}
	}

	if opts.ds == nil {
		opts.ds = dssync.MutexWrap(datastore.NewMapDatastore())
	}

	hostGiven := opts.h != nil
	// The engine would create a host for the addresses, and so publish for the
	// publisher's ID at the addresses of a host with another ID.
	if !hostGiven && opts.publisherKey != nil && opts.provider.ID == "" && len(opts.provider.Addrs) == 0 {
		return nil, errors.New("WithPublisherPrivateKey needs WithHost, WithProvider or WithRetrievalAddrs: the provider's addresses would belong to a new host with another peer ID")
	}
	if (opts.publisherKey == nil || len(opts.provider.Addrs) == 0 || opts.provider.ID == "") && opts.h == nil {
		// need a host
		h, err := libp2p.New()
		if err != nil {
			return nil, err
		}
		log.Infow("Libp2p host is not configured, but required; created a new host.", "id", h.ID())
		opts.h = h
	}

	if opts.publisherKey == nil {
		// Initialize private key from libp2p host
		opts.publisherKey = opts.h.Peerstore().PrivKey(opts.h.ID())
	}
	// Defensively check that host's self private key is indeed set.
	if opts.publisherKey == nil {
		return nil, fmt.Errorf("cannot find private key in self peerstore; libp2p host is misconfigured")
	}
	publisherID, err := peer.IDFromPrivateKey(opts.publisherKey)
	if err != nil {
		return nil, fmt.Errorf("cannot get peer ID from private key: %w", err)
	}
	opts.publisherID = publisherID
	if opts.providerKeys == nil {
		opts.providerKeys = make(map[peer.ID]crypto.PrivKey, 1)
	}
	opts.providerKeys[publisherID] = opts.publisherKey
	// The host's own key signs the advertisements of the host's ID. Given a
	// publisher key and a provider, the engine may have no host.
	if opts.h != nil {
		if hostKey := opts.h.Peerstore().PrivKey(opts.h.ID()); hostKey != nil {
			if _, ok := opts.providerKeys[opts.h.ID()]; !ok {
				opts.providerKeys[opts.h.ID()] = hostKey
			}
		}
	}
	// A default provider set with WithProvider must have a key, or
	// NotifyPut and NotifyRemove without a provider could never publish.
	if opts.provider.ID != "" && !opts.unsafeSignWithPublisherKey {
		if _, ok := opts.providerKeys[opts.provider.ID]; !ok {
			return nil, fmt.Errorf("%w: WithProvider names %s, but the engine has no key for it; give it with WithProviderKeys, or set WithUnsafeSignWithPublisherKey",
				provider.ErrNoProviderKey, opts.provider.ID)
		}
	}
	if opts.unsafeSignWithPublisherKey {
		log.Warnw("Advertisements for providers without their own key are signed with the publisher's key. "+
			"This does not conform to the IPNI specification, and indexers reject them unless explicitly configured to accept them.", "publisher", publisherID)
	}

	if len(opts.provider.Addrs) == 0 {
		opts.provider.Addrs = opts.h.Addrs()
		log.Infow("Retrieval address not configured; using host listen addresses instead.", "retrievalAddrs", opts.provider.Addrs)
	}
	switch {
	case opts.provider.ID != "":
		// Set with WithProvider; keep it.
	case hostGiven:
		opts.provider.ID = opts.h.ID()
		log.Infow("Retrieval ID not configured; using host ID instead.", "retrievalID", opts.provider.ID)
	default:
		// A host the engine created has a new ID each time.
		opts.provider.ID = publisherID
		log.Infow("Retrieval ID not configured; using the publisher's ID instead.", "retrievalID", opts.provider.ID)
	}

	return opts, nil
}

// providerKey returns the key that signs advertisements for the provider p.
// That is the provider's own key. Without it, it is the
// publisher's key if WithUnsafeSignWithPublisherKey is set, and otherwise
// providerKey returns provider.ErrNoProviderKey.
func (o *options) providerKey(p peer.ID) (crypto.PrivKey, error) {
	key, ok := o.providerKeys[p]
	if !ok {
		if o.unsafeSignWithPublisherKey {
			return o.publisherKey, nil
		}
		return nil, fmt.Errorf("%w: %s", provider.ErrNoProviderKey, p)
	}
	return key, nil
}

// signerAllowed reports whether an advertisement for provider may be signed
// by signer.
func (o *options) signerAllowed(signer, provider peer.ID) bool {
	return signer == provider || (o.unsafeSignWithPublisherKey && signer == o.publisherID)
}

func (o *options) retrievalAddrsAsString() []string {
	var ras []string
	for _, ra := range o.provider.Addrs {
		ras = append(ras, ra.String())
	}
	return ras
}

// WithPurgeCacheOnStart sets whether to clear any cached entries chunks when the provider engine
// starts.
// If unset, cache is rehydrated from previously cached entries stored in datastore if present.
// See: WithDatastore.
func WithPurgeCacheOnStart(p bool) Option {
	return func(o *options) error {
		o.purgeCache = p
		return nil
	}
}

// WithChainedEntries sets format of advertisement entries to chained Entry Chunk with the
// given chunkSize as the maximum number of multihashes per chunk.
//
// If unset, advertisement entries are formatted as chained Entry Chunk with default maximum of
// 16384 multihashes per chunk.
//
// To use HAMT as the advertisement entries format, see: WithHamtEntries.
// For caching configuration: WithEntriesCacheCapacity, chunker.CachedEntriesChunker
func WithChainedEntries(chunkSize int) Option {
	return func(o *options) error {
		o.chunker = chunker.NewChainChunkerFunc(chunkSize)
		return nil
	}
}

// WithHamtEntries sets format of advertisement entries to HAMT with the given hash algorithm,
// bit-width and bucket size.
//
// If unset, advertisement entries are formatted as chained Entry Chunk with default maximum of
// 16384 multihashes per chunk.
//
// Only multicodec.Identity, multicodec.Sha2_256 and multicodec.Murmur3X64_64 are supported as hash
// algorithm.
// The bit-width and bucket size must be at least 3 and 1 respectively.
// For more information on HAMT data structure, see:
//   - https://ipld.io/specs/advanced-data-layouts/hamt/spec
//   - https://github.com/ipld/go-ipld-adl-hamt
//
// For caching configuration: WithEntriesCacheCapacity, chunker.CachedEntriesChunker
func WithHamtEntries(hashAlg multicodec.Code, bitWidth, bucketSize int) Option {
	return func(o *options) error {
		o.chunker = chunker.NewHamtChunkerFunc(hashAlg, bitWidth, bucketSize)
		return nil
	}
}

// WithEntriesCacheCapacity sets the maximum number of advertisement entries DAG to cache. The
// cached DAG may be in chained Entry Chunk or HAMT format. See WithChainedEntries and
// WithHamtEntries to select the ad entries DAG format.
//
// If unset, the default capacity of 1024 is used. This means at most 1024 DAGs will be cached.
//
// The cache is evicted using LRU policy. Note that the capacity dictates the number of complete
// chains that are cached, not individual entry chunks. This means, the maximum storage used by the
// cache is a factor of capacity, chunk size and the length of multihashes in each chunk.
//
// As an example, for 128-bit long multihashes the cache with default capacity of 1024, and default
// chunk size of 16384 can grow up to 256MiB when full.
func WithEntriesCacheCapacity(s int) Option {
	return func(o *options) error {
		o.entCacheCap = s
		return nil
	}
}

// WithPublisherKind sets the kind of publisher used to serve advertisements.
// If unset, advertisements are only stored locally and no announcements are
// made. This does not affect the methods used to send announcements of new
// advertisements, which are configured independent of this.
//
// See: PublisherKind.
func WithPublisherKind(k PublisherKind) Option {
	return func(o *options) error {
		switch k {
		case NoPublisher, HttpPublisher, Libp2pPublisher, Libp2pHttpPublisher:
		case DataTransferPublisher:
			return fmt.Errorf("publisher kind %q is no longer supported", DataTransferPublisher)
		default:
			return fmt.Errorf("unknown publisher kind %q, expecting one of %v", k, []PublisherKind{HttpPublisher, Libp2pPublisher, Libp2pHttpPublisher})
		}
		o.pubKind = k
		return nil
	}
}

// WithHttpPublisherListenAddr sets the net listen address for the HTTP
// publisher. If unset, the default net listen address of '0.0.0.0:3104' is
// used. To disable plain HTTP and only serve libp2phttp, explicitly set this
// to "".
//
// This option only takes effect if the PublisherKind is set to HttpPublisher.
// See: WithPublisherKind.
func WithHttpPublisherListenAddr(addr string) Option {
	return func(o *options) error {
		o.pubHttpListenAddr = addr
		return nil
	}
}

// WithHttpPublisherWithoutServer sets the HTTP publisher to not start a server.
// Setting up the handler is left to the user.
func WithHttpPublisherWithoutServer() Option {
	return func(o *options) error {
		o.pubHttpWithoutServer = true
		return nil
	}
}

// WithHttpPublisherHandlerPath should only be used with
// WithHttpPublisherWithoutServer
func WithHttpPublisherHandlerPath(handlerPath string) Option {
	return func(o *options) error {
		o.pubHttpHandlerPath = handlerPath
		return nil
	}
}

// WithHttpPublisherAnnounceAddr sets the address to be supplied in announce
// messages to tell indexers where to retrieve advertisements.
//
// This option is not used if PublisherKind is set to DataTransferPublisher.
func WithHttpPublisherAnnounceAddr(addr string) Option {
	return func(o *options) error {
		if addr != "" {
			maddr, err := multiaddr.NewMultiaddr(addr)
			if err != nil {
				return err
			}
			o.pubHttpAnnounceAddrs = append(o.pubHttpAnnounceAddrs, maddr)
		}
		return nil
	}
}

// WithTopicName sets the topic name on which pubsub announcements are published.
// To override the default pubsub configuration, use WithTopic.
//
// Note that this option only takes effect if the PublisherKind is set to DataTransferPublisher.
// See: WithPublisherKind.
func WithTopicName(t string) Option {
	return func(o *options) error {
		o.pubTopicName = t
		return nil
	}
}

// WithTopic sets the pubsub topic on which new advertisements are announced.
// To use the default pubsub configuration with a specific topic name, use WithTopicName. If both
// options are specified, WithTopic takes presence.
//
// Note that this option only takes effect if the PublisherKind is set to DataTransferPublisher.
// See: WithPublisherKind.
func WithTopic(t *pubsub.Topic) Option {
	return func(o *options) error {
		o.pubTopic = t
		return nil
	}
}

// WithHost specifies the host to which the provider engine belongs.
// If unspecified, a host is created automatically.
// See: libp2p.New.
//
// Without WithProvider, the host's ID is the provider's ID, and the host's
// private key signs its advertisements. Without WithHost and WithProvider,
// the provider's ID is the publisher's ID.
func WithHost(h host.Host) Option {
	return func(o *options) error {
		o.h = h
		return nil
	}
}

// WithDatastore sets the datastore that is used by the engine to store advertisements.
// If unspecified, an ephemeral in-memory datastore is used.
// See: datastore.NewMapDatastore.
func WithDatastore(ds datastore.Batching) Option {
	return func(o *options) error {
		o.ds = ds
		return nil
	}
}

// WithRetrievalAddrs sets the addresses that specify where to get the content corresponding to an
// indexing advertisement.
// If unspecified, the libp2p host listen addresses are used.
// See: WithHost.
func WithRetrievalAddrs(addrs ...string) Option {
	return func(o *options) error {
		if len(addrs) != 0 {
			maddrs := make([]multiaddr.Multiaddr, len(addrs))
			for i, a := range addrs {
				var err error
				maddrs[i], err = multiaddr.NewMultiaddr(a)
				if err != nil {
					return fmt.Errorf("bad multiaddr %q: %w", a, err)
				}
			}
			o.provider.Addrs = maddrs
		}
		return nil
	}
}

// WithRetrievalPeerID sets the peerID of where to get the content corresponding to an indexing advertisement.
// If unspecified, the libp2p host peer ID are used.
// See: WithHost
func WithRetrievalPeerID(peerID string) Option {
	return func(o *options) error {
		if len(peerID) != 0 {
			pId, err := peer.Decode(peerID)
			if err != nil {
				return fmt.Errorf("bad peer ID %q: %w", peerID, err)
			}
			o.provider.ID = pId
		}
		return nil
	}
}

func WithSyncPolicy(syncPolicy *policy.Policy) Option {
	return func(o *options) error {
		o.syncPolicy = syncPolicy
		return nil
	}
}

// WithProvider sets the peer and addresses for the provider to put in indexing advertisements.
// This value overrides `WithRetrievalAddrs`. The engine must have the
// provider's key, given with WithProviderKeys, unless the provider is the
// engine's own identity or WithUnsafeSignWithPublisherKey is set; otherwise New
// returns provider.ErrNoProviderKey.
func WithProvider(provider peer.AddrInfo) Option {
	return func(o *options) error {
		o.provider = provider
		return nil
	}
}

// WithProviderKeys adds the private keys of providers that the engine
// publishes advertisements for, other than the provider of the engine's own
// key. An advertisement is signed by the key of its provider, so the engine
// publishes advertisements only for providers whose keys it has. Each key's
// provider ID is derived from its public key.
func WithProviderKeys(keys ...crypto.PrivKey) Option {
	return func(o *options) error {
		if o.providerKeys == nil {
			o.providerKeys = make(map[peer.ID]crypto.PrivKey, len(keys))
		}
		for _, key := range keys {
			if key == nil {
				return errors.New("nil provider key")
			}
			id, err := peer.IDFromPrivateKey(key)
			if err != nil {
				return fmt.Errorf("cannot get peer ID from provider key: %w", err)
			}
			o.providerKeys[id] = key
		}
		return nil
	}
}

// WithUnsafeSignWithPublisherKey makes the engine sign advertisements for
// providers it has no key for with the publisher's key, as index-provider did
// before it required the provider's key.
//
// This is not safe, and it does not conform to the IPNI specification: an
// advertisement must be signed by its provider. Indexers reject
// advertisements signed this way, unless they are explicitly configured to
// accept this publisher for the provider. The option exists only so that
// providers that already publish this way keep working until they sign with
// their own keys, and it will be removed.
func WithUnsafeSignWithPublisherKey(enable bool) Option {
	return func(o *options) error {
		o.unsafeSignWithPublisherKey = enable
		return nil
	}
}

// WithPublisherPrivateKey sets the publisher's private key. It signs the head
// of the advertisement chain, and the advertisements of the provider with the
// same ID; advertisements for other providers need their keys, given with
// WithProviderKeys. Without this option, the private key of the engine's
// libp2p host is used.
//
// With this option, the engine also needs WithHost, WithProvider or
// WithRetrievalAddrs. Otherwise New fails: the provider's addresses would be
// those of a new host, with another peer ID.
func WithPublisherPrivateKey(key crypto.PrivKey) Option {
	return func(o *options) error {
		o.publisherKey = key
		return nil
	}
}

// WithPrivateKey sets the publisher's private key.
//
// Deprecated: Use WithPublisherPrivateKey.
//
//go:fix inline
func WithPrivateKey(key crypto.PrivKey) Option {
	return WithPublisherPrivateKey(key)
}

// WithDirectAnnounce sets indexer URLs to send direct HTTP announcements to.
func WithDirectAnnounce(announceURLs ...string) Option {
	return func(o *options) error {
		for _, urlStr := range announceURLs {
			u, err := url.Parse(urlStr)
			if err != nil {
				return err
			}
			o.announceURLs = append(o.announceURLs, u)
		}
		return nil
	}
}

// WithPubsubAnnounce configures whether or not announcements are send via
// gossip pubsub. Default is true if this option is not specified.
func WithPubsubAnnounce(enable bool) Option {
	return func(o *options) error {
		o.pubsubAnnounce = enable
		return nil
	}
}

// WithExtraGossipData supplies extra data to include in the pubsub
// announcement. Note that this option only takes effect if pubsub
// announcements are enabled.
func WithExtraGossipData(extraData []byte) Option {
	return func(o *options) error {
		if len(extraData) != 0 {
			// Make copy for safety.
			o.pubsubExtraGossipData = make([]byte, len(extraData))
			copy(o.pubsubExtraGossipData, extraData)
		}
		return nil
	}
}

// WithStorageReadOpenerErrorHook allows the calling applicaiton to invoke a custom piece logic whenever a storage read opener error occurs.
// For example the calling application can delete corrupted / create a new advertisement if the datastore was corrupted for some reason.
// The calling application can return ipld.ErrNotFound{} to indicate IPNI that this advertisement should be skipped without halting processing of the rest of the chain.
func WithStorageReadOpenerErrorHook(hook func(ipld.LinkContext, ipld.Link, error) error) Option {
	return func(o *options) error {
		o.storageReadOpenerErrorHook = hook
		return nil
	}
}
