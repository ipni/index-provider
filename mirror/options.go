package mirror

import (
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	hamt "github.com/ipld/go-ipld-adl-hamt"
	"github.com/ipld/go-ipld-prime/schema"
	stischema "github.com/ipni/go-libipni/ingest/schema"
	"github.com/ipni/index-provider/engine/chunker"
	"github.com/libp2p/go-libp2p"
	p2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multicodec"
)

type (
	Option  func(*options) error
	options struct {
		h                           host.Host
		ds                          datastore.Batching
		syncInterval                time.Duration
		httpListenAddr              string
		initAdRecurLimit            int64
		entriesRecurLimit           int64
		chunkerFunc                 chunker.NewChunkerFunc
		chunkCacheCap               int
		chunkCachePurge             bool
		privKey                     p2pcrypto.PrivKey
		topic                       string
		skipRemapOnEntriesTypeMatch bool
		entriesRemapPrototype       schema.TypedPrototype
		alwaysReSignAds             bool
		unsafeSignWithPublisherKey  bool
		// providerKeys holds the private keys of providers whose
		// advertisements the mirror may change, by provider ID.
		providerKeys map[peer.ID]p2pcrypto.PrivKey
	}
)

// TODO: add options to restructure advertisements.
//       nft.storage advertisement chain is a good usecase, where remapping entries to say HAMT
//       probably won't make much difference. But combining ads to make a shorter chain will most
//       likely improve end-to-end ingestion latency.

func newOptions(o ...Option) (*options, error) {
	opts := options{
		chunkCacheCap:   1024,
		chunkCachePurge: false,
		topic:           "/indexer/ingest/mainnet",
		syncInterval:    10 * time.Minute,
	}
	for _, apply := range o {
		if err := apply(&opts); err != nil {
			return nil, err
		}
	}
	// An advertisement is signed by its provider. Without the provider's key
	// the mirror cannot change an advertisement, and copies each one as it
	// is.
	if opts.unsafeSignWithPublisherKey {
		log.Warn(
			"Mirror copies advertisements not signed by their provider, " +
				"and signs changed advertisements with its own key. " +
				"This does not conform to the IPNI specification, " +
				"and indexers may reject them.",
		)
	} else if (opts.remapEntriesEnabled() || opts.alwaysReSignAds) && len(opts.providerKeys) == 0 {
		return nil, ErrChangesAd
	}
	if opts.h == nil {
		var err error
		if opts.privKey == nil {
			opts.privKey, _, err = p2pcrypto.GenerateEd25519Key(rand.Reader)
			if err != nil {
				return nil, err
			}
		}
		if opts.h, err = libp2p.New(libp2p.Identity(opts.privKey)); err != nil {
			return nil, err
		}
	} else {
		peerIDFromPrivKey, err := peer.IDFromPrivateKey(opts.privKey)
		if err != nil {
			return nil, fmt.Errorf("could not get peer ID from private key: %w", err)
		}
		if opts.h.ID() != peerIDFromPrivKey {
			return nil, errors.New("host ID does not match ID from private key")
		}
	}
	if opts.ds == nil {
		opts.ds = dssync.MutexWrap(datastore.NewMapDatastore())
	}
	// TODO: Do not set this when libp2phttp available.
	if opts.httpListenAddr == "" {
		opts.httpListenAddr = "127.0.0.1:0"
	}
	return &opts, nil
}

func (o *options) remapEntriesEnabled() bool {
	// Use whether the chunker func is set or not as a flag to decide if entries should be remapped.
	return o.chunkerFunc != nil
}

// WithDatastore specifies the datastore used by the mirror to persist mirrored
// advertisements, their entries and other internal data. Defaults to an
// ephemeral in-memory datastore.
func WithDatastore(ds datastore.Batching) Option {
	return func(o *options) error {
		o.ds = ds
		return nil
	}
}

// WithHost specifies the libp2p host the mirror should be exposed on.
// If unspecified a host with default options and random identity is used.
func WithHost(h host.Host, privKey p2pcrypto.PrivKey) Option {
	return func(o *options) error {
		if h != nil && privKey == nil {
			return errors.New("if host is specified then private key must be specified")
		}
		o.h = h
		o.privKey = privKey
		return nil
	}
}

// WithEntryChunkRemapper remaps the entries from the original provider into schema.EntryChunkPrototype
// structure with the given chunk size.
// If unset, the original structure is mirrored without change.
//
// Remapping changes the advertisement, so the mirror signs it again with the
// key of its provider, given with WithProviderKeys. The mirror refuses to
// remap the advertisements of providers whose keys it does not have, and New
// returns ErrChangesAd when it has no provider keys at all.
//
// See: WithSkipRemapOnEntriesTypeMatch, WithHamtRemapper, WithProviderKeys.
func WithEntryChunkRemapper(chunkSize int) Option {
	return func(o *options) error {
		o.entriesRemapPrototype = stischema.EntryChunkPrototype
		o.chunkerFunc = chunker.NewChainChunkerFunc(chunkSize)
		return nil
	}
}

// WithHamtRemapper remaps the entries from the original provider into hamt.HashMapRootPrototype
// structure with the given bit-width and bucket size.
// If unset, the original structure is mirrored without change.
//
// Remapping changes the advertisement, so the mirror signs it again with the
// key of its provider, given with WithProviderKeys. The mirror refuses to
// remap the advertisements of providers whose keys it does not have, and New
// returns ErrChangesAd when it has no provider keys at all.
//
// See: WithSkipRemapOnEntriesTypeMatch, WithEntryChunkRemapper, WithProviderKeys.
func WithHamtRemapper(hashAlg multicodec.Code, bitwidth, bucketSize int) Option {
	return func(o *options) error {
		o.entriesRemapPrototype = hamt.HashMapRootPrototype
		o.chunkerFunc = chunker.NewHamtChunkerFunc(hashAlg, bitwidth, bucketSize)
		return nil
	}
}

// WithHTTPListenAddr sets the HTTP address:port for the http publisher to listen on.
func WithHTTPListenAddr(addr string) Option {
	return func(o *options) error {
		o.httpListenAddr = addr
		return nil
	}
}

// WithSkipRemapOnEntriesTypeMatch specifies weather to skip remapping entries if the original
// structure prototype matches the configured remap option.
// Note that setting this option without setting a remap option has no effect.
//
// See: WithEntryChunkRemapper, WithHamtRemapper.
func WithSkipRemapOnEntriesTypeMatch(s bool) Option {
	return func(o *options) error {
		o.skipRemapOnEntriesTypeMatch = s
		return nil
	}
}

// WithSyncInterval specifies the time interval at which the original provider is checked for new
// advertisements.
// If unset, the default time interval of 10 minutes is used.
func WithSyncInterval(interval time.Duration) Option {
	return func(o *options) error {
		o.syncInterval = interval
		return nil
	}
}

// WithInitialAdRecursionLimit specifies the recursion limit for the initial
// sync if no previous advertisements are mirrored by the mirror.
//
// There is no recursion limit if unset.
func WithInitialAdRecursionLimit(limit int64) Option {
	return func(o *options) error {
		o.initAdRecurLimit = limit
		return nil
	}
}

// WithEntriesRecursionLimit specifies the recursion limit for syncing the
// advertisement entries.
//
// There is no recursion limit if unset.
func WithEntriesRecursionLimit(limit int64) Option {
	return func(o *options) error {
		o.entriesRecurLimit = limit
		return nil
	}
}

// WithRemappedEntriesCacheCapacity sets the LRU cache capacity used to store the remapped
// advertisement entries. The capacity refers to the number of complete entries DAGs cached. The
// actual storage occupied by the cache depends on the shape of the DAGs.
// See: chunker.CachedEntriesChunker.
//
// This option has no effect if no entries remapper option is set.
// Defaults to 1024.
func WithRemappedEntriesCacheCapacity(c int) Option {
	return func(o *options) error {
		o.chunkCacheCap = c
		return nil
	}
}

// WithPurgeCachedEntries specifies whether to delete any cached entries on start-up.
// This option has no effect if no entries remapper option is set.
func WithPurgeCachedEntries(b bool) Option {
	return func(o *options) error {
		o.chunkCachePurge = b
		return nil
	}
}

// WithTopicName specifies the topi name on which the mirrored advertisements are announced.
func WithTopicName(t string) Option {
	return func(o *options) error {
		o.topic = t
		return nil
	}
}

// WithAlwaysReSignAds specifies whether every mirrored ad should be signed again,
// regardless of whether the advertisement content is changed as a result of mirroring or not.
// An advertisement is signed again with the key of its provider, given with WithProviderKeys;
// the mirror refuses to re-sign the advertisements of providers whose keys it does not have,
// and New returns ErrChangesAd when this option is set to true and it has no provider keys
// at all.
func WithAlwaysReSignAds(r bool) Option {
	return func(o *options) error {
		o.alwaysReSignAds = r
		return nil
	}
}

// WithProviderKeys adds the private keys of providers whose advertisements the
// mirror may change: remap their entries, link them to another previous
// advertisement, or sign them again with WithAlwaysReSignAds. A changed
// advertisement is signed again with the key of its provider, so it stays
// signed by its provider; the record of each of its extended providers is
// signed again with that extended provider's key. A key never signs an
// advertisement or record its provider did not sign. Each key's provider ID
// is derived from its public key.
func WithProviderKeys(keys ...p2pcrypto.PrivKey) Option {
	return func(o *options) error {
		if o.providerKeys == nil {
			o.providerKeys = make(map[peer.ID]p2pcrypto.PrivKey, len(keys))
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

// WithUnsafeSignWithPublisherKey makes the mirror behave as it did before it
// required advertisements to be signed by their provider: it copies
// advertisements signed by another key, and it signs the advertisements it
// changes, for providers whose keys it does not have, with its own key, the
// publisher's.
//
// This is not safe, and it does not conform to the IPNI specification: an
// advertisement must be signed by its provider, so that nobody can publish
// records in the name of a provider without its consent. Indexers reject
// advertisements signed this way, unless they are explicitly configured to
// accept this publisher for the provider. The option exists only so that
// mirrors that already work this way keep working, and it will be removed.
func WithUnsafeSignWithPublisherKey(enable bool) Option {
	return func(o *options) error {
		o.unsafeSignWithPublisherKey = enable
		return nil
	}
}
