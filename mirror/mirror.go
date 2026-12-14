package mirror

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-datastore"
	logging "github.com/ipfs/go-log/v2"
	"github.com/ipld/go-ipld-prime"
	"github.com/ipld/go-ipld-prime/datamodel"
	"github.com/ipld/go-ipld-prime/linking"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	"github.com/ipni/go-libipni/announce"
	"github.com/ipni/go-libipni/announce/p2psender"
	"github.com/ipni/go-libipni/dagsync"
	"github.com/ipni/go-libipni/dagsync/ipnisync"
	"github.com/ipni/go-libipni/ingest/schema"
	provider "github.com/ipni/index-provider"
	"github.com/ipni/index-provider/engine/chunker"
	"github.com/ipni/index-provider/internal/adsig"
	"github.com/ipni/index-provider/metrics"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var log = logging.Logger("provider/mirror")

// ErrChangesAd signals that mirroring would change an advertisement: remap
// its entries, link it to another previous advertisement, or re-sign it. A
// changed advertisement needs a new signature from its provider. Without the
// provider's key, given with WithProviderKeys, the mirror refuses to change
// it, unless WithUnsafeSignWithPublisherKey is set. The record of each
// extended provider of a changed advertisement needs a new signature from that
// extended provider too.
//
// The mirror does not copy an original advertisement that is not signed by
// its provider either, or that has an extended provider whose record is not
// signed by that extended provider, unless WithUnsafeSignWithPublisherKey is
// set; it returns provider.ErrNotSignedByProvider for it.
var ErrChangesAd = errors.New("mirror cannot change an advertisement signed by its provider")

// Mirror provides the ability to mirror the advertisement chain of an existing provider, with
// options to restructure entries as EntryChunk chain or HAMT.
//
// Additionally, a mirror can also serve as a CDN for the original advertisement chain and its
// entries. It exposes a GraphSync publisher endpoint from which ad chain can be synced.
type Mirror struct {
	*options
	source  peer.AddrInfo
	sub     *dagsync.Subscriber
	pub     dagsync.Publisher
	ls      ipld.LinkSystem
	chunker *chunker.CachedEntriesChunker
	cancel  context.CancelFunc
	senders []announce.Sender
}

// New instantiates a new Mirror that mirrors ad chain from the given source provider.
//
// See: Mirror.Start, Mirror.Shutdown.
func New(ctx context.Context, source peer.AddrInfo, o ...Option) (*Mirror, error) {
	opts, err := newOptions(o...)
	if err != nil {
		return nil, err
	}

	m := &Mirror{
		options: opts,
		source:  source,
		ls:      cidlink.DefaultLinkSystem(),
	}
	m.ls.StorageReadOpener = m.storageReadOpener
	m.ls.StorageWriteOpener = m.storageWriteOpener

	// Do not bother instantiating chunker if there is no entries remapping to be done.
	if m.remapEntriesEnabled() {
		if m.chunker, err = chunker.NewCachedEntriesChunker(
			ctx, opts.ds,
			opts.chunkCacheCap,
			opts.chunkerFunc,
			opts.chunkCachePurge); err != nil {
			return nil, err
		}
	}

	// Create ipnisync publisher. If m.httpListenAddr has a value, then mirror
	// will serve over HTTP on that address. If there is a libp2p Host, then
	// the mirror will serve HTTP over libp2p using that Host.
	m.pub, err = ipnisync.NewPublisher(m.ls, m.privKey,
		ipnisync.WithHTTPListenAddrs(m.httpListenAddr),
		ipnisync.WithStreamHost(m.h),
		ipnisync.WithHeadTopic(m.topic))
	if err != nil {
		return nil, err
	}

	// TODO: If a mirror should send its own announcements, then pubsub senders
	// will need a storage provider ID, set as the sender's extra data, in
	// order to relayed through gateways. HTTP senders will new destination
	// URLs.
	p2pSender, err := p2psender.New(m.h, m.topic)
	if err != nil {
		return nil, fmt.Errorf("cannot create p2p pubsub announce sender for mirror: %w", err)
	}
	m.senders = append(m.senders, p2pSender)

	m.sub, err = dagsync.NewSubscriber(m.h, m.ls, dagsync.RecvAnnounce(m.topic))
	if err != nil {
		return nil, err
	}
	return m, nil
}

func (m *Mirror) Start() error {
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel

	go func() {
		ticker := time.NewTicker(m.syncInterval)
		defer ticker.Stop()

		// The ad the mirror is stopped at, and since when.
		var stuckAd cid.Cid
		var stuckSince time.Time

		for {
			var t time.Time
			select {
			case t = <-ticker.C:
			case <-ctx.Done():
				return
			}

			log := log.With("time", t)
			log.Info("checking for new advertisements")
			mc, err := m.getLatestOriginalAdCid(ctx)

			if err != nil {
				log.Errorw("failed to get the latest mirrored cid", "err", err)
				continue
			}
			log = log.With("latestMirroredCid", mc)

			var depthLimit int64
			var stopAtCid cid.Cid
			if cid.Undef.Equals(mc) {
				depthLimit = m.initAdRecurLimit
			} else {
				stopAtCid = mc
			}

			syncedAdCids, err := m.syncAds(ctx, stopAtCid, depthLimit)
			if err != nil {
				log.Errorw("Failed to sync source", "err", err)
				continue
			}

			// The mirror stops at the first ad it fails to mirror, and tries it
			// again at the next check. Going on would link the next ad past the
			// failed one, and so change the chain its provider signed. Each
			// mirrored ad is stored as the latest original with its copy.
			failedAd := cid.Undef
			for _, adCid := range syncedAdCids {
				start := time.Now()
				err := m.mirror(ctx, adCid)
				if err != nil {
					metrics.Mirror.ProcessDuration.Record(ctx,
						time.Since(start).Milliseconds(),
						metric.WithAttributeSet(attribute.NewSet(metrics.Attributes.StatusFailure)),
					)
					// TODO codify the errors and use the error code as an additional attribute in metrics.
					if hint := stuckHint(err); hint != "" {
						log.Errorw("Failed to mirror ad; stopping until the next check", "cid", adCid, "err", err, "hint", hint)
					} else {
						log.Errorw("Failed to mirror ad; stopping until the next check", "cid", adCid, "err", err)
					}
					failedAd = adCid
					break
				}

				metrics.Mirror.ProcessDuration.Record(
					ctx,
					time.Since(start).Milliseconds(),
					metric.WithAttributeSet(attribute.NewSet(metrics.Attributes.StatusSuccess)),
				)
			}
			if failedAd != stuckAd {
				stuckAd, stuckSince = failedAd, time.Now()
			}

			if stuckAd != cid.Undef {
				metrics.Mirror.StuckDuration.Record(ctx, int64(time.Since(stuckSince).Seconds()))
			} else {
				metrics.Mirror.StuckDuration.Record(ctx, 0)
			}
		}
	}()

	return nil
}

func (m *Mirror) Shutdown() error {
	if m.cancel != nil {
		m.cancel()
	}
	return nil
}

func (m *Mirror) PublisherAddrs() []multiaddr.Multiaddr {
	return m.pub.Addrs()
}

func (m *Mirror) mirror(ctx context.Context, adCid cid.Cid) error {
	log := log.With("originalAd", adCid)
	ad, err := m.loadAd(ctx, adCid)
	if err != nil {
		return err
	}
	if err := ad.Validate(); err != nil {
		log.Errorw("Original ad is invalid", "err", err)
		return err
	}

	origSigner, err := ad.VerifySignature()
	if err != nil {
		log.Errorw("Original ad signature verification failed", "err", err)
		return err
	}
	log = log.With("originalSigner", origSigner)
	provID, err := peer.Decode(ad.Provider)
	if err != nil {
		log.Errorw("Original ad has an invalid provider", "provider", ad.Provider, "err", err)
		return fmt.Errorf("ad %s has an invalid provider: %w", adCid, err)
	}
	// The mirror copies a genuine chain: each ad signed by its provider. Only
	// in unsafe mode does it copy ads signed by another key.
	signedByProvider := origSigner == provID
	if !signedByProvider && !m.unsafeSignWithPublisherKey {
		log.Errorw("Original ad is not signed by its provider", "provider", provID)
		return fmt.Errorf("ad %s, provider %s, signer %s: %w", adCid, provID, origSigner, provider.ErrNotSignedByProvider)
	}
	err = adsig.CheckExtendedProviders(ad, origSigner, func(signer, p peer.ID) bool {
		return signer == p || m.unsafeSignWithPublisherKey
	})
	if err != nil {
		log.Errorw("Original ad has an extended provider not signed by its provider", "err", err)
		return fmt.Errorf("ad %s: %w", adCid, err)
	}

	var adChanged bool
	// Mirror link to previous ad.
	wasPreviousID := ad.PreviousID
	prevMirroredAdCid, err := m.getLatestMirroredAdCid(ctx)
	if err != nil {
		log.Errorw("Failed to get latest mirrored ad", "err", err)
		return err
	} else if !cid.Undef.Equals(prevMirroredAdCid) {
		// Only override the original previousID link if there is a previously mirrored ad.
		// This means that if mirroring starts from a partial original ad chain, the original link
		// to previous ad will be preserved even though the ad that corresponds to it is not hosted
		// by the mirror.
		ad.PreviousID = cidlink.Link{Cid: prevMirroredAdCid}
	}
	adChanged = wasPreviousID != ad.PreviousID

	// Mirror link to entries.
	wasEntries := ad.Entries
	entriesCid := ad.Entries.(cidlink.Link).Cid
	if !ad.IsRm {
		switch entriesCid {
		case cid.Undef:
			// advertisement is invalid? entries CID should never be cid.Undef for non-removal ads.
			return errors.New("entries link is cid.Undef")
		case schema.NoEntries.Cid:
			// Nothing to do.
		default:
			if len(m.source.Addrs) == 0 {
				return errors.New("no address for source")
			}
			err = m.sub.SyncEntries(ctx, m.source, entriesCid, dagsync.ScopedDepthLimit(m.entriesRecurLimit))
			if err != nil {
				log.Errorw("Failed to sync entries", "cid", entriesCid, "err", err)
				return err
			}
			ad.Entries, err = m.remapEntries(ctx, ad.Entries)
			if err != nil {
				return err
			}
		}
	}
	adChanged = adChanged || wasEntries != ad.Entries

	// A changed ad needs a new signature from its provider. Only in unsafe
	// mode does the mirror sign it with its own key, the publisher's.
	if m.alwaysReSignAds || adChanged {
		key, haveProviderKey := m.providerKeys[provID]
		switch {
		case haveProviderKey && signedByProvider:
		// The provider's key signs again only an ad its provider signed. An ad
		// signed by another key, copied in unsafe mode, must not come out
		// signed by the provider: the mirror does not repair a chain, which
		// would need a policy of who may sign for whom.

		case m.unsafeSignWithPublisherKey:
			key = m.h.Peerstore().PrivKey(m.h.ID())

		default:
			log.Errorw("Mirroring would change the ad", "previousID", ad.PreviousID, "entries", ad.Entries)
			return fmt.Errorf("mirroring ad %s: %w", adCid, ErrChangesAd)
		}

		if ad.ExtendedProvider == nil {
			if err := ad.Sign(key); err != nil {
				return err
			}
		} else if err := m.signWithExtendedProviders(ad, key); err != nil {
			return fmt.Errorf("mirroring ad %s: %w", adCid, err)
		}
	}

	// Sanity check that mirrored ad is still valid.
	// At this moment in time ad validation just checks the max size of metadata and context ID
	// neither of which should have been modified by mirroring.
	// Nevertheless, validate the mirrored ad since ad validation logic may (and perhaps should)
	// become more selective to check the fields that may be modified by mirroring like the
	// entries link.
	if err := ad.Validate(); err != nil {
		return err
	}

	node, err := ad.ToNode()
	if err != nil {
		return err
	}
	mirroredAdLink, err := m.ls.Store(ipld.LinkContext{Ctx: ctx}, schema.Linkproto, node)
	if err != nil {
		return err
	}

	mirroredAdCid := mirroredAdLink.(cidlink.Link).Cid
	if err = m.setLatestAdCids(ctx, adCid, mirroredAdCid); err != nil {
		return err
	}

	m.pub.SetRoot(mirroredAdCid)
	// The ad is mirrored. A failed announcement must not make the mirror
	// mirror it again; the next announcement covers it.
	if err = announce.Send(ctx, mirroredAdCid, m.pub.Addrs(), m.senders...); err != nil {
		log.Warnw("Failed to announce mirrored ad", "mirroredAdCid", mirroredAdCid, "err", err)
	}
	log.Infow("Mirrored successfully", "originalAdCid", adCid, "mirroredAdCid", mirroredAdCid)
	return nil
}

// signWithExtendedProviders signs the changed ad with key, and the record of
// each extended provider again with that provider's key. As with the ad
// itself, a provider's key signs only a record its provider signed. In unsafe
// mode, the mirror's own key signs the records of the other providers;
// otherwise it returns ErrChangesAd for them. The record of the ad's own
// provider is signed with key.
func (m *Mirror) signWithExtendedProviders(ad *schema.Advertisement, key crypto.PrivKey) error {
	keys := make(map[string]crypto.PrivKey, len(ad.ExtendedProvider.Providers))
	for _, ep := range ad.ExtendedProvider.Providers {
		if ep.ID == ad.Provider {
			continue
		}
		epID, err := peer.Decode(ep.ID)
		if err != nil {
			return fmt.Errorf("invalid extended provider %q: %w", ep.ID, err)
		}
		signer, err := adsig.RecordSigner(ep)
		if err != nil {
			return fmt.Errorf("invalid signature of extended provider %s: %w", epID, err)
		}
		epKey, haveKey := m.providerKeys[epID]
		switch {
		case haveKey && signer == epID:
		case m.unsafeSignWithPublisherKey:
			epKey = m.h.Peerstore().PrivKey(m.h.ID())
		default:
			return fmt.Errorf("no key for extended provider %s: %w", epID, ErrChangesAd)
		}
		keys[ep.ID] = epKey
	}
	return ad.SignWithExtendedProviders(key, func(id string) (crypto.PrivKey, error) {
		return keys[id], nil
	})
}

func (m *Mirror) storageReadOpener(lctx linking.LinkContext, lnk datamodel.Link) (io.Reader, error) {
	if lnk == schema.NoEntries {
		return nil, errors.New("no-entries CID is not retrievable")
	}
	ctx := lctx.Ctx
	c := lnk.(cidlink.Link).Cid

	val, err := m.ds.Get(ctx, datastore.NewKey(lnk.Binary()))
	if err != nil && err != datastore.ErrNotFound {
		return nil, err
	}
	if len(val) != 0 {
		// Do not discriminate by what the link point to; both old ads old entries and new entries.
		// This makes the mirror act as CDN for the original ad chain too.
		return bytes.NewBuffer(val), err
	}

	// If remapping entries is not enabled then we do not have the blocks asked for.
	if !m.remapEntriesEnabled() {
		return nil, datastore.ErrNotFound
	}

	b, err := m.chunker.GetRawCachedChunk(ctx, lnk)
	if err != nil {
		return nil, err
	}

	if b == nil {
		orig, err := m.getOriginalEntriesLinkFromMirror(ctx, lnk)
		if err != nil {
			log.Errorw("Failed to get original entries link from mirror link", "link", lnk, "err", err)
			return nil, err
		}
		mhi, err := m.loadEntries(ctx, orig)
		if err != nil {
			return nil, err
		}
		chunkedLink, err := m.chunker.Chunk(ctx, mhi)
		if err != nil {
			return nil, err
		}
		if chunkedLink != lnk {
			// TODO the chunker must have changed. Nothing to do; error out.
			return nil, errors.New("chunked link does not match the mapping to original entry")
		}
	} else {
		log.Debugw("Found cache entry for CID", "cid", c)
	}

	// FIXME: under high concurrency or small capacity it is likely enough for the cached entry to
	//        get evicted before we get the chance to read it back. This is true in the current
	//        engine implementation too.
	val, err = m.chunker.GetRawCachedChunk(ctx, lnk)
	if err != nil {
		log.Errorf("Error fetching cached list for CID (%s): %s", c, err)
		return nil, err
	}
	if len(val) == 0 {
		return nil, datastore.ErrNotFound
	}
	return bytes.NewBuffer(val), nil
}

func (m *Mirror) storageWriteOpener(lctx linking.LinkContext) (io.Writer, linking.BlockWriteCommitter, error) {
	buf := bytes.NewBuffer(nil)
	return buf, func(lnk ipld.Link) error {
		return m.ds.Put(lctx.Ctx, datastore.NewKey(lnk.Binary()), buf.Bytes())
	}, nil
}

func (m *Mirror) remapEntries(ctx context.Context, original ipld.Link) (ipld.Link, error) {
	if !m.remapEntriesEnabled() {
		return original, nil
	}
	// Check if remapping should be skipped when the original entry kind matches the target kind.
	if m.skipRemapOnEntriesTypeMatch {
		entriesType, err := m.getEntriesPrototype(ctx, original)
		if err != nil {
			return nil, err
		}
		if entriesType == m.entriesRemapPrototype {
			return original, nil
		}
	}

	// Load the entries as multihash iterator.
	mhi, err := m.loadEntries(ctx, original)
	if err != nil {
		return nil, err
	}
	// Use the chunker mechanism to re-generate entries as it supports both entry chunk chan and
	// HAMT.
	mirroredEntriesLink, err := m.chunker.Chunk(ctx, mhi)
	if err != nil {
		return nil, err
	}
	// Store a mapping between the remapped entries link and the original link.
	// The remapping is used to load the original content in case it needs to be regenerated
	// as a result of entry chunk cache eviction.
	if err := m.setMirroredEntriesLink(ctx, mirroredEntriesLink, original); err != nil {
		return nil, err
	}
	return mirroredEntriesLink, nil
}

func (m *Mirror) syncAds(ctx context.Context, stopAtCid cid.Cid, depthLimit int64) ([]cid.Cid, error) {
	if len(m.source.Addrs) == 0 {
		return nil, errors.New("no address for source")
	}
	startSync := time.Now()
	var syncedAdCids []cid.Cid
	// The mirror stops at the latest original ad it mirrored, or else at the
	// depth limit, never at the latest ad dagsync synced: an ad the mirror
	// failed to mirror must be synced again, to be tried again.
	_, err := m.sub.SyncAdChain(ctx, m.source, dagsync.WithStopAdCid(stopAtCid), dagsync.WithAdsResync(true),
		dagsync.ScopedDepthLimit(depthLimit),
		dagsync.ScopedBlockHook(func(id peer.ID, c cid.Cid, actions dagsync.SegmentSyncActions) {
			// TODO: set actions next segment link to ad previous id if it is present. For
			//      now segmentation is disabled.
			//       Here we could be encountering HAMT or Entry Chunk so picking the next
			//       CID is not trivial; we probably should not use segmentation for HAMT
			//       at all.

			// Prepend to the list since the mirroring should start from the oldest ad first.
			syncedAdCids = append([]cid.Cid{c}, syncedAdCids...)
		}),
		// Disable segmentation until the actions in hook are handled appropriately
		dagsync.ScopedSegmentDepthLimit(-1),
	)
	elapsedSync := time.Since(startSync)
	attr := metrics.Attributes.StatusSuccess
	if err != nil {
		attr = metrics.Attributes.StatusFailure
	}
	metrics.Mirror.SyncDuration.Record(ctx, elapsedSync.Milliseconds(), metric.WithAttributeSet(attribute.NewSet(attr)))
	return syncedAdCids, err
}

// stuckHint returns what an operator can do about a failure to mirror an ad
// that retrying cannot fix, or "" for other failures.
func stuckHint(err error) string {
	switch {
	case errors.Is(err, ErrChangesAd):
		return "the ad must be changed, which needs its provider's signature: give the mirror the provider's key " +
			"(WithProviderKeys, provider mirror --providerKeyPath), set WithUnsafeSignWithPublisherKey (--unsafeSignWithPublisherKey), " +
			"or start the mirror with an empty datastore to copy the chain again"
	case errors.Is(err, provider.ErrNotSignedByProvider):
		return "the source published an ad not signed by its provider, which the mirror does not copy; " +
			"set WithUnsafeSignWithPublisherKey (--unsafeSignWithPublisherKey) to copy it anyway"
	}
	return ""
}
