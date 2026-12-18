package mirror_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-test/random"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	selectorparse "github.com/ipld/go-ipld-prime/traversal/selector/parse"
	"github.com/ipni/go-libipni/ingest/schema"
	"github.com/ipni/go-libipni/metadata"
	"github.com/ipni/index-provider/engine"
	"github.com/ipni/index-provider/engine/xproviders"
	"github.com/ipni/index-provider/internal/adsig"
	"github.com/ipni/index-provider/mirror"
	p2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testContextTimeout  = 10 * time.Second
	testEventualTimeout = testContextTimeout / 2
	testCheckInterval   = testEventualTimeout / 10
)

func newTestContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), testContextTimeout)
	t.Cleanup(cancel)
	return ctx
}

func TestMirror_PutAdIsMirrored(t *testing.T) {
	ctx := newTestContext(t)
	rnd := random.New()
	wantMhs := rnd.Multihashes(42)
	wantCtxID := []byte("fish")
	wantMetadata := metadata.Default.New(metadata.Bitswap{}, &metadata.GraphsyncFilecoinV1{
		PieceCID:     rnd.Cids(1)[0],
		VerifiedDeal: true,
	})

	te := &testEnv{}
	// Start original index provider
	te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher))

	// Publish an advertisement on original provider.
	originalAdCid := te.putAdOnSource(t, ctx, wantCtxID, wantMhs, wantMetadata)

	// Start a mirror for the original provider with reduced tick time for faster test turnaround.
	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second))

	// Eventually require some head ad CID at the mirror.
	var gotMirroredHeadCid cid.Cid
	var err error
	require.Eventually(t, func() bool {
		gotMirroredHeadCid, err = te.mirrorSyncer.GetHead(ctx)
		return err == nil && !cid.Undef.Equals(gotMirroredHeadCid)
	}, testEventualTimeout, testCheckInterval, "err: %v", err)

	// Assert mirrored correctly.
	te.requireAdChainMirroredRecursively(t, ctx, originalAdCid, gotMirroredHeadCid)
}

func TestMirror_MirrorsAdPublishedAfterStart(t *testing.T) {
	ctx := newTestContext(t)
	te := &testEnv{}
	te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher))
	md := metadata.Default.New(metadata.Bitswap{})
	rnd := random.New()
	ad1 := te.putAdOnSource(t, ctx, []byte("ad1"), rnd.Multihashes(1), md)
	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second))

	var head cid.Cid
	var err error
	require.Eventually(t, func() bool {
		head, err = te.mirrorSyncer.GetHead(ctx)
		return err == nil && head.Equals(ad1)
	}, testEventualTimeout, testCheckInterval, "err: %v", err)

	// The mirror picks up an ad published after it mirrored the first.
	ad2 := te.putAdOnSource(t, ctx, []byte("ad2"), rnd.Multihashes(1), md)
	require.Eventually(t, func() bool {
		head, err = te.mirrorSyncer.GetHead(ctx)
		return err == nil && head.Equals(ad2)
	}, testEventualTimeout, testCheckInterval, "err: %v, head: %s", err, head)
	te.requireAdChainMirroredRecursively(t, ctx, ad2, head)
}

func TestMirror_IsAlsoCdnForOriginalAds(t *testing.T) {
	ctx := newTestContext(t)
	md := metadata.Default.New(metadata.Bitswap{})

	te := &testEnv{}
	// Start original index provider
	te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher))

	rnd := random.New()

	// Publish a bunch of ads on the original provider
	ad1 := te.putAdOnSource(t, ctx, []byte("ad1"), rnd.Multihashes(3), md)
	ad2 := te.putAdOnSource(t, ctx, []byte("ad2"), rnd.Multihashes(4), md)
	ad3 := te.putAdOnSource(t, ctx, []byte("ad3"), rnd.Multihashes(5), md)
	ad4 := te.removeAdOnSource(t, ctx, []byte("ad1"))

	// Start a mirror for the original provider with reduced tick time for faster test turnaround.
	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second))

	// Eventually require all original ads to be retrievable from the mirror.
	var err error
	require.Eventually(t, func() bool {
		if err = te.mirrorSyncer.Sync(ctx, ad1, selectorparse.CommonSelector_MatchPoint); err != nil {
			return false
		}
		if err = te.mirrorSyncer.Sync(ctx, ad2, selectorparse.CommonSelector_MatchPoint); err != nil {
			return false
		}
		if err = te.mirrorSyncer.Sync(ctx, ad3, selectorparse.CommonSelector_MatchPoint); err != nil {
			return false
		}
		if err = te.mirrorSyncer.Sync(ctx, ad4, selectorparse.CommonSelector_MatchPoint); err != nil {
			return false
		}
		return true
	}, testEventualTimeout, testCheckInterval, "err: %v", err)
}

func TestMirror_FormsExpectedAdChain(t *testing.T) {
	ctx := newTestContext(t)
	md := metadata.Default.New(metadata.Bitswap{})

	te := &testEnv{}
	// Start original index provider
	te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher))

	rnd := random.New()

	// Publish a bunch of ads on the original provider
	_ = te.putAdOnSource(t, ctx, []byte("ad1"), rnd.Multihashes(3), md)
	_ = te.putAdOnSource(t, ctx, []byte("ad2"), rnd.Multihashes(4), md)
	_ = te.putAdOnSource(t, ctx, []byte("ad3"), rnd.Multihashes(5), md)
	originalHeadAdCid := te.removeAdOnSource(t, ctx, []byte("ad1"))

	// Start a mirror for the original provider with reduced tick time for faster test turnaround.
	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second))

	// Await until the entire chain is mirrored; this is done by checking if the head mirrored ad
	// is a removal.
	var gotMirroredHeadAdCid cid.Cid
	var err error
	require.Eventually(t, func() bool {
		gotMirroredHeadAdCid, err = te.mirrorSyncer.GetHead(ctx)
		if err != nil || cid.Undef.Equals(gotMirroredHeadAdCid) {
			return false
		}
		ad, err := te.syncMirrorAd(ctx, gotMirroredHeadAdCid)
		if err != nil {
			return false
		}
		// The head ad should be a removal since that's the last ad published by the original
		// provider.
		return ad.IsRm
	}, testEventualTimeout, testCheckInterval, "err: %v", err)

	// Read each individual mirrored ad and assert it is mirrored as expected.
	te.requireAdChainMirroredRecursively(t, ctx, originalHeadAdCid, gotMirroredHeadAdCid)
}

func TestMirror_FormsExpectedAdChainRemap(t *testing.T) {
	tests := []struct {
		name          string
		mirrorOptions []mirror.Option
		// withSourceKey gives the mirror the key of the source's provider.
		withSourceKey bool
	}{
		{
			name: "unchanged",
		},
		// The options below change ads. They work with the provider's key, and
		// in unsafe mode.
		{
			name:          "provider_key_hamt_murmur_3_3",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.MURMUR3X64_64, 3, 3)},
			withSourceKey: true,
		},
		{
			name:          "provider_key_entry_chunk_1",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1)},
			withSourceKey: true,
		},
		{
			name:          "provider_key_entry_chunk_1000_reSign",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1000), mirror.WithAlwaysReSignAds(true)},
			withSourceKey: true,
		},
		{
			name:          "provider_key_reSign",
			mirrorOptions: []mirror.Option{mirror.WithAlwaysReSignAds(true)},
			withSourceKey: true,
		},
		{
			name:          "unsafe_hamt_murmur_3_3",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.MURMUR3X64_64, 3, 3), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
		{
			name:          "unsafe_hamt_id_3_1",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.IDENTITY, 3, 1), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
		{
			name:          "unsafe_entry_chunk_1",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
		{
			name:          "unsafe_entry_chunk_1000",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1000), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
		{
			name:          "unsafe_hamt_murmur_3_3_reSign",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.MURMUR3X64_64, 3, 3), mirror.WithAlwaysReSignAds(true), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
		{
			name:          "unsafe_hamt_id_3_1_reSign",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.IDENTITY, 3, 1), mirror.WithAlwaysReSignAds(true), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
		{
			name:          "unsafe_entry_chunk_1_reSign",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1), mirror.WithAlwaysReSignAds(true), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
		{
			name:          "unsafe_entry_chunk_1000_reSign",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1000), mirror.WithAlwaysReSignAds(true), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
		{
			name:          "unsafe_reSign",
			mirrorOptions: []mirror.Option{mirror.WithAlwaysReSignAds(true), mirror.WithUnsafeSignWithPublisherKey(true)},
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			//ctx := newTestContext(t)
			ctx, cancel := context.WithTimeout(context.Background(), testContextTimeout)
			defer cancel()

			md := metadata.Default.New(metadata.Bitswap{})

			te := &testEnv{}
			// Start original index provider
			te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher))

			rnd := random.New()

			// Publish a bunch of ads on the original provider
			_ = te.putAdOnSource(t, ctx, []byte("ad1"), rnd.Multihashes(1), md)
			_ = te.putAdOnSource(t, ctx, []byte("ad2"), rnd.Multihashes(400), md)
			_ = te.removeAdOnSource(t, ctx, []byte("ad1"))
			_ = te.putAdOnSource(t, ctx, []byte("ad3"), rnd.Multihashes(1), md)
			_ = te.putAdOnSource(t, ctx, []byte("ad4"), rnd.Multihashes(2), md)
			_ = te.removeAdOnSource(t, ctx, []byte("ad2"))
			originalHeadAdCid := te.putAdOnSource(t, ctx, []byte("ad5"), rnd.Multihashes(7), md)

			testCase.mirrorOptions = append(testCase.mirrorOptions, mirror.WithSyncInterval(time.Second))
			if testCase.withSourceKey {
				testCase.mirrorOptions = append(testCase.mirrorOptions, te.mirrorProviderKeys(te.sourceKey()))
			}
			te.startMirror(t, ctx, testCase.mirrorOptions...)

			// Await until the entire chain is mirrored; this is done by checking if the head mirrored ad
			// is a removal.
			var gotMirroredHeadAdCid cid.Cid
			var err error
			require.Eventually(t, func() bool {
				gotMirroredHeadAdCid, err = te.mirrorSyncer.GetHead(ctx)
				if err != nil || cid.Undef.Equals(gotMirroredHeadAdCid) {
					return false
				}
				// Check the context is the latest originally published ad context as a way to
				// assert that the entire ad chain is mirrored.
				var ad *schema.Advertisement
				ad, err = te.syncMirrorAd(ctx, gotMirroredHeadAdCid)
				return err == nil && string(ad.ContextID) == "ad5"
			}, testEventualTimeout, testCheckInterval, "err: %v", err)

			// Read each individual mirrored ad and assert it is mirrored as expected.
			te.requireAdChainMirroredRecursively(t, ctx, originalHeadAdCid, gotMirroredHeadAdCid)
		})
	}
}

// Without provider keys or unsafe mode, the mirror cannot change ads.
func TestMirror_RefusesOptionsThatChangeAds(t *testing.T) {
	tests := []struct {
		name          string
		mirrorOptions []mirror.Option
	}{
		{
			name:          "hamt_murmur_3_3",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.MURMUR3X64_64, 3, 3)},
		},
		{
			name:          "hamt_id_3_1",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.IDENTITY, 3, 1)},
		},
		{
			name:          "entry_chunk_1",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1)},
		},
		{
			name:          "entry_chunk_1000",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1000)},
		},
		{
			name:          "hamt_murmur_3_3_reSign",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.MURMUR3X64_64, 3, 3), mirror.WithAlwaysReSignAds(true)},
		},
		{
			name:          "hamt_id_3_1_reSign",
			mirrorOptions: []mirror.Option{mirror.WithHamtRemapper(multihash.IDENTITY, 3, 1), mirror.WithAlwaysReSignAds(true)},
		},
		{
			name:          "entry_chunk_1_reSign",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1), mirror.WithAlwaysReSignAds(true)},
		},
		{
			name:          "entry_chunk_1000_reSign",
			mirrorOptions: []mirror.Option{mirror.WithEntryChunkRemapper(1000), mirror.WithAlwaysReSignAds(true)},
		},
		{
			name:          "reSign",
			mirrorOptions: []mirror.Option{mirror.WithAlwaysReSignAds(true)},
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := newTestContext(t)
			_, err := mirror.New(ctx, peer.AddrInfo{}, testCase.mirrorOptions...)
			require.ErrorIs(t, err, mirror.ErrChangesAd)
		})
	}
}

// putAdsWithOneNotSignedByProvider publishes three ads on a source that
// signs with the publisher's key for providers it has no key for: the
// second ad, for another provider, is not signed by its provider.
func putAdsWithOneNotSignedByProvider(t *testing.T, ctx context.Context, te *testEnv) (ad1, ad2, ad3 cid.Cid, ad2ProviderKey p2pcrypto.PrivKey) {
	md := metadata.Default.New(metadata.Bitswap{})
	rnd := random.New()
	te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher), engine.WithUnsafeSignWithPublisherKey(true))
	ad1 = te.putAdOnSource(t, ctx, []byte("ad1"), rnd.Multihashes(1), md)
	otherID, otherKey, _ := random.Identity()
	te.setSourceMultihashes([]byte("ad2"), rnd.Multihashes(2))
	ad2, err := te.source.NotifyPut(ctx, &peer.AddrInfo{ID: otherID, Addrs: te.sourceHost.Addrs()}, []byte("ad2"), md)
	require.NoError(t, err)
	ad3 = te.putAdOnSource(t, ctx, []byte("ad3"), rnd.Multihashes(3), md)
	return ad1, ad2, ad3, otherKey
}

func TestMirror_StopsAtAdNotSignedByProvider(t *testing.T) {
	ctx := newTestContext(t)
	te := &testEnv{}
	ad1, _, _, _ := putAdsWithOneNotSignedByProvider(t, ctx, te)

	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second))

	// The second ad is refused, since its provider did not sign it.
	te.requireMirrorStaysAt(t, ctx, ad1)
}

// requireMirrorStaysAt requires the mirror to stop at the original ad, unchanged,
// and to stay there: it neither skips the ad after it nor links a later ad
// past it.
func (te *testEnv) requireMirrorStaysAt(t *testing.T, ctx context.Context, ad cid.Cid) {
	mirroredAt := func() error {
		latest, err := te.mirror.LatestOriginalAdCid(ctx)
		if err != nil {
			return err
		}
		head, err := te.mirrorSyncer.GetHead(ctx)
		if err != nil {
			return err
		}
		if !latest.Equals(ad) || !head.Equals(ad) {
			return fmt.Errorf("latest original %s and head %s, not %s", latest, head, ad)
		}
		return nil
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NoError(c, mirroredAt())
	}, testEventualTimeout, testCheckInterval)
	// The mirror checks the source every second.
	requireNoErrorOnTestGoroutine(t, 3*time.Second, testCheckInterval/2, mirroredAt)
}

// requireNoErrorOnTestGoroutine requires check to return no error each time
// it is called, every interval, for duration d. It calls check on the test's
// own goroutine. require.Never runs each check in a new goroutine and returns
// at the deadline without waiting for it, so a check could outlive the test
// and then log or fail after the test has completed.
func requireNoErrorOnTestGoroutine(t *testing.T, d, interval time.Duration, check func() error) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(interval) {
		require.NoError(t, check())
	}
}

func TestMirror_RetriesAdItFailedToMirror(t *testing.T) {
	for _, afterMirroredAd := range []bool{false, true} {
		t.Run(fmt.Sprintf("afterMirroredAd=%t", afterMirroredAd), func(t *testing.T) {
			ctx := newTestContext(t)
			md := metadata.Default.New(metadata.Bitswap{})
			rnd := random.New()
			te := &testEnv{}
			// The source caches the entries of one ad only, and builds the
			// others again from its lister when they are asked for.
			te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher), engine.WithEntriesCacheCapacity(1))
			stuckAt := cid.Undef
			if afterMirroredAd {
				stuckAt = te.putAdOnSource(t, ctx, []byte("ad0"), rnd.Multihashes(3), md)
			}
			ad1Mhs := rnd.Multihashes(3)
			te.putAdOnSource(t, ctx, []byte("ad1"), ad1Mhs, md)
			ad2 := te.putAdOnSource(t, ctx, []byte("ad2"), rnd.Multihashes(3), md)
			// The entries of ad1 are out of the cache, and the lister fails
			// for them for now, so the source cannot serve them.
			te.setSourceMultihashes([]byte("ad1"), nil)

			te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second))

			// The mirror stops before ad1, and does not mirror ad2 past it.
			stuck := func() error {
				latest, err := te.mirror.LatestOriginalAdCid(ctx)
				if err != nil {
					return err
				}
				if latest != stuckAt {
					return fmt.Errorf("latest original %s, not %s", latest, stuckAt)
				}
				return nil
			}
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				assert.NoError(c, stuck())
			}, testEventualTimeout, testCheckInterval)
			requireNoErrorOnTestGoroutine(t, 3*time.Second, testCheckInterval/2, stuck)

			// Once the source serves the entries again, the mirror tries ad1
			// again at its next check, and goes on to ad2.
			te.setSourceMultihashes([]byte("ad1"), ad1Mhs)
			var head cid.Cid
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				latest, err := te.mirror.LatestOriginalAdCid(ctx)
				if !assert.NoError(c, err) || !assert.Equal(c, ad2, latest) {
					return
				}
				head, err = te.mirrorSyncer.GetHead(ctx)
				assert.NoError(c, err)
			}, testEventualTimeout, testCheckInterval)
			te.requireAdChainMirroredRecursively(t, ctx, ad2, head)
		})
	}
}

func TestMirror_UnsafeCopiesAdNotSignedByProvider(t *testing.T) {
	ctx := newTestContext(t)
	te := &testEnv{}
	_, _, ad3, _ := putAdsWithOneNotSignedByProvider(t, ctx, te)

	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second), mirror.WithUnsafeSignWithPublisherKey(true))

	var head cid.Cid
	var err error
	require.Eventually(t, func() bool {
		head, err = te.mirrorSyncer.GetHead(ctx)
		return err == nil && head.Equals(ad3)
	}, testEventualTimeout, testCheckInterval, "err: %v", err)
	te.requireAdChainMirroredRecursively(t, ctx, ad3, head)
}

func TestMirror_ProviderKeyDoesNotSignAdNotSignedByProvider(t *testing.T) {
	ctx := newTestContext(t)
	te := &testEnv{}
	ad1, _, _, ad2ProviderKey := putAdsWithOneNotSignedByProvider(t, ctx, te)

	// The mirror has the keys of both providers.
	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second), te.mirrorProviderKeys(te.sourceKey(), ad2ProviderKey))

	// The second ad is still refused: its provider did not sign it, and the
	// mirror does not sign it with the provider's key in its place. Nor does
	// it link the third ad to the first, which would need a signature of a
	// chain its provider never signed.
	te.requireMirrorStaysAt(t, ctx, ad1)
}

func TestMirror_UnsafeSignsChangedAdNotSignedByProviderWithOwnKey(t *testing.T) {
	ctx := newTestContext(t)
	te := &testEnv{}
	_, _, ad3, ad2ProviderKey := putAdsWithOneNotSignedByProvider(t, ctx, te)

	// Remapping changes every ad. The mirror has the key of the second ad's
	// provider, who did not sign it, so it signs that ad with its own key.
	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second), mirror.WithEntryChunkRemapper(1),
		mirror.WithUnsafeSignWithPublisherKey(true), te.mirrorProviderKeys(ad2ProviderKey))

	var head cid.Cid
	var err error
	require.Eventually(t, func() bool {
		head, err = te.mirrorSyncer.GetHead(ctx)
		if err != nil || cid.Undef.Equals(head) {
			return false
		}
		var ad *schema.Advertisement
		ad, err = te.syncMirrorAd(ctx, head)
		return err == nil && string(ad.ContextID) == "ad3"
	}, testEventualTimeout, testCheckInterval, "err: %v", err)
	te.requireAdChainMirroredRecursively(t, ctx, ad3, head)
}

// putExtendedProviderAdsOnSource puts on the source an ad, and then an ad with
// an extended provider whose record is signed by epSigner. It returns the
// CIDs of both, and the extended provider's key.
func putExtendedProviderAdsOnSource(t *testing.T, ctx context.Context, te *testEnv, epSigner func(epKey p2pcrypto.PrivKey) p2pcrypto.PrivKey) (ad1, ad2 cid.Cid, epKey p2pcrypto.PrivKey) {
	bitswap := metadata.Default.New(metadata.Bitswap{})
	ad1 = te.putAdOnSource(t, ctx, []byte("ad1"), random.Multihashes(1), bitswap)

	epID, epKey, _ := random.Identity()
	md, err := bitswap.MarshalBinary()
	require.NoError(t, err)
	addrs := te.sourceHost.Addrs()
	ad, err := xproviders.NewAdBuilder(te.sourceHost.ID(), te.sourceKey(), addrs).
		WithExtendedProviders(xproviders.NewInfo(epID, epSigner(epKey), md, addrs)).
		WithLastAdID(ad1).
		BuildAndSign()
	require.NoError(t, err)
	ad2, err = te.source.Publish(ctx, *ad)
	require.NoError(t, err)
	return ad1, ad2, epKey
}

func TestMirror_DoesNotChangeAdWithoutExtendedProviderKey(t *testing.T) {
	ctx := newTestContext(t)
	te := &testEnv{}
	te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher))
	ad1, _, _ := putExtendedProviderAdsOnSource(t, ctx, te, func(epKey p2pcrypto.PrivKey) p2pcrypto.PrivKey { return epKey })

	// The mirror could sign the ad again with its provider's key, but it has
	// no key for the extended provider's record.
	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second), mirror.WithAlwaysReSignAds(true), te.mirrorProviderKeys(te.sourceKey()))

	// Signed again by the same key, the first ad is unchanged.
	te.requireMirrorStaysAt(t, ctx, ad1)
}

func TestMirror_SignsExtendedProviderRecordsAgain(t *testing.T) {
	tests := []struct {
		name string
		// The extended provider's record on the source is signed by its own
		// key, or else by the source's.
		recordSignedByProvider bool
		// The mirror has the extended provider's key.
		mirrorHasKey bool
		unsafe       bool
		// The mirrored record is signed by the extended provider, or else by
		// the mirror.
		wantSignedByProvider bool
	}{
		{name: "provider keys", recordSignedByProvider: true, mirrorHasKey: true, wantSignedByProvider: true},
		{name: "unsafe without the key", recordSignedByProvider: true, unsafe: true},
		{name: "unsafe with the key, record not signed by its provider", mirrorHasKey: true, unsafe: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := newTestContext(t)
			te := &testEnv{}
			te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher), engine.WithUnsafeSignWithPublisherKey(true))
			_, _, epKey := putExtendedProviderAdsOnSource(t, ctx, te, func(epKey p2pcrypto.PrivKey) p2pcrypto.PrivKey {
				if tt.recordSignedByProvider {
					return epKey
				}
				return te.sourceKey()
			})
			epID, err := peer.IDFromPrivateKey(epKey)
			require.NoError(t, err)

			keys := []p2pcrypto.PrivKey{te.sourceKey()}
			if tt.mirrorHasKey {
				keys = append(keys, epKey)
			}
			te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second), mirror.WithAlwaysReSignAds(true),
				mirror.WithUnsafeSignWithPublisherKey(tt.unsafe), te.mirrorProviderKeys(keys...))

			var mirrored *schema.Advertisement
			require.Eventually(t, func() bool {
				var head cid.Cid
				head, err = te.mirrorSyncer.GetHead(ctx)
				if err != nil || cid.Undef.Equals(head) {
					return false
				}
				mirrored, err = te.syncMirrorAd(ctx, head)
				return err == nil && mirrored.ExtendedProvider != nil
			}, testEventualTimeout, testCheckInterval, "err: %v", err)

			adSigner, err := mirrored.VerifySignature()
			require.NoError(t, err)
			require.Equal(t, te.sourceHost.ID(), adSigner)
			wantSigner := te.mirrorHost.ID()
			if tt.wantSignedByProvider {
				wantSigner = epID
			}
			for _, ep := range mirrored.ExtendedProvider.Providers {
				signer, err := adsig.RecordSigner(ep)
				require.NoError(t, err)
				if ep.ID == mirrored.Provider {
					require.Equal(t, adSigner, signer)
					continue
				}
				require.Equal(t, epID.String(), ep.ID)
				require.Equal(t, wantSigner, signer)
			}
		})
	}
}

func TestMirror_StopsAtExtendedProviderNotSignedByProvider(t *testing.T) {
	for _, unsafe := range []bool{false, true} {
		t.Run(fmt.Sprintf("unsafe=%t", unsafe), func(t *testing.T) {
			ctx := newTestContext(t)
			te := &testEnv{}
			te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher), engine.WithUnsafeSignWithPublisherKey(true))
			// The extended provider's record is signed by the source's key.
			ad1, ad2, _ := putExtendedProviderAdsOnSource(t, ctx, te, func(p2pcrypto.PrivKey) p2pcrypto.PrivKey { return te.sourceKey() })

			te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second), mirror.WithUnsafeSignWithPublisherKey(unsafe))

			if !unsafe {
				te.requireMirrorStaysAt(t, ctx, ad1)
				return
			}
			// Only in unsafe mode does the mirror copy the ad.
			te.requireMirrorStaysAt(t, ctx, ad2)
		})
	}
}

func TestMirror_PreviousIDIsPreservedOnStartFromPartialAdChain(t *testing.T) {
	ctx := newTestContext(t)
	md := metadata.Default.New(metadata.Bitswap{})

	te := &testEnv{}
	rnd := random.New()

	// Start source and publish 3 ads.
	te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher))
	originalACid := te.putAdOnSource(t, ctx, []byte("ad1"), rnd.Multihashes(1), md)
	originalBCid := te.putAdOnSource(t, ctx, []byte("ad2"), rnd.Multihashes(2), md)
	orignalHeadCid := te.putAdOnSource(t, ctx, []byte("ad3"), rnd.Multihashes(3), md)

	// Start mirror with maximum initial depth of 2.
	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second), mirror.WithInitialAdRecursionLimit(2))

	var gotMirroredHeadAdCid cid.Cid
	var err error
	require.Eventually(t, func() bool {
		gotMirroredHeadAdCid, err = te.mirrorSyncer.GetHead(ctx)
		if err != nil || cid.Undef.Equals(gotMirroredHeadAdCid) {
			return false
		}
		// Check the context is the latest originally published ad context as a way to
		// assert that the entire ad chain is mirrored.
		var ad *schema.Advertisement
		ad, err = te.syncMirrorAd(ctx, gotMirroredHeadAdCid)
		return err == nil && string(ad.ContextID) == "ad3"
	}, testEventualTimeout, testCheckInterval, "err: %v", err)

	// Load head and assert it is mirrored correctly.
	original, err := te.source.GetAdv(ctx, orignalHeadCid)
	require.NoError(t, err)
	mirrored, err := te.syncMirrorAd(ctx, gotMirroredHeadAdCid)
	require.NoError(t, err)
	te.requireAdMirrored(t, ctx, original, mirrored)

	// Load ad before head and assert it is mirrored
	original, err = te.source.GetAdv(ctx, originalBCid)
	require.NoError(t, err)
	mirrored, err = te.syncMirrorAd(ctx, mirrored.PreviousID.(cidlink.Link).Cid)
	require.NoError(t, err)
	te.requireAdMirrored(t, ctx, original, mirrored)

	// Assert mirrored previousID is same as original
	require.Equal(t, original.PreviousID, mirrored.PreviousID)

	// Assert the mirror does not store the earliest ad nor is a CDN for it.
	// Note that we can't explicitly assert not found error since the final error returned depends
	// entirely on the order of concurrent interactions and based on the intermittent CI failures it
	// is not reproducible.
	err = te.syncFromMirrorRecursively(ctx, mirrored.PreviousID.(cidlink.Link).Cid)
	require.NotNil(t, err)
	err = te.syncFromMirrorRecursively(ctx, originalACid)
	require.NotNil(t, err)
}

func TestMirror_MirrorsAdsIdenticallyWhenConfiguredTo(t *testing.T) {
	ctx := newTestContext(t)
	md := metadata.Default.New(metadata.Bitswap{})

	te := &testEnv{}
	rnd := random.New()

	// Start source and publish 3 ads.
	te.startSource(t, ctx, engine.WithPublisherKind(engine.Libp2pPublisher))
	_ = te.putAdOnSource(t, ctx, []byte("ad1"), rnd.Multihashes(1), md)
	_ = te.putAdOnSource(t, ctx, []byte("ad2"), rnd.Multihashes(2), md)
	_ = te.removeAdOnSource(t, ctx, []byte("ad1"))
	originalHeadCid := te.putAdOnSource(t, ctx, []byte("ad3"), rnd.Multihashes(3), md)

	te.startMirror(t, ctx, mirror.WithSyncInterval(time.Second), mirror.WithAlwaysReSignAds(false))

	var gotMirroredHeadAdCid cid.Cid
	var err error
	require.Eventually(t, func() bool {
		gotMirroredHeadAdCid, err = te.mirrorSyncer.GetHead(ctx)
		if err != nil || cid.Undef.Equals(gotMirroredHeadAdCid) {
			return false
		}
		// Check that head CID in mirror is the same as original head cid sicne ad chain must be
		// identical.
		_, err = te.syncMirrorAd(ctx, gotMirroredHeadAdCid)
		return err == nil && originalHeadCid.Equals(gotMirroredHeadAdCid)
	}, testEventualTimeout, testCheckInterval, "err: %v", err)

	// Load head and assert it is mirrored correctly. Note that since head CIDs
	// are equal it means the remaining ad chain must be the same since CIDs
	// are implicitly verified against the content.
	te.requireAdChainMirroredRecursively(t, ctx, originalHeadCid, gotMirroredHeadAdCid)
}
