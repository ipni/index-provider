package delegatedrouting_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"sort"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/ipfs/boxo/routing/http/client"
	"github.com/ipfs/boxo/routing/http/contentrouter"
	"github.com/ipfs/boxo/routing/http/server"
	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	"github.com/ipfs/go-test/random"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	"github.com/ipni/go-libipni/metadata"
	provider "github.com/ipni/index-provider"
	drouting "github.com/ipni/index-provider/delegatedrouting"
	"github.com/ipni/index-provider/engine"
	mock_provider "github.com/ipni/index-provider/mock"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
)

var (
	defaultMetadata metadata.Metadata = metadata.Default.New(metadata.Bitswap{})
)

func testNonceGen() []byte {
	return []byte{1, 2, 3, 4, 5}
}

func newAddrInfo(t *testing.T, pID peer.ID) *peer.AddrInfo {
	ma, err := multiaddr.NewMultiaddr("/ip4/0.0.0.0/tcp/5001")
	require.NoError(t, err)

	return &peer.AddrInfo{
		ID:    pID,
		Addrs: []multiaddr.Multiaddr{ma},
	}
}

// TestDelegatedRoutingMultihashLister verifies that multihash lister returns correct number of multihashes in deterministic order
func TestDelegatedRoutingMultihashLister(t *testing.T) {
	cids := make(map[cid.Cid]struct{})
	cids[newCid("test1")] = struct{}{}
	cids[newCid("test2")] = struct{}{}
	cids[newCid("test3")] = struct{}{}

	pID, _, _ := random.Identity()

	lister := &drouting.MultihashLister{
		CidFetcher: func(contextID []byte) (map[cid.Cid]struct{}, error) {
			if string(contextID) == "test" {
				return cids, nil
			}
			return nil, fmt.Errorf("unknown context id")
		},
	}

	iterator, err := lister.MultihashLister(context.Background(), pID, []byte("test"))

	require.NoError(t, err)
	mhs := make([]multihash.Multihash, 0, len(cids))
	for {
		next, err := iterator.Next()
		if err != nil {
			break
		}
		mhs = append(mhs, next)
	}

	require.Equal(t, 3, len(mhs))
	require.Equal(t, []multihash.Multihash{newCid("test1").Hash(), newCid("test2").Hash(), newCid("test3").Hash()}, mhs)
}

func TestRetryWithBackOffKeepsRetryingOnError(t *testing.T) {
	// this test verifies that RetryWithBackOff keeps retrying as long as an error is returned or until the max number of attenpts is reached
	start := time.Now()
	attempts := 0
	err := drouting.RetryWithBackoff(func() error {
		attempts++
		return fmt.Errorf("test")
	}, time.Second, 3)

	elapsed := time.Since(start)
	require.Equal(t, 3, attempts)
	// allow some error (1sec)
	require.True(t, elapsed-3*time.Second < time.Second)
	require.Equal(t, fmt.Errorf("test"), err)
}

func TestRetryWithBackOffStopsRetryingOnSuccess(t *testing.T) {
	start := time.Now()
	attempts := 0
	err := drouting.RetryWithBackoff(func() error {
		attempts++
		return nil
	}, time.Second, 3)

	elapsed := time.Since(start)
	require.Equal(t, 1, attempts)
	require.True(t, elapsed < time.Second)
	require.Nil(t, err)
}

func TestRetryWithBackOffStopsOnPermanentError(t *testing.T) {
	start := time.Now()
	attempts := 0
	err := drouting.RetryWithBackoff(func() error {
		attempts++
		return fmt.Errorf("wrapped: %w", provider.ErrNoProviderKey)
	}, time.Second, 3)

	require.Equal(t, 1, attempts)
	require.Less(t, time.Since(start), time.Second)
	require.ErrorIs(t, err, provider.ErrNoProviderKey)
}

// Without the provider's key, the engine cannot publish the provider's ads.
// That cannot change by retrying, so the listener does not retry.
func TestProvideWithoutProviderKeyDoesNotRetry(t *testing.T) {
	h, err := libp2p.New()
	require.NoError(t, err)
	pID, priv, _ := random.Identity()
	ctx := context.Background()

	// The engine is not given the provider's key.
	engine, err := engine.New(engine.WithHost(h), engine.WithPublisherKind(engine.Libp2pPublisher))
	require.NoError(t, err)
	require.NoError(t, engine.Start(ctx))
	defer engine.Shutdown()

	ip, err := drouting.New(ctx, engine, time.Hour, 2, 1000, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)
	client, server := createClientAndServer(t, ip, newAddrInfo(t, pID), priv)
	defer server.Close()

	// Two CIDs fill a chunk, and the third makes the listener publish it.
	// Retrying would take 5s and 10s more.
	start := time.Now()
	provideMany(t, client, ctx, []cid.Cid{newCid("test1"), newCid("test2"), newCid("test3")})
	require.Less(t, time.Since(start), 5*time.Second)

	c, _, err := engine.GetLatestAdv(ctx)
	require.NoError(t, err)
	require.Equal(t, cid.Undef, c, "no advertisement can be published without the provider's key")
}

// With WithAcceptedProvider, the listener accepts provide requests only for that
// provider, and rejects the others when they arrive rather than failing to
// publish their advertisements later. The advertisements carry the addresses
// from the provide requests, as without the option.
func TestProvideOnlyForAcceptedProvider(t *testing.T) {
	nodeID, nodeKey, _ := random.Identity()

	for _, tt := range []struct {
		name string
		// sharedIdentity runs the engine with the node's identity; otherwise
		// the engine has its own identity, and is given the node's key.
		sharedIdentity bool
	}{
		{name: "shared identity", sharedIdentity: true},
		{name: "provider key"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			engOpts := []engine.Option{engine.WithPublisherKind(engine.Libp2pPublisher)}
			if tt.sharedIdentity {
				h, err := libp2p.New(libp2p.Identity(nodeKey))
				require.NoError(t, err)
				engOpts = append(engOpts, engine.WithHost(h))
			} else {
				h, err := libp2p.New()
				require.NoError(t, err)
				engOpts = append(engOpts, engine.WithHost(h), engine.WithProviderKeys(nodeKey))
			}
			eng, err := engine.New(engOpts...)
			require.NoError(t, err)
			require.NoError(t, eng.Start(ctx))
			defer eng.Shutdown()

			ip, err := drouting.New(ctx, eng, time.Hour, 2, 1000, "", nil, datastore.NewMapDatastore(), testNonceGen,
				drouting.WithAcceptedProvider(nodeID))
			require.NoError(t, err)

			otherID, otherKey, _ := random.Identity()
			otherClient, otherServer := createClientAndServer(t, ip, newAddrInfo(t, otherID), otherKey)
			defer otherServer.Close()
			_, err = otherClient.ProvideBitswap(ctx, []cid.Cid{newCid("test1")}, time.Hour)
			require.ErrorContains(t, err, "isn't allowed")

			nodeInfo := newAddrInfo(t, nodeID)
			nodeClient, nodeServer := createClientAndServer(t, ip, nodeInfo, nodeKey)
			defer nodeServer.Close()
			// Two CIDs fill a chunk, and the third makes the listener publish it.
			provideMany(t, nodeClient, ctx, []cid.Cid{newCid("test1"), newCid("test2"), newCid("test3")})

			c, ad, err := eng.GetLatestAdv(ctx)
			require.NoError(t, err)
			require.NotEqual(t, cid.Undef, c)
			require.Equal(t, nodeID.String(), ad.Provider)
			require.Equal(t, []string{nodeInfo.Addrs[0].String()}, ad.Addresses)
			signer, err := ad.VerifySignature()
			require.NoError(t, err)
			require.Equal(t, nodeID, signer)
		})
	}
}

// An existing setup with a separate identity signed the node's advertisements
// with the publisher's key. Upgrading it by adding the node's key, with the
// same identity and datastores, continues the same chain: new advertisements,
// including removals of content advertised before, are signed by the node and
// link to the old head.
func TestUpgradeToProviderKeyContinuesChain(t *testing.T) {
	ttl := time.Second
	ctx := context.Background()
	_, pubKey, _ := random.Identity()
	nodeID, nodeKey, _ := random.Identity()
	pubID, err := peer.IDFromPrivateKey(pubKey)
	require.NoError(t, err)
	engDs := dssync.MutexWrap(datastore.NewMapDatastore())
	listenerDs := dssync.MutexWrap(datastore.NewMapDatastore())
	cid1, cid2, cid3 := newCid("test1"), newCid("test2"), newCid("test3")

	start := func(engOpts []engine.Option, listenerOpts ...drouting.Option) (*engine.Engine, *drouting.Listener, contentrouter.Client, func()) {
		h, err := libp2p.New(libp2p.Identity(pubKey))
		require.NoError(t, err)
		engOpts = append(engOpts, engine.WithHost(h), engine.WithDatastore(engDs), engine.WithPublisherKind(engine.Libp2pPublisher))
		eng, err := engine.New(engOpts...)
		require.NoError(t, err)
		require.NoError(t, eng.Start(ctx))
		l, err := drouting.New(ctx, eng, ttl, 2, 1000, "", nil, listenerDs, testNonceGen, listenerOpts...)
		require.NoError(t, err)
		client, server := createClientAndServer(t, l, newAddrInfo(t, nodeID), nodeKey)
		return eng, l, client, func() {
			server.Close()
			l.Shutdown()
			require.NoError(t, eng.Shutdown())
			require.NoError(t, h.Close())
		}
	}

	// Before the upgrade: the node's advertisements are signed by the
	// publisher, as index-provider did before v0.17.0.
	eng, _, client, stop := start([]engine.Option{engine.WithUnsafeSignWithPublisherKey(true)})
	// Two CIDs fill a chunk, and the third makes the listener publish it.
	provideMany(t, client, ctx, []cid.Cid{cid1, cid2, cid3})
	oldHead, oldAd, err := eng.GetLatestAdv(ctx)
	require.NoError(t, err)
	require.NotEqual(t, cid.Undef, oldHead)
	signer, err := oldAd.VerifySignature()
	require.NoError(t, err)
	require.Equal(t, pubID, signer)
	require.Equal(t, nodeID.String(), oldAd.Provider)
	stop()

	// After the upgrade: the same identity and datastores, with the node's key.
	eng, _, client, stop = start([]engine.Option{engine.WithProviderKeys(nodeKey)}, drouting.WithAcceptedProvider(nodeID))
	defer stop()
	// Once the old CIDs expire, providing one of them again removes the old
	// chunk and advertises the CID again.
	time.Sleep(ttl)
	provide(t, client, ctx, cid1)

	// Walk back from the new head to the old one. Every new advertisement is
	// signed by the node, and one of them removes the old chunk.
	head, ad, err := eng.GetLatestAdv(ctx)
	require.NoError(t, err)
	var newAds int
	var removed bool
	for head != oldHead {
		signer, err := ad.VerifySignature()
		require.NoError(t, err)
		require.Equal(t, nodeID, signer)
		require.Equal(t, nodeID.String(), ad.Provider)
		if ad.IsRm && string(ad.ContextID) == string(oldAd.ContextID) {
			removed = true
		}
		newAds++
		require.NotNil(t, ad.PreviousID, "the new advertisements must link to the old chain")
		head = ad.PreviousID.(cidlink.Link).Cid
		ad, err = eng.GetAdv(ctx, head)
		require.NoError(t, err)
	}
	require.NotZero(t, newAds)
	require.True(t, removed, "the old chunk must be removed by an advertisement signed by the node")
}

func TestProvideRoundtrip(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 2
	snapshotSize := 1000

	h, err := libp2p.New()
	require.NoError(t, err)
	pID, priv, _ := random.Identity()

	ctx := context.Background()

	engine, err := engine.New(
		engine.WithHost(h),
		engine.WithPublisherKind(engine.Libp2pPublisher),
		engine.WithProviderKeys(priv),
	)
	require.NoError(t, err)
	err = engine.Start(ctx)
	defer engine.Shutdown()
	require.NoError(t, err)

	ip, err := drouting.New(ctx, engine, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	errorClient, errorServer := createClientAndServer(t, ip, nil, nil)
	defer errorServer.Close()

	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	testCid4 := newCid("test4")
	testCid5 := newCid("test5")

	_, err = errorClient.ProvideBitswap(ctx, []cid.Cid{testCid1}, time.Hour)
	require.Error(t, err, "should get sync error on unsigned provide request.")
	errorServer.Close()

	client, server := createClientAndServer(t, ip, newAddrInfo(t, pID), priv)
	defer server.Close()

	provideMany(t, client, ctx, []cid.Cid{testCid1, testCid2})

	c, _, err := engine.GetLatestAdv(ctx)
	require.NoError(t, err)
	require.Equal(t, cid.Undef, c, "there should have been no advertisement published")

	// two more cids should have pushed the first ad through
	provideMany(t, client, ctx, []cid.Cid{testCid3, testCid4})

	c, firstAd, err := engine.GetLatestAdv(ctx)
	require.NoError(t, err)
	require.NotEqual(t, cid.Undef, c)
	require.NotNil(t, firstAd)
	require.Equal(t, firstAd.ContextID, generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen()))
	require.Nil(t, firstAd.PreviousID)

	// pushing the second ad through
	provide(t, client, ctx, testCid5)
	_, secondAd, err := engine.GetLatestAdv(ctx)
	require.NoError(t, err)
	require.NotNil(t, secondAd.PreviousID)
	require.Equal(t, secondAd.ContextID, generateContextID([]string{testCid3.String(), testCid4.String()}, testNonceGen()))
}

func TestProvideRoundtripWithRemove(t *testing.T) {
	ttl := time.Second
	chunkSize := 2
	snapshotSize := 1000

	h, err := libp2p.New()
	require.NoError(t, err)
	pID, priv, _ := random.Identity()
	ctx := context.Background()

	engine, err := engine.New(
		engine.WithHost(h),
		engine.WithPublisherKind(engine.Libp2pPublisher),
		engine.WithProviderKeys(priv),
	)
	require.NoError(t, err)
	err = engine.Start(ctx)
	defer engine.Shutdown()
	require.NoError(t, err)

	ip, err := drouting.New(ctx, engine, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	errorClient, errorServer := createClientAndServer(t, ip, nil, nil)
	defer errorServer.Close()

	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")

	_, err = errorClient.ProvideBitswap(ctx, []cid.Cid{testCid1}, time.Hour)
	require.Error(t, err, "should get sync error on unsigned provide request.")
	errorServer.Close()

	client, server := createClientAndServer(t, ip, newAddrInfo(t, pID), priv)
	defer server.Close()

	provideMany(t, client, ctx, []cid.Cid{testCid1, testCid2, testCid3})
	time.Sleep(ttl)
	provide(t, client, ctx, testCid1)

	_, replacementAd, err := engine.GetLatestAdv(ctx)
	require.NoError(t, err)
	require.NotNil(t, replacementAd)
	require.Equal(t, replacementAd.ContextID, generateContextID([]string{testCid1.String()}, testNonceGen()))
	require.False(t, replacementAd.IsRm)
	require.NotNil(t, replacementAd.PreviousID)

	rmAd, err := engine.GetAdv(ctx, replacementAd.PreviousID.(cidlink.Link).Cid)
	require.NoError(t, err)
	require.Equal(t, rmAd.ContextID, generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen()))
	require.True(t, rmAd.IsRm)
	require.NotNil(t, rmAd.PreviousID)

	firstAd, err := engine.GetAdv(ctx, rmAd.PreviousID.(cidlink.Link).Cid)
	require.NoError(t, err)
	require.NotNil(t, firstAd)
	require.Equal(t, firstAd.ContextID, generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen()))
	require.False(t, firstAd.IsRm)
	require.Nil(t, firstAd.PreviousID)
}

func TestAdvertiseTwoChunksWithOneCidInEach(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 1
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	ip, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, ip, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})
}

func TestAdvertiseUsingAddrsFromParameters(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 1
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()

	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	randomMultiaddr, err := multiaddr.NewMultiaddr("/ip4/0.0.0.0/tcp/1001")
	require.NoError(t, err)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(&peer.AddrInfo{ID: pID, Addrs: []multiaddr.Multiaddr{randomMultiaddr}}), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(&peer.AddrInfo{ID: pID, Addrs: []multiaddr.Multiaddr{randomMultiaddr}}), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	ip, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, pID.String(), []string{"/ip4/0.0.0.0/tcp/1001"}, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, ip, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})
}

// With a configured provider ID but no configured addresses, advertisements
// carry the addresses from the provide requests.
func TestAdvertiseUsingAddrsFromProvideRequest(t *testing.T) {
	pID, priv, _ := random.Identity()
	ctx := t.Context()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	mockEng := mock_provider.NewMockInterface(mc)
	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	ip, err := drouting.New(ctx, mockEng, time.Hour, 1, 1000, pID.String(), nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, ip, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2})
}

// When the advertisement of a chunk is not published, the chunk is deleted
// from the datastore, so that a restart does not load it as advertised.
func TestChunkNotPersistedWhenNotifyPutFails(t *testing.T) {
	pID, priv, _ := random.Identity()
	ctx := t.Context()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	mockEng := mock_provider.NewMockInterface(mc)
	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	// The error stands for any NotifyPut failure; a permanent one is not retried
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata)).
		Return(cid.Undef, provider.ErrNoProviderKey)

	ds := datastore.NewMapDatastore()
	listener, err := drouting.New(ctx, mockEng, time.Hour, 2, 1000, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	// Two CIDs fill a chunk, and the third makes the listener publish it
	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})
	listener.Shutdown()

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	restarted, err := drouting.New(ctx, mockEng, time.Hour, 2, 1000, "", nil, ds, testNonceGen)
	require.NoError(t, err)
	defer restarted.Shutdown()

	// A CID with a chunk counts as advertised and is not advertised again
	require.False(t, drouting.CidExist(ctx, restarted, testCid1, true))
	require.False(t, drouting.CidExist(ctx, restarted, testCid2, true))
	require.True(t, drouting.ChunkNotExist(ctx, restarted, []cid.Cid{testCid1, testCid2}, testNonceGen))
}

// A chunk whose context ID the engine does not know is dropped without
// retrying the removal, and its CIDs that have not expired are advertised in a
// replacement chunk.
func TestRemoveChunkUnknownToEngine(t *testing.T) {
	ttl := 3 * time.Second
	pID, priv, _ := random.Identity()
	ctx := t.Context()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	mockEng := mock_provider.NewMockInterface(mc)
	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen()))).
		Return(cid.Undef, provider.ErrContextIDNotFound)
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	listener, err := drouting.New(ctx, mockEng, ttl, 2, 1000, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)
	time.Sleep(2 * time.Second)
	provide(t, c, ctx, testCid2)
	time.Sleep(2 * time.Second)
	// Retrying the removal would take 5s and 10s more
	start := time.Now()
	provide(t, c, ctx, testCid3)
	require.Less(t, time.Since(start), 5*time.Second)

	require.True(t, drouting.CidNotExist(ctx, listener, testCid1))
	require.True(t, drouting.ChunkNotExist(ctx, listener, []cid.Cid{testCid1, testCid2}, testNonceGen))
	require.True(t, drouting.ChunkExists(ctx, listener, []cid.Cid{testCid2}, testNonceGen))
}

func TestProvideRegistersCidInDatastore(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 2
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)

	require.True(t, drouting.CidExist(ctx, listener, testCid1, false))

	// verifying that the CID has a current timestamp
	tt, err := drouting.GetCidTimestampFromDatastore(ctx, listener, testCid1)
	require.NoError(t, err)
	require.True(t, time.Since(tt) < time.Second)
	require.Equal(t, []cid.Cid{testCid1}, drouting.GetExpiryQueue(ctx, listener))
}

func TestCidsAreOrderedByArrivalInExpiryQueue(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 1000
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)
	provide(t, c, ctx, testCid2)
	provide(t, c, ctx, testCid3)
	require.Equal(t, []cid.Cid{testCid3, testCid2, testCid1}, drouting.GetExpiryQueue(ctx, listener))

	provide(t, c, ctx, testCid2)
	require.Equal(t, []cid.Cid{testCid2, testCid3, testCid1}, drouting.GetExpiryQueue(ctx, listener))
}

func TestFullChunkAdvertisedAndRegisteredInDatastore(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 2
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")

	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})

	require.True(t, drouting.CidExist(ctx, listener, testCid1, true))
	require.True(t, drouting.CidExist(ctx, listener, testCid2, true))
	require.True(t, drouting.CidExist(ctx, listener, testCid3, false))
	require.True(t, drouting.ChunkExists(ctx, listener, []cid.Cid{testCid1, testCid2}, testNonceGen))
	require.Equal(t, []cid.Cid{testCid3, testCid2, testCid1}, drouting.GetExpiryQueue(ctx, listener))
}

func TestRemovedChunkIsRemovedFromIndexes(t *testing.T) {
	ttl := time.Second
	chunkSize := 2
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2})
	time.Sleep(ttl)
	provide(t, c, ctx, testCid3)

	require.True(t, drouting.ChunkNotExist(ctx, listener, []cid.Cid{testCid1, testCid2}, testNonceGen))
	require.True(t, drouting.CidExist(ctx, listener, testCid3, false))
	require.True(t, drouting.CidNotExist(ctx, listener, testCid1))
	require.True(t, drouting.CidNotExist(ctx, listener, testCid2))
	require.Equal(t, []cid.Cid{testCid3}, drouting.GetExpiryQueue(ctx, listener))
}

func TestAdvertiseOneChunkWithTwoCidsInIt(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 2
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})
}

func TestDoNotReAdvertiseRepeatedCids(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 1
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)
	provide(t, c, ctx, testCid1)
	provide(t, c, ctx, testCid2)
	provide(t, c, ctx, testCid2)
	provide(t, c, ctx, testCid2)
}

func TestAdvertiseExpiredCidsIfProvidedAgain(t *testing.T) {
	ttl := time.Second
	chunkSize := 1
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)
	time.Sleep(time.Second)
	// by the time testCid2 gets published, testCid1 already expired that should geenrate a remove ad
	provide(t, c, ctx, testCid2)
	provide(t, c, ctx, testCid1)
	provide(t, c, ctx, testCid3)
}

func TestRemoveExpiredCidAndReadvertiseChunk(t *testing.T) {
	ttl := 3 * time.Second
	chunkSize := 2
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Any(), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)
	time.Sleep(2 * time.Second)
	provide(t, c, ctx, testCid2)
	time.Sleep(2 * time.Second)
	provide(t, c, ctx, testCid3)

	// verifying ds and indexes
	require.True(t, drouting.CidExist(ctx, listener, testCid2, true))
	require.True(t, drouting.CidExist(ctx, listener, testCid3, false))
	require.True(t, drouting.CidNotExist(ctx, listener, testCid1))
	require.True(t, drouting.ChunkExists(ctx, listener, []cid.Cid{testCid2}, testNonceGen))
	require.True(t, drouting.ChunkNotExist(ctx, listener, []cid.Cid{testCid1, testCid2}, testNonceGen))
	require.Equal(t, []cid.Cid{testCid3, testCid2}, drouting.GetExpiryQueue(ctx, listener))
}

func TestExpireMultipleChunks(t *testing.T) {
	ttl := time.Second
	chunkSize := 1
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	testCid4 := newCid("test4")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid3.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid3.String()}, testNonceGen())))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})
	time.Sleep(1 * time.Second)
	provide(t, c, ctx, testCid4)
}

func TestDoNotReadvertiseChunkIfAllCidsExpired(t *testing.T) {
	ttl := time.Second
	chunkSize := 1
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)
	time.Sleep(2 * time.Second)
	provide(t, c, ctx, testCid2)

	// verifying ds and indexes
	require.True(t, drouting.CidExist(ctx, listener, testCid2, false))
	require.True(t, drouting.CidNotExist(ctx, listener, testCid1))
	require.True(t, drouting.ChunkNotExist(ctx, listener, []cid.Cid{testCid1}, testNonceGen))
	require.Equal(t, []cid.Cid{testCid2}, drouting.GetExpiryQueue(ctx, listener))
}

func TestDoNotReadvertiseTheSameCids(t *testing.T) {
	ttl := 24 * time.Hour
	chunkSize := 2
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	ip, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, ip, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})
	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})
}

func TestDoNotLoadRemovedChunksOnInitialisation(t *testing.T) {
	ttl := time.Second
	chunkSize := 1
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())))
	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	ds := datastore.NewMapDatastore()
	listener1, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener1, prov, priv)

	provide(t, c, ctx, testCid1)
	time.Sleep(ttl)
	provide(t, c, ctx, testCid2)

	s.Close()

	listener2, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	require.True(t, drouting.ChunkNotExist(ctx, listener2, []cid.Cid{testCid1}, testNonceGen))
}

func TestMissingCidTimestampsBackfilledOnIntialisation(t *testing.T) {
	ttl := time.Hour
	chunkSize := 1
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	ds := datastore.NewMapDatastore()
	listener1, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener1, prov, priv)

	provide(t, c, ctx, testCid1)
	time.Sleep(100 * time.Millisecond)
	provide(t, c, ctx, testCid2)
	time.Sleep(100 * time.Millisecond)
	provide(t, c, ctx, testCid3)

	t1Before, err := drouting.GetCidTimestampFromDatastore(ctx, listener1, testCid1)
	require.NoError(t, err)

	t2Before, err := drouting.GetCidTimestampFromDatastore(ctx, listener1, testCid2)
	require.NoError(t, err)

	// cid2 timestamp should be after cid1 timestamp as it has been provided later
	require.True(t, t1Before.Before(t2Before))

	s.Close()

	err = drouting.WrappedDatastore(listener1).Delete(ctx, datastore.NewKey("tc/"+testCid1.String()))
	require.NoError(t, err)

	listener2, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	t1After, err := drouting.GetCidTimestampFromCache(ctx, listener2, testCid1)
	require.NoError(t, err)

	t2After, err := drouting.GetCidTimestampFromCache(ctx, listener2, testCid2)
	require.NoError(t, err)

	require.NotEqual(t, t1After, t2After)
	require.NotEqual(t, t1Before, t1After)
	require.Equal(t, t2Before, t2After)
	// even though cid2 has been provided after cid1, cid1 shoudl have a higher timestamp as it has been backfilled
	require.True(t, t1After.After(t2After))

}

func TestSameCidNotDuplicatedInTheCurrentChunkIfProvidedTwice(t *testing.T) {
	ttl := time.Hour
	chunkSize := 2
	snapshotSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), nil)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, newAddrInfo(t, pID), priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)
	provide(t, c, ctx, testCid1)
	provide(t, c, ctx, testCid1)
	provide(t, c, ctx, testCid1)
}

func TestShouldStoreSnapshotInDatastore(t *testing.T) {
	snapshotSize := 2
	ttl := time.Hour
	chunkSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	testCid4 := newCid("test4")
	testCid5 := newCid("test5")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	ds := datastore.NewMapDatastore()
	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	client, server := createClientAndServer(t, listener, prov, priv)
	defer server.Close()

	provideMany(t, client, ctx, []cid.Cid{testCid1, testCid2, testCid3, testCid4, testCid5})
	provide(t, client, ctx, testCid1)
	provide(t, client, ctx, testCid2)

	require.True(t, drouting.HasSnapshot(ctx, listener))
	require.True(t, drouting.HasCidTimestamp(ctx, listener, testCid1))
	require.True(t, drouting.HasCidTimestamp(ctx, listener, testCid2))
	require.False(t, drouting.HasCidTimestamp(ctx, listener, testCid3))
	require.False(t, drouting.HasCidTimestamp(ctx, listener, testCid4))
	require.False(t, drouting.HasCidTimestamp(ctx, listener, testCid5))
}

func TestShouldNotStoreSnapshotInDatastore(t *testing.T) {
	snapshotSize := 10
	ttl := time.Hour
	chunkSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	testCid4 := newCid("test4")
	testCid5 := newCid("test5")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	ds := datastore.NewMapDatastore()
	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	client, server := createClientAndServer(t, listener, prov, priv)
	defer server.Close()

	provideMany(t, client, ctx, []cid.Cid{testCid1, testCid2, testCid3, testCid4, testCid5})

	require.False(t, drouting.HasSnapshot(ctx, listener))
	require.True(t, drouting.HasCidTimestamp(ctx, listener, testCid1))
	require.True(t, drouting.HasCidTimestamp(ctx, listener, testCid2))
	require.True(t, drouting.HasCidTimestamp(ctx, listener, testCid3))
	require.True(t, drouting.HasCidTimestamp(ctx, listener, testCid4))
	require.True(t, drouting.HasCidTimestamp(ctx, listener, testCid5))
}

func TestShouldCleanUpTimestampMappingsFromDatastore(t *testing.T) {
	snapshotSize := 2
	ttl := time.Hour
	chunkSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	testCid4 := newCid("test4")
	testCid5 := newCid("test5")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	ds := datastore.NewMapDatastore()
	listener1, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	client, server := createClientAndServer(t, listener1, prov, priv)

	provideMany(t, client, ctx, []cid.Cid{testCid1, testCid2, testCid3, testCid4, testCid5})
	provide(t, client, ctx, testCid1)
	provide(t, client, ctx, testCid2)

	server.Close()

	listener2, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	require.True(t, drouting.HasSnapshot(ctx, listener2))
	require.False(t, drouting.HasCidTimestamp(ctx, listener2, testCid1))
	require.False(t, drouting.HasCidTimestamp(ctx, listener2, testCid2))
	require.False(t, drouting.HasCidTimestamp(ctx, listener2, testCid3))
	require.False(t, drouting.HasCidTimestamp(ctx, listener2, testCid4))
	require.False(t, drouting.HasCidTimestamp(ctx, listener2, testCid5))
}

func TestShouldCorrectlyMergeSnapshotAndCidTimestamps(t *testing.T) {
	snapshotSize := 2
	ttl := time.Hour
	chunkSize := 1000

	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	testCid4 := newCid("test4")
	testCid5 := newCid("test5")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	ds := datastore.NewMapDatastore()
	listener1, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	client, server := createClientAndServer(t, listener1, prov, priv)

	provideMany(t, client, ctx, []cid.Cid{testCid1, testCid2, testCid3, testCid4, testCid5})
	provide(t, client, ctx, testCid3)
	time.Sleep(100 * time.Millisecond)
	provide(t, client, ctx, testCid1)
	time.Sleep(100 * time.Millisecond)
	provide(t, client, ctx, testCid4)
	time.Sleep(100 * time.Millisecond)
	provide(t, client, ctx, testCid5)
	time.Sleep(100 * time.Millisecond)
	provide(t, client, ctx, testCid2)

	server.Close()

	listener2, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	require.Equal(t, []cid.Cid{testCid2, testCid5, testCid4, testCid1, testCid3}, drouting.GetExpiryQueue(ctx, listener2))
}

func TestInitialiseFromDatastoreWithoutSnapshot(t *testing.T) {
	verifyInitialisationFromDatastore(t, 10, time.Hour, 2)
}

func TestInitialiseFromDatastoreWithSnapshot(t *testing.T) {
	verifyInitialisationFromDatastore(t, 2, time.Hour, 2)
}

func verifyInitialisationFromDatastore(t *testing.T, snapshotSize int, ttl time.Duration, chunkSize int) {
	pID, priv, _ := random.Identity()
	// total number of test cids to generate
	// - has to be not even so that not all of the cids end up included into chunks
	// - has to span multiple page sizes so that datastore is initialised in pages
	testCidsNum := 11
	// verifying with small page size that is smaller than the total number of chunks generated
	pageSize := 2

	ctx := context.Background()
	defer ctx.Done()

	// generate test cids
	testCids := make([]cid.Cid, testCidsNum)
	for i := range testCids {
		testCids[i] = newCid(fmt.Sprintf("test%d", i))
	}
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	// set mock expectations for chunks to be generated
	for i := 0; i < len(testCids); i += chunkSize {
		if i+chunkSize >= len(testCids) {
			break
		}
		cids := testCids[i : i+chunkSize]
		cidStrs := make([]string, 0, len(cids))
		for _, c := range cids {
			cidStrs = append(cidStrs, c.String())
		}

		mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID(cidStrs, testNonceGen())), gomock.Eq(defaultMetadata))
	}
	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	ds := datastore.NewMapDatastore()

	listener1, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen, drouting.WithPageSize(pageSize))
	require.NoError(t, err)

	client, server := createClientAndServer(t, listener1, prov, priv)

	// provide cids
	// cids are provided with 20ms intervals so that they have different timestamps that would allow us to deterministically verify expiry order
	for _, c := range testCids {
		provide(t, client, ctx, c)
		time.Sleep(20 * time.Millisecond)
	}

	server.Close()

	listener2, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen, drouting.WithPageSize(pageSize))
	require.NoError(t, err)

	// verify that:
	// - all chunks have been initialised from the datastore
	// - all cids have been initialised form the datastore
	// - cids that have not been included into a chunk should not have been initialised form the datastore
	for i := 0; i < len(testCids); i += chunkSize {
		// this is the last chunk, so iterate through the cids and check that even though the cids have been loaded, they don't have any chunk assigned to them
		if i+chunkSize > len(testCids) {
			for j := i; j < len(testCids); j++ {
				require.True(t, drouting.CidExist(ctx, listener2, testCids[j], false))
			}
			break
		}
		// if this is not the last chunk, then verify that
		// - chunk for the cids exists in in-memory index
		// - each of the cids has a chunk assigned to it
		for j := i; j < i+chunkSize; j++ {
			require.True(t, drouting.CidExist(ctx, listener2, testCids[j], true))
		}
	}

	// verify that in-memory expiry queue contains cids in the correct order
	reverseTestCids := make([]cid.Cid, len(testCids))
	for i := range testCids {
		reverseTestCids[i] = testCids[len(testCids)-i-1]
	}

	require.Equal(t, reverseTestCids, drouting.GetExpiryQueue(ctx, listener2))
}

func TestCleanUpExpiredCidsThatDontHaveChunk(t *testing.T) {
	ttl := time.Second
	chunkSize := 2
	snapshotSize := 1000
	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")
	testCid3 := newCid("test3")
	testCid100 := newCid("test100")
	prov := newAddrInfo(t, pID)

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Eq(prov), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyRemove(gomock.Any(), gomock.Eq(pID), gomock.Eq(generateContextID([]string{testCid1.String(), testCid2.String()}, testNonceGen())))

	ds := datastore.NewMapDatastore()
	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, ds, testNonceGen)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, prov, priv)
	defer s.Close()

	provideMany(t, c, ctx, []cid.Cid{testCid1, testCid2, testCid3})

	time.Sleep(2 * time.Second)

	provide(t, c, ctx, testCid100)

	require.True(t, drouting.CidNotExist(ctx, listener, testCid3))
	require.True(t, drouting.CidNotExist(ctx, listener, testCid2))
	require.True(t, drouting.CidNotExist(ctx, listener, testCid1))
	require.Equal(t, []cid.Cid{testCid100}, drouting.GetExpiryQueue(ctx, listener))
}

func TestCidsWithoutChunkAreRegisteredInDsAndIndexes(t *testing.T) {
	ttl := 1 * time.Hour
	chunkSize := 2
	snapshotSize := 1000
	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), nil)
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, newAddrInfo(t, pID), priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)

	require.True(t, drouting.CidExist(ctx, listener, testCid1, false))
	require.Equal(t, []cid.Cid{testCid1}, drouting.GetExpiryQueue(ctx, listener))
}

func TestShouldSplitSnapshotIntoMultipleChunksAndReadThemBack(t *testing.T) {
	// this test can cause race detecting issues because of the stats reporter that gets accessed from multiple goroutines
	cidsNumber := 10
	chunkSize := 10000
	snapshotSize := 1
	ttl := 24 * time.Hour

	h, err := libp2p.New()
	require.NoError(t, err)
	pID, priv, _ := random.Identity()
	ctx := context.Background()

	engine, err := engine.New(
		engine.WithHost(h),
		engine.WithPublisherKind(engine.Libp2pPublisher),
		engine.WithProviderKeys(priv),
	)
	require.NoError(t, err)
	err = engine.Start(ctx)
	defer engine.Shutdown()
	require.NoError(t, err)

	ds := datastore.NewMapDatastore()

	listener, err := drouting.New(ctx,
		engine,
		ttl,
		chunkSize,
		snapshotSize,
		"",
		nil,
		ds,
		testNonceGen,
		drouting.WithSnapshotMaxChunkSize(1))

	require.NoError(t, err)

	cids := make([]cid.Cid, cidsNumber)
	for i := range cids {
		cids[i] = newCid(fmt.Sprintf("test%d", i))
	}

	client, server := createClientAndServer(t, listener, newAddrInfo(t, pID), priv)
	defer server.Close()

	provideMany(t, client, ctx, cids)

	require.Equal(t, cidsNumber, drouting.SnapshotsQty(ctx, listener))

	// create a new listener and verify that it has initialised correctly
	listener, err = drouting.New(ctx,
		engine,
		ttl,
		chunkSize,
		snapshotSize,
		"",
		nil,
		ds,
		testNonceGen)

	require.NoError(t, err)

	queue := drouting.GetExpiryQueue(ctx, listener)
	sort.Slice(queue, func(i, j int) bool {
		return queue[i].String() < queue[j].String()
	})
	require.Equal(t, cids, queue)
}

func TestShouldCleanUpOldSnapshotChunksAfterStoringNewOnes(t *testing.T) {
	// this test can cause race detecting issues because of the stats reporter that gets accessed from multiple goroutines
	cidsNumber := 10
	chunkSize := 10000
	snapshotSize := 1
	ttl := time.Second

	h, err := libp2p.New()
	require.NoError(t, err)
	pID, priv, _ := random.Identity()
	ctx := context.Background()

	engine, err := engine.New(
		engine.WithHost(h),
		engine.WithPublisherKind(engine.Libp2pPublisher),
		engine.WithProviderKeys(priv),
	)
	require.NoError(t, err)
	err = engine.Start(ctx)
	defer engine.Shutdown()
	require.NoError(t, err)

	ds := datastore.NewMapDatastore()

	listener, err := drouting.New(ctx,
		engine,
		ttl,
		chunkSize,
		snapshotSize,
		"",
		nil,
		ds,
		testNonceGen,
		drouting.WithSnapshotMaxChunkSize(1))

	require.NoError(t, err)

	cids := make([]cid.Cid, cidsNumber)
	for i := range cids {
		cids[i] = newCid(fmt.Sprintf("test%d", i))
	}

	client, server := createClientAndServer(t, listener, newAddrInfo(t, pID), priv)
	defer server.Close()

	provideMany(t, client, ctx, cids)
	require.Equal(t, cidsNumber, drouting.SnapshotsQty(ctx, listener))
	time.Sleep(ttl)
	provideMany(t, client, ctx, cids[0:2])
	require.Equal(t, 2, drouting.SnapshotsQty(ctx, listener))
}

func TestShouldRecogniseLegacySnapshot(t *testing.T) {
	// this test can cause race detecting issues because of the stats reporter that gets accessed from multiple goroutines
	chunkSize := 10000
	snapshotSize := 1
	ttl := time.Second

	h, err := libp2p.New()
	require.NoError(t, err)
	pID, priv, _ := random.Identity()
	ctx := context.Background()

	engine, err := engine.New(
		engine.WithHost(h),
		engine.WithPublisherKind(engine.Libp2pPublisher),
		engine.WithProviderKeys(priv),
	)
	require.NoError(t, err)
	err = engine.Start(ctx)
	defer engine.Shutdown()
	require.NoError(t, err)

	ds := datastore.NewMapDatastore()

	listener, err := drouting.New(ctx,
		engine,
		ttl,
		chunkSize,
		snapshotSize,
		"",
		nil,
		ds,
		testNonceGen,
		drouting.WithSnapshotMaxChunkSize(1))

	require.NoError(t, err)

	client, server := createClientAndServer(t, listener, newAddrInfo(t, pID), priv)
	defer server.Close()

	provide(t, client, ctx, newCid("test"))

	snapshot, err := drouting.WrappedDatastore(listener).Get(ctx, datastore.NewKey("ts/0"))
	require.NoError(t, err)

	err = drouting.WrappedDatastore(listener).Put(ctx, datastore.NewKey("ts"), snapshot)
	require.NoError(t, err)

	err = drouting.WrappedDatastore(listener).Delete(ctx, datastore.NewKey("ts/0"))
	require.NoError(t, err)

	// create a new listener and verify that it has initialised correctly
	listener, err = drouting.New(ctx,
		engine,
		ttl,
		chunkSize,
		snapshotSize,
		"",
		nil,
		ds,
		testNonceGen)

	require.NoError(t, err)

	queue := drouting.GetExpiryQueue(ctx, listener)
	require.Equal(t, []cid.Cid{newCid("test")}, queue)
}

func TestAdsFlush(t *testing.T) {
	ttl := 1 * time.Hour
	chunkSize := 2
	snapshotSize := 1000
	adFlusFreq := 100 * time.Millisecond
	pID, priv, _ := random.Identity()

	ctx := context.Background()
	defer ctx.Done()
	testCid1 := newCid("test1")
	testCid2 := newCid("test2")

	mc := gomock.NewController(t)
	defer mc.Finish()
	mockEng := mock_provider.NewMockInterface(mc)

	mockEng.EXPECT().RegisterMultihashLister(gomock.Any())
	// verify that ads a flushed at the specified frequency
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Any(), gomock.Eq(generateContextID([]string{testCid1.String()}, testNonceGen())), gomock.Eq(defaultMetadata))
	mockEng.EXPECT().NotifyPut(gomock.Any(), gomock.Any(), gomock.Eq(generateContextID([]string{testCid2.String()}, testNonceGen())), gomock.Eq(defaultMetadata))

	listener, err := drouting.New(ctx, mockEng, ttl, chunkSize, snapshotSize, "", nil, datastore.NewMapDatastore(), testNonceGen, drouting.WithAdFlushFrequency(adFlusFreq))
	require.NoError(t, err)

	c, s := createClientAndServer(t, listener, newAddrInfo(t, pID), priv)
	defer s.Close()

	provide(t, c, ctx, testCid1)
	time.Sleep(2 * adFlusFreq)
	provide(t, c, ctx, testCid2)
	time.Sleep(2 * adFlusFreq)
}

func provide(t *testing.T, cc contentrouter.Client, ctx context.Context, c cid.Cid) time.Duration {
	return provideMany(t, cc, ctx, []cid.Cid{c})
}

func provideMany(t *testing.T, cc contentrouter.Client, ctx context.Context, cids []cid.Cid) time.Duration {
	rc, err := cc.ProvideBitswap(ctx, cids, 2*time.Hour)
	require.NoError(t, err)
	return rc
}

func generateContextID(cids []string, nonce []byte) []byte {
	sort.Strings(cids)
	hasher := sha256.New()
	for _, c := range cids {
		hasher.Write([]byte(c))
	}
	hasher.Write(nonce)
	return hasher.Sum(nil)
}

func newCid(s string) cid.Cid {
	testMH1, _ := multihash.Encode([]byte(s), multihash.IDENTITY)
	return cid.NewCidV1(cid.Raw, testMH1)
}

func createClientAndServer(t *testing.T, router server.ContentRouter, p *peer.AddrInfo, identity crypto.PrivKey) (contentrouter.Client, *httptest.Server) {
	// start a server
	s := httptest.NewServer(server.Handler(router))

	// start a client
	var c contentrouter.Client
	var err error
	if p != nil {
		c, err = client.New(s.URL, client.WithIdentity(identity), client.WithProviderInfo(p.ID, p.Addrs))
		require.NoError(t, err)
	} else {
		c, err = client.New(s.URL, client.WithIdentity(identity))
		require.NoError(t, err)
	}

	return c, s
}
