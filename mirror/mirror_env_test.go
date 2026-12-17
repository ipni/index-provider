package mirror_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/ipfs/go-cid"
	hamt "github.com/ipld/go-ipld-adl-hamt"
	"github.com/ipld/go-ipld-prime"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	"github.com/ipld/go-ipld-prime/node/bindnode"
	"github.com/ipld/go-ipld-prime/storage/memstore"
	selectorparse "github.com/ipld/go-ipld-prime/traversal/selector/parse"
	"github.com/ipni/go-libipni/dagsync/ipnisync"
	"github.com/ipni/go-libipni/ingest/schema"
	"github.com/ipni/go-libipni/metadata"
	provider "github.com/ipni/index-provider"
	"github.com/ipni/index-provider/engine"
	"github.com/ipni/index-provider/mirror"
	"github.com/ipni/index-provider/testutil"
	"github.com/libp2p/go-libp2p"
	p2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
)

type testEnv struct {
	sourceHost host.Host
	source     *engine.Engine
	// sourceMhs holds the multihashes the source's lister lists, by context
	// ID. The source reads it from its own goroutines.
	sourceMhs     map[string][]multihash.Multihash
	sourceMhsLock sync.Mutex

	mirror            *mirror.Mirror
	mirrorHost        host.Host
	mirrorSync        *ipnisync.Sync
	mirrorSyncLs      ipld.LinkSystem
	mirrorSyncer      *ipnisync.Syncer
	mirrorSyncLsStore *memstore.Store
	// mirrorKeyIDs holds the IDs of the providers whose keys the mirror has.
	mirrorKeyIDs map[peer.ID]struct{}
}

// mirrorProviderKeys returns the mirror option that gives it the keys, and
// records their provider IDs.
func (te *testEnv) mirrorProviderKeys(keys ...p2pcrypto.PrivKey) mirror.Option {
	if te.mirrorKeyIDs == nil {
		te.mirrorKeyIDs = make(map[peer.ID]struct{}, len(keys))
	}
	for _, key := range keys {
		id, err := peer.IDFromPrivateKey(key)
		if err != nil {
			panic(err)
		}
		te.mirrorKeyIDs[id] = struct{}{}
	}
	return mirror.WithProviderKeys(keys...)
}

// sourceKey returns the private key of the source, which signs the ads of its
// own provider.
func (te *testEnv) sourceKey() p2pcrypto.PrivKey {
	return te.sourceHost.Peerstore().PrivKey(te.sourceHost.ID())
}

func (te *testEnv) startMirror(t *testing.T, ctx context.Context, opts ...mirror.Option) {
	privKey, _, err := p2pcrypto.GenerateEd25519Key(rand.Reader)
	require.NoError(t, err)
	te.mirrorHost, err = libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.Identity(privKey))
	require.NoError(t, err)
	// Override the host, since test environment needs explicit access to it.
	opts = append(opts, mirror.WithHost(te.mirrorHost, privKey))
	te.mirror, err = mirror.New(ctx, te.sourceAddrInfo(t), opts...)
	require.NoError(t, err)
	require.NoError(t, te.mirror.Start())
	t.Cleanup(func() { require.NoError(t, te.mirror.Shutdown()) })

	te.mirrorSyncLsStore = &memstore.Store{}
	te.mirrorSyncLs = cidlink.DefaultLinkSystem()
	te.mirrorSyncLs.SetReadStorage(te.mirrorSyncLsStore)
	te.mirrorSyncLs.SetWriteStorage(te.mirrorSyncLsStore)

	te.mirrorSync = ipnisync.NewSync(te.mirrorSyncLs, nil)
	require.NoError(t, err)
	t.Cleanup(func() { te.mirrorSync.Close() })
	pubInfo := peer.AddrInfo{
		ID:    te.mirrorHost.ID(),
		Addrs: te.mirror.PublisherAddrs(),
	}
	te.mirrorSyncer, err = te.mirrorSync.NewSyncer(pubInfo)
	require.NoError(t, err)
}

func (te *testEnv) sourceAddrInfo(t *testing.T) peer.AddrInfo {
	require.NotNil(t, te.sourceHost, "start source first")
	return testutil.WaitForAddrs(te.sourceHost)
}

func (te *testEnv) startSource(t *testing.T, ctx context.Context, opts ...engine.Option) {
	var err error
	te.sourceHost, err = libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	// Override the host, since test environment needs explicit access to it.
	opts = append(opts, engine.WithHost(te.sourceHost))
	te.source, err = engine.New(opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, te.source.Shutdown()) })
	te.sourceMhs = make(map[string][]multihash.Multihash)
	te.source.RegisterMultihashLister(te.listMultihashes)
	require.NoError(t, te.source.Start(ctx))
}

func (te *testEnv) putAdOnSource(t *testing.T, ctx context.Context, ctxID []byte, mhs []multihash.Multihash, md metadata.Metadata) cid.Cid {
	te.setSourceMultihashes(ctxID, mhs)
	adCid, err := te.source.NotifyPut(ctx, nil, ctxID, md)
	require.NoError(t, err)
	return adCid
}

func (te *testEnv) removeAdOnSource(t *testing.T, ctx context.Context, ctxID []byte) cid.Cid {
	adCid, err := te.source.NotifyRemove(ctx, "", ctxID)
	require.NoError(t, err)
	return adCid
}

// setSourceMultihashes sets the multihashes the source's lister lists for the
// context ID. With none, the lister fails for it.
func (te *testEnv) setSourceMultihashes(ctxID []byte, mhs []multihash.Multihash) {
	te.sourceMhsLock.Lock()
	defer te.sourceMhsLock.Unlock()
	if mhs == nil {
		delete(te.sourceMhs, string(ctxID))
		return
	}
	te.sourceMhs[string(ctxID)] = mhs
}

func (te *testEnv) sourceMultihashes(ctxID []byte) ([]multihash.Multihash, bool) {
	te.sourceMhsLock.Lock()
	defer te.sourceMhsLock.Unlock()
	mhs, ok := te.sourceMhs[string(ctxID)]
	return mhs, ok
}

func (te *testEnv) listMultihashes(_ context.Context, p peer.ID, contextID []byte) (provider.MultihashIterator, error) {
	mhs, ok := te.sourceMultihashes(contextID)
	if !ok {
		return nil, fmt.Errorf("no multihashes found for context ID: %s", string(contextID))
	}
	return provider.SliceMultihashIterator(mhs), nil
}

func (te *testEnv) requireAdChainMirroredRecursively(t *testing.T, ctx context.Context, originalAdCid, mirroredAdCid cid.Cid) {
	// Load Ads
	original, err := te.source.GetAdv(ctx, originalAdCid)
	require.NoError(t, err)
	mirrored, err := te.syncMirrorAd(ctx, mirroredAdCid)
	require.NoError(t, err)

	te.requireAdMirrored(t, ctx, original, mirrored)

	// Assert previous ad is mirrored as expected.
	if original.PreviousID == nil {
		require.Nil(t, mirrored.PreviousID)
		return
	}
	te.requireAdChainMirroredRecursively(t, ctx, original.PreviousID.(cidlink.Link).Cid, mirrored.PreviousID.(cidlink.Link).Cid)
}

func (te *testEnv) requireAdMirrored(t *testing.T, ctx context.Context, original, mirrored *schema.Advertisement) {
	// Assert fields that should have remained the same are identical.
	require.Equal(t, original.IsRm, mirrored.IsRm)
	require.Equal(t, original.Provider, mirrored.Provider)
	require.Equal(t, original.Metadata, mirrored.Metadata)
	require.Equal(t, original.Addresses, mirrored.Addresses)
	require.Equal(t, original.ContextID, mirrored.ContextID)

	gotSigner, err := mirrored.VerifySignature()
	require.NoError(t, err)
	origSigner, err := original.VerifySignature()
	require.NoError(t, err)

	// An unchanged ad keeps its original signature. A changed one is signed
	// again: by its provider when the mirror has the provider's key and the
	// provider signed the original, and otherwise by the mirror (unsafe mode).
	wantSigner := origSigner
	if te.mirror.AlwaysReSignAds() || original.Entries != mirrored.Entries || original.PreviousID != mirrored.PreviousID {
		provID, err := peer.Decode(original.Provider)
		require.NoError(t, err)
		if _, ok := te.mirrorKeyIDs[provID]; ok && origSigner == provID {
			wantSigner = provID
		} else {
			wantSigner = te.mirrorHost.ID()
		}
	}
	require.Equal(t, wantSigner, gotSigner)

	// Assert entries are mirrored as expected
	te.requireEntriesMirrored(t, ctx, original.ContextID, original.Entries, mirrored.Entries)
}

func (te *testEnv) requireEntriesMirrored(t *testing.T, ctx context.Context, contextID []byte, originalEntriesLink, mirroredEntriesLink ipld.Link) {

	if originalEntriesLink == schema.NoEntries {
		require.Equal(t, schema.NoEntries, mirroredEntriesLink)
		return
	}

	// Entries link should never be nil.
	require.NotNil(t, originalEntriesLink)
	require.NotNil(t, mirroredEntriesLink)

	// Assert that the entries are sync-able from mirror which will implicitly assert that the
	// returned entries indeed correspond to the given link via block digest verification.
	err := te.mirrorSyncer.Sync(ctx, mirroredEntriesLink.(cidlink.Link).Cid, selectorparse.CommonSelector_ExploreAllRecursively)
	require.NoError(t, err)

	if !te.mirror.RemapEntriesEnabled() {
		require.Equal(t, originalEntriesLink, mirroredEntriesLink)
		return
	}

	wantMhs, _ := te.sourceMultihashes(contextID)

	var mirroredMhIter provider.MultihashIterator
	switch te.mirror.EntriesRemapPrototype() {
	case schema.EntryChunkPrototype:
		mirroredMhIter, err = provider.EntryChunkMultihashIterator(mirroredEntriesLink, te.mirrorSyncLs)
		require.NoError(t, err)
	case hamt.HashMapRootPrototype:
		n, err := te.mirrorSyncLs.Load(ipld.LinkContext{Ctx: ctx}, mirroredEntriesLink, hamt.HashMapRootPrototype)
		require.NoError(t, err)
		root := bindnode.Unwrap(n).(*hamt.HashMapRoot)
		mirroredMhIter = provider.HamtMultihashIterator(root, te.mirrorSyncLs)
		require.NoError(t, err)
	default:
		t.Fatal("unknown entries remap prototype", te.mirror.EntriesRemapPrototype())
	}

	var gotMhs []multihash.Multihash
	for {
		next, err := mirroredMhIter.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		gotMhs = append(gotMhs, next)
	}
	require.ElementsMatch(t, wantMhs, gotMhs)
}

func (te *testEnv) syncFromMirrorRecursively(ctx context.Context, c cid.Cid) error {
	exists, err := te.mirrorSyncLsStore.Has(ctx, cidlink.Link{Cid: c}.Binary())
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	if te.mirrorSyncer == nil {
		return errors.New("start mirror first")
	}
	return te.mirrorSyncer.Sync(ctx, c, selectorparse.CommonSelector_MatchPoint)
}

func (te *testEnv) syncMirrorAd(ctx context.Context, adCid cid.Cid) (*schema.Advertisement, error) {
	if err := te.syncFromMirrorRecursively(ctx, adCid); err != nil {
		return nil, err
	}
	n, err := te.mirrorSyncLs.Load(ipld.LinkContext{Ctx: ctx}, cidlink.Link{Cid: adCid}, schema.AdvertisementPrototype)
	if err != nil {
		return nil, err
	}
	return schema.UnwrapAdvertisement(n)
}
