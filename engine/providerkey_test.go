package engine_test

import (
	"context"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-libipni/ingest/schema"
	"github.com/ipni/go-libipni/metadata"
	provider "github.com/ipni/index-provider"
	"github.com/ipni/index-provider/engine"
	"github.com/ipni/index-provider/engine/xproviders"
	"github.com/ipni/index-provider/testutil"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"github.com/stretchr/testify/require"
)

func startEngine(t *testing.T, opts ...engine.Option) (context.Context, *engine.Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	subject, err := engine.New(opts...)
	require.NoError(t, err)
	require.NoError(t, subject.Start(ctx))
	t.Cleanup(func() { require.NoError(t, subject.Shutdown()) })
	mhs := random.Multihashes(42)
	subject.RegisterMultihashLister(func(context.Context, peer.ID, []byte) (provider.MultihashIterator, error) {
		return provider.SliceMultihashIterator(mhs), nil
	})
	return ctx, subject
}

func requireSigner(t *testing.T, subject *engine.Engine, adCid cid.Cid, want peer.ID) {
	t.Helper()
	ad, err := subject.GetAdv(context.Background(), adCid)
	require.NoError(t, err)
	signer, err := ad.VerifySignature()
	require.NoError(t, err)
	require.Equal(t, want, signer)
}

func TestEngine_SignsWithProviderKey(t *testing.T) {
	otherID, otherKey, _ := random.Identity()
	ctx, subject := startEngine(t, engine.WithProviderKeys(otherKey))

	adCid, err := subject.NotifyPut(ctx, &peer.AddrInfo{ID: otherID, Addrs: subject.Host().Addrs()}, []byte("fish"), metadata.Default.New(metadata.Bitswap{}))
	require.NoError(t, err)
	requireSigner(t, subject, adCid, otherID)

	adCid, err = subject.NotifyRemove(ctx, otherID, []byte("fish"))
	require.NoError(t, err)
	requireSigner(t, subject, adCid, otherID)
}

func TestEngine_RefusesNilProviderKey(t *testing.T) {
	_, err := engine.New(engine.WithProviderKeys(nil))
	require.ErrorContains(t, err, "nil provider key")
}

func TestEngine_UnsafeSignWithPublisherKey(t *testing.T) {
	ctx, subject := startEngine(t, engine.WithUnsafeSignWithPublisherKey(true))
	publisherID, err := peer.IDFromPrivateKey(subject.PublisherKey())
	require.NoError(t, err)

	// An ad for a provider without a key is signed with the publisher's key.
	otherID, _, _ := random.Identity()
	adCid, err := subject.NotifyPut(ctx, &peer.AddrInfo{ID: otherID, Addrs: subject.Host().Addrs()}, []byte("fish"), metadata.Default.New(metadata.Bitswap{}))
	require.NoError(t, err)
	requireSigner(t, subject, adCid, publisherID)

	// A provider with a key still gets its own signature.
	keyedID, keyedKey, _ := random.Identity()
	ctx, subject = startEngine(t, engine.WithUnsafeSignWithPublisherKey(true), engine.WithProviderKeys(keyedKey))
	adCid, err = subject.NotifyPut(ctx, &peer.AddrInfo{ID: keyedID, Addrs: subject.Host().Addrs()}, []byte("fish"), metadata.Default.New(metadata.Bitswap{}))
	require.NoError(t, err)
	requireSigner(t, subject, adCid, keyedID)

	// An ad signed by a third key is still refused.
	_, thirdKey, _ := random.Identity()
	md := metadata.Default.New(metadata.Bitswap{})
	mdBytes, err := md.MarshalBinary()
	require.NoError(t, err)
	ad := schema.Advertisement{
		Provider:  otherID.String(),
		Addresses: testutil.MultiAddsToString(subject.Host().Addrs()),
		Entries:   schema.NoEntries,
		ContextID: []byte("cat"),
		Metadata:  mdBytes,
	}
	require.NoError(t, ad.Sign(thirdKey))
	_, err = subject.PublishLocal(ctx, ad)
	require.ErrorIs(t, err, provider.ErrNotSignedByProvider)
}

func TestEngine_PublishRefusesExtendedProviderNotSignedByProvider(t *testing.T) {
	ctx, subject := startEngine(t)
	publisherKey := subject.PublisherKey()
	publisherID, err := peer.IDFromPrivateKey(publisherKey)
	require.NoError(t, err)
	addrs := subject.Host().Addrs()
	md := metadata.Default.New(metadata.Bitswap{})
	mdBytes, err := md.MarshalBinary()
	require.NoError(t, err)
	epID, epKey, _ := random.Identity()
	newAd := func(contextID string, epSigner crypto.PrivKey) schema.Advertisement {
		ad, err := xproviders.NewAdBuilder(publisherID, publisherKey, addrs).
			WithContextID([]byte(contextID)).
			WithMetadata(mdBytes).
			WithExtendedProviders(xproviders.NewInfo(epID, epSigner, mdBytes, addrs)).
			BuildAndSign()
		require.NoError(t, err)
		return *ad
	}

	// Each extended provider signs its own record; the publisher signs the
	// record of its own provider.
	_, err = subject.Publish(ctx, newAd("fish", epKey))
	require.NoError(t, err)

	// The extended provider's record signed by the publisher is refused.
	ad := newAd("cat", publisherKey)
	_, err = subject.Publish(ctx, ad)
	require.ErrorIs(t, err, provider.ErrNotSignedByProvider)

	// Unless the engine is unsafe.
	ctx, subject = startEngine(t, engine.WithPublisherPrivateKey(publisherKey), engine.WithRetrievalAddrs(addrs[0].String()),
		engine.WithUnsafeSignWithPublisherKey(true))
	_, err = subject.Publish(ctx, ad)
	require.NoError(t, err)
}

func TestEngine_GivenHostIsDefaultProvider(t *testing.T) {
	h, err := libp2p.New()
	require.NoError(t, err)
	t.Cleanup(func() { h.Close() })
	_, publisherKey, _ := random.Identity()
	ctx, subject := startEngine(t, engine.WithHost(h), engine.WithPublisherPrivateKey(publisherKey))

	// The host, not the publisher, is the provider, and signs its ads with
	// its own key.
	require.Equal(t, h.ID(), subject.ProviderID())
	adCid, err := subject.NotifyPut(ctx, nil, []byte("fish"), metadata.Default.New(metadata.Bitswap{}))
	require.NoError(t, err)
	requireSigner(t, subject, adCid, h.ID())
}

func TestEngine_NewWithoutHost(t *testing.T) {
	// Given a publisher key and a provider, the engine needs no host.
	_, publisherKey, _ := random.Identity()
	providerID, providerKey, _ := random.Identity()
	subject, err := engine.New(engine.WithPublisherPrivateKey(publisherKey),
		engine.WithProvider(peer.AddrInfo{ID: providerID, Addrs: []multiaddr.Multiaddr{multiaddr.StringCast("/ip4/127.0.0.1/tcp/9999")}}),
		engine.WithProviderKeys(providerKey))
	require.NoError(t, err)
	require.Equal(t, providerID, subject.ProviderID())
}

// A default provider set with WithProvider needs its key, or the unsafe
// option: otherwise NotifyPut and NotifyRemove without a provider could never
// publish, and New fails instead.
func TestEngine_NewRefusesDefaultProviderWithoutKey(t *testing.T) {
	_, publisherKey, _ := random.Identity()
	providerID, _, _ := random.Identity()
	withProvider := engine.WithProvider(peer.AddrInfo{ID: providerID, Addrs: []multiaddr.Multiaddr{multiaddr.StringCast("/ip4/127.0.0.1/tcp/9999")}})

	_, err := engine.New(engine.WithPublisherPrivateKey(publisherKey), withProvider)
	require.ErrorIs(t, err, provider.ErrNoProviderKey)
	require.ErrorContains(t, err, providerID.String())

	subject, err := engine.New(engine.WithPublisherPrivateKey(publisherKey), withProvider, engine.WithUnsafeSignWithPublisherKey(true))
	require.NoError(t, err)
	require.Equal(t, providerID, subject.ProviderID())
}
