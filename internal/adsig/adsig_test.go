package adsig_test

import (
	"testing"

	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-libipni/ingest/schema"
	"github.com/ipni/go-libipni/metadata"
	provider "github.com/ipni/index-provider"
	"github.com/ipni/index-provider/engine/xproviders"
	"github.com/ipni/index-provider/internal/adsig"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"github.com/stretchr/testify/require"
)

func TestCheckExtendedProviders(t *testing.T) {
	provID, provKey, _ := random.Identity()
	epID, epKey, _ := random.Identity()
	_, otherKey, _ := random.Identity()
	otherID, err := peer.IDFromPrivateKey(otherKey)
	require.NoError(t, err)
	addrs := []multiaddr.Multiaddr{multiaddr.StringCast("/ip4/127.0.0.1/tcp/9999")}
	bitswap := metadata.Default.New(metadata.Bitswap{})
	md, err := bitswap.MarshalBinary()
	require.NoError(t, err)
	newAdSignedBy := func(adSigner, epSigner crypto.PrivKey) *schema.Advertisement {
		ad, err := xproviders.NewAdBuilder(provID, adSigner, addrs).
			WithMetadata(md).
			WithExtendedProviders(xproviders.NewInfo(epID, epSigner, md, addrs)).
			BuildAndSign()
		require.NoError(t, err)
		_, err = ad.VerifySignature()
		require.NoError(t, err)
		return ad
	}
	newAd := func(epSigner crypto.PrivKey) *schema.Advertisement {
		return newAdSignedBy(provKey, epSigner)
	}
	ownKey := func(signer, p peer.ID) bool { return signer == p }

	// Each record is signed by its provider; the ad's own provider's record by
	// the ad's signer.
	require.NoError(t, adsig.CheckExtendedProviders(newAd(epKey), provID, ownKey))

	// The extended provider's record signed by another key is refused.
	ad := newAd(otherKey)
	err = adsig.CheckExtendedProviders(ad, provID, ownKey)
	require.ErrorIs(t, err, provider.ErrNotSignedByProvider)
	require.ErrorContains(t, err, otherID.String())

	// So is the extended provider's record signed by the ad's signer.
	err = adsig.CheckExtendedProviders(newAd(provKey), provID, ownKey)
	require.ErrorIs(t, err, provider.ErrNotSignedByProvider)

	// Unless allowed accepts that signer for the extended provider.
	err = adsig.CheckExtendedProviders(ad, provID, func(signer, p peer.ID) bool {
		return signer == p || (signer == otherID && p == epID)
	})
	require.NoError(t, err)

	// The record of the ad's own provider may be signed by the ad's signer,
	// here another key, but not by any other.
	ad = newAdSignedBy(otherKey, epKey)
	require.NoError(t, adsig.CheckExtendedProviders(ad, otherID, ownKey))
	err = adsig.CheckExtendedProviders(ad, epID, ownKey)
	require.ErrorIs(t, err, provider.ErrNotSignedByProvider)

	// An ad without extended providers has nothing to check.
	require.NoError(t, adsig.CheckExtendedProviders(&schema.Advertisement{}, provID, ownKey))
}
