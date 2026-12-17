// Package adsig checks who signed the records of an advertisement.
package adsig

import (
	"fmt"

	"github.com/ipni/go-libipni/ingest/schema"
	provider "github.com/ipni/index-provider"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/record"
)

// CheckExtendedProviders checks that the record of each extended provider of
// ad is signed by a key that allowed accepts for that provider. The record of
// the ad's own provider may be signed by adSigner, the ad's own signer,
// instead, as schema.Advertisement.SignWithExtendedProviders does. It returns
// an error wrapping provider.ErrNotSignedByProvider for a record signed by
// another key.
//
// The signatures must have been verified with VerifySignature, which checks
// each record's signature, but not who made it.
func CheckExtendedProviders(ad *schema.Advertisement, adSigner peer.ID, allowed func(signer, provider peer.ID) bool) error {
	if ad.ExtendedProvider == nil {
		return nil
	}
	for _, ep := range ad.ExtendedProvider.Providers {
		epID, err := peer.Decode(ep.ID)
		if err != nil {
			return fmt.Errorf("invalid extended provider %q: %w", ep.ID, err)
		}
		signer, err := RecordSigner(ep)
		if err != nil {
			return fmt.Errorf("invalid signature of extended provider %s: %w", epID, err)
		}
		if allowed(signer, epID) || (ep.ID == ad.Provider && signer == adSigner) {
			continue
		}
		return fmt.Errorf("%w: extended provider %s, signer %s", provider.ErrNotSignedByProvider, epID, signer)
	}
	return nil
}

// RecordSigner returns the peer ID of the key that signed the record of the
// extended provider ep. It does not verify the signature.
func RecordSigner(ep schema.Provider) (peer.ID, error) {
	envelope, err := record.UnmarshalEnvelope(ep.Signature)
	if err != nil {
		return "", err
	}
	return peer.IDFromPublicKey(envelope.PublicKey)
}
