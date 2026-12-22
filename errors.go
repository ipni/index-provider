package provider

import "errors"

var (
	// ErrNoMultihashLister signals that no provider.MultihashLister is registered for lookup.
	ErrNoMultihashLister = errors.New("no multihash lister is registered")

	// ErrContextIDNotFound signals that no item is associated to the given
	// context ID. It is permanent: it matches ErrPermanent.
	ErrContextIDNotFound error = permanentError("context ID not found")

	// ErrAlreadyAdvertised signals that an advertisement for identical content was already
	// published.
	ErrAlreadyAdvertised = errors.New("advertisement already published")

	// ErrPermanent is matched, with errors.Is, by errors that retrying the
	// same call cannot fix.
	ErrPermanent = errors.New("permanent error")

	// ErrNoProviderKey signals that there is no private key of the provider
	// to sign an advertisement for. An advertisement must be signed by its
	// provider. It is permanent: it matches ErrPermanent.
	ErrNoProviderKey error = permanentError("no private key for provider")

	// ErrNotSignedByProvider signals that an advertisement, or the record of
	// one of its extended providers, is not signed by the key of its
	// provider. It is permanent: it matches ErrPermanent.
	ErrNotSignedByProvider error = permanentError("advertisement not signed by its provider")
)

// permanentError is an error that matches ErrPermanent.
type permanentError string

func (e permanentError) Error() string { return string(e) }

func (e permanentError) Is(target error) bool { return target == ErrPermanent }
