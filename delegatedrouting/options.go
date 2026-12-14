package delegatedrouting

import (
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	defaultSnapshotMaxChunkSize = 1_000_000
	defaultPageSize             = 20_000
	defaultFlushFrequency       = 10 * time.Minute
)

type Options struct {
	// SnapshotMaxChunkSize defines a size of a chunk that CID snapshot is
	// going to be split into before stored in the datastore. Needed as leveldb
	// can't handle binary payloads above a certain threshold
	SnapshotMaxChunkSize int
	// PageSize defines a maximum number of results that can be returned by a
	// query during datastore initialisation
	PageSize int
	// AdFlushFrequency defines a frequency of a flush operation that is going
	// to be performed on the current chunk. In other words a non empty current
	// chunk will be converted to an ad and published.
	AdFlushFrequency time.Duration
	// AcceptedProvider, if set, is the provider whose provide requests the
	// listener accepts: its engine has the key of no other provider. A
	// provide request for another provider is rejected.
	AcceptedProvider peer.ID
}

type Option func(*Options)

func WithSnapshotMaxChunkSize(i int) Option {
	return func(o *Options) {
		o.SnapshotMaxChunkSize = i
	}
}

func WithPageSize(i int) Option {
	return func(o *Options) {
		o.PageSize = i
	}
}

func WithAdFlushFrequency(d time.Duration) Option {
	return func(o *Options) {
		o.AdFlushFrequency = d
	}
}

// WithAcceptedProvider makes the listener accept provide requests only for
// id, the provider whose key its engine signs with, and reject the others with
// an error saying how to configure the provider's key. It concerns the
// provider of the advertisements the listener publishes; the listener
// publishes no extended providers. Unlike the providerId
// argument of New, it does not replace the addresses that provide requests
// carry. Without it, a request for a provider whose key the engine lacks is
// accepted, and its advertisements fail to publish later.
func WithAcceptedProvider(id peer.ID) Option {
	return func(o *Options) {
		o.AcceptedProvider = id
	}
}

func ApplyOptions(opt ...Option) Options {
	opts := Options{
		SnapshotMaxChunkSize: defaultSnapshotMaxChunkSize,
		PageSize:             defaultPageSize,
		AdFlushFrequency:     defaultFlushFrequency,
	}
	for _, o := range opt {
		o(&opts)
	}
	return opts
}
