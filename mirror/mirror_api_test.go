package mirror

import (
	"context"

	"github.com/ipfs/go-cid"
	"github.com/ipld/go-ipld-prime/schema"
)

// GetTopicName is exposed for testing purposes only.
func (m *Mirror) GetTopicName() string {
	return m.topic
}

// RemapEntriesEnabled is exposed for testing purposes only.
func (m *Mirror) RemapEntriesEnabled() bool {
	return m.remapEntriesEnabled()

}

// EntriesRemapPrototype is exposed for testing purposes only.
func (m *Mirror) EntriesRemapPrototype() schema.TypedPrototype {
	return m.entriesRemapPrototype
}

// AlwaysReSignAds is exposed for testing purposes only.
func (m *Mirror) AlwaysReSignAds() bool {
	return m.alwaysReSignAds
}

// LatestOriginalAdCid returns the latest original ad the mirror has
// processed, mirrored or not. It is exposed for testing purposes only.
func (m *Mirror) LatestOriginalAdCid(ctx context.Context) (cid.Cid, error) {
	return m.getLatestOriginalAdCid(ctx)
}
