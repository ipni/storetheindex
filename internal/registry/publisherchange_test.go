package registry

import (
	"sync"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-test/random"
	"github.com/ipni/storetheindex/config"
	"github.com/ipni/storetheindex/internal/metrics"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.opencensus.io/stats/view"
)

var (
	registerPublisherChangeViewOnce sync.Once
	publisherChangeViewRegisterErr  error
)

// publisherChangeCount returns the count of publisher changes of the given
// kind.
func publisherChangeCount(t *testing.T, change string) int64 {
	t.Helper()
	registerPublisherChangeViewOnce.Do(func() {
		publisherChangeViewRegisterErr = view.Register(metrics.PublisherChangeView)
	})
	require.NoError(t, publisherChangeViewRegisterErr)
	rows, err := view.RetrieveData(metrics.PublisherChangeCount.Name())
	require.NoError(t, err)
	var total int64
	for _, row := range rows {
		for _, tg := range row.Tags {
			if tg.Key == metrics.PublisherChange && tg.Value == change {
				data, ok := row.Data.(*view.CountData)
				require.True(t, ok)
				total += data.Value
			}
		}
	}
	return total
}

// A registered provider's publisher changing to another peer is counted as
// "taken_over", and a change to the provider itself, which now publishes its
// chain itself, as "reclaimed".
// Registering a provider's first publisher, the same publisher again, and a
// change the policy refuses are not counted.
func TestUpdateCountsPublisherChange(t *testing.T) {
	ctx := t.Context()
	newRegistry := func(publish bool) *Registry {
		r, err := New(ctx, config.Discovery{Policy: config.Policy{Allow: true, Publish: publish}}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { r.Close() })
		return r
	}
	rnd := random.New()
	infos := rnd.DnsAddrInfos(4, 1)
	prov, pubA, pubB, manual := infos[0], infos[1], infos[2], infos[3]
	adCid := rnd.Cids(1)[0]

	counts := func() (int64, int64) {
		return publisherChangeCount(t, metrics.PublisherTakenOver), publisherChangeCount(t, metrics.PublisherReclaimed)
	}
	requireCounted := func(other0, self0, other, self int64) {
		t.Helper()
		gotOther, gotSelf := counts()
		require.Equal(t, other0+other, gotOther, "changes to another peer")
		require.Equal(t, self0+self, gotSelf, "changes to the provider itself")
	}

	reg := newRegistry(true)
	other0, self0 := counts()

	// The first publisher of a new provider, and the same one again.
	require.NoError(t, reg.Update(ctx, prov, pubA, adCid, nil, 0))
	require.NoError(t, reg.Update(ctx, prov, pubA, adCid, nil, 0))
	requireCounted(other0, self0, 0, 0)

	// Another peer takes over.
	require.NoError(t, reg.Update(ctx, prov, pubB, adCid, nil, 0))
	requireCounted(other0, self0, 1, 0)
	info, _ := reg.ProviderInfo(prov.ID)
	require.Equal(t, pubB.ID, info.Publisher)

	// The provider now publishes its chain itself.
	require.NoError(t, reg.Update(ctx, prov, peer.AddrInfo{ID: prov.ID}, adCid, nil, 0))
	requireCounted(other0, self0, 1, 1)

	// A provider registered without a publisher, such as one synced only
	// manually, getting its first publisher.
	require.NoError(t, reg.Update(ctx, manual, peer.AddrInfo{}, cid.Undef, nil, 0))
	require.NoError(t, reg.Update(ctx, manual, pubA, adCid, nil, 0))
	requireCounted(other0, self0, 1, 1)

	// A change the publish policy refuses.
	strict := newRegistry(false)
	require.NoError(t, strict.Update(ctx, prov, peer.AddrInfo{ID: prov.ID}, adCid, nil, 0))
	require.ErrorIs(t, strict.Update(ctx, prov, pubB, adCid, nil, 0), ErrCannotPublish)
	requireCounted(other0, self0, 1, 1)
}
