package find

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipni/go-indexer-core"
)

type statsNotSupportedIndexer struct {
	indexer.Interface
	statsCalls atomic.Int32
}

func (s *statsNotSupportedIndexer) Stats() (*indexer.Stats, error) {
	s.statsCalls.Add(1)
	return nil, indexer.ErrStatsNotSupported
}

func (s *statsNotSupportedIndexer) Size() (int64, error) {
	return 400, nil
}

func TestCachedStatsChecksUnsupportedStatsOnlyOnce(t *testing.T) {
	idx := &statsNotSupportedIndexer{}
	cs := &cachedStats{
		indexer: idx,
		ticker:  time.NewTicker(time.Hour),
	}
	defer cs.ticker.Stop()
	cs.latest.Store(&latestStats{})

	for i := 0; i < 5; i++ {
		cs.refresh()
	}

	if got := idx.statsCalls.Load(); got != 1 {
		t.Fatalf("expected Stats() to be called only once when ErrStatsNotSupported is returned, got %d calls", got)
	}
}
