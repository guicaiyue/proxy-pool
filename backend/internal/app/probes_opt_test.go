package app

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type countingHealthTierStore struct {
	*tierTestStore
	getHealthCalls atomic.Int32
}

func (s *countingHealthTierStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.getHealthCalls.Add(1)
	return s.tierTestStore.GetHealthIndex(ctx)
}

func TestSweepDoesNotReadHealthIndexPerNode(t *testing.T) {
	start := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newTierTestStore()
	const nodeCount = 24
	keys := make([]domain.NodeKey, 0, nodeCount)
	for i := 0; i < nodeCount; i++ {
		key := domain.NodeKey("nk_" + string(rune('a'+i%26)) + string(rune('0'+i/26)))
		keys = append(keys, key)
		base.addNode(key, false)
		base.setProfile(key, 90)
	}
	store := &countingHealthTierStore{tierTestStore: base}
	prober := newScriptedNodeProber()
	for _, k := range keys {
		prober.setOK(k, 100)
	}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	result, err := a.Probes.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !result.Applied || result.Total != nodeCount || result.Succeeded != nodeCount {
		t.Fatalf("sweep result = %+v", result)
	}
	// One read for the sweep's in-memory health index (plus the catalog
	// PushHealth read), independent of node count.
	calls := store.getHealthCalls.Load()
	if calls > 3 {
		t.Fatalf("GetHealthIndex calls during sweep = %d, want O(1) (not per node, %d nodes)", calls, nodeCount)
	}
	if calls >= nodeCount {
		t.Fatalf("GetHealthIndex calls during sweep = %d, still scales with nodes (%d)", calls, nodeCount)
	}
	for _, k := range keys {
		h := base.health[k]
		if h.StateAt(clock.Now()) != domain.HealthHealthy || h.FailStreak != 0 || h.LatencyMS == nil {
			t.Fatalf("node %s health after sweep = %+v", k, h)
		}
		q, ok := base.qualityOf(k)
		if !ok || q.Tier != domain.NodeTierNormal {
			t.Fatalf("node %s quality after sweep = %+v ok=%v", k, q, ok)
		}
	}
}

func TestSweepUsesGlobalProbeLimiter(t *testing.T) {
	start := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.settings.ProbeConcurrency = 2
	const nodeCount = 10
	for i := 0; i < nodeCount; i++ {
		store.addNode(domain.NodeKey("nk_"+string(rune('a'+i))), false)
	}
	prober := newConcurrencyTrackingProber(3 * time.Millisecond)
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := a.Probes.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !result.Applied || result.Total != nodeCount {
		t.Fatalf("sweep result = %+v", result)
	}
	if got := a.Probes.limiter.Capacity(); got != 2 {
		t.Fatalf("limiter capacity after sweep = %d, want 2 from settings", got)
	}
	if max := prober.max.Load(); max > 2 {
		t.Fatalf("sweep peak concurrency = %d, cap 2", max)
	}
	if prober.calls.Load() != nodeCount {
		t.Fatalf("sweep probe calls = %d, want %d", prober.calls.Load(), nodeCount)
	}
}
