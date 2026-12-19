package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func newAutoChainScheduleApp(t *testing.T) (*App, *memStore, *fakeProber) {
	t.Helper()
	store := newMemStore()
	store.configs = autoTestConfigs()
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(80)}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(120)}
	prober := &fakeProber{latencies: map[string]int64{}, failing: map[string]bool{}}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	return a, store, prober
}

func TestProbeAllAutoChainsRefreshesAndProbes(t *testing.T) {
	a, store, prober := newAutoChainScheduleApp(t)
	ctx := context.Background()
	// The independent auto-chain job runs when a positive interval is set;
	// ProbeAllAutoChains itself is not gated by the interval value.
	store.settings.AutoChainProbeIntervalS = 30
	chain, err := a.Chains.Create(ctx, ChainInput{
		Name:           "auto-scheduled",
		Enabled:        true,
		Mode:           domain.ChainModeAuto,
		MinHops:        1,
		MaxHops:        1,
		CandidateLimit: 2,
	})
	if err != nil {
		t.Fatalf("Create auto chain: %v", err)
	}
	if err := a.Probes.ProbeAllAutoChains(ctx); err != nil {
		t.Fatalf("ProbeAllAutoChains: %v", err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("candidate probe calls = %d, want 2", prober.callCount())
	}
	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(idx) != 2 {
		t.Fatalf("candidate health entries = %d, want 2", len(idx))
	}
	for pathKey, h := range idx {
		if h.SuccessCount != 1 || h.State != domain.HealthHealthy {
			t.Fatalf("candidate %s health = %+v", pathKey, h)
		}
	}
	// A second independent run keeps accumulating candidate statistics.
	if err := a.Probes.ProbeAllAutoChains(ctx); err != nil {
		t.Fatalf("second ProbeAllAutoChains: %v", err)
	}
	idx, _ = store.GetChainCandidateHealth(ctx, chain.ID)
	for pathKey, h := range idx {
		if h.SuccessCount != 2 {
			t.Fatalf("candidate %s success count = %d, want 2", pathKey, h.SuccessCount)
		}
	}
}

func TestProbeAllAutoChainsWithoutAutoChainsIsNoOp(t *testing.T) {
	a, store, prober := newAutoChainScheduleApp(t)
	ctx := context.Background()
	// A fixed chain must not be touched by the auto-chain probe path.
	fixed, err := a.Chains.Create(ctx, ChainInput{Name: "fixed", Enabled: true, Hops: []domain.NodeKey{"nk_a"}})
	if err != nil {
		t.Fatalf("Create fixed chain: %v", err)
	}
	if err := a.Probes.ProbeAllAutoChains(ctx); err != nil {
		t.Fatalf("ProbeAllAutoChains with no auto chains: %v", err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("fixed chain was probed by auto-chain probe: %d calls", prober.callCount())
	}
	got, err := store.GetChain(ctx, fixed.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Health.CheckedAt != nil || got.Health.SuccessStreak != 0 {
		t.Fatalf("fixed chain health changed: %+v", got.Health)
	}
}

func TestSweepSkipsAutoChainsWhenIndependentIntervalIsSet(t *testing.T) {
	a, store, prober := newAutoChainScheduleApp(t)
	ctx := context.Background()
	chain, err := a.Chains.Create(ctx, ChainInput{
		Name:           "auto-interval",
		Enabled:        true,
		Mode:           domain.ChainModeAuto,
		MinHops:        1,
		MaxHops:        1,
		CandidateLimit: 2,
	})
	if err != nil {
		t.Fatalf("Create auto chain: %v", err)
	}

	// With an independent auto-chain interval configured, the node sweep must
	// not probe auto-chain candidates (avoids double probing).
	store.settings.AutoChainProbeIntervalS = 30
	result, err := a.Probes.Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep with interval set: %v", err)
	}
	if !result.Applied || result.Total != 0 {
		t.Fatalf("sweep result = %+v", result)
	}
	if prober.callCount() != 0 {
		t.Fatalf("sweep probed auto chains despite interval: %d calls", prober.callCount())
	}
	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(idx) != 0 {
		t.Fatalf("sweep wrote candidate health despite interval: %+v", idx)
	}

	// With the interval back at 0 the sweep keeps its original behavior and
	// owns auto-chain probing again.
	store.settings.AutoChainProbeIntervalS = 0
	if _, err := a.Probes.Sweep(ctx); err != nil {
		t.Fatalf("Sweep with interval 0: %v", err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("sweep candidate probe calls = %d, want 2", prober.callCount())
	}
	idx, err = store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(idx) != 2 {
		t.Fatalf("sweep candidate health entries = %d, want 2", len(idx))
	}
}
