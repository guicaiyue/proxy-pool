package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func int64Ptr(v int64) *int64 { return &v }

func TestSettingsAutoChainToleranceWhitelist(t *testing.T) {
	store := newMemStore()
	store.settings.Revision = "set_1"
	a := newTestApp(t, store, &fakeEngine{})
	ctx := context.Background()
	updated, err := a.Settings.Patch(ctx, "set_1", map[string]any{"auto_chain_tolerance_ms": 75})
	if err != nil {
		t.Fatalf("patch auto_chain_tolerance_ms: %v", err)
	}
	if updated.AutoChainToleranceMS != 75 {
		t.Fatalf("auto tolerance = %d", updated.AutoChainToleranceMS)
	}
	if _, err := a.Settings.Patch(ctx, updated.Revision, map[string]any{"auto_chain_tolerance_ms": 6000}); err == nil {
		t.Fatal("out-of-range auto_chain_tolerance_ms accepted")
	}
}

func TestApplyChainCandidateProbeSamplesAndP95(t *testing.T) {
	policy := domain.DefaultProbePolicy()
	base := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)

	var h domain.ChainCandidateHealth
	for i := 1; i <= 20; i++ {
		h = applyChainCandidateProbe(h, ProbeOutcome{OK: true, LatencyMS: int64(i)}, base.Add(time.Duration(i)*time.Second), policy)
	}
	if len(h.RecentSamples) != domain.ChainCandidateSampleWindow {
		t.Fatalf("recent samples = %d, want %d", len(h.RecentSamples), domain.ChainCandidateSampleWindow)
	}
	if h.RecentSamples[0].LatencyMS != 1 || h.RecentSamples[19].LatencyMS != 20 {
		t.Fatalf("sample window = %+v .. %+v", h.RecentSamples[0], h.RecentSamples[19])
	}
	// Nearest-rank p95 of 1..20 is the 19th smallest value.
	if h.P95ms != 19 {
		t.Fatalf("p95 = %v, want 19 (nearest-rank of 1..20)", h.P95ms)
	}
	if h.SuccessCount != 20 || h.SampleCount != 20 || h.State != domain.HealthHealthy {
		t.Fatalf("health after 20 successes = %+v", h)
	}

	// The 21st success drops the oldest sample.
	h = applyChainCandidateProbe(h, ProbeOutcome{OK: true, LatencyMS: 100}, base.Add(21*time.Second), policy)
	if len(h.RecentSamples) != 20 || h.RecentSamples[0].LatencyMS != 2 || h.RecentSamples[19].LatencyMS != 100 {
		t.Fatalf("window after truncation = %+v", h.RecentSamples)
	}
	// Sorted 2..20 + 100: 19th smallest is 20.
	if h.P95ms != 20 {
		t.Fatalf("p95 after truncation = %v, want 20", h.P95ms)
	}

	// Fewer than 5 successes: p95 is 0; failures are kept in the window and do
	// not update EWMA.
	var short domain.ChainCandidateHealth
	for i := 0; i < 4; i++ {
		short = applyChainCandidateProbe(short, ProbeOutcome{OK: true, LatencyMS: 50}, base, policy)
	}
	if short.P95ms != 0 {
		t.Fatalf("p95 with 4 successes = %v, want 0", short.P95ms)
	}
	ewmaBefore := short.EWMAms
	short = applyChainCandidateProbe(short, ProbeOutcome{OK: false, Error: "timeout"}, base.Add(time.Second), policy)
	if short.EWMAms != ewmaBefore {
		t.Fatalf("failure changed EWMA: %v -> %v", ewmaBefore, short.EWMAms)
	}
	if len(short.RecentSamples) != 5 || short.RecentSamples[4].OK || short.RecentSamples[4].LatencyMS != 0 {
		t.Fatalf("failure sample not recorded: %+v", short.RecentSamples)
	}
	if short.P95ms != 0 {
		t.Fatalf("p95 with 4 successes + 1 failure = %v, want 0", short.P95ms)
	}
	if short.State != domain.HealthDegraded {
		t.Fatalf("state after one failure = %q", short.State)
	}

	// A 5th success computes a real p95 over successful samples only.
	short = applyChainCandidateProbe(short, ProbeOutcome{OK: true, LatencyMS: 80}, base.Add(2*time.Second), policy)
	if short.P95ms != 80 {
		t.Fatalf("p95 with 5 successes [50x4,80] = %v, want 80", short.P95ms)
	}
}

func TestSettingsAutoChainProbeIntervalPatch(t *testing.T) {
	store := newMemStore()
	store.settings.Revision = "set_1"
	a := newTestApp(t, store, &fakeEngine{})
	ctx := context.Background()
	updated, err := a.Settings.Patch(ctx, "set_1", map[string]any{"auto_chain_probe_interval_s": 600})
	if err != nil {
		t.Fatalf("patch auto_chain_probe_interval_s: %v", err)
	}
	if updated.AutoChainProbeIntervalS != 600 {
		t.Fatalf("auto_chain_probe_interval_s = %d, want 600", updated.AutoChainProbeIntervalS)
	}
	for _, bad := range []any{86401, -1, "600"} {
		if _, err := a.Settings.Patch(ctx, updated.Revision, map[string]any{"auto_chain_probe_interval_s": bad}); err == nil {
			t.Fatalf("auto_chain_probe_interval_s=%v accepted", bad)
		}
	}
	// 0 stays a valid value (reuse probe_interval_s for node-chain stale windows).
	zero, err := a.Settings.Patch(ctx, updated.Revision, map[string]any{"auto_chain_probe_interval_s": 0})
	if err != nil {
		t.Fatalf("patch auto_chain_probe_interval_s=0: %v", err)
	}
	if zero.AutoChainProbeIntervalS != 0 {
		t.Fatalf("auto_chain_probe_interval_s = %d, want 0", zero.AutoChainProbeIntervalS)
	}
}
