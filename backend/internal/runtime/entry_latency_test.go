package runtime

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestDecideHonoursEntryLatencyGate pins the routing side of the low-latency
// system port: with a max_latency_ms filter the entry only ever lands on nodes
// whose last measured latency is at or below the limit, and nodes without a
// measurement are not candidates.
func TestDecideHonoursEntryLatencyGate(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	limit := int64(domain.SystemCategoryLowLatencyMS)
	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{{
			ID:       1,
			Enabled:  true,
			Mode:     domain.EntryModeRandom,
			Strategy: domain.StrategyRotate,
			Filter:   domain.Filter{MaxLatencyMS: &limit},
		}},
		Nodes: []domain.NodeRoute{{Key: "nk_fast"}, {Key: "nk_slow"}, {Key: "nk_unmeasured"}},
	}
	applyBase(t, m, "nk_fast", "nk_slow", "nk_unmeasured")
	m.SetPolicy(policy)

	fast := int64(120)
	slow := int64(800)
	checkedAt := time.Now()
	m.SetHealth(domain.HealthIndex{
		"nk_fast":       {State: domain.HealthHealthy, LatencyMS: &fast, CheckedAt: &checkedAt},
		"nk_slow":       {State: domain.HealthHealthy, LatencyMS: &slow, CheckedAt: &checkedAt},
		"nk_unmeasured": {State: domain.HealthUnknown},
	})
	for i := 0; i < 8; i++ {
		decision, err := m.Decide(1, "")
		if err != nil {
			t.Fatalf("decide %d: %v", i, err)
		}
		if decision.Node != "nk_fast" {
			t.Fatalf("decide %d picked %q, want nk_fast (≤%dms only)", i, decision.Node, limit)
		}
	}

	// Only unmeasured/slow nodes: the entry has no candidate instead of
	// silently falling back to a slow node.
	m.SetHealth(domain.HealthIndex{
		"nk_slow":       {State: domain.HealthHealthy, LatencyMS: &slow, CheckedAt: &checkedAt},
		"nk_unmeasured": {State: domain.HealthUnknown},
	})
	if _, err := m.Decide(1, ""); err == nil {
		t.Fatal("entry routed to a node above the latency limit")
	}
}

// TestNodeOutboundsReflectActiveEngine pins the runtime fact the candidates view
// relies on: a node in the policy whose outbound the engine does not have is
// reported as absent, so a panel can say "matched but not dialable yet".
func TestNodeOutboundsReflectActiveEngine(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	applyBase(t, m, "nk_a")
	m.SetPolicy(domain.PolicySnapshot{Nodes: []domain.NodeRoute{{Key: "nk_a"}, {Key: "nk_b"}}})

	out, err := m.NodeOutbounds()
	if err != nil {
		t.Fatalf("NodeOutbounds: %v", err)
	}
	if !out["nk_a"] {
		t.Fatal("nk_a missing outbound although the engine has it")
	}
	if out["nk_b"] {
		t.Fatal("nk_b reported present although the engine has no outbound for it")
	}

	// No policy yet: empty, never a nil map (callers index it directly).
	m.SetPolicy(domain.PolicySnapshot{})
	out, err = m.NodeOutbounds()
	if err != nil {
		t.Fatalf("NodeOutbounds without policy: %v", err)
	}
	if out == nil || len(out) != 0 {
		t.Fatalf("outbounds without policy = %v, want an empty map", out)
	}
}
