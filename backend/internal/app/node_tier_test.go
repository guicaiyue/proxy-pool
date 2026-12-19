package app

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func float64Ptr(v float64) *float64 { return &v }

func approx(t *testing.T, what string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 0.01 {
		t.Fatalf("%s = %.4f, want %.4f", what, got, want)
	}
}

func TestNodeQualityScoreNeutralPurityAndBandwidth(t *testing.T) {
	healthy := domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(100), SuccessStreak: 1}
	// No profile -> neutral purity (0.5); no bandwidth -> neutral (0.5).
	score, purity, stability, bandwidth := nodeQualityScore(nil, healthy, nil)
	approx(t, "purity", purity, 0.5)
	approx(t, "bandwidth", bandwidth, 0.5)
	if stability < 0.9 || stability > 1 {
		t.Fatalf("stability = %v, want high healthy value", stability)
	}
	approx(t, "neutral score", score, 67.33)

	// A scored high-purity profile raises the score but missing bandwidth
	// stays neutral (never fabricated).
	profile := &domain.NodeProfile{Purity: domain.Purity{Score: 100, RulesVersion: domain.DefaultPurityRulesVersion}}
	score, purity, _, bandwidth = nodeQualityScore(profile, healthy, nil)
	approx(t, "purity", purity, 1)
	approx(t, "bandwidth", bandwidth, 0.5)
	approx(t, "purity-only score", score, 92.33)

	// Bandwidth present is normalized against the 100Mbps reference and
	// clamped; 50Mbps is neutral while 200Mbps saturates at 1.
	score, _, _, bandwidth = nodeQualityScore(profile, healthy, float64Ptr(50))
	approx(t, "bandwidth@50", bandwidth, 0.5)
	approx(t, "score@50", score, 92.33)
	score, _, _, bandwidth = nodeQualityScore(profile, healthy, float64Ptr(200))
	approx(t, "bandwidth@200", bandwidth, 1)
	approx(t, "score@200", score, 97.33)

	// Down health has zero stability and can never reach the T1 threshold.
	down := domain.Health{State: domain.HealthDown, FailStreak: 3}
	score, _, stability, _ = nodeQualityScore(profile, down, nil)
	approx(t, "down stability", stability, 0)
	if score >= nodeTierScoreT1Enter {
		t.Fatalf("down node score = %v, must be below T1", score)
	}
}

func TestNodeTierPromotionDemotionAndRecovery(t *testing.T) {
	start := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.addNode("nk_a", false)
	store.setProfile("nk_a", 100)
	prober := newScriptedNodeProber()
	prober.setOK("nk_a", 100)
	a := newTierTestApp(t, clock, store, prober)
	ctx := context.Background()

	// 1) New node: first successful probe starts T2 (initial), no tier event.
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	q, ok := store.qualityOf("nk_a")
	if !ok || q.Tier != domain.NodeTierT2 {
		t.Fatalf("initial quality = %+v ok=%v, want T2", q, ok)
	}
	if q.Reason != "initial" {
		t.Fatalf("initial reason = %q", q.Reason)
	}
	if q.QualityScore < nodeTierScoreT1Enter {
		t.Fatalf("high purity healthy score = %v, want >= %v", q.QualityScore, nodeTierScoreT1Enter)
	}
	if q.BandwidthMbps != nil {
		t.Fatalf("uncollected bandwidth must stay nil, got %v", *q.BandwidthMbps)
	}
	if q.LastTierChangeAt == nil || !q.LastTierChangeAt.Equal(start) {
		t.Fatalf("initial last_tier_change_at = %v, want %v", q.LastTierChangeAt, start)
	}
	if ev := store.tierEvents(); len(ev) != 0 {
		t.Fatalf("initial T2 assignment emitted tier event: %+v", ev)
	}

	// 2) Second high-quality round before the dwell passes: still T2.
	clock.Advance(30 * time.Second)
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if q, _ = store.qualityOf("nk_a"); q.Tier != domain.NodeTierT2 {
		t.Fatalf("promoted before dwell: %+v", q)
	}
	if len(store.tierEvents()) != 0 {
		t.Fatal("tier event emitted without a tier change")
	}

	// 3) After the dwell and with consecutive high rounds: T2 -> T1.
	clock.Advance(nodeTierPromoteDwell)
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	q, _ = store.qualityOf("nk_a")
	if q.Tier != domain.NodeTierT1 || q.Reason != "quality_high" {
		t.Fatalf("after promotion = %+v, want T1 quality_high", q)
	}
	if q.LastTierChangeAt == nil || !q.LastTierChangeAt.Equal(clock.Now()) {
		t.Fatalf("last_tier_change_at = %v, want %v", q.LastTierChangeAt, clock.Now())
	}
	events := store.tierEvents()
	if len(events) != 1 {
		t.Fatalf("tier events = %d, want 1", len(events))
	}
	evt := events[0]
	if evt.Data["node_key"] != "nk_a" || evt.Data["old_tier"] != 2 || evt.Data["new_tier"] != 1 ||
		evt.Data["reason"] != "quality_high" {
		t.Fatalf("promotion event = %+v", evt.Data)
	}
	if _, ok := evt.Data["quality_score"].(float64); !ok {
		t.Fatalf("promotion event missing quality_score: %+v", evt.Data)
	}
	metrics, ok := evt.Data["metrics"].(map[string]any)
	if !ok {
		t.Fatalf("promotion event missing metrics: %+v", evt.Data)
	}
	if metrics["purity_norm"] == nil || metrics["stability_norm"] == nil || metrics["health_state"] != "healthy" {
		t.Fatalf("metrics snapshot = %+v", metrics)
	}

	// 4) Unchanged T1 evaluation emits no extra event.
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if got := len(store.tierEvents()); got != 1 {
		t.Fatalf("unchanged T1 emitted events: %d", got)
	}

	// 5) A single timeout must NOT demote T1. The node becomes degraded and
	// its score drops below the exit threshold, but hysteresis holds T1.
	prober.setFail("nk_a")
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	q, _ = store.qualityOf("nk_a")
	if q.Tier != domain.NodeTierT1 {
		t.Fatalf("single failure demoted T1: %+v", q)
	}
	if q.QualityScore >= nodeTierScoreT1Exit {
		t.Fatalf("failed-node score = %v, expected below exit threshold %v", q.QualityScore, nodeTierScoreT1Exit)
	}
	if h := store.health["nk_a"]; h.State != domain.HealthDegraded || h.FailStreak != 1 {
		t.Fatalf("health after single failure = %+v", h)
	}
	if got := len(store.tierEvents()); got != 1 {
		t.Fatalf("single timeout emitted tier event: %d", got)
	}

	// Recovery resets the low streak and keeps T1.
	prober.setOK("nk_a", 100)
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if q, _ = store.qualityOf("nk_a"); q.Tier != domain.NodeTierT1 {
		t.Fatalf("recovery after single timeout changed tier: %+v", q)
	}

	// 6) Two consecutive low-quality rounds demote T1 -> T2.
	prober.setFail("nk_a")
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if q, _ = store.qualityOf("nk_a"); q.Tier != domain.NodeTierT1 {
		t.Fatalf("first low round demoted T1: %+v", q)
	}
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	q, _ = store.qualityOf("nk_a")
	if q.Tier != domain.NodeTierT2 || q.Reason != "quality_low" {
		t.Fatalf("after two low rounds = %+v, want T2 quality_low", q)
	}
	events = store.tierEvents()
	if len(events) != 2 || events[1].Data["old_tier"] != 1 || events[1].Data["new_tier"] != 2 {
		t.Fatalf("demotion events = %+v", events)
	}

	// 7) Reaching the down threshold (third consecutive failure) moves T2 -> T3.
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if h := store.health["nk_a"]; h.State != domain.HealthDown {
		t.Fatalf("health after three failures = %+v, want down", h)
	}
	q, _ = store.qualityOf("nk_a")
	if q.Tier != domain.NodeTierT3 || q.Reason != "health_down" {
		t.Fatalf("after down = %+v, want T3 health_down", q)
	}
	events = store.tierEvents()
	if len(events) != 3 || events[2].Data["old_tier"] != 2 || events[2].Data["new_tier"] != 3 {
		t.Fatalf("down events = %+v", events)
	}

	// A T3 node that is still failing stays T3 without emitting events.
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if q, _ = store.qualityOf("nk_a"); q.Tier != domain.NodeTierT3 {
		t.Fatalf("failing T3 changed tier: %+v", q)
	}
	if got := len(store.tierEvents()); got != 3 {
		t.Fatalf("failing T3 emitted tier event: %d", got)
	}

	// 8) A successful probe recovers T3 -> T2 only (never straight to T1).
	prober.setOK("nk_a", 100)
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	q, _ = store.qualityOf("nk_a")
	if q.Tier != domain.NodeTierT2 || q.Reason != "recovered" {
		t.Fatalf("T3 recovery = %+v, want T2 recovered", q)
	}
	events = store.tierEvents()
	if len(events) != 4 || events[3].Data["old_tier"] != 3 || events[3].Data["new_tier"] != 2 {
		t.Fatalf("recovery events = %+v", events)
	}
	// T2 immediately after recovery must not promote before dwell/2 rounds.
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if q, _ = store.qualityOf("nk_a"); q.Tier != domain.NodeTierT2 {
		t.Fatalf("recovered T2 promoted without dwell: %+v", q)
	}
	clock.Advance(3 * time.Minute)
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	q, _ = store.qualityOf("nk_a")
	if q.Tier != domain.NodeTierT1 || q.Reason != "quality_high" {
		t.Fatalf("after recovery promotion = %+v, want T1", q)
	}
	if got := len(store.tierEvents()); got != 5 {
		t.Fatalf("tier events after promotion = %d, want 5", got)
	}
}

func TestNodeTierSeededT3FailureAndDirectDown(t *testing.T) {
	start := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.addNode("nk_t3", false)
	store.setProfile("nk_t3", 100)
	store.setHealth("nk_t3", domain.Health{State: domain.HealthDown, FailStreak: 3})
	store.setQuality(domain.NodeQualityState{
		NodeKey: "nk_t3", Tier: domain.NodeTierT3, QualityScore: 10,
		LastTierChangeAt: &start, Reason: "health_down", UpdatedAt: start,
	})
	store.addNode("nk_down", false)
	store.setProfile("nk_down", 100)
	store.setHealth("nk_down", domain.Health{State: domain.HealthDegraded, FailStreak: 2})
	store.setQuality(domain.NodeQualityState{
		NodeKey: "nk_down", Tier: domain.NodeTierT2, QualityScore: 80,
		LastTierChangeAt: &start, Reason: "normal", UpdatedAt: start,
	})
	prober := newScriptedNodeProber()
	prober.setFail("nk_t3")
	prober.setFail("nk_down")
	a := newTierTestApp(t, clock, store, prober)
	ctx := context.Background()

	if _, err := a.Probes.ProbeNode(ctx, "nk_t3"); err != nil {
		t.Fatalf("ProbeNode nk_t3: %v", err)
	}
	if q, _ := store.qualityOf("nk_t3"); q.Tier != domain.NodeTierT3 {
		t.Fatalf("failing T3 changed tier: %+v", q)
	}
	// T2 reaching the down threshold moves directly to T3 (health_down).
	if _, err := a.Probes.ProbeNode(ctx, "nk_down"); err != nil {
		t.Fatalf("ProbeNode nk_down: %v", err)
	}
	if h := store.health["nk_down"]; h.State != domain.HealthDown || h.FailStreak != 3 {
		t.Fatalf("nk_down health = %+v", h)
	}
	q, _ := store.qualityOf("nk_down")
	if q.Tier != domain.NodeTierT3 || q.Reason != "health_down" {
		t.Fatalf("nk_down quality = %+v, want T3 health_down", q)
	}
	events := store.tierEvents()
	if len(events) != 1 {
		t.Fatalf("tier events = %d, want 1 (only nk_down T2->T3)", len(events))
	}
	if events[0].Data["node_key"] != "nk_down" || events[0].Data["old_tier"] != 2 || events[0].Data["new_tier"] != 3 {
		t.Fatalf("event data = %+v", events[0].Data)
	}
}

func TestEvaluateNodeTierPreservesBandwidthAndCleansDisabled(t *testing.T) {
	start := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.addNode("nk_bw", false)
	store.addNode("nk_off", true)
	store.setProfile("nk_bw", 100)
	store.setProfile("nk_off", 100)
	store.setHealth("nk_bw", domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(100)})
	store.setQuality(domain.NodeQualityState{
		NodeKey: "nk_bw", Tier: domain.NodeTierT2, BandwidthMbps: float64Ptr(200),
		LastTierChangeAt: &start, UpdatedAt: start,
	})
	store.setQuality(domain.NodeQualityState{
		NodeKey: "nk_off", Tier: domain.NodeTierT1, UpdatedAt: start,
	})
	prober := newScriptedNodeProber()
	prober.setOK("nk_bw", 100)
	prober.setOK("nk_off", 100)
	a := newTierTestApp(t, clock, store, prober)
	ctx := context.Background()

	if _, err := a.Probes.ProbeNode(ctx, "nk_bw"); err != nil {
		t.Fatalf("ProbeNode nk_bw: %v", err)
	}
	q, ok := store.qualityOf("nk_bw")
	if !ok || q.BandwidthMbps == nil || *q.BandwidthMbps != 200 {
		t.Fatalf("bandwidth not preserved: %+v", q)
	}
	approx(t, "score with bandwidth", q.QualityScore, 97.33)

	// A disabled node is never evaluated into a tier; its persisted state is
	// cleaned instead.
	if _, err := a.Probes.ProbeNode(ctx, "nk_off"); err != nil {
		t.Fatalf("ProbeNode nk_off: %v", err)
	}
	if _, ok := store.qualityOf("nk_off"); ok {
		t.Fatal("disabled node quality state was not cleaned")
	}
	if len(store.tierEvents()) != 0 {
		t.Fatalf("unexpected tier events: %+v", store.tierEvents())
	}
}

func TestNodeTierForFallback(t *testing.T) {
	start := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.addNode("nk_none", false)
	store.addNode("nk_t1", false)
	store.addNode("nk_bad", false)
	store.setQuality(domain.NodeQualityState{NodeKey: "nk_t1", Tier: domain.NodeTierT1, UpdatedAt: start})
	store.setQuality(domain.NodeQualityState{NodeKey: "nk_bad", Tier: domain.NodeTierT3, UpdatedAt: start})
	a := newTierTestApp(t, clock, store, newScriptedNodeProber())
	ctx := context.Background()

	if got := a.Probes.nodeTierFor(ctx, "nk_none"); got != domain.NodeTierT2 {
		t.Fatalf("missing state tier = %v, want T2", got)
	}
	if got := a.Probes.nodeTierFor(ctx, "nk_missing"); got != domain.NodeTierT2 {
		t.Fatalf("missing node tier = %v, want T2", got)
	}
	if got := a.Probes.nodeTierFor(ctx, "nk_t1"); got != domain.NodeTierT1 {
		t.Fatalf("nk_t1 tier = %v, want T1", got)
	}
	if got := a.Probes.nodeTierFor(ctx, "nk_bad"); got != domain.NodeTierT3 {
		t.Fatalf("nk_bad tier = %v, want T3", got)
	}
	if got := nodeTierFromState(domain.NodeQualityState{Tier: domain.NodeTier(9)}, true); got != domain.NodeTierT2 {
		t.Fatalf("invalid state tier = %v, want T2", got)
	}
	if got := nodeTierFromState(domain.NodeQualityState{Tier: domain.NodeTierT1}, false); got != domain.NodeTierT2 {
		t.Fatalf("absent state tier = %v, want T2", got)
	}
}

// TestNextNodeTierPureMatrix exercises the transition function directly for
// edge cases not reached through ProbeService (stale/unknown health, invalid
// persisted tier, hysteresis boundaries).
func TestNextNodeTierPureMatrix(t *testing.T) {
	now := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	oldChange := now.Add(-time.Hour)
	healthy := domain.Health{State: domain.HealthHealthy, SuccessStreak: 2}
	degraded := domain.Health{State: domain.HealthDegraded, FailStreak: 1}
	down := domain.Health{State: domain.HealthDown, FailStreak: 3}

	// Unknown/missing old tier always initializes T2 without a change.
	st := nodeTierStreak{High: 5}
	tier, reason, changed := nextNodeTier(domain.NodeTier(0), true, 95, healthy, 3, now, &oldChange, &st)
	if tier != domain.NodeTierT2 || reason != "initial" || changed || st.High != 1 || st.Low != 0 {
		t.Fatalf("invalid old tier: tier=%v reason=%q changed=%v streak=%+v", tier, reason, changed, st)
	}
	// T1 stays T1 in the hysteresis band (70..80) and on one degraded round.
	st = nodeTierStreak{}
	for _, tc := range []struct {
		name string
		h    domain.Health
		sc   float64
	}{
		{"hysteresis band", healthy, 75},
		{"first degraded round", degraded, 69},
	} {
		tier, _, changed = nextNodeTier(domain.NodeTierT1, true, tc.sc, tc.h, 3, now, &oldChange, &st)
		if tier != domain.NodeTierT1 || changed {
			t.Fatalf("%s: tier=%v changed=%v", tc.name, tier, changed)
		}
		if tc.name == "first degraded round" && st.Low != 1 {
			t.Fatalf("%s: low streak = %d, want 1", tc.name, st.Low)
		}
		if tc.name == "hysteresis band" {
			st = nodeTierStreak{} // isolate the next case
		}
	}
	// T2 at the boundary: score exactly 80 with healthy and dwell/2 rounds.
	st = nodeTierStreak{High: 1}
	tier, reason, changed = nextNodeTier(domain.NodeTierT2, true, nodeTierScoreT1Enter, healthy, 3, now, &oldChange, &st)
	if tier != domain.NodeTierT1 || reason != "quality_high" || !changed {
		t.Fatalf("boundary promote: tier=%v reason=%q changed=%v", tier, reason, changed)
	}
	// T2 with score 79.99 does not promote and resets the high streak.
	st = nodeTierStreak{High: 1}
	tier, _, changed = nextNodeTier(domain.NodeTierT2, true, nodeTierScoreT1Enter-0.01, healthy, 3, now, &oldChange, &st)
	if tier != domain.NodeTierT2 || changed || st.High != 0 {
		t.Fatalf("just below threshold: tier=%v changed=%v streak=%+v", tier, changed, st)
	}
	// T2 reaching down moves straight to T3 even with a high score.
	tier, reason, changed = nextNodeTier(domain.NodeTierT2, true, 95, down, 3, now, &oldChange, &st)
	if tier != domain.NodeTierT3 || reason != "health_down" || !changed {
		t.Fatalf("down promote: tier=%v reason=%q changed=%v", tier, reason, changed)
	}
	// Unknown health is neutral and never promotes or demotes by itself.
	unknown := domain.Health{State: domain.HealthUnknown}
	st = nodeTierStreak{High: 1}
	tier, _, changed = nextNodeTier(domain.NodeTierT2, true, 70, unknown, 3, now, &oldChange, &st)
	if tier != domain.NodeTierT2 || changed || st.High != 0 {
		t.Fatalf("unknown health: tier=%v changed=%v streak=%+v", tier, changed, st)
	}
}
