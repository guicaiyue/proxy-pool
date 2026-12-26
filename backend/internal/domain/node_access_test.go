package domain

import (
	"testing"
	"time"
)

func nodeAccessTestRoutes() []NodeRoute {
	return []NodeRoute{
		{Key: "nk_a", Protocol: "socks"},
		{Key: "nk_b", Protocol: "socks"},
		{Key: "nk_l", Protocol: "socks"},
	}
}

func nodeAccessTestCandidates() (via, direct ChainCandidate) {
	via = ChainCandidate{ChainID: 41, Slot: 0, Hops: []NodeKey{"nk_a", "nk_l"}, PathKey: NodeChainPathKey(41, "nk_l", []NodeKey{"nk_a", "nk_l"}), Active: true}
	direct = ChainCandidate{ChainID: 41, Slot: 1, Hops: []NodeKey{"nk_l"}, PathKey: NodeChainPathKey(41, "nk_l", []NodeKey{"nk_l"}), Active: true}
	return via, direct
}

func healthySample(ewma float64, checked time.Time) ChainCandidateHealth {
	lat := int64(ewma)
	return ChainCandidateHealth{
		State:        HealthHealthy,
		LatencyMS:    &lat,
		EWMAms:       ewma,
		P95ms:        ewma,
		SampleCount:  10,
		SuccessCount: 10,
		CheckedAt:    &checked,
		UpdatedAt:    checked,
	}
}

func TestNodeAccessCandidateUsable(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	via, direct := nodeAccessTestCandidates()
	routes := nodeAccessTestRoutes()
	healthy := HealthIndex{"nk_l": {State: HealthHealthy}}
	down := HealthIndex{"nk_l": {State: HealthDown}}
	fresh := healthySample(40, now)
	stale := fresh
	stale.Stale = true
	downPath := ChainCandidateHealth{State: HealthDown, FailureCount: 3, ConsecutiveFailures: 3, SampleCount: 3}
	failedOnce := ChainCandidateHealth{State: HealthDegraded, FailureCount: 1, ConsecutiveFailures: 1, SampleCount: 1, CheckedAt: &now}
	degradedWithSuccess := ChainCandidateHealth{State: HealthDegraded, FailureCount: 1, ConsecutiveFailures: 1, SuccessCount: 1, SampleCount: 2, EWMAms: 60, P95ms: 60, CheckedAt: &now}

	disabledRoutes := nodeAccessTestRoutes()
	disabledRoutes[2].Disabled = true

	cases := []struct {
		name   string
		cand   ChainCandidate
		h      ChainCandidateHealth
		has    bool
		routes []NodeRoute
		health HealthIndex
		want   bool
	}{
		{"transit direct-healthy unmeasured", via, ChainCandidateHealth{}, false, routes, healthy, true},
		{"direct direct-healthy unmeasured", direct, ChainCandidateHealth{}, false, routes, healthy, true},
		{"transit direct-down unmeasured", via, ChainCandidateHealth{}, false, routes, down, false},
		{"transit direct-down fresh sample", via, fresh, true, routes, down, true},
		{"transit direct-down stale sample", via, stale, true, routes, down, false},
		{"transit direct-down down path", via, downPath, true, routes, down, false},
		{"transit direct-down failure-only sample", via, failedOnce, true, routes, down, false},
		{"transit direct-down degraded after prior success", via, degradedWithSuccess, true, routes, down, false},
		{"direct direct-down fresh sample", direct, fresh, true, routes, down, true},
		{"landing disabled", via, fresh, true, disabledRoutes, down, false},
		{"transit hop down", via, fresh, true, routes, HealthIndex{"nk_a": {State: HealthDown}, "nk_l": {State: HealthHealthy}}, false},
		{"direct down path while node healthy", direct, downPath, true, routes, healthy, false},
	}
	for _, tc := range cases {
		got := NodeAccessCandidateUsable(tc.cand.Hops, "nk_l", tc.h, tc.has, tc.routes, tc.health, now, 0)
		if got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestSelectNodeAccessCandidateRecoversLandingWithSample(t *testing.T) {
	now := time.Unix(2000, 0).UTC()
	via, direct := nodeAccessTestCandidates()
	routes := nodeAccessTestRoutes()
	down := HealthIndex{"nk_l": {State: HealthDown}}
	health := PathHealthIndex{
		via.PathKey:    healthySample(40, now),
		direct.PathKey: {State: HealthDown, ConsecutiveFailures: 3, FailureCount: 3},
	}
	chosen, ok := SelectNodeAccessCandidate([]ChainCandidate{via, direct}, health, routes, down, "nk_l", NodeChainSelection{}, now, 50, 0)
	if !ok || chosen.PathKey != via.PathKey {
		t.Fatalf("chosen=%s ok=%v, want transit recovery", chosen.PathKey, ok)
	}

	// Explicit node-chain selection keeps its landing-health gate.
	if _, ok := SelectNodeChainCandidate([]ChainCandidate{via, direct}, health, routes, down, "nk_l", NodeChainSelection{}, now, 50, 0); ok {
		t.Fatalf("explicit node-chain selector must not recover a down landing")
	}

	// No fresh sample at all: nothing selectable.
	if _, ok := SelectNodeAccessCandidate([]ChainCandidate{via, direct}, PathHealthIndex{}, routes, down, "nk_l", NodeChainSelection{}, now, 50, 0); ok {
		t.Fatalf("landing down with no sample must not be selectable")
	}
}

func TestSelectNodeAccessCandidateDwellAndTolerance(t *testing.T) {
	now := time.Unix(3000, 0).UTC()
	via, direct := nodeAccessTestCandidates()
	routes := nodeAccessTestRoutes()
	healthy := HealthIndex{"nk_l": {State: HealthHealthy}}

	// Direct measured faster wins initially.
	health := PathHealthIndex{via.PathKey: healthySample(180, now), direct.PathKey: healthySample(100, now)}
	chosen, ok := SelectNodeAccessCandidate([]ChainCandidate{via, direct}, health, routes, healthy, "nk_l", NodeChainSelection{}, now, 50, 0)
	if !ok || chosen.PathKey != direct.PathKey {
		t.Fatalf("initial chosen=%s ok=%v, want direct", chosen.PathKey, ok)
	}

	// During dwell the faster transit challenger does not replace direct.
	health = PathHealthIndex{via.PathKey: healthySample(40, now), direct.PathKey: healthySample(100, now)}
	chosen, _ = SelectNodeAccessCandidate([]ChainCandidate{via, direct}, health, routes, healthy, "nk_l", NodeChainSelection{PathKey: direct.PathKey, Since: now}, now.Add(10*time.Second), 50, 0)
	if chosen.PathKey != direct.PathKey {
		t.Fatalf("switched during dwell to %s", chosen.PathKey)
	}

	// After dwell, a challenger within tolerance keeps the current path.
	health = PathHealthIndex{via.PathKey: healthySample(80, now), direct.PathKey: healthySample(100, now)}
	chosen, _ = SelectNodeAccessCandidate([]ChainCandidate{via, direct}, health, routes, healthy, "nk_l", NodeChainSelection{PathKey: direct.PathKey, Since: now}, now.Add(200*time.Second), 50, 0)
	if chosen.PathKey != direct.PathKey {
		t.Fatalf("switched within tolerance to %s", chosen.PathKey)
	}

	// Beyond dwell and tolerance the challenger wins.
	health = PathHealthIndex{via.PathKey: healthySample(40, now), direct.PathKey: healthySample(100, now)}
	chosen, _ = SelectNodeAccessCandidate([]ChainCandidate{via, direct}, health, routes, healthy, "nk_l", NodeChainSelection{PathKey: direct.PathKey, Since: now}, now.Add(200*time.Second), 50, 0)
	if chosen.PathKey != via.PathKey {
		t.Fatalf("chosen=%s after dwell+tolerance, want transit", chosen.PathKey)
	}
}

func TestSelectCandidatesWithReachability(t *testing.T) {
	routes := []NodeRoute{
		{Key: "nk_a", Protocol: "socks", Country: "US"},
		{Key: "nk_l", Protocol: "socks", Country: "JP"},
	}
	lat := int64(300)
	health := HealthIndex{
		"nk_a": {State: HealthHealthy, LatencyMS: &lat},
		"nk_l": {State: HealthDown},
	}
	filter := Filter{Countries: []string{"JP"}}

	if got := SelectCandidates(routes, health, nil, filter); len(got) != 0 {
		t.Fatalf("without reachability: %v, want empty", got)
	}
	got := SelectCandidatesWithReachability(routes, health, nil, filter, map[NodeKey]bool{"nk_l": true})
	if len(got) != 1 || got[0] != "nk_l" {
		t.Fatalf("with reachability: %v, want [nk_l]", got)
	}

	// A latency gate is still enforced: an unreachable direct baseline cannot
	// satisfy it.
	maxLat := int64(100)
	latFilter := Filter{Countries: []string{"JP"}, MaxLatencyMS: &maxLat}
	if got := SelectCandidatesWithReachability(routes, health, nil, latFilter, map[NodeKey]bool{"nk_l": true}); len(got) != 0 {
		t.Fatalf("reachability bypassed latency gate: %v", got)
	}
}

// TestCandidateSampleFreshnessSharedRule pins the one validity rule used by
// down-landing recovery, routing selection, dwell checks and gain comparison:
// only a recent successful sample qualifies. A failed probe after an old
// EWMA, an explicitly flagged stale sample and an aged healthy sample are
// rejected; the historical EWMA is still returned for statistics elsewhere.
func TestCandidateSampleFreshnessSharedRule(t *testing.T) {
	now := time.Unix(3000, 0).UTC()
	const maxAge = 15 * time.Minute
	fresh := healthySample(40, now.Add(-5*time.Minute))
	aged := healthySample(20, now.Add(-2*time.Hour))
	flagged := fresh
	flagged.Stale = true
	failed := healthySample(20, now)
	lat := int64(280)
	failed.State = HealthDegraded
	failed.FailureCount = 1
	failed.ConsecutiveFailures = 1
	failed.LatencyMS = &lat
	failed.EWMAms = 280
	failed.UpdatedAt = now

	cases := []struct {
		name string
		h    ChainCandidateHealth
		want bool
	}{
		{"fresh success", fresh, true},
		{"aged healthy", aged, false},
		{"flagged stale", flagged, false},
		{"failed after old EWMA", failed, false},
		{"nil checked", healthySample(40, now), false}, // overwritten below
	}
	cases[4].h.CheckedAt = nil
	for _, tc := range cases {
		if got := CandidateSampleFresh(tc.h, now, maxAge); got != tc.want {
			t.Errorf("%s: CandidateSampleFresh=%v, want %v", tc.name, got, tc.want)
		}
	}
	if lat, ok := CandidateSampleLatency(fresh, now, maxAge); !ok || lat != 40 {
		t.Errorf("fresh latency = %v/%v, want 40/true", lat, ok)
	}
	if _, ok := CandidateSampleLatency(failed, now, maxAge); ok {
		t.Error("failed sample produced a gain latency")
	}
	// maxAge<=0 disables only the age bound; successful-state checks remain.
	if !CandidateSampleFresh(aged, now, 0) {
		t.Error("age bound disabled should accept a successful aged sample")
	}
}

// TestSelectNodeAccessCandidateIgnoresAgedDirectMeasurement: with a healthy
// landing, selection still prefers a fresh measured transit over an aged
// direct sample even if the aged EWMA is much faster. A fresh fast direct
// keeps winning.
func TestSelectNodeAccessCandidateIgnoresAgedDirectMeasurement(t *testing.T) {
	now := time.Unix(4000, 0).UTC()
	via, direct := nodeAccessTestCandidates()
	routes := nodeAccessTestRoutes()
	healthy := HealthIndex{"nk_l": {State: HealthHealthy}}
	const maxAge = 15 * time.Minute
	old := now.Add(-24 * time.Hour)
	agedDirect := healthySample(10, old)
	health := PathHealthIndex{
		via.PathKey:    healthySample(120, now),
		direct.PathKey: agedDirect,
	}
	chosen, ok := SelectNodeAccessCandidate([]ChainCandidate{via, direct}, health, routes, healthy, "nk_l", NodeChainSelection{}, now, 50, maxAge)
	if !ok || chosen.PathKey != via.PathKey {
		t.Fatalf("aged direct chosen: %s ok=%v, want fresh transit", chosen.PathKey, ok)
	}
	health[direct.PathKey] = healthySample(10, now)
	chosen, ok = SelectNodeAccessCandidate([]ChainCandidate{via, direct}, health, routes, healthy, "nk_l", NodeChainSelection{}, now, 50, maxAge)
	if !ok || chosen.PathKey != direct.PathKey {
		t.Fatalf("fresh fast direct not chosen: %s ok=%v", chosen.PathKey, ok)
	}
}

// TestNodeAccessCandidateUsableRequiresFreshSampleForDownLanding is the aged
// counterpart of the recovery table: a 7-day-old healthy sample cannot prove a
// down landing reachable, and an explicitly stale one is rejected as well.
func TestNodeAccessCandidateUsableRequiresFreshSampleForDownLanding(t *testing.T) {
	now := time.Unix(5000, 0).UTC()
	const maxAge = 15 * time.Minute
	via, _ := nodeAccessTestCandidates()
	routes := nodeAccessTestRoutes()
	down := HealthIndex{"nk_l": {State: HealthDown}}
	aged := healthySample(40, now.Add(-7*24*time.Hour))
	flagged := healthySample(40, now)
	flagged.Stale = true
	if NodeAccessCandidateUsable(via.Hops, "nk_l", aged, true, routes, down, now, maxAge) {
		t.Error("aged healthy sample recovered a down landing")
	}
	if NodeAccessCandidateUsable(via.Hops, "nk_l", flagged, true, routes, down, now, maxAge) {
		t.Error("explicitly stale sample recovered a down landing")
	}
	if !NodeAccessCandidateUsable(via.Hops, "nk_l", healthySample(40, now), true, routes, down, now, maxAge) {
		t.Error("fresh successful sample rejected for down landing")
	}
}
