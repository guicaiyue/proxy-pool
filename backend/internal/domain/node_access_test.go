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

func nodeAccessTestCandidates() (via, direct NodeAccessPath) {
	via = testPath("nk_l", "nk_a", "nk_l")
	direct = testPath("nk_l", "nk_l")
	via.ScanRank, direct.ScanRank = 2, 1
	return via, direct
}

func healthySample(ewma float64, checked time.Time) NodeAccessPathHealth {
	lat := int64(ewma)
	return NodeAccessPathHealth{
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
	downPath := NodeAccessPathHealth{State: HealthDown, FailureCount: 3, ConsecutiveFailures: 3, SampleCount: 3}
	failedOnce := NodeAccessPathHealth{State: HealthDegraded, FailureCount: 1, ConsecutiveFailures: 1, SampleCount: 1, CheckedAt: &now}
	degradedWithSuccess := NodeAccessPathHealth{State: HealthDegraded, FailureCount: 1, ConsecutiveFailures: 1, SuccessCount: 1, SampleCount: 2, EWMAms: 60, P95ms: 60, CheckedAt: &now}

	disabledRoutes := nodeAccessTestRoutes()
	disabledRoutes[2].Disabled = true

	cases := []struct {
		name   string
		cand   NodeAccessPath
		h      NodeAccessPathHealth
		has    bool
		routes []NodeRoute
		health HealthIndex
		want   bool
	}{
		{"transit direct-healthy unmeasured", via, NodeAccessPathHealth{}, false, routes, healthy, false},
		{"direct direct-healthy unmeasured", direct, NodeAccessPathHealth{}, false, routes, healthy, true},
		{"transit direct-down unmeasured", via, NodeAccessPathHealth{}, false, routes, down, false},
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
		got := NodeAccessCandidateUsableLookup(tc.cand.Hops, "nk_l", tc.h, tc.has, linearNodeRouteLookup(tc.routes), tc.health, now, 0)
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
		via.Tag:    healthySample(40, now),
		direct.Tag: {State: HealthDown, ConsecutiveFailures: 3, FailureCount: 3},
	}
	chosen, ok := SelectNodeAccessCandidate([]NodeAccessPath{via, direct}, health, routes, down, "nk_l", NodeAccessSelection{}, now, 0, 0)
	if !ok || chosen.Tag != via.Tag {
		t.Fatalf("chosen=%s ok=%v, want transit recovery %s", chosen.Tag, ok, via.Tag)
	}

	// No fresh sample at all: nothing selectable.
	if _, ok := SelectNodeAccessCandidate([]NodeAccessPath{via, direct}, PathHealthIndex{}, routes, down, "nk_l", NodeAccessSelection{}, now, 0, 0); ok {
		t.Fatalf("landing down with no sample must not be selectable")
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
	fresh.EWMAms = 500
	fresh.P95ms = 600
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
	zeroLatency := healthySample(0, now)
	noSuccess := healthySample(40, now)
	noSuccess.SuccessCount = 0

	cases := []struct {
		name string
		h    NodeAccessPathHealth
		want bool
	}{
		{"fresh success", fresh, true},
		{"aged healthy", aged, false},
		{"flagged stale", flagged, false},
		{"failed after old EWMA", failed, false},
		{"nil checked", healthySample(40, now), false}, // overwritten below
		{"zero latency is not a successful measurement", zeroLatency, false},
		{"no successes", noSuccess, false},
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

// TestNodeAccessCandidateUsableRequiresFreshSampleForDownLanding is the aged
// counterpart of the recovery table: a 7-day-old healthy sample cannot prove a
// down landing reachable, and an explicitly stale one is rejected as well.
func TestNodeAccessCandidateUsableRequiresFreshSampleForDownLanding(t *testing.T) {
	now := time.Unix(5000, 0).UTC()
	const maxAge = 15 * time.Minute
	via, _ := nodeAccessTestCandidates()
	lookup := linearNodeRouteLookup(nodeAccessTestRoutes())
	down := HealthIndex{"nk_l": {State: HealthDown}}
	aged := healthySample(40, now.Add(-7*24*time.Hour))
	flagged := healthySample(40, now)
	flagged.Stale = true
	if NodeAccessCandidateUsableLookup(via.Hops, "nk_l", aged, true, lookup, down, now, maxAge) {
		t.Error("aged healthy sample recovered a down landing")
	}
	if NodeAccessCandidateUsableLookup(via.Hops, "nk_l", flagged, true, lookup, down, now, maxAge) {
		t.Error("explicitly stale sample recovered a down landing")
	}
	if !NodeAccessCandidateUsableLookup(via.Hops, "nk_l", healthySample(40, now), true, lookup, down, now, maxAge) {
		t.Error("fresh successful sample rejected for down landing")
	}
}

func TestSelectNodeAccessCandidateScanOrderAndQualifiedFailover(t *testing.T) {
	now := time.Unix(6000, 0)
	via, direct := nodeAccessTestCandidates()
	unranked := testPath("nk_l", "nk_b", "nk_l")
	cands := []NodeAccessPath{unranked, via, direct}
	head := NodeAccessSelection{Tag: direct.Tag}
	backup := NodeAccessSelection{Tag: via.Tag}
	tests := []struct {
		name          string
		current       NodeAccessSelection
		limit         int64
		direct, relay NodeAccessPathHealth
		want          string
	}{
		{"rank beats latest fastest", NodeAccessSelection{}, 0, healthySample(100, now), healthySample(10, now), direct.Tag},
		{"faster backup does not switch", head, 200, healthySample(100, now), healthySample(10, now), direct.Tag},
		{"at limit remains current", head, 100, healthySample(100, now), healthySample(10, now), direct.Tag},
		{"over limit switches", head, 50, healthySample(100, now), healthySample(50, now), via.Tag},
		{"neither meets limit keeps usable path", head, 50, healthySample(100, now), healthySample(75, now), direct.Tag},
		{"current fails with qualified fallback", head, 50, NodeAccessPathHealth{State: HealthDown}, healthySample(50, now), via.Tag},
		{"current fails; usable backup still serves looser ports", head, 50, NodeAccessPathHealth{State: HealthDown}, healthySample(75, now), via.Tag},
		{"degraded current switches", head, 0, NodeAccessPathHealth{State: HealthDegraded}, healthySample(75, now), via.Tag},
		{"expired relay never qualifies", head, 50, healthySample(100, now), healthySample(25, now.Add(-2*time.Minute)), direct.Tag},
		{"no healthy path, even if unranked relay is fast", head, 50, NodeAccessPathHealth{State: HealthDown}, NodeAccessPathHealth{}, ""},
		{"recovered primary does not displace usable backup", backup, 50, healthySample(20, now), healthySample(40, now), via.Tag},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			health := PathHealthIndex{direct.Tag: tc.direct, via.Tag: tc.relay, unranked.Tag: healthySample(1, now)}
			got, ok := SelectNodeAccessCandidate(cands, health, nodeAccessTestRoutes(), nil, "nk_l", tc.current, now, tc.limit, time.Minute)
			if ok != (tc.want != "") || got.Tag != tc.want {
				t.Fatalf("selected %q/%t, want %q", got.Tag, ok, tc.want)
			}
		})
	}
}
