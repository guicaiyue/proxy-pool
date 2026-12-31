package domain

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestNodeAccessLandingValidate(t *testing.T) {
	if err := (NodeAccessLanding{}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty landing key err = %v, want ErrInvalid", err)
	}
	if err := (NodeAccessLanding{LandingNodeKey: "  "}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("whitespace landing key err = %v, want ErrInvalid", err)
	}
	// Normalize trims the landing key and initializes nil slices; the trimmed
	// identity then validates.
	l := NodeAccessLanding{LandingNodeKey: " nk_land "}.Normalize()
	if l.LandingNodeKey != "nk_land" {
		t.Fatalf("Normalize landing key = %q, want trimmed", l.LandingNodeKey)
	}
	if l.Hops == nil || l.Paths == nil || len(l.Hops) != 0 || len(l.Paths) != 0 {
		t.Fatalf("Normalize slices = Hops %v Paths %v, want empty non-nil", l.Hops, l.Paths)
	}
	if err := l.Validate(); err != nil {
		t.Fatalf("trimmed landing with empty Hops err = %v", err)
	}

	cases := []struct {
		name string
		hops []NodeKey
		ok   bool
	}{
		{"no hops before first selection", nil, true},
		{"direct landing", []NodeKey{"nk_land"}, true},
		{"prefix plus landing", []NodeKey{"nk_a", "nk_land"}, true},
		{"last hop not landing", []NodeKey{"nk_a"}, false},
		{"two hops ending elsewhere", []NodeKey{"nk_a", "nk_other"}, false},
		{"landing repeated in prefix", []NodeKey{"nk_land", "nk_land"}, false},
		{"three hops", []NodeKey{"nk_a", "nk_b", "nk_land"}, false},
		{"four hops", []NodeKey{"nk_a", "nk_b", "nk_c", "nk_land"}, false},
	}
	for _, tc := range cases {
		l := NodeAccessLanding{LandingNodeKey: "nk_land", Hops: tc.hops}
		err := l.Validate()
		if tc.ok && err != nil {
			t.Errorf("%s: unexpected error: %v", tc.name, err)
		}
		if !tc.ok && !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", tc.name, err)
		}
	}
}

// TestNodeAccessPathTagIsContentAddressed pins the path identity rule: the tag
// is the terminal outbound tag of the hop sequence, so it depends only on the
// hops (no chain id salt and no call-order state). Every path fixture used by
// the domain tests is built through testPath, which derives this same tag.
func TestNodeAccessPathTagIsContentAddressed(t *testing.T) {
	relay := testPath("nk_land", "nk_a", "nk_land")
	if relay.Tag != "p:nk_a/nk_land" {
		t.Fatalf("relay path tag = %q, want p:nk_a/nk_land", relay.Tag)
	}
	if relay.RelayNodeKey != "nk_a" || relay.LandingNodeKey != "nk_land" {
		t.Fatalf("relay path identity = relay %q landing %q", relay.RelayNodeKey, relay.LandingNodeKey)
	}
	if err := ValidateNodeAccessPath(relay.LandingNodeKey, relay.RelayNodeKey, relay.Tag, relay.Hops); err != nil {
		t.Fatalf("testPath relay fixture does not validate: %v", err)
	}
	direct := testPath("nk_land", "nk_land")
	if direct.Tag != "n:nk_land" {
		t.Fatalf("direct path tag = %q, want n:nk_land", direct.Tag)
	}
	if direct.RelayNodeKey != "" {
		t.Fatalf("direct path relay = %q, want empty", direct.RelayNodeKey)
	}
	if err := ValidateNodeAccessPath(direct.LandingNodeKey, direct.RelayNodeKey, direct.Tag, direct.Hops); err != nil {
		t.Fatalf("testPath direct fixture does not validate: %v", err)
	}

	// Same hops always produce the same tag.
	hops := []NodeKey{"nk_a", "nk_land"}
	for i := 0; i < 3; i++ {
		if got := testPath("nk_land", hops...).Tag; got != "p:nk_a/nk_land" {
			t.Fatalf("call %d tag = %q, want p:nk_a/nk_land", i, got)
		}
	}
	if a, b := testPath("nk_land", "nk_a", "nk_land"), testPath("nk_land", "nk_a", "nk_land"); a.Tag != b.Tag {
		t.Fatalf("same hops produced different tags: %q vs %q", a.Tag, b.Tag)
	}

	// A different landing terminal hop gives a different tag even with the
	// same relay.
	if testPath("nk_l1", "nk_a", "nk_l1").Tag == testPath("nk_l2", "nk_a", "nk_l2").Tag {
		t.Fatal("different landing terminal hops share one tag")
	}
	if got := testPath("nk_l1", "nk_a", "nk_l1").Tag; got != "p:nk_a/nk_l1" {
		t.Fatalf("tag = %q, want p:nk_a/nk_l1", got)
	}
	if got := testPath("nk_l2", "nk_a", "nk_l2").Tag; got != "p:nk_a/nk_l2" {
		t.Fatalf("tag = %q, want p:nk_a/nk_l2", got)
	}
	// A different relay with the same landing also changes the tag.
	if testPath("nk_land", "nk_a", "nk_land").Tag == testPath("nk_land", "nk_b", "nk_land").Tag {
		t.Fatal("different relays share one tag")
	}
	// Direct and relay paths to the same landing differ.
	if direct.Tag == relay.Tag {
		t.Fatal("direct and relay paths share one tag")
	}
}

func TestNodeTier(t *testing.T) {
	for _, tier := range []NodeTier{NodeTierHigh, NodeTierNormal, NodeTierBad} {
		if !tier.Valid() {
			t.Errorf("tier %d should be valid", tier)
		}
	}
	if NodeTier(0).Valid() || NodeTier(4).Valid() {
		t.Fatal("invalid tiers accepted")
	}
	if NodeTierHigh != 1 || NodeTierNormal != 2 || NodeTierBad != 3 {
		t.Fatalf("tier constants = %d,%d,%d", NodeTierHigh, NodeTierNormal, NodeTierBad)
	}
	if NodeTierHigh.String() != "T1" || NodeTier(9).String() != "unknown" {
		t.Fatalf("tier strings = %q, %q", NodeTierHigh.String(), NodeTier(9).String())
	}
	state := NodeQualityState{NodeKey: "nk_a", Tier: NodeTierHigh, QualityScore: 0.9}
	if state.NodeKey != "nk_a" || state.Tier != NodeTierHigh {
		t.Fatalf("quality state = %+v", state)
	}
}

func TestSelectNodeAccessCandidateFixedLanding(t *testing.T) {
	routes := []NodeRoute{
		{Key: "nk_land"},
		{Key: "nk_a"},
		{Key: "nk_b"},
		{Key: "nk_off", Disabled: true},
	}
	health := HealthIndex{
		"nk_land": {State: HealthHealthy},
		"nk_a":    {State: HealthHealthy},
		"nk_b":    {State: HealthHealthy},
		"nk_off":  {State: HealthHealthy},
	}
	latA := int64(100)
	latB := int64(200)
	viaA := testPath("nk_land", "nk_a", "nk_land")
	viaB := testPath("nk_land", "nk_b", "nk_land")
	off := testPath("nk_land", "nk_off", "nk_land")
	bad := testPath("nk_land", "nk_a", "nk_other")
	cands := []NodeAccessPath{viaA, viaB, off, bad}
	ph := PathHealthIndex{
		viaA.Tag: {State: HealthHealthy, EWMAms: 100, SampleCount: 5, LatencyMS: &latA},
		viaB.Tag: {State: HealthHealthy, EWMAms: 200, SampleCount: 5, LatencyMS: &latB},
		off.Tag:  {State: HealthHealthy, EWMAms: 10},
		bad.Tag:  {State: HealthHealthy, EWMAms: 1},
	}
	now := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	chosen, ok := SelectNodeAccessCandidate(cands, ph, routes, health, "nk_land", NodeAccessSelection{}, now, 50, 0)
	if !ok || chosen.Tag != "p:nk_a/nk_land" {
		t.Fatalf("chosen = %+v ok=%v, want p:nk_a/nk_land", chosen, ok)
	}

	// Current viaA within dwell is kept even though viaB is faster.
	ph[viaB.Tag] = NodeAccessPathHealth{State: HealthHealthy, EWMAms: 10, SampleCount: 5, LatencyMS: &latB}
	chosen, ok = SelectNodeAccessCandidate(cands, ph, routes, health, "nk_land", NodeAccessSelection{Tag: viaA.Tag, Since: now.Add(-30 * time.Second)}, now, 50, 0)
	if !ok || chosen.Tag != viaA.Tag {
		t.Fatalf("dwell chosen = %+v ok=%v, want %s", chosen, ok, viaA.Tag)
	}
	// After dwell, with tolerance 50 and best 10 vs current 100, viaB wins.
	chosen, ok = SelectNodeAccessCandidate(cands, ph, routes, health, "nk_land", NodeAccessSelection{Tag: viaA.Tag, Since: now.Add(-5 * time.Minute)}, now, 50, 0)
	if !ok || chosen.Tag != viaB.Tag {
		t.Fatalf("post-dwell chosen = %+v ok=%v, want %s", chosen, ok, viaB.Tag)
	}
	// Landing down without a fresh end-to-end sample makes the landing
	// unavailable even with healthy candidates.
	health["nk_land"] = Health{State: HealthDown}
	if _, ok := SelectNodeAccessCandidate(cands, ph, routes, health, "nk_land", NodeAccessSelection{}, now, 50, 0); ok {
		t.Fatal("landing down without fresh sample should have no selection")
	}
	// Landing disabled makes the landing unavailable.
	health["nk_land"] = Health{State: HealthHealthy}
	routes[0].Disabled = true
	if _, ok := SelectNodeAccessCandidate(cands, ph, routes, health, "nk_land", NodeAccessSelection{}, now, 50, 0); ok {
		t.Fatal("landing disabled should have no selection")
	}
}

func TestNodeAccessCandidateLookupMatchesSlice(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	freshAt := now.Add(-10 * time.Second)
	staleAt := now.Add(-30 * time.Minute)
	lat := int64(80)
	fresh := NodeAccessPathHealth{State: HealthHealthy, EWMAms: 80, LatencyMS: &lat, SuccessCount: 3, SampleCount: 3, CheckedAt: &freshAt}
	stale := fresh
	stale.CheckedAt = &staleAt
	down := fresh
	down.State = HealthDown

	baseRoutes := []NodeRoute{
		{Key: "nk_land", Protocol: "socks"},
		{Key: "nk_r1", Protocol: "socks"},
		{Key: "nk_r2", Protocol: "socks"},
	}
	cands := []NodeAccessPath{
		testPath("nk_land", "nk_land"),
		testPath("nk_land", "nk_r1", "nk_land"),
		testPath("nk_land", "nk_r2", "nk_land"),
	}
	directTag, via1Tag, via2Tag := cands[0].Tag, cands[1].Tag, cands[2].Tag

	cases := []struct {
		name       string
		landing    NodeKey
		hops       []NodeKey
		routes     []NodeRoute
		nodeHealth HealthIndex
		candHealth NodeAccessPathHealth
		hasCand    bool
		cands      []NodeAccessPath
		pathHealth PathHealthIndex
		current    NodeAccessSelection
		tolerance  int
		staleAfter time.Duration
	}{
		{
			name: "healthy direct", landing: "nk_land", hops: []NodeKey{"nk_land"}, routes: baseRoutes,
			candHealth: fresh, hasCand: true, cands: cands,
			pathHealth: PathHealthIndex{directTag: fresh, via1Tag: fresh}, staleAfter: time.Minute,
		},
		{
			name: "landing missing", landing: "nk_missing", hops: []NodeKey{"nk_missing"}, routes: baseRoutes,
			candHealth: fresh, hasCand: true, cands: cands, pathHealth: PathHealthIndex{directTag: fresh}, staleAfter: time.Minute,
		},
		{
			name:    "landing disabled",
			landing: "nk_land", hops: []NodeKey{"nk_land"},
			routes:     []NodeRoute{{Key: "nk_land", Disabled: true}, {Key: "nk_r1"}},
			candHealth: fresh, hasCand: true, cands: cands, pathHealth: PathHealthIndex{directTag: fresh}, staleAfter: time.Minute,
		},
		{
			name: "landing blank", landing: "  ", hops: []NodeKey{"  "}, routes: baseRoutes,
			candHealth: fresh, hasCand: true, cands: cands, staleAfter: time.Minute,
		},
		{
			name: "transit hop missing", landing: "nk_land", hops: []NodeKey{"nk_absent", "nk_land"}, routes: baseRoutes,
			nodeHealth: HealthIndex{"nk_land": {State: HealthDown}}, candHealth: fresh, hasCand: true,
			cands: cands, pathHealth: PathHealthIndex{via1Tag: fresh, via2Tag: fresh}, staleAfter: time.Minute,
		},
		{
			name: "transit hop disabled", landing: "nk_land", hops: []NodeKey{"nk_r1", "nk_land"},
			routes:     []NodeRoute{{Key: "nk_land"}, {Key: "nk_r1", Disabled: true}, {Key: "nk_r2"}},
			nodeHealth: HealthIndex{"nk_land": {State: HealthDown}}, candHealth: fresh, hasCand: true,
			cands: cands, pathHealth: PathHealthIndex{via1Tag: fresh, via2Tag: fresh}, staleAfter: time.Minute,
		},
		{
			name: "transit HealthUnknown usable with down landing and fresh sample", landing: "nk_land", hops: []NodeKey{"nk_r1", "nk_land"}, routes: baseRoutes,
			nodeHealth: HealthIndex{"nk_land": {State: HealthDown}, "nk_r1": {State: HealthUnknown}}, candHealth: fresh, hasCand: true,
			cands: cands, pathHealth: PathHealthIndex{via1Tag: fresh}, staleAfter: time.Minute,
		},
		{
			name: "transit HealthDown unusable", landing: "nk_land", hops: []NodeKey{"nk_r1", "nk_land"}, routes: baseRoutes,
			nodeHealth: HealthIndex{"nk_land": {State: HealthDown}, "nk_r1": {State: HealthDown}}, candHealth: fresh, hasCand: true,
			cands: cands, pathHealth: PathHealthIndex{via1Tag: fresh, via2Tag: fresh}, staleAfter: time.Minute,
		},
		{
			name: "landing down with stale sample", landing: "nk_land", hops: []NodeKey{"nk_r1", "nk_land"}, routes: baseRoutes,
			nodeHealth: HealthIndex{"nk_land": {State: HealthDown}}, candHealth: stale, hasCand: true,
			cands: cands, pathHealth: PathHealthIndex{via1Tag: stale}, staleAfter: time.Minute,
		},
		{
			name: "candidate HealthDown", landing: "nk_land", hops: []NodeKey{"nk_r1", "nk_land"}, routes: baseRoutes,
			nodeHealth: HealthIndex{"nk_land": {State: HealthDown}}, candHealth: down, hasCand: true,
			cands: cands, pathHealth: PathHealthIndex{via1Tag: down}, staleAfter: time.Minute,
		},
		{
			name: "dwell keeps current candidate", landing: "nk_land", hops: []NodeKey{"nk_r2", "nk_land"}, routes: baseRoutes,
			candHealth: fresh, hasCand: true, cands: cands,
			pathHealth: PathHealthIndex{directTag: fresh, via1Tag: {State: HealthHealthy, EWMAms: 10, SuccessCount: 2, CheckedAt: &freshAt}, via2Tag: {State: HealthHealthy, EWMAms: 40, SuccessCount: 2, CheckedAt: &freshAt}},
			current:    NodeAccessSelection{Tag: directTag, Since: now.Add(-time.Second)}, tolerance: 50, staleAfter: time.Minute,
		},
		{
			name: "duplicate route key first disabled wins", landing: "nk_land", hops: []NodeKey{"nk_land"},
			routes:     []NodeRoute{{Key: "nk_land", Disabled: true}, {Key: "nk_land", Disabled: false}},
			candHealth: fresh, hasCand: true, cands: cands, pathHealth: PathHealthIndex{directTag: fresh}, staleAfter: time.Minute,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Build a non-slice lookup (map keeping the first route per key).
			m := make(map[NodeKey]NodeRoute, len(tc.routes))
			for _, r := range tc.routes {
				if _, exists := m[r.Key]; !exists {
					m[r.Key] = r
				}
			}
			lookup := func(key NodeKey) (NodeRoute, bool) {
				r, ok := m[key]
				return r, ok
			}
			wantU := NodeAccessCandidateUsable(tc.hops, tc.landing, tc.candHealth, tc.hasCand, tc.routes, tc.nodeHealth, now, tc.staleAfter)
			gotU := NodeAccessCandidateUsableLookup(tc.hops, tc.landing, tc.candHealth, tc.hasCand, lookup, tc.nodeHealth, now, tc.staleAfter)
			if gotU != wantU {
				t.Errorf("NodeAccessCandidateUsableLookup = %v, slice version = %v", gotU, wantU)
			}
			for i := 0; i < len(tc.hops)-1 && len(tc.hops) > 0; i++ {
				if gotHop := nodeAccessHopUsableLookup(tc.hops[i], lookup, tc.nodeHealth); gotHop != nodeAccessHopUsable(tc.hops[i], tc.routes, tc.nodeHealth) {
					t.Errorf("hop %d usable = %v, want %v", i, gotHop, nodeAccessHopUsable(tc.hops[i], tc.routes, tc.nodeHealth))
				}
			}
			wantSel, wantOK := SelectNodeAccessCandidate(tc.cands, tc.pathHealth, tc.routes, tc.nodeHealth, tc.landing, tc.current, now, tc.tolerance, tc.staleAfter)
			gotSel, gotOK := SelectNodeAccessCandidateLookup(tc.cands, tc.pathHealth, lookup, tc.nodeHealth, tc.landing, tc.current, now, tc.tolerance, tc.staleAfter)
			if gotOK != wantOK || !reflect.DeepEqual(gotSel, wantSel) {
				t.Errorf("SelectNodeAccessCandidateLookup = (%+v, %v), slice version = (%+v, %v)", gotSel, gotOK, wantSel, wantOK)
			}
		})
	}
}

// TestSelectNodeAccessCandidateTieBreakByTagIndependentOfOrder pins the
// deterministic tie-break: on equal scores and equal measured status the
// lexicographically smallest content tag wins, regardless of candidate order.
func TestSelectNodeAccessCandidateTieBreakByTagIndependentOfOrder(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	routes := []NodeRoute{{Key: "nk_land"}, {Key: "nk_a"}, {Key: "nk_b"}}
	health := HealthIndex{
		"nk_land": {State: HealthHealthy},
		"nk_a":    {State: HealthHealthy},
		"nk_b":    {State: HealthHealthy},
	}
	equal := NodeAccessPathHealth{State: HealthHealthy, EWMAms: 100, P95ms: 100, SampleCount: 5, SuccessCount: 5, CheckedAt: &now}
	viaA := testPath("nk_land", "nk_a", "nk_land")
	viaB := testPath("nk_land", "nk_b", "nk_land")
	direct := testPath("nk_land", "nk_land")
	healthIndex := PathHealthIndex{viaA.Tag: equal, viaB.Tag: equal, direct.Tag: equal}

	// The direct tag "n:..." sorts before every "p:..." relay tag.
	const wantAll = "n:nk_land"
	orders := [][]NodeAccessPath{
		{viaB, direct, viaA},
		{viaA, viaB, direct},
		{direct, viaA, viaB},
		{viaA, direct, viaB},
	}
	for i, order := range orders {
		chosen, ok := SelectNodeAccessCandidate(order, healthIndex, routes, health, "nk_land", NodeAccessSelection{}, now, 50, 0)
		if !ok {
			t.Fatalf("order %d: no selection", i)
		}
		if chosen.Tag != wantAll {
			t.Fatalf("order %d: chosen tag = %q, want lexicographically smallest %q", i, chosen.Tag, wantAll)
		}
	}

	// Relay-only tie-break: "p:nk_a/nk_land" sorts before "p:nk_b/nk_land"
	// whatever the input order is.
	const wantRelay = "p:nk_a/nk_land"
	for i, order := range [][]NodeAccessPath{{viaB, viaA}, {viaA, viaB}} {
		chosen, ok := SelectNodeAccessCandidate(order, healthIndex, routes, health, "nk_land", NodeAccessSelection{}, now, 50, 0)
		if !ok {
			t.Fatalf("relay order %d: no selection", i)
		}
		if chosen.Tag != wantRelay {
			t.Fatalf("relay order %d: chosen tag = %q, want %q", i, chosen.Tag, wantRelay)
		}
	}
}

// TestPolicySnapshotNodeAccessLandingByKey covers the new landing lookup on the
// control-plane snapshot: landings are keyed by their landing node key, and an
// empty key never resolves.
func TestPolicySnapshotNodeAccessLandingByKey(t *testing.T) {
	landing := NodeAccessLanding{
		LandingNodeKey: "nk_land",
		Hops:           []NodeKey{"nk_a", "nk_land"},
		Paths:          []NodeAccessPath{testPath("nk_land", "nk_a", "nk_land"), testPath("nk_land", "nk_land")},
	}.Normalize()
	if err := landing.Validate(); err != nil {
		t.Fatalf("fixture landing invalid: %v", err)
	}
	snap := PolicySnapshot{NodeAccessLandings: []NodeAccessLanding{landing}}
	got, ok := snap.NodeAccessLandingByKey("nk_land")
	if !ok || got.LandingNodeKey != "nk_land" || len(got.Paths) != 2 {
		t.Fatalf("NodeAccessLandingByKey(nk_land) = (%+v, %v)", got, ok)
	}
	if got.Paths[0].Tag != "p:nk_a/nk_land" || got.Paths[1].Tag != "n:nk_land" {
		t.Fatalf("landing path tags = %q, %q", got.Paths[0].Tag, got.Paths[1].Tag)
	}
	if _, ok := snap.NodeAccessLandingByKey("nk_other"); ok {
		t.Fatal("unknown landing key resolved")
	}
	// An empty landing key entry never matches, even against an empty lookup.
	empty := PolicySnapshot{NodeAccessLandings: []NodeAccessLanding{{}}}
	if _, ok := empty.NodeAccessLandingByKey(""); ok {
		t.Fatal("empty landing key entry resolved")
	}
}
