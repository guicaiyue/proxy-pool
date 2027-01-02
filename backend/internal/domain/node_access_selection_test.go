package domain

import (
	"errors"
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
		{"three hops", []NodeKey{"nk_a", "nk_b", "nk_land"}, true},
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

func TestSelectNodeAccessCandidateLookupMatchesSlice(t *testing.T) {
	now := time.Now()
	lat10, lat50 := int64(10), int64(50)
	cands := []NodeAccessPath{
		{LandingNodeKey: "L", Hops: []NodeKey{"R1", "L"}, Tag: "p:R1/L", Active: true, LatencyMS: &lat50},
		{LandingNodeKey: "L", Hops: []NodeKey{"R2", "L"}, Tag: "p:R2/L", Active: true, LatencyMS: &lat10},
	}
	routes := []NodeRoute{{Key: "L"}, {Key: "R1"}, {Key: "R2"}}
	for _, current := range []NodeAccessSelection{{}, {Tag: "p:R1/L"}} {
		a, oka := SelectNodeAccessCandidate(cands, routes, nil, "L", current, now, 0)
		b, okb := SelectNodeAccessCandidateLookup(cands, linearNodeRouteLookup(routes), nil, "L", current, now, 0)
		if oka != okb || a.Tag != b.Tag {
			t.Fatalf("lookup mismatch: %+v/%v vs %+v/%v", a, oka, b, okb)
		}
	}
	// Sticky current within limit is retained even when another path is faster.
	cur, ok := SelectNodeAccessCandidate(cands, routes, nil, "L", NodeAccessSelection{Tag: "p:R1/L"}, now, 100)
	if !ok || cur.Tag != "p:R1/L" {
		t.Fatalf("sticky = %+v %v, want p:R1/L", cur, ok)
	}
	// Sticky exceeding limit switches to fastest.
	cur, ok = SelectNodeAccessCandidate(cands, routes, nil, "L", NodeAccessSelection{Tag: "p:R1/L"}, now, 20)
	if !ok || cur.Tag != "p:R2/L" {
		t.Fatalf("limit switch = %+v %v, want p:R2/L", cur, ok)
	}
}

func TestSelectNodeAccessCandidateTieBreakByTagIndependentOfOrder(t *testing.T) {
	now := time.Now()
	lat := int64(40)
	a := NodeAccessPath{LandingNodeKey: "L", Hops: []NodeKey{"A", "L"}, Tag: "p:A/L", Active: true, LatencyMS: &lat}
	b := NodeAccessPath{LandingNodeKey: "L", Hops: []NodeKey{"B", "L"}, Tag: "p:B/L", Active: true, LatencyMS: &lat}
	routes := []NodeRoute{{Key: "L"}, {Key: "A"}, {Key: "B"}}
	got1, ok1 := SelectNodeAccessCandidate([]NodeAccessPath{a, b}, routes, nil, "L", NodeAccessSelection{}, now, 0)
	got2, ok2 := SelectNodeAccessCandidate([]NodeAccessPath{b, a}, routes, nil, "L", NodeAccessSelection{}, now, 0)
	if !ok1 || !ok2 || got1.Tag != a.Tag || got2.Tag != a.Tag {
		t.Fatalf("tie break = %+v/%v, %+v/%v", got1, ok1, got2, ok2)
	}
}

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
