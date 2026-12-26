package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"
)

func TestChainModeNodeValid(t *testing.T) {
	if !ChainModeNode.Valid() || ChainModeNode != "node" {
		t.Fatalf("ChainModeNode = %q valid=%v", ChainModeNode, ChainModeNode.Valid())
	}
	if !ChainModeFixed.Valid() || !ChainModeAuto.Valid() {
		t.Fatal("fixed/auto modes must remain valid")
	}
	if ChainMode("bogus").Valid() {
		t.Fatal("bogus mode accepted")
	}
}

func TestNodeChainNormalizeAndValidate(t *testing.T) {
	ch := Chain{Name: "n", Mode: ChainModeNode, LandingNodeKey: " nk_land "}.Normalize()
	if ch.MinHops != 1 || ch.MaxHops != 2 || ch.CandidateLimit != 8 {
		t.Fatalf("node defaults = min:%d max:%d limit:%d", ch.MinHops, ch.MaxHops, ch.CandidateLimit)
	}
	if ch.LandingNodeKey != "nk_land" {
		t.Fatalf("landing = %q, want trimmed", ch.LandingNodeKey)
	}
	// Fixed/auto ignore landing.
	fixed := Chain{Name: "f", Hops: []NodeKey{"nk_a"}, LandingNodeKey: "nk_land"}.Normalize()
	if fixed.LandingNodeKey != "" {
		t.Fatalf("fixed landing = %q, want empty", fixed.LandingNodeKey)
	}
	if err := (Chain{Name: "f", Hops: []NodeKey{"nk_a"}}).Validate(); err != nil {
		t.Fatalf("fixed validate: %v", err)
	}
	auto := Chain{Name: "a", Mode: ChainModeAuto, CandidateLimit: 32}
	if err := auto.Validate(); err != nil {
		t.Fatalf("auto validate with limit 32: %v", err)
	}

	cases := []struct {
		name string
		mut  func(*Chain)
		ok   bool
	}{
		{"direct landing", func(c *Chain) { c.Hops = []NodeKey{"nk_land"} }, true},
		{"prefix plus landing", func(c *Chain) { c.Hops = []NodeKey{"nk_a", "nk_land"} }, true},
		{"empty hops before selection", func(c *Chain) { c.Hops = nil }, true},
		{"missing landing", func(c *Chain) { c.LandingNodeKey = "" }, false},
		{"min negative", func(c *Chain) { c.MinHops = -1 }, false},
		{"min above 4", func(c *Chain) { c.MinHops = 5; c.MaxHops = 5 }, false},
		{"min above max", func(c *Chain) { c.MinHops = 3; c.MaxHops = 2 }, false},
		{"max above 4", func(c *Chain) { c.MaxHops = 5 }, false},
		{"limit below 2", func(c *Chain) { c.CandidateLimit = 1 }, false},
		{"limit above 16", func(c *Chain) { c.CandidateLimit = 17 }, false},
		{"limit 16 ok", func(c *Chain) { c.CandidateLimit = 16 }, true},
		{"last hop not landing", func(c *Chain) { c.Hops = []NodeKey{"nk_a"} }, false},
		{"landing repeated in prefix", func(c *Chain) { c.Hops = []NodeKey{"nk_land", "nk_land"} }, false},
		{"duplicate prefix hop", func(c *Chain) { c.Hops = []NodeKey{"nk_a", "nk_a", "nk_land"} }, false},
		{"too many hops", func(c *Chain) { c.Hops = []NodeKey{"a", "b", "c", "nk_land", "nk_land"} }, false},
	}
	for _, tc := range cases {
		c := Chain{Name: "n", Mode: ChainModeNode, LandingNodeKey: "nk_land"}
		c = c.Normalize()
		tc.mut(&c)
		err := c.Validate()
		if tc.ok && err != nil {
			t.Errorf("%s: unexpected error: %v", tc.name, err)
		}
		if !tc.ok && !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", tc.name, err)
		}
	}
}

func TestValidateNodeChainHopsAndCandidate(t *testing.T) {
	if err := ValidateNodeChainHops([]NodeKey{"nk_a", "nk_land"}, "nk_land"); err != nil {
		t.Fatalf("valid hops: %v", err)
	}
	if err := ValidateNodeChainHops([]NodeKey{"nk_land"}, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty landing err = %v", err)
	}
	if err := ValidateNodeChainHops([]NodeKey{}, "nk_land"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty hops err = %v", err)
	}
	if err := ValidateNodeChainHops([]NodeKey{"nk_a"}, "nk_land"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("tail mismatch err = %v", err)
	}
	if err := ValidateNodeChainHops([]NodeKey{"nk_land", "nk_a", "nk_land"}, "nk_land"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("landing in prefix err = %v", err)
	}
	if err := ValidateNodeChainCandidate(0, "nk_land", []NodeKey{"nk_land"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("zero chain id err = %v", err)
	}
	if err := ValidateNodeChainCandidate(7, "nk_land", []NodeKey{"nk_a", "nk_land"}); err != nil {
		t.Fatalf("valid candidate: %v", err)
	}
}

func TestNodeChainPathKey(t *testing.T) {
	hops := []NodeKey{"nk_a", "nk_land"}
	got := NodeChainPathKey(5, "nk_land", hops)
	h := sha256.New()
	h.Write([]byte("nodev1\x00"))
	h.Write([]byte("5\x00"))
	h.Write([]byte("nk_land\x00"))
	h.Write([]byte("nk_a\x00"))
	h.Write([]byte("nk_land\x00"))
	want := hex.EncodeToString(h.Sum(nil))
	if got != want {
		t.Fatalf("path key = %s, want %s", got, want)
	}
	if same := NodeChainPathKey(6, "nk_land", hops); same == got {
		t.Fatal("path key does not isolate chain id")
	}
	if same := NodeChainPathKey(5, "nk_other", []NodeKey{"nk_a", "nk_other"}); same == got {
		t.Fatal("path key does not isolate landing")
	}
	if same := NodeChainPathKey(5, "nk_land", []NodeKey{"nk_b", "nk_land"}); same == got {
		t.Fatal("path key does not isolate hops")
	}
	if NodeChainPathKey(5, "nk_land", hops) != got {
		t.Fatal("path key is not deterministic")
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

func TestSelectNodeChainCandidateFixedLanding(t *testing.T) {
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
	cands := []ChainCandidate{
		{Slot: 0, Hops: []NodeKey{"nk_a", "nk_land"}, PathKey: "pa", Health: ChainCandidateHealth{State: HealthHealthy, EWMAms: 100, SampleCount: 5, LatencyMS: &latA}},
		{Slot: 1, Hops: []NodeKey{"nk_b", "nk_land"}, PathKey: "pb", Health: ChainCandidateHealth{State: HealthHealthy, EWMAms: 200, SampleCount: 5, LatencyMS: &latB}},
		{Slot: 2, Hops: []NodeKey{"nk_off", "nk_land"}, PathKey: "poff", Health: ChainCandidateHealth{State: HealthHealthy, EWMAms: 10}},
		{Slot: 3, Hops: []NodeKey{"nk_a", "nk_other"}, PathKey: "pbad", Health: ChainCandidateHealth{State: HealthHealthy, EWMAms: 1}},
	}
	ph := PathHealthIndex{}
	for _, c := range cands {
		ph[c.PathKey] = c.Health
	}
	now := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	chosen, ok := SelectNodeChainCandidate(cands, ph, routes, health, "nk_land", NodeChainSelection{}, now, 50, 0)
	if !ok || chosen.PathKey != "pa" {
		t.Fatalf("chosen = %+v ok=%v, want pa", chosen, ok)
	}

	// Current pa within dwell is kept even though pb is faster.
	cands[1].Health.EWMAms = 10
	ph["pb"] = cands[1].Health
	chosen, ok = SelectNodeChainCandidate(cands, ph, routes, health, "nk_land", NodeChainSelection{PathKey: "pa", Since: now.Add(-30 * time.Second)}, now, 50, 0)
	if !ok || chosen.PathKey != "pa" {
		t.Fatalf("dwell chosen = %+v ok=%v, want pa", chosen, ok)
	}
	// After dwell, with tolerance 50 and best 10 vs current 100, pb wins.
	chosen, ok = SelectNodeChainCandidate(cands, ph, routes, health, "nk_land", NodeChainSelection{PathKey: "pa", Since: now.Add(-5 * time.Minute)}, now, 50, 0)
	if !ok || chosen.PathKey != "pb" {
		t.Fatalf("post-dwell chosen = %+v ok=%v, want pb", chosen, ok)
	}
	// Landing down makes the chain unavailable even with healthy candidates.
	health["nk_land"] = Health{State: HealthDown}
	if _, ok := SelectNodeChainCandidate(cands, ph, routes, health, "nk_land", NodeChainSelection{}, now, 50, 0); ok {
		t.Fatal("landing down should have no selection")
	}
	// Landing disabled makes the chain unavailable.
	health["nk_land"] = Health{State: HealthHealthy}
	routes[0].Disabled = true
	if _, ok := SelectNodeChainCandidate(cands, ph, routes, health, "nk_land", NodeChainSelection{}, now, 50, 0); ok {
		t.Fatal("landing disabled should have no selection")
	}
}
