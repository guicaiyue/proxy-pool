package domain

import (
	"testing"
	"time"
)

func TestIPFamilyOf(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"1.2.3.4", IPFamilyV4},
		{"::ffff:1.2.3.4", IPFamilyV4},
		{"2001:db8::1", IPFamilyV6},
		{"", ""},
		{"example.com", ""},
		{" 1.2.3.4 ", IPFamilyV4},
	}
	for _, c := range cases {
		if got := IPFamilyOf(c.in); got != c.want {
			t.Errorf("IPFamilyOf(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestFilterCountryFallsBackToMeasuredExitCountry(t *testing.T) {
	f := Filter{Countries: []string{"hk"}}
	if !f.Matches(NodeRoute{Key: "a", Country: "HK"}, Health{}, 0, time.Now()) {
		t.Fatal("configured country did not match")
	}
	if !f.Matches(NodeRoute{Key: "b", ExitCountry: "hk"}, Health{}, 0, time.Now()) {
		t.Fatal("measured exit country did not match")
	}
	if f.Matches(NodeRoute{Key: "c"}, Health{}, 0, time.Now()) {
		t.Fatal("node without any country matched a country allow list")
	}
	// The configured country wins: a node labeled JP is not a US candidate
	// even when its exit IP measures as US.
	if f.Matches(NodeRoute{Key: "d", Country: "jp", ExitCountry: "us"}, Health{}, 0, time.Now()) {
		t.Fatal("exit country overrode the configured country")
	}
}

func TestFilterExcludeCountriesRemovesMatchesOnly(t *testing.T) {
	f := Filter{ExcludeCountries: []string{"hk", "sg"}}
	if f.Matches(NodeRoute{Key: "a", ExitCountry: "HK"}, Health{}, 0, time.Now()) {
		t.Fatal("excluded exit country stayed a candidate")
	}
	if f.Matches(NodeRoute{Key: "b", Country: "sg"}, Health{}, 0, time.Now()) {
		t.Fatal("excluded configured country stayed a candidate")
	}
	if !f.Matches(NodeRoute{Key: "c", Country: "us"}, Health{}, 0, time.Now()) {
		t.Fatal("unlisted country was excluded")
	}
	// A node with no country at all is not a positive match, so it passes: the
	// catch-all bucket must not silently drop unprofiled nodes.
	if !f.Matches(NodeRoute{Key: "d"}, Health{}, 0, time.Now()) {
		t.Fatal("unknown-country node was excluded")
	}
}

func TestFilterIPFamiliesGatesOnMeasuredExitIP(t *testing.T) {
	f := Filter{IPFamilies: []string{IPFamilyV4}}
	if !f.Matches(NodeRoute{Key: "v4", ExitIP: "1.2.3.4"}, Health{}, 0, time.Now()) {
		t.Fatal("v4 exit was excluded")
	}
	if f.Matches(NodeRoute{Key: "v6", ExitIP: "2001:db8::1"}, Health{}, 0, time.Now()) {
		t.Fatal("v6 exit stayed a candidate under a v4-only gate")
	}
	if f.Matches(NodeRoute{Key: "unknown"}, Health{}, 0, time.Now()) {
		t.Fatal("node without an exit IP stayed a candidate under a family gate")
	}
	if !f.Matches(NodeRoute{Key: "mapped", ExitIP: "::ffff:10.0.0.1"}, Health{}, 0, time.Now()) {
		t.Fatal("IPv4-mapped exit was not treated as v4")
	}
	both := Filter{IPFamilies: []string{IPFamilyV4, IPFamilyV6}}
	if !both.Matches(NodeRoute{Key: "v6", ExitIP: "2001:db8::1"}, Health{}, 0, time.Now()) {
		t.Fatal("v6 exit excluded when both families are allowed")
	}
}

func TestFilterNormalizeCopiesNewAxes(t *testing.T) {
	maxLatency := int64(500)
	in := Filter{
		Countries:        []string{"HK", "hk", " "},
		ExcludeCountries: []string{"SG", "sg"},
		IPFamilies:       []string{"V4", "v4"},
		MaxLatencyMS:     &maxLatency,
		QualityTiers:     []NodeTier{NodeTierNormal, NodeTierHigh, NodeTierNormal},
	}
	out := in.Normalize()
	if len(out.ExcludeCountries) != 1 || out.ExcludeCountries[0] != "sg" {
		t.Fatalf("exclude countries not normalized: %v", out.ExcludeCountries)
	}
	if len(out.IPFamilies) != 1 || out.IPFamilies[0] != "v4" {
		t.Fatalf("ip families not normalized: %v", out.IPFamilies)
	}
	if out.MaxLatencyMS == nil || *out.MaxLatencyMS != 500 {
		t.Fatalf("latency lost in normalize")
	}
	if out.MaxLatencyMS == in.MaxLatencyMS {
		t.Fatal("latency pointer was shared")
	}
	if len(out.QualityTiers) != 2 || out.QualityTiers[0] != NodeTierHigh || out.QualityTiers[1] != NodeTierNormal {
		t.Fatalf("quality tiers not normalized (dedupe + sort): %v", out.QualityTiers)
	}
}

// TestFilterQualityTiersGate pins the quality-tier axis: only nodes evaluated
// at a listed tier are candidates, and an unevaluated node (tier 0) never
// satisfies a tier gate.
func TestFilterQualityTiersGate(t *testing.T) {
	t1Only := Filter{QualityTiers: []NodeTier{NodeTierHigh}}
	if !t1Only.Matches(NodeRoute{Key: "t1"}, Health{}, NodeTierHigh, time.Now()) {
		t.Fatal("T1 node excluded by a T1-only gate")
	}
	if t1Only.Matches(NodeRoute{Key: "t2"}, Health{}, NodeTierNormal, time.Now()) {
		t.Fatal("T2 node stayed a candidate under a T1-only gate")
	}
	if t1Only.Matches(NodeRoute{Key: "unevaluated"}, Health{}, 0, time.Now()) {
		t.Fatal("unevaluated node stayed a candidate under a tier gate")
	}
	t1t2 := Filter{QualityTiers: []NodeTier{NodeTierHigh, NodeTierNormal}}
	if !t1t2.Matches(NodeRoute{Key: "t2"}, Health{}, NodeTierNormal, time.Now()) {
		t.Fatal("T2 node excluded when T1 and T2 are allowed")
	}
	if t1t2.Matches(NodeRoute{Key: "t3"}, Health{}, NodeTierBad, time.Now()) {
		t.Fatal("T3 node stayed a candidate when only T1/T2 are allowed")
	}
	// Without a tier gate the tier argument is irrelevant.
	if !(Filter{}).Matches(NodeRoute{Key: "t3"}, Health{}, NodeTierBad, time.Now()) {
		t.Fatal("ungated filter rejected a node")
	}
	if !(Filter{}).Matches(NodeRoute{Key: "unevaluated"}, Health{}, 0, time.Now()) {
		t.Fatal("ungated filter rejected an unevaluated node")
	}
}

// TestSelectCandidatesQualityIndex pins that the routing helper reads the
// quality index per node and that a nil index satisfies no tier gate.
func TestSelectCandidatesQualityIndex(t *testing.T) {
	routes := []NodeRoute{{Key: "nk_a"}, {Key: "nk_b"}, {Key: "nk_c"}}
	health := HealthIndex{
		"nk_a": {LatencyMS: int64Ptr(100)},
		"nk_b": {LatencyMS: int64Ptr(100)},
		"nk_c": {LatencyMS: int64Ptr(100)},
	}
	quality := QualityIndex{"nk_a": NodeTierHigh, "nk_b": NodeTierNormal}
	got := SelectCandidates(routes, health, quality, Filter{QualityTiers: []NodeTier{NodeTierHigh}}, time.Now())
	if len(got) != 1 || got[0] != "nk_a" {
		t.Fatalf("T1 candidates = %v, want [nk_a]", got)
	}
	got = SelectCandidates(routes, health, quality, Filter{QualityTiers: []NodeTier{NodeTierHigh, NodeTierNormal}}, time.Now())
	if len(got) != 2 || got[0] != "nk_a" || got[1] != "nk_b" {
		t.Fatalf("T1+T2 candidates = %v, want [nk_a nk_b]", got)
	}
	if got := SelectCandidates(routes, health, nil, Filter{QualityTiers: []NodeTier{NodeTierHigh}}, time.Now()); len(got) != 0 {
		t.Fatalf("nil quality index candidates = %v, want none", got)
	}
	if got := SelectCandidates(routes, health, quality, Filter{}, time.Now()); len(got) != 3 {
		t.Fatalf("ungated candidates = %v, want all three", got)
	}
}

func TestEntryValidateRejectsContradictoryFilter(t *testing.T) {
	base := Entry{Name: "x", ListenHost: "127.0.0.1", Port: 20000, Strategy: StrategyRotate}
	cases := []struct {
		name   string
		filter Filter
		slot   string
	}{
		{name: "overlap", filter: Filter{Countries: []string{"hk"}, ExcludeCountries: []string{"HK"}}},
		{name: "bad excluded code", filter: Filter{ExcludeCountries: []string{"hkg"}}},
		{name: "bad family", filter: Filter{IPFamilies: []string{"v5"}}},
		{name: "bad quality tier", filter: Filter{QualityTiers: []NodeTier{4}}},
		{name: "zero quality tier", filter: Filter{QualityTiers: []NodeTier{0}}},
		{name: "unknown slot", slot: "nowhere"},
	}
	for _, c := range cases {
		entry := base
		entry.Filter = c.filter
		entry.SystemSlot = c.slot
		if err := entry.Validate(); err == nil {
			t.Errorf("%s: invalid entry was accepted", c.name)
		}
	}
	ok := base
	ok.SystemSlot = SystemSlotHongKong
	ok.Filter = Filter{Countries: []string{"hk"}, ExcludeCountries: []string{"sg"}, IPFamilies: []string{"v4"}, MaxLatencyMS: int64Ptr(500), QualityTiers: []NodeTier{NodeTierHigh}}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid entry rejected: %v", err)
	}
}
