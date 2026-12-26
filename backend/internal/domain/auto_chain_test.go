package domain

import (
	"errors"
	"testing"
	"time"
)

func TestChainNormalizeAndValidate(t *testing.T) {
	fixed := Chain{Name: "fixed", Hops: []NodeKey{"nk_b", "nk_a"}}.Normalize()
	if fixed.Mode != ChainModeFixed || fixed.Filter.Countries == nil || fixed.Filter.Protocols == nil {
		t.Fatalf("fixed normalize = %+v", fixed)
	}
	if err := fixed.Validate(); err != nil {
		t.Fatalf("fixed validate: %v", err)
	}
	if err := (Chain{Name: "fixed", Hops: []NodeKey{}}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty fixed hops err = %v", err)
	}
	if err := (Chain{Name: "fixed", Hops: []NodeKey{"nk_a", "nk_a"}}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate fixed hops err = %v", err)
	}
	if err := (Chain{Name: "fixed", Hops: []NodeKey{"a", "b", "c", "d", "e"}}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("too many fixed hops err = %v", err)
	}

	auto := Chain{
		Name:     "auto",
		Mode:     ChainModeAuto,
		Filter:   Filter{Countries: []string{" JP ", "jp"}, Tags: []string{" b ", "a"}},
		ProbeURL: "  https://probe.example/204  ",
	}.Normalize()
	if auto.MinHops != 1 || auto.MaxHops != 2 || auto.CandidateLimit != 8 {
		t.Fatalf("auto defaults = %+v", auto)
	}
	if auto.ProbeURL != "https://probe.example/204" {
		t.Fatalf("probe_url not trimmed: %q", auto.ProbeURL)
	}
	if len(auto.Filter.Countries) != 1 || auto.Filter.Countries[0] != "jp" {
		t.Fatalf("auto filter not normalized: %+v", auto.Filter)
	}
	if err := auto.Validate(); err != nil {
		t.Fatalf("auto validate with empty hops: %v", err)
	}

	if err := (Chain{Name: "auto", Mode: ChainModeAuto, MinHops: -1}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("auto min_hops -1 err = %v", err)
	}
	if err := (Chain{Name: "auto", Mode: ChainModeAuto, MaxHops: MaxChainHops + 1}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("auto max_hops too large err = %v", err)
	}
	if err := (Chain{Name: "auto", Mode: ChainModeAuto, MinHops: 3, MaxHops: 2}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("auto min>max err = %v", err)
	}
	if err := (Chain{Name: "auto", Mode: ChainModeAuto, CandidateLimit: 1}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("auto candidate_limit low err = %v", err)
	}
	if err := (Chain{Name: "auto", Mode: ChainModeAuto, CandidateLimit: 33}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("auto candidate_limit high err = %v", err)
	}
	if err := (Chain{Name: "auto", Mode: ChainModeAuto, ProbeURL: "ftp://probe.example"}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("auto invalid probe_url err = %v", err)
	}
	if err := (Chain{Name: "auto", Mode: ChainModeAuto, Filter: Filter{Countries: []string{"JPN"}}}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("auto invalid country err = %v", err)
	}
	if err := (Chain{Name: "auto", Mode: ChainModeAuto, Hops: []NodeKey{"nk_a", "nk_a"}}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("auto duplicate hops err = %v", err)
	}
	if err := (Chain{Name: "auto", Mode: "bogus"}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown mode err = %v", err)
	}
}

func TestAutoChainTags(t *testing.T) {
	if got := AutoChainTag(7, 2, 0); got != "ac:7:2:0" {
		t.Fatalf("AutoChainTag = %q", got)
	}
	if got := AutoChainTerminalTag(7, 2, 3); got != "ac:7:2:2" {
		t.Fatalf("AutoChainTerminalTag = %q", got)
	}
	if got := AutoChainTerminalTag(7, 2, 0); got != "" {
		t.Fatalf("zero-hop terminal tag = %q", got)
	}
	if got := ChainTag(7, 1); got != "c:7:1" {
		t.Fatalf("fixed ChainTag changed: %q", got)
	}
}

func autoCandidate(slot int, pathKey string, hops ...NodeKey) ChainCandidate {
	if len(hops) == 0 {
		hops = []NodeKey{"nk_a"}
	}
	return ChainCandidate{
		ID: int64(slot + 1), ChainID: 1, Slot: slot, Hops: hops,
		PathKey: pathKey, Active: true,
	}
}

func TestPickAutoChainCandidateMeasuredAndScoring(t *testing.T) {
	routes := []NodeRoute{
		{Key: "nk_a"},
		{Key: "nk_b"},
		{Key: "nk_down"},
		{Key: "nk_disabled", Disabled: true},
	}
	health := HealthIndex{
		"nk_down": {State: HealthDown},
	}
	candidates := []ChainCandidate{
		autoCandidate(0, "unmeasured"),
		autoCandidate(1, "measured"),
	}
	pathHealth := PathHealthIndex{
		"measured": {State: HealthHealthy, EWMAms: 80, P95ms: 100, SampleCount: 10, SuccessCount: 10},
	}
	got, ok := PickAutoChainCandidate(candidates, pathHealth, routes, health, "", 50)
	if !ok || got.PathKey != "measured" {
		t.Fatalf("measured should beat unmeasured: got %+v, ok=%v", got, ok)
	}
	if got.Health.EWMAms != 80 {
		t.Fatalf("selected health not attached: %+v", got.Health)
	}

	// With enough samples p95 wins over a lower EWMA.
	pathHealth = PathHealthIndex{
		"a": {State: HealthHealthy, EWMAms: 50, P95ms: 200, SampleCount: 10, SuccessCount: 10},
		"b": {State: HealthHealthy, EWMAms: 100, P95ms: 100, SampleCount: 10, SuccessCount: 10},
	}
	got, ok = PickAutoChainCandidate([]ChainCandidate{autoCandidate(0, "a"), autoCandidate(1, "b")}, pathHealth, routes, health, "", 0)
	if !ok || got.PathKey != "b" {
		t.Fatalf("p95 scoring: got %+v, ok=%v", got, ok)
	}

	// Too few samples fall back to EWMA, not the noisy p95.
	pathHealth = PathHealthIndex{
		"a": {State: HealthHealthy, EWMAms: 60, P95ms: 300, SampleCount: 2, SuccessCount: 2},
		"b": {State: HealthHealthy, EWMAms: 100, P95ms: 100, SampleCount: 10, SuccessCount: 10},
	}
	got, ok = PickAutoChainCandidate([]ChainCandidate{autoCandidate(0, "a"), autoCandidate(1, "b")}, pathHealth, routes, health, "", 0)
	if !ok || got.PathKey != "a" {
		t.Fatalf("ewma fallback: got %+v, ok=%v", got, ok)
	}

	// Failures and stale samples are penalized.
	pathHealth = PathHealthIndex{
		"a": {State: HealthDegraded, EWMAms: 50, P95ms: 50, SampleCount: 10, SuccessCount: 1, FailureCount: 1},
		"b": {State: HealthHealthy, EWMAms: 100, P95ms: 100, SampleCount: 10, SuccessCount: 10},
	}
	got, ok = PickAutoChainCandidate([]ChainCandidate{autoCandidate(0, "a"), autoCandidate(1, "b")}, pathHealth, routes, health, "", 0)
	if !ok || got.PathKey != "b" {
		t.Fatalf("failure penalty: got %+v, ok=%v", got, ok)
	}
	pathHealth = PathHealthIndex{
		"a": {State: HealthHealthy, EWMAms: 50, P95ms: 50, SampleCount: 10, SuccessCount: 10, Stale: true},
		"b": {State: HealthHealthy, EWMAms: 100, P95ms: 100, SampleCount: 10, SuccessCount: 10},
	}
	got, ok = PickAutoChainCandidate([]ChainCandidate{autoCandidate(0, "a"), autoCandidate(1, "b")}, pathHealth, routes, health, "", 0)
	if !ok || got.PathKey != "b" {
		t.Fatalf("stale penalty: got %+v, ok=%v", got, ok)
	}
}

func TestPickAutoChainCandidateNodeUsability(t *testing.T) {
	routes := []NodeRoute{
		{Key: "nk_a"},
		{Key: "nk_down"},
		{Key: "nk_disabled", Disabled: true},
	}
	nodeHealth := HealthIndex{"nk_down": {State: HealthDown}}
	candidates := []ChainCandidate{
		autoCandidate(0, "down", "nk_down"),
		autoCandidate(1, "disabled", "nk_disabled"),
		autoCandidate(2, "missing", "nk_missing"),
		autoCandidate(3, "ok", "nk_a"),
	}
	got, ok := PickAutoChainCandidate(candidates, PathHealthIndex{}, routes, nodeHealth, "", 0)
	if !ok || got.PathKey != "ok" {
		t.Fatalf("node usability: got %+v, ok=%v", got, ok)
	}
	if _, ok := PickAutoChainCandidate(candidates[:3], PathHealthIndex{}, routes, nodeHealth, "", 0); ok {
		t.Fatalf("expected no usable candidate")
	}
}

func TestPickAutoChainCandidateHysteresis(t *testing.T) {
	routes := []NodeRoute{{Key: "nk_a"}}
	candidates := []ChainCandidate{autoCandidate(0, "a"), autoCandidate(1, "b")}
	pathHealth := PathHealthIndex{
		"a": {State: HealthHealthy, EWMAms: 100, P95ms: 100, SampleCount: 10, SuccessCount: 10},
		"b": {State: HealthHealthy, EWMAms: 140, P95ms: 140, SampleCount: 10, SuccessCount: 10},
	}
	got, ok := PickAutoChainCandidate(candidates, pathHealth, routes, HealthIndex{}, "b", 50)
	if !ok || got.PathKey != "b" {
		t.Fatalf("tolerance should keep current b: got %+v, ok=%v", got, ok)
	}
	got, ok = PickAutoChainCandidate(candidates, pathHealth, routes, HealthIndex{}, "b", 30)
	if !ok || got.PathKey != "a" {
		t.Fatalf("improvement over tolerance should switch to a: got %+v, ok=%v", got, ok)
	}
	// Negative tolerance is treated as zero.
	got, ok = PickAutoChainCandidate(candidates, pathHealth, routes, HealthIndex{}, "b", -10)
	if !ok || got.PathKey != "a" {
		t.Fatalf("negative tolerance should switch: got %+v, ok=%v", got, ok)
	}
	// Current path is unusable/down: switch immediately.
	pathHealth["b"] = ChainCandidateHealth{State: HealthDown, EWMAms: 1, SampleCount: 10}
	got, ok = PickAutoChainCandidate(candidates, pathHealth, routes, HealthIndex{}, "b", 500)
	if !ok || got.PathKey != "a" {
		t.Fatalf("down current should switch: got %+v, ok=%v", got, ok)
	}
}

func TestSettingsAutoChainTolerance(t *testing.T) {
	def := DefaultSettings()
	if def.AutoChainToleranceMS != 50 {
		t.Fatalf("default auto_chain_tolerance_ms = %d", def.AutoChainToleranceMS)
	}
	if err := def.Validate(); err != nil {
		t.Fatalf("default settings validate: %v", err)
	}
	bad := def
	bad.AutoChainToleranceMS = -1
	if err := bad.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("negative tolerance err = %v", err)
	}
	bad.AutoChainToleranceMS = 5001
	if err := bad.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("too large tolerance err = %v", err)
	}
	ok := def
	ok.AutoChainToleranceMS = 5000
	if err := ok.Validate(); err != nil {
		t.Fatalf("max tolerance should validate: %v", err)
	}
}

func TestChainCandidateSampleWindowAndP95(t *testing.T) {
	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)

	// Fewer than 5 successes never produce a p95.
	var few []ChainCandidateSample
	for i := 0; i < 4; i++ {
		few = append(few, ChainCandidateSample{At: base.Add(time.Duration(i) * time.Second), LatencyMS: int64((i + 1) * 10), OK: true})
	}
	if got := CandidateP95MS(few); got != 0 {
		t.Fatalf("p95 with 4 successes = %v, want 0", got)
	}
	// Failures do not count toward the successful sample requirement.
	few = append(few, ChainCandidateSample{At: base.Add(10 * time.Second), OK: false})
	if got := CandidateP95MS(few); got != 0 {
		t.Fatalf("p95 with 4 successes + 1 failure = %v, want 0", got)
	}
	// 5 successes: ceil(0.95*5) = 5th value.
	few = append(few, ChainCandidateSample{At: base.Add(11 * time.Second), LatencyMS: 50, OK: true})
	if got := CandidateP95MS(few); got != 50 {
		t.Fatalf("p95 with 5 successes = %v, want 50", got)
	}

	// 20 successes (unsorted 1..20): ceil(0.95*20) = 19th smallest = 19.
	twenty := make([]ChainCandidateSample, 0, 21)
	for i := 20; i >= 1; i-- {
		twenty = append(twenty, ChainCandidateSample{At: base, LatencyMS: int64(i), OK: true})
	}
	twenty = append(twenty, ChainCandidateSample{At: base, OK: false})
	if got := CandidateP95MS(twenty); got != 19 {
		t.Fatalf("nearest-rank p95 of 1..20 = %v, want 19", got)
	}

	// The window keeps the most recent 20 samples chronologically, including failures.
	var win []ChainCandidateSample
	for i := 0; i < 25; i++ {
		win = AppendChainCandidateSample(win, ChainCandidateSample{
			At:        base.Add(time.Duration(i) * time.Second),
			LatencyMS: int64(i),
			OK:        i%5 != 0,
		})
	}
	if len(win) != ChainCandidateSampleWindow {
		t.Fatalf("sample window len = %d, want %d", len(win), ChainCandidateSampleWindow)
	}
	if win[0].LatencyMS != 5 || win[len(win)-1].LatencyMS != 24 {
		t.Fatalf("sample window bounds = %+v .. %+v", win[0], win[len(win)-1])
	}
	failed := 0
	for i, s := range win {
		if i > 0 && !s.At.After(win[i-1].At) {
			t.Fatalf("samples not chronological at %d: %+v", i, s)
		}
		if !s.OK {
			failed++
		}
	}
	if failed != 4 {
		t.Fatalf("window failures = %d, want 4", failed)
	}
}

func makeRecentSamples(okCount, failCount int) []ChainCandidateSample {
	out := make([]ChainCandidateSample, 0, okCount+failCount)
	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	for i := 0; i < okCount; i++ {
		out = append(out, ChainCandidateSample{At: base.Add(time.Duration(i) * time.Second), LatencyMS: 50, OK: true})
	}
	for i := 0; i < failCount; i++ {
		out = append(out, ChainCandidateSample{At: base.Add(time.Duration(i) * time.Second), OK: false})
	}
	return out
}

func TestAutoChainScoreRecentSamplesFallback(t *testing.T) {
	// With recent samples, >= 5 successes use p95.
	h := ChainCandidateHealth{
		State: HealthHealthy, EWMAms: 50, P95ms: 120, SampleCount: 5,
		RecentSamples: makeRecentSamples(5, 0),
	}
	if score, measured := autoChainScore(h, true); score != 120 || !measured {
		t.Fatalf("recent >=5 p95 score = %v measured=%v, want 120 true", score, measured)
	}

	// With recent samples, < 5 successes fall back to EWMA even when the
	// legacy sample_count/p95 fields would have selected p95.
	h = ChainCandidateHealth{
		State: HealthHealthy, EWMAms: 60, P95ms: 500, SampleCount: 10,
		RecentSamples: makeRecentSamples(4, 1),
	}
	if score, _ := autoChainScore(h, true); score != 60 {
		t.Fatalf("recent <5 fallback score = %v, want 60", score)
	}

	// Recent samples with >= 5 successes but no computed p95 fall back to EWMA.
	h = ChainCandidateHealth{
		State: HealthHealthy, EWMAms: 70, P95ms: 0, SampleCount: 5,
		RecentSamples: makeRecentSamples(5, 0),
	}
	if score, _ := autoChainScore(h, true); score != 70 {
		t.Fatalf("recent p95=0 fallback score = %v, want 70", score)
	}

	// Legacy records without recent samples keep the old sample_count logic.
	h = ChainCandidateHealth{State: HealthHealthy, EWMAms: 50, P95ms: 200, SampleCount: 10}
	if score, _ := autoChainScore(h, true); score != 200 {
		t.Fatalf("legacy p95 score = %v, want 200", score)
	}
	h = ChainCandidateHealth{State: HealthHealthy, EWMAms: 50, P95ms: 200, SampleCount: 2}
	if score, _ := autoChainScore(h, true); score != 50 {
		t.Fatalf("legacy ewma fallback score = %v, want 50", score)
	}
}

func TestSettingsAutoChainProbeInterval(t *testing.T) {
	def := DefaultSettings()
	if def.AutoChainProbeIntervalS != 0 {
		t.Fatalf("default auto_chain_probe_interval_s = %d, want 0", def.AutoChainProbeIntervalS)
	}
	if err := def.Validate(); err != nil {
		t.Fatalf("default settings validate: %v", err)
	}
	for _, bad := range []int{-1, 86401} {
		v := def
		v.AutoChainProbeIntervalS = bad
		if err := v.Validate(); !errors.Is(err, ErrInvalid) {
			t.Fatalf("auto_chain_probe_interval_s=%d err = %v, want ErrInvalid", bad, err)
		}
	}
	for _, ok := range []int{0, 60, 86400} {
		v := def
		v.AutoChainProbeIntervalS = ok
		if err := v.Validate(); err != nil {
			t.Fatalf("auto_chain_probe_interval_s=%d should validate: %v", ok, err)
		}
	}
}

// TestPickAutoChainCandidateAtSharesSampleFreshness keeps auto-chain selection
// on the same recent-success rule as node access: an aged healthy sample is
// not trusted as measured evidence, so a fresh slower candidate wins; with a
// fresh fast sample the fast candidate wins again.
func TestPickAutoChainCandidateAtSharesSampleFreshness(t *testing.T) {
	now := time.Unix(6000, 0).UTC()
	const maxAge = 15 * time.Minute
	routes := []NodeRoute{{Key: "nk_a"}}
	candidates := []ChainCandidate{autoCandidate(0, "a"), autoCandidate(1, "b")}
	old := now.Add(-24 * time.Hour)
	aged := healthySample(10, old)
	fresh := healthySample(100, now)
	got, ok := PickAutoChainCandidateAt(candidates, PathHealthIndex{"a": aged, "b": fresh}, routes, HealthIndex{}, "", 50, now, maxAge)
	if !ok || got.PathKey != "b" {
		t.Fatalf("aged sample chosen: got %+v, ok=%v, want fresh b", got, ok)
	}
	got, ok = PickAutoChainCandidateAt(candidates, PathHealthIndex{"a": healthySample(10, now), "b": fresh}, routes, HealthIndex{}, "", 50, now, maxAge)
	if !ok || got.PathKey != "a" {
		t.Fatalf("fresh faster sample lost: got %+v, ok=%v, want a", got, ok)
	}
}
