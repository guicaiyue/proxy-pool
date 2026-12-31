package domain

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestPathHopTagNodeOutbound(t *testing.T) {
	if got := PathHopTag([]NodeKey{"nk_r", "nk_l"}, 0); got != "n:nk_r" {
		t.Fatalf("PathHopTag hop 0 = %q, want n:nk_r", got)
	}
	if got := NodeOutboundTag("nk_a"); got != "n:nk_a" {
		t.Fatalf("NodeOutboundTag = %q", got)
	}
}

func TestPathHopTagTable(t *testing.T) {
	hops := []NodeKey{"nk_r", "nk_l"}
	cases := []struct {
		name string
		hops []NodeKey
		i    int
		want string
	}{
		{name: "hop0 shared node tag", hops: hops, i: 0, want: "n:nk_r"},
		{name: "hop1 dedicated tag", hops: hops, i: 1, want: "p:nk_r/nk_l"},
		{name: "one hop", hops: []NodeKey{"nk_l"}, i: 0, want: "n:nk_l"},
		{name: "three hops hop1", hops: []NodeKey{"nk_r1", "nk_r2", "nk_l"}, i: 1, want: "p:nk_r1/nk_r2"},
		{name: "three hops hop2", hops: []NodeKey{"nk_r1", "nk_r2", "nk_l"}, i: 2, want: "p:nk_r1/nk_r2/nk_l"},
		{name: "negative index", hops: hops, i: -1, want: ""},
		{name: "index equal len", hops: hops, i: 2, want: ""},
		{name: "index beyond len", hops: hops, i: 5, want: ""},
		{name: "empty hops", hops: nil, i: 0, want: ""},
		{name: "empty hops slice", hops: []NodeKey{}, i: 0, want: ""},
		{name: "empty hop0 key at hop0", hops: []NodeKey{"", "nk_l"}, i: 0, want: ""},
		{name: "empty hop0 key at hop1", hops: []NodeKey{"", "nk_l"}, i: 1, want: ""},
		{name: "empty hop1 key at hop0", hops: []NodeKey{"nk_r", ""}, i: 0, want: "n:nk_r"},
		{name: "empty hop1 key at hop1", hops: []NodeKey{"nk_r", ""}, i: 1, want: ""},
		{name: "slash in hop0 key", hops: []NodeKey{"nk/a", "nk_l"}, i: 1, want: ""},
		{name: "slash in hop1 key", hops: []NodeKey{"nk_r", "nk/l"}, i: 1, want: ""},
		{name: "invalid later hop excluded from prefix", hops: []NodeKey{"nk_r", "nk_l", "nk/x"}, i: 1, want: "p:nk_r/nk_l"},
		{name: "invalid later hop at its own index", hops: []NodeKey{"nk_r", "nk_l", "nk/x"}, i: 2, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PathHopTag(tc.hops, tc.i); got != tc.want {
				t.Fatalf("PathHopTag(%v, %d) = %q, want %q", tc.hops, tc.i, got, tc.want)
			}
		})
	}
}

func TestPathTerminalTagTable(t *testing.T) {
	cases := []struct {
		name string
		hops []NodeKey
		want string
	}{
		{name: "direct", hops: []NodeKey{"nk_l"}, want: "n:nk_l"},
		{name: "two hops", hops: []NodeKey{"nk_r", "nk_l"}, want: "p:nk_r/nk_l"},
		{name: "three hops", hops: []NodeKey{"nk_r1", "nk_r2", "nk_l"}, want: "p:nk_r1/nk_r2/nk_l"},
		{name: "empty hops", hops: []NodeKey{}, want: ""},
		{name: "nil hops", hops: nil, want: ""},
		{name: "empty hop0 key", hops: []NodeKey{"", "nk_l"}, want: ""},
		{name: "empty last key", hops: []NodeKey{"nk_r", ""}, want: ""},
		{name: "slash in key", hops: []NodeKey{"nk_r", "a/b"}, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PathTerminalTag(tc.hops); got != tc.want {
				t.Fatalf("PathTerminalTag(%v) = %q, want %q", tc.hops, got, tc.want)
			}
		})
	}
}

func TestPathTagsInjective(t *testing.T) {
	sequences := [][]NodeKey{
		{"a"},
		{"b"},
		{"a", "b"},
		{"b", "a"},
		{"a", "b", "c"},
		{"a/b"},        // invalid: must yield "" and never collide with ["a", "b"]
		{"a/b", "c"},   // invalid
		{"a", "b/c"},   // invalid
		{"a", "b", ""}, // invalid at hop 2 only
		{"ab"},
		{"a", "ab"},
		{"aa", "b"},
		{"p:a", "b"}, // would be "p:p:a/b", must not collide with ["p", "a", "b"] or others
	}
	// Distinct node sequences (path prefixes hops[:i+1]) must map to distinct
	// non-empty tags. PathTerminalTag must agree with the last hop's PathHopTag.
	seen := make(map[string]string)
	for _, seq := range sequences {
		for i := range seq {
			prefix := seq[:i+1]
			tag := PathHopTag(seq, i)
			if term := PathTerminalTag(prefix); term != tag {
				t.Fatalf("PathTerminalTag(%v) = %q, want PathHopTag = %q", prefix, term, tag)
			}
			if tag == "" {
				continue
			}
			prefixDesc := fmt.Sprint(prefix)
			if prev, dup := seen[tag]; dup && prev != prefixDesc {
				t.Fatalf("tag collision %q between sequence %s and %s", tag, prev, prefixDesc)
			}
			seen[tag] = prefixDesc
		}
	}
	if got := PathTerminalTag([]NodeKey{"a/b"}); got != "" {
		t.Fatalf("PathTerminalTag([a/b]) = %q, want empty", got)
	}
	if PathTerminalTag([]NodeKey{"a", "b"}) == PathTerminalTag([]NodeKey{"a/b"}) {
		t.Fatal("a/b key collided with sequence [a b]")
	}
}

func TestSettingsNodeAccessTolerance(t *testing.T) {
	def := DefaultSettings()
	if def.NodeAccessToleranceMS != 50 {
		t.Fatalf("default node_access_tolerance_ms = %d", def.NodeAccessToleranceMS)
	}
	if err := def.Validate(); err != nil {
		t.Fatalf("default settings validate: %v", err)
	}
	bad := def
	bad.NodeAccessToleranceMS = -1
	if err := bad.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("negative tolerance err = %v", err)
	}
	bad.NodeAccessToleranceMS = 5001
	if err := bad.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("too large tolerance err = %v", err)
	}
	ok := def
	ok.NodeAccessToleranceMS = 5000
	if err := ok.Validate(); err != nil {
		t.Fatalf("max tolerance should validate: %v", err)
	}
}

func TestNodeAccessPathSampleWindowAndP95(t *testing.T) {
	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)

	// Fewer than 5 successes never produce a p95.
	var few []NodeAccessPathSample
	for i := 0; i < 4; i++ {
		few = append(few, NodeAccessPathSample{At: base.Add(time.Duration(i) * time.Second), LatencyMS: int64((i + 1) * 10), OK: true})
	}
	if got := CandidateP95MS(few); got != 0 {
		t.Fatalf("p95 with 4 successes = %v, want 0", got)
	}
	// Failures do not count toward the successful sample requirement.
	few = append(few, NodeAccessPathSample{At: base.Add(10 * time.Second), OK: false})
	if got := CandidateP95MS(few); got != 0 {
		t.Fatalf("p95 with 4 successes + 1 failure = %v, want 0", got)
	}
	// 5 successes: ceil(0.95*5) = 5th value.
	few = append(few, NodeAccessPathSample{At: base.Add(11 * time.Second), LatencyMS: 50, OK: true})
	if got := CandidateP95MS(few); got != 50 {
		t.Fatalf("p95 with 5 successes = %v, want 50", got)
	}

	// 20 successes (unsorted 1..20): ceil(0.95*20) = 19th smallest = 19.
	twenty := make([]NodeAccessPathSample, 0, 21)
	for i := 20; i >= 1; i-- {
		twenty = append(twenty, NodeAccessPathSample{At: base, LatencyMS: int64(i), OK: true})
	}
	twenty = append(twenty, NodeAccessPathSample{At: base, OK: false})
	if got := CandidateP95MS(twenty); got != 19 {
		t.Fatalf("nearest-rank p95 of 1..20 = %v, want 19", got)
	}

	// The window keeps the most recent 20 samples chronologically, including failures.
	var win []NodeAccessPathSample
	for i := 0; i < 25; i++ {
		win = AppendNodeAccessPathSample(win, NodeAccessPathSample{
			At:        base.Add(time.Duration(i) * time.Second),
			LatencyMS: int64(i),
			OK:        i%5 != 0,
		})
	}
	if len(win) != NodeAccessPathSampleWindow {
		t.Fatalf("sample window len = %d, want %d", len(win), NodeAccessPathSampleWindow)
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

func makeRecentPathSamples(okCount, failCount int) []NodeAccessPathSample {
	out := make([]NodeAccessPathSample, 0, okCount+failCount)
	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	for i := 0; i < okCount; i++ {
		out = append(out, NodeAccessPathSample{At: base.Add(time.Duration(i) * time.Second), LatencyMS: 50, OK: true})
	}
	for i := 0; i < failCount; i++ {
		out = append(out, NodeAccessPathSample{At: base.Add(time.Duration(i) * time.Second), OK: false})
	}
	return out
}

func TestNodeAccessCandidateScoreRecentSamplesFallback(t *testing.T) {
	// With recent samples, >= 5 successes use p95.
	h := NodeAccessPathHealth{
		State: HealthHealthy, EWMAms: 50, P95ms: 120, SampleCount: 5,
		RecentSamples: makeRecentPathSamples(5, 0),
	}
	if score, measured := nodeAccessCandidateScore(h, true); score != 120 || !measured {
		t.Fatalf("recent >=5 p95 score = %v measured=%v, want 120 true", score, measured)
	}

	// With recent samples, < 5 successes fall back to EWMA even when the
	// legacy sample_count/p95 fields would have selected p95.
	h = NodeAccessPathHealth{
		State: HealthHealthy, EWMAms: 60, P95ms: 500, SampleCount: 10,
		RecentSamples: makeRecentPathSamples(4, 1),
	}
	if score, _ := nodeAccessCandidateScore(h, true); score != 60 {
		t.Fatalf("recent <5 fallback score = %v, want 60", score)
	}

	// Recent samples with >= 5 successes but no computed p95 fall back to EWMA.
	h = NodeAccessPathHealth{
		State: HealthHealthy, EWMAms: 70, P95ms: 0, SampleCount: 5,
		RecentSamples: makeRecentPathSamples(5, 0),
	}
	if score, _ := nodeAccessCandidateScore(h, true); score != 70 {
		t.Fatalf("recent p95=0 fallback score = %v, want 70", score)
	}

	// Legacy records without recent samples keep the old sample_count logic.
	h = NodeAccessPathHealth{State: HealthHealthy, EWMAms: 50, P95ms: 200, SampleCount: 10}
	if score, _ := nodeAccessCandidateScore(h, true); score != 200 {
		t.Fatalf("legacy p95 score = %v, want 200", score)
	}
	h = NodeAccessPathHealth{State: HealthHealthy, EWMAms: 50, P95ms: 200, SampleCount: 2}
	if score, _ := nodeAccessCandidateScore(h, true); score != 50 {
		t.Fatalf("legacy ewma fallback score = %v, want 50", score)
	}
}

func TestSettingsNodeAccessProbeInterval(t *testing.T) {
	def := DefaultSettings()
	if def.NodeAccessProbeIntervalS != 0 {
		t.Fatalf("default node_access_probe_interval_s = %d, want 0", def.NodeAccessProbeIntervalS)
	}
	if err := def.Validate(); err != nil {
		t.Fatalf("default settings validate: %v", err)
	}
	for _, bad := range []int{-1, 86401} {
		v := def
		v.NodeAccessProbeIntervalS = bad
		if err := v.Validate(); !errors.Is(err, ErrInvalid) {
			t.Fatalf("node_access_probe_interval_s=%d err = %v, want ErrInvalid", bad, err)
		}
	}
	for _, ok := range []int{0, 60, 86400} {
		v := def
		v.NodeAccessProbeIntervalS = ok
		if err := v.Validate(); err != nil {
			t.Fatalf("node_access_probe_interval_s=%d should validate: %v", ok, err)
		}
	}
}
