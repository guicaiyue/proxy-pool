package domain

import (
	"errors"
	"testing"
	"time"
)

func TestChainCandidateTags(t *testing.T) {
	if got := ChainCandidateTag(7, 2, 0); got != "ac:7:2:0" {
		t.Fatalf("ChainCandidateTag = %q", got)
	}
	if got := ChainCandidateTerminalTag(7, 2, 3); got != "ac:7:2:2" {
		t.Fatalf("ChainCandidateTerminalTag = %q", got)
	}
	if got := ChainCandidateTerminalTag(7, 2, 0); got != "" {
		t.Fatalf("zero-hop terminal tag = %q", got)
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

func TestCandidateScoreRecentSamplesFallback(t *testing.T) {
	// With recent samples, >= 5 successes use p95.
	h := ChainCandidateHealth{
		State: HealthHealthy, EWMAms: 50, P95ms: 120, SampleCount: 5,
		RecentSamples: makeRecentSamples(5, 0),
	}
	if score, measured := candidateScore(h, true); score != 120 || !measured {
		t.Fatalf("recent >=5 p95 score = %v measured=%v, want 120 true", score, measured)
	}

	// With recent samples, < 5 successes fall back to EWMA even when the
	// legacy sample_count/p95 fields would have selected p95.
	h = ChainCandidateHealth{
		State: HealthHealthy, EWMAms: 60, P95ms: 500, SampleCount: 10,
		RecentSamples: makeRecentSamples(4, 1),
	}
	if score, _ := candidateScore(h, true); score != 60 {
		t.Fatalf("recent <5 fallback score = %v, want 60", score)
	}

	// Recent samples with >= 5 successes but no computed p95 fall back to EWMA.
	h = ChainCandidateHealth{
		State: HealthHealthy, EWMAms: 70, P95ms: 0, SampleCount: 5,
		RecentSamples: makeRecentSamples(5, 0),
	}
	if score, _ := candidateScore(h, true); score != 70 {
		t.Fatalf("recent p95=0 fallback score = %v, want 70", score)
	}

	// Legacy records without recent samples keep the old sample_count logic.
	h = ChainCandidateHealth{State: HealthHealthy, EWMAms: 50, P95ms: 200, SampleCount: 10}
	if score, _ := candidateScore(h, true); score != 200 {
		t.Fatalf("legacy p95 score = %v, want 200", score)
	}
	h = ChainCandidateHealth{State: HealthHealthy, EWMAms: 50, P95ms: 200, SampleCount: 2}
	if score, _ := candidateScore(h, true); score != 50 {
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
