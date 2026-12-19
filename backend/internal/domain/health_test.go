package domain

import (
	"testing"
	"time"
)

func TestApplyProbeStateMachine(t *testing.T) {
	p := DefaultProbePolicy()
	at := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	h := Health{State: HealthUnknown}

	// Success -> healthy with latency and cleared error.
	h = ApplyProbe(h, ProbeResult{OK: true, LatencyMS: 120, At: at, Source: "probe"}, p)
	if h.State != HealthHealthy || h.LatencyMS == nil || *h.LatencyMS != 120 {
		t.Fatalf("healthy result not applied: %+v", h)
	}
	if h.SuccessStreak != 1 || h.FailStreak != 0 || h.CheckedAt == nil || !h.CheckedAt.Equal(at) {
		t.Fatalf("healthy streaks wrong: %+v", h)
	}

	// Two failures stay degraded, third marks down with cooldown.
	for i := 1; i <= 2; i++ {
		h = ApplyProbe(h, ProbeResult{OK: false, Error: "timeout", At: at.Add(time.Duration(i) * time.Second)}, p)
		if h.State != HealthDegraded {
			t.Fatalf("failure %d: state = %q, want degraded", i, h.State)
		}
		if h.SuccessStreak != 0 || h.FailStreak != i || h.LatencyMS != nil || h.CooldownUntil != nil {
			t.Fatalf("failure %d: unexpected fields: %+v", i, h)
		}
	}
	downAt := at.Add(5 * time.Second)
	h = ApplyProbe(h, ProbeResult{OK: false, Error: "timeout", At: downAt}, p)
	if h.State != HealthDown {
		t.Fatalf("state = %q, want down", h.State)
	}
	if h.CooldownUntil == nil || !h.CooldownUntil.Equal(downAt.Add(30*time.Second)) {
		t.Fatalf("cooldown = %v, want %v", h.CooldownUntil, downAt.Add(30*time.Second))
	}

	// Fourth failure doubles the cooldown.
	h = ApplyProbe(h, ProbeResult{OK: false, Error: "timeout", At: downAt.Add(time.Second)}, p)
	if h.CooldownUntil == nil || !h.CooldownUntil.Equal(downAt.Add(time.Second+60*time.Second)) {
		t.Fatalf("second cooldown = %v", h.CooldownUntil)
	}

	// Recovery clears down state, cooldown and error.
	h = ApplyProbe(h, ProbeResult{OK: true, LatencyMS: 80, At: downAt.Add(2 * time.Second)}, p)
	if h.State != HealthHealthy || h.FailStreak != 0 || h.CooldownUntil != nil || h.LastError != "" {
		t.Fatalf("recovery failed: %+v", h)
	}
}

func TestNextCooldown(t *testing.T) {
	base, max := 30*time.Second, time.Hour
	cases := []struct {
		fails int
		want  time.Duration
	}{
		{0, 0},
		{3, 30 * time.Second},
		{4, time.Minute},
		{5, 2 * time.Minute},
		{7, 8 * time.Minute},
		{20, time.Hour},
		{100, time.Hour},
	}
	for _, c := range cases {
		if got := NextCooldown(c.fails, 3, base, max); got != c.want {
			t.Errorf("NextCooldown(%d) = %v, want %v", c.fails, got, c.want)
		}
	}
}

func TestApplyDialFailureNeverDown(t *testing.T) {
	at := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	checked := at.Add(-time.Minute)
	h := Health{State: HealthHealthy, CheckedAt: &checked, SuccessStreak: 4}
	got := ApplyDialFailure(h, at, "dial tcp: refused")
	if got.State != HealthDegraded {
		t.Fatalf("state = %q, want degraded", got.State)
	}
	if got.LastError != "dial tcp: refused" || got.FailStreak != 1 || got.SuccessStreak != 0 {
		t.Fatalf("fields wrong: %+v", got)
	}
	if got.CheckedAt == nil || !got.CheckedAt.Equal(checked) {
		t.Fatalf("passive failure must not overwrite checked_at")
	}
	down := Health{State: HealthDown}
	if got := ApplyDialFailure(down, at, "x"); got.State != HealthDown {
		t.Fatalf("down must stay down, got %q", got.State)
	}
}

func TestProbeRoundSuspect(t *testing.T) {
	cases := []struct {
		failed, total int
		want          bool
	}{
		{0, 0, false},
		{4, 4, false}, // below min sample 5
		{5, 5, true},
		{4, 5, false}, // exactly 80% is not > 80%
		{5, 6, true},
		{1, 10, false},
	}
	for _, c := range cases {
		if got := ProbeRoundSuspect(c.failed, c.total, 0.8, 5); got != c.want {
			t.Errorf("ProbeRoundSuspect(%d,%d) = %v, want %v", c.failed, c.total, got, c.want)
		}
	}
}

func TestHealthIndexAndSummary(t *testing.T) {
	idx := HealthIndex{
		"nk_a": {State: HealthHealthy},
		"nk_b": {State: HealthDegraded, Stale: true},
		"nk_c": {State: HealthDown},
		"nk_d": {State: HealthUnknown},
	}
	if !idx.Usable("nk_b") || idx.Usable("nk_c") || !idx.Usable("missing") {
		t.Fatalf("usable semantics wrong")
	}
	if idx.State("missing") != HealthUnknown || idx.State("nk_c") != HealthDown {
		t.Fatalf("state lookup wrong")
	}
	c := SummarizeHealth(idx)
	if c.Total != 4 || c.Healthy != 1 || c.Degraded != 1 || c.Down != 1 || c.Unknown != 1 || c.Stale != 1 {
		t.Fatalf("summary = %+v", c)
	}
}
