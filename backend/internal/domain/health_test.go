package domain

import (
	"testing"
	"time"
)

func TestApplyProbeTwoFailuresAndLadder(t *testing.T) {
	ladder := []int{5, 20, 60}
	at := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

	h, disabled := ApplyProbe(Health{}, false, 0, "timeout", at, ladder)
	if disabled || h.FailStreak != 1 || h.DisabledUntil != nil || h.LastError != "timeout" || h.CheckedAt == nil {
		t.Fatalf("first failure must only record: %+v disabled=%v", h, disabled)
	}
	h, disabled = ApplyProbe(h, false, 0, "timeout2", at.Add(time.Second), ladder)
	if !disabled || h.FailStreak != 2 || h.DisabledUntil == nil || !h.DisabledUntil.Equal(at.Add(time.Second).Add(5*time.Second)) {
		t.Fatalf("second failure must disable for ladder[0]: %+v disabled=%v", h, disabled)
	}
	h, disabled = ApplyProbe(h, false, 0, "timeout3", at.Add(time.Minute), ladder)
	want3 := at.Add(time.Minute).Add(20 * time.Second)
	if !disabled || h.FailStreak != 3 || h.DisabledUntil == nil || !h.DisabledUntil.Equal(want3) {
		t.Fatalf("third failure uses ladder[1]: %+v want %v", h, want3)
	}
	// Cap at the last rung.
	h.FailStreak = 99
	h, _ = ApplyProbe(h, false, 0, "timeoutN", at, ladder)
	wantCap := at.Add(60 * time.Second)
	if h.DisabledUntil == nil || !h.DisabledUntil.Equal(wantCap) {
		t.Fatalf("ladder cap = %v, want %v", h.DisabledUntil, wantCap)
	}
	h, disabled = ApplyProbe(h, true, 123, "", at.Add(2*time.Minute), ladder)
	if disabled || h.FailStreak != 0 || h.DisabledUntil != nil || h.LatencyMS == nil || *h.LatencyMS != 123 || h.LastError != "" {
		t.Fatalf("success must clear disable and streak: %+v", h)
	}
}

func TestProbeLadderDelay(t *testing.T) {
	if got := ProbeLadderDelay(1, []int{7, 9}); got != 7*time.Second {
		t.Fatalf("streak<2 delay = %v", got)
	}
	if got := ProbeLadderDelay(5, []int{5, 20, 60}); got != 60*time.Second {
		t.Fatalf("clamped delay = %v", got)
	}
	if got := ProbeLadderDelay(2, nil); got != 5*time.Second {
		t.Fatalf("default delay = %v", got)
	}
}

func TestHealthUsableAtStateAtAndSummary(t *testing.T) {
	now := time.Now()
	future := now.Add(time.Minute)
	past := now.Add(-time.Minute)
	lat := int64(80)
	idx := HealthIndex{
		"down": {DisabledUntil: &future, LatencyMS: &lat},
		"ok":   {LatencyMS: &lat},
		"deg":  {FailStreak: 1},
		"unk":  {},
	}
	if idx.UsableAt("down", now) || !idx.UsableAt("ok", now) || !idx.UsableAt("missing", now) {
		t.Fatal("UsableAt mismatch")
	}
	if !(Health{DisabledUntil: &past}).UsableAt(now) {
		t.Fatal("expired disabled_until must be usable")
	}
	if idx["down"].StateAt(now) != HealthDown || idx["ok"].StateAt(now) != HealthHealthy ||
		idx["deg"].StateAt(now) != HealthDegraded || idx["unk"].StateAt(now) != HealthUnknown {
		t.Fatal("StateAt mismatch")
	}
	c := SummarizeHealth(idx, now)
	if c.Total != 4 || c.Down != 1 || c.Healthy != 1 || c.Degraded != 1 || c.Unknown != 1 || c.Stale != 0 {
		t.Fatalf("summary = %+v", c)
	}
}

func TestProbeRoundSuspect(t *testing.T) {
	if ProbeRoundSuspect(1, 4, 0.8, 5) {
		t.Fatal("small sample must not be suspect")
	}
	if !ProbeRoundSuspect(5, 5, 0.8, 5) {
		t.Fatal("100% failure on min sample must be suspect")
	}
	if ProbeRoundSuspect(4, 5, 0.8, 5) {
		t.Fatal("exactly 80% is not above ratio")
	}
}
