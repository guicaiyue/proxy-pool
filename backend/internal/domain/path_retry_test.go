package domain

import (
	"testing"
	"time"
)

func TestPathRetryOnlyBacksOffFailedProbes(t *testing.T) {
	for failures, want := range []time.Duration{0, 2, 4, 8, 8} {
		if got := NodeAccessCandidateCooldown(time.Minute, failures, 0); got != want*time.Minute {
			t.Errorf("failures=%d retry=%v", failures, got)
		}
	}
	if d := NodeAccessCandidateCooldown(5*time.Minute, 3, 0); d != 30*time.Minute {
		t.Errorf("retry cap=%v", d)
	}
	if d := NodeAccessCandidateCooldown(5*time.Minute, 3, 15*time.Minute); d != 450*time.Second {
		t.Errorf("TTL cap=%v", d)
	}
}
