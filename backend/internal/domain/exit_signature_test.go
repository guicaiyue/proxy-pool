package domain

import (
	"testing"
	"time"
)

func TestExitSignatureNormalizationAndMatch(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		recIP, recCountry, curIP, cur string
		want                          bool
	}{
		{name: "same display and effective case", recIP: "203.0.113.7", recCountry: "JP", curIP: "203.0.113.7", cur: "jp", want: true},
		{name: "trim both sides", recIP: " 203.0.113.7 ", recCountry: " jp ", curIP: "203.0.113.7", cur: " JP ", want: true},
		{name: "empty country matches empty", recIP: "203.0.113.7", recCountry: " ", curIP: "203.0.113.7", cur: "", want: true},
		{name: "ip changed", recIP: "203.0.113.7", recCountry: "JP", curIP: "203.0.113.8", cur: "jp", want: false},
		{name: "country changed", recIP: "203.0.113.7", recCountry: "JP", curIP: "203.0.113.7", cur: "us", want: false},
		{name: "empty recorded country vs known", recIP: "203.0.113.7", recCountry: "", curIP: "203.0.113.7", cur: "jp", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ExitSignatureMatches(tc.recIP, tc.recCountry, tc.curIP, tc.cur); got != tc.want {
				t.Fatalf("ExitSignatureMatches(%q,%q,%q,%q) = %v, want %v", tc.recIP, tc.recCountry, tc.curIP, tc.cur, got, tc.want)
			}
		})
	}
	if got := NormalizeExitCountry(" JP "); got != "jp" {
		t.Fatalf("NormalizeExitCountry = %q, want jp", got)
	}
}

func TestReachabilityResultFreshBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	const ttl = 10 * time.Minute
	for _, tc := range []struct {
		name      string
		checkedAt time.Time
		now       time.Time
		ttl       time.Duration
		want      bool
	}{
		{name: "zero checked_at", checkedAt: time.Time{}, now: now, ttl: ttl, want: false},
		{name: "just checked", checkedAt: now, now: now, ttl: ttl, want: true},
		{name: "one tick before ttl", checkedAt: now.Add(-ttl + time.Nanosecond), now: now, ttl: ttl, want: true},
		{name: "exactly at ttl", checkedAt: now.Add(-ttl), now: now, ttl: ttl, want: false},
		{name: "past ttl", checkedAt: now.Add(-ttl - time.Second), now: now, ttl: ttl, want: false},
		{name: "future by one tick", checkedAt: now.Add(time.Nanosecond), now: now, ttl: ttl, want: false},
		{name: "future by a minute", checkedAt: now.Add(time.Minute), now: now, ttl: ttl, want: false},
		{name: "zero ttl", checkedAt: now, now: now, ttl: 0, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ReachabilityResultFresh(tc.checkedAt, tc.now, tc.ttl); got != tc.want {
				t.Fatalf("ReachabilityResultFresh(%v, %v, %v) = %v, want %v", tc.checkedAt, tc.now, tc.ttl, got, tc.want)
			}
		})
	}
}
