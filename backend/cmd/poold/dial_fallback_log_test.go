package main

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
)

func TestDialFallbackLogThrottlesPerAddress(t *testing.T) {
	bad := singbox.DialStart{Tag: "n:nk_a", Server: "node.example", Addr: netip.MustParseAddr("192.0.2.9")}
	other := singbox.DialStart{Tag: "n:nk_b", Server: "node.example", Addr: netip.MustParseAddr("192.0.2.10")}
	recovered := func(s singbox.DialStart) singbox.DialFallback {
		return singbox.DialFallback{Tag: s.Tag, Attempts: 2, Recovered: true, Err: errors.New("failed to create session: EOF"), Switched: []singbox.DialStart{s}}
	}
	base := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	l := &dialFallbackLog{}

	attrs := l.record(recovered(bad), base)
	if attrs == nil {
		t.Fatal("first recovered dial was not logged")
	}
	if attrs["recovered"] != 1 || attrs["first_error"] != "failed to create session: EOF" || attrs["tag"] != "n:nk_a" {
		t.Fatalf("attrs = %v", attrs)
	}
	if got := attrs["switched_from"].([]string); len(got) != 1 || got[0] != "n:nk_a node.example 192.0.2.9" {
		t.Fatalf("switched_from = %v", got)
	}

	// Within the interval the same address stays quiet, whichever node hit it.
	for i := 1; i <= 3; i++ {
		f := recovered(bad)
		f.Tag = "n:nk_c"
		if got := l.record(f, base.Add(time.Duration(i)*time.Minute)); got != nil {
			t.Fatalf("dial %d within the interval was logged: %v", i, got)
		}
	}
	// Another address has its own interval.
	if l.record(recovered(other), base.Add(time.Minute)) == nil {
		t.Fatal("a different address was not logged")
	}
	// The next line after the interval carries the suppressed count.
	attrs = l.record(recovered(bad), base.Add(dialFallbackLogInterval))
	if attrs == nil || attrs["recovered"] != 4 {
		t.Fatalf("attrs after the interval = %v, want recovered=4", attrs)
	}
}

func TestDialFallbackLogSkipsDialsWithNothingToReport(t *testing.T) {
	l := &dialFallbackLog{}
	now := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	start := singbox.DialStart{Tag: "n:nk_a", Server: "node.example", Addr: netip.MustParseAddr("192.0.2.9")}
	if got := l.record(singbox.DialFallback{Tag: "n:nk_a", Attempts: 3, Err: errors.New("EOF"), Switched: []singbox.DialStart{start}}, now); got != nil {
		t.Fatalf("unrecovered dial was logged: %v", got)
	}
	if got := l.record(singbox.DialFallback{Tag: "n:nk_a", Attempts: 2, Recovered: true}, now); got != nil {
		t.Fatalf("dial without a switched address was logged: %v", got)
	}
}
