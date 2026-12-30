package main

import (
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
)

// dialFallbackLogInterval is the minimum gap between two durable log lines
// about the same server address. The durable log table is never pruned, and a
// partly broken server name is hit on a steady fraction of new sessions, so
// recovered dials are summarized instead of logged one by one.
const dialFallbackLogInterval = 10 * time.Minute

// dialFallbackLog decides when a recovered dial is worth a durable log line.
// Lines are keyed by the first server address the dial moved away from, which
// is what an operator needs to report to the node's provider.
type dialFallbackLog struct {
	mu   sync.Mutex
	seen map[string]*dialFallbackSeen
}

type dialFallbackSeen struct {
	loggedAt time.Time
	pending  int // recovered dials since the last line
}

// record notes one recovered dial. It returns the attributes of the line to
// write, or nil when the dial is not worth one: it did not recover, it
// switched no address, or its address was reported within the interval.
func (l *dialFallbackLog) record(f singbox.DialFallback, now time.Time) map[string]any {
	if !f.Recovered || len(f.Switched) == 0 {
		return nil
	}
	first := f.Switched[0]
	key := first.Server + " " + first.Addr.String()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seen == nil {
		l.seen = make(map[string]*dialFallbackSeen)
	}
	st := l.seen[key]
	if st == nil {
		st = &dialFallbackSeen{}
		l.seen[key] = st
	}
	st.pending++
	if !st.loggedAt.IsZero() && now.Sub(st.loggedAt) < dialFallbackLogInterval {
		return nil
	}
	count := st.pending
	st.pending = 0
	st.loggedAt = now
	switched := make([]string, 0, len(f.Switched))
	for _, s := range f.Switched {
		switched = append(switched, s.Tag+" "+s.Server+" "+s.Addr.String())
	}
	attrs := map[string]any{
		"tag":           f.Tag,
		"attempts":      f.Attempts,
		"switched_from": switched,
		// Recovered dials that moved away from this address since the
		// previous line, this one included.
		"recovered": count,
	}
	if f.Err != nil {
		attrs["first_error"] = f.Err.Error()
	}
	return attrs
}
