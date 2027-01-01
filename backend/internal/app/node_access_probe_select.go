package app

import (
	"slices"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func findUsableNodeAccessPath(usable []domain.NodeAccessPath, tag string) (domain.NodeAccessPath, bool) {
	if tag == "" {
		return domain.NodeAccessPath{}, false
	}
	for _, c := range usable {
		if c.Tag == tag {
			return c, true
		}
	}
	return domain.NodeAccessPath{}, false
}

func nodeAccessKeepaliveLimit(landing domain.NodeKey, tier domain.NodeTier, routes []domain.NodeRoute, entries []domain.Entry) int64 {
	for _, route := range routes {
		if route.Key == landing {
			return domain.NodeAccessLatencyLimit(entries, route, tier)
		}
	}
	return 0
}

// nodeAccessKeepalive walks the order fixed by the full scan and stops once
// the primary and first available standby have current evidence. Checking a
// backup never changes its rank. A failed or unmeasurable path does not block
// verification of the remaining materialized paths in this round.
func nodeAccessKeepalive(paths []domain.NodeAccessPath, current string, limitMS int64, clock func() time.Time, interval, ttl time.Duration, probe func(domain.NodeAccessPath) (domain.NodeAccessPathHealth, bool)) (ready, attempts int, retryAt time.Time) {
	ordered := slices.Clone(paths)
	slices.SortFunc(ordered, func(a, b domain.NodeAccessPath) int {
		if a.Tag != b.Tag {
			if a.Tag == current {
				return -1
			}
			if b.Tag == current {
				return 1
			}
		}
		if a.ScanRank != b.ScanRank {
			return a.ScanRank - b.ScanRank
		}
		return strings.Compare(a.Tag, b.Tag)
	})
	noteCooldown := func(h domain.NodeAccessPathHealth) {
		if until := h.CooldownUntil; until != nil && clock().Before(*until) && (retryAt.IsZero() || until.Before(retryAt)) {
			retryAt = *until
		}
	}
	withinLimit := false
	for _, p := range ordered {
		// Rank zero is reserved for the un-compared direct path.
		if p.ScanRank < 0 || p.ScanRank > domain.NodeAccessCandidateLimit || p.ScanRank == 0 && p.RelayNodeKey != "" {
			continue
		}
		now := clock()
		h := p.Health
		switch {
		case domain.CandidateSampleFresh(h, now, ttl) && !domain.CandidateSampleExpired(h, now.Add(interval+interval/2), ttl):
			// Existing evidence survives until the next scheduled round.
		case h.CooldownUntil != nil && now.Before(*h.CooldownUntil):
			noteCooldown(h)
		default:
			attempts++
			measured, ok := probe(p)
			if ok {
				h = measured
				noteCooldown(h)
			}
		}
		// An infrastructure error does not invalidate existing evidence.
		if domain.CandidateSampleFresh(h, clock(), ttl) {
			ready++
			withinLimit = withinLimit || limitMS <= 0 || *h.LatencyMS <= limitMS
		}
		// The current pair is sufficient if either path meets the strictest
		// matching port limit. Otherwise verify lower ranks without racing.
		if ready >= 2 && withinLimit || p.ScanRank == 0 {
			break
		}
	}
	return ready, attempts, retryAt
}
