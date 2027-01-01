package domain

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// NodeAccessPath is one materialized path to a landing. Its identity is the
// pair (LandingNodeKey, Tag) where Tag is the content tag PathTerminalTag(Hops):
// "n:<L>" for direct [L], or "p:<hops...>" (e.g. p:<R>/<L>, p:<R1>/<R2>/<L>) for transit chains.
type NodeAccessPath struct {
	LandingNodeKey NodeKey `json:"landing_node_key"`
	// RelayNodeKey is "" for the direct [L] path, otherwise the first transit hop Hops[0].
	RelayNodeKey NodeKey   `json:"relay_node_key"`
	Hops         []NodeKey `json:"hops"`
	Tag          string    `json:"tag"`
	// ScanRank is the full-pool order (1..4); zero permits only direct access.
	ScanRank  int                  `json:"scan_rank"`
	Active    bool                 `json:"active"`
	CreatedAt time.Time            `json:"created_at"`
	UpdatedAt time.Time            `json:"updated_at"`
	Health    NodeAccessPathHealth `json:"health"`
}

// NodeAccessPathSample is one end-to-end probe sample of a materialized path.
type NodeAccessPathSample struct {
	At        time.Time `json:"at"`
	LatencyMS int64     `json:"latency_ms"`
	OK        bool      `json:"ok"`
}

// NodeAccessPathHealth is the rolling health/latency snapshot of one path,
// keyed by (landing_node_key, tag) in storage. RecentSamples supports statistics.
type NodeAccessPathHealth struct {
	State               HealthState            `json:"state"`
	LatencyMS           *int64                 `json:"latency_ms"`
	EWMAms              float64                `json:"ewma_ms"`
	P95ms               float64                `json:"p95_ms"`
	JitterMS            float64                `json:"jitter_ms"`
	SuccessCount        int                    `json:"success_count"`
	FailureCount        int                    `json:"failure_count"`
	ConsecutiveFailures int                    `json:"consecutive_failures"`
	SampleCount         int                    `json:"sample_count"`
	LastError           string                 `json:"last_error"`
	CheckedAt           *time.Time             `json:"checked_at"`
	Stale               bool                   `json:"stale"`
	Source              string                 `json:"source"`
	CooldownUntil       *time.Time             `json:"cooldown_until"`
	UpdatedAt           time.Time              `json:"updated_at"`
	RecentSamples       []NodeAccessPathSample `json:"recent_samples"`
}

// NodeAccessPathSampleWindow is the maximum number of recent probe samples
// retained per path.
const NodeAccessPathSampleWindow = 20

// TrimNodeAccessPathSamples returns at most the most recent
// NodeAccessPathSampleWindow samples in their original chronological order.
func TrimNodeAccessPathSamples(samples []NodeAccessPathSample) []NodeAccessPathSample {
	if len(samples) <= NodeAccessPathSampleWindow {
		return append([]NodeAccessPathSample(nil), samples...)
	}
	return append([]NodeAccessPathSample(nil), samples[len(samples)-NodeAccessPathSampleWindow:]...)
}

// AppendNodeAccessPathSample appends one sample and keeps the recent window.
func AppendNodeAccessPathSample(samples []NodeAccessPathSample, sample NodeAccessPathSample) []NodeAccessPathSample {
	out := make([]NodeAccessPathSample, 0, len(samples)+1)
	out = append(out, samples...)
	out = append(out, sample)
	return TrimNodeAccessPathSamples(out)
}

// ValidateNodeAccessHops checks a persisted path's hops: 1..NodeAccessMaxHops
// distinct non-empty node keys without '/', the last hop is exactly landing,
// and the transit prefix never contains landing.
func ValidateNodeAccessHops(hops []NodeKey, landing NodeKey) error {
	if strings.TrimSpace(string(landing)) == "" || strings.Contains(string(landing), "/") {
		return fmt.Errorf("%w: invalid landing_node_key %q", ErrInvalid, landing)
	}
	if len(hops) == 0 {
		return fmt.Errorf("%w: node access path requires at least one hop", ErrInvalid)
	}
	if len(hops) > NodeAccessMaxHops {
		return fmt.Errorf("%w: node access path supports at most %d hops", ErrInvalid, NodeAccessMaxHops)
	}
	// Pairwise distinctness check avoids heap map allocation on
	// the routing hot path. Non-empty hops without "/" also guarantee a
	// non-empty PathTerminalTag, so no string building is needed here.
	for i, h := range hops {
		if strings.TrimSpace(string(h)) == "" || strings.Contains(string(h), "/") {
			return fmt.Errorf("%w: invalid node access path hop %q", ErrInvalid, h)
		}
		for j := 0; j < i; j++ {
			if hops[j] == h {
				return fmt.Errorf("%w: duplicate node access path hop %q", ErrInvalid, h)
			}
		}
	}
	if hops[len(hops)-1] != landing {
		return fmt.Errorf("%w: node access path last hop %q must equal landing node %q", ErrInvalid, hops[len(hops)-1], landing)
	}
	return nil
}

// ValidateNodeAccessPath validates a persisted NodeAccessPath's landing,
// relay_node_key, tag and hops consistency.
func ValidateNodeAccessPath(landing NodeKey, relay NodeKey, tag string, hops []NodeKey) error {
	if err := ValidateNodeAccessHops(hops, landing); err != nil {
		return err
	}
	wantRelay := NodeKey("")
	if len(hops) > 1 {
		wantRelay = hops[0]
	}
	if relay != wantRelay {
		return fmt.Errorf("%w: relay_node_key %q does not match hops %v", ErrInvalid, relay, hops)
	}
	wantTag := PathTerminalTag(hops)
	if tag == "" || tag != wantTag {
		return fmt.Errorf("%w: tag %q does not match hops terminal tag %q", ErrInvalid, tag, wantTag)
	}
	return nil
}

// PathHealthIndex maps a path's content tag ("n:<L>" or "p:<R>/<L>") to its
// current health snapshot. Keys are never legacy path_key hashes.
type PathHealthIndex map[string]NodeAccessPathHealth

// NodeOutboundTag returns the node outbound tag for a node key: n:<key>.
func NodeOutboundTag(key NodeKey) string {
	return "n:" + string(key)
}

// PathHopTag returns the outbound tag for hop i of a path, derived solely from
// the node sequence up to hop i: hop 0 reuses the shared node outbound
// n:<hops[0]> and hops i>=1 use p:<hops[0]>/.../<hops[i]>. It returns "" when
// hops is empty, i is out of range, or any participating node key is empty or
// contains "/".
func PathHopTag(hops []NodeKey, i int) string {
	if len(hops) == 0 || i < 0 || i >= len(hops) {
		return ""
	}
	parts := make([]string, i+1)
	for j := 0; j <= i; j++ {
		k := string(hops[j])
		if k == "" || strings.Contains(k, "/") {
			return ""
		}
		parts[j] = k
	}
	if i == 0 {
		return NodeOutboundTag(hops[0])
	}
	return "p:" + strings.Join(parts, "/")
}

// PathTerminalTag returns the terminal outbound tag of a path:
// n:<landing> for a direct [L] path, or p:<hops[0]>/.../<last> for multi-hop
// paths. Empty hops or invalid node keys return "".
func PathTerminalTag(hops []NodeKey) string {
	if len(hops) == 0 {
		return ""
	}
	return PathHopTag(hops, len(hops)-1)
}

// CandidateP95MS computes the nearest-rank p95 latency over the successful
// samples (for n successes the ceil(0.95*n)-th smallest latency). Fewer than
// five successes return 0.
func CandidateP95MS(samples []NodeAccessPathSample) float64 {
	latencies := make([]int64, 0, len(samples))
	for _, s := range samples {
		if s.OK {
			latencies = append(latencies, s.LatencyMS)
		}
	}
	if len(latencies) < 5 {
		return 0
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	rank := (95*len(latencies) + 99) / 100
	if rank < 1 {
		rank = 1
	}
	if rank > len(latencies) {
		rank = len(latencies)
	}
	return float64(latencies[rank-1])
}

// NodeRouteLookup resolves a node route by key, returning false when the node
// is absent from the policy snapshot.
type NodeRouteLookup func(NodeKey) (NodeRoute, bool)

// linearNodeRouteLookup adapts a route slice to NodeRouteLookup, returning the
// first route with a matching key just like the historical linear scans.
func linearNodeRouteLookup(routes []NodeRoute) NodeRouteLookup {
	return func(key NodeKey) (NodeRoute, bool) {
		for _, r := range routes {
			if r.Key == key {
				return r, true
			}
		}
		return NodeRoute{}, false
	}
}

// NodeAccessCandidateUsableLookup reports whether a candidate path can carry
// traffic to its landing. A fresh end-to-end sample can establish reachability
// despite a down direct node probe, but the landing must exist and be enabled,
// and transit hops must be usable. A path measured down is never usable.
func NodeAccessCandidateUsableLookup(hops []NodeKey, landing NodeKey, h NodeAccessPathHealth, hasHealth bool, lookup NodeRouteLookup, nodeHealth HealthIndex, now time.Time, staleAfter time.Duration) bool {
	if ValidateNodeAccessHops(hops, landing) != nil {
		return false
	}
	landingRoute, ok := lookup(landing)
	if !ok || landingRoute.Disabled {
		return false
	}
	for i := 0; i < len(hops)-1; i++ {
		if !nodeAccessHopUsableLookup(hops[i], lookup, nodeHealth) {
			return false
		}
	}
	if hasHealth && CandidateSampleFresh(h, now, staleAfter) {
		return true
	}
	if len(hops) > 1 || hasHealth && (h.State == HealthDown || h.State == HealthDegraded) {
		return false
	}
	return nodeFixedHealthUsable(landing, nodeHealth)
}

// nodeAccessHopUsableLookup checks a transit hop; unknown node health is usable.
func nodeAccessHopUsableLookup(key NodeKey, lookup NodeRouteLookup, health HealthIndex) bool {
	r, ok := lookup(key)
	if !ok || r.Disabled {
		return false
	}
	st := HealthUnknown
	if health != nil {
		if h, ok := health[key]; ok && h.State != "" {
			st = h.State
		}
	}
	return st.Usable()
}

// CandidateSampleExpired reports whether the sample's last probe is older than
// maxAge. A nil CheckedAt (never probed) is not "expired"; callers still need a
// successful sample to treat it as evidence. maxAge<=0 disables the age check.
func CandidateSampleExpired(h NodeAccessPathHealth, now time.Time, maxAge time.Duration) bool {
	if maxAge <= 0 || h.CheckedAt == nil {
		return false
	}
	return now.Sub(*h.CheckedAt) > maxAge
}

// CandidateSampleFresh reports whether the latest probe is a valid successful
// end-to-end measurement. Historical statistics are not routing evidence.
func CandidateSampleFresh(h NodeAccessPathHealth, now time.Time, maxAge time.Duration) bool {
	_, ok := candidateSampleLatencyMS(h, now, maxAge)
	return ok
}

// RelayScanSource identifies samples produced by a full-pool comparison.
const RelayScanSource = "relay_scan"

// CandidateSampleLatency returns the latest successful measurement, not EWMA.
func CandidateSampleLatency(h NodeAccessPathHealth, now time.Time, maxAge time.Duration) (float64, bool) {
	ms, ok := candidateSampleLatencyMS(h, now, maxAge)
	return float64(ms), ok
}

func candidateSampleLatencyMS(h NodeAccessPathHealth, now time.Time, maxAge time.Duration) (int64, bool) {
	// maxAge <= 0 means samples never expire by age (scan-only continuous
	// refresh); explicit Stale flags and degraded/down state still apply.
	if h.State != HealthHealthy || h.SuccessCount <= 0 || h.Stale || h.CheckedAt == nil || now.Sub(*h.CheckedAt) < -time.Minute || CandidateSampleExpired(h, now, maxAge) {
		return 0, false
	}
	if h.LatencyMS != nil && *h.LatencyMS > 0 {
		return *h.LatencyMS, true
	}
	return 0, false
}

// nodeFixedHealthUsable reports whether the landing node's own health allows
// selection. A missing route is not usable.
func nodeFixedHealthUsable(landing NodeKey, health HealthIndex) bool {
	st := HealthUnknown
	if health != nil {
		if h, ok := health[landing]; ok && h.State != "" {
			st = h.State
		}
	}
	return st.Usable()
}

// NodeAccessLatencyLimit is the strictest limit among enabled ports whose
// durable filters match the landing. Keepalive and routing must agree about
// when the current path needs a verified replacement.
func NodeAccessLatencyLimit(entries []Entry, route NodeRoute, tier NodeTier) int64 {
	var limit int64
	for _, entry := range entries {
		ms := entry.Filter.MaxLatencyMS
		if !entry.Enabled || ms == nil || *ms <= 0 || limit != 0 && *ms >= limit {
			continue
		}
		if entry.Filter.MatchesDurable(route, tier) {
			limit = *ms
		}
	}
	return limit
}

// SelectNodeAccessCandidate keeps the current usable path unless it exceeds
// limitMS and a verified replacement meets the limit. If the current path fails,
// the best usable backup still serves less restrictive ports even when none can
// meet the strictest limit. Rank zero is only eligible for direct
// access; it never admits an unranked relay, even with a keepalive sample.
func SelectNodeAccessCandidate(candidates []NodeAccessPath, health PathHealthIndex, routes []NodeRoute, nodeHealth HealthIndex, landing NodeKey, current NodeAccessSelection, now time.Time, limitMS int64, staleAfter time.Duration) (NodeAccessPath, bool) {
	return SelectNodeAccessCandidateLookup(candidates, health, linearNodeRouteLookup(routes), nodeHealth, landing, current, now, limitMS, staleAfter)
}

// SelectNodeAccessCandidateLookup is SelectNodeAccessCandidate with indexed route lookups.
func SelectNodeAccessCandidateLookup(candidates []NodeAccessPath, health PathHealthIndex, lookup NodeRouteLookup, nodeHealth HealthIndex, landing NodeKey, current NodeAccessSelection, now time.Time, limitMS int64, staleAfter time.Duration) (NodeAccessPath, bool) {
	var usable, qualified, kept NodeAccessPath
	for _, cand := range candidates {
		direct := len(cand.Hops) == 1
		if !cand.Active || cand.Tag == "" || cand.ScanRank < 0 || cand.ScanRank > NodeAccessCandidateLimit || cand.ScanRank == 0 && !direct {
			continue
		}
		h, hasHealth := health[cand.Tag]
		if !hasHealth {
			h = cand.Health
			hasHealth = h.State != "" || h.CheckedAt != nil
		}
		if !NodeAccessCandidateUsableLookup(cand.Hops, landing, h, hasHealth, lookup, nodeHealth, now, staleAfter) {
			continue
		}
		latency, measured := candidateSampleLatencyMS(h, now, staleAfter)
		// Unranked direct access may bootstrap before its first path probe.
		// Ranked paths and replacements always need current end-to-end proof.
		if cand.ScanRank != 0 && !measured {
			continue
		}
		cand.Health = h
		meetsLimit := limitMS <= 0 || measured && latency <= limitMS
		if cand.Tag == current.Tag {
			if meetsLimit {
				return cand, true
			}
			kept = cand
		}
		if (current.Tag == "" || measured) && pathRanksBefore(cand, usable) {
			usable = cand
		}
		if meetsLimit && (current.Tag == "" || measured) && pathRanksBefore(cand, qualified) {
			qualified = cand
		}
	}
	if qualified.Tag != "" {
		return qualified, true
	}
	if kept.Tag != "" {
		return kept, true
	}
	return usable, usable.Tag != ""
}

func pathRanksBefore(a, b NodeAccessPath) bool {
	if b.Tag == "" {
		return true
	}
	if a.ScanRank == b.ScanRank {
		return a.Tag < b.Tag
	}
	return a.ScanRank != 0 && (b.ScanRank == 0 || a.ScanRank < b.ScanRank)
}
