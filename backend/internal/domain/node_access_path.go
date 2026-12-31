package domain

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// NodeAccessPath is one materialized path to a landing. Its identity is the
// pair (LandingNodeKey, Tag) where Tag is the content tag PathTerminalTag(Hops):
// "n:<L>" for direct [L], or "p:<R>/<L>" for [R, L].
type NodeAccessPath struct {
	LandingNodeKey NodeKey `json:"landing_node_key"`
	// RelayNodeKey is "" for the direct [L] path, otherwise Hops[0].
	RelayNodeKey NodeKey              `json:"relay_node_key"`
	Hops         []NodeKey            `json:"hops"`
	Tag          string               `json:"tag"`
	Active       bool                 `json:"active"`
	CreatedAt    time.Time            `json:"created_at"`
	UpdatedAt    time.Time            `json:"updated_at"`
	Health       NodeAccessPathHealth `json:"health"`
}

// NodeAccessPathSample is one end-to-end probe sample of a materialized path.
type NodeAccessPathSample struct {
	At        time.Time `json:"at"`
	LatencyMS int64     `json:"latency_ms"`
	OK        bool      `json:"ok"`
}

// NodeAccessPathHealth is the rolling health/latency snapshot of one path,
// keyed by (landing_node_key, tag) in storage. RecentSamples is the P95/score
// input and must always be preserved.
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

// NodeAccessCandidateScore exposes the shared path scoring rule for path probe
// planning (lower is better; measured paths win ties).
func NodeAccessCandidateScore(h NodeAccessPathHealth, ok bool) (float64, bool) {
	return nodeAccessCandidateScore(h, ok)
}

func nodeAccessCandidateScore(h NodeAccessPathHealth, ok bool) (float64, bool) {
	measured := ok && (h.SampleCount > 0 || len(h.RecentSamples) > 0 || h.State == HealthHealthy || h.State == HealthDegraded ||
		h.EWMAms > 0 || h.P95ms > 0 || h.LatencyMS != nil)
	base := h.EWMAms
	if len(h.RecentSamples) > 0 {
		if nodeAccessRecentSuccessCount(h.RecentSamples) >= candidateP95MinSamples && h.P95ms > 0 {
			base = h.P95ms
		}
	} else if h.SampleCount >= candidateP95MinSamples && h.P95ms > 0 {
		base = h.P95ms
	}
	if base <= 0 && h.LatencyMS != nil {
		base = float64(*h.LatencyMS)
	}
	if base < 0 {
		base = 0
	}
	penalty := 0.0
	total := h.SuccessCount + h.FailureCount
	if total > 0 {
		penalty += float64(h.FailureCount) / float64(total) * candidateFailurePenaltyMS
	}
	if h.ConsecutiveFailures > 0 {
		penalty += float64(h.ConsecutiveFailures) * candidateConsecutiveFailurePenaltyMS
	}
	if h.Stale {
		penalty += candidateStalePenaltyMS
	}
	if !measured {
		return candidateUnmeasuredPenaltyMS + base + penalty, false
	}
	return base + penalty, true
}

func nodeAccessRecentSuccessCount(samples []NodeAccessPathSample) int {
	n := 0
	for _, s := range samples {
		if s.OK {
			n++
		}
	}
	return n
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
	// Max 2 hops: pairwise distinctness check avoids heap map allocation on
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
	if len(hops) == 2 {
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

const (
	candidateP95MinSamples               = 5
	candidateFailurePenaltyMS            = 1000.0
	candidateConsecutiveFailurePenaltyMS = 250.0
	candidateStalePenaltyMS              = 500.0
	candidateUnmeasuredPenaltyMS         = 1e9
)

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

// CandidateRecentSuccessCount counts successful samples in a sample window.
func CandidateRecentSuccessCount(samples []NodeAccessPathSample) int {
	n := 0
	for _, s := range samples {
		if s.OK {
			n++
		}
	}
	return n
}

// CandidateP95MS computes the nearest-rank p95 latency over the successful
// samples (for n successes the ceil(0.95*n)-th smallest latency). Fewer than
// candidateP95MinSamples successes return 0 so scoring falls back to EWMA.
func CandidateP95MS(samples []NodeAccessPathSample) float64 {
	latencies := make([]int64, 0, len(samples))
	for _, s := range samples {
		if s.OK {
			latencies = append(latencies, s.LatencyMS)
		}
	}
	if len(latencies) < candidateP95MinSamples {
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

// NodeAccessCandidateUsable reports whether one candidate path may carry
// traffic to its fixed landing node for transparent node-access routing.
// Unlike an explicit landing, a landing whose direct node probe is down is
// still reachable when the candidate carries a fresh end-to-end sample of its
// own (that sample is the independent evidence that recovers the landing).
// Transit hops still require node health usable; the landing only requires the
// node to exist and not be disabled. A path measured down is never usable.
func NodeAccessCandidateUsable(hops []NodeKey, landing NodeKey, h NodeAccessPathHealth, hasHealth bool, routes []NodeRoute, nodeHealth HealthIndex, now time.Time, staleAfter time.Duration) bool {
	return NodeAccessCandidateUsableLookup(hops, landing, h, hasHealth, linearNodeRouteLookup(routes), nodeHealth, now, staleAfter)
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

// NodeAccessCandidateUsableLookup is NodeAccessCandidateUsable with route
// lookups supplied by lookup instead of scanning a route slice.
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
	if hasHealth && h.State == HealthDown {
		return false
	}
	if nodeFixedHealthUsable(landing, nodeHealth) {
		return true
	}
	// Direct health is down: only an independent, fresh end-to-end success
	// sample proves the landing reachable. Failure-only and expired samples
	// are not evidence of reachability.
	return hasHealth && CandidateSampleFresh(h, now, staleAfter)
}

// nodeAccessHopUsableLookup is nodeAccessHopUsable with route lookup supplied by
// lookup; unknown node health still counts as usable.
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

// CandidateSampleFresh reports whether h is a recent, successful end-to-end
// sample: the last probe succeeded (healthy state), it counts a success, it
// carries a positive latency measure, it was not flagged stale, and its
// CheckedAt is within maxAge of now. Failure-only samples (even with a fresh
// CheckedAt and an old EWMA) and aged samples are not fresh evidence.
//
// This is the single validity rule shared by down-landing recovery, routing
// selection scoring, dwell/cooldown checks and the node-detail gain comparison;
// stale historical smoothing values remain available for statistics only.
func CandidateSampleFresh(h NodeAccessPathHealth, now time.Time, maxAge time.Duration) bool {
	_, ok := CandidateSampleLatency(h, now, maxAge)
	return ok
}

// CandidateSampleLatency returns the end-to-end latency of a recent successful
// sample: EWMA when positive, otherwise the last successful latency. ok=false
// when the sample is not fresh (see CandidateSampleFresh) or has no positive
// latency measure.
func CandidateSampleLatency(h NodeAccessPathHealth, now time.Time, maxAge time.Duration) (float64, bool) {
	if h.State != HealthHealthy || h.SuccessCount <= 0 || h.Stale || h.CheckedAt == nil {
		return 0, false
	}
	if CandidateSampleExpired(h, now, maxAge) {
		return 0, false
	}
	if h.EWMAms > 0 {
		return h.EWMAms, true
	}
	if h.LatencyMS != nil && *h.LatencyMS > 0 {
		return float64(*h.LatencyMS), true
	}
	return 0, false
}

// candidateScoreHealth maps one candidate's stored health to the health the
// shared scoring rule should see. Explicitly stale or aged samples are not
// trusted as measured evidence (they keep only their historical smoothing
// value as an unmeasured tie-breaker), while recent failed probes stay
// measured and keep the existing failure penalties.
func candidateScoreHealth(h NodeAccessPathHealth, ok bool, now time.Time, maxAge time.Duration) (NodeAccessPathHealth, bool) {
	if !ok {
		return h, false
	}
	if h.Stale || CandidateSampleExpired(h, now, maxAge) {
		h.Stale = true
		return h, false
	}
	return h, true
}

// nodeAccessHopUsable reports whether one transit hop node exists, is not
// disabled and is node-health usable. Unknown stays usable, matching routing.
func nodeAccessHopUsable(key NodeKey, routes []NodeRoute, health HealthIndex) bool {
	for _, r := range routes {
		if r.Key != key {
			continue
		}
		if r.Disabled {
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
	return false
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

// SelectNodeAccessCandidate selects the best usable candidate path for the
// transparent optimization of an ordinary landing node. It reuses the exact
// node-landing scoring, dwell (NodeAccessDwell) and tolerance rules, with two
// availability differences:
//   - the landing node only has to exist and not be disabled; a down direct
//     probe does not by itself exclude the landing,
//   - when the landing's direct health is down, a candidate is eligible only
//     with a fresh end-to-end success sample (see NodeAccessCandidateUsable).
//
// The selected path always ends at landing.
func SelectNodeAccessCandidate(candidates []NodeAccessPath, health PathHealthIndex, routes []NodeRoute, nodeHealth HealthIndex, landing NodeKey, current NodeAccessSelection, now time.Time, toleranceMS int, staleAfter time.Duration) (NodeAccessPath, bool) {
	return SelectNodeAccessCandidateLookup(candidates, health, linearNodeRouteLookup(routes), nodeHealth, landing, current, now, toleranceMS, staleAfter)
}

// SelectNodeAccessCandidateLookup is SelectNodeAccessCandidate with route
// lookups supplied by lookup instead of scanning a route slice.
func SelectNodeAccessCandidateLookup(candidates []NodeAccessPath, health PathHealthIndex, lookup NodeRouteLookup, nodeHealth HealthIndex, landing NodeKey, current NodeAccessSelection, now time.Time, toleranceMS int, staleAfter time.Duration) (NodeAccessPath, bool) {
	if toleranceMS < 0 {
		toleranceMS = 0
	}
	landingRoute, routeOK := lookup(landing)
	if strings.TrimSpace(string(landing)) == "" || !routeOK || landingRoute.Disabled {
		return NodeAccessPath{}, false
	}
	var (
		best         NodeAccessPath
		bestScore    float64
		bestMeasured bool
		haveBest     bool
		cur          NodeAccessPath
		curScore     float64
		haveCur      bool
	)
	for _, cand := range candidates {
		h, ok := health[cand.Tag]
		if !NodeAccessCandidateUsableLookup(cand.Hops, landing, h, ok, lookup, nodeHealth, now, staleAfter) {
			continue
		}
		if current.Tag != "" && cand.Tag == current.Tag {
			cur = cand
		}
		scoreHealth, scoreOK := candidateScoreHealth(h, ok, now, staleAfter)
		score, measured := nodeAccessCandidateScore(scoreHealth, scoreOK)
		if !haveBest || score < bestScore || (score == bestScore && (measured && !bestMeasured || measured == bestMeasured && cand.Tag < best.Tag)) {
			best = cand
			bestScore = score
			bestMeasured = measured
			haveBest = true
		}
		if current.Tag != "" && cand.Tag == current.Tag {
			curScore = score
			haveCur = true
		}
	}
	if !haveBest {
		return NodeAccessPath{}, false
	}
	chosen := best
	if haveCur {
		dwellActive := !current.Since.IsZero() && now.Before(current.Since.Add(NodeAccessDwell))
		if dwellActive || bestScore+float64(toleranceMS) >= curScore {
			chosen = cur
		}
	}
	if h, ok := health[chosen.Tag]; ok {
		chosen.Health = h
	}
	return chosen, true
}
