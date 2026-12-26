package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Node-chain selection timing constants. They are shared defaults for the
// runtime and read views; v1 intentionally exposes no settings keys for them.
const (
	// NodeChainDwell is the minimum time the current node-chain path is kept
	// before a better candidate may replace it.
	NodeChainDwell = 120 * time.Second
	// NodeChainSwitchCooldown is the minimum interval between non-forced
	// switches. It is advisory for the runtime selection loop.
	NodeChainSwitchCooldown = 60 * time.Second
)

// NodeChainSelection is the runtime state of a node chain's current path.
// PathKey identifies the selected candidate path; Since is when it became
// selected (zero before the first selection).
type NodeChainSelection struct {
	PathKey string    `json:"path_key"`
	Since   time.Time `json:"since"`
}

// ValidateNodeChainHops checks a node-chain candidate path: 1..4 distinct
// nodes, the last hop is exactly landing, and the transit prefix never
// contains landing.
func ValidateNodeChainHops(hops []NodeKey, landing NodeKey) error {
	if strings.TrimSpace(string(landing)) == "" {
		return fmt.Errorf("%w: landing_node_key is required for node chains", ErrInvalid)
	}
	if err := ValidateChainHops(hops); err != nil {
		return err
	}
	if hops[len(hops)-1] != landing {
		return fmt.Errorf("%w: node-chain candidate last hop %q must equal landing node %q", ErrInvalid, hops[len(hops)-1], landing)
	}
	for i := 0; i < len(hops)-1; i++ {
		if hops[i] == landing {
			return fmt.Errorf("%w: node-chain candidate prefix must not contain landing node %q", ErrInvalid, landing)
		}
	}
	return nil
}

// ValidateNodeChainCandidate validates one persisted candidate of a node
// chain.
func ValidateNodeChainCandidate(chainID int64, landing NodeKey, hops []NodeKey) error {
	if chainID <= 0 {
		return fmt.Errorf("%w: node-chain candidate requires a valid chain_id", ErrInvalid)
	}
	return ValidateNodeChainHops(hops, landing)
}

// NodeChainPathKey returns the stable namespaced path key of a node-chain
// candidate: SHA-256 hex of "nodev1\0" + chainID + "\0" + landing + "\0" plus
// each hop followed by NUL. The namespace keeps node-chain health separate
// from auto-chain path keys when flat PathHealthIndex values are merged.
func NodeChainPathKey(chainID int64, landing NodeKey, hops []NodeKey) string {
	h := sha256.New()
	_, _ = h.Write([]byte("nodev1\x00"))
	_, _ = h.Write([]byte(strconv.FormatInt(chainID, 10)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(landing))
	_, _ = h.Write([]byte{0})
	for _, hop := range hops {
		_, _ = h.Write([]byte(hop))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// SelectNodeChainCandidate selects the best usable candidate path for a node
// chain while keeping the landing node fixed. The landing node must exist, be
// enabled, and be node-health Usable; every candidate must end at landing,
// not repeat landing in its prefix, and have all hops usable. Candidate health
// is scored with the same rules as auto chains (p95 when enough samples exist,
// otherwise EWMA, plus failure/stale penalties). If the current path is still
// usable and either its dwell has not elapsed or the best score plus tolerance
// does not beat it, the current path is kept. Negative tolerance is treated
// as zero.
func SelectNodeChainCandidate(candidates []ChainCandidate, health PathHealthIndex, routes []NodeRoute, nodeHealth HealthIndex, landing NodeKey, current NodeChainSelection, now time.Time, toleranceMS int, staleAfter time.Duration) (ChainCandidate, bool) {
	if toleranceMS < 0 {
		toleranceMS = 0
	}
	if !nodeChainLandingUsable(landing, routes, nodeHealth) {
		return ChainCandidate{}, false
	}
	var (
		best         ChainCandidate
		bestScore    float64
		bestMeasured bool
		haveBest     bool
		cur          ChainCandidate
		curScore     float64
		haveCur      bool
	)
	for _, cand := range candidates {
		if !nodeChainCandidateUsable(cand.Hops, landing, routes, nodeHealth) {
			continue
		}
		if current.PathKey != "" && cand.PathKey == current.PathKey {
			cur = cand
		}
		h, ok := health[cand.PathKey]
		if ok && h.State == HealthDown {
			continue
		}
		scoreHealth, scoreOK := candidateScoreHealth(h, ok, now, staleAfter)
		score, measured := autoChainScore(scoreHealth, scoreOK)
		if !haveBest || score < bestScore || (score == bestScore && measured && !bestMeasured) {
			best = cand
			bestScore = score
			bestMeasured = measured
			haveBest = true
		}
		if current.PathKey != "" && cand.PathKey == current.PathKey {
			curScore = score
			haveCur = true
		}
	}
	if !haveBest {
		return ChainCandidate{}, false
	}
	chosen := best
	if haveCur {
		dwellActive := !current.Since.IsZero() && now.Before(current.Since.Add(NodeChainDwell))
		if dwellActive || bestScore+float64(toleranceMS) >= curScore {
			chosen = cur
		}
	}
	if h, ok := health[chosen.PathKey]; ok {
		chosen.Health = h
	}
	return chosen, true
}

func nodeChainLandingUsable(landing NodeKey, routes []NodeRoute, health HealthIndex) bool {
	if strings.TrimSpace(string(landing)) == "" {
		return false
	}
	for _, r := range routes {
		if r.Key != landing {
			continue
		}
		if r.Disabled {
			return false
		}
		st := HealthUnknown
		if health != nil {
			if h, ok := health[landing]; ok && h.State != "" {
				st = h.State
			}
		}
		return st.Usable()
	}
	return false
}

func nodeChainCandidateUsable(hops []NodeKey, landing NodeKey, routes []NodeRoute, health HealthIndex) bool {
	if ValidateNodeChainHops(hops, landing) != nil {
		return false
	}
	return autoChainHopsUsable(hops, routes, health)
}

// NodeChainCandidateScore exposes the shared auto-chain scoring rule for
// node-chain candidate selection (lower is better; measured candidates win
// ties). It is the same score used by SelectNodeChainCandidate.
func NodeChainCandidateScore(h ChainCandidateHealth, ok bool) (float64, bool) {
	return autoChainScore(h, ok)
}

// NodeAccessCandidateUsable reports whether one candidate path may carry
// traffic to its fixed landing node for transparent node-access routing.
// Unlike an explicit node chain, a landing whose direct node probe is down is
// still reachable when the candidate carries a fresh end-to-end sample of its
// own (that sample is the independent evidence that recovers the landing).
// Transit hops still require node health usable; the landing only requires the
// node to exist and not be disabled. A path measured down is never usable.
func NodeAccessCandidateUsable(hops []NodeKey, landing NodeKey, h ChainCandidateHealth, hasHealth bool, routes []NodeRoute, nodeHealth HealthIndex, now time.Time, staleAfter time.Duration) bool {
	if ValidateNodeChainHops(hops, landing) != nil {
		return false
	}
	var landingRoute *NodeRoute
	for i := range routes {
		if routes[i].Key == landing {
			landingRoute = &routes[i]
			break
		}
	}
	if landingRoute == nil || landingRoute.Disabled {
		return false
	}
	for i := 0; i < len(hops)-1; i++ {
		if !nodeChainHopUsable(hops[i], routes, nodeHealth) {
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

// CandidateSampleExpired reports whether the sample's last probe is older than
// maxAge. A nil CheckedAt (never probed) is not "expired"; callers still need a
// successful sample to treat it as evidence. maxAge<=0 disables the age check.
func CandidateSampleExpired(h ChainCandidateHealth, now time.Time, maxAge time.Duration) bool {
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
func CandidateSampleFresh(h ChainCandidateHealth, now time.Time, maxAge time.Duration) bool {
	_, ok := CandidateSampleLatency(h, now, maxAge)
	return ok
}

// CandidateSampleLatency returns the end-to-end latency of a recent successful
// sample: EWMA when positive, otherwise the last successful latency. ok=false
// when the sample is not fresh (see CandidateSampleFresh) or has no positive
// latency measure.
func CandidateSampleLatency(h ChainCandidateHealth, now time.Time, maxAge time.Duration) (float64, bool) {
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
func candidateScoreHealth(h ChainCandidateHealth, ok bool, now time.Time, maxAge time.Duration) (ChainCandidateHealth, bool) {
	if !ok {
		return h, false
	}
	if h.Stale || CandidateSampleExpired(h, now, maxAge) {
		h.Stale = true
		return h, false
	}
	return h, true
}

// nodeChainHopUsable reports whether one transit hop node exists, is not
// disabled and is node-health usable. Unknown stays usable, matching routing.
func nodeChainHopUsable(key NodeKey, routes []NodeRoute, health HealthIndex) bool {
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
// node-chain scoring, dwell (NodeChainDwell) and tolerance rules, with two
// availability differences:
//   - the landing node only has to exist and not be disabled; a down direct
//     probe does not by itself exclude the landing,
//   - when the landing's direct health is down, a candidate is eligible only
//     with a fresh end-to-end success sample (see NodeAccessCandidateUsable).
//
// The selected path always ends at landing.
func SelectNodeAccessCandidate(candidates []ChainCandidate, health PathHealthIndex, routes []NodeRoute, nodeHealth HealthIndex, landing NodeKey, current NodeChainSelection, now time.Time, toleranceMS int, staleAfter time.Duration) (ChainCandidate, bool) {
	if toleranceMS < 0 {
		toleranceMS = 0
	}
	var landingRoute *NodeRoute
	for i := range routes {
		if routes[i].Key == landing {
			landingRoute = &routes[i]
			break
		}
	}
	if strings.TrimSpace(string(landing)) == "" || landingRoute == nil || landingRoute.Disabled {
		return ChainCandidate{}, false
	}
	var (
		best         ChainCandidate
		bestScore    float64
		bestMeasured bool
		haveBest     bool
		cur          ChainCandidate
		curScore     float64
		haveCur      bool
	)
	for _, cand := range candidates {
		h, ok := health[cand.PathKey]
		if !NodeAccessCandidateUsable(cand.Hops, landing, h, ok, routes, nodeHealth, now, staleAfter) {
			continue
		}
		if current.PathKey != "" && cand.PathKey == current.PathKey {
			cur = cand
		}
		scoreHealth, scoreOK := candidateScoreHealth(h, ok, now, staleAfter)
		score, measured := autoChainScore(scoreHealth, scoreOK)
		if !haveBest || score < bestScore || (score == bestScore && measured && !bestMeasured) {
			best = cand
			bestScore = score
			bestMeasured = measured
			haveBest = true
		}
		if current.PathKey != "" && cand.PathKey == current.PathKey {
			curScore = score
			haveCur = true
		}
	}
	if !haveBest {
		return ChainCandidate{}, false
	}
	chosen := best
	if haveCur {
		dwellActive := !current.Since.IsZero() && now.Before(current.Since.Add(NodeChainDwell))
		if dwellActive || bestScore+float64(toleranceMS) >= curScore {
			chosen = cur
		}
	}
	if h, ok := health[chosen.PathKey]; ok {
		chosen.Health = h
	}
	return chosen, true
}
