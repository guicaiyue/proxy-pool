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
func SelectNodeChainCandidate(candidates []ChainCandidate, health PathHealthIndex, routes []NodeRoute, nodeHealth HealthIndex, landing NodeKey, current NodeChainSelection, now time.Time, toleranceMS int) (ChainCandidate, bool) {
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
		score, measured := autoChainScore(h, ok)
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
