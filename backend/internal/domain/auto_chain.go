package domain

import (
	"sort"
	"strconv"
	"time"
)

// ChainCandidate is one candidate path of an auto chain.
type ChainCandidate struct {
	ID      int64                `json:"id"`
	ChainID int64                `json:"chain_id"`
	Slot    int                  `json:"slot"`
	Hops    []NodeKey            `json:"hops"`
	PathKey string               `json:"path_key"`
	Active  bool                 `json:"active"`
	Health  ChainCandidateHealth `json:"health"`
}

// ChainCandidateSample is one end-to-end probe sample of a candidate path.
// Both successful and failed probes are kept in the recent sample window.
type ChainCandidateSample struct {
	At        time.Time `json:"at"`
	LatencyMS int64     `json:"latency_ms"`
	OK        bool      `json:"ok"`
}

// ChainCandidateHealth is the rolling health/latency snapshot of one candidate
// path. It is persisted separately from chain health so replacing candidates
// can keep measurements for the same (chain_id, path_key).
type ChainCandidateHealth struct {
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
	RecentSamples       []ChainCandidateSample `json:"recent_samples,omitempty"`
}

// PathHealthIndex maps candidate path_key to its current health snapshot.
type PathHealthIndex map[string]ChainCandidateHealth

// ChainCandidateSampleWindow is the maximum number of recent probe samples
// retained per candidate path.
const ChainCandidateSampleWindow = 20

// TrimChainCandidateSamples returns at most the most recent
// ChainCandidateSampleWindow samples in their original (chronological) order.
func TrimChainCandidateSamples(samples []ChainCandidateSample) []ChainCandidateSample {
	if len(samples) <= ChainCandidateSampleWindow {
		return append([]ChainCandidateSample(nil), samples...)
	}
	return append([]ChainCandidateSample(nil), samples[len(samples)-ChainCandidateSampleWindow:]...)
}

// AppendChainCandidateSample appends one sample and keeps the recent window.
func AppendChainCandidateSample(samples []ChainCandidateSample, sample ChainCandidateSample) []ChainCandidateSample {
	out := make([]ChainCandidateSample, 0, len(samples)+1)
	out = append(out, samples...)
	out = append(out, sample)
	return TrimChainCandidateSamples(out)
}

// CandidateRecentSuccessCount counts successful samples in a sample window.
func CandidateRecentSuccessCount(samples []ChainCandidateSample) int {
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
// autoChainP95MinSamples successes return 0 so scoring falls back to EWMA.
func CandidateP95MS(samples []ChainCandidateSample) float64 {
	latencies := make([]int64, 0, len(samples))
	for _, s := range samples {
		if s.OK {
			latencies = append(latencies, s.LatencyMS)
		}
	}
	if len(latencies) < autoChainP95MinSamples {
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

// AutoChainTag returns the outbound tag for hop i of candidate slot of an auto
// chain: ac:<chainID>:<slot>:<hop>.
func AutoChainTag(chainID int64, slot, hop int) string {
	return "ac:" + strconv.FormatInt(chainID, 10) + ":" + strconv.Itoa(slot) + ":" + strconv.Itoa(hop)
}

// AutoChainTerminalTag returns the terminal outbound tag of an auto-chain
// candidate. A zero-hop path has no terminal tag.
func AutoChainTerminalTag(chainID int64, slot, hops int) string {
	if hops <= 0 {
		return ""
	}
	return AutoChainTag(chainID, slot, hops-1)
}

const (
	autoChainP95MinSamples               = 5
	autoChainFailurePenaltyMS            = 1000.0
	autoChainConsecutiveFailurePenaltyMS = 250.0
	autoChainStalePenaltyMS              = 500.0
	autoChainUnmeasuredPenaltyMS         = 1e9
)

// PickAutoChainCandidate selects the best usable candidate path for an auto
// chain. Candidates whose hops are disabled, missing, or health-down are
// ignored. Candidate health is scored with p95 when enough samples exist,
// otherwise EWMA, plus failure/stale penalties; unmeasured candidates rank
// behind measured healthy candidates. If currentPathKey is still usable and
// bestScore+tolerance >= currentScore, the current path is kept to avoid
// flapping. Negative tolerance is treated as zero.
func PickAutoChainCandidate(candidates []ChainCandidate, health PathHealthIndex, nodeRoutes []NodeRoute, nodeHealth HealthIndex, currentPathKey string, toleranceMS int) (ChainCandidate, bool) {
	return PickAutoChainCandidateAt(candidates, health, nodeRoutes, nodeHealth, currentPathKey, toleranceMS, time.Time{}, 0)
}

// PickAutoChainCandidateAt is PickAutoChainCandidate with the caller's clock
// and the shared successful-sample freshness window (see candidateScoreHealth).
// Explicitly stale or aged samples are not trusted as measured evidence; the
// zero time / zero maxAge wrapper keeps the legacy behavior for callers/tests
// that do not have a clock.
func PickAutoChainCandidateAt(candidates []ChainCandidate, health PathHealthIndex, nodeRoutes []NodeRoute, nodeHealth HealthIndex, currentPathKey string, toleranceMS int, now time.Time, staleAfter time.Duration) (ChainCandidate, bool) {
	if toleranceMS < 0 {
		toleranceMS = 0
	}
	var (
		best         ChainCandidate
		bestScore    float64
		bestMeasured bool
		haveBest     bool
		current      ChainCandidate
		currentScore float64
		haveCurrent  bool
	)
	for _, cand := range candidates {
		if !autoChainHopsUsable(cand.Hops, nodeRoutes, nodeHealth) {
			continue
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
		if currentPathKey != "" && cand.PathKey == currentPathKey {
			current = cand
			currentScore = score
			haveCurrent = true
		}
	}
	if !haveBest {
		return ChainCandidate{}, false
	}
	chosen := best
	if haveCurrent && bestScore+float64(toleranceMS) >= currentScore {
		chosen = current
	}
	if h, ok := health[chosen.PathKey]; ok {
		chosen.Health = h
	}
	return chosen, true
}

func autoChainHopsUsable(hops []NodeKey, routes []NodeRoute, health HealthIndex) bool {
	if len(hops) == 0 {
		return false
	}
	for _, key := range hops {
		found := false
		for _, r := range routes {
			if r.Key != key {
				continue
			}
			found = true
			if r.Disabled {
				return false
			}
			st := HealthUnknown
			if health != nil {
				if h, ok := health[key]; ok && h.State != "" {
					st = h.State
				}
			}
			if !st.Usable() {
				return false
			}
			break
		}
		if !found {
			return false
		}
	}
	return true
}

func autoChainScore(h ChainCandidateHealth, ok bool) (float64, bool) {
	measured := ok && (h.SampleCount > 0 || len(h.RecentSamples) > 0 || h.State == HealthHealthy || h.State == HealthDegraded ||
		h.EWMAms > 0 || h.P95ms > 0 || h.LatencyMS != nil)
	base := h.EWMAms
	if len(h.RecentSamples) > 0 {
		if CandidateRecentSuccessCount(h.RecentSamples) >= autoChainP95MinSamples && h.P95ms > 0 {
			base = h.P95ms
		}
	} else if h.SampleCount >= autoChainP95MinSamples && h.P95ms > 0 {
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
		penalty += float64(h.FailureCount) / float64(total) * autoChainFailurePenaltyMS
	}
	if h.ConsecutiveFailures > 0 {
		penalty += float64(h.ConsecutiveFailures) * autoChainConsecutiveFailurePenaltyMS
	}
	if h.Stale {
		penalty += autoChainStalePenaltyMS
	}
	if !measured {
		return autoChainUnmeasuredPenaltyMS + base + penalty, false
	}
	return base + penalty, true
}
