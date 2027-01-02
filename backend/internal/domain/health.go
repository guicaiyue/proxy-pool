package domain

import "time"

// HealthState is a derived display label for a node's health snapshot. It is
// never persisted: persistence stores only disabled_until, fail_streak and the
// latest latency/check timestamps.
type HealthState string

const (
	HealthUnknown  HealthState = "unknown"
	HealthHealthy  HealthState = "healthy"
	HealthDegraded HealthState = "degraded"
	HealthDown     HealthState = "down"
)

// Valid reports whether s is a known state.
func (s HealthState) Valid() bool {
	switch s {
	case HealthUnknown, HealthHealthy, HealthDegraded, HealthDown:
		return true
	}
	return false
}

// Health is the node-level health record. A nil timestamp or latency means
// untested; zero is never used as a stand-in. DisabledUntil is the end of the
// abnormal-disable window (nil means not disabled).
type Health struct {
	LatencyMS     *int64     `json:"latency_ms"`
	CheckedAt     *time.Time `json:"checked_at"`
	FailStreak    int        `json:"fail_streak"`
	LastError     string     `json:"last_error"`
	DisabledUntil *time.Time `json:"disabled_until"`
}

// UsableAt reports whether the node is outside any disabled_until window.
func (h Health) UsableAt(now time.Time) bool {
	return h.DisabledUntil == nil || !h.DisabledUntil.After(now)
}

// StateAt derives a display state from the node snapshot at now.
func (h Health) StateAt(now time.Time) HealthState {
	if !h.UsableAt(now) {
		return HealthDown
	}
	if h.FailStreak > 0 {
		return HealthDegraded
	}
	if h.LatencyMS != nil || h.CheckedAt != nil {
		return HealthHealthy
	}
	return HealthUnknown
}

// HealthIndex maps nodes to their current health.
type HealthIndex map[NodeKey]Health

// UsableAt reports whether the node is not disabled at now. Nodes without a
// health row have never been disabled and are usable.
func (h HealthIndex) UsableAt(k NodeKey, now time.Time) bool {
	v, ok := h[k]
	if !ok {
		return true
	}
	return v.UsableAt(now)
}

// ProbeLadderDelay returns ladder[min(failStreak-2, len(ladder)-1)] seconds for
// failStreak >= 2. Ladder values are seconds; an empty ladder falls back to 5s.
func ProbeLadderDelay(failStreak int, ladderS []int) time.Duration {
	if len(ladderS) == 0 {
		return 5 * time.Second
	}
	idx := failStreak - 2
	if idx < 0 {
		idx = 0
	}
	if idx >= len(ladderS) {
		idx = len(ladderS) - 1
	}
	return time.Duration(ladderS[idx]) * time.Second
}

// ApplyProbe folds one node-level probe result into health. Success clears
// fail_streak and disabled_until and records latency/checked_at. Failure
// increments fail_streak; from the second consecutive failure onward it sets
// disabled_until from the ladder and returns disabled=true.
func ApplyProbe(h Health, ok bool, latencyMS int64, errMsg string, at time.Time, ladderS []int) (next Health, disabled bool) {
	next = h
	checked := at
	next.CheckedAt = &checked
	if ok {
		lat := latencyMS
		next.LatencyMS = &lat
		next.FailStreak = 0
		next.LastError = ""
		next.DisabledUntil = nil
		return next, false
	}
	next.FailStreak++
	next.LastError = errMsg
	if next.FailStreak >= 2 {
		until := at.Add(ProbeLadderDelay(next.FailStreak, ladderS))
		next.DisabledUntil = &until
		return next, true
	}
	return next, false
}

// HealthCounts aggregates derived health states.
type HealthCounts struct {
	Total    int
	Healthy  int
	Degraded int
	Down     int
	Unknown  int
	Stale    int
}

// SummarizeHealth counts derived states across an index at now.
func SummarizeHealth(idx HealthIndex, now time.Time) HealthCounts {
	var c HealthCounts
	for _, h := range idx {
		c.Total++
		switch h.StateAt(now) {
		case HealthHealthy:
			c.Healthy++
		case HealthDegraded:
			c.Degraded++
		case HealthDown:
			c.Down++
		default:
			c.Unknown++
		}
	}
	return c
}

// DefaultProbeRoundSuspectRatio is the failure ratio above which a probe sweep
// is considered environmentally suspicious.
const DefaultProbeRoundSuspectRatio = 0.8

// DefaultProbeRoundMinSample is the minimum sample size before a sweep can be
// considered suspicious.
const DefaultProbeRoundMinSample = 5

// ProbeRoundSuspect reports whether a sweep's failure rate is suspicious and
// its results should not be applied to node state.
func ProbeRoundSuspect(failed, total int, maxFailureRatio float64, minSample int) bool {
	if minSample <= 0 {
		minSample = DefaultProbeRoundMinSample
	}
	if maxFailureRatio <= 0 || maxFailureRatio >= 1 {
		maxFailureRatio = DefaultProbeRoundSuspectRatio
	}
	if total < minSample || total == 0 {
		return false
	}
	return float64(failed)/float64(total) > maxFailureRatio
}
