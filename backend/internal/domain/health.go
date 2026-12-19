package domain

import "time"

// HealthState is the observed state of a node or chain.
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

// Usable reports whether routing may select a node in this state. Only down is
// excluded; unknown, stale and degraded stay usable.
func (s HealthState) Usable() bool { return s != HealthDown }

// Health is the full health record. A nil timestamp or latency means unknown
// or untested; zero is never used as a stand-in.
type Health struct {
	State         HealthState
	LatencyMS     *int64
	CheckedAt     *time.Time
	SuccessStreak int
	FailStreak    int
	LastError     string
	Stale         bool
	Source        string
	CooldownUntil *time.Time
}

// HealthIndex maps nodes to their current health.
type HealthIndex map[NodeKey]Health

// State returns the node's state, defaulting to unknown.
func (h HealthIndex) State(k NodeKey) HealthState {
	if v, ok := h[k]; ok && v.State != "" {
		return v.State
	}
	return HealthUnknown
}

// Usable reports whether the node may be selected.
func (h HealthIndex) Usable(k NodeKey) bool { return h.State(k).Usable() }

// ProbePolicy configures the health state machine.
type ProbePolicy struct {
	DownAfter    int
	CooldownBase time.Duration
	CooldownMax  time.Duration
}

// DefaultProbePolicy returns the documented defaults: three consecutive
// failures mark a node down, cooldown starts at 30s and doubles up to 1h.
func DefaultProbePolicy() ProbePolicy {
	return ProbePolicy{
		DownAfter:    3,
		CooldownBase: 30 * time.Second,
		CooldownMax:  time.Hour,
	}
}

func (p ProbePolicy) normalized() ProbePolicy {
	d := DefaultProbePolicy()
	if p.DownAfter <= 0 {
		p.DownAfter = d.DownAfter
	}
	if p.CooldownBase <= 0 {
		p.CooldownBase = d.CooldownBase
	}
	if p.CooldownMax <= 0 {
		p.CooldownMax = d.CooldownMax
	}
	if p.CooldownMax < p.CooldownBase {
		p.CooldownMax = p.CooldownBase
	}
	return p
}

// ProbeResult is one active probe outcome.
type ProbeResult struct {
	OK        bool
	LatencyMS int64
	Error     string
	At        time.Time
	Source    string
}

// ApplyProbe folds one active probe result into a health record.
func ApplyProbe(h Health, r ProbeResult, p ProbePolicy) Health {
	p = p.normalized()
	at := r.At
	h.CheckedAt = &at
	h.Stale = false
	if r.Source != "" {
		h.Source = r.Source
	}
	if r.OK {
		lat := r.LatencyMS
		h.State = HealthHealthy
		h.LatencyMS = &lat
		h.SuccessStreak++
		h.FailStreak = 0
		h.LastError = ""
		h.CooldownUntil = nil
		return h
	}
	h.LatencyMS = nil
	h.SuccessStreak = 0
	h.FailStreak++
	h.LastError = r.Error
	if h.FailStreak >= p.DownAfter {
		h.State = HealthDown
		until := at.Add(NextCooldown(h.FailStreak, p.DownAfter, p.CooldownBase, p.CooldownMax))
		h.CooldownUntil = &until
	} else {
		h.State = HealthDegraded
		h.CooldownUntil = nil
	}
	return h
}

// NextCooldown returns the exponential backoff for the given failure streak.
// The first cooldown at the down threshold equals base; each further failure
// doubles it up to max.
func NextCooldown(fails, downAfter int, base, max time.Duration) time.Duration {
	if fails <= 0 || base <= 0 {
		return 0
	}
	if downAfter <= 0 {
		downAfter = 1
	}
	if max < base {
		max = base
	}
	shift := fails - downAfter
	if shift < 0 {
		shift = 0
	}
	// Cap the shift before shifting to avoid overflow.
	if shift > 30 {
		return max
	}
	v := base << uint(shift)
	if v <= 0 || v > max {
		return max
	}
	return v
}

// ApplyDialFailure records a passive dial failure. It never marks a node down:
// it downgrades to degraded and records the error so the next active probe
// decides the state.
func ApplyDialFailure(h Health, at time.Time, errMsg string) Health {
	if h.State == HealthDown {
		h.LastError = errMsg
		return h
	}
	h.State = HealthDegraded
	h.LastError = errMsg
	h.SuccessStreak = 0
	h.FailStreak++
	// Passive failures are not active probes: CheckedAt stays as-is on purpose.
	_ = at
	return h
}

// MarkStale marks a health record as stale without changing its state.
func MarkStale(h Health) Health {
	h.Stale = true
	return h
}

// HealthCounts aggregates health states.
type HealthCounts struct {
	Total    int
	Healthy  int
	Degraded int
	Down     int
	Unknown  int
	Stale    int
}

// SummarizeHealth counts states across an index.
func SummarizeHealth(idx HealthIndex) HealthCounts {
	var c HealthCounts
	for _, h := range idx {
		c.Total++
		if h.Stale {
			c.Stale++
		}
		switch h.State {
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
