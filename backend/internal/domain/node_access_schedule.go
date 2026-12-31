package domain

import (
	"hash/fnv"
	"time"
)

// Node-access path selection and tiered probe scheduling constants. Values are
// unchanged from the legacy node-chain model.
const (
	// NodeAccessDwell is the minimum time the currently selected path is kept
	// before a better candidate may replace it.
	NodeAccessDwell = 120 * time.Second
	// NodeAccessSwitchCooldown is the minimum interval between non-forced
	// switches. It is advisory for the runtime selection loop.
	NodeAccessSwitchCooldown = 60 * time.Second

	// NodeAccessTierT1Interval is the semantic probe period for T1 landings.
	NodeAccessTierT1Interval = 60 * time.Second
	// NodeAccessTierT2Interval is the semantic probe period for T2 landings.
	NodeAccessTierT2Interval = 300 * time.Second
	// NodeAccessTierT3Interval is the semantic probe period for T3 landings.
	NodeAccessTierT3Interval = 900 * time.Second

	// NodeAccessTierT1Tick is the scheduler job tick for T1.
	NodeAccessTierT1Tick = 10 * time.Second
	// NodeAccessTierT2Tick is the scheduler job tick for T2.
	NodeAccessTierT2Tick = 10 * time.Second
	// NodeAccessTierT3Tick is the scheduler job tick for T3.
	NodeAccessTierT3Tick = 900 * time.Second

	// NodeAccessCandidateCooldownMax caps candidate failure backoff.
	NodeAccessCandidateCooldownMax = 30 * time.Minute
)

// NodeAccessSelection is the runtime state of a landing's selected path. Tag
// identifies the selected path by content tag; Since is when it became
// selected (zero before the first selection).
type NodeAccessSelection struct {
	Tag   string    `json:"tag"`
	Since time.Time `json:"since"`
}

// NodeAccessTierInterval returns the semantic probe interval for a landing's
// tier. Unknown/invalid tiers fall back to the T2 cadence.
func NodeAccessTierInterval(tier NodeTier) time.Duration {
	switch tier {
	case NodeTierT1:
		return NodeAccessTierT1Interval
	case NodeTierT3:
		return NodeAccessTierT3Interval
	default:
		return NodeAccessTierT2Interval
	}
}

// NodeAccessSchedulingTier returns the tier that schedules a landing's path
// probes. A landing whose quality tier is T3 (NodeTierBad) runs at the T2
// cadence so transit paths to it keep being explored. Invalid tiers fall back
// to T2 (NodeTierNormal).
func NodeAccessSchedulingTier(tier NodeTier) NodeTier {
	if !tier.Valid() {
		return NodeTierNormal
	}
	if tier == NodeTierBad {
		return NodeTierNormal
	}
	return tier
}

// NodeAccessCandidateSampleTTL is the freshness window for path samples: three
// semantic probe periods of the scheduling tier (T1 = 180s, T2/T3 = 900s).
func NodeAccessCandidateSampleTTL(tier NodeTier) time.Duration {
	return 3 * NodeAccessTierInterval(NodeAccessSchedulingTier(tier))
}

// NodeAccessTierTick returns the scheduler job tick for a tier.
// Unknown/invalid tiers fall back to the T2 tick.
func NodeAccessTierTick(tier NodeTier) time.Duration {
	switch tier {
	case NodeTierT1:
		return NodeAccessTierT1Tick
	case NodeTierT3:
		return NodeAccessTierT3Tick
	default:
		return NodeAccessTierT2Tick
	}
}

func nodeAccessSlotHash(landing NodeKey) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("node-access-probe-slot:"))
	_, _ = h.Write([]byte(string(landing)))
	return h.Sum64()
}

func nodeAccessSlotCount(interval, tick time.Duration) int {
	if interval <= 0 {
		interval = NodeAccessTierT2Interval
	}
	if tick <= 0 {
		tick = interval
	}
	slots := int(interval / tick)
	if slots < 1 {
		slots = 1
	}
	return slots
}

// NodeAccessProbeSlot returns the deterministic bucket index (0..slots-1) of a
// landing for the given semantic interval and scheduler tick. The bucket
// depends only on the landing key, so it is stable across restarts.
func NodeAccessProbeSlot(landing NodeKey, interval, tick time.Duration) int {
	slots := nodeAccessSlotCount(interval, tick)
	return int(nodeAccessSlotHash(landing) % uint64(slots))
}

// NodeAccessProbeSlotMatches reports whether the current tick belongs to the
// landing's deterministic bucket.
func NodeAccessProbeSlotMatches(landing NodeKey, interval, tick time.Duration, now time.Time) bool {
	if interval <= 0 {
		interval = NodeAccessTierT2Interval
	}
	if tick <= 0 {
		tick = interval
	}
	slots := nodeAccessSlotCount(interval, tick)
	if slots <= 1 {
		return true
	}
	tickIndex := now.UnixNano() / int64(tick)
	if tickIndex < 0 {
		tickIndex = -tickIndex
	}
	return int(tickIndex%int64(slots)) == NodeAccessProbeSlot(landing, interval, tick)
}

// nodeAccessProbeCycle returns the index of the landing's schedule cycle that
// contains t. A cycle starts on the landing's slot boundary and lasts one
// semantic interval.
func nodeAccessProbeCycle(landing NodeKey, interval, tick time.Duration, t time.Time) int64 {
	slots := int64(nodeAccessSlotCount(interval, tick))
	offset := t.UnixNano()/int64(tick) - int64(NodeAccessProbeSlot(landing, interval, tick))
	cycle := offset / slots
	if offset%slots < 0 {
		cycle--
	}
	return cycle
}

// NodeAccessProbeDue reports whether a landing is due for a tier probe.
// Never-probed landings are due only on their deterministic slot. A probed
// landing is due once a slot boundary has passed since its last probe start
// and at least interval/2 has elapsed (so catch-up ticks are not starved and
// off-slot probes are not immediately repeated).
func NodeAccessProbeDue(lastProbeStart *time.Time, landing NodeKey, interval, tick time.Duration, now time.Time) bool {
	if lastProbeStart == nil || lastProbeStart.IsZero() {
		return NodeAccessProbeSlotMatches(landing, interval, tick, now)
	}
	if interval <= 0 {
		interval = NodeAccessTierT2Interval
	}
	if tick <= 0 {
		tick = interval
	}
	if now.Sub(*lastProbeStart) < interval/2 {
		return false
	}
	return nodeAccessProbeCycle(landing, interval, tick, now) > nodeAccessProbeCycle(landing, interval, tick, *lastProbeStart)
}

// NodeAccessCandidateCooldown returns the failure backoff for one path:
// min(interval * 2^min(consecutiveFailures, 3), 30m, staleAfter/2). A
// non-positive failure count or interval returns 0. When staleAfter <= 0 only
// the 30m cap applies.
func NodeAccessCandidateCooldown(interval time.Duration, consecutiveFailures int, staleAfter time.Duration) time.Duration {
	if consecutiveFailures <= 0 || interval <= 0 {
		return 0
	}
	shift := consecutiveFailures
	if shift > 3 {
		shift = 3
	}
	d := interval << uint(shift)
	if d <= 0 {
		d = NodeAccessCandidateCooldownMax
	}
	maxCooldown := NodeAccessCandidateCooldownMax
	if staleAfter > 0 {
		if half := staleAfter / 2; half < maxCooldown {
			maxCooldown = half
		}
	}
	if maxCooldown <= 0 {
		return 0
	}
	if d > maxCooldown {
		d = maxCooldown
	}
	return d
}
