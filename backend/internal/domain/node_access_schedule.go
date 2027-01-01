package domain

import (
	"hash/fnv"
	"time"
)

const (
	// NodeAccessTierT1Interval is the semantic probe period for T1 landings.
	NodeAccessTierT1Interval = 60 * time.Second
	// NodeAccessTierT2Interval is the semantic probe period for T2 landings.
	NodeAccessTierT2Interval = 300 * time.Second

	// NodeAccessScanSampleTTL is the path-sample validity window in scan-only
	// mode. The full-pool comparison is the only periodic measurement; it runs
	// every RelayScanIntervalS (default 4h), so samples must survive until the
	// next scan plus a margin.
	NodeAccessScanSampleTTL = 8 * time.Hour

	// NodeAccessTierT1Tick is the scheduler job tick for T1.
	NodeAccessTierT1Tick = 10 * time.Second
	// NodeAccessTierT2Tick is the scheduler job tick for T2.
	NodeAccessTierT2Tick = 10 * time.Second
)

// NodeAccessSelection identifies the currently selected path by content tag.
type NodeAccessSelection struct {
	Tag string `json:"tag"`
}

// NodeAccessTierInterval returns the semantic probe interval for a landing's
// tier. T3 and unknown/invalid tiers use the T2 cadence.
func NodeAccessTierInterval(tier NodeTier) time.Duration {
	switch tier {
	case NodeTierT1:
		return NodeAccessTierT1Interval
	default:
		return NodeAccessTierT2Interval
	}
}

// NodeAccessSchedulingTier assigns each landing to exactly one keepalive job.
// T3 and unrated landings share T2 without changing their routing quality.
func NodeAccessSchedulingTier(tier NodeTier) NodeTier {
	if tier == NodeTierHigh {
		return NodeTierHigh
	}
	return NodeTierNormal
}

// NodeAccessCandidateSampleTTL is the freshness window for path samples when
// the tier keepalive path is used (tests/manual). In production scan-only mode
// the runtime uses PolicySnapshot.NodeAccessSampleTTL instead.
func NodeAccessCandidateSampleTTL(tier NodeTier) time.Duration {
	return 3 * NodeAccessTierInterval(tier)
}

// NodeAccessSampleTTLForScanInterval derives the path-sample validity window
// from the configured full-pool comparison interval. The extra interval is the
// margin needed when a scan is delayed or fails and must be retried.
func NodeAccessSampleTTLForScanInterval(scanInterval time.Duration) time.Duration {
	if scanInterval <= 0 {
		return NodeAccessScanSampleTTL
	}
	ttl := 2 * scanInterval
	if ttl < time.Hour {
		ttl = time.Hour
	}
	return ttl
}

// NodeAccessTierTick returns the scheduler job tick for a tier.
// T3 and unknown/invalid tiers use the T2 tick.
func NodeAccessTierTick(tier NodeTier) time.Duration {
	switch tier {
	case NodeTierT1:
		return NodeAccessTierT1Tick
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
