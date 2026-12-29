package domain

import (
	"hash/fnv"
	"strconv"
	"time"
)

// Node-chain probe scheduling constants. These are the single source of truth
// for both the scheduler job ticks and the app's per-chain due calculation.
const (
	// NodeChainTierT1Interval is the semantic probe period for T1 chains.
	NodeChainTierT1Interval = 60 * time.Second
	// NodeChainTierT2Interval is the semantic probe period for T2 chains.
	NodeChainTierT2Interval = 300 * time.Second
	// NodeChainTierT3Interval is the semantic probe period for T3 chains.
	NodeChainTierT3Interval = 900 * time.Second

	// NodeChainTierT1Tick is the scheduler job tick for T1. It is much smaller
	// than the semantic interval so per-chain buckets can spread the work.
	NodeChainTierT1Tick = 10 * time.Second
	// NodeChainTierT2Tick is the scheduler job tick for T2. The semantic period
	// remains 300s; the 10s tick only spreads chains across deterministic slots.
	NodeChainTierT2Tick = 10 * time.Second
	// NodeChainTierT3Tick is the scheduler job tick for T3 (still a no-op job;
	// node sweep owns recovery).
	NodeChainTierT3Tick = 900 * time.Second

	// NodeChainCandidateCooldownMax caps candidate failure backoff. It is also
	// capped by staleAfter/2 when staleAfter is positive.
	NodeChainCandidateCooldownMax = 30 * time.Minute
)

// NodeChainTierInterval returns the semantic probe interval for a landing-node
// tier. Unknown/invalid tiers fall back to the T2 cadence.
func NodeChainTierInterval(tier NodeTier) time.Duration {
	switch tier {
	case NodeTierT1:
		return NodeChainTierT1Interval
	case NodeTierT3:
		return NodeChainTierT3Interval
	default:
		return NodeChainTierT2Interval
	}
}

// NodeChainSchedulingTier returns the tier that schedules a node chain's
// candidate probes. A managed node-access chain whose landing is T3 (commonly
// because its direct probe is down) runs at the T2 cadence so transit paths to
// that landing keep being explored; explicit chains keep their landing tier.
// Unknown/invalid tiers fall back to T2, matching NodeChainTierInterval.
func NodeChainSchedulingTier(chain Chain, landingTier NodeTier) NodeTier {
	if !landingTier.Valid() {
		return NodeTierNormal
	}
	if chain.Managed && landingTier == NodeTierBad {
		return NodeTierNormal
	}
	return landingTier
}

// NodeChainCandidateSampleTTL is the freshness window for one node chain's
// candidate path samples. It follows the actual scheduled probe cadence (not
// the unrelated global probe/auto-chain interval): three semantic probe
// periods of the scheduling tier. T1 is 180s, T2 and managed T3 are 900s, and
// explicit T3 is 2700s. A sample older than this is not evidence for
// down-landing recovery, routing, dwell checks or gain; continuous scheduled
// probes refresh it before it expires, and a stopped schedule expires it.
func NodeChainCandidateSampleTTL(chain Chain, landingTier NodeTier) time.Duration {
	return 3 * NodeChainTierInterval(NodeChainSchedulingTier(chain, landingTier))
}

// NodeChainTierTick returns the scheduler job tick for a landing-node tier.
// Unknown/invalid tiers fall back to the T2 tick.
func NodeChainTierTick(tier NodeTier) time.Duration {
	switch tier {
	case NodeTierT1:
		return NodeChainTierT1Tick
	case NodeTierT3:
		return NodeChainTierT3Tick
	default:
		return NodeChainTierT2Tick
	}
}

func nodeChainSlotHash(chainID int64) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("nodechain-probe-slot:"))
	_, _ = h.Write([]byte(strconv.FormatInt(chainID, 10)))
	return h.Sum64()
}

func nodeChainSlotCount(interval, tick time.Duration) int {
	if interval <= 0 {
		interval = NodeChainTierT2Interval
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

// NodeChainProbeSlot returns the deterministic bucket index (0..slots-1) of a
// chain for the given semantic interval and scheduler tick. slots = interval /
// tick. The bucket depends only on the chain ID, so it is stable across
// restarts.
func NodeChainProbeSlot(chainID int64, interval, tick time.Duration) int {
	slots := nodeChainSlotCount(interval, tick)
	return int(nodeChainSlotHash(chainID) % uint64(slots))
}

// NodeChainProbeSlotMatches reports whether the current tick belongs to the
// chain's deterministic bucket.
func NodeChainProbeSlotMatches(chainID int64, interval, tick time.Duration, now time.Time) bool {
	if interval <= 0 {
		interval = NodeChainTierT2Interval
	}
	if tick <= 0 {
		tick = interval
	}
	slots := nodeChainSlotCount(interval, tick)
	if slots <= 1 {
		return true
	}
	tickIndex := now.UnixNano() / int64(tick)
	if tickIndex < 0 {
		tickIndex = -tickIndex
	}
	return int(tickIndex%int64(slots)) == NodeChainProbeSlot(chainID, interval, tick)
}

// nodeChainProbeCycle returns the index of the chain's schedule cycle that
// contains t. A cycle starts on the chain's slot boundary (the tick where
// NodeChainProbeSlotMatches is true) and lasts one semantic interval, so two
// instants share a cycle exactly when no slot boundary lies between them.
func nodeChainProbeCycle(chainID int64, interval, tick time.Duration, t time.Time) int64 {
	slots := int64(nodeChainSlotCount(interval, tick))
	offset := t.UnixNano()/int64(tick) - int64(NodeChainProbeSlot(chainID, interval, tick))
	cycle := offset / slots
	if offset%slots < 0 {
		cycle--
	}
	return cycle
}

// NodeChainProbeDue reports whether a chain is due for a tier probe.
//
// A chain that was never probed (lastProbeStart nil/zero) is due only on its
// deterministic slot, which spreads first probes across the interval.
//
// A chain that was probed is due once a slot boundary has passed since that
// probe started, i.e. now lies in a later schedule cycle than the last start.
// Comparing cycles instead of requiring "slot matches now and a full interval
// elapsed" matters in two ways:
//   - a probe always starts a little after its slot boundary (snapshot load,
//     worker hand-off). The next boundary is then a few milliseconds short of
//     a full interval after that start, and the old rule skipped it and waited
//     for the following match, doubling the real period;
//   - a tick that never ran (the previous round overran the tick) no longer
//     costs the chain a whole interval: the chain stays due until it is
//     probed, so the next tick catches up.
//
// The interval/2 floor keeps a probe that started off its slot (manual probe,
// forced first probe, catch-up) from being repeated at a boundary that
// happens to follow immediately.
//
// Callers without an in-memory probe start pass the persisted chain health
// time (the selected path's last sample, written by the same round); it lies
// in the same cycle as that round's start, so the cycle comparison still
// anchors the next probe to the following slot boundary.
func NodeChainProbeDue(lastProbeStart *time.Time, chainID int64, interval, tick time.Duration, now time.Time) bool {
	if lastProbeStart == nil || lastProbeStart.IsZero() {
		return NodeChainProbeSlotMatches(chainID, interval, tick, now)
	}
	if interval <= 0 {
		interval = NodeChainTierT2Interval
	}
	if tick <= 0 {
		tick = interval
	}
	if now.Sub(*lastProbeStart) < interval/2 {
		return false
	}
	return nodeChainProbeCycle(chainID, interval, tick, now) > nodeChainProbeCycle(chainID, interval, tick, *lastProbeStart)
}

// NodeChainCandidateCooldown returns the failure backoff for one candidate:
// min(interval * 2^min(consecutiveFailures, 3), 30m, staleAfter/2). A
// non-positive failure count or interval returns 0. When staleAfter <= 0 only
// the 30m cap applies.
func NodeChainCandidateCooldown(interval time.Duration, consecutiveFailures int, staleAfter time.Duration) time.Duration {
	if consecutiveFailures <= 0 || interval <= 0 {
		return 0
	}
	shift := consecutiveFailures
	if shift > 3 {
		shift = 3
	}
	d := interval << uint(shift)
	if d <= 0 {
		d = NodeChainCandidateCooldownMax
	}
	maxCooldown := NodeChainCandidateCooldownMax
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
