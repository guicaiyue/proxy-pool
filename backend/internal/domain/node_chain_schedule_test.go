package domain

import (
	"testing"
	"time"
)

func TestNodeChainTierIntervalsAndTicks(t *testing.T) {
	intervals := map[NodeTier]time.Duration{
		NodeTierT1:  60 * time.Second,
		NodeTierT2:  300 * time.Second,
		NodeTierT3:  900 * time.Second,
		NodeTier(0): 300 * time.Second,
	}
	for tier, want := range intervals {
		if got := NodeChainTierInterval(tier); got != want {
			t.Errorf("NodeChainTierInterval(%v) = %v, want %v", tier, got, want)
		}
	}
	ticks := map[NodeTier]time.Duration{
		NodeTierT1:  10 * time.Second,
		NodeTierT2:  10 * time.Second,
		NodeTierT3:  900 * time.Second,
		NodeTier(0): 10 * time.Second,
	}
	for tier, want := range ticks {
		if got := NodeChainTierTick(tier); got != want {
			t.Errorf("NodeChainTierTick(%v) = %v, want %v", tier, got, want)
		}
	}
	if NodeChainTierT1Interval/NodeChainTierT1Tick < 2 {
		t.Fatal("T1 tick must be much smaller than its semantic interval")
	}
}

func TestNodeChainProbeSlotsDeterministicAndBounded(t *testing.T) {
	interval := NodeChainTierT2Interval
	tick := NodeChainTierT2Tick
	slots := int(interval / tick)
	seen := map[int]bool{}
	for id := int64(1); id <= 200; id++ {
		slot := NodeChainProbeSlot(id, interval, tick)
		if slot < 0 || slot >= slots {
			t.Fatalf("slot for %d = %d, want 0..%d", id, slot, slots-1)
		}
		if again := NodeChainProbeSlot(id, interval, tick); again != slot {
			t.Fatalf("slot for %d not deterministic: %d vs %d", id, slot, again)
		}
		seen[slot] = true
	}
	if len(seen) < 5 {
		t.Fatalf("slot distribution too narrow: %d distinct slots", len(seen))
	}
	if NodeChainProbeSlot(5, time.Second, 10*time.Second) != 0 {
		t.Fatal("single-slot interval must map to slot 0")
	}
}

func TestNodeChainProbeDueBucketAndInterval(t *testing.T) {
	interval := NodeChainTierT1Interval
	tick := NodeChainTierT1Tick
	chainID := int64(42)
	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	slot := NodeChainProbeSlot(chainID, interval, tick)

	// Find the first matching tick at or after base.
	match := base
	for i := 0; i < int(interval/tick)+2 && !NodeChainProbeSlotMatches(chainID, interval, tick, match); i++ {
		match = match.Add(tick)
	}
	if !NodeChainProbeSlotMatches(chainID, interval, tick, match) {
		t.Fatal("no matching slot found")
	}
	if (match.UnixNano()/int64(tick))%int64(interval/tick) != int64(slot) {
		t.Fatalf("slot match mismatch at %v", match)
	}

	// Never probed: due exactly on a matching slot, not on other ticks.
	if !NodeChainProbeDue(nil, chainID, interval, tick, match) {
		t.Fatal("never-probed chain not due at matching slot")
	}
	if NodeChainProbeDue(nil, chainID, interval, tick, match.Add(tick)) {
		t.Fatal("never-probed chain due off-slot")
	}
	var zero time.Time
	if !NodeChainProbeDue(&zero, chainID, interval, tick, match) {
		t.Fatal("zero last probe start should be treated as never probed")
	}

	// Last probe start = match: due at match+interval, not earlier.
	last := match
	if NodeChainProbeDue(&last, chainID, interval, tick, match.Add(interval-tick)) {
		t.Fatal("chain due before interval elapsed")
	}
	if !NodeChainProbeDue(&last, chainID, interval, tick, match.Add(interval)) {
		t.Fatal("chain not due at next slot after interval")
	}
	// Same chain id gives the same slot across calls (restart-stable).
	if NodeChainProbeSlot(chainID, interval, tick) != slot {
		t.Fatal("slot changed across calls")
	}
}

// TestNodeChainProbeActualIntervalOnTickGrid simulates a tick loop and asserts
// the actual probe spacing for T1 is the semantic 60s period quantized to the
// 10s tick (never 120s), and that first probes spread across slots.
func TestNodeChainProbeActualIntervalOnTickGrid(t *testing.T) {
	interval := NodeChainTierT1Interval
	tick := NodeChainTierT1Tick
	start := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	chainID := int64(77)
	var last *time.Time
	var probeTimes []time.Time
	now := start
	for step := 0; step < int(3*interval/tick)+2; step++ {
		if NodeChainProbeDue(last, chainID, interval, tick, now) {
			t := now
			last = &t
			probeTimes = append(probeTimes, now)
		}
		now = now.Add(tick)
	}
	if len(probeTimes) < 2 {
		t.Fatalf("probe times = %v, want >=2", probeTimes)
	}
	for i := 1; i < len(probeTimes); i++ {
		gap := probeTimes[i].Sub(probeTimes[i-1])
		if gap < interval || gap >= interval+tick {
			t.Fatalf("probe gap %v, want [%v, %v)", gap, interval, interval+tick)
		}
	}
	// First probe must happen within the first interval (spread by slot).
	if probeTimes[0].Sub(start) >= interval {
		t.Fatalf("first probe at +%v, want within one interval %v", probeTimes[0].Sub(start), interval)
	}
	// Chains with different ids get different first-probe offsets.
	offsets := map[time.Duration]bool{}
	for id := int64(1); id <= 30; id++ {
		var l *time.Time
		clock := start
		for i := 0; i < int(interval/tick); i++ {
			if NodeChainProbeDue(l, id, interval, tick, clock) {
				offsets[clock.Sub(start)] = true
				break
			}
			clock = clock.Add(tick)
		}
	}
	if len(offsets) < 2 {
		t.Fatalf("first-probe offsets not spread: %v", offsets)
	}
}

// TestNodeChainProbeDueToleratesLateStartAndMissedTicks covers the two ways a
// real tick loop differs from an ideal one. A probe starts a little after its
// slot boundary, and a tick can be skipped when the previous round overruns.
// Neither may stretch the period to two intervals.
func TestNodeChainProbeDueToleratesLateStartAndMissedTicks(t *testing.T) {
	for _, tc := range []struct {
		name           string
		interval, tick time.Duration
	}{
		{"T1", NodeChainTierT1Interval, NodeChainTierT1Tick},
		{"T2", NodeChainTierT2Interval, NodeChainTierT2Tick},
	} {
		t.Run(tc.name, func(t *testing.T) {
			interval, tick := tc.interval, tc.tick
			chainID := int64(77)
			base := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
			slot := base
			for !NodeChainProbeSlotMatches(chainID, interval, tick, slot) {
				slot = slot.Add(tick)
			}

			// The probe started 40ms after its slot boundary. It is due again on
			// the next boundary, which is 40ms short of a full interval later.
			started := slot.Add(40 * time.Millisecond)
			next := slot.Add(interval)
			if !NodeChainProbeDue(&started, chainID, interval, tick, next.Add(5*time.Millisecond)) {
				t.Fatal("chain not due on the next slot boundary after a late start")
			}
			// Not due anywhere inside its own cycle.
			for at := started; at.Before(next); at = at.Add(tick) {
				if NodeChainProbeDue(&started, chainID, interval, tick, at) {
					t.Fatalf("chain due again at +%v, inside the same cycle", at.Sub(started))
				}
			}

			// The tick on the boundary never ran. The chain is still due on the
			// following ticks instead of waiting for the next slot match.
			for missed := 1; missed <= 3; missed++ {
				at := next.Add(time.Duration(missed) * tick)
				if !NodeChainProbeDue(&started, chainID, interval, tick, at) {
					t.Fatalf("chain not due %d tick(s) after a missed slot", missed)
				}
			}

			// A catch-up probe that started late in the cycle does not shift the
			// schedule: the chain is due again on its next boundary, as long as
			// half an interval has passed.
			late := next.Add(2 * tick)
			if !NodeChainProbeDue(&late, chainID, interval, tick, next.Add(interval)) {
				t.Fatal("chain not due on its slot after a catch-up probe")
			}

			// A probe that started just before a boundary (manual probe, forced
			// first probe) is not repeated at that boundary.
			offSlot := next.Add(-tick / 2)
			if NodeChainProbeDue(&offSlot, chainID, interval, tick, next) {
				t.Fatal("chain due again within half an interval of an off-slot probe")
			}
			if !NodeChainProbeDue(&offSlot, chainID, interval, tick, offSlot.Add(interval/2).Add(tick)) {
				t.Fatal("chain not due half an interval after an off-slot probe")
			}
		})
	}
}

// TestNodeChainProbeRealPeriodWithJitter simulates a tick loop whose probes
// start a few milliseconds after each tick and asserts the measured period
// stays one interval, not two.
func TestNodeChainProbeRealPeriodWithJitter(t *testing.T) {
	interval, tick := NodeChainTierT2Interval, NodeChainTierT2Tick
	start := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	for id := int64(1); id <= 40; id++ {
		var last *time.Time
		var starts []time.Time
		for step := 0; step < int(6*interval/tick); step++ {
			// The due check runs a few ms into the tick; the probe itself starts
			// later still, after the round snapshot was loaded.
			now := start.Add(time.Duration(step) * tick).Add(3 * time.Millisecond)
			if NodeChainProbeDue(last, id, interval, tick, now) {
				at := now.Add(35 * time.Millisecond)
				last = &at
				starts = append(starts, at)
			}
		}
		if len(starts) < 5 {
			t.Fatalf("chain %d probed %d times in six intervals, want at least 5", id, len(starts))
		}
		for i := 1; i < len(starts); i++ {
			if gap := starts[i].Sub(starts[i-1]); gap != interval {
				t.Fatalf("chain %d probe gap %v, want %v", id, gap, interval)
			}
		}
	}
}

func TestNodeChainCandidateCooldown(t *testing.T) {
	interval := NodeChainTierT2Interval
	staleAfter := 900 * time.Second
	// Without the staleAfter cap the backoff grows exponentially up to 30m.
	e1 := NodeChainCandidateCooldown(interval, 1, 0)
	e2 := NodeChainCandidateCooldown(interval, 2, 0)
	e3 := NodeChainCandidateCooldown(interval, 3, 0)
	if e1 <= 0 || e2 <= e1 || e3 <= e2 {
		t.Fatalf("cooldown not increasing: %v %v %v", e1, e2, e3)
	}
	c1 := NodeChainCandidateCooldown(interval, 1, staleAfter)
	c2 := NodeChainCandidateCooldown(interval, 2, staleAfter)
	c3 := NodeChainCandidateCooldown(interval, 3, staleAfter)
	if c1 <= 0 || c2 < c1 || c3 < c2 {
		t.Fatalf("capped cooldown not monotonic: %v %v %v", c1, c2, c3)
	}
	maxAllowed := staleAfter / 2
	if maxAllowed > NodeChainCandidateCooldownMax {
		maxAllowed = NodeChainCandidateCooldownMax
	}
	for _, d := range []time.Duration{c1, c2, c3, NodeChainCandidateCooldown(interval, 9, staleAfter)} {
		if d > maxAllowed {
			t.Fatalf("cooldown %v exceeds min(30m, staleAfter/2)=%v", d, maxAllowed)
		}
	}
	if got := NodeChainCandidateCooldown(interval, 0, staleAfter); got != 0 {
		t.Fatalf("zero failures cooldown = %v, want 0", got)
	}
	if got := NodeChainCandidateCooldown(interval, -1, staleAfter); got != 0 {
		t.Fatalf("negative failures cooldown = %v, want 0", got)
	}
	// staleAfter <= 0 uses only the 30m cap.
	if got := NodeChainCandidateCooldown(interval, 3, 0); got != NodeChainCandidateCooldownMax {
		t.Fatalf("staleAfter<=0 cooldown = %v, want 30m cap %v", got, NodeChainCandidateCooldownMax)
	}
	// T1 failures are capped by staleAfter/2 as well (min applies).
	if got := NodeChainCandidateCooldown(NodeChainTierT1Interval, 3, staleAfter); got > maxAllowed {
		t.Fatalf("T1 cooldown = %v, want <= %v", got, maxAllowed)
	}
}

func TestNodeChainCandidateScoreExport(t *testing.T) {
	latA := int64(100)
	latB := int64(200)
	hA := ChainCandidateHealth{State: HealthHealthy, LatencyMS: &latA, EWMAms: 100, SampleCount: 5}
	hB := ChainCandidateHealth{State: HealthHealthy, LatencyMS: &latB, EWMAms: 200, SampleCount: 5}
	sa, ma := NodeChainCandidateScore(hA, true)
	sb, mb := NodeChainCandidateScore(hB, true)
	if !ma || !mb {
		t.Fatalf("measured flags = %v/%v, want both true", ma, mb)
	}
	if sa >= sb {
		t.Fatalf("scores a=%v b=%v, want lower latency lower score", sa, sb)
	}
	// Unmeasured sorts after measured on equal/absent data.
	su, mu := NodeChainCandidateScore(ChainCandidateHealth{State: HealthUnknown}, false)
	if mu {
		t.Fatalf("missing health reported measured: score=%v", su)
	}
	routes := []NodeRoute{{Key: "nk_land"}, {Key: "nk_a"}, {Key: "nk_b"}}
	health := HealthIndex{"nk_land": {State: HealthHealthy}, "nk_a": {State: HealthHealthy}, "nk_b": {State: HealthHealthy}}
	cands := []ChainCandidate{
		{Slot: 0, Hops: []NodeKey{"nk_b", "nk_land"}, PathKey: "pb", Health: hB},
		{Slot: 1, Hops: []NodeKey{"nk_a", "nk_land"}, PathKey: "pa", Health: hA},
	}
	ph := PathHealthIndex{"pb": hB, "pa": hA}
	chosen, ok := SelectNodeAccessCandidate(cands, ph, routes, health, "nk_land", NodeChainSelection{}, time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC), 0, 0)
	if !ok || chosen.PathKey != "pa" {
		t.Fatalf("selection = %+v ok=%v, want pa (consistent with score export)", chosen, ok)
	}
}

// TestNodeChainCandidateSampleTTLFollowsSchedule pins the sample-validity rule
// to the actual tier probe cadence for managed node-access chains: T1 180s,
// T2 900s and a managed T3 landing scheduled at T2 900s. The global probe
// interval setting no longer changes this window.
func TestNodeChainCandidateSampleTTLFollowsSchedule(t *testing.T) {
	managed := Chain{Mode: ChainModeNode, Managed: true}
	cases := []struct {
		name       string
		chain      Chain
		tier       NodeTier
		wantTier   NodeTier
		wantWindow time.Duration
	}{
		{"managed T1", managed, NodeTierHigh, NodeTierHigh, 180 * time.Second},
		{"managed T2", managed, NodeTierNormal, NodeTierNormal, 900 * time.Second},
		{"managed T3 scheduled T2", managed, NodeTierBad, NodeTierNormal, 900 * time.Second},
		{"unknown tier falls back T2", managed, NodeTier(0), NodeTierNormal, 900 * time.Second},
	}
	for _, tc := range cases {
		if got := NodeChainCandidateSampleTTL(tc.chain, tc.tier); got != tc.wantWindow {
			t.Errorf("%s: TTL = %v, want %v", tc.name, got, tc.wantWindow)
		}
		if got := NodeChainSchedulingTier(tc.chain, tc.tier); got != tc.wantTier {
			t.Errorf("%s: scheduling tier = %v, want %v", tc.name, got, tc.wantTier)
		}
	}
}

// TestNodeChainOutboundCostReservesMaxHops: the reservation is always
// candidate_limit x max_hops, never reduced by a shorter stored/selected Hops
// view (the input hops are read-only for auto/node chains).
func TestNodeChainOutboundCostReservesMaxHops(t *testing.T) {
	short := Chain{Mode: ChainModeNode, Hops: []NodeKey{"nk_l"}, MinHops: 4, MaxHops: 4, CandidateLimit: 16}
	empty := Chain{Mode: ChainModeNode, MaxHops: 4, CandidateLimit: 16}
	if got := NodeChainOutboundCost(short); got != 64 {
		t.Fatalf("short stored hops cost = %d, want 64", got)
	}
	if got := NodeChainOutboundCost(empty); got != 64 {
		t.Fatalf("empty hops cost = %d, want 64", got)
	}
	if got := NodeChainOutboundCost(Chain{Mode: ChainModeNode, MaxHops: 2, CandidateLimit: 4}); got != 8 {
		t.Fatalf("managed cost = %d, want 8", got)
	}
}
