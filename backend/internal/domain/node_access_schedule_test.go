package domain

import (
	"fmt"
	"testing"
	"time"
)

func TestNodeAccessTierIntervalsAndTicks(t *testing.T) {
	intervals := map[NodeTier]time.Duration{
		NodeTierT1:  60 * time.Second,
		NodeTierT2:  300 * time.Second,
		NodeTierT3:  900 * time.Second,
		NodeTier(0): 300 * time.Second,
	}
	for tier, want := range intervals {
		if got := NodeAccessTierInterval(tier); got != want {
			t.Errorf("NodeAccessTierInterval(%v) = %v, want %v", tier, got, want)
		}
	}
	ticks := map[NodeTier]time.Duration{
		NodeTierT1:  10 * time.Second,
		NodeTierT2:  10 * time.Second,
		NodeTierT3:  900 * time.Second,
		NodeTier(0): 10 * time.Second,
	}
	for tier, want := range ticks {
		if got := NodeAccessTierTick(tier); got != want {
			t.Errorf("NodeAccessTierTick(%v) = %v, want %v", tier, got, want)
		}
	}
	if NodeAccessTierT1Interval/NodeAccessTierT1Tick < 2 {
		t.Fatal("T1 tick must be much smaller than its semantic interval")
	}
}

// TestNodeAccessProbeSlotsDeterministicAndBounded checks the deterministic
// per-landing probe bucket: stable across calls, bounded to [0, slots), and
// consistent with NodeAccessProbeSlotMatches' tick-index math.
func TestNodeAccessProbeSlotsDeterministicAndBounded(t *testing.T) {
	interval := NodeAccessTierT2Interval
	tick := NodeAccessTierT2Tick
	slots := int(interval / tick)
	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	baseTick := base.UnixNano() / int64(tick)

	seen := map[int]bool{}
	for i := 1; i <= 200; i++ {
		landing := NodeKey(fmt.Sprintf("nk_landing_%03d", i))
		slot := NodeAccessProbeSlot(landing, interval, tick)
		if slot < 0 || slot >= slots {
			t.Fatalf("slot for %s = %d, want 0..%d", landing, slot, slots-1)
		}
		for call := 0; call < 2; call++ {
			if again := NodeAccessProbeSlot(landing, interval, tick); again != slot {
				t.Fatalf("slot for %s not deterministic: %d vs %d", landing, slot, again)
			}
		}
		seen[slot] = true

		// Slot math agrees with NodeAccessProbeSlotMatches: a tick whose
		// tick index is congruent to the bucket matches, the next tick does
		// not.
		targetTick := baseTick - baseTick%int64(slots) + int64(slot)
		at := time.Unix(0, targetTick*int64(tick)).UTC()
		if !NodeAccessProbeSlotMatches(landing, interval, tick, at) {
			t.Fatalf("slot %d for %s does not match tick %v", slot, landing, at)
		}
		if slots > 1 && NodeAccessProbeSlotMatches(landing, interval, tick, at.Add(tick)) {
			t.Fatalf("slot %d for %s also matches the next tick", slot, landing)
		}
	}
	if len(seen) < 5 {
		t.Fatalf("slot distribution too narrow: %d distinct slots", len(seen))
	}
	if NodeAccessProbeSlot("nk_l1", time.Second, 10*time.Second) != 0 {
		t.Fatal("single-slot interval must map to slot 0")
	}

	// Across one interval's ticks all buckets are covered and the landings
	// spread evenly over them.
	const landings = 600
	counts := make([]int, slots)
	for i := 0; i < landings; i++ {
		landing := NodeKey(fmt.Sprintf("nk_spread_%03d", i))
		counts[NodeAccessProbeSlot(landing, interval, tick)]++
	}
	mean := landings / slots
	for slot, count := range counts {
		if count == 0 {
			t.Fatalf("bucket %d received no landings", slot)
		}
		if count < mean/2 || count > mean*2 {
			t.Fatalf("bucket %d received %d landings, want near the mean %d", slot, count, mean)
		}
	}
}

func TestNodeAccessProbeDueBucketAndInterval(t *testing.T) {
	interval := NodeAccessTierT1Interval
	tick := NodeAccessTierT1Tick
	landing := NodeKey("nk_l1")
	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	slot := NodeAccessProbeSlot(landing, interval, tick)

	// Find the first matching tick at or after base.
	match := base
	for i := 0; i < int(interval/tick)+2 && !NodeAccessProbeSlotMatches(landing, interval, tick, match); i++ {
		match = match.Add(tick)
	}
	if !NodeAccessProbeSlotMatches(landing, interval, tick, match) {
		t.Fatal("no matching slot found")
	}
	if (match.UnixNano()/int64(tick))%int64(interval/tick) != int64(slot) {
		t.Fatalf("slot match mismatch at %v", match)
	}

	// Never probed: due exactly on a matching slot, not on other ticks.
	if !NodeAccessProbeDue(nil, landing, interval, tick, match) {
		t.Fatal("never-probed landing not due at matching slot")
	}
	if NodeAccessProbeDue(nil, landing, interval, tick, match.Add(tick)) {
		t.Fatal("never-probed landing due off-slot")
	}
	var zero time.Time
	if !NodeAccessProbeDue(&zero, landing, interval, tick, match) {
		t.Fatal("zero last probe start should be treated as never probed")
	}

	// Last probe start = match: due at match+interval, not earlier.
	last := match
	if NodeAccessProbeDue(&last, landing, interval, tick, match.Add(interval-tick)) {
		t.Fatal("landing due before interval elapsed")
	}
	if !NodeAccessProbeDue(&last, landing, interval, tick, match.Add(interval)) {
		t.Fatal("landing not due at next slot after interval")
	}
	// The same landing key gives the same slot across calls (restart-stable).
	if NodeAccessProbeSlot(landing, interval, tick) != slot {
		t.Fatal("slot changed across calls")
	}
}

// TestNodeAccessProbeActualIntervalOnTickGrid simulates a tick loop and asserts
// the actual probe spacing for T1 is the semantic 60s period quantized to the
// 10s tick (never 120s), and that first probes spread across slots.
func TestNodeAccessProbeActualIntervalOnTickGrid(t *testing.T) {
	interval := NodeAccessTierT1Interval
	tick := NodeAccessTierT1Tick
	start := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	landing := NodeKey("nk_l1")
	var last *time.Time
	var probeTimes []time.Time
	now := start
	for step := 0; step < int(3*interval/tick)+2; step++ {
		if NodeAccessProbeDue(last, landing, interval, tick, now) {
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
	// Landings with different keys get different first-probe offsets.
	offsets := map[time.Duration]bool{}
	for i := 0; i < 30; i++ {
		key := NodeKey(fmt.Sprintf("nk_landing_%02d", i))
		var l *time.Time
		clock := start
		for step := 0; step < int(interval/tick); step++ {
			if NodeAccessProbeDue(l, key, interval, tick, clock) {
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

// TestNodeAccessProbeDueToleratesLateStartAndMissedTicks covers the two ways a
// real tick loop differs from an ideal one. A probe starts a little after its
// slot boundary, and a tick can be skipped when the previous round overruns.
// Neither may stretch the period to two intervals.
func TestNodeAccessProbeDueToleratesLateStartAndMissedTicks(t *testing.T) {
	for _, tc := range []struct {
		name           string
		interval, tick time.Duration
	}{
		{"T1", NodeAccessTierT1Interval, NodeAccessTierT1Tick},
		{"T2", NodeAccessTierT2Interval, NodeAccessTierT2Tick},
	} {
		t.Run(tc.name, func(t *testing.T) {
			interval, tick := tc.interval, tc.tick
			landing := NodeKey("nk_l1")
			base := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
			slot := base
			for !NodeAccessProbeSlotMatches(landing, interval, tick, slot) {
				slot = slot.Add(tick)
			}

			// The probe started 40ms after its slot boundary. It is due again on
			// the next boundary, which is 40ms short of a full interval later.
			started := slot.Add(40 * time.Millisecond)
			next := slot.Add(interval)
			if !NodeAccessProbeDue(&started, landing, interval, tick, next.Add(5*time.Millisecond)) {
				t.Fatal("landing not due on the next slot boundary after a late start")
			}
			// Not due anywhere inside its own cycle.
			for at := started; at.Before(next); at = at.Add(tick) {
				if NodeAccessProbeDue(&started, landing, interval, tick, at) {
					t.Fatalf("landing due again at +%v, inside the same cycle", at.Sub(started))
				}
			}

			// The tick on the boundary never ran. The landing is still due on
			// the following ticks instead of waiting for the next slot match.
			for missed := 1; missed <= 3; missed++ {
				at := next.Add(time.Duration(missed) * tick)
				if !NodeAccessProbeDue(&started, landing, interval, tick, at) {
					t.Fatalf("landing not due %d tick(s) after a missed slot", missed)
				}
			}

			// A catch-up probe that started late in the cycle does not shift the
			// schedule: the landing is due again on its next boundary, as long
			// as half an interval has passed.
			late := next.Add(2 * tick)
			if !NodeAccessProbeDue(&late, landing, interval, tick, next.Add(interval)) {
				t.Fatal("landing not due on its slot after a catch-up probe")
			}

			// A probe that started just before a boundary (manual probe, forced
			// first probe) is not repeated at that boundary.
			offSlot := next.Add(-tick / 2)
			if NodeAccessProbeDue(&offSlot, landing, interval, tick, next) {
				t.Fatal("landing due again within half an interval of an off-slot probe")
			}
			if !NodeAccessProbeDue(&offSlot, landing, interval, tick, offSlot.Add(interval/2).Add(tick)) {
				t.Fatal("landing not due half an interval after an off-slot probe")
			}
		})
	}
}

// TestNodeAccessProbeRealPeriodWithJitter simulates a tick loop whose probes
// start a few milliseconds after each tick and asserts the measured period
// stays one interval, not two.
func TestNodeAccessProbeRealPeriodWithJitter(t *testing.T) {
	interval, tick := NodeAccessTierT2Interval, NodeAccessTierT2Tick
	start := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 40; i++ {
		landing := NodeKey(fmt.Sprintf("nk_landing_%02d", i))
		var last *time.Time
		var starts []time.Time
		for step := 0; step < int(6*interval/tick); step++ {
			// The due check runs a few ms into the tick; the probe itself starts
			// later still, after the round snapshot was loaded.
			now := start.Add(time.Duration(step) * tick).Add(3 * time.Millisecond)
			if NodeAccessProbeDue(last, landing, interval, tick, now) {
				at := now.Add(35 * time.Millisecond)
				last = &at
				starts = append(starts, at)
			}
		}
		if len(starts) < 5 {
			t.Fatalf("landing %s probed %d times in six intervals, want at least 5", landing, len(starts))
		}
		for i := 1; i < len(starts); i++ {
			if gap := starts[i].Sub(starts[i-1]); gap != interval {
				t.Fatalf("landing %s probe gap %v, want %v", landing, gap, interval)
			}
		}
	}
}

// TestNodeAccessProbeCycle pins the cycle index used by NodeAccessProbeDue: a
// cycle starts on the landing's own bucket boundary and lasts one interval.
func TestNodeAccessProbeCycle(t *testing.T) {
	interval, tick := NodeAccessTierT1Interval, NodeAccessTierT1Tick
	slots := int64(interval / tick)
	landing := NodeKey("nk_l1")
	base := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	boundary := base
	for !NodeAccessProbeSlotMatches(landing, interval, tick, boundary) {
		boundary = boundary.Add(tick)
	}
	slot := int64(NodeAccessProbeSlot(landing, interval, tick))
	boundaryTick := boundary.UnixNano() / int64(tick)
	if boundaryTick%slots != slot {
		t.Fatalf("boundary tick %d is not in bucket %d", boundaryTick%slots, slot)
	}
	wantCycle := (boundaryTick - slot) / slots
	if got := nodeAccessProbeCycle(landing, interval, tick, boundary); got != wantCycle {
		t.Fatalf("cycle at bucket boundary = %d, want %d", got, wantCycle)
	}
	// The last tick of the cycle is still the same cycle...
	if got := nodeAccessProbeCycle(landing, interval, tick, boundary.Add(interval-tick)); got != wantCycle {
		t.Fatalf("cycle at end of interval = %d, want %d", got, wantCycle)
	}
	// ...the tick before the boundary belongs to the previous cycle...
	if got := nodeAccessProbeCycle(landing, interval, tick, boundary.Add(-tick)); got != wantCycle-1 {
		t.Fatalf("cycle before boundary = %d, want %d", got, wantCycle-1)
	}
	// ...and the next boundary opens the following cycle.
	if got := nodeAccessProbeCycle(landing, interval, tick, boundary.Add(interval)); got != wantCycle+1 {
		t.Fatalf("cycle at next boundary = %d, want %d", got, wantCycle+1)
	}
	// The index is monotonic over time.
	prev := nodeAccessProbeCycle(landing, interval, tick, boundary.Add(-2*interval))
	for at := boundary.Add(-2 * interval); !at.After(boundary.Add(2 * interval)); at = at.Add(tick) {
		cur := nodeAccessProbeCycle(landing, interval, tick, at)
		if cur < prev {
			t.Fatalf("cycle went backwards at %v: %d < %d", at, cur, prev)
		}
		prev = cur
	}
}

func TestNodeAccessCandidateCooldown(t *testing.T) {
	interval := NodeAccessTierT2Interval
	staleAfter := 900 * time.Second
	// Without the staleAfter cap the backoff grows exponentially up to 30m.
	e1 := NodeAccessCandidateCooldown(interval, 1, 0)
	e2 := NodeAccessCandidateCooldown(interval, 2, 0)
	e3 := NodeAccessCandidateCooldown(interval, 3, 0)
	if e1 <= 0 || e2 <= e1 || e3 <= e2 {
		t.Fatalf("cooldown not increasing: %v %v %v", e1, e2, e3)
	}
	c1 := NodeAccessCandidateCooldown(interval, 1, staleAfter)
	c2 := NodeAccessCandidateCooldown(interval, 2, staleAfter)
	c3 := NodeAccessCandidateCooldown(interval, 3, staleAfter)
	if c1 <= 0 || c2 < c1 || c3 < c2 {
		t.Fatalf("capped cooldown not monotonic: %v %v %v", c1, c2, c3)
	}
	maxAllowed := staleAfter / 2
	if maxAllowed > NodeAccessCandidateCooldownMax {
		maxAllowed = NodeAccessCandidateCooldownMax
	}
	for _, d := range []time.Duration{c1, c2, c3, NodeAccessCandidateCooldown(interval, 9, staleAfter)} {
		if d > maxAllowed {
			t.Fatalf("cooldown %v exceeds min(30m, staleAfter/2)=%v", d, maxAllowed)
		}
	}
	if got := NodeAccessCandidateCooldown(interval, 0, staleAfter); got != 0 {
		t.Fatalf("zero failures cooldown = %v, want 0", got)
	}
	if got := NodeAccessCandidateCooldown(interval, -1, staleAfter); got != 0 {
		t.Fatalf("negative failures cooldown = %v, want 0", got)
	}
	// staleAfter <= 0 uses only the 30m cap.
	if got := NodeAccessCandidateCooldown(interval, 3, 0); got != NodeAccessCandidateCooldownMax {
		t.Fatalf("staleAfter<=0 cooldown = %v, want 30m cap %v", got, NodeAccessCandidateCooldownMax)
	}
	// T1 failures are capped by staleAfter/2 as well (min applies).
	if got := NodeAccessCandidateCooldown(NodeAccessTierT1Interval, 3, staleAfter); got > maxAllowed {
		t.Fatalf("T1 cooldown = %v, want <= %v", got, maxAllowed)
	}
}

func TestNodeAccessCandidateScoreExport(t *testing.T) {
	latA := int64(100)
	latB := int64(200)
	hA := NodeAccessPathHealth{State: HealthHealthy, LatencyMS: &latA, EWMAms: 100, SampleCount: 5}
	hB := NodeAccessPathHealth{State: HealthHealthy, LatencyMS: &latB, EWMAms: 200, SampleCount: 5}
	sa, ma := NodeAccessCandidateScore(hA, true)
	sb, mb := NodeAccessCandidateScore(hB, true)
	if !ma || !mb {
		t.Fatalf("measured flags = %v/%v, want both true", ma, mb)
	}
	if sa >= sb {
		t.Fatalf("scores a=%v b=%v, want lower latency lower score", sa, sb)
	}
	// Unmeasured sorts after measured on equal/absent data.
	su, mu := NodeAccessCandidateScore(NodeAccessPathHealth{State: HealthUnknown}, false)
	if mu {
		t.Fatalf("missing health reported measured: score=%v", su)
	}
	routes := []NodeRoute{{Key: "nk_land"}, {Key: "nk_a"}, {Key: "nk_b"}}
	health := HealthIndex{"nk_land": {State: HealthHealthy}, "nk_a": {State: HealthHealthy}, "nk_b": {State: HealthHealthy}}
	viaB := testPath("nk_land", "nk_b", "nk_land")
	viaA := testPath("nk_land", "nk_a", "nk_land")
	cands := []NodeAccessPath{viaB, viaA}
	ph := PathHealthIndex{viaB.Tag: hB, viaA.Tag: hA}
	chosen, ok := SelectNodeAccessCandidate(cands, ph, routes, health, "nk_land", NodeAccessSelection{}, time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC), 0, 0)
	if !ok || chosen.Tag != "p:nk_a/nk_land" {
		t.Fatalf("selection = %+v ok=%v, want p:nk_a/nk_land (consistent with score export)", chosen, ok)
	}
}

// TestNodeAccessCandidateSampleTTLFollowsSchedule pins the sample-validity rule
// to the actual tier probe cadence: T1 180s, T2 900s, a T3 (NodeTierBad)
// landing scheduled at the T2 cadence (900s) and unknown tiers falling back to
// T2. The global probe interval setting no longer changes this window.
func TestNodeAccessCandidateSampleTTLFollowsSchedule(t *testing.T) {
	cases := []struct {
		name       string
		tier       NodeTier
		wantTier   NodeTier
		wantWindow time.Duration
	}{
		{"T1", NodeTierHigh, NodeTierHigh, 180 * time.Second},
		{"T2", NodeTierNormal, NodeTierNormal, 900 * time.Second},
		{"T3 scheduled T2", NodeTierBad, NodeTierNormal, 900 * time.Second},
		{"unknown tier falls back T2", NodeTier(0), NodeTierNormal, 900 * time.Second},
	}
	for _, tc := range cases {
		if got := NodeAccessCandidateSampleTTL(tc.tier); got != tc.wantWindow {
			t.Errorf("%s: TTL = %v, want %v", tc.name, got, tc.wantWindow)
		}
		if got := NodeAccessSchedulingTier(tc.tier); got != tc.wantTier {
			t.Errorf("%s: scheduling tier = %v, want %v", tc.name, got, tc.wantTier)
		}
	}
}

// TestNodeAccessOutboundCost pins the reservation: it is always
// NodeAccessCandidateLimit x (NodeAccessMaxHops - 1) = 4 because hop 0 reuses
// the shared node outbound; there is no per-path shape that changes it.
func TestNodeAccessOutboundCost(t *testing.T) {
	if got := NodeAccessOutboundCost(); got != 4 {
		t.Fatalf("NodeAccessOutboundCost() = %d, want 4", got)
	}
	if got := NodeAccessOutboundCost(); got != NodeAccessCandidateLimit*(NodeAccessMaxHops-1) {
		t.Fatalf("NodeAccessOutboundCost() = %d, want %d", got, NodeAccessCandidateLimit*(NodeAccessMaxHops-1))
	}
	if NodeAccessCandidateLimit != 4 || NodeAccessMaxHops != 2 {
		t.Fatalf("limits = %d/%d, want 4/2", NodeAccessCandidateLimit, NodeAccessMaxHops)
	}
}
