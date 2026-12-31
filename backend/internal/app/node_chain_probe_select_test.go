package app

import (
	"reflect"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// selectTestCandidates returns the standard four-path fixture: direct [L]
// followed by three single-relay paths. Tags are content tags:
// n:nk_l, p:nk_r1/nk_l, p:nk_r2/nk_l, p:nk_r3/nk_l.
func selectTestCandidates() []domain.NodeAccessPath {
	return []domain.NodeAccessPath{
		testPath("nk_l", "nk_l"),
		testPath("nk_l", "nk_r1", "nk_l"),
		testPath("nk_l", "nk_r2", "nk_l"),
		testPath("nk_l", "nk_r3", "nk_l"),
	}
}

func selectTestHealth(lat int64, checked *time.Time) domain.NodeAccessPathHealth {
	l := lat
	return domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &l, EWMAms: float64(lat),
		SampleCount: 5, SuccessCount: 5, CheckedAt: checked,
	}
}

func selectTestTags(probes []domain.NodeAccessPath) []string {
	out := make([]string, 0, len(probes))
	for _, p := range probes {
		out = append(out, p.Tag)
	}
	return out
}

// selectTestOrders returns the base slice plus every rotation and the reversed
// slice so selection tests can assert the outcome is independent of input order.
func selectTestOrders(base []domain.NodeAccessPath) [][]domain.NodeAccessPath {
	orders := make([][]domain.NodeAccessPath, 0, len(base)+1)
	orders = append(orders, append([]domain.NodeAccessPath(nil), base...))
	rev := make([]domain.NodeAccessPath, len(base))
	for i := range base {
		rev[len(base)-1-i] = base[i]
	}
	orders = append(orders, rev)
	for shift := 1; shift < len(base); shift++ {
		rot := make([]domain.NodeAccessPath, 0, len(base))
		rot = append(rot, base[shift:]...)
		rot = append(rot, base[:shift]...)
		orders = append(orders, rot)
	}
	return orders
}

// selectProbeSetOrderIndependent runs the selection for every input order and
// asserts every order selects the same tags in the same order, returning the
// first selection.
func selectProbeSetOrderIndependent(t *testing.T, usable []domain.NodeAccessPath, health domain.PathHealthIndex, currentTag string, now time.Time, tierInterval, staleAfter time.Duration, budget int) nodeChainProbeSelection {
	t.Helper()
	var first nodeChainProbeSelection
	var firstTags []string
	for i, order := range selectTestOrders(usable) {
		sel := selectNodeChainProbeSet(order, health, currentTag, now, tierInterval, staleAfter, budget)
		tags := selectTestTags(sel.probes)
		if i == 0 {
			first, firstTags = sel, tags
			continue
		}
		if !reflect.DeepEqual(tags, firstTags) {
			t.Fatalf("input order %d changed probes: got %v, want %v", i, tags, firstTags)
		}
		if sel.currentTag != first.currentTag || sel.skippedCooldown != first.skippedCooldown ||
			sel.skippedBudget != first.skippedBudget || !reflect.DeepEqual(sel.cooldownTags, first.cooldownTags) {
			t.Fatalf("input order %d changed selection metadata: got %+v, want %+v", i, sel, first)
		}
	}
	return first
}

func TestSelectNodeAccessProbeSetCurrentPlusExploration(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates()
	sel := selectProbeSetOrderIndependent(t, usable, domain.PathHealthIndex{}, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 2 {
		t.Fatalf("probes = %d, want 2", len(sel.probes))
	}
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r1/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("probes = %v, want %v", got, want)
	}
	if sel.currentTag != "n:nk_l" {
		t.Fatalf("currentTag = %q, want n:nk_l", sel.currentTag)
	}
	if sel.skippedBudget != 2 || sel.skippedCooldown != 0 {
		t.Fatalf("skips budget=%d cooldown=%d, want 2/0", sel.skippedBudget, sel.skippedCooldown)
	}
	if len(sel.cooldownTags) != 0 {
		t.Fatalf("cooldownTags = %v, want none", sel.cooldownTags)
	}
}

func TestSelectNodeAccessProbeSetChallengerAndExploration(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates()
	recent := now.Add(-10 * time.Second)
	health := domain.PathHealthIndex{
		"n:nk_l":       selectTestHealth(100, &recent),
		"p:nk_r1/nk_l": selectTestHealth(300, &recent),
		"p:nk_r2/nk_l": selectTestHealth(50, &recent),
		"p:nk_r3/nk_l": selectTestHealth(200, &recent),
	}
	// No path is stale: slot 2 picks the best scoring challenger (r2, 50ms).
	sel := selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r2/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("challenger probes = %v, want %v", got, want)
	}

	// Exploration rotates: after each round only the probed paths are
	// refreshed; every non-current path must be probed within a bounded
	// number of rounds and the best challenger must not be starved. With a
	// 900s staleness window the exploration slot visits r1, r2, r3, r1, r2,
	// r3 across six 300s rounds.
	health = domain.PathHealthIndex{}
	seen := map[string]int{}
	now = time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	wantRounds := [][]string{
		{"n:nk_l", "p:nk_r1/nk_l"},
		{"n:nk_l", "p:nk_r2/nk_l"},
		{"n:nk_l", "p:nk_r3/nk_l"},
		{"n:nk_l", "p:nk_r1/nk_l"},
		{"n:nk_l", "p:nk_r2/nk_l"},
		{"n:nk_l", "p:nk_r3/nk_l"},
	}
	for round := 0; round < 6; round++ {
		sel = selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
			domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
		if got := selectTestTags(sel.probes); !reflect.DeepEqual(got, wantRounds[round]) {
			t.Fatalf("round %d probes = %v, want %v", round, got, wantRounds[round])
		}
		for _, c := range sel.probes {
			seen[c.Tag]++
			checkedAt := now
			health[c.Tag] = selectTestHealth(100, &checkedAt)
		}
		now = now.Add(domain.NodeAccessTierT2Interval)
	}
	for _, c := range usable {
		if seen[c.Tag] == 0 {
			t.Fatalf("path %s was never probed in 6 rounds (seen=%v)", c.Tag, seen)
		}
	}
	// Current is probed every round; non-current paths share slot 2.
	if seen["n:nk_l"] != 6 {
		t.Fatalf("current probed %d times, want 6", seen["n:nk_l"])
	}
	for _, tag := range []string{"p:nk_r1/nk_l", "p:nk_r2/nk_l", "p:nk_r3/nk_l"} {
		if seen[tag] != 2 {
			t.Fatalf("relay %s probed %d times, want 2 (seen=%v)", tag, seen[tag], seen)
		}
	}

	// Aged path wins the exploration slot over a recently probed one.
	now = time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	old := now.Add(-1000 * time.Second)
	recent = now.Add(-10 * time.Second)
	health = domain.PathHealthIndex{
		"n:nk_l":       selectTestHealth(100, &recent),
		"p:nk_r1/nk_l": selectTestHealth(100, &old),
		"p:nk_r2/nk_l": selectTestHealth(10, &recent),
		"p:nk_r3/nk_l": selectTestHealth(200, &recent),
	}
	sel = selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r1/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("aged exploration probes = %v, want %v", got, want)
	}
}

func TestSelectNodeAccessProbeSetCooldownAndStaleSet(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates()
	until := now.Add(2 * time.Minute)
	old := now.Add(-60 * time.Second)
	degradedCooldown := domain.NodeAccessPathHealth{
		State: domain.HealthDegraded, ConsecutiveFailures: 1, CooldownUntil: &until, CheckedAt: &old, Stale: true,
	}
	downCooldown := domain.NodeAccessPathHealth{
		State: domain.HealthDown, ConsecutiveFailures: 3, CooldownUntil: &until, CheckedAt: &old,
	}
	// Legacy row: no CooldownUntil but failures + CheckedAt imply cooldown.
	legacy := domain.NodeAccessPathHealth{
		State: domain.HealthDegraded, ConsecutiveFailures: 1, CheckedAt: &old,
	}
	healthy := selectTestHealth(50, nil)
	health := domain.PathHealthIndex{
		"n:nk_l":       degradedCooldown,
		"p:nk_r1/nk_l": downCooldown,
		"p:nk_r2/nk_l": legacy,
		"p:nk_r3/nk_l": healthy,
	}
	// Current path degraded + in cooldown is still probed (non-down); the
	// remaining slot goes to the only probeable relay (r3).
	sel := selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r3/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("current degraded bypass probes = %v, want %v", got, want)
	}
	if !sel.cooldownTags["p:nk_r1/nk_l"] || !sel.cooldownTags["p:nk_r2/nk_l"] {
		t.Fatalf("cooldown tags = %v, want down + legacy relays", sel.cooldownTags)
	}
	if sel.cooldownTags["n:nk_l"] || sel.cooldownTags["p:nk_r3/nk_l"] {
		t.Fatalf("unexpected cooldown tags: %v", sel.cooldownTags)
	}
	if sel.skippedCooldown != 2 {
		t.Fatalf("skippedCooldown = %d, want 2", sel.skippedCooldown)
	}
	// The down relay's explicit CooldownUntil is the earliest expiry.
	if !sel.earliestCooldown.Equal(until) {
		t.Fatalf("earliestCooldown = %v, want %v", sel.earliestCooldown, until)
	}

	// Current path down is invalid: it falls back to the best probeable
	// challenger and stays excluded by cooldown.
	sel = selectProbeSetOrderIndependent(t, usable, health, "p:nk_r1/nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"p:nk_r3/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("down current probes = %v, want %v", got, want)
	}
	if sel.skippedCooldown != 3 {
		t.Fatalf("skippedCooldown = %d, want 3", sel.skippedCooldown)
	}

	// All paths in cooldown: zero probes, all tags reported.
	allCD := domain.PathHealthIndex{}
	for _, c := range usable {
		h := selectTestHealth(50, &old)
		h.State = domain.HealthDown
		h.ConsecutiveFailures = 3
		h.CooldownUntil = &until
		allCD[c.Tag] = h
	}
	sel = selectProbeSetOrderIndependent(t, usable, allCD, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 0 {
		t.Fatalf("all-cooldown probes = %+v, want none", sel.probes)
	}
	if sel.skippedCooldown != 4 || len(sel.cooldownTags) != 4 {
		t.Fatalf("all-cooldown skipped=%d tags=%v, want 4", sel.skippedCooldown, sel.cooldownTags)
	}
	if sel.earliestCooldown.IsZero() || sel.earliestCooldown.After(until) || !sel.earliestCooldown.Equal(until) {
		t.Fatalf("earliestCooldown = %v, want %v", sel.earliestCooldown, until)
	}

	// Cooldown expiry: the same paths become probeable again.
	later := now.Add(8 * time.Minute)
	sel = selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", later,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r3/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after cooldown probes = %v, want %v", got, want)
	}
	if sel.skippedCooldown != 0 {
		t.Fatalf("skippedCooldown after expiry = %d, want 0", sel.skippedCooldown)
	}
}

func TestSelectNodeAccessProbeSetBudgetAndFallback(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates()
	recent := now.Add(-10 * time.Second)
	health := domain.PathHealthIndex{
		"n:nk_l":       selectTestHealth(300, &recent),
		"p:nk_r1/nk_l": selectTestHealth(20, &recent),
		"p:nk_r2/nk_l": selectTestHealth(200, &recent),
		"p:nk_r3/nk_l": selectTestHealth(100, &recent),
	}
	// Missing current path falls back to the best scoring probeable path (r1),
	// then the best remaining challenger (r3).
	sel := selectProbeSetOrderIndependent(t, usable, health, "does-not-exist", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"p:nk_r1/nk_l", "p:nk_r3/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("fallback probes = %v, want %v", got, want)
	}
	// Budget 1 probes only the current path; the rest are budget-skipped.
	sel = selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, 1)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("budget 1 probes = %v, want %v", got, want)
	}
	if sel.skippedBudget != 3 {
		t.Fatalf("budget 1 skippedBudget = %d, want 3", sel.skippedBudget)
	}
	// Budget 0 probes nothing and reports the probeable set as skipped.
	sel = selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, 0)
	if len(sel.probes) != 0 || sel.skippedBudget != 4 {
		t.Fatalf("budget 0 probes=%+v skippedBudget=%d", sel.probes, sel.skippedBudget)
	}
}

// TestSelectNodeAccessProbeSetKeepsNearExpiryCurrentTransit pins design §7.2
// #2: when the runtime's current tag is a non-direct transit path whose sample
// is near expiry (still fresh, not in cooldown), the probe set MUST include
// that current path in the first slot. A direct current path in the same
// fixture would pick a relay challenger instead, proving the gate is the
// current-path rule and not stale-exploration ordering.
func TestSelectNodeAccessProbeSetKeepsNearExpiryCurrentTransit(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates()
	staleAfter := 900 * time.Second
	nearExpiry := now.Add(-(staleAfter - 60*time.Second))
	recent := now.Add(-10 * time.Second)
	health := domain.PathHealthIndex{
		"n:nk_l":       selectTestHealth(100, &recent),
		"p:nk_r1/nk_l": selectTestHealth(50, &recent),
		"p:nk_r2/nk_l": selectTestHealth(400, &nearExpiry),
		"p:nk_r3/nk_l": selectTestHealth(200, &recent),
	}
	current := "p:nk_r2/nk_l"
	sel := selectProbeSetOrderIndependent(t, usable, health, current, now,
		domain.NodeAccessTierT2Interval, staleAfter, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{current, "p:nk_r1/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("probes with near-expiry transit current = %v, want %v", got, want)
	}
	if sel.currentTag != current {
		t.Fatalf("currentTag = %q, want %q", sel.currentTag, current)
	}
	if sel.cooldownTags[current] {
		t.Fatalf("near-expiry current path marked in cooldown: %v", sel.cooldownTags)
	}
	if sel.skippedCooldown != 0 || sel.skippedBudget != 2 {
		t.Fatalf("skips budget=%d cooldown=%d, want 2/0", sel.skippedBudget, sel.skippedCooldown)
	}

	// Negative control: the same fixture with a direct current path does not
	// pick the near-expiry relay at all.
	sel = selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, staleAfter, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r1/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("probes with direct current = %v, want %v", got, want)
	}
}

// TestSelectNodeAccessProbeSetTieBreaksByDirectThenTag pins design §7.2 #3
// (R8): there is no slot field. Equal-scored/equally-aged paths break ties
// direct-first and then by content tag, independent of input slice order.
func TestSelectNodeAccessProbeSetTieBreaksByDirectThenTag(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates()

	// No current tag and no health: all paths are unmeasured, so the direct
	// path wins slot 1 (direct-first) and the tag-lowest relay wins slot 2.
	sel := selectProbeSetOrderIndependent(t, usable, domain.PathHealthIndex{}, "", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r1/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("tie-break probes = %v, want %v", got, want)
	}

	// Equal CheckedAt for every path: exploration breaks the tie direct-first
	// then by tag.
	old := now.Add(-1000 * time.Second)
	health := domain.PathHealthIndex{}
	for _, c := range usable {
		health[c.Tag] = selectTestHealth(100, &old)
	}
	sel = selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r1/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("equal-checked probes = %v, want %v", got, want)
	}

	// Equal scores and recent CheckedAt: the challenger tie breaks direct-first
	// then by tag (r1 before r2 before r3).
	recent := now.Add(-10 * time.Second)
	health = domain.PathHealthIndex{}
	for _, c := range usable {
		health[c.Tag] = selectTestHealth(100, &recent)
	}
	sel = selectProbeSetOrderIndependent(t, usable, health, "n:nk_l", now,
		domain.NodeAccessTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if got, want := selectTestTags(sel.probes), []string{"n:nk_l", "p:nk_r1/nk_l"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("equal-score probes = %v, want %v", got, want)
	}
}
