package app

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func selectTestCandidates(n int) []domain.ChainCandidate {
	out := make([]domain.ChainCandidate, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, domain.ChainCandidate{
			ChainID: 7,
			Slot:    i,
			Hops:    []domain.NodeKey{domain.NodeKey("nk_" + string(rune('a'+i))), "nk_l"},
			PathKey: "path-" + string(rune('a'+i)),
			Active:  true,
		})
	}
	return out
}

func selectTestHealth(slot int, lat int64, checked *time.Time) domain.ChainCandidateHealth {
	l := lat
	return domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &l, EWMAms: float64(lat),
		SampleCount: 5, SuccessCount: 5, CheckedAt: checked,
	}
}

func TestSelectNodeChainProbeSetSlot2ExcludesSlot1(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates(4)
	sel := selectNodeChainProbeSet(usable, domain.PathHealthIndex{}, usable[0].PathKey, now,
		domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 2 {
		t.Fatalf("probes = %d, want 2", len(sel.probes))
	}
	if sel.probes[0].PathKey != usable[0].PathKey {
		t.Fatalf("slot 1 = %s, want current %s", sel.probes[0].PathKey, usable[0].PathKey)
	}
	if sel.probes[1].PathKey == sel.probes[0].PathKey {
		t.Fatalf("slot 2 duplicated slot 1: %+v", sel.probes)
	}
	if sel.probes[1].PathKey != usable[1].PathKey {
		t.Fatalf("slot 2 = %s, want oldest-nil tie slot 1 %s", sel.probes[1].PathKey, usable[1].PathKey)
	}
	if sel.skippedBudget != 2 || sel.skippedCooldown != 0 {
		t.Fatalf("skips budget=%d cooldown=%d, want 2/0", sel.skippedBudget, sel.skippedCooldown)
	}
}

func TestSelectNodeChainProbeSetChallengerAndExploration(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates(4)
	recent := now.Add(-10 * time.Second)
	health := domain.PathHealthIndex{
		usable[0].PathKey: selectTestHealth(0, 100, &recent),
		usable[1].PathKey: selectTestHealth(1, 300, &recent),
		usable[2].PathKey: selectTestHealth(2, 50, &recent),
		usable[3].PathKey: selectTestHealth(3, 200, &recent),
	}
	// No candidate is stale: slot 2 picks the best scoring challenger (slot 2).
	sel := selectNodeChainProbeSet(usable, health, usable[0].PathKey, now,
		domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 2 || sel.probes[1].PathKey != usable[2].PathKey {
		t.Fatalf("challenger probes = %+v, want slot0 + best challenger slot2", sel.probes)
	}

	// Exploration rotates: after each round only the probed candidates are
	// refreshed; every non-current candidate must be probed within a bounded
	// number of rounds and the best challenger must not be starved.
	health = domain.PathHealthIndex{}
	seen := map[string]int{}
	for round := 0; round < 6; round++ {
		sel = selectNodeChainProbeSet(usable, health, usable[0].PathKey, now,
			domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
		if len(sel.probes) != 2 {
			t.Fatalf("round %d probes = %d, want 2", round, len(sel.probes))
		}
		if sel.probes[0].PathKey != usable[0].PathKey {
			t.Fatalf("round %d slot1 = %s, want current", round, sel.probes[0].PathKey)
		}
		for _, c := range sel.probes {
			seen[c.PathKey]++
			h := selectTestHealth(c.Slot, 100, &now)
			health[c.PathKey] = h
		}
		now = now.Add(domain.NodeChainTierT2Interval)
	}
	for _, c := range usable {
		if seen[c.PathKey] == 0 {
			t.Fatalf("candidate %s was never probed in %d rounds (seen=%v)", c.PathKey, 6, seen)
		}
	}
	// Current is probed every round; non-current candidates share slot 2.
	if seen[usable[0].PathKey] != 6 {
		t.Fatalf("current probed %d times, want 6", seen[usable[0].PathKey])
	}
	if seen[usable[1].PathKey] == 0 {
		t.Fatalf("best challenger starved: %v", seen)
	}

	// Aged candidate wins the exploration slot over a recently probed one.
	old := now.Add(-1000 * time.Second)
	recent = now.Add(-10 * time.Second)
	health = domain.PathHealthIndex{
		usable[0].PathKey: selectTestHealth(0, 100, &recent),
		usable[1].PathKey: selectTestHealth(1, 100, &old),
		usable[2].PathKey: selectTestHealth(2, 10, &recent),
		usable[3].PathKey: selectTestHealth(3, 200, &recent),
	}
	sel = selectNodeChainProbeSet(usable, health, usable[0].PathKey, now,
		domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 2 || sel.probes[1].PathKey != usable[1].PathKey {
		t.Fatalf("aged exploration probes = %+v, want slot1 (oldest)", sel.probes)
	}
}

func TestSelectNodeChainProbeSetCooldownAndStaleSet(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates(4)
	until := now.Add(2 * time.Minute)
	old := now.Add(-60 * time.Second)
	degradedCooldown := domain.ChainCandidateHealth{
		State: domain.HealthDegraded, ConsecutiveFailures: 1, CooldownUntil: &until, CheckedAt: &old, Stale: true,
	}
	downCooldown := domain.ChainCandidateHealth{
		State: domain.HealthDown, ConsecutiveFailures: 3, CooldownUntil: &until, CheckedAt: &old,
	}
	// Legacy row: no CooldownUntil but failures + CheckedAt imply cooldown.
	legacy := domain.ChainCandidateHealth{
		State: domain.HealthDegraded, ConsecutiveFailures: 1, CheckedAt: &old,
	}
	healthy := selectTestHealth(3, 50, nil)
	health := domain.PathHealthIndex{
		usable[0].PathKey: degradedCooldown,
		usable[1].PathKey: downCooldown,
		usable[2].PathKey: legacy,
		usable[3].PathKey: healthy,
	}
	// Current candidate degraded + in cooldown is still probed (non-down).
	sel := selectNodeChainProbeSet(usable, health, usable[0].PathKey, now,
		domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 2 || sel.probes[0].PathKey != usable[0].PathKey {
		t.Fatalf("current degraded bypass probes = %+v", sel.probes)
	}
	if !sel.cooldownPathKeys[usable[1].PathKey] || !sel.cooldownPathKeys[usable[2].PathKey] {
		t.Fatalf("cooldown path keys = %v, want down + legacy", sel.cooldownPathKeys)
	}
	if sel.cooldownPathKeys[usable[0].PathKey] || sel.cooldownPathKeys[usable[3].PathKey] {
		t.Fatalf("unexpected cooldown keys: %v", sel.cooldownPathKeys)
	}
	if sel.skippedCooldown != 2 {
		t.Fatalf("skippedCooldown = %d, want 2", sel.skippedCooldown)
	}
	if sel.earliestCooldown.IsZero() {
		t.Fatal("earliestCooldown not reported")
	}

	// Current candidate down is invalid: it falls back to the best probeable
	// challenger and stays excluded by cooldown.
	sel = selectNodeChainProbeSet(usable, health, usable[1].PathKey, now,
		domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 1 || sel.probes[0].PathKey != usable[3].PathKey {
		t.Fatalf("down current probes = %+v, want only healthy slot3", sel.probes)
	}
	if sel.skippedCooldown != 3 {
		t.Fatalf("skippedCooldown = %d, want 3", sel.skippedCooldown)
	}

	// All candidates in cooldown: zero probes, all keys reported.
	allCD := domain.PathHealthIndex{}
	for _, c := range usable {
		h := selectTestHealth(c.Slot, 50, &old)
		h.State = domain.HealthDown
		h.ConsecutiveFailures = 3
		h.CooldownUntil = &until
		allCD[c.PathKey] = h
	}
	sel = selectNodeChainProbeSet(usable, allCD, usable[0].PathKey, now,
		domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 0 {
		t.Fatalf("all-cooldown probes = %+v, want none", sel.probes)
	}
	if sel.skippedCooldown != 4 || len(sel.cooldownPathKeys) != 4 {
		t.Fatalf("all-cooldown skipped=%d keys=%v, want 4", sel.skippedCooldown, sel.cooldownPathKeys)
	}
	if sel.earliestCooldown.IsZero() || sel.earliestCooldown.After(until) {
		t.Fatalf("earliestCooldown = %v, want <= %v", sel.earliestCooldown, until)
	}

	// Cooldown expiry: the same candidate becomes probeable again.
	later := now.Add(8 * time.Minute)
	sel = selectNodeChainProbeSet(usable, health, usable[0].PathKey, later,
		domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 2 || sel.skippedCooldown != 0 {
		t.Fatalf("after cooldown probes=%+v skipped=%d, want 2/0", sel.probes, sel.skippedCooldown)
	}
}

func TestSelectNodeChainProbeSetBudgetAndFallback(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	usable := selectTestCandidates(4)
	recent := now.Add(-10 * time.Second)
	health := domain.PathHealthIndex{
		usable[0].PathKey: selectTestHealth(0, 300, &recent),
		usable[1].PathKey: selectTestHealth(1, 20, &recent),
		usable[2].PathKey: selectTestHealth(2, 200, &recent),
		usable[3].PathKey: selectTestHealth(3, 100, &recent),
	}
	// Missing current path falls back to the best scoring probeable candidate.
	sel := selectNodeChainProbeSet(usable, health, "does-not-exist", now,
		domain.NodeChainTierT2Interval, 900*time.Second, nodeChainMaxProbeCandidates)
	if len(sel.probes) != 2 || sel.probes[0].PathKey != usable[1].PathKey {
		t.Fatalf("fallback probes = %+v, want best slot1 first", sel.probes)
	}
	// Budget 1 probes only slot 1; the rest are budget-skipped.
	sel = selectNodeChainProbeSet(usable, health, usable[0].PathKey, now,
		domain.NodeChainTierT2Interval, 900*time.Second, 1)
	if len(sel.probes) != 1 || sel.probes[0].PathKey != usable[0].PathKey {
		t.Fatalf("budget 1 probes = %+v", sel.probes)
	}
	if sel.skippedBudget != 3 {
		t.Fatalf("budget 1 skippedBudget = %d, want 3", sel.skippedBudget)
	}
	// Budget 0 probes nothing and reports the probeable set as skipped.
	sel = selectNodeChainProbeSet(usable, health, usable[0].PathKey, now,
		domain.NodeChainTierT2Interval, 900*time.Second, 0)
	if len(sel.probes) != 0 || sel.skippedBudget != 4 {
		t.Fatalf("budget 0 probes=%+v skippedBudget=%d", sel.probes, sel.skippedBudget)
	}
}
