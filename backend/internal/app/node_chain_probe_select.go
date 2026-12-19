package app

import (
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeChainMaxProbeCandidates is the per-chain, per-round candidate probe
// budget. It never changes the candidate set, slots or candidate_limit; it
// only decides which candidates receive a real probe this round.
const nodeChainMaxProbeCandidates = 2

// nodeChainProbeSelection is the pure outcome of choosing which usable
// candidates to probe.
type nodeChainProbeSelection struct {
	probes           []domain.ChainCandidate
	currentPathKey   string
	skippedCooldown  int
	skippedBudget    int
	cooldownPathKeys map[string]bool
	earliestCooldown time.Time
}

type nodeChainCandidateWithHealth struct {
	cand   domain.ChainCandidate
	health domain.ChainCandidateHealth
	ok     bool
}

func nodeChainCandidateHealthFor(c domain.ChainCandidate, health domain.PathHealthIndex) (domain.ChainCandidateHealth, bool) {
	if h, ok := health[c.PathKey]; ok {
		return h, true
	}
	h := c.Health
	if h.State != "" || h.CheckedAt != nil || h.SampleCount > 0 || h.ConsecutiveFailures > 0 ||
		h.CooldownUntil != nil || h.EWMAms > 0 || h.LatencyMS != nil {
		return h, true
	}
	return h, false
}

// nodeChainCandidateCooldownUntil returns when a candidate's failure cooldown
// expires. It supports persisted CooldownUntil and older rows that only carry
// ConsecutiveFailures + CheckedAt.
func nodeChainCandidateCooldownUntil(h domain.ChainCandidateHealth, interval, staleAfter time.Duration) (time.Time, bool) {
	if h.CooldownUntil != nil {
		return *h.CooldownUntil, true
	}
	if h.ConsecutiveFailures > 0 && h.CheckedAt != nil {
		cd := domain.NodeChainCandidateCooldown(interval, h.ConsecutiveFailures, staleAfter)
		if cd > 0 {
			return h.CheckedAt.Add(cd), true
		}
	}
	return time.Time{}, false
}

func nodeChainCandidateInCooldown(h domain.ChainCandidateHealth, now time.Time, interval, staleAfter time.Duration) bool {
	until, ok := nodeChainCandidateCooldownUntil(h, interval, staleAfter)
	return ok && now.Before(until)
}

func findUsableNodeChainCandidate(usable []domain.ChainCandidate, pathKey string) (domain.ChainCandidate, bool) {
	if pathKey == "" {
		return domain.ChainCandidate{}, false
	}
	for _, c := range usable {
		if c.PathKey == pathKey {
			return c, true
		}
	}
	return domain.ChainCandidate{}, false
}

// currentNodeChainCandidate resolves the reader-provided current path key and
// validates that it still exists among the usable candidates and is not down.
func currentNodeChainCandidate(usable []domain.ChainCandidate, health domain.PathHealthIndex, currentPathKey string) (domain.ChainCandidate, bool) {
	cand, ok := findUsableNodeChainCandidate(usable, currentPathKey)
	if !ok {
		return domain.ChainCandidate{}, false
	}
	h, has := nodeChainCandidateHealthFor(cand, health)
	if has && h.State == domain.HealthDown {
		return domain.ChainCandidate{}, false
	}
	return cand, true
}

func nodeChainCandidateExploration(h domain.ChainCandidateHealth, ok bool, now time.Time, staleAfter time.Duration) bool {
	if !ok || h.CheckedAt == nil {
		return true
	}
	if staleAfter <= 0 {
		return true
	}
	return now.Sub(*h.CheckedAt) >= staleAfter
}

func nodeChainExplorationOlder(a, b nodeChainCandidateWithHealth) bool {
	// Missing CheckedAt is the oldest; otherwise earlier is older; ties break
	// deterministically by slot then path key.
	an, bn := !a.ok || a.health.CheckedAt == nil, !b.ok || b.health.CheckedAt == nil
	if an != bn {
		return an
	}
	if !an && !a.health.CheckedAt.Equal(*b.health.CheckedAt) {
		return a.health.CheckedAt.Before(*b.health.CheckedAt)
	}
	if a.cand.Slot != b.cand.Slot {
		return a.cand.Slot < b.cand.Slot
	}
	return a.cand.PathKey < b.cand.PathKey
}

func nodeChainCandidateBetter(a, b nodeChainCandidateWithHealth) bool {
	as, am := domain.NodeChainCandidateScore(a.health, a.ok)
	bs, bm := domain.NodeChainCandidateScore(b.health, b.ok)
	if as != bs {
		return as < bs
	}
	if am != bm {
		return am
	}
	if a.cand.Slot != b.cand.Slot {
		return a.cand.Slot < b.cand.Slot
	}
	return a.cand.PathKey < b.cand.PathKey
}

// selectNodeChainProbeSet chooses at most budget candidates to probe from the
// usable set. Selection rules:
//   - slot 1: the current selected candidate when it is usable and not down
//     (even when degraded and in cooldown); otherwise the best scoring probeable
//     candidate (best challenger);
//   - following slots: an exploration slot picks the oldest untested or aged
//     candidate (CheckedAt nil or age >= staleAfter), excluding already chosen
//     candidates; when none is aged, the best scoring challenger is chosen.
//
// Candidates in failure cooldown are excluded unless they are the current
// candidate and not down. The returned cooldownPathKeys lets the caller keep
// those candidates' Stale flag unchanged, while budget-skipped candidates are
// still marked by the existing stale rule.
func selectNodeChainProbeSet(
	usable []domain.ChainCandidate,
	health domain.PathHealthIndex,
	currentPathKey string,
	now time.Time,
	tierInterval time.Duration,
	staleAfter time.Duration,
	budget int,
) nodeChainProbeSelection {
	sel := nodeChainProbeSelection{
		currentPathKey:   currentPathKey,
		cooldownPathKeys: map[string]bool{},
	}
	current, currentOK := currentNodeChainCandidate(usable, health, currentPathKey)
	if currentOK {
		sel.currentPathKey = current.PathKey
	}

	probeable := make([]nodeChainCandidateWithHealth, 0, len(usable))
	for _, cand := range usable {
		h, ok := nodeChainCandidateHealthFor(cand, health)
		if nodeChainCandidateInCooldown(h, now, tierInterval, staleAfter) {
			isCurrent := currentOK && cand.PathKey == current.PathKey
			if !isCurrent {
				sel.cooldownPathKeys[cand.PathKey] = true
				sel.skippedCooldown++
				if until, has := nodeChainCandidateCooldownUntil(h, tierInterval, staleAfter); has {
					if sel.earliestCooldown.IsZero() || until.Before(sel.earliestCooldown) {
						sel.earliestCooldown = until
					}
				}
				continue
			}
		}
		probeable = append(probeable, nodeChainCandidateWithHealth{cand: cand, health: h, ok: ok})
	}

	if budget <= 0 || len(probeable) == 0 {
		sel.skippedBudget = len(probeable)
		return sel
	}
	if budget > len(probeable) {
		budget = len(probeable)
	}
	// The local budget constant is the per-round cap; callers may pass a
	// smaller budget for tests.
	if budget > nodeChainMaxProbeCandidates {
		budget = nodeChainMaxProbeCandidates
	}

	selected := make(map[string]bool, budget)
	add := func(c nodeChainCandidateWithHealth) {
		sel.probes = append(sel.probes, c.cand)
		selected[c.cand.PathKey] = true
	}

	// Slot 1: the current candidate when valid; otherwise the best probeable
	// challenger.
	if currentOK {
		if c, ok := findNodeChainProbeable(probeable, current.PathKey); ok {
			add(c)
		}
	}
	if len(sel.probes) == 0 {
		if best, ok := bestNodeChainProbeable(probeable, selected); ok {
			add(best)
		}
	}

	// Remaining slots: exploration (oldest untested/aged) first, else best
	// scoring challenger. Excludes already selected candidates.
	for len(sel.probes) < budget {
		var explore []nodeChainCandidateWithHealth
		for _, c := range probeable {
			if selected[c.cand.PathKey] {
				continue
			}
			if nodeChainCandidateExploration(c.health, c.ok, now, staleAfter) {
				explore = append(explore, c)
			}
		}
		if len(explore) > 0 {
			pick := explore[0]
			for _, c := range explore[1:] {
				if nodeChainExplorationOlder(c, pick) {
					pick = c
				}
			}
			add(pick)
			continue
		}
		best, ok := bestNodeChainProbeable(probeable, selected)
		if !ok {
			break
		}
		add(best)
	}
	sel.skippedBudget = len(probeable) - len(sel.probes)
	return sel
}

func findNodeChainProbeable(list []nodeChainCandidateWithHealth, pathKey string) (nodeChainCandidateWithHealth, bool) {
	for _, c := range list {
		if c.cand.PathKey == pathKey {
			return c, true
		}
	}
	return nodeChainCandidateWithHealth{}, false
}

func bestNodeChainProbeable(list []nodeChainCandidateWithHealth, selected map[string]bool) (nodeChainCandidateWithHealth, bool) {
	var best nodeChainCandidateWithHealth
	have := false
	for _, c := range list {
		if selected[c.cand.PathKey] {
			continue
		}
		if !have || nodeChainCandidateBetter(c, best) {
			best = c
			have = true
		}
	}
	return best, have
}
