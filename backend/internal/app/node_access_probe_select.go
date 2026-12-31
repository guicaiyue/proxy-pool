package app

import (
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeChainMaxProbeCandidates is the per-landing, per-round path probe budget
// (number of paths probed per round, NOT a candidate slot). It never changes
// the candidate set; it only decides which paths receive a real probe this round.
const nodeChainMaxProbeCandidates = 2

// nodeChainProbeSelection is the pure outcome of choosing which usable
// candidates to probe.
type nodeChainProbeSelection struct {
	probes           []domain.NodeAccessPath
	currentTag       string
	skippedCooldown  int
	skippedBudget    int
	cooldownTags     map[string]bool
	earliestCooldown time.Time
}

type nodeAccessPathWithHealth struct {
	cand   domain.NodeAccessPath
	health domain.NodeAccessPathHealth
	ok     bool
}

func nodeAccessPathHealthFor(c domain.NodeAccessPath, health domain.PathHealthIndex) (domain.NodeAccessPathHealth, bool) {
	if h, ok := health[c.Tag]; ok {
		return h, true
	}
	h := c.Health
	if h.State != "" || h.CheckedAt != nil || h.SampleCount > 0 || h.ConsecutiveFailures > 0 ||
		h.CooldownUntil != nil || h.EWMAms > 0 || h.LatencyMS != nil {
		return h, true
	}
	return h, false
}

// nodeAccessPathCooldownUntil returns when a candidate's failure cooldown
// expires. It supports persisted CooldownUntil and older rows that only carry
// ConsecutiveFailures + CheckedAt.
func nodeAccessPathCooldownUntil(h domain.NodeAccessPathHealth, interval, staleAfter time.Duration) (time.Time, bool) {
	if h.CooldownUntil != nil {
		return *h.CooldownUntil, true
	}
	if h.ConsecutiveFailures > 0 && h.CheckedAt != nil {
		cd := domain.NodeAccessCandidateCooldown(interval, h.ConsecutiveFailures, staleAfter)
		if cd > 0 {
			return h.CheckedAt.Add(cd), true
		}
	}
	return time.Time{}, false
}

func nodeAccessPathInCooldown(h domain.NodeAccessPathHealth, now time.Time, interval, staleAfter time.Duration) bool {
	until, ok := nodeAccessPathCooldownUntil(h, interval, staleAfter)
	return ok && now.Before(until)
}

func findUsableNodeAccessPath(usable []domain.NodeAccessPath, tag string) (domain.NodeAccessPath, bool) {
	if tag == "" {
		return domain.NodeAccessPath{}, false
	}
	for _, c := range usable {
		if c.Tag == tag {
			return c, true
		}
	}
	return domain.NodeAccessPath{}, false
}

// currentNodeAccessCandidate resolves the reader-provided current path key and
// validates that it still exists among the usable candidates and is not down.
func currentNodeAccessCandidate(usable []domain.NodeAccessPath, health domain.PathHealthIndex, currentTag string) (domain.NodeAccessPath, bool) {
	cand, ok := findUsableNodeAccessPath(usable, currentTag)
	if !ok {
		return domain.NodeAccessPath{}, false
	}
	h, has := nodeAccessPathHealthFor(cand, health)
	if has && h.State == domain.HealthDown {
		return domain.NodeAccessPath{}, false
	}
	return cand, true
}

func nodeAccessPathExploration(h domain.NodeAccessPathHealth, ok bool, now time.Time, staleAfter time.Duration) bool {
	if !ok || h.CheckedAt == nil {
		return true
	}
	if staleAfter <= 0 {
		return true
	}
	return now.Sub(*h.CheckedAt) >= staleAfter
}

func nodeAccessExplorationOlder(a, b nodeAccessPathWithHealth) bool {
	// Missing CheckedAt is the oldest; otherwise earlier is older; ties break
	// deterministically by direct-first then content tag.
	an, bn := !a.ok || a.health.CheckedAt == nil, !b.ok || b.health.CheckedAt == nil
	if an != bn {
		return an
	}
	if !an && !a.health.CheckedAt.Equal(*b.health.CheckedAt) {
		return a.health.CheckedAt.Before(*b.health.CheckedAt)
	}
	ad, bd := len(a.cand.Hops) == 1, len(b.cand.Hops) == 1
	if ad != bd {
		return ad
	}
	return a.cand.Tag < b.cand.Tag
}

func nodeAccessPathBetter(a, b nodeAccessPathWithHealth) bool {
	as, am := domain.NodeAccessCandidateScore(a.health, a.ok)
	bs, bm := domain.NodeAccessCandidateScore(b.health, b.ok)
	if as != bs {
		return as < bs
	}
	if am != bm {
		return am
	}
	ad, bd := len(a.cand.Hops) == 1, len(b.cand.Hops) == 1
	if ad != bd {
		return ad
	}
	return a.cand.Tag < b.cand.Tag
}

// selectNodeChainProbeSet chooses at most budget candidates to probe from the
// usable set. Selection rules:
//   - budget slot 1: the current selected path when it is usable and not down
//     (even when degraded and in cooldown); otherwise the best scoring probeable
//     path (best challenger);
//   - remaining budget: exploration picks the oldest untested or aged path
//     (CheckedAt nil or age >= staleAfter), excluding already chosen paths; when
//     none is aged, the best scoring challenger is chosen. Ties in
//     exploration/challenger order break direct-first then by content tag so
//     the outcome is independent of input slice order.
//
// Candidates in failure cooldown are excluded unless they are the current
// candidate and not down. The returned cooldownTags lets the caller keep
// those candidates' Stale flag unchanged, while budget-skipped candidates are
// still marked by the existing stale rule.
func selectNodeChainProbeSet(
	usable []domain.NodeAccessPath,
	health domain.PathHealthIndex,
	currentTag string,
	now time.Time,
	tierInterval time.Duration,
	staleAfter time.Duration,
	budget int,
) nodeChainProbeSelection {
	sel := nodeChainProbeSelection{
		currentTag:   currentTag,
		cooldownTags: map[string]bool{},
	}
	current, currentOK := currentNodeAccessCandidate(usable, health, currentTag)
	if currentOK {
		sel.currentTag = current.Tag
	}

	probeable := make([]nodeAccessPathWithHealth, 0, len(usable))
	for _, cand := range usable {
		h, ok := nodeAccessPathHealthFor(cand, health)
		if nodeAccessPathInCooldown(h, now, tierInterval, staleAfter) {
			isCurrent := currentOK && cand.Tag == current.Tag
			if !isCurrent {
				sel.cooldownTags[cand.Tag] = true
				sel.skippedCooldown++
				if until, has := nodeAccessPathCooldownUntil(h, tierInterval, staleAfter); has {
					if sel.earliestCooldown.IsZero() || until.Before(sel.earliestCooldown) {
						sel.earliestCooldown = until
					}
				}
				continue
			}
		}
		probeable = append(probeable, nodeAccessPathWithHealth{cand: cand, health: h, ok: ok})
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
	add := func(c nodeAccessPathWithHealth) {
		sel.probes = append(sel.probes, c.cand)
		selected[c.cand.Tag] = true
	}

	// Slot 1: the current candidate when valid; otherwise the best probeable
	// challenger.
	if currentOK {
		if c, ok := findNodeChainProbeable(probeable, current.Tag); ok {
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
		var explore []nodeAccessPathWithHealth
		for _, c := range probeable {
			if selected[c.cand.Tag] {
				continue
			}
			if nodeAccessPathExploration(c.health, c.ok, now, staleAfter) {
				explore = append(explore, c)
			}
		}
		if len(explore) > 0 {
			pick := explore[0]
			for _, c := range explore[1:] {
				if nodeAccessExplorationOlder(c, pick) {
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

func findNodeChainProbeable(list []nodeAccessPathWithHealth, tag string) (nodeAccessPathWithHealth, bool) {
	for _, c := range list {
		if c.cand.Tag == tag {
			return c, true
		}
	}
	return nodeAccessPathWithHealth{}, false
}

func bestNodeChainProbeable(list []nodeAccessPathWithHealth, selected map[string]bool) (nodeAccessPathWithHealth, bool) {
	var best nodeAccessPathWithHealth
	have := false
	for _, c := range list {
		if selected[c.cand.Tag] {
			continue
		}
		if !have || nodeAccessPathBetter(c, best) {
			best = c
			have = true
		}
	}
	return best, have
}
