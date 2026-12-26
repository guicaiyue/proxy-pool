package app

import (
	"context"
	"sort"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	nodeChainMinCandidateLimit = 2
	nodeChainMaxCandidateLimit = 16
)

// buildNodeChainCandidates is the pure candidate generator for a node chain.
// The landing node is fixed as the last hop; only the transit prefix is
// optimized. Node health is used only as a prior for ordering, never as a
// routing conclusion. The result is deterministic for the same inputs.
func buildNodeChainCandidates(chain domain.Chain, configs []domain.NodeConfig, health domain.HealthIndex) []domain.ChainCandidate {
	chain = chain.Normalize()
	if chain.Mode != domain.ChainModeNode || chain.LandingNodeKey == "" {
		return []domain.ChainCandidate{}
	}
	landing := chain.LandingNodeKey

	type poolNode struct {
		key   domain.NodeKey
		prior float64
	}
	pool := make([]poolNode, 0, len(configs))
	for _, cfg := range configs {
		if cfg.Key == landing {
			continue
		}
		if !autoChainNodeValid(cfg) || !autoChainNodeMatches(cfg, chain.Filter) {
			continue
		}
		pool = append(pool, poolNode{key: cfg.Key, prior: autoChainNodePrior(cfg.Key, health)})
	}
	sort.Slice(pool, func(i, j int) bool {
		if pool[i].prior != pool[j].prior {
			return pool[i].prior < pool[j].prior
		}
		return pool[i].key < pool[j].key
	})
	if len(pool) > autoChainNodePoolSize {
		pool = pool[:autoChainNodePoolSize]
	}

	minHops := chain.MinHops
	if minHops < 1 {
		minHops = 1
	}
	maxHops := chain.MaxHops
	if maxHops < minHops {
		maxHops = minHops
	}
	if maxHops > domain.MaxChainHops {
		maxHops = domain.MaxChainHops
	}
	limit := chain.CandidateLimit
	if limit < nodeChainMinCandidateLimit {
		limit = nodeChainMinCandidateLimit
	}
	if limit > nodeChainMaxCandidateLimit {
		limit = nodeChainMaxCandidateLimit
	}
	beamWidth := limit * 2
	if beamWidth < 8 {
		beamWidth = 8
	}

	all := make([]autoChainPath, 0)
	// Prefix length 0 is the direct [landing] path; it is valid only when the
	// total hop count (1) satisfies min_hops.
	if minHops <= 1 {
		all = append(all, autoChainPath{hops: []domain.NodeKey{}, score: 0})
	}

	if len(pool) > 0 && maxHops-1 >= 1 {
		beam := make([]autoChainPath, 0, len(pool))
		for _, n := range pool {
			beam = append(beam, autoChainPath{
				hops:  []domain.NodeKey{n.key},
				score: n.prior + autoChainHopPenaltyMS,
			})
		}
		sortAutoChainPaths(beam)
		if len(beam) > beamWidth {
			beam = beam[:beamWidth]
		}
		for prefixLen := 1; prefixLen <= maxHops-1; prefixLen++ {
			if prefixLen > 1 {
				next := make([]autoChainPath, 0, len(beam)*len(pool))
				for _, p := range beam {
					for _, n := range pool {
						if autoChainContains(p.hops, n.key) {
							continue
						}
						// The transit prefix never repeats a node and never
						// contains the landing node (excluded from the pool).
						hops := append(append([]domain.NodeKey(nil), p.hops...), n.key)
						next = append(next, autoChainPath{
							hops:  hops,
							score: p.score + n.prior + autoChainHopPenaltyMS,
						})
					}
				}
				sortAutoChainPaths(next)
				if len(next) > beamWidth {
					next = next[:beamWidth]
				}
				beam = next
				if len(beam) == 0 {
					break
				}
			}
			totalHops := prefixLen + 1
			if totalHops >= minHops && totalHops <= maxHops {
				all = append(all, beam...)
			}
		}
	}
	sortAutoChainPaths(all)
	if len(all) > limit {
		all = all[:limit]
	}

	out := make([]domain.ChainCandidate, 0, len(all))
	for i, p := range all {
		hops := append(append([]domain.NodeKey(nil), p.hops...), landing)
		out = append(out, domain.ChainCandidate{
			ChainID: chain.ID,
			Slot:    i,
			Hops:    hops,
			PathKey: domain.NodeChainPathKey(chain.ID, landing, hops),
			Active:  true,
		})
	}
	return out
}

// replaceNodeChainCandidates reads the node catalog and health index and then
// persists the current candidate paths through the shared snapshot write path,
// stamping the caller's injected clock time (now) as the last refresh time. A
// non-node chain returns before any store read.
func replaceNodeChainCandidates(ctx context.Context, st Store, chain domain.Chain, now time.Time) (bool, error) {
	if chain.Mode != domain.ChainModeNode {
		return false, nil
	}
	configs, err := st.ListNodeConfigs(ctx)
	if err != nil {
		return false, mapStoreErr(err)
	}
	health, err := st.GetHealthIndex(ctx)
	if err != nil {
		return false, mapStoreErr(err)
	}
	return replaceNodeChainCandidatesWithSnapshot(ctx, st, chain, configs, health, now)
}

// replaceNodeChainCandidatesWithSnapshot generates and persists the current
// candidate paths for a node chain from node configs and health the caller has
// already read. It is the single slot/write implementation: the ordinary entry
// reads configs/health and calls it, and a tier round passes its read-once
// snapshot. Existing active path_keys keep their slot; new path_keys take the
// smallest unused slot; removing a path never compacts the remaining slots.
// The active path_key set alone decides whether the candidate set changed, so a
// prior-only reorder does not count as a change. Candidates are written on
// every call together with the refresh time (now) in one store transaction; a
// successful refresh always records that time, even when the active path_key
// set is unchanged or the rebuilt candidate list is empty. The write is
// guarded by the chain revision the candidates were built from: a stale
// refresh (for example after a concurrent candidate_limit shrink committed)
// gets a precondition conflict instead of overwriting the newer candidates;
// callers must not record it as a successful refresh and retry from fresh
// state. A failed write leaves the previous candidates, refresh time and
// health untouched and returns false with the error.
func replaceNodeChainCandidatesWithSnapshot(ctx context.Context, st Store, chain domain.Chain, configs []domain.NodeConfig, health domain.HealthIndex, now time.Time) (bool, error) {
	if chain.Mode != domain.ChainModeNode {
		return false, nil
	}
	old, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		return false, mapStoreErr(err)
	}
	candidates := nodeChainCandidatesForReplace(chain, old, configs, health)
	changed := !sameNodeChainPathKeySet(old, candidates)
	if err := st.ReplaceNodeChainCandidates(ctx, chain.ID, chain.Revision, candidates, &now); err != nil {
		return false, mapStoreErr(err)
	}
	return changed, nil
}

// nodeChainCandidatesForReplace builds a node chain's candidate set and keeps
// existing active path_keys in their slots while assigning the smallest free
// slots to new paths. old is the active set read before replacement; the
// atomic chain update passes the rows read inside its transaction so the
// configuration and candidates are prepared against the same state.
func nodeChainCandidatesForReplace(chain domain.Chain, old []domain.ChainCandidate, configs []domain.NodeConfig, health domain.HealthIndex) []domain.ChainCandidate {
	candidates := buildNodeChainCandidates(chain, configs, health)
	oldSlots := make(map[string]int, len(old))
	for _, c := range old {
		if !c.Active {
			continue
		}
		oldSlots[c.PathKey] = c.Slot
	}
	used := make(map[int]bool)
	for _, c := range candidates {
		if slot, ok := oldSlots[c.PathKey]; ok {
			used[slot] = true
		}
	}
	nextFree := 0
	for i := range candidates {
		if slot, ok := oldSlots[candidates[i].PathKey]; ok {
			candidates[i].Slot = slot
			continue
		}
		for used[nextFree] {
			nextFree++
		}
		candidates[i].Slot = nextFree
		used[nextFree] = true
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].Slot < candidates[j].Slot })
	return candidates
}

// sameNodeChainPathKeySet compares only the active path_key sets. Slots and
// candidate ordering are deliberately ignored.
func sameNodeChainPathKeySet(a, b []domain.ChainCandidate) bool {
	as := make(map[string]struct{}, len(a))
	for _, c := range a {
		if !c.Active {
			continue
		}
		as[c.PathKey] = struct{}{}
	}
	bs := make(map[string]struct{}, len(b))
	for _, c := range b {
		if !c.Active {
			continue
		}
		bs[c.PathKey] = struct{}{}
	}
	if len(as) != len(bs) {
		return false
	}
	for k := range as {
		if _, ok := bs[k]; !ok {
			return false
		}
	}
	return true
}

// nodeChainLandingFromCandidates infers the fixed landing node from a uniform
// candidate set. Mixed or empty sets yield "" so no path is selected.
// nodeChainSampleTTL returns the single validity window for a node chain's
// candidate samples: three tier probe periods of the actual scheduling tier
// (managed T3 is scheduled at T2). It is the same rule the runtime uses.
func nodeChainSampleTTL(chain domain.Chain, landingTier domain.NodeTier) time.Duration {
	return domain.NodeChainCandidateSampleTTL(chain, landingTier)
}

// nodeChainSampleTTLs loads the persisted landing tiers once and derives the
// per-chain sample validity map used by read views. A missing or unreadable
// quality row falls back to the default T2 cadence, matching runtime behavior.
func nodeChainSampleTTLs(ctx context.Context, st Store, chains []domain.Chain) map[int64]time.Duration {
	tiers := map[domain.NodeKey]domain.NodeTier{}
	if states, err := st.ListNodeQualityStates(ctx); err == nil {
		for _, state := range states {
			if state.Tier.Valid() {
				tiers[state.NodeKey] = state.Tier
			}
		}
	}
	out := make(map[int64]time.Duration, len(chains))
	for _, c := range chains {
		if c.Mode != domain.ChainModeNode {
			continue
		}
		out[c.ID] = nodeChainSampleTTL(c, tiers[c.LandingNodeKey])
	}
	return out
}

func nodeChainLandingFromCandidates(candidates []domain.ChainCandidate) domain.NodeKey {
	var landing domain.NodeKey
	for _, c := range candidates {
		if len(c.Hops) == 0 {
			return ""
		}
		last := c.Hops[len(c.Hops)-1]
		if landing == "" {
			landing = last
			continue
		}
		if landing != last {
			return ""
		}
	}
	return landing
}

// selectNodeChainHops is the stateless read-view selection used when no
// runtime selection state is consulted. It validates that all candidates end
// at the same landing node and returns the best usable path, or an empty slice.
func selectNodeChainHops(candidates []domain.ChainCandidate, pathHealth domain.PathHealthIndex, routes []domain.NodeRoute, health domain.HealthIndex, toleranceMS int) []domain.NodeKey {
	return selectNodeChainHopsAt(candidates, pathHealth, routes, health, time.Time{}, toleranceMS, 0)
}

// selectNodeChainHopsAt is selectNodeChainHops with the caller's clock and the
// shared sample freshness window, so a read view does not honor an aged sample
// as measured evidence.
func selectNodeChainHopsAt(candidates []domain.ChainCandidate, pathHealth domain.PathHealthIndex, routes []domain.NodeRoute, health domain.HealthIndex, now time.Time, toleranceMS int, staleAfter time.Duration) []domain.NodeKey {
	landing := nodeChainLandingFromCandidates(candidates)
	if landing == "" {
		return []domain.NodeKey{}
	}
	chosen, ok := domain.SelectNodeChainCandidate(
		candidates, pathHealth, routes, health, landing,
		domain.NodeChainSelection{}, now, toleranceMS, staleAfter,
	)
	if !ok {
		return []domain.NodeKey{}
	}
	return append([]domain.NodeKey(nil), chosen.Hops...)
}

// selectNodeAccessHops is the read-view selection of a managed node-access
// chain. It follows the node-access availability rule (a down direct probe
// does not exclude the landing when a fresh end-to-end path sample proves it
// reachable), matching what routing would select for ordinary entries.
// selectNodeAccessHopsAt is the read-view selection of a managed node-access
// chain with the caller's clock and the shared sample freshness window.
func selectNodeAccessHopsAt(candidates []domain.ChainCandidate, pathHealth domain.PathHealthIndex, routes []domain.NodeRoute, health domain.HealthIndex, now time.Time, toleranceMS int, staleAfter time.Duration) []domain.NodeKey {
	landing := nodeChainLandingFromCandidates(candidates)
	if landing == "" {
		return []domain.NodeKey{}
	}
	chosen, ok := domain.SelectNodeAccessCandidate(
		candidates, pathHealth, routes, health, landing,
		domain.NodeChainSelection{}, now, toleranceMS, staleAfter,
	)
	if !ok {
		return []domain.NodeKey{}
	}
	return append([]domain.NodeKey(nil), chosen.Hops...)
}
