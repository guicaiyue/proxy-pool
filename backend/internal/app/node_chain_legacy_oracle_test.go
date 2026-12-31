package app

import (
	"sort"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Frozen copy of the legacy beam-search candidate generator and its private
// helpers, kept only as an equivalence oracle for managed-shape tests and
// benchmarks. Do not update these to match production code.
//
// The oracle was migrated mechanically to the landing/tag model: it takes the
// landing key directly (no chain record, no chain ID, no slot, no path key) and
// emits domain.NodeAccessPath rows whose identity fields (LandingNodeKey,
// RelayNodeKey, Hops, Tag, Active) are derived from the hops exactly like
// production does. The beam-search ordering logic itself is unchanged.

const (
	legacyNodeChainHopPenaltyMS = 50.0
	legacyNodeChainPoolSize     = 16
)

type legacyNodeChainPath struct {
	hops  []domain.NodeKey
	score float64
}

func legacyBuildNodeAccessPaths(landing domain.NodeKey, configs []domain.NodeConfig, health domain.HealthIndex) []domain.NodeAccessPath {
	if landing == "" {
		return []domain.NodeAccessPath{}
	}

	type poolNode struct {
		key   domain.NodeKey
		prior float64
	}
	pool := make([]poolNode, 0, len(configs))
	for _, cfg := range configs {
		if cfg.Key == landing {
			continue
		}
		if !nodeChainNodeValid(cfg) || !legacyNodeChainNodeMatches(cfg, domain.Filter{}) {
			continue
		}
		pool = append(pool, poolNode{key: cfg.Key, prior: nodeChainNodePrior(cfg.Key, health)})
	}
	sort.Slice(pool, func(i, j int) bool {
		if pool[i].prior != pool[j].prior {
			return pool[i].prior < pool[j].prior
		}
		return pool[i].key < pool[j].key
	})
	if len(pool) > legacyNodeChainPoolSize {
		pool = pool[:legacyNodeChainPoolSize]
	}

	// Fixed managed shape: min_hops=1, max_hops=2, candidate_limit=4, empty filter.
	minHops := 1
	maxHops := 2
	limit := domain.NodeAccessCandidateLimit
	beamWidth := limit * 2
	if beamWidth < 8 {
		beamWidth = 8
	}

	all := make([]legacyNodeChainPath, 0)
	// Prefix length 0 is the direct [landing] path; it is valid only when the
	// total hop count (1) satisfies min_hops.
	if minHops <= 1 {
		all = append(all, legacyNodeChainPath{hops: []domain.NodeKey{}, score: 0})
	}

	if len(pool) > 0 && maxHops-1 >= 1 {
		beam := make([]legacyNodeChainPath, 0, len(pool))
		for _, n := range pool {
			beam = append(beam, legacyNodeChainPath{
				hops:  []domain.NodeKey{n.key},
				score: n.prior + legacyNodeChainHopPenaltyMS,
			})
		}
		legacySortNodeChainPaths(beam)
		if len(beam) > beamWidth {
			beam = beam[:beamWidth]
		}
		for prefixLen := 1; prefixLen <= maxHops-1; prefixLen++ {
			if prefixLen > 1 {
				next := make([]legacyNodeChainPath, 0, len(beam)*len(pool))
				for _, p := range beam {
					for _, n := range pool {
						if legacyNodeChainContains(p.hops, n.key) {
							continue
						}
						// The transit prefix never repeats a node and never
						// contains the landing node (excluded from the pool).
						hops := append(append([]domain.NodeKey(nil), p.hops...), n.key)
						next = append(next, legacyNodeChainPath{
							hops:  hops,
							score: p.score + n.prior + legacyNodeChainHopPenaltyMS,
						})
					}
				}
				legacySortNodeChainPaths(next)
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
	legacySortNodeChainPaths(all)
	if len(all) > limit {
		all = all[:limit]
	}

	out := make([]domain.NodeAccessPath, 0, len(all))
	for _, p := range all {
		hops := append(append([]domain.NodeKey(nil), p.hops...), landing)
		var relay domain.NodeKey
		if len(hops) == 2 {
			relay = hops[0]
		}
		out = append(out, domain.NodeAccessPath{
			LandingNodeKey: landing,
			RelayNodeKey:   relay,
			Hops:           hops,
			Tag:            domain.PathTerminalTag(hops),
			Active:         true,
		})
	}
	return out
}

func legacyNodeChainNodeMatches(cfg domain.NodeConfig, filter domain.Filter) bool {
	route := domain.NodeRoute{
		Key:         cfg.Key,
		Protocol:    cfg.Protocol,
		Country:     cfg.Country,
		ExitCountry: cfg.ExitCountry,
		ExitIP:      cfg.ExitIP,
		SourceIDs:   cfg.SourceIDs,
		Tags:        cfg.Tags,
		Disabled:    cfg.Disabled,
	}
	return filter.Matches(route, domain.Health{State: domain.HealthUnknown}, 0)
}

func legacyNodeChainContains(hops []domain.NodeKey, key domain.NodeKey) bool {
	for _, h := range hops {
		if h == key {
			return true
		}
	}
	return false
}

func legacySortNodeChainPaths(paths []legacyNodeChainPath) {
	sort.Slice(paths, func(i, j int) bool {
		if paths[i].score != paths[j].score {
			return paths[i].score < paths[j].score
		}
		return legacyNodeChainHopsLess(paths[i].hops, paths[j].hops)
	})
}

func legacyNodeChainHopsLess(a, b []domain.NodeKey) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return len(a) < len(b)
}
