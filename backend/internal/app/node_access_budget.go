package app

import (
	"sort"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Each published relay landing reserves up to NodeAccessMaxHops - 1 = 2 transit
// outbound slots. Direct paths reuse n:<L>. Direct paths of landings are not
// bounded by this budget.
const NodeAccessOutboundBudget = 4096

type relayLimits map[domain.NodeKey]bool

func (c *CatalogService) relayCapped(key domain.NodeKey) bool {
	limits := c.limited.Load()
	return limits != nil && (*limits)[key]
}

// limitRelayOutbounds caps how many landings may publish a transit path in the
// live policy. It never touches stored paths, isolated comparisons or managed
// landing rows; over-cap landings publish only direct [L].
func (c *CatalogService) limitRelayOutbounds(policy domain.PolicySnapshot) relayLimits {
	limit := c.nodeAccess.landingCap()
	if len(policy.NodeAccessLandings) <= limit {
		return nil
	}
	type candidate struct{ row *domain.NodeAccessLanding }
	var candidates []candidate
	for i := range policy.NodeAccessLandings {
		row := &policy.NodeAccessLandings[i]
		for _, path := range row.Paths {
			if path.Active && (path.RelayNodeKey != "" || len(path.Hops) > 1) {
				candidates = append(candidates, candidate{row})
				break
			}
		}
	}
	if len(candidates) <= limit {
		return nil
	}
	enabled := make(map[int64]bool)
	for _, e := range policy.Entries {
		enabled[e.ID] = e.Enabled
	}
	pinned := make(map[domain.NodeKey]bool)
	for _, a := range policy.Accounts {
		if enabled[a.EntryID] && a.Enabled && a.Target != nil {
			pinned[a.Target.NodeKey] = true
		}
	}
	used := make(map[domain.NodeKey]bool)
	if src, ok := c.engine.(LandingDemandSource); ok {
		for _, d := range src.LandingDemand() {
			used[d.Key] = true
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i].row.LandingNodeKey, candidates[j].row.LandingNodeKey
		if pinned[a] != pinned[b] {
			return pinned[a]
		}
		if used[a] != used[b] {
			return used[a]
		}
		return a < b
	})
	limited := make(relayLimits, len(candidates)-limit)
	for _, item := range candidates[limit:] {
		row := item.row
		limited[row.LandingNodeKey] = true
		key := row.LandingNodeKey
		hops := []domain.NodeKey{key}
		row.Paths = []domain.NodeAccessPath{{
			LandingNodeKey: key,
			Hops:           hops,
			Tag:            domain.PathTerminalTag(hops),
			Active:         true,
		}}
	}
	return limited
}
