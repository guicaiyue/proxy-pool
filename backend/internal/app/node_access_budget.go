package app

import (
	"sort"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Each published relay landing reserves up to NodeAccessCandidateLimit x
// (NodeAccessMaxHops - 1) transit outbound slots (4 x 2 = 8 for two-relay
// chains; shared intermediate prefixes dedupe further). Direct paths reuse n:L.
const NodeAccessOutboundBudget = 4096

type relayLimits map[domain.NodeKey]bool

func (c *CatalogService) relayCapped(key domain.NodeKey) bool {
	limits := c.limited.Load()
	return limits != nil && (*limits)[key]
}

// Limit only this policy's path slices. Stored rankings, isolated comparisons
// and the set of managed landings are independent of the live engine budget.
func (c *CatalogService) limitRelayOutbounds(policy domain.PolicySnapshot) relayLimits {
	limit := c.nodeAccess.landingCap()
	if len(policy.NodeAccessLandings) <= limit {
		return nil
	}
	type candidate struct {
		row     *domain.NodeAccessLanding
		primary bool
	}
	var candidates []candidate
	for i := range policy.NodeAccessLandings {
		row := &policy.NodeAccessLandings[i]
		var relay, primary bool
		for _, path := range row.Paths {
			if path.Active && path.RelayNodeKey != "" {
				relay = true
				primary = primary || path.ScanRank == 1
			}
		}
		if relay {
			candidates = append(candidates, candidate{row, primary})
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
	// No latency race. The scan's primary flag is stable between comparisons.
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		x, y := a.row.LandingNodeKey, b.row.LandingNodeKey
		if pinned[x] != pinned[y] {
			return pinned[x]
		}
		if used[x] != used[y] {
			return used[x]
		}
		if a.primary != b.primary {
			return a.primary
		}
		return x < y
	})
	limited := make(relayLimits, len(candidates)-limit)
	for _, item := range candidates[limit:] {
		row := item.row
		limited[row.LandingNodeKey] = true
		direct, ok := findUsableNodeAccessPath(row.Paths, directPath(row.LandingNodeKey).Tag)
		row.Paths = nil
		if ok {
			row.Paths = []domain.NodeAccessPath{direct}
		}
	}
	return limited
}
