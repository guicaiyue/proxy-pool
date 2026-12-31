package runtime

import (
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// policyIndex accelerates read-only lookups into one immutable policy
// snapshot. It is only consulted when its recorded policy pointer matches the
// snapshot pointer the caller loaded; otherwise callers fall back to the
// original linear scans.
type policyIndex struct {
	policy           *domain.PolicySnapshot
	managedByLanding map[domain.NodeKey]int
	routeByKey       map[domain.NodeKey]int
	// candidateTags caches PathHopTag for every hop of each node-access path
	// (last element = PathTerminalTag) keyed by the path content tag so
	// connection decisions do not rebuild tag strings per path.
	candidateTags map[string][]string
}

// newPolicyIndex builds an index for p. First-match semantics match
// managedChainForLanding and findNodeRoute: a later duplicate never replaces
// an earlier entry, and empty landing keys are never indexed.
func newPolicyIndex(p *domain.PolicySnapshot) *policyIndex {
	idx := &policyIndex{
		policy:           p,
		managedByLanding: make(map[domain.NodeKey]int, len(p.NodeAccessLandings)),
		routeByKey:       make(map[domain.NodeKey]int, len(p.Nodes)),
		candidateTags:    make(map[string][]string),
	}
	for i, l := range p.NodeAccessLandings {
		if l.LandingNodeKey != "" {
			if _, exists := idx.managedByLanding[l.LandingNodeKey]; !exists {
				idx.managedByLanding[l.LandingNodeKey] = i
			}
		}
	}
	for i, r := range p.Nodes {
		if _, exists := idx.routeByKey[r.Key]; !exists {
			idx.routeByKey[r.Key] = i
		}
	}
	for _, l := range p.NodeAccessLandings {
		for _, cand := range l.Paths {
			if cand.Tag == "" {
				continue
			}
			if _, exists := idx.candidateTags[cand.Tag]; exists {
				continue
			}
			hopTags := make([]string, len(cand.Hops))
			for i := range cand.Hops {
				hopTags[i] = domain.PathHopTag(cand.Hops, i)
			}
			idx.candidateTags[cand.Tag] = hopTags
		}
	}
	return idx
}

// candidateHopTags returns the precomputed PathHopTag slice for cand from the
// published policy index, or nil when the index does not match p (callers then
// compute tags on demand).
func (m *Manager) candidateHopTags(p *domain.PolicySnapshot, cand domain.NodeAccessPath) []string {
	if idx := m.policyIndexFor(p); idx != nil {
		if tags, ok := idx.candidateTags[cand.Tag]; ok && len(tags) == len(cand.Hops) {
			return tags
		}
	}
	return nil
}

// candidateTerminalTag returns the precomputed terminal outbound tag for cand
// or computes it from cand.Hops when the policy index is unavailable.
func (m *Manager) candidateTerminalTag(p *domain.PolicySnapshot, cand domain.NodeAccessPath) string {
	if tags := m.candidateHopTags(p, cand); len(tags) > 0 {
		return tags[len(tags)-1]
	}
	return domain.PathTerminalTag(cand.Hops)
}

// policyIndexFor returns the manager's published index only when it was built
// for p. During SetPolicy the index is stored just before the policy pointer,
// so a concurrent reader can observe a transient mismatch and fall back.
func (m *Manager) policyIndexFor(p *domain.PolicySnapshot) *policyIndex {
	if p == nil {
		return nil
	}
	idx := m.policyIdx.Load()
	if idx == nil || idx.policy != p {
		return nil
	}
	return idx
}

func (m *Manager) managedChainForLanding(p *domain.PolicySnapshot, landing domain.NodeKey) (domain.NodeAccessLanding, bool) {
	idx := m.policyIndexFor(p)
	if idx == nil {
		if p == nil {
			return domain.NodeAccessLanding{}, false
		}
		return managedChainForLanding(p.NodeAccessLandings, landing)
	}
	if landing == "" {
		return domain.NodeAccessLanding{}, false
	}
	i, ok := idx.managedByLanding[landing]
	if !ok || i < 0 || i >= len(p.NodeAccessLandings) {
		return domain.NodeAccessLanding{}, false
	}
	return p.NodeAccessLandings[i], true
}

func (m *Manager) findNodeRoute(p *domain.PolicySnapshot, key domain.NodeKey) (domain.NodeRoute, bool) {
	idx := m.policyIndexFor(p)
	if idx == nil {
		if p == nil {
			return domain.NodeRoute{}, false
		}
		return findNodeRoute(p.Nodes, key)
	}
	i, ok := idx.routeByKey[key]
	if !ok || i < 0 || i >= len(p.Nodes) {
		return domain.NodeRoute{}, false
	}
	return p.Nodes[i], true
}

func (m *Manager) nodeRouteUsable(p *domain.PolicySnapshot, health domain.HealthIndex, key domain.NodeKey) bool {
	if m.policyIndexFor(p) == nil {
		if p == nil {
			return false
		}
		return nodeRouteUsable(p.Nodes, health, key)
	}
	r, ok := m.findNodeRoute(p, key)
	if !ok || r.Disabled {
		return false
	}
	st := domain.HealthUnknown
	if health != nil {
		if v, ok := health[key]; ok && v.State != "" {
			st = v.State
		}
	}
	return st.Usable()
}

func (m *Manager) nodeAccessLandingUsable(p *domain.PolicySnapshot, landing domain.NodeKey) bool {
	if m.policyIndexFor(p) == nil {
		if p == nil {
			return false
		}
		return nodeAccessLandingUsable(p.Nodes, landing)
	}
	r, ok := m.findNodeRoute(p, landing)
	return ok && !r.Disabled
}

// nodeRouteLookup returns a domain.NodeRouteLookup backed by the policy index
// when it matches p, or by a linear scan over p.Nodes otherwise.
func (m *Manager) nodeRouteLookup(p *domain.PolicySnapshot) domain.NodeRouteLookup {
	if idx := m.policyIndexFor(p); idx != nil {
		return func(key domain.NodeKey) (domain.NodeRoute, bool) {
			i, ok := idx.routeByKey[key]
			if !ok || i < 0 || i >= len(p.Nodes) {
				return domain.NodeRoute{}, false
			}
			return p.Nodes[i], true
		}
	}
	return func(key domain.NodeKey) (domain.NodeRoute, bool) {
		if p == nil {
			return domain.NodeRoute{}, false
		}
		return findNodeRoute(p.Nodes, key)
	}
}
