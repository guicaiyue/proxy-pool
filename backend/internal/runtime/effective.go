package runtime

import (
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// This file computes the effective path observation of every policy node. It
// is the runtime half of the single candidate selector: routing, the runtime
// view consumed by the failover allocator and the candidate preview all read
// the same observations (managed path chosen, or the direct node route).

// EffectivePaths returns the effective path observation of every node in the
// current policy snapshot, computed against the active engine generation and
// the published health state.
func (m *Manager) EffectivePaths() map[domain.NodeKey]domain.EffectivePathObservation {
	p := m.policy.Load()
	if p == nil {
		return map[domain.NodeKey]domain.EffectivePathObservation{}
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	tags := newOutboundView(m.active.Load())
	return m.effectivePathsFor(p, health, tags, m.opts.Now())
}

// effectivePathsFor is the single effective-path calculation.
func (m *Manager) effectivePathsFor(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, now time.Time) map[domain.NodeKey]domain.EffectivePathObservation {
	if p == nil {
		return map[domain.NodeKey]domain.EffectivePathObservation{}
	}
	out := make(map[domain.NodeKey]domain.EffectivePathObservation, len(p.Nodes))
	cur := m.nodeAccessSelectionSnapshot(p.NodeAccessLandings)
	for _, route := range p.Nodes {
		ep, managed := m.managedEffectivePath(p, health, tags, route, now, cur)
		if !managed {
			ep = directEffectivePath(route, health, tags, now)
		}
		out[route.Key] = ep
	}
	return out
}

// managedEffectivePath returns an effective observation for each managed
// landing. Unavailability is classified as:
//   - landing disabled or inside disabled_until (confirmed): Known=true, Usable=false;
//   - engine rebuild pending/building or the desired path's outbounds are not in
//     the serving generation while the landing's own health allows it
//     (evidence missing): Known=false;
//   - path selection empty outside pending (confirmed): Known=true, Usable=false.
//
// Once pending ends and the chosen path tag is built, Known=true/Usable=true is
// restored immediately.
func (m *Manager) managedEffectivePath(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, route domain.NodeRoute, now time.Time, cur map[domain.NodeKey]nodeAccessCurrentSelection) (domain.EffectivePathObservation, bool) {
	key := route.Key
	landing, ok := m.findAccessLanding(p, key)
	if !ok {
		return domain.EffectivePathObservation{}, false
	}
	if route.Disabled || !health.UsableAt(key, now) {
		return domain.EffectivePathObservation{Known: true, Usable: false, Managed: true}, true
	}
	pending := m.reconcilePending.Load() || m.building.Load()
	desired, found := m.desiredManagedPath(p, health, landing, now, cur[key].tag)
	if !found {
		if pending {
			return domain.EffectivePathObservation{Known: false, Usable: false, Managed: true}, true
		}
		return domain.EffectivePathObservation{Known: true, Usable: false, Managed: true}, true
	}
	tagReady := tags.valid() && tags.candidateReadyWithTags(desired, m.candidateHopTags(p, desired))
	if pending || !tagReady {
		// Selected path exists and its hops are healthy, but its outbounds are not
		// all ready in the serving generation (or a rebuild is in flight): treat
		// as missing evidence rather than a confirmed path failure.
		ep := domain.EffectivePathObservation{
			Known:   false,
			Usable:  false,
			Managed: true,
			Transit: len(desired.Hops) > 1,
			Tag:     desired.Tag,
		}
		if desired.LatencyMS != nil {
			ms := *desired.LatencyMS
			ep.LatencyMS = &ms
		}
		if desired.CheckedAt != nil {
			at := *desired.CheckedAt
			ep.CheckedAt = &at
		}
		return ep, true
	}
	chosen := desired
	ep := domain.EffectivePathObservation{
		Known:   true,
		Usable:  true,
		Managed: true,
		Transit: len(chosen.Hops) > 1,
		Tag:     chosen.Tag,
	}
	if chosen.LatencyMS != nil {
		ms := *chosen.LatencyMS
		ep.LatencyMS = &ms
		ep.LatencyFresh = true
	}
	if chosen.CheckedAt != nil {
		at := *chosen.CheckedAt
		ep.CheckedAt = &at
	}
	return ep, true
}

// desiredManagedPath selects the best current path from policy and node/route
// health WITHOUT filtering by whether its outbounds are already built in the
// serving engine generation. Observation uses it to distinguish "not yet built
// in serving generation" (missing evidence) from "no usable path" (confirmed).
func (m *Manager) desiredManagedPath(p *domain.PolicySnapshot, health domain.HealthIndex, landing domain.NodeAccessLanding, now time.Time, curTag string) (domain.NodeAccessPath, bool) {
	tier := domain.NodeTierNormal
	if q := m.quality.Load(); q != nil {
		tier = q.Tier(landing.LandingNodeKey)
	}
	lookup := m.nodeRouteLookup(p)
	route, ok := lookup(landing.LandingNodeKey)
	if !ok || route.Disabled || !health.UsableAt(landing.LandingNodeKey, now) {
		return domain.NodeAccessPath{}, false
	}
	cands := make([]domain.NodeAccessPath, 0, len(landing.Paths))
	for _, cand := range landing.Paths {
		if !cand.Active || len(cand.Hops) == 0 || cand.Tag == "" || cand.Tag != domain.PathTerminalTag(cand.Hops) {
			continue
		}
		cands = append(cands, cand)
	}
	limitMS := domain.NodeAccessLatencyLimit(p.Entries, route, tier)
	return domain.SelectNodeAccessCandidateLookup(cands, lookup, health, landing.LandingNodeKey, domain.NodeAccessSelection{Tag: curTag}, now, limitMS)
}

// directEffectivePath is the fallback effective path of one node: the direct
// node route, usable when the node is enabled, outside disabled_until and has a
// node outbound in the active engine generation.
func directEffectivePath(route domain.NodeRoute, health domain.HealthIndex, tags outboundView, now time.Time) domain.EffectivePathObservation {
	ep := domain.EffectivePathObservation{}
	if route.Disabled || !health.UsableAt(route.Key, now) {
		ep.Known = true
		return ep
	}
	if !tags.valid() {
		return ep
	}
	if !tags.hasTag(NodeTag(route.Key)) {
		ep.Known = true
		return ep
	}
	h := health[route.Key]
	ep.Known = true
	ep.Usable = true
	if h.LatencyMS != nil {
		v := *h.LatencyMS
		ep.LatencyMS = &v
		ep.LatencyFresh = true
	}
	if h.CheckedAt != nil {
		at := *h.CheckedAt
		ep.CheckedAt = &at
	}
	return ep
}

// nodeAccessSelectionSnapshot copies the read-only selection slice of every
// node-access landing.
func (m *Manager) nodeAccessSelectionSnapshot(landings []domain.NodeAccessLanding) map[domain.NodeKey]nodeAccessCurrentSelection {
	out := make(map[domain.NodeKey]nodeAccessCurrentSelection)
	m.nodeSelMu.Lock()
	for _, l := range landings {
		if l.LandingNodeKey == "" {
			continue
		}
		out[l.LandingNodeKey] = nodeAccessCurrentLocked(m.nodeSel[l.LandingNodeKey])
	}
	m.nodeSelMu.Unlock()
	return out
}
