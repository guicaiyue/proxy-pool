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
// the published health/path-health state. It is read-only: computing it never
// mutates the node-access selection state.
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

// effectivePathsFor is the single effective-path calculation. tags is the
// outbound view of the engine generation the caller is deciding against (the
// active generation for Decide/RoutingView, the acquired handle for a dial).
func (m *Manager) effectivePathsFor(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, now time.Time) map[domain.NodeKey]domain.EffectivePathObservation {
	if p == nil {
		return map[domain.NodeKey]domain.EffectivePathObservation{}
	}
	out := make(map[domain.NodeKey]domain.EffectivePathObservation, len(p.Nodes))
	// Snapshot the current selection state of every node-access landing once,
	// under the lock, so the selection math below runs without holding
	// nodeSelMu (it only reads policy/health/path-health snapshots).
	cur := m.nodeAccessSelectionSnapshot(p.NodeAccessLandings)
	healthTTL := m.healthSampleTTL()
	for _, route := range p.Nodes {
		ep, managed := m.managedEffectivePath(p, health, tags, route, now, cur)
		if !managed {
			ep = directEffectivePath(route, health, tags, now, healthTTL)
		}
		out[route.Key] = ep
	}
	return out
}

// managedEffectivePath returns an effective observation for each managed
// landing, including when no managed path is usable.
func (m *Manager) managedEffectivePath(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, route domain.NodeRoute, now time.Time, cur map[domain.NodeKey]nodeAccessCurrentSelection) (domain.EffectivePathObservation, bool) {
	key := route.Key
	landing, ok := m.findAccessLanding(p, key)
	if !ok {
		return domain.EffectivePathObservation{}, false
	}
	// computeNodeAccessSelection is the same pure selection routing uses; it
	// is given the selection snapshot instead of the live state, so this view
	// never mutates nodeSel or records a switch.
	res := m.computeNodeAccessSelection(p, health, tags, landing, now, cur[key])
	if !res.found {
		return domain.EffectivePathObservation{Known: tags.valid() || route.Disabled}, true
	}
	chosen := res.chosen
	ep := domain.EffectivePathObservation{
		Known:   true,
		Usable:  true,
		Managed: true,
		Transit: len(chosen.Hops) > 1,
		Tag:     chosen.Tag,
	}
	// The selection already used this evidence for the matching port limit.
	if domain.CandidateSampleFresh(chosen.Health, now, res.ttl) {
		ms := *chosen.Health.LatencyMS
		ep.LatencyMS = &ms
		ep.LatencyFresh = true
		at := *chosen.Health.CheckedAt
		ep.CheckedAt = &at
	}
	return ep, true
}

// directEffectivePath is the fallback effective path of one node: the direct
// node route, usable when health is usable (unknown counts as usable) and the
// node outbound is present in the active engine generation.
func directEffectivePath(route domain.NodeRoute, health domain.HealthIndex, tags outboundView, now time.Time, healthTTL time.Duration) domain.EffectivePathObservation {
	ep := domain.EffectivePathObservation{}
	if route.Disabled {
		// A disabled node is a confirmed failure, not missing evidence.
		ep.Known = true
		return ep
	}
	if !tags.valid() {
		// No active engine generation: the outbound set is unavailable, so
		// usability cannot be confirmed either way.
		return ep
	}
	h := domain.Health{}
	if health != nil {
		if v, ok := health[route.Key]; ok {
			h = v
		}
	}
	if !h.State.Usable() || !tags.hasTag(NodeTag(route.Key)) {
		ep.Known = true
		return ep
	}
	ep.Known = true
	ep.Usable = true
	if h.LatencyMS != nil && !h.Stale && h.CheckedAt != nil {
		age := now.Sub(*h.CheckedAt)
		if age <= healthTTL && age >= -time.Minute {
			v := *h.LatencyMS
			ep.LatencyMS = &v
			ep.LatencyFresh = true
			at := *h.CheckedAt
			ep.CheckedAt = &at
		}
	}
	return ep
}

// nodeAccessSelectionSnapshot copies the read-only selection slice of every
// node-access landing. The lock is held only for the copy, so the
// effective-path computation can never deadlock with evalNodeAccess.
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
