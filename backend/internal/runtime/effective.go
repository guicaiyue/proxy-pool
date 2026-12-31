package runtime

import (
	"math"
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
	effective, _ := m.effectivePathsAndDirectFor(p, health, tags, now)
	return effective
}

// effectivePathsAndDirectFor returns both the effective path (managed path
// selected, else direct) and the direct fallback from the exact same snapshot.
// Discovery compares the two when deciding whether a landing path may be
// reclaimed.
func (m *Manager) effectivePathsAndDirectFor(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, now time.Time) (map[domain.NodeKey]domain.EffectivePathObservation, map[domain.NodeKey]domain.EffectivePathObservation) {
	out := make(map[domain.NodeKey]domain.EffectivePathObservation, len(p.Nodes))
	direct := make(map[domain.NodeKey]domain.EffectivePathObservation, len(p.Nodes))
	if p == nil {
		return out, direct
	}
	// Snapshot the current selection state of every node-access landing once,
	// under the lock, so the selection math below runs without holding
	// nodeSelMu (it only reads policy/health/path-health snapshots).
	cur := m.nodeAccessSelectionSnapshot(p.NodeAccessLandings)
	healthTTL := m.healthSampleTTL()
	for _, route := range p.Nodes {
		fallback := directEffectivePath(route, health, tags, now, healthTTL)
		direct[route.Key] = fallback
		ep, ok := m.managedEffectivePath(p, health, tags, route, now, cur, healthTTL)
		if !ok {
			ep = fallback
		}
		out[route.Key] = ep
	}
	return out, direct
}

// managedEffectivePath returns the effective path of a landing node whose
// node-access landing row currently selects a usable path. ok is false when
// the node has no landing row or no path is usable, in which case the caller
// falls back to the direct route.
func (m *Manager) managedEffectivePath(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, route domain.NodeRoute, now time.Time, cur map[domain.NodeKey]nodeAccessCurrentSelection, healthTTL time.Duration) (domain.EffectivePathObservation, bool) {
	key := route.Key
	landing, ok := m.managedChainForLanding(p, key)
	if !ok {
		return domain.EffectivePathObservation{}, false
	}
	// computeNodeAccessSelection is the same pure selection routing uses; it
	// is given the selection snapshot instead of the live state, so this view
	// never mutates nodeSel or records a switch.
	res := m.computeNodeAccessSelection(p, health, tags, landing, now, cur[key])
	if !res.found {
		return domain.EffectivePathObservation{}, false
	}
	chosen := res.chosen
	ep := domain.EffectivePathObservation{
		Known:   true,
		Usable:  true,
		Managed: true,
		Transit: len(chosen.Hops) > 1,
		Tag:     chosen.Tag,
	}
	// The selected path's own end-to-end sample is the latency gate input. A
	// missing or expired sample leaves a transit/multi-hop path unknown. For a
	// single-hop landing candidate, however, the selected path is exactly the
	// direct node route, so the existing fresh direct health sample measures
	// the same path and remains valid evidence until the managed candidate's
	// own probe records a sample. Never copy direct latency onto a measured
	// transit path.
	if lat, ok := domain.CandidateSampleLatency(chosen.Health, now, res.ttl); ok {
		ms := int64(math.Round(lat))
		ep.LatencyMS = &ms
		ep.LatencyFresh = true
		if chosen.Health.CheckedAt != nil {
			at := *chosen.Health.CheckedAt
			ep.CheckedAt = &at
		}
	} else if isDirectNodeAccessPath(chosen, key) {
		direct := directEffectivePath(route, health, tags, now, healthTTL)
		if direct.Usable && direct.LatencyFresh && direct.LatencyMS != nil {
			v := *direct.LatencyMS
			ep.LatencyMS = &v
			ep.LatencyFresh = true
			if direct.CheckedAt != nil {
				at := *direct.CheckedAt
				ep.CheckedAt = &at
			}
		}
	}
	return ep, true
}

// isDirectNodeAccessPath reports whether a node-access path is the single
// landing hop itself (no transit). Such a path's end-to-end route is the
// node's direct route, which is the only case where direct health latency is
// valid evidence for the managed path.
func isDirectNodeAccessPath(cand domain.NodeAccessPath, landing domain.NodeKey) bool {
	return len(cand.Hops) == 1 && cand.Hops[0] == landing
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
