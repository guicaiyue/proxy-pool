package runtime

import (
	"context"
	"fmt"
	"net"
	"sort"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

var _ app.LandingDemandSource = (*Manager)(nil)
var _ app.NodeAccessRuntimeSource = (*Manager)(nil)

const (
	// landingDemandLimit bounds the landing nodes remembered for on-demand
	// optimization; the oldest entries are evicted first.
	landingDemandLimit = 128
	// landingDemandTTL is how long a landing used by an ordinary entry stays
	// demanded without another connection.
	landingDemandTTL = 15 * time.Minute
)

// findAccessLanding returns the single node-access landing row of a
// landing node, when the policy carries one.
func findAccessLanding(landings []domain.NodeAccessLanding, landing domain.NodeKey) (domain.NodeAccessLanding, bool) {
	if landing == "" {
		return domain.NodeAccessLanding{}, false
	}
	for _, l := range landings {
		if l.LandingNodeKey == landing {
			return l, true
		}
	}
	return domain.NodeAccessLanding{}, false
}

// nodeAccessLandingUsable reports whether the landing node exists and is not
// disabled. Direct node health is deliberately not consulted here: a landing
// can stay reachable through a measured transit path while its direct probe is
// down. Whether any path may actually be selected is decided by
// domain.SelectNodeAccessCandidate from path samples.
func nodeAccessLandingUsable(routes []domain.NodeRoute, landing domain.NodeKey) bool {
	for _, r := range routes {
		if r.Key == landing {
			return !r.Disabled
		}
	}
	return false
}

type nodeAccessCurrentSelection struct {
	tag    string
	scanAt time.Time
}

func nodeAccessCurrentLocked(st *nodeAccessSelectionState) nodeAccessCurrentSelection {
	if st == nil {
		return nodeAccessCurrentSelection{}
	}
	return nodeAccessCurrentSelection{tag: st.stickyTag, scanAt: st.scanAt}
}

type nodeAccessSelectionResult struct {
	chosen     domain.NodeAccessPath
	found      bool
	eligible   []domain.NodeAccessPath
	pathHealth domain.PathHealthIndex
	limitMS    int64
	ttl        time.Duration
	scanAt     time.Time
}

// computeNodeAccessSelection is shared by routing and read-only observations.
func (m *Manager) computeNodeAccessSelection(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, landing domain.NodeAccessLanding, now time.Time, cur nodeAccessCurrentSelection) nodeAccessSelectionResult {
	tier := domain.NodeTierNormal
	if q := m.quality.Load(); q != nil {
		tier = q.Tier(landing.LandingNodeKey)
	}
	// ttl <= 0 means path samples do not expire by age (updated every cycle).
	ttl := p.NodeAccessSampleTTL
	res := nodeAccessSelectionResult{ttl: ttl, scanAt: cur.scanAt}
	lookup := m.nodeRouteLookup(p)
	route, ok := lookup(landing.LandingNodeKey)
	if !ok || route.Disabled {
		return res
	}
	res.eligible = m.nodeAccessEligibleCandidates(p, landing, tags)
	res.pathHealth = m.nodeAccessPathHealth(res.eligible)
	res.limitMS = domain.NodeAccessLatencyLimit(p.Entries, route, tier)
	// Direct sweep evidence measures the exact same route. Only reuse it for
	// bootstrap, never to mask a current path failure or an invalid ranked sample.
	if h := res.pathHealth[NodeTag(route.Key)]; h.CheckedAt == nil && (h.State == "" || h.State == domain.HealthUnknown) {
		bootTTL := m.healthSampleTTL()
		if res.ttl > 0 {
			bootTTL = min(res.ttl, bootTTL)
		}
		ep := directEffectivePath(route, health, tags, now, bootTTL)
		if health[route.Key].State == domain.HealthHealthy && ep.LatencyFresh {
			res.pathHealth[NodeTag(route.Key)] = domain.NodeAccessPathHealth{State: domain.HealthHealthy, SuccessCount: 1, LatencyMS: ep.LatencyMS, CheckedAt: ep.CheckedAt}
		}
	}
	current := domain.NodeAccessSelection{Tag: cur.tag}
	if stamp := landing.PathsUpdatedAt; len(landing.Paths) > 1 && stamp != nil && stamp.After(cur.scanAt) && tags.valid() {
		// Do not consume a new ordering against an older engine that cannot
		// yet dial some of the ranked paths. Reevaluate it after the swap.
		allReady := true
		for _, cand := range landing.Paths {
			if !cand.Active || cand.ScanRank <= 0 || domain.ValidateNodeAccessHops(cand.Hops, landing.LandingNodeKey) != nil {
				continue
			}
			if len(cand.Hops) > 1 {
				if relay, exists := lookup(cand.Hops[0]); !exists || relay.Disabled {
					continue
				}
			}
			if _, ready := findNodeAccessPath(res.eligible, cand.Tag); !ready {
				allReady = false
				break
			}
		}
		if allReady {
			current.Tag = ""
			res.scanAt = *stamp
		}
	}
	res.chosen, res.found = domain.SelectNodeAccessCandidateLookup(res.eligible, res.pathHealth, lookup, health, landing.LandingNodeKey, current, now, res.limitMS, res.ttl)
	return res
}

func (m *Manager) evalNodeAccess(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, landing domain.NodeAccessLanding, now time.Time, report bool) nodeAccessEvalResult {
	var res nodeAccessEvalResult
	m.nodeSelMu.Lock()
	defer m.nodeSelMu.Unlock()

	key := landing.LandingNodeKey
	sel := m.computeNodeAccessSelection(p, health, tags, landing, now, nodeAccessCurrentLocked(m.nodeSel[key]))
	res.chosen, res.found = sel.chosen, sel.found
	// A dial may legitimately use a previously acquired engine and policy,
	// but it must not overwrite shared state computed against the new ones.
	if p != m.policy.Load() || tags.h != m.active.Load() {
		return res
	}
	st := m.nodeAccessStateLocked(key)

	if len(landing.Paths) <= 1 {
		// A direct-only publication may be a temporary capacity restriction.
		// Reapply the saved comparison once its relay outbounds return.
		st.scanAt = time.Time{}
	} else if sel.scanAt.After(st.scanAt) {
		st.scanAt = sel.scanAt
		st.stickyTag = ""
	}
	selectionChanged := false
	if sel.found {
		chosen := sel.chosen
		newState := nodeAccessHealthState(sel.pathHealth, chosen.Tag)
		st.stickyTag = chosen.Tag
		if st.available && st.tag == chosen.Tag {
			st.state = newState
		} else {
			st.tag = chosen.Tag
			st.hops = append([]domain.NodeKey(nil), chosen.Hops...)
			st.state = newState
			st.available = true
			selectionChanged = true
		}
	} else {
		if st.available || st.tag != "" {
			st.tag = ""
			st.hops = nil
			st.available = false
			st.state = nodeAccessStateUnavailable
			selectionChanged = true
		}
	}
	if selectionChanged {
		// The effective path of the landing changed; bump the observation
		// generation while still holding nodeSelMu so a view reader that sees
		// the new state also sees the new generation.
		m.obsGen.Add(1)
	}

	if report {
		res.transition, res.changed = m.nodeAccessTransitionLocked(st, landing, sel.eligible, sel.pathHealth, m.nodeRouteLookup(p), health, sel.limitMS, now, sel.ttl)
	}
	return res
}

// nodeAccessTransitionLocked builds the node.access_path_switched transition
// for a landing, judging the old path's usability with the node-access rule.
func (m *Manager) nodeAccessTransitionLocked(st *nodeAccessSelectionState, landing domain.NodeAccessLanding, eligible []domain.NodeAccessPath, pathHealth domain.PathHealthIndex, lookup domain.NodeRouteLookup, health domain.HealthIndex, limitMS int64, now time.Time, staleAfter time.Duration) (app.NodeAccessSelectionTransition, bool) {
	if st.reported.tag == st.tag {
		st.reported.state = st.state
		st.reported.scanAt = st.scanAt
		return app.NodeAccessSelectionTransition{}, false
	}
	old := st.reported
	newState := st.state
	if newState == "" {
		newState = nodeAccessStateUnavailable
	}
	var reason string
	switch {
	case st.tag == "":
		reason = nodeAccessReasonCurrentUnavailable
	case old.tag == "" && !old.hadSelection:
		reason = nodeAccessReasonInitial
	case old.tag == "":
		reason = nodeAccessReasonRecovered
	case st.scanAt.After(old.scanAt):
		reason = nodeAccessReasonScanRank
	case nodeAccessPathExceedsLimit(old.tag, landing.LandingNodeKey, eligible, pathHealth, lookup, health, now, staleAfter, limitMS):
		reason = nodeAccessReasonLatencyLimit
	default:
		reason = nodeAccessReasonCurrentUnavailable
	}
	tr := app.NodeAccessSelectionTransition{
		LandingNodeKey: landing.LandingNodeKey,
		OldTag:         old.tag,
		NewTag:         st.tag,
		OldHops:        append([]domain.NodeKey(nil), old.hops...),
		NewHops:        append([]domain.NodeKey(nil), st.hops...),
		OldState:       old.state,
		NewState:       newState,
		Reason:         reason,
	}
	if tr.OldState == "" {
		tr.OldState = nodeAccessStateUnavailable
	}
	if tr.NewHops == nil {
		tr.NewHops = []domain.NodeKey{}
	}
	if tr.OldHops == nil {
		tr.OldHops = []domain.NodeKey{}
	}
	st.reported = nodeAccessReportedSelection{
		tag:          st.tag,
		hops:         append([]domain.NodeKey(nil), st.hops...),
		state:        newState,
		hadSelection: old.hadSelection || st.tag != "",
		scanAt:       st.scanAt,
	}
	return tr, true
}

func nodeAccessPathExceedsLimit(tag string, key domain.NodeKey, eligible []domain.NodeAccessPath, pathHealth domain.PathHealthIndex, lookup domain.NodeRouteLookup, health domain.HealthIndex, now time.Time, ttl time.Duration, limitMS int64) bool {
	if limitMS <= 0 {
		return false
	}
	cand, found := findNodeAccessPath(eligible, tag)
	h, measured := pathHealth[tag]
	return found && domain.CandidateSampleFresh(h, now, ttl) && *h.LatencyMS > limitMS && domain.NodeAccessCandidateUsableLookup(cand.Hops, key, h, measured, lookup, health, now, ttl)
}

// nodeAccessReachable overrides a down direct probe only when the exact
// effective path is ready and measured usable.
func (m *Manager) nodeAccessReachable(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView) map[domain.NodeKey]bool {
	reachable := map[domain.NodeKey]bool{}
	if p == nil {
		return reachable
	}
	cur := m.nodeAccessSelectionSnapshot(p.NodeAccessLandings)
	now := m.opts.Now()
	for _, l := range p.NodeAccessLandings {
		key := l.LandingNodeKey
		if key == "" || m.nodeRouteUsable(p, health, key) {
			continue
		}
		if m.computeNodeAccessSelection(p, health, tags, l, now, cur[key]).found {
			reachable[key] = true
		}
	}
	return reachable
}

// resolveNodeAccess resolves the effective path for an ordinary landing node:
// the landing's available managed path, or a direct route only for an
// unmanaged landing. It never switches the landing and
// never falls back to another node.
func (m *Manager) resolveNodeAccess(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, key domain.NodeKey) (RouteDecision, error) {
	if landing, ok := m.findAccessLanding(p, key); ok {
		res := m.evalNodeAccess(p, health, tags, landing, m.opts.Now(), false)
		if res.found {
			chosen := res.chosen
			return RouteDecision{
				Tag:     chosen.Tag,
				Node:    key,
				Managed: true,
				Hops:    append([]domain.NodeKey(nil), chosen.Hops...),
			}, nil
		}
	} else if m.nodeRouteUsable(p, health, key) && tags.hasTag(NodeTag(key)) {
		return RouteDecision{Tag: NodeTag(key), Node: key, Hops: []domain.NodeKey{key}}, nil
	}
	if !m.nodeAccessLandingUsable(p, key) {
		return RouteDecision{}, codedError(app.CodeTargetUnavailable, fmt.Sprintf("landing node %q unavailable", key), ErrTargetUnavailable)
	}
	return RouteDecision{}, codedError(app.CodeTargetUnavailable, fmt.Sprintf("landing node %q has no usable path", key), ErrTargetUnavailable)
}

// recordLandingDemand remembers that an ordinary entry routed to a landing
// node. The demand set prioritizes relay publication at capacity. It is
// bounded: the oldest entries are evicted when the map exceeds
// landingDemandLimit.
func (m *Manager) recordLandingDemand(key domain.NodeKey) {
	if key == "" {
		return
	}
	now := m.opts.Now()
	m.demandMu.Lock()
	if m.demand == nil {
		m.demand = make(map[domain.NodeKey]time.Time)
	}
	m.demand[key] = now
	if len(m.demand) > landingDemandLimit {
		type entry struct {
			key domain.NodeKey
			at  time.Time
		}
		all := make([]entry, 0, len(m.demand))
		for k, at := range m.demand {
			all = append(all, entry{k, at})
		}
		sort.Slice(all, func(i, j int) bool {
			if !all[i].at.Equal(all[j].at) {
				return all[i].at.Before(all[j].at)
			}
			return all[i].key < all[j].key
		})
		for _, e := range all[:len(all)-landingDemandLimit] {
			delete(m.demand, e.key)
		}
	}
	m.demandMu.Unlock()
}

// LandingDemand returns the landing nodes used by ordinary entries within the
// demand TTL, most recently used first. It is the app-facing demand source
// used for capacity allocation, not for discovery or measurement.
func (m *Manager) LandingDemand() []app.LandingDemand {
	now := m.opts.Now()
	m.demandMu.Lock()
	out := make([]app.LandingDemand, 0, len(m.demand))
	for key, at := range m.demand {
		if now.Sub(at) > landingDemandTTL {
			delete(m.demand, key)
			continue
		}
		out = append(out, app.LandingDemand{Key: key, LastUsed: at})
	}
	m.demandMu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastUsed.Equal(out[j].LastUsed) {
			return out[i].LastUsed.After(out[j].LastUsed)
		}
		return out[i].Key < out[j].Key
	})
	return out
}

// NodeAccessRuntimeView reports the next connection decision of one landing
// together with which candidate paths have all their outbounds in the active
// engine generation and whether an engine rebuild or reconcile is in flight.
// CurrentTag is computed by the same read-only selection function routing uses
// (computeNodeAccessSelection), using the current engine generation, sample
// clock, scan order, matching port limits and the landing's tier-derived sample
// TTL. Reading the view never mutates selection state, emits events, or
// records landing demand.
func (m *Manager) NodeAccessRuntimeView(landing domain.NodeKey) app.NodeAccessRuntimeView {
	view := app.NodeAccessRuntimeView{CandidateReady: map[string]bool{}}
	view.Pending = m.reconcilePending.Load() || m.building.Load()
	p := m.policy.Load()
	if p == nil {
		return view
	}
	h := m.active.Load()
	if h == nil {
		view.Pending = true
		return view
	}
	l, ok := p.NodeAccessLandingByKey(landing)
	if !ok {
		return view
	}
	tags := newOutboundView(h)
	for _, cand := range l.Paths {
		if !cand.Active || len(cand.Hops) == 0 {
			continue
		}
		view.CandidateReady[cand.Tag] = tags.candidateReadyWithTags(cand, m.candidateHopTags(p, cand))
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	m.nodeSelMu.Lock()
	cur := nodeAccessCurrentLocked(m.nodeSel[landing])
	sel := m.computeNodeAccessSelection(p, health, tags, l, m.opts.Now(), cur)
	m.nodeSelMu.Unlock()
	view.Evaluated = true
	if sel.found {
		view.CurrentTag = sel.chosen.Tag
	}
	return view
}

// DialNodeAccess dials a node through the path a new ordinary connection would
// use right now: the landing's selected node-access path when one is
// available, or the direct outbound of an unmanaged node. It is used by the on-demand
// reachability check so that a user-triggered measurement describes actual
// access instead of a direct reading that may no longer be the effective path.
// It never records landing demand and never writes health.
func (m *Manager) DialNodeAccess(ctx context.Context, key domain.NodeKey, network, host string, port uint16) (net.Conn, error) {
	if m.closed.Load() {
		return nil, codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}
	if network == "" {
		network = "tcp"
	}
	h, err := m.acquireActive()
	if err != nil {
		return nil, err
	}
	if h == nil {
		return nil, codedError(app.CodeTargetUnavailable, "engine not ready", ErrTargetUnavailable)
	}
	p := m.policy.Load()
	if p == nil {
		h.Release()
		return nil, codedError(app.CodeTargetUnavailable, "policy not loaded", ErrTargetUnavailable)
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	tags := newOutboundView(h)
	decision, err := m.resolveNodeAccess(p, health, tags, key)
	if err != nil {
		h.Release()
		return nil, err
	}
	tag := decision.Tag
	conn, err := h.engine.DialContext(ctx, tag, network, Dest{Host: host, Port: port})
	if err != nil {
		h.Release()
		return nil, err
	}
	m.addLoad(key, 1)
	return h.track(conn, func() { m.addLoad(key, -1) }), nil
}

// recordOrdinaryLandingDemand records the landing node of a routing decision
// so the catalog can prioritize recently used relay outbounds. Decisions referencing a landing that is
// absent from the policy snapshot never create demand.
func (m *Manager) recordOrdinaryLandingDemand(p *domain.PolicySnapshot, d RouteDecision) {
	if d.Node == "" {
		return
	}
	if d.Managed && p != nil {
		if _, ok := m.findAccessLanding(p, d.Node); !ok {
			return
		}
	}
	m.recordLandingDemand(d.Node)
}

// pathHealthLoaded returns the published candidate health map without copying
// it. Published maps are replaced wholesale under pathMu, never mutated after
// publication, so callers may read them safely as long as they do not write.
func (m *Manager) pathHealthLoaded() domain.PathHealthIndex {
	h := m.pathHealth.Load()
	if h == nil {
		return domain.PathHealthIndex{}
	}
	return *h
}

// nodeAccessPathHealth returns the path health of the eligible node-access
// paths only (falling back to health carried on the path row), avoiding a
// per-connection copy of the whole path-health table.
func (m *Manager) nodeAccessPathHealth(eligible []domain.NodeAccessPath) domain.PathHealthIndex {
	out := make(domain.PathHealthIndex, len(eligible))
	base := m.pathHealthLoaded()
	for _, cand := range eligible {
		if h, ok := base[cand.Tag]; ok && (cand.Health.CheckedAt == nil || h.CheckedAt != nil && !h.CheckedAt.Before(*cand.Health.CheckedAt)) {
			out[cand.Tag] = h
			continue
		}
		if cand.Health.State != "" || cand.Health.CheckedAt != nil {
			out[cand.Tag] = cand.Health
		}
	}
	return out
}
