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

// managedChainForLanding returns the single managed node-access chain of a
// landing node, when the policy carries one. Explicit chains are never
// returned: they keep their own reference-only semantics.
func managedChainForLanding(chains []domain.Chain, landing domain.NodeKey) (domain.Chain, bool) {
	if landing == "" {
		return domain.Chain{}, false
	}
	for _, c := range chains {
		if c.Managed && c.Mode == domain.ChainModeNode && c.LandingNodeKey == landing {
			return c, true
		}
	}
	return domain.Chain{}, false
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

// nodeAccessPathUsable mirrors the candidate usability gate of
// domain.SelectNodeAccessCandidate for one eligible candidate.
func nodeAccessPathUsable(pathKey string, landing domain.NodeKey, eligible []domain.ChainCandidate, pathHealth domain.PathHealthIndex, routes []domain.NodeRoute, health domain.HealthIndex, now time.Time, staleAfter time.Duration) bool {
	cand, ok := findNodeChainCandidate(eligible, pathKey)
	if !ok {
		return false
	}
	h, has := pathHealth[pathKey]
	return domain.NodeAccessCandidateUsable(cand.Hops, landing, h, has, routes, health, now, staleAfter)
}

// nodeChainSampleTTL returns the freshness window of one node chain's
// candidate samples, derived from the actual tier probe cadence (managed T3
// runs at T2). Runtime selection, reachability and the read-only view all use
// this same rule; the global candidateSampleTTL setter covers auto chains.
func (m *Manager) nodeChainSampleTTL(chain domain.Chain) time.Duration {
	var tier domain.NodeTier
	if q := m.quality.Load(); q != nil {
		tier = q.Tier(chain.LandingNodeKey)
	}
	return domain.NodeChainCandidateSampleTTL(chain, tier)
}

// nodeAccessCurrentSelection is the read-only slice of the per-chain selection
// state that the next-selection computation needs (dwell start and the
// cooldown anchor); it never exposes mutable state.
type nodeAccessCurrentSelection struct {
	pathKey    string
	since      time.Time
	lastSwitch time.Time
	available  bool
}

func nodeAccessCurrentLocked(st *nodeChainSelectionState) nodeAccessCurrentSelection {
	if st == nil {
		return nodeAccessCurrentSelection{}
	}
	return nodeAccessCurrentSelection{
		pathKey:    st.pathKey,
		since:      st.since,
		lastSwitch: st.lastSwitch,
		available:  st.available,
	}
}

// nodeAccessSelectionResult is the pure next-selection result computed from the
// current engine generation, sample times, dwell/cooldown state, tolerance and
// the chain's tier-derived sample TTL.
type nodeAccessSelectionResult struct {
	chosen             domain.ChainCandidate
	found              bool
	landingUnavailable bool
	eligible           []domain.ChainCandidate
	pathHealth         domain.PathHealthIndex
	tolerance          int
	ttl                time.Duration
}

// computeNodeAccessSelection is the single read-only selection calculation
// used both by routing (evalNodeAccess) and by the runtime view that predicts
// the next connection. It takes the current engine outbound view, the sample
// clock, the current selection snapshot (dwell since + cooldown lastSwitch),
// tolerance and the chain TTL; it never mutates selection state, writes health
// or records demand.
func (m *Manager) computeNodeAccessSelection(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, chain domain.Chain, now time.Time, cur nodeAccessCurrentSelection) nodeAccessSelectionResult {
	res := nodeAccessSelectionResult{
		tolerance: m.AutoChainTolerance(),
		ttl:       m.nodeChainSampleTTL(chain),
	}
	landingOK := nodeAccessLandingUsable(p.Nodes, chain.LandingNodeKey)
	res.landingUnavailable = !landingOK
	if !landingOK {
		return res
	}
	res.eligible = nodeChainEligibleCandidates(chain, tags)
	res.pathHealth = m.nodeAccessPathHealth(res.eligible)
	if len(res.eligible) == 0 {
		return res
	}
	current := domain.NodeChainSelection{}
	if cur.available {
		current = domain.NodeChainSelection{PathKey: cur.pathKey, Since: cur.since}
	}
	chosen, ok := domain.SelectNodeAccessCandidate(res.eligible, res.pathHealth, p.Nodes, health, chain.LandingNodeKey, current, now, res.tolerance, res.ttl)
	if !ok {
		return res
	}
	// The pure selector enforces dwell+tolerance for a still-usable current
	// path. An additional cooldown floor throttles back-to-back proactive
	// switches after a forced (unavailable) switch.
	if cur.available && chosen.PathKey != cur.pathKey && !cur.lastSwitch.IsZero() &&
		now.Sub(cur.lastSwitch) < domain.NodeChainSwitchCooldown &&
		nodeAccessPathUsable(cur.pathKey, chain.LandingNodeKey, res.eligible, res.pathHealth, p.Nodes, health, now, res.ttl) {
		if prev, found := findNodeChainCandidate(res.eligible, cur.pathKey); found {
			chosen = prev
			if h, has := res.pathHealth[prev.PathKey]; has {
				chosen.Health = h
			}
		}
	}
	res.chosen = chosen
	res.found = true
	return res
}

// evalNodeAccess computes the current transparent path selection of one
// managed node-access chain, using the same selection state, dwell, cooldown
// and transition machinery as explicit node chains but the node-access
// availability rule (a down direct probe does not exclude the landing when a
// fresh end-to-end path sample proves it reachable). The next-selection math
// lives in computeNodeAccessSelection so the read-only runtime view shares it.
func (m *Manager) evalNodeAccess(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, chain domain.Chain, now time.Time, report bool) nodeChainEvalResult {
	var res nodeChainEvalResult
	m.nodeSelMu.Lock()
	defer m.nodeSelMu.Unlock()

	st := m.nodeChainStateLocked(chain.ID, chain.LandingNodeKey)
	sel := m.computeNodeAccessSelection(p, health, tags, chain, now, nodeAccessCurrentLocked(st))
	res.landingUnavailable = sel.landingUnavailable

	selectionChanged := false
	if sel.found {
		chosen := sel.chosen
		newState := nodeChainHealthState(sel.pathHealth, chosen.PathKey)
		if st.available && st.pathKey == chosen.PathKey {
			st.state = newState
		} else {
			st.pathKey = chosen.PathKey
			st.slot = chosen.Slot
			st.hops = append([]domain.NodeKey(nil), chosen.Hops...)
			st.since = now
			st.lastSwitch = now
			st.state = newState
			st.available = true
			selectionChanged = true
		}
		res.chosen = chosen
		res.found = true
	} else {
		if st.available || st.pathKey != "" {
			st.pathKey = ""
			st.slot = 0
			st.hops = nil
			st.available = false
			st.state = nodeChainStateUnavailable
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
		res.transition, res.changed = m.nodeAccessTransitionLocked(st, chain, sel.eligible, sel.pathHealth, p.Nodes, health, sel.tolerance, now, sel.ttl)
	}
	return res
}

// nodeAccessTransitionLocked is the node-access counterpart of
// nodeChainTransitionLocked: it builds the same chain.node_switched transition
// but judges the old path's usability with the node-access rule.
func (m *Manager) nodeAccessTransitionLocked(st *nodeChainSelectionState, chain domain.Chain, eligible []domain.ChainCandidate, pathHealth domain.PathHealthIndex, routes []domain.NodeRoute, health domain.HealthIndex, tolerance int, now time.Time, staleAfter time.Duration) (app.NodeChainSelectionTransition, bool) {
	if st.reported.pathKey == st.pathKey {
		st.reported.state = st.state
		return app.NodeChainSelectionTransition{}, false
	}
	old := st.reported
	newState := st.state
	if newState == "" {
		newState = nodeChainStateUnavailable
	}
	var reason string
	switch {
	case st.pathKey == "":
		reason = NodeChainReasonCurrentUnavailable
	case old.pathKey == "" && !old.hadSelection:
		reason = NodeChainReasonInitial
	case old.pathKey == "":
		reason = NodeChainReasonRecovered
	case nodeAccessPathUsable(old.pathKey, chain.LandingNodeKey, eligible, pathHealth, routes, health, now, staleAfter):
		reason = NodeChainReasonFaster
	default:
		reason = NodeChainReasonCurrentUnavailable
	}
	tr := app.NodeChainSelectionTransition{
		ChainID:        chain.ID,
		LandingNodeKey: chain.LandingNodeKey,
		OldPathKey:     old.pathKey,
		NewPathKey:     st.pathKey,
		OldHops:        append([]domain.NodeKey(nil), old.hops...),
		NewHops:        append([]domain.NodeKey(nil), st.hops...),
		OldSlot:        old.slot,
		NewSlot:        st.slot,
		OldState:       old.state,
		NewState:       newState,
		Reason:         reason,
		ToleranceMS:    tolerance,
	}
	if tr.OldState == "" {
		tr.OldState = nodeChainStateUnavailable
	}
	if tr.NewHops == nil {
		tr.NewHops = []domain.NodeKey{}
	}
	if tr.OldHops == nil {
		tr.OldHops = []domain.NodeKey{}
	}
	st.reported = nodeChainReportedSelection{
		pathKey:      st.pathKey,
		slot:         st.slot,
		hops:         append([]domain.NodeKey(nil), st.hops...),
		state:        newState,
		hadSelection: old.hadSelection || st.pathKey != "",
	}
	return tr, true
}

// nodeAccessReachable returns the landing nodes whose direct health is down
// but which are reachable through a fresh end-to-end candidate path sample.
// It is the reachability override ordinary candidate selection uses, so a
// landing recovered through transit is not filtered out of random/sticky
// candidate sets before the path can be chosen.
func (m *Manager) nodeAccessReachable(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView) map[domain.NodeKey]bool {
	reachable := map[domain.NodeKey]bool{}
	if p == nil {
		return reachable
	}
	pathHealth := m.pathHealthLoaded()
	for _, chain := range p.Chains {
		if chain.Mode != domain.ChainModeNode || !chain.Enabled || !chain.Managed {
			continue
		}
		landing := chain.LandingNodeKey
		if !nodeAccessLandingUsable(p.Nodes, landing) {
			continue
		}
		if nodeRouteUsable(p.Nodes, health, landing) {
			continue
		}
		ttl := m.nodeChainSampleTTL(chain)
		now := m.opts.Now()
		for _, cand := range chain.Candidates {
			if !cand.Active || cand.Slot < 0 || len(cand.Hops) == 0 {
				continue
			}
			if domain.ValidateNodeChainCandidate(chain.ID, landing, cand.Hops) != nil {
				continue
			}
			if !tags.candidateReady(chain.ID, cand) {
				continue
			}
			h, ok := pathHealth[cand.PathKey]
			if !ok {
				continue
			}
			if domain.NodeAccessCandidateUsable(cand.Hops, landing, h, true, p.Nodes, health, now, ttl) {
				reachable[landing] = true
				break
			}
		}
	}
	return reachable
}

// resolveNodeAccess resolves the effective path for an ordinary landing node:
// the managed node-access chain's currently selected candidate when one is
// available and its outbounds exist in the active engine generation, else a
// direct fallback when the landing node itself is routable. It never switches
// the landing and never falls back to another node or an explicit chain.
func (m *Manager) resolveNodeAccess(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, key domain.NodeKey) (RouteDecision, error) {
	if chain, ok := managedChainForLanding(p.Chains, key); ok && chain.Enabled {
		res := m.evalNodeAccess(p, health, tags, chain, m.opts.Now(), false)
		if res.found {
			chosen := res.chosen
			return RouteDecision{
				Tag:           domain.AutoChainTerminalTag(chain.ID, chosen.Slot, len(chosen.Hops)),
				Node:          key,
				ChainID:       chain.ID,
				CandidateSlot: chosen.Slot,
				PathKey:       chosen.PathKey,
				Managed:       true,
				Hops:          append([]domain.NodeKey(nil), chosen.Hops...),
			}, nil
		}
	}
	if nodeRouteUsable(p.Nodes, health, key) && tags.hasTag(NodeTag(key)) {
		return RouteDecision{Tag: NodeTag(key), Node: key, Hops: []domain.NodeKey{key}}, nil
	}
	if !nodeAccessLandingUsable(p.Nodes, key) {
		return RouteDecision{}, codedError(app.CodeTargetUnavailable, fmt.Sprintf("landing node %q unavailable", key), ErrTargetUnavailable)
	}
	return RouteDecision{}, codedError(app.CodeTargetUnavailable, fmt.Sprintf("landing node %q has no usable path", key), ErrTargetUnavailable)
}

// recordLandingDemand remembers that an ordinary entry routed to a landing
// node. The demand set drives app-side managed chain creation. It is bounded:
// the oldest entries are evicted when the map exceeds landingDemandLimit.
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
// used to create and prune managed node-access chains.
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

// NodeAccessRuntimeView reports the next connection decision of one managed
// node-access chain together with which candidate paths have all their
// outbounds in the active engine generation and whether an engine rebuild or
// reconcile is in flight. CurrentPathKey is computed by the same read-only
// selection function routing uses (computeNodeAccessSelection), using the
// current engine generation, sample clock, dwell/cooldown state, tolerance and
// the chain's tier-derived sample TTL. Reading the view never mutates selection
// state, emits events, or records landing demand.
func (m *Manager) NodeAccessRuntimeView(chainID int64) app.NodeAccessRuntimeView {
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
	chain, ok := p.ChainByID(chainID)
	if !ok {
		return view
	}
	tags := newOutboundView(h)
	for _, cand := range chain.Candidates {
		if !cand.Active || len(cand.Hops) == 0 || cand.Slot < 0 {
			continue
		}
		view.CandidateReady[cand.PathKey] = tags.candidateReady(chain.ID, cand)
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	m.nodeSelMu.Lock()
	cur := nodeAccessCurrentLocked(m.nodeSel[nodeChainSelectionKey(chainID)])
	sel := m.computeNodeAccessSelection(p, health, tags, chain, m.opts.Now(), cur)
	m.nodeSelMu.Unlock()
	view.Evaluated = true
	if sel.found {
		view.CurrentPathKey = sel.chosen.PathKey
	}
	return view
}

// DialNodeAccess dials a node through the path a new ordinary connection would
// use right now: the managed node-access chain's selected candidate when one
// is available, else the node's direct outbound. It is used by the on-demand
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
	if !nodeAccessLandingUsable(p.Nodes, key) {
		h.Release()
		return nil, codedError(app.CodeTargetUnavailable, fmt.Sprintf("landing node %q unavailable", key), ErrTargetUnavailable)
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	tags := newOutboundView(h)
	tag := NodeTag(key)
	if chain, ok := managedChainForLanding(p.Chains, key); ok && chain.Enabled {
		res := m.evalNodeAccess(p, health, tags, chain, m.opts.Now(), false)
		if res.found {
			cand := res.chosen
			if t := domain.AutoChainTerminalTag(chain.ID, cand.Slot, len(cand.Hops)); t != "" && tags.candidateReady(chain.ID, cand) {
				tag = t
			}
		}
	}
	if !h.engine.HasTag(tag) {
		h.Release()
		return nil, codedError(app.CodeTargetUnavailable, "node outbound not available", ErrTargetUnavailable)
	}
	conn, err := h.engine.DialContext(ctx, tag, network, Dest{Host: host, Port: port})
	if err != nil {
		h.Release()
		return nil, err
	}
	m.addLoad(key, 1)
	return h.track(conn, func() { m.addLoad(key, -1) }), nil
}

// recordExplorationDemand records bounded exploration demand for a filter's
// landing nodes that were excluded only because their effective path is
// unusable (direct probe down and no usable managed candidate yet).
// It runs only when an ordinary random/sticky entry had no candidate at all:
// a filter-matching node with a usable effective path (direct or managed)
// would have produced a candidate, so exploration never loosens routing for
// healthy alternatives and never touches nodes that fail a non-path filter
// axis (disabled, country, protocol, quality, IP family, source, tags) or a
// required service. The latency gate is a path measurement: an unusable path
// has no fresh latency, so it is left out of the screen and the retest
// supplies the measurement. One landing is recorded per decision, rotating
// across multiple excluded landings, so repeated failed traffic eventually
// covers them without registering every down node at once. The demand map
// dedupes and caps entries; app Reconcile enforces the managed cap and the
// shared outbound budget.
func (m *Manager) recordExplorationDemand(entryID int64, p *domain.PolicySnapshot, health domain.HealthIndex, quality domain.QualityIndex, services domain.ServiceIndex, effective map[domain.NodeKey]domain.EffectivePathObservation, f domain.Filter, tags outboundView, now time.Time) {
	if p == nil {
		return
	}
	// Any filter-matching node with a usable effective path (direct or managed)
	// means the empty candidate set is not caused by the landing's path alone;
	// do not explore.
	if len(domain.SelectEntryCandidates(p.Nodes, health, quality, services, effective, f, now)) > 0 {
		return
	}
	pathless := f
	pathless.MaxLatencyMS = nil
	excluded := make([]domain.NodeKey, 0, len(p.Nodes))
	for _, r := range p.Nodes {
		if r.Disabled {
			continue
		}
		ep := effective[r.Key]
		if ep.Known && ep.Usable {
			continue
		}
		h := domain.Health{}
		if health != nil {
			if v, ok := health[r.Key]; ok {
				h = v
			}
		}
		// A health-usable node excluded from candidates is excluded by its
		// outbound/engine state, not by a failed probe; exploring it would not
		// help.
		if h.State.Usable() {
			continue
		}
		if !pathless.MatchesIgnoringHealth(r, h, quality.Tier(r.Key)) {
			continue
		}
		if !services.RequiredPassAt(r.Key, r, f.RequiredServices, now, domain.ReachabilityResultTTL) {
			continue
		}
		if !tags.hasTag(NodeTag(r.Key)) {
			continue
		}
		excluded = append(excluded, r.Key)
	}
	if len(excluded) == 0 {
		return
	}
	sort.Slice(excluded, func(i, j int) bool { return excluded[i] < excluded[j] })
	idx := uint64(0)
	m.exploreMu.Lock()
	if m.exploreNext == nil {
		m.exploreNext = make(map[int64]uint64)
	}
	idx = m.exploreNext[entryID]
	m.exploreNext[entryID] = idx + 1
	m.exploreMu.Unlock()
	m.recordLandingDemand(excluded[idx%uint64(len(excluded))])
}

// recordOrdinaryLandingDemand records the landing node of an ordinary
// decision so the app can start optimizing it. Chain entries and explicit
// chain targets never create demand: their paths stay explicitly referenced.
func (m *Manager) recordOrdinaryLandingDemand(p *domain.PolicySnapshot, d RouteDecision) {
	switch d.Mode {
	case domain.EntryModeRandom, domain.EntryModeSticky:
		m.recordLandingDemand(d.Node)
	case domain.EntryModeSpecify:
		if d.ChainID == 0 {
			m.recordLandingDemand(d.Node)
			return
		}
		if p != nil {
			if c, ok := p.ChainByID(d.ChainID); ok && c.Managed {
				m.recordLandingDemand(d.Node)
			}
		}
	}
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
// candidates only (falling back to health carried on the candidate row),
// avoiding a per-connection copy of the whole path-health table.
func (m *Manager) nodeAccessPathHealth(eligible []domain.ChainCandidate) domain.PathHealthIndex {
	out := make(domain.PathHealthIndex, len(eligible))
	base := m.pathHealthLoaded()
	for _, cand := range eligible {
		if h, ok := base[cand.PathKey]; ok {
			out[cand.PathKey] = h
			continue
		}
		if cand.Health.State != "" || cand.Health.SampleCount > 0 || cand.Health.EWMAms > 0 || cand.Health.LatencyMS != nil {
			out[cand.PathKey] = cand.Health
		}
	}
	return out
}
