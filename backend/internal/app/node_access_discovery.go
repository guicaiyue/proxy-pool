package app

import (
	"context"
	"errors"
	"math"
	"sort"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Node-access background discovery.
//
// Every enabled landing node with at least one present source is in scope,
// independent of whether any port currently selects it or any account is bound
// to it. Reconcile builds one snapshot of the current facts, asks the pure
// scheduler in node_access_scheduler.go for one target set, and applies only
// that decision. The executor never picks a second winner.

const (
	// nodeAccessNoBenefitBackoff delays a landing whose path was fully measured
	// during its dwell and showed no port benefit (or still failed to meet a
	// port's latency limit) before it re-enters the rotation queue.
	nodeAccessNoBenefitBackoff = 30 * time.Minute
	// nodeAccessBoostTTL bounds a manual "measure now" priority boost.
	nodeAccessBoostTTL = 10 * time.Minute
	// nodeAccessMaxExploreRecords bounds the in-memory per-landing attempt table.
	nodeAccessMaxExploreRecords = 2048
)

// Discovery priorities: lower is more urgent.
const (
	nodeAccessPriorityPinned     = 0
	nodeAccessPriorityTraffic    = 1
	nodeAccessPriorityPortNeed   = 2
	nodeAccessPriorityNeed       = 3
	nodeAccessPriorityPortReady  = 4
	nodeAccessPriorityBackground = 5
)

// nodeAccessExploreRecord is the in-memory discovery state of one landing.
// LastAttempt is when the landing last entered a managed-chain batch (never
// cleared by rotation), so the queue advances round-robin over landings that
// were already tried instead of always re-testing the fixed first batch.
type nodeAccessExploreRecord struct {
	LastAttempt  time.Time
	BackoffUntil time.Time
}

// nodeAccessExplorable reports whether a landing is inside discovery scope:
// enabled, structurally valid, and still provided by at least one present
// source.
func nodeAccessExplorable(cfg domain.NodeConfig) bool {
	return !cfg.Disabled && len(cfg.SourceIDs) > 0 && autoChainNodeValid(cfg)
}

// nodeAccessExploreDwellFor gives a newly created (or newly first-observed)
// managed chain enough scheduled probe rounds to measure every transit
// candidate before rotation may reclaim it. A round spends slot 1 on the
// current selected candidate and slot 2 on the oldest untested candidate; a
// managed chain has up to three transit candidates (candidate_limit 4 with the
// fixed landing), so three tier intervals cover every transit once. Managed
// chains run at least at the T2 cadence (T1 = 60s, T2 / managed T3 = 300s).
func nodeAccessExploreDwellFor(tier domain.NodeTier) time.Duration {
	scheduling := domain.NodeChainSchedulingTier(nodeAccessManagedChain(""), tier)
	d := 3 * domain.NodeChainTierInterval(scheduling)
	if d < domain.NodeChainDwell {
		d = domain.NodeChainDwell
	}
	return d
}

func nodeAccessSampleHasData(h domain.ChainCandidateHealth) bool {
	return h.SampleCount > 0 || h.CheckedAt != nil || (h.State != "" && h.State != domain.HealthUnknown)
}

func nodeAccessHasFreshTransit(candidates []domain.ChainCandidate, now time.Time, staleAfter time.Duration) (best int64, count int) {
	for _, c := range candidates {
		if len(c.Hops) <= 1 {
			continue
		}
		lat, ok := domain.CandidateSampleLatency(c.Health, now, staleAfter)
		if !ok {
			continue
		}
		ms := int64(math.Round(lat))
		if count == 0 || ms < best {
			best = ms
		}
		count++
	}
	return best, count
}

// nodeAccessCandidateStale reports whether a candidate carries an aged or
// already-flagged sample. A fresh failed sample is not stale: it is a current
// result (unavailable health), not an invalidated one.
func nodeAccessCandidateStale(h domain.ChainCandidateHealth, now time.Time, staleAfter time.Duration) bool {
	if h.CheckedAt == nil {
		return false
	}
	if h.Stale {
		return true
	}
	return staleAfter > 0 && now.Sub(*h.CheckedAt) > staleAfter
}

func nodeAccessCandidatesStale(candidates []domain.ChainCandidate, now time.Time, staleAfter time.Duration) bool {
	for _, c := range candidates {
		if nodeAccessCandidateStale(c.Health, now, staleAfter) {
			return true
		}
	}
	return false
}

// nodeAccessWaitForOutcome derives the waiting reason shown in the detail
// panel from the path-selection outcome. An empty reason means the current
// result is settled (direct better, or a fresh transit path already current).
func nodeAccessWaitForOutcome(reason string, chosen *domain.ChainCandidate, directLatency float64, directValid, anyTransitData, anyTransitValid bool, minTransit float64, now time.Time, staleAfter time.Duration) (string, string) {
	switch reason {
	case NodeAccessReasonPendingEngine:
		return NodeAccessWaitPendingEngine, "引擎尚未加载该路径的出站标签，等待引擎就绪后重新评估"
	case NodeAccessReasonNoCandidates:
		return NodeAccessWaitMeasurement, "等待候选路径生成后开始测量"
	case NodeAccessReasonNoUsablePath, NodeAccessReasonLandingUnavailable:
		return NodeAccessWaitMeasurement, "暂无可用路径样本，等待下一轮路径探测"
	case NodeAccessReasonTransitUnmeasured:
		return NodeAccessWaitMeasurement, "等待中转候选完成实测"
	case NodeAccessReasonDirectUnmeasured:
		if chosen != nil && len(chosen.Hops) == 1 {
			return NodeAccessWaitMeasurement, "等待直连基准样本刷新"
		}
		return "", ""
	case NodeAccessReasonDirectFaster:
		if anyTransitData && !anyTransitValid {
			return NodeAccessWaitMeasurement, "中转样本已过期，等待下一轮探测刷新"
		}
		return "", ""
	case NodeAccessReasonWithinToleranceOrDwell:
		if chosen != nil && len(chosen.Hops) > 1 {
			if !domain.CandidateSampleFresh(chosen.Health, now, staleAfter) {
				return NodeAccessWaitMeasurement, "当前中转样本已过期，等待下一轮探测刷新"
			}
			return "", ""
		}
		if anyTransitValid && (!directValid || minTransit < directLatency) {
			return NodeAccessWaitDwell, "中转实测更快，驻留/容差期内暂不切换"
		}
		return "", ""
	default:
		return "", ""
	}
}

// nodeAccessPortAdmits is the single formal admission predicate for one port
// and one path observation. It deliberately reuses the same pure domain
// selectors as candidate previews: ordinary ports call
// domain.SelectEntryCandidates (with the runtime's reachability override) and
// specify ports call domain.Admits. It never performs I/O.
func nodeAccessPortAdmits(port nodeAccessPort, n *nodeAccessLanding, path domain.EffectivePathObservation) bool {
	if n == nil || !path.Known || !path.Usable {
		return false
	}
	if port.Specify {
		services := make(map[string]domain.ServiceObservation, len(n.ServiceEvidence))
		for name, so := range n.ServiceEvidence {
			services[name] = so
		}
		obs := domain.LandingObservation{
			Key:           n.Key,
			Name:          n.Config.Name,
			Route:         n.Route,
			Health:        domain.Health{},
			Tier:          n.Tier,
			QualityKnown:  n.QualityKnown,
			Path:          path,
			Services:      services,
			SourceMissing: len(n.Route.SourceIDs) == 0,
			OutboundKnown: n.OutboundKnown,
			Outbound:      n.Outbound,
			Observed:      true,
		}
		return domain.Admits(obs, port.Filter)
	}
	health := domain.HealthIndex{}
	if path.LatencyFresh && path.LatencyMS != nil {
		ms := *path.LatencyMS
		health[n.Key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms}
	}
	quality := domain.QualityIndex{}
	if n.Tier.Valid() {
		quality[n.Key] = n.Tier
	}
	services := domain.ServiceIndex{}
	if n.ServiceEntry != nil {
		services[n.Key] = *n.ServiceEntry
	}
	effective := map[domain.NodeKey]domain.EffectivePathObservation{n.Key: path}
	return len(domain.SelectEntryCandidates([]domain.NodeRoute{n.Route}, health, quality, services, effective, port.Filter, n.Now)) > 0
}

// nodeAccessPortAdmitsIgnoringService asks whether the current path already
// satisfies every non-service requirement of the port. A landing whose path
// is good enough this way does not need a discovery slot just because its
// service evidence is missing or stale: RetestOnce can probe the service
// directly once the path is within the latency gate. This helper must never
// be used for formal admission; it only decides whether pending service
// evidence needs path exploration.
func nodeAccessPortAdmitsIgnoringService(port nodeAccessPort, n *nodeAccessLanding, path domain.EffectivePathObservation) bool {
	if len(port.Filter.RequiredServices) == 0 {
		return nodeAccessPortAdmits(port, n, path)
	}
	port.Filter.RequiredServices = nil
	return nodeAccessPortAdmits(port, n, path)
}

// nodeAccessDirectSample returns the direct baseline sample for a landing.
// When the managed chain currently routes through a transit prefix the
// effective observation is the transit latency, so the direct baseline must
// come from the chain's direct candidate; otherwise the effective observation
// already is the direct route (including the single-hop managed fallback).
func nodeAccessDirectSample(n *nodeAccessLanding, ep domain.EffectivePathObservation, cands []domain.ChainCandidate, now time.Time, tier domain.NodeTier) (int64, bool) {
	if !ep.Transit {
		if ep.LatencyFresh && ep.LatencyMS != nil {
			return *ep.LatencyMS, true
		}
	}
	if n != nil && n.Chain != nil {
		ttl := nodeChainSampleTTL(*n.Chain, tier)
		for _, c := range cands {
			if len(c.Hops) == 1 && c.Hops[0] == n.Key {
				if lat, ok := domain.CandidateSampleLatency(c.Health, now, ttl); ok {
					return int64(math.Round(lat)), true
				}
			}
		}
	}
	return 0, false
}

func nodeAccessNodeNeedsExplore(n *nodeAccessLanding) bool {
	if n == nil {
		return false
	}
	if !n.Effective.Known || !n.Effective.Usable {
		return true
	}
	if n.PortMatched {
		if n.HasLimit {
			if !n.Effective.LatencyFresh || n.Effective.LatencyMS == nil {
				return true
			}
			return *n.Effective.LatencyMS > n.MinLimitMS
		}
		// A port without a latency limit only needs a usable effective path.
		return false
	}
	// Unmatched landings are still explored for a fresh effective sample and
	// for a usable path; a healthy direct sample already covers the baseline.
	return !n.Effective.LatencyFresh || n.Effective.LatencyMS == nil
}

// loadManagedCandidates reads the active candidate rows (with their rolling
// path health) of every managed chain once.
func (s *NodeAccessService) loadManagedCandidates(ctx context.Context, chains []domain.Chain) (map[int64][]domain.ChainCandidate, error) {
	out := make(map[int64][]domain.ChainCandidate, len(chains))
	for _, c := range chains {
		if !c.Managed {
			continue
		}
		cands, err := s.store.ListChainCandidates(ctx, c.ID)
		if err != nil {
			return nil, mapStoreErr(err)
		}
		out[c.ID] = cands
	}
	return out, nil
}

// nodeAccessEffectiveView reads the routing view (runtime when available, store
// fallback otherwise) for discovery classification.
func (s *NodeAccessService) nodeAccessEffectiveView(ctx context.Context, configs []domain.NodeConfig) (candidateView, error) {
	var quality domain.QualityRead
	if s.catalog != nil {
		quality = s.catalog.QualityRead()
	}
	return readCandidateView(ctx, s.clock, s.store, s.engine, quality, configs)
}

// nodeAccessProgressSnapshot copies the discovery-owned state under s.mu.
func (s *NodeAccessService) nodeAccessProgressSnapshot() nodeAccessProgress {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := newNodeAccessProgress()
	for k, v := range s.explore {
		out.Records[k] = v
	}
	for k, v := range s.managedSince {
		out.ManagedSince[k] = v
	}
	for k, v := range s.rotationSeen {
		if v {
			out.Seen[k] = true
		}
	}
	for k, v := range s.pairSeen {
		if v {
			out.PairSeen[k] = true
		}
	}
	for k, v := range s.pairAttempt {
		out.PairAttempt[k] = v
	}
	for k, v := range s.portSig {
		out.PortSig[k] = v
	}
	for k, v := range s.pending {
		out.Pending[k] = v
	}
	for k, v := range s.boost {
		out.Boost[k] = v
	}
	for k, v := range s.inflight {
		if v > 0 {
			out.Inflight[k] = v
		}
	}
	out.Cursor = s.portCursor
	return out
}

// buildNodeAccessSnapshot reads the current facts once and derives the
// discovery classification. It never mutates service state and does not run
// the planner. Entries are read exactly once so Reconcile's pre-publish read
// count stays stable (demand, explicit references, snapshot).
func (s *NodeAccessService) buildNodeAccessSnapshot(ctx context.Context, configs []domain.NodeConfig, health domain.HealthIndex, settings domain.Settings, demand nodeAccessDemandSet, chains []domain.Chain, managedByLanding map[domain.NodeKey]domain.Chain, withCandidates bool) (*nodeAccessSnapshot, error) {
	now := s.clock.Now()
	view, err := s.nodeAccessEffectiveView(ctx, configs)
	if err != nil {
		return nil, err
	}
	fallback := view.direct
	if fallback == nil {
		fallback = effectiveFromState(view.routes, view.health, view.outbounds, view.outboundsChecked, nil, now)
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	progress := s.nodeAccessProgressSnapshot()
	candidates := map[int64][]domain.ChainCandidate{}
	if withCandidates {
		candidates, err = s.loadManagedCandidates(ctx, chains)
		if err != nil {
			return nil, err
		}
	}
	routeByKey := make(map[domain.NodeKey]domain.NodeRoute, len(configs))
	for _, route := range nodeRoutesFromConfigs(configs) {
		routeByKey[route.Key] = route
	}
	ports := make([]nodeAccessPort, 0, len(entries))
	for _, e := range entries {
		if !e.Enabled || e.Mode == domain.EntryModeChain {
			continue
		}
		ports = append(ports, nodeAccessPort{
			EntryID: e.ID,
			Filter:  e.Filter,
			Specify: e.Mode == domain.EntryModeSpecify,
			System:  e.SystemSlot != "",
		})
	}
	sort.Slice(ports, func(i, j int) bool { return ports[i].EntryID < ports[j].EntryID })
	portRank := func(index int) int {
		if len(ports) == 0 {
			return 0
		}
		// Rotate the tie-break origin so equal-priority landings from different
		// ports take turns at the front of the queue.
		origin := progress.Cursor % int64(len(ports))
		return (index - int(origin) + len(ports)) % len(ports)
	}
	snap := &nodeAccessSnapshot{
		Now:              now,
		Ports:            ports,
		Landings:         map[domain.NodeKey]*nodeAccessLanding{},
		Assessments:      map[nodeAccessPair]nodeAccessAssessment{},
		Chains:           chains,
		ManagedByLanding: managedByLanding,
		Progress:         progress,
	}
	for _, cfg := range configs {
		if !nodeAccessExplorable(cfg) {
			continue
		}
		key := cfg.Key
		route, ok := routeByKey[key]
		if !ok {
			route = domain.NodeRoute{Key: key, Protocol: cfg.Protocol, Country: cfg.Country, ExitCountry: cfg.ExitCountry, ExitIP: cfg.ExitIP, SourceIDs: cfg.SourceIDs, Tags: cfg.Tags, Disabled: cfg.Disabled}
		}
		tier := view.quality.Tier(key)
		demandEntry := demand.byKey[key]
		n := &nodeAccessLanding{
			Key:      key,
			Config:   cfg,
			Pinned:   demandEntry.Pinned,
			Traffic:  demand.contains(key) && !demandEntry.Pinned,
			PortRank: len(ports) + 1,
			Now:      now,
			LastUsed: demandEntry.LastUsed,
			InFlight: progress.Inflight[key],
		}
		for i, port := range ports {
			if !port.Filter.MatchesDurable(route, tier) {
				continue
			}
			n.PortMatched = true
			n.Ports = append(n.Ports, port)
			if r := portRank(i); r < n.PortRank {
				n.PortRank = r
			}
			if port.Filter.MaxLatencyMS != nil {
				lim := *port.Filter.MaxLatencyMS
				if !n.HasLimit || lim < n.MinLimitMS {
					n.HasLimit = true
					n.MinLimitMS = lim
				}
			}
		}
		if c, ok := managedByLanding[key]; ok {
			cc := c
			n.HasChain = true
			n.Chain = &cc
		}
		var chainCands []domain.ChainCandidate
		if n.Chain != nil {
			chainCands = candidates[n.Chain.ID]
		}
		n.Candidates = chainCands
		nodeAccessApplyViewFacts(n, view, route, tier, fallback, now)
		n.Need = nodeAccessNodeNeedsExplore(n)
		switch {
		case n.Pinned:
			n.Priority = nodeAccessPriorityPinned
		case n.Traffic:
			n.Priority = nodeAccessPriorityTraffic
		case n.PortMatched && n.Need:
			n.Priority = nodeAccessPriorityPortNeed
		case n.Need:
			n.Priority = nodeAccessPriorityNeed
		case n.PortMatched:
			n.Priority = nodeAccessPriorityPortReady
		default:
			n.Priority = nodeAccessPriorityBackground
		}
		if boostedAt, ok := progress.Boost[key]; ok && now.Sub(boostedAt) < nodeAccessBoostTTL && !boostedAt.After(now) {
			n.Boosted = true
			if n.Priority > nodeAccessPriorityPortNeed {
				n.Priority = nodeAccessPriorityPortNeed
			}
		}
		if rec, ok := progress.Records[key]; ok {
			n.LastAttempt = rec.LastAttempt
			n.BackoffUntil = rec.BackoffUntil
		}
		n.Seen = progress.Seen[key] || !n.LastAttempt.IsZero()
		for _, port := range n.Ports {
			snap.Assessments[nodeAccessPair{EntryID: port.EntryID, Landing: key}] = nodeAccessAssess(port, n, now)
		}
		snap.Landings[key] = n
		snap.Order = append(snap.Order, key)
	}
	sort.Slice(snap.Order, func(i, j int) bool { return snap.Order[i] < snap.Order[j] })
	return snap, nil
}

// nodeAccessServiceEvidenceMap derives the specify-port observation map from
// one service index entry and the same route/time used for admission. Keeping
// this beside nodeAccessApplyViewFacts prevents a recheck from refreshing
// ServiceEntry while leaving specify's old ServiceEvidence snapshot behind.
func nodeAccessServiceEvidenceMap(idx domain.ServiceIndexEntry, route domain.NodeRoute, now time.Time) map[string]domain.ServiceObservation {
	evidence := make(map[string]domain.ServiceObservation, len(domain.BuiltinServiceKeys))
	for _, name := range domain.BuiltinServiceKeys {
		so := domain.ServiceObservation{}
		if status, found := idx.Statuses[name]; found {
			so.Known = true
			so.Status = status
			so.Fresh, _ = idx.EvidenceAt(route, now, reachabilityResultTTL)
			if !idx.CheckedAt.IsZero() {
				at := idx.CheckedAt
				so.CheckedAt = &at
			}
		}
		evidence[name] = so
	}
	return evidence
}

// nodeAccessApplyViewFacts installs every field derived from one effective
// view read. Both snapshot construction and pre-delete revalidation call it so
// route, tier, quality/outbound facts, effective/direct paths, service entry
// and specify's service evidence always describe the same generation.
func nodeAccessApplyViewFacts(
	n *nodeAccessLanding,
	view candidateView,
	route domain.NodeRoute,
	tier domain.NodeTier,
	fallback map[domain.NodeKey]domain.EffectivePathObservation,
	now time.Time,
) {
	if n == nil {
		return
	}
	n.Now = now
	n.Route = route
	n.Tier = tier
	n.QualityKnown = view.qualityState == domain.QualityStateOK && tier.Valid()
	n.OutboundKnown = view.outboundsChecked
	n.Outbound = view.outbounds[n.Key]
	n.ServiceEntry = nil
	n.ServiceEvidence = nil
	if idx, ok := view.services[n.Key]; ok {
		entry := idx
		n.ServiceEntry = &entry
		n.ServiceEvidence = nodeAccessServiceEvidenceMap(entry, route, now)
	}
	n.Effective = view.effective[n.Key]
	n.EffectiveAt = time.Time{}
	if n.Effective.CheckedAt != nil {
		n.EffectiveAt = *n.Effective.CheckedAt
	}
	n.Fallback = domain.EffectivePathObservation{}
	if fb, ok := fallback[n.Key]; ok {
		n.Fallback = fb
	}
	n.DirectMS, n.DirectFresh = nodeAccessDirectSample(n, n.Effective, n.Candidates, now, tier)
}

// nodeAccessQueueInfo computes the queue/waiting facts for one landing for the
// read-only view: whether it is in backoff, whether it is waiting for capacity
// or budget, how many eligible landings are still queued, and how many
// candidates of its managed chain were never measured.
func (s *NodeAccessService) nodeAccessQueueInfo(ctx context.Context, key domain.NodeKey, cfg domain.NodeConfig, configs []domain.NodeConfig, health domain.HealthIndex, demand nodeAccessDemandSet, chains []domain.Chain, managedByLanding map[domain.NodeKey]domain.Chain) (*nodeAccessLanding, int, int, error) {
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return nil, 0, 0, mapStoreErr(err)
	}
	snap, err := s.buildNodeAccessSnapshot(ctx, configs, health, settings, demand, chains, managedByLanding, false)
	if err != nil {
		return nil, 0, 0, err
	}
	n := snap.Landings[key]
	queued := 0
	for _, other := range snap.Order {
		on := snap.Landings[other]
		if on.HasChain {
			continue
		}
		if on.backoffActive(snap.Now) {
			continue
		}
		queued++
	}
	untested := 0
	if c, ok := managedByLanding[key]; ok {
		cands, cerr := s.store.ListChainCandidates(ctx, c.ID)
		if cerr == nil {
			for _, cand := range cands {
				if !nodeAccessSampleHasData(cand.Health) {
					untested++
				}
			}
		}
	}
	return n, queued, untested, nil
}

// nodeAccessInflightCount reads the in-flight manual measurement refcount.
func (s *NodeAccessService) nodeAccessInflightCount(key domain.NodeKey) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inflight[key]
}

// nodeAccessInflightBegin registers one in-flight manual measurement for the
// landing before the reconcile that must protect it. The returned release is
// idempotent.
func (s *NodeAccessService) nodeAccessInflightBegin(key domain.NodeKey) func() {
	// Register under the landing lock so a Reconcile delete that is already
	// holding this landing lock either observes the request before deleting or
	// finishes first; a request registered here is never deleted by an older
	// pass.
	unlockLanding := s.landingLock(key)
	s.mu.Lock()
	if s.inflight == nil {
		s.inflight = map[domain.NodeKey]int{}
	}
	s.inflight[key]++
	s.mu.Unlock()
	unlockLanding()
	var once bool
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if once {
			return
		}
		once = true
		if s.inflight[key] <= 1 {
			delete(s.inflight, key)
			return
		}
		s.inflight[key]--
	}
}

// nodeAccessLandingProtectedNow re-checks one reusable managed landing just
// before its delete is committed. The snapshot may be stale by a few
// milliseconds: a service retest can publish PASS, a pinned account or live
// traffic can appear, or a manual measurement can register. Those facts make
// the landing needed even though the planner saw it as an ordinary donor.
//
// The check is deliberately narrow: it reads the current demand, runtime
// routing view and entries for this one landing instead of rebuilding a full
// snapshot for every chain, and it only reads in-memory/runtime state (no
// network probes) while the delete locks are held. Structural invalidation is
// handled separately and never goes through this check.
func (s *NodeAccessService) nodeAccessLandingProtectedNow(
	ctx context.Context,
	landing *nodeAccessLanding,
	snap *nodeAccessSnapshot,
	configs []domain.NodeConfig,
	configByKey map[domain.NodeKey]domain.NodeConfig,
	health domain.HealthIndex,
) (bool, error) {
	if landing == nil {
		return true, nil
	}
	if s.nodeAccessInflightCount(landing.Key) > 0 {
		return true, nil
	}
	demand, err := s.demandSet(ctx, configByKey, health)
	if err != nil {
		return false, err
	}
	if _, ok := demand.byKey[landing.Key]; ok {
		return true, nil
	}
	view, err := s.nodeAccessEffectiveView(ctx, configs)
	if err != nil {
		return false, err
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return false, mapStoreErr(err)
	}
	// The snapshot may be older than the observations just read. Judge with a
	// time captured after the latest read, not with Reconcile's start time:
	// a probe that finished a millisecond after the snapshot is fresh, not a
	// future record to discard.
	now := s.clock.Now()
	ports := make([]nodeAccessPort, 0, len(entries))
	for _, e := range entries {
		if !e.Enabled || e.Mode == domain.EntryModeChain {
			continue
		}
		ports = append(ports, nodeAccessPort{
			EntryID: e.ID,
			Filter:  e.Filter,
			Specify: e.Mode == domain.EntryModeSpecify,
			System:  e.SystemSlot != "",
		})
	}
	if len(ports) == 0 {
		return false, nil
	}
	fallback := view.direct
	if fallback == nil {
		fallback = effectiveFromState(view.routes, view.health, view.outbounds, view.outboundsChecked, nil, now)
	}
	// Route and tier belong to the same effective-view read as the path and
	// service facts. Reusing the snapshot's old route/tier here would mix two
	// generations: a just-promoted quality tier or changed exit country would
	// still fail the port match and let its only admitted chain be deleted.
	var route domain.NodeRoute
	found := false
	for _, r := range view.routes {
		if r.Key == landing.Key {
			route = r
			found = true
			break
		}
	}
	if !found || route.Disabled {
		// If the current identity cannot be confirmed, the safe action is to
		// keep the row for the next pass rather than delete on stale facts.
		return true, nil
	}
	if view.qualityState != domain.QualityStateOK {
		// An unavailable/stale quality read cannot confirm whether a
		// quality-gated port still needs this landing.
		return true, nil
	}
	fresh := *landing
	nodeAccessApplyViewFacts(&fresh, view, route, view.quality.Tier(landing.Key), fallback, now)
	for _, port := range ports {
		if !port.Filter.MatchesDurable(fresh.Route, fresh.Tier) {
			continue
		}
		a := nodeAccessAssess(port, &fresh, now)
		if !a.Matched {
			continue
		}
		// A fresh PASS (or non-service path) that formal admission now needs
		// the managed path for protects the landing even if the snapshot had
		// classified it as a donor.
		if a.Required {
			return true, nil
		}
		if a.PendingVerification {
			since := nodeAccessPendingSince(snap.Progress, a.Pair, a.ExitSignature, now)
			if now.Sub(since) < nodeAccessPendingWindow() {
				return true, nil
			}
		}
	}
	return false, nil
}

// Reconcile is the single-flight background discovery pass for managed
// node-access chains. Every enabled landing with a valid source is scanned,
// the pure planner selects the target set, and this pass applies exactly that
// decision: structural cleanup, deletes, creates, candidate refresh and
// progress persistence. All changes of one pass are published in one catalog
// refresh.
func (s *NodeAccessService) Reconcile(ctx context.Context) (NodeAccessSyncResult, error) {
	if s == nil {
		return NodeAccessSyncResult{}, nil
	}
	// Without a runtime there is nothing to route a managed chain through;
	// discovery is a no-op (pure store/budget fixtures keep their own chains).
	if s.engine == nil {
		return NodeAccessSyncResult{At: s.clock.Now()}, nil
	}
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()
	unlockBudget := s.budget.lock()
	defer unlockBudget()

	now := s.clock.Now()
	result := NodeAccessSyncResult{
		Created:    []domain.NodeKey{},
		Removed:    []domain.NodeKey{},
		Capped:     []domain.NodeKey{},
		OverBudget: []domain.NodeKey{},
		Failed:     []domain.NodeKey{},
		At:         now,
	}
	var firstErr error
	noteErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	configByKey := make(map[domain.NodeKey]domain.NodeConfig, len(configs))
	for _, cfg := range configs {
		configByKey[cfg.Key] = cfg
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	demand, err := s.demandSet(ctx, configByKey, health)
	if err != nil {
		return result, err
	}
	result.Demanded = len(demand.entries)
	for _, d := range demand.entries {
		if d.Pinned {
			result.Pinned++
		}
	}

	chains, err := s.store.ListChains(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	refs, err := referencedChainIDs(ctx, s.store)
	if err != nil {
		return result, err
	}
	baseBudget := 0
	allManaged := make([]domain.Chain, 0)
	for _, c := range chains {
		if c.Managed {
			allManaged = append(allManaged, c)
			continue
		}
		if c.Mode == domain.ChainModeNode && c.Enabled && refs[c.ID] {
			baseBudget += nodeChainOutboundCost(c)
		}
	}
	managedByLanding := map[domain.NodeKey]domain.Chain{}
	for _, c := range allManaged {
		if _, ok := managedByLanding[c.LandingNodeKey]; !ok {
			managedByLanding[c.LandingNodeKey] = c
		}
	}

	snap, err := s.buildNodeAccessSnapshot(ctx, configs, health, settings, demand, chains, managedByLanding, true)
	if err != nil {
		return result, err
	}
	snap.Budget = NodeChainOutboundBudget - baseBudget
	if snap.Budget < 0 {
		snap.Budget = 0
	}
	result.Eligible = len(snap.Order)

	s.mu.Lock()
	prevCapped := keySet(s.lastSync.Capped)
	prevOverBudget := keySet(s.lastSync.OverBudget)
	s.mu.Unlock()

	progress := snap.Progress.clone()
	alloc := planNodeAccessAllocation(snap, progress)
	states, structural, _ := nodeAccessPlanStates(snap)

	// Keep set: primary non-structural chains selected by the planner.
	keep := map[int64]bool{}
	for _, key := range snap.Order {
		st := states[key]
		if st == nil || st.chain == nil {
			continue
		}
		if g, ok := alloc.Target[key]; ok && g.Existing {
			keep[st.chain.ID] = true
		}
	}
	chainByID := make(map[int64]domain.Chain, len(snap.Chains))
	for _, c := range snap.Chains {
		chainByID[c.ID] = c
	}

	// Delete phase. Only the planner's delete list is applied; each delete is
	// re-validated under the landing and chain locks. An in-flight manual
	// measurement that the planner could not see (registered after the
	// snapshot) cancels this delete instead of letting a second chain become
	// the victim; the next pass will see the refcount and protect it.
	changed := false
	removedIDs := map[int64]bool{}
	knownRows := map[int64]domain.Chain{}
	deleteList := make([]domain.Chain, 0, len(alloc.Delete))
	for _, id := range alloc.Delete {
		if c, ok := chainByID[id]; ok {
			deleteList = append(deleteList, c)
		}
	}
	for _, c := range deleteList {
		landing := c.LandingNodeKey
		unlockLanding := s.landingLock(landing)
		unlockChain := lockNodeChain(c.ID)
		fresh, gerr := s.store.GetChain(ctx, c.ID)
		switch {
		case errors.Is(gerr, domain.ErrNotFound):
			changed = true
			removedIDs[c.ID] = true
			delete(knownRows, c.ID)
		case gerr != nil:
			noteErr(mapStoreErr(gerr))
		case !fresh.Managed:
			// Never delete an explicit chain from here.
		case fresh.LandingNodeKey != landing:
			// The row changed under us; the next pass will classify it.
		default:
			targeted := false
			if _, ok := alloc.Target[landing]; ok {
				targeted = true
			}
			protected := false
			st := states[landing]
			primary := st != nil && st.chain != nil && st.chain.ID == c.ID
			if primary && !targeted {
				var perr error
				protected, perr = s.nodeAccessLandingProtectedNow(ctx, st.landing, snap, configs, configByKey, health)
				if perr != nil {
					// Inconclusive evidence must not turn into a deletion.
					noteErr(perr)
					protected = true
				}
			}
			if !protected && !targeted && s.nodeAccessInflightCount(landing) > 0 {
				// A manual measurement arrived after the snapshot. Skip the
				// delete and let the next pass protect it; do not pick another
				// chain in this pass.
				protected = true
			}
			if protected {
				// A late service PASS, pinned account, live traffic or manual
				// measurement made this landing needed after the plan was
				// built. Cancel only this delete; remaining real capacity
				// decides later creates, and the next pass re-evaluates.
				s.Wake()
			} else if derr := s.store.DeleteChain(ctx, fresh.ID, fresh.Revision); derr != nil {
				if errors.Is(derr, domain.ErrNotFound) {
					removedIDs[c.ID] = true
					delete(knownRows, fresh.ID)
				} else if !errors.Is(derr, domain.ErrPrecondition) {
					noteErr(mapStoreErr(derr))
				}
			} else {
				changed = true
				removedIDs[c.ID] = true
				delete(knownRows, fresh.ID)
				result.Removed = append(result.Removed, landing)
			}
		}
		unlockChain()
		unlockLanding()
	}

	// Recompute actual residual capacity after deletions; a failed delete keeps
	// its row and reserves budget. Every planned creation is admitted against
	// these actual rows, never against the planner's intent.
	remaining, rerr := s.store.ListChains(ctx)
	if rerr != nil {
		noteErr(mapStoreErr(rerr))
		remaining = make([]domain.Chain, 0, len(snap.Chains))
		for _, c := range snap.Chains {
			if removedIDs[c.ID] {
				continue
			}
			remaining = append(remaining, c)
		}
	}
	actualManagedCount := 0
	actualManagedCost := 0
	remainingByLanding := map[domain.NodeKey]bool{}
	for _, c := range remaining {
		if !c.Managed || c.Mode != domain.ChainModeNode {
			continue
		}
		actualManagedCount++
		remainingByLanding[c.LandingNodeKey] = true
		if c.Enabled {
			actualManagedCost += nodeChainOutboundCost(c)
		}
	}
	for _, c := range remaining {
		knownRows[c.ID] = c
	}
	usedNames := make(map[string]bool, len(remaining)+len(alloc.Order))
	for _, c := range remaining {
		usedNames[c.Name] = true
	}

	createLandings := make([]domain.NodeKey, 0, len(alloc.Order))
	for _, landing := range alloc.Order {
		if g, ok := alloc.Target[landing]; ok && !g.Existing {
			createLandings = append(createLandings, landing)
		}
	}
	createdNow := map[domain.NodeKey]bool{}
	slow := nodeChainSlowRefreshInterval(settings)
	for _, landing := range createLandings {
		cost := nodeChainOutboundCost(nodeAccessManagedChain(landing))
		if remainingByLanding[landing] {
			// A planned replacement's delete failed (or a concurrent row
			// appeared before we listed); never create a second managed chain
			// for the same landing. The next pass will re-evaluate the row.
			result.Failed = append(result.Failed, landing)
			s.logNodeAccess(ctx, "warn", "node access create skipped: landing already managed", map[string]any{
				"landing": string(landing),
			})
			continue
		}
		if actualManagedCount >= NodeAccessMaxLandings {
			result.Capped = append(result.Capped, landing)
			continue
		}
		if baseBudget+actualManagedCost+cost > NodeChainOutboundBudget {
			result.OverBudget = append(result.OverBudget, landing)
			continue
		}
		unlockLanding := s.landingLock(landing)
		name := nodeAccessInternalNameFor(landing, usedNames)
		chain := nodeAccessManagedChainNamed(landing, name)
		created, cerr := s.store.CreateChainWithCandidates(ctx, chain, now, func(c domain.Chain) []domain.ChainCandidate {
			return buildNodeChainCandidates(c, configs, health)
		})
		switch {
		case cerr == nil:
			changed = true
			knownRows[created.ID] = created
			usedNames[name] = true
			actualManagedCount++
			actualManagedCost += cost
			result.Created = append(result.Created, landing)
			createdNow[landing] = true
		case errors.Is(cerr, domain.ErrConflict):
			// A managed chain for this landing appeared concurrently. Keep it
			// only if it is a valid managed chain and ensure its candidates.
			reloaded, rerr := s.store.ListChains(ctx)
			if rerr != nil {
				noteErr(mapStoreErr(rerr))
			} else {
				found := false
				for _, c := range reloaded {
					if c.Managed && c.Mode == domain.ChainModeNode && c.LandingNodeKey == landing {
						found = true
						knownRows[c.ID] = c
						usedNames[c.Name] = true
						keep[c.ID] = true
						if _, ferr := s.ensureManagedCandidates(ctx, c, configs, health, slow, now); ferr != nil {
							result.Failed = append(result.Failed, landing)
							noteErr(ferr)
						}
						actualManagedCount++
						if c.Enabled {
							actualManagedCost += nodeChainOutboundCost(c)
						}
						createdNow[landing] = true
						// The concurrent row was not in this pass's snapshot;
						// publish so routing sees it without waiting for a
						// later change.
						changed = true
						break
					}
				}
				if !found {
					result.Failed = append(result.Failed, landing)
					s.logNodeAccess(ctx, "warn", "node access managed chain create conflict", map[string]any{
						"landing": string(landing), "error": cerr.Error(),
					})
				}
			}
		default:
			// The atomic create rolled the chain row back together with the
			// failed candidate write; nothing is kept in this pass.
			result.Failed = append(result.Failed, landing)
			noteErr(mapStoreErr(cerr))
		}
		unlockLanding()
	}

	// Repair / refresh candidates of every kept managed chain (created chains
	// already carry fresh candidates).
	for _, c := range snap.Chains {
		if structural[c.ID] || removedIDs[c.ID] || !keep[c.ID] {
			continue
		}
		if createdNow[c.LandingNodeKey] {
			continue
		}
		cchg, ferr := s.ensureManagedCandidates(ctx, c, configs, health, slow, now)
		if ferr != nil {
			result.Failed = append(result.Failed, c.LandingNodeKey)
			s.logNodeAccess(ctx, "warn", "node access candidate refresh failed", map[string]any{
				"landing": string(c.LandingNodeKey), "chain_id": c.ID, "error": ferr.Error(),
			})
			continue
		}
		if cchg {
			changed = true
		}
	}

	// Report Managed and the actual chain set from the rows that exist now.
	finalRows, ferr := s.store.ListChains(ctx)
	readbackTrusted := true
	if ferr != nil {
		noteErr(mapStoreErr(ferr))
		// The final reread failed after creates/adoptions were already
		// confirmed. Fall back to every row this pass still knows to exist
		// (remaining rows plus confirmed creates and conflict adoptions), never
		// to the pre-create list. If even the post-delete read failed, the
		// fallback is not trustworthy enough to publish as lastSync.
		readbackTrusted = rerr == nil
		finalRows = make([]domain.Chain, 0, len(knownRows))
		for _, c := range knownRows {
			finalRows = append(finalRows, c)
		}
	}
	actualChain := map[domain.NodeKey]bool{}
	remainingChain := map[domain.NodeKey]bool{}
	actual := 0
	for _, c := range finalRows {
		if !c.Managed || c.Mode != domain.ChainModeNode {
			continue
		}
		actual++
		remainingChain[c.LandingNodeKey] = true
		// A structural row (disabled or no longer eligible) is not a usable
		// managed path; a failed structural delete must not hide the landing
		// from the queue or make a waiting reason look satisfied.
		if c.Enabled {
			if _, ok := snap.Landings[c.LandingNodeKey]; ok {
				actualChain[c.LandingNodeKey] = true
			}
		}
	}
	result.Managed = actual

	// Persist the in-memory discovery state: attempt times for fairness,
	// backoff for no-benefit landings, managed-since for the measurement dwell,
	// pending verification windows, per-port coverage history and the fairness
	// cursor for the port tie-break.
	records := progress.Records
	since := progress.ManagedSince
	for _, c := range deleteList {
		if !removedIDs[c.ID] {
			continue
		}
		key := c.LandingNodeKey
		st := states[key]
		if structural[c.ID] || st == nil {
			delete(since, key)
			delete(records, key)
			continue
		}
		rec := records[key]
		if rec.LastAttempt.IsZero() {
			rec.LastAttempt = st.created
		}
		// Only a fully measured no-benefit landing enters backoff. A chain
		// reclaimed by capacity, an optimization donor or a pending donor
		// keeps its attempt time without a backoff delay.
		rotating := !st.hard && !st.pending && !st.optimization && !st.inDwell
		if rotating {
			rec.BackoffUntil = now.Add(nodeAccessNoBenefitBackoff)
		}
		records[key] = rec
		delete(since, key)
	}
	for id := range keep {
		if removedIDs[id] {
			continue
		}
		c, ok := chainByID[id]
		if !ok {
			continue
		}
		key := c.LandingNodeKey
		if _, ok := since[key]; !ok {
			since[key] = now
		}
		if _, ok := records[key]; !ok {
			last := now
			if c.CandidatesUpdatedAt != nil {
				last = *c.CandidatesUpdatedAt
			}
			records[key] = nodeAccessExploreRecord{LastAttempt: last}
		}
	}
	for key := range createdNow {
		since[key] = now
		records[key] = nodeAccessExploreRecord{LastAttempt: now}
	}

	// Per-port coverage history: every landing that actually has a managed
	// chain this pass has been tried for each matching port. An empty port
	// rotates over pair history instead of global landing history, so enabling
	// a new port does not wait behind another port's completed sweep.
	pairSeen := progress.PairSeen
	pairAttempt := progress.PairAttempt
	// A same-id reconfigure starts with fresh pair history. Without this,
	// attempts made under the previous filter would look like coverage of the
	// new demand and could keep a port from proposing the new landings.
	portSigs := make(map[int64]string, len(snap.Ports))
	for _, port := range snap.Ports {
		sig := nodeAccessPortSignature(port)
		portSigs[port.EntryID] = sig
		old, seen := progress.PortSig[port.EntryID]
		if !seen || old == sig {
			continue
		}
		for pair := range pairSeen {
			if pair.EntryID == port.EntryID {
				delete(pairSeen, pair)
			}
		}
		for pair := range pairAttempt {
			if pair.EntryID == port.EntryID {
				delete(pairAttempt, pair)
			}
		}
		for pair := range progress.Pending {
			if pair.EntryID == port.EntryID {
				delete(progress.Pending, pair)
			}
		}
	}
	for _, key := range snap.Order {
		if !actualChain[key] {
			continue
		}
		n := snap.Landings[key]
		for _, port := range n.Ports {
			pair := nodeAccessPair{EntryID: port.EntryID, Landing: key}
			pairSeen[pair] = true
			pairAttempt[pair] = now
		}
	}
	for _, award := range alloc.Awards {
		g, ok := alloc.Target[award.Landing]
		if !ok || !actualChain[award.Landing] {
			continue
		}
		// Only a chain that this pass actually kept or created counts as a
		// successful grant; a structural replacement whose create was skipped
		// or failed must not advance the port cursor.
		if !g.Existing && !createdNow[award.Landing] {
			continue
		}
		for _, entryID := range award.Beneficiaries {
			pair := nodeAccessPair{EntryID: entryID, Landing: award.Landing}
			pairSeen[pair] = true
			pairAttempt[pair] = now
		}
		progress.Cursor = award.Port
	}
	// Retire coverage that no longer describes a current (port, landing)
	// pair: deleted/disabled ports, disappeared landings and filter changes.
	// The same test is used for both the seen and attempt tables so they cannot
	// drift into two different coverage states.
	for pair := range pairSeen {
		if a, ok := snap.Assessments[pair]; !ok || !a.Matched {
			delete(pairSeen, pair)
		}
	}
	for pair := range pairAttempt {
		if a, ok := snap.Assessments[pair]; !ok || !a.Matched {
			delete(pairAttempt, pair)
		}
	}
	// Start a fresh per-port sweep once every landing that port can consider
	// has been covered. The attempt timestamps stay as age evidence, but the
	// next pass no longer treats an evicted landing as permanently tried.
	for _, port := range snap.Ports {
		matched := 0
		allSeen := true
		for _, key := range snap.Order {
			a, ok := snap.Assessments[nodeAccessPair{EntryID: port.EntryID, Landing: key}]
			if !ok || !nodeAccessPairNeedsExploration(a) {
				continue
			}
			matched++
			if !pairSeen[nodeAccessPair{EntryID: port.EntryID, Landing: key}] {
				allSeen = false
			}
		}
		if matched == 0 || !allSeen {
			continue
		}
		for pair := range pairSeen {
			if pair.EntryID == port.EntryID {
				delete(pairSeen, pair)
			}
		}
	}
	progress.PortSig = portSigs
	// Pending verification windows: keep the first time a path became ready
	// while its service was missing/challenged; reset only when the exit
	// changes. Clear when the pair is no longer pending or the landing/port
	// disappeared.
	newPending := map[nodeAccessPair]nodeAccessPendingRecord{}
	for _, key := range snap.Order {
		if !actualChain[key] {
			continue
		}
		n := snap.Landings[key]
		for _, port := range n.Ports {
			pair := nodeAccessPair{EntryID: port.EntryID, Landing: key}
			a, ok := snap.Assessments[pair]
			if !ok || !a.Matched || !a.PendingVerification {
				continue
			}
			sinceAt := now
			if old, ok := progress.Pending[pair]; ok && old.Exit == a.ExitSignature && !old.Since.IsZero() {
				sinceAt = old.Since
			}
			newPending[pair] = nodeAccessPendingRecord{Since: sinceAt, Exit: a.ExitSignature}
		}
	}
	progress.Pending = newPending
	// Keep the sweep marker separate from the bounded attempt history. A
	// landing that was covered earlier stays "seen" after its LastAttempt row
	// is trimmed, so it cannot look untried and starve the remaining queue.
	// Prune disappeared landings; start a fresh sweep once every current
	// eligible landing has been covered.
	nextSeen := map[domain.NodeKey]bool{}
	for key := range snap.Progress.Seen {
		if _, ok := snap.Landings[key]; ok {
			nextSeen[key] = true
		}
	}
	for key := range records {
		if _, ok := snap.Landings[key]; ok {
			nextSeen[key] = true
		}
	}
	for key := range createdNow {
		if _, ok := snap.Landings[key]; ok {
			nextSeen[key] = true
		}
	}
	allSeen := true
	for key := range snap.Landings {
		if !nextSeen[key] {
			allSeen = false
			break
		}
	}
	if allSeen {
		nextSeen = map[domain.NodeKey]bool{}
	}
	// Bound the attempt table: keep every landing with a chain/backoff and the
	// most recently attempted remainder.
	if len(records) > nodeAccessMaxExploreRecords {
		type kv struct {
			k domain.NodeKey
			t time.Time
		}
		all := make([]kv, 0, len(records))
		for k, r := range records {
			all = append(all, kv{k: k, t: r.LastAttempt})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].t.Before(all[j].t) })
		for _, item := range all[:len(all)-nodeAccessMaxExploreRecords] {
			rec := records[item.k]
			if _, ok := since[item.k]; ok && rec.BackoffUntil.After(now) {
				continue
			}
			delete(records, item.k)
		}
	}

	// Demand observation state: still used to prune the in-memory observed
	// table; protection itself follows the live pinned/runtime demand above.
	observed := map[domain.NodeKey]time.Time{}
	s.mu.Lock()
	for k, v := range s.observed {
		observed[k] = v
	}
	s.mu.Unlock()
	for _, d := range demand.entries {
		if _, ok := observed[d.Key]; !ok {
			observed[d.Key] = now
			continue
		}
		if now.After(observed[d.Key]) {
			observed[d.Key] = now
		}
	}
	for k, t := range observed {
		if demand.contains(k) || remainingChain[k] {
			continue
		}
		if now.Sub(t) > NodeAccessDemandTTL {
			delete(observed, k)
		}
	}

	s.mu.Lock()
	s.observed = observed
	s.explore = records
	s.rotationSeen = nextSeen
	s.managedSince = since
	s.pairSeen = pairSeen
	s.pairAttempt = pairAttempt
	s.portSig = progress.PortSig
	s.pending = newPending
	s.portCursor = progress.Cursor
	// Manual MeasureNow boosts are mutated concurrently with the reconcile, so
	// merge pruning into the live map under the lock instead of overwriting it
	// with an older snapshot.
	for key := range createdNow {
		delete(s.boost, key)
	}
	// A landing that now has a managed chain no longer needs a manual boost;
	// boosts for still-waiting landings survive until their TTL.
	for key := range actualChain {
		delete(s.boost, key)
	}
	for k, t := range s.boost {
		if now.Sub(t) >= nodeAccessBoostTTL || t.After(now) {
			delete(s.boost, k)
		}
	}
	s.mu.Unlock()

	s.mu.Lock()
	pending := s.publishPending
	s.mu.Unlock()
	if (changed || pending) && s.catalog != nil {
		if rerr := s.catalog.Refresh(ctx); rerr != nil {
			s.mu.Lock()
			s.publishPending = true
			s.mu.Unlock()
			noteErr(rerr)
		} else {
			s.mu.Lock()
			s.publishPending = false
			s.mu.Unlock()
			result.Refreshed = true
		}
	}
	// Waiting reasons come from the planner plus any create-phase capacity
	// failure. Created landings are never also reported as waiting.
	for _, key := range alloc.WaitOrder {
		wait, ok := alloc.Waiting[key]
		if !ok {
			continue
		}
		if createdNow[key] || actualChain[key] {
			continue
		}
		switch wait.Reason {
		case nodeAccessWaitCapacity:
			result.Capped = append(result.Capped, key)
		case nodeAccessWaitBudget:
			result.OverBudget = append(result.OverBudget, key)
		}
	}
	result.Created = uniqueNodeKeys(result.Created)
	result.Removed = uniqueNodeKeys(result.Removed)
	// A landing that actually has a managed path is never also reported as
	// waiting for capacity or budget.
	filterCapped := result.Capped[:0]
	for _, key := range result.Capped {
		if !actualChain[key] {
			filterCapped = append(filterCapped, key)
		}
	}
	result.Capped = filterCapped
	filterOver := result.OverBudget[:0]
	for _, key := range result.OverBudget {
		if !actualChain[key] {
			filterOver = append(filterOver, key)
		}
	}
	result.OverBudget = filterOver
	result.Capped = uniqueNodeKeys(result.Capped)
	result.OverBudget = uniqueNodeKeys(result.OverBudget)
	result.Failed = uniqueNodeKeys(result.Failed)
	// Queued: eligible landings that still have no managed chain and are not
	// waiting in backoff after this pass.
	queued := 0
	for _, key := range snap.Order {
		if actualChain[key] {
			continue
		}
		n := snap.Landings[key]
		backoff := false
		protected := n.Pinned || n.Traffic || n.Boosted || n.InFlight > 0 || (n.PortMatched && n.Need)
		if !protected {
			backoff = records[key].BackoffUntil.After(now)
		}
		if backoff {
			continue
		}
		queued++
	}
	result.Queued = queued

	if ferr == nil || readbackTrusted {
		s.mu.Lock()
		s.lastSync = result
		s.haveSync = true
		s.mu.Unlock()
	}

	s.logReconcile(ctx, result, prevCapped, prevOverBudget)
	return result, firstErr
}
