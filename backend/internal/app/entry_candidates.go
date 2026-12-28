package app

import (
	"context"
	"sort"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// candidateView is the routing state one candidate view is computed from.
type candidateView struct {
	source           domain.ViewSource
	routes           []domain.NodeRoute
	health           domain.HealthIndex
	quality          domain.QualityIndex
	qualitySource    domain.QualitySource
	qualityState     domain.QualityState
	qualityUpdatedAt *time.Time
	outbounds        map[domain.NodeKey]bool
	outboundsChecked bool
	// reachable is the transit-path reachability override of the routing
	// state: landing nodes whose direct health is down but that a fresh
	// end-to-end managed-path sample proves reachable.
	reachable map[domain.NodeKey]bool
	// services is the published AI-entry evidence index; effective is the
	// effective path of every node (managed path when selected, else direct).
	services  domain.ServiceIndex
	effective map[domain.NodeKey]domain.EffectivePathObservation
	// direct is the effective path without any managed chain, from the same
	// snapshot as effective. It is used only by managed-chain retention.
	direct map[domain.NodeKey]domain.EffectivePathObservation
	// generation is the runtime observation generation the view was read at
	// (0 when the view came from the store fallback).
	generation uint64
}

// healthSampleTTL bounds how old a direct health latency may be before it is
// treated as unknown for the effective-path latency gate. It mirrors the
// runtime's default health sample TTL.
const healthSampleTTL = 15 * time.Minute

// Effective path type labels shared by the node list, port candidate drawer
// and account picker. "unknown" means no effective path state is known yet;
// a known but unusable path still reports its shape (direct or transit).
const (
	PathTypeDirect  = "direct"
	PathTypeTransit = "transit"
	PathTypeUnknown = "unknown"
)

func effectivePathType(ep domain.EffectivePathObservation) string {
	if !ep.Known {
		return PathTypeUnknown
	}
	if ep.Transit {
		return PathTypeTransit
	}
	return PathTypeDirect
}

// entryCandidateCounts partitions the nodes a port could use: durable filter
// axes and quality tier, a present source, a known usable effective path and,
// when the engine was checked, an active outbound. MaxLatencyMS is reported as
// ToExploreCount (no fresh effective sample) or OverLimitCount (fresh sample
// still over the limit) instead of silently dropping the node; required
// services are deliberately not part of this partition because their evidence
// is re-tested after the path is measured.
func entryCandidateCounts(view candidateView, filter domain.Filter) (eligible, toExplore, overLimit int) {
	for _, route := range view.routes {
		if route.Disabled {
			continue
		}
		ep, ok := view.effective[route.Key]
		if !ok || !ep.Known || !ep.Usable {
			continue
		}
		if view.outboundsChecked && !view.outbounds[route.Key] {
			continue
		}
		if len(route.SourceIDs) == 0 {
			continue
		}
		if !filter.MatchesDurable(route, view.quality.Tier(route.Key)) {
			continue
		}
		eligible++
		if !ep.LatencyFresh || ep.LatencyMS == nil {
			toExplore++
			continue
		}
		if filter.MaxLatencyMS != nil && *ep.LatencyMS > *filter.MaxLatencyMS {
			overLimit++
		}
	}
	return eligible, toExplore, overLimit
}

// entryCandidateCountsFromObservations is the specify-entry variant of the
// same partition, computed from the snapshot observations the failover
// preview already built.
func entryCandidateCountsFromObservations(observations []domain.LandingObservation, filter domain.Filter) (eligible, toExplore, overLimit int) {
	for _, obs := range observations {
		if obs.Route.Disabled || obs.SourceMissing {
			continue
		}
		if !obs.Path.Known || !obs.Path.Usable {
			continue
		}
		if obs.OutboundKnown && !obs.Outbound {
			continue
		}
		tier := obs.Tier
		if !obs.QualityKnown {
			tier = domain.NodeTier(0)
		}
		if !filter.MatchesDurable(obs.Route, tier) {
			continue
		}
		eligible++
		if !obs.Path.LatencyFresh || obs.Path.LatencyMS == nil {
			toExplore++
			continue
		}
		if filter.MaxLatencyMS != nil && *obs.Path.LatencyMS > *filter.MaxLatencyMS {
			overLimit++
		}
	}
	return eligible, toExplore, overLimit
}

// Candidates returns the live candidate set of one entry: filter ∧ health ∧
// active engine outbounds, computed on demand. It is deliberately not cached —
// the answer is what a connection opened right now would draw from, and it
// changes as soon as the health index, the quality index or the engine changes.
//
// The routing state (node routes, health, quality tiers and engine outbounds)
// is read from what the runtime has published, so a stable system lists exactly
// the nodes a connection would draw from. Only when the runtime cannot be asked
// does the view fall back to the persisted snapshot, and view_source says so.
//
// specify and chain entries do not draw from their filter (specify pins per
// account target, chain follows the chain), so their item list is empty; the
// panel shows the mode-specific explanation instead of a misleading list.
func (s *EntryService) Candidates(ctx context.Context, id int64) (EntryCandidates, error) {
	entry, err := s.store.GetEntry(ctx, id)
	if err != nil {
		return EntryCandidates{}, mapStoreErr(err)
	}
	out := EntryCandidates{
		EntryID:         entry.ID,
		Mode:            entry.Mode,
		Items:           []EntryCandidateRow{},
		MissingOutbound: []domain.NodeKey{},
		// The entry itself comes from the store, and a mode that ignores the
		// filter has no routing state to read.
		ViewSource:    domain.ViewSourceStore,
		QualityState:  domain.QualityStateNotApplicable,
		QualitySource: domain.QualitySourceNone,
		GeneratedAt:   s.clock.Now(),
	}
	if entry.Mode == domain.EntryModeChain {
		return out, nil
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return EntryCandidates{}, mapStoreErr(err)
	}
	view, err := s.routingView(ctx, configs)
	if err != nil {
		return EntryCandidates{}, err
	}
	bounded := entry.Filter.QualityBounded()
	if bounded && view.qualityState == domain.QualityStateUnavailable {
		// The entry requires a quality tier and there is nothing to compare
		// against. Reporting an empty list would read as "no candidate fits",
		// and dropping the tier gate would widen routing; report the data
		// problem instead.
		return EntryCandidates{}, NewError(CodeQualityUnavailable,
			"quality data is unavailable: the quality table could not be read and no snapshot exists")
	}
	out.ViewSource = view.source
	out.EngineChecked = view.outboundsChecked
	out.QualityState = qualityStateFor(bounded, view.qualityState)
	out.QualitySource = view.qualitySource
	out.QualityUpdatedAt = view.qualityUpdatedAt

	if entry.Mode == domain.EntryModeSpecify {
		// A custom specify port previews its admitted landing pool and the
		// impact its failover policy would have on accounts. Existing specify
		// entries with failover disabled still show the pool, while their
		// accounts stay strictly fixed.
		if s.failover != nil {
			pool, err := s.failover.previewEntry(ctx, entry, configs, view)
			if err != nil {
				return EntryCandidates{}, err
			}
			out.Items = pool.Items
			out.MissingOutbound = pool.MissingOutbound
			out.CandidateCount = pool.CandidateCount
			out.KnownExitCount = pool.KnownExitCount
			out.UnknownExitCount = pool.UnknownExitCount
			out.EligibleCount = pool.EligibleCount
			out.ToExploreCount = pool.ToExploreCount
			out.OverLimitCount = pool.OverLimitCount
			out.FailoverPreview = pool.FailoverPreview
		}
		return out, nil
	}

	now := s.clock.Now()
	matched := domain.SelectEntryCandidates(view.routes, view.health, view.quality, view.services, view.effective, entry.Filter, now)
	out.EligibleCount, out.ToExploreCount, out.OverLimitCount = entryCandidateCounts(view, entry.Filter)

	nameByKey := make(map[domain.NodeKey]string, len(configs))
	for _, cfg := range configs {
		nameByKey[cfg.Key] = cfg.Name
	}
	routeByKey := make(map[domain.NodeKey]domain.NodeRoute, len(view.routes))
	for _, route := range view.routes {
		routeByKey[route.Key] = route
	}
	for _, key := range matched {
		h := view.health[key]
		ep := view.effective[key]
		route := routeByKey[key]
		country := route.Country
		if country == "" {
			// Fall back to the measured exit country the country filter itself
			// falls back to, so the drawer explains the same match the router
			// made.
			country = route.ExitCountry
		}
		row := EntryCandidateRow{
			NodeKey:     key,
			Name:        nameByKey[key],
			Protocol:    route.Protocol,
			Country:     country,
			IPFamily:    domain.IPFamilyOf(route.ExitIP),
			LatencyMS:   ep.LatencyMS,
			PathType:    effectivePathType(ep),
			HealthState: h.State,
			CheckedAt:   ep.CheckedAt,
			ExitIP:      route.ExitIP,
			ExitCountry: route.ExitCountry,
			Services:    serviceRows(view.services, key, route, now),
		}
		if row.CheckedAt == nil {
			row.CheckedAt = h.CheckedAt
		}
		if row.LatencyMS == nil && !ep.LatencyFresh {
			// The effective latency is unknown/stale; never fall back to the
			// direct health number that the gate itself refuses to trust.
			row.LatencyMS = nil
		}
		if tier := view.quality.Tier(key); tier.Valid() {
			row.QualityTier = &tier
		}
		if row.HealthState == "" {
			row.HealthState = domain.HealthUnknown
		}
		out.Items = append(out.Items, row)
	}
	// MissingOutbound keeps its old meaning for random/sticky: nodes that pass
	// the filter and health checks but have no outbound in the active engine.
	if view.outboundsChecked {
		base := domain.SelectCandidatesWithReachability(view.routes, view.health, view.quality, entry.Filter, view.reachable)
		for _, key := range base {
			if view.outbounds[key] {
				continue
			}
			if !servicesPass(view.services, routeByKey[key], key, entry.Filter.RequiredServices, now) {
				continue
			}
			out.MissingOutbound = append(out.MissingOutbound, key)
		}
	}
	// Fastest first; unmeasured nodes last, ties by node_key for stability.
	sort.SliceStable(out.Items, func(i, j int) bool {
		a, b := out.Items[i].LatencyMS, out.Items[j].LatencyMS
		switch {
		case a == nil && b == nil:
			return out.Items[i].NodeKey < out.Items[j].NodeKey
		case a == nil:
			return false
		case b == nil:
			return true
		case *a != *b:
			return *a < *b
		default:
			return out.Items[i].NodeKey < out.Items[j].NodeKey
		}
	})
	out.CandidateCount = len(out.Items)
	known := map[string]struct{}{}
	for _, row := range out.Items {
		group, ok := domain.ExitGroup(row.ExitIP, row.NodeKey)
		if ok {
			known[group] = struct{}{}
		} else {
			out.UnknownExitCount++
		}
	}
	out.KnownExitCount = len(known)
	return out, nil
}

// serviceRows renders the AI-entry evidence rows of one node. Every built-in
// service gets a row so the UI can distinguish "never checked" from "expired"
// and "failed"; required-service admission only trusts evidence that is
// current at the request clock against the node's actual route.
func serviceRows(index domain.ServiceIndex, key domain.NodeKey, route domain.NodeRoute, now time.Time) []EntryCandidateService {
	idx, ok := index[key]
	rows := make([]EntryCandidateService, 0, len(domain.BuiltinServiceKeys))
	for _, name := range domain.BuiltinServiceKeys {
		row := EntryCandidateService{
			Service:     name,
			Status:      domain.ReachabilityUnknown,
			Fresh:       false,
			Stale:       false,
			StaleReason: "",
		}
		if ok {
			if status, found := idx.Statuses[name]; found {
				row.Status = status
			}
			row.Fresh, row.StaleReason = idx.EvidenceAt(route, now, reachabilityResultTTL)
			row.Stale = !row.Fresh && !idx.CheckedAt.IsZero()
			if !idx.CheckedAt.IsZero() {
				at := idx.CheckedAt
				row.CheckedAt = &at
			}
		}
		rows = append(rows, row)
	}
	return rows
}

// servicesPass reports whether every required service has current, explicit
// pass evidence for the node's actual route at now. Empty required means no
// constraint.
func servicesPass(index domain.ServiceIndex, route domain.NodeRoute, key domain.NodeKey, required []string, now time.Time) bool {
	return index.RequiredPassAt(key, route, required, now, reachabilityResultTTL)
}

// routingView reads the routing state from what the runtime has published, and
// from the store only when that view cannot be read. It is the one place where
// the optional runtime capabilities are probed for this view, so no other code
// repeats the type assertions.
func (s *EntryService) routingView(ctx context.Context, configs []domain.NodeConfig) (candidateView, error) {
	return readCandidateView(ctx, s.clock, s.store, s.engine, s.catalogQualityRead(), configs)
}

// readCandidateView is the one reader of the routing state used by both the
// candidate preview and the failover allocator. It prefers what the runtime
// published and falls back to the persisted snapshot only when that view cannot
// be read. Effective paths and the service index are filled for every view so
// previews and decisions always read the same evidence.
func readCandidateView(ctx context.Context, clock Clock, store Store, engine EngineRuntime, qualityRead domain.QualityRead, configs []domain.NodeConfig) (candidateView, error) {
	now := clock.Now()
	if engine != nil {
		if src, ok := engine.(RoutingViewSource); ok {
			if v := src.RoutingView(); v.Loaded {
				state := qualityRead.State
				if state == "" {
					state = domain.QualityStateOK
				}
				view := candidateView{
					source:           domain.ViewSourceRuntime,
					routes:           v.Nodes,
					health:           v.Health,
					quality:          v.Quality,
					qualitySource:    domain.QualitySourceRuntime,
					qualityState:     state,
					qualityUpdatedAt: qualityRead.UpdatedAt,
					outbounds:        v.Outbounds,
					outboundsChecked: true,
					reachable:        v.Reachable,
					services:         v.Services,
					effective:        v.Effective,
					direct:           v.Direct,
					generation:       v.Generation,
				}
				if view.services == nil {
					view.services = buildServiceIndex(ctx, store, view.routes, now)
				}
				if view.effective == nil {
					view.effective = effectiveFromState(view.routes, view.health, view.outbounds, true, view.reachable, now)
				}
				if view.direct == nil {
					view.direct = effectiveFromState(view.routes, view.health, view.outbounds, true, nil, now)
				}
				return view, nil
			}
		}
	}
	// The runtime cannot be asked for its published view: fall back to the
	// persisted snapshot and mark the view as such.
	health, err := store.GetHealthIndex(ctx)
	if err != nil {
		return candidateView{}, mapStoreErr(err)
	}
	view := candidateView{
		source:        domain.ViewSourceStore,
		routes:        nodeRoutesFromConfigs(configs),
		health:        health,
		qualitySource: domain.QualitySourceStore,
		qualityState:  domain.QualityStateOK,
	}
	states, qerr := store.ListNodeQualityStates(ctx)
	if qerr == nil {
		view.quality = domain.NewQualityIndex(states)
		at := now
		view.qualityUpdatedAt = &at
	} else {
		// Leave the tier column empty and say why: a quality-gated entry then
		// reports an error instead of showing zero candidates, and a normal
		// entry still answers 200 with a degraded quality column.
		view.quality = domain.QualityIndex{}
		view.qualitySource = domain.QualitySourceNone
		view.qualityState = domain.QualityStateUnavailable
		view.qualityUpdatedAt = qualityRead.UpdatedAt
	}
	if engine != nil {
		if src, ok := engine.(EngineOutboundSource); ok {
			out, oerr := src.NodeOutbounds()
			if oerr != nil {
				return candidateView{}, InternalError("read engine outbounds", oerr)
			}
			view.outbounds, view.outboundsChecked = out, true
		}
	}
	view.effective = effectiveFromState(view.routes, view.health, view.outbounds, view.outboundsChecked, view.reachable, now)
	// No managed chains exist in the store fallback, so the effective path is
	// already the direct path; keep an explicit copy for retention decisions.
	view.direct = effectiveFromState(view.routes, view.health, view.outbounds, view.outboundsChecked, nil, now)
	view.services = buildServiceIndex(ctx, store, view.routes, now)
	return view, nil
}

// effectiveFromState derives effective paths from health/outbound state when
// the runtime does not publish them (store fallback or a legacy runtime).
func effectiveFromState(routes []domain.NodeRoute, health domain.HealthIndex, outbounds map[domain.NodeKey]bool, outboundsChecked bool, reachable map[domain.NodeKey]bool, now time.Time) map[domain.NodeKey]domain.EffectivePathObservation {
	out := make(map[domain.NodeKey]domain.EffectivePathObservation, len(routes))
	for _, route := range routes {
		ep := domain.EffectivePathObservation{}
		if route.Disabled {
			ep.Known = true
			out[route.Key] = ep
			continue
		}
		h := health[route.Key]
		usable := h.State.Usable() || reachable[route.Key]
		if outboundsChecked && !outbounds[route.Key] {
			ep.Known = true
			ep.Usable = false
			out[route.Key] = ep
			continue
		}
		if !outboundsChecked {
			// Without an outbound capability the old candidate view rested on
			// health alone; keep that reading so legacy fakes still list nodes.
			ep.Known = true
			ep.Usable = usable
		} else {
			ep.Known = true
			ep.Usable = usable
		}
		if h.LatencyMS != nil {
			// Legacy runtimes publish no effective path and may carry a latency
			// without a checked_at; keep their old reading so existing views do
			// not suddenly lose a measured node.
			fresh := !h.Stale && (h.CheckedAt == nil || now.Sub(*h.CheckedAt) <= healthSampleTTL)
			if fresh {
				v := *h.LatencyMS
				ep.LatencyMS = &v
				ep.LatencyFresh = true
				ep.CheckedAt = h.CheckedAt
			}
		}
		out[route.Key] = ep
	}
	return out
}

// qualityStateFor reports the quality state of one entry: an entry whose
// routing carries no quality condition reports not_applicable while the data is
// healthy, and still reports stale/unavailable so the panel can warn about the
// tier column it does show.
func qualityStateFor(bounded bool, read domain.QualityState) domain.QualityState {
	if bounded {
		return read
	}
	if read == domain.QualityStateOK {
		return domain.QualityStateNotApplicable
	}
	return read
}

// catalogQualityRead returns the catalog's record of the last quality read, or
// the zero value when no catalog is wired (tests build EntryService directly).
func (s *EntryService) catalogQualityRead() domain.QualityRead {
	if s.catalog == nil {
		return domain.QualityRead{}
	}
	return s.catalog.QualityRead()
}
