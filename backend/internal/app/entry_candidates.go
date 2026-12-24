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
	if entry.Mode != domain.EntryModeRandom && entry.Mode != domain.EntryModeSticky {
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

	matched := domain.SelectCandidates(view.routes, view.health, view.quality, entry.Filter)

	nameByKey := make(map[domain.NodeKey]string, len(configs))
	for _, cfg := range configs {
		nameByKey[cfg.Key] = cfg.Name
	}
	routeByKey := make(map[domain.NodeKey]domain.NodeRoute, len(view.routes))
	for _, route := range view.routes {
		routeByKey[route.Key] = route
	}
	for _, key := range matched {
		if view.outboundsChecked && !view.outbounds[key] {
			out.MissingOutbound = append(out.MissingOutbound, key)
			continue
		}
		h := view.health[key]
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
			LatencyMS:   h.LatencyMS,
			HealthState: h.State,
			CheckedAt:   h.CheckedAt,
		}
		if tier := view.quality.Tier(key); tier.Valid() {
			row.QualityTier = &tier
		}
		if row.HealthState == "" {
			row.HealthState = domain.HealthUnknown
		}
		out.Items = append(out.Items, row)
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
	return out, nil
}

// routingView reads the routing state from what the runtime has published, and
// from the store only when that view cannot be read. It is the one place where
// the optional runtime capabilities are probed for this view, so no other code
// repeats the type assertions.
func (s *EntryService) routingView(ctx context.Context, configs []domain.NodeConfig) (candidateView, error) {
	if s.engine != nil {
		if src, ok := s.engine.(RoutingViewSource); ok {
			if v := src.RoutingView(); v.Loaded {
				read := s.catalogQualityRead()
				state := read.State
				if state == "" {
					state = domain.QualityStateOK
				}
				return candidateView{
					source:           domain.ViewSourceRuntime,
					routes:           v.Nodes,
					health:           v.Health,
					quality:          v.Quality,
					qualitySource:    domain.QualitySourceRuntime,
					qualityState:     state,
					qualityUpdatedAt: read.UpdatedAt,
					outbounds:        v.Outbounds,
					outboundsChecked: true,
				}, nil
			}
		}
	}
	// The runtime cannot be asked for its published view: fall back to the
	// persisted snapshot and mark the view as such.
	health, err := s.store.GetHealthIndex(ctx)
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
	states, qerr := s.store.ListNodeQualityStates(ctx)
	if qerr == nil {
		view.quality = domain.NewQualityIndex(states)
		at := s.clock.Now()
		view.qualityUpdatedAt = &at
	} else {
		// Leave the tier column empty and say why: a quality-gated entry then
		// reports an error instead of showing zero candidates, and a normal
		// entry still answers 200 with a degraded quality column.
		view.quality = domain.QualityIndex{}
		view.qualitySource = domain.QualitySourceNone
		view.qualityState = domain.QualityStateUnavailable
		view.qualityUpdatedAt = s.catalogQualityRead().UpdatedAt
	}
	outbounds, checked, err := s.nodeOutbounds()
	if err != nil {
		return candidateView{}, InternalError("read engine outbounds", err)
	}
	view.outbounds, view.outboundsChecked = outbounds, checked
	return view, nil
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

// nodeOutbounds asks the runtime which node outbounds the active engine
// generation has. checked is false when the runtime does not expose that
// capability (the candidate list then rests on filter and health only).
func (s *EntryService) nodeOutbounds() (map[domain.NodeKey]bool, bool, error) {
	if s.engine == nil {
		return nil, false, nil
	}
	src, ok := s.engine.(EngineOutboundSource)
	if !ok {
		return nil, false, nil
	}
	out, err := src.NodeOutbounds()
	if err != nil {
		return nil, false, err
	}
	return out, true, nil
}
