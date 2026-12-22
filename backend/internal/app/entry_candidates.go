package app

import (
	"context"
	"sort"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Candidates returns the live candidate set of one entry: filter ∧ health ∧
// active engine outbounds, computed on demand. It is deliberately not cached —
// the answer is what a connection opened right now would draw from, and it
// changes as soon as the health index or the engine changes.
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
		GeneratedAt:     s.clock.Now(),
	}
	if entry.Mode != domain.EntryModeRandom && entry.Mode != domain.EntryModeSticky {
		return out, nil
	}

	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return EntryCandidates{}, mapStoreErr(err)
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return EntryCandidates{}, mapStoreErr(err)
	}
	matched := domain.SelectCandidates(nodeRoutesFromConfigs(configs), health, entry.Filter)

	outbounds, checked, err := s.nodeOutbounds()
	if err != nil {
		return EntryCandidates{}, InternalError("read engine outbounds", err)
	}
	out.EngineChecked = checked

	cfgByKey := make(map[domain.NodeKey]domain.NodeConfig, len(configs))
	for _, cfg := range configs {
		cfgByKey[cfg.Key] = cfg
	}
	for _, key := range matched {
		if checked && !outbounds[key] {
			out.MissingOutbound = append(out.MissingOutbound, key)
			continue
		}
		h := health[key]
		cfg := cfgByKey[key]
		country := cfg.Country
		if country == "" {
			// Fall back to the measured exit country the country filter itself
			// falls back to, so the drawer explains the same match the router
			// made.
			country = cfg.ExitCountry
		}
		row := EntryCandidateRow{
			NodeKey:     key,
			Protocol:    cfg.Protocol,
			Country:     country,
			IPFamily:    domain.IPFamilyOf(cfg.ExitIP),
			Name:        cfg.Name,
			LatencyMS:   h.LatencyMS,
			HealthState: h.State,
			CheckedAt:   h.CheckedAt,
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
