package app

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// reselectRelayPath picks a replacement path for a landing without measuring:
// the single fastest available relay node (nodes.disabled=0 and disabled_until
// null or expired, key != landing, ordered by target_health.latency_ms ASC with
// NULL last and ties by key). Its current path hops form [R, L] (or [R1, X, L]
// via R's current prefix within NodeAccessMaxHops). With no relay candidate it
// falls back to direct [L]. The new path's latency_ms is the chosen node's
// target_health.latency_ms (or nil), and paths_updated_at advances on change.
func (s *NodeAccessService) reselectRelayPath(ctx context.Context, landing domain.NodeKey) (bool, error) {
	unlock := lockNodeAccessLanding(landing)
	defer unlock()
	return s.reselectRelayPathLocked(ctx, landing)
}

func (s *NodeAccessService) reselectRelayPathLocked(ctx context.Context, landing domain.NodeKey) (bool, error) {
	l, err := s.store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return false, err
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return false, err
	}
	now := s.clock.Now()
	current, err := s.store.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		return false, err
	}
	// Exclude landing itself and every transit hop of the current chain (even
	// if not disabled yet) so switching always actually changes the relay.
	exclude := map[domain.NodeKey]bool{landing: true}
	for _, cur := range current {
		if !cur.Active {
			continue
		}
		for _, h := range cur.Hops[:max(0, len(cur.Hops)-1)] {
			exclude[h] = true
		}
	}

	type relayCand struct {
		key domain.NodeKey
		lat *int64
	}
	cands := make([]relayCand, 0, len(configs))
	for _, cfg := range configs {
		if cfg.Key == "" || exclude[cfg.Key] || cfg.Disabled || !health.UsableAt(cfg.Key, now) {
			continue
		}
		h := health[cfg.Key]
		var lat *int64
		if h.LatencyMS != nil {
			v := *h.LatencyMS
			lat = &v
		}
		cands = append(cands, relayCand{key: cfg.Key, lat: lat})
	}
	sort.Slice(cands, func(i, j int) bool {
		a, b := cands[i].lat, cands[j].lat
		if (a == nil) != (b == nil) {
			return a != nil
		}
		if a != nil && b != nil && *a != *b {
			return *a < *b
		}
		return cands[i].key < cands[j].key
	})

	var chosen domain.NodeAccessPath
	var chosenLat *int64
	if len(cands) > 0 {
		r := cands[0]
		chosenLat = r.lat
		hops := []domain.NodeKey{r.key, landing}
		if cur, err := s.store.ListNodeAccessPaths(ctx, r.key); err == nil && len(cur) > 0 {
			pref := cur[0].Hops
			if len(pref) > 0 && pref[len(pref)-1] == r.key {
				candidate := make([]domain.NodeKey, 0, len(pref)+1)
				candidate = append(candidate, pref...)
				candidate = append(candidate, landing)
				if domain.ValidateNodeAccessHops(candidate, landing) == nil {
					hops = candidate
				}
			}
		}
		chosen = pathForHops(landing, hops)
	} else {
		chosen = directPath(landing)
		if h, ok := health[landing]; ok && h.LatencyMS != nil {
			v := *h.LatencyMS
			chosenLat = &v
		}
	}
	chosen.LatencyMS = chosenLat
	chosen.CheckedAt = nil

	if len(current) == 1 && current[0].Tag == chosen.Tag {
		return false, nil
	}
	stamp := time.Time(now)
	return s.store.ReplaceNodeAccessPaths(ctx, landing, l.Revision, []domain.NodeAccessPath{chosen}, &stamp)
}

func pathForHops(landing domain.NodeKey, hops []domain.NodeKey) domain.NodeAccessPath {
	cp := append([]domain.NodeKey(nil), hops...)
	p := domain.NodeAccessPath{
		LandingNodeKey: landing,
		Hops:           cp,
		Tag:            domain.PathTerminalTag(cp),
		Active:         true,
	}
	if len(cp) > 1 {
		p.RelayNodeKey = cp[0]
	}
	return p
}
