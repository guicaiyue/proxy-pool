package app

import (
	"context"
	"errors"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Reconcile mirrors the eligible node set. A landing is never evicted for lack
// of relay outbounds: the catalog limits publication, not measurement.
func (s *NodeAccessService) Reconcile(ctx context.Context) (NodeAccessSyncResult, error) {
	if s == nil || s.engine == nil {
		return NodeAccessSyncResult{}, nil
	}
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()
	result := NodeAccessSyncResult{At: s.clock.Now()}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	rows, err := s.store.ListNodeAccessLandings(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	paths := make(map[domain.NodeKey][]domain.NodeAccessPath)
	if len(rows) != 0 {
		paths, err = s.store.ListAllNodeAccessPaths(ctx)
		if err != nil {
			return result, mapStoreErr(err)
		}
		if paths == nil {
			paths = make(map[domain.NodeKey][]domain.NodeAccessPath)
		}
	}

	now := s.clock.Now()
	routes := nodeRoutesFromConfigs(configs)
	eligible := make(map[domain.NodeKey]bool, len(configs))
	validNodes := make(map[domain.NodeKey]bool, len(configs))
	for _, cfg := range configs {
		if !cfg.Disabled && cfg.Key != "" {
			validNodes[cfg.Key] = true
		}
		if nodeAccessEligible(cfg) {
			eligible[cfg.Key] = true
		}
	}
	result.Eligible = len(eligible)
	result.Managed = len(rows)
	probes := make(map[domain.NodeKey]relayScanTarget, len(eligible))
	bestPrefixes := make(map[domain.NodeKey][]domain.NodeKey, len(eligible))
	var firstErr error
	failed := func(key domain.NodeKey, err error) {
		result.Failed = append(result.Failed, key)
		if firstErr == nil {
			firstErr = err
		}
	}
	existing := make(map[domain.NodeKey]domain.NodeAccessLanding, len(rows))
	for _, row := range rows {
		key := row.LandingNodeKey
		if eligible[key] {
			existing[key] = row
			continue
		}
		if err := s.removeInvalidLanding(ctx, row); err != nil {
			failed(key, mapStoreErr(err))
			continue
		}
		result.Managed--
		result.Removed = append(result.Removed, key)
		s.publishPending = true
	}
	for _, cfg := range configs {
		key := cfg.Key
		if !eligible[key] {
			continue
		}
		row, found := existing[key]
		if !found {
			unlock := lockNodeAccessLanding(key)
			row, err = s.store.CreateRelayLanding(ctx, key, directPath(key))
			unlock()
			if err != nil {
				failed(key, mapStoreErr(err))
				continue
			}
			paths[key] = []domain.NodeAccessPath{directPath(key)}
			result.Created = append(result.Created, key)
			result.Managed++
			s.publishPending = true
		} else if changed, perr := s.pruneRelayPaths(ctx, row, paths[key], validNodes); perr != nil {
			failed(key, mapStoreErr(perr))
			continue
		} else if changed {
			if fresh, lerr := s.store.ListNodeAccessPaths(ctx, key); lerr == nil {
				paths[key] = fresh
			}
			s.publishPending = true
		}
		current := currentPathForLanding(row, paths[key], key, routes, health, now)
		prefix := []domain.NodeKey{key}
		if len(current.Hops) > 0 {
			prefix = append([]domain.NodeKey(nil), current.Hops...)
		}
		bestPrefixes[key] = prefix
		limitMS := domain.NodeAccessLatencyLimit(entries, nodeRouteForKey(routes, key), domain.NodeTierNormal)
		probes[key] = relayScanTarget{row: row, current: current, limitMS: limitMS}
	}
	s.scans.pool.update(configs, health, bestPrefixes, settings, now)
	if s.publishPending {
		if err := s.catalog.Refresh(ctx); err != nil {
			if firstErr == nil {
				firstErr = err
			}
		} else {
			s.publishPending = false
			result.Refreshed = true
		}
	}
	s.scans.schedule(now, probes, settings)
	if len(result.Created)+len(result.Removed)+len(result.Failed) > 0 {
		level := "info"
		if firstErr != nil {
			level = "warn"
		}
		s.logNodeAccess(ctx, level, "node access landings reconciled", map[string]any{
			"created": result.Created, "removed": result.Removed, "failed": result.Failed, "managed": result.Managed,
		})
	}
	return result, firstErr
}

// currentPathForLanding returns the stored single active path when usable and
// present, otherwise selects by current node availability and latency.
func currentPathForLanding(l domain.NodeAccessLanding, cands []domain.NodeAccessPath, key domain.NodeKey, routes []domain.NodeRoute, nodeHealth domain.HealthIndex, now time.Time) domain.NodeAccessPath {
	curTag := ""
	for _, c := range cands {
		if c.Active {
			curTag = c.Tag
			break
		}
	}
	if chosen, ok := domain.SelectNodeAccessCandidate(cands, routes, nodeHealth, key, domain.NodeAccessSelection{Tag: curTag}, now, 0); ok {
		return chosen
	}
	return directPath(key)
}

func (s *NodeAccessService) removeInvalidLanding(ctx context.Context, row domain.NodeAccessLanding) error {
	key := row.LandingNodeKey
	unlock := lockNodeAccessLanding(key)
	defer unlock()
	// A source refresh can race the snapshot. Never discard measurements if
	// the node has since become eligible again or its state cannot be read.
	cfg, err := s.store.GetNodeConfig(ctx, key)
	if err == nil && nodeAccessEligible(cfg) {
		return domain.ErrConflict
	}
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return err
	}
	if err := s.store.DeleteNodeAccessLanding(ctx, key, row.Revision); err != nil && !errors.Is(err, domain.ErrNotFound) {
		return err
	}
	s.probes.nodeFlights.forget(key)
	return nil
}

// relayScanTarget is one landing's scheduling state for the periodic cycle.
type relayScanTarget struct {
	row     domain.NodeAccessLanding
	current domain.NodeAccessPath
	limitMS int64
}

func nodeRouteForKey(routes []domain.NodeRoute, key domain.NodeKey) domain.NodeRoute {
	for _, r := range routes {
		if r.Key == key {
			return r
		}
	}
	return domain.NodeRoute{Key: key}
}
