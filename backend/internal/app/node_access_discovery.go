package app

import (
	"context"
	"errors"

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
	states, err := s.store.ListNodeQualityStates(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	rows, err := s.store.ListNodeAccessLandings(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	var paths map[domain.NodeKey][]domain.NodeAccessPath
	if len(rows) != 0 {
		paths, err = s.store.ListAllNodeAccessPaths(ctx)
		if err != nil {
			return result, mapStoreErr(err)
		}
	}

	now := s.clock.Now()
	members := s.scans.pool.update(configs, health, settings, now)
	// A cold pool needs a real node outbound for its seed sweep. The isolated
	// comparison itself does not depend on any live relay outbound.
	var outbounds map[domain.NodeKey]bool
	if src, ok := s.engine.(EngineOutboundSource); ok && len(members) <= 1 {
		outbounds, err = src.NodeOutbounds()
		if err != nil {
			return result, InternalError("read engine outbounds", err)
		}
	}
	tiers := domain.NewQualityIndex(states)
	eligible := make(map[domain.NodeKey]bool, len(configs))
	for _, cfg := range configs {
		if nodeAccessEligible(cfg) {
			eligible[cfg.Key] = true
		}
	}
	result.Eligible = len(eligible)
	result.Managed = len(rows)
	probes := make(map[domain.NodeKey]relayScanTarget, len(eligible))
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
	for _, route := range nodeRoutesFromConfigs(configs) {
		key := route.Key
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
			result.Created = append(result.Created, key)
			result.Managed++
			s.publishPending = true
		} else {
			changed, err := s.pruneRelayPaths(ctx, row, paths[key], members)
			if err != nil {
				failed(key, mapStoreErr(err))
				continue
			}
			s.publishPending = s.publishPending || changed
		}
		tier := tiers[key]
		target := relayScanTarget{row: row, tier: tier, outbound: outbounds[key], limitMS: domain.NodeAccessLatencyLimit(entries, route, tier)}
		for _, path := range paths[key] {
			if path.RelayNodeKey == "" && domain.CandidateSampleFresh(path.Health, now, domain.NodeAccessCandidateSampleTTL(tier)) {
				target.directMS = *path.Health.LatencyMS
				break
			}
		}
		probes[key] = target
	}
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
	s.scans.schedule(now, probes, health, settings)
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

// Only direct measurements determine which landings need periodic comparison.
type relayScanTarget struct {
	row               domain.NodeAccessLanding
	tier              domain.NodeTier
	outbound          bool
	directMS, limitMS int64
}
