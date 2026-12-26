package app

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	autoChainEWMAAlpha = 0.3
)

// probeAutoChains refreshes candidates for enabled auto chains and probes
// every active candidate. With no auto chains it does nothing, so the normal
// node sweep keeps its existing behavior.
func (s *ProbeService) probeAutoChains(ctx context.Context, settings domain.Settings) error {
	s.autoMu.Lock()
	defer s.autoMu.Unlock()
	chains, err := s.store.ListChains(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	for _, chain := range chains {
		if chain.Mode != domain.ChainModeAuto || !chain.Enabled {
			continue
		}
		changed, err := replaceAutoChainCandidates(ctx, s.store, chain)
		if err != nil {
			return err
		}
		if changed && s.catalog != nil {
			_ = s.catalog.Refresh(ctx)
		}
		if _, err := s.probeAutoChainLocked(ctx, chain); err != nil {
			return err
		}
	}
	return nil
}

// ProbeAutoChain is a public entry point for callers/tests that need to probe
// all active candidates of one auto chain.
func (s *ProbeService) ProbeAutoChain(ctx context.Context, chainID int64) (domain.Health, error) {
	chain, err := s.store.GetChain(ctx, chainID)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if chain.Mode != domain.ChainModeAuto {
		return domain.Health{}, WrapInvalid("chain", domain.ErrInvalid)
	}
	return s.probeAutoChain(ctx, chain)
}

// RefreshAutoChainCandidates regenerates candidates for one auto chain and
// reconciles the engine only when the active candidate set changed.
func (s *ProbeService) RefreshAutoChainCandidates(ctx context.Context, chainID int64) (bool, error) {
	s.autoMu.Lock()
	defer s.autoMu.Unlock()
	chain, err := s.store.GetChain(ctx, chainID)
	if err != nil {
		return false, mapStoreErr(err)
	}
	if chain.Mode != domain.ChainModeAuto {
		return false, WrapInvalid("chain", domain.ErrInvalid)
	}
	changed, err := replaceAutoChainCandidates(ctx, s.store, chain)
	if err != nil {
		return false, err
	}
	if changed && s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
	}
	return changed, nil
}

func (s *ProbeService) probeAutoChain(ctx context.Context, chain domain.Chain) (domain.Health, error) {
	s.autoMu.Lock()
	defer s.autoMu.Unlock()
	return s.probeAutoChainLocked(ctx, chain)
}

func (s *ProbeService) probeAutoChainLocked(ctx context.Context, chain domain.Chain) (domain.Health, error) {
	if s.prober == nil {
		return domain.Health{}, InternalError("prober is not configured", nil)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	s.applyProbeConcurrency(settings)
	candidates, err := s.store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if len(candidates) == 0 {
		now := s.clock.Now()
		h := domain.Health{State: domain.HealthUnknown, CheckedAt: &now, Source: "active"}
		if err := s.store.SetChainHealth(ctx, chain.ID, h); err != nil {
			return domain.Health{}, mapStoreErr(err)
		}
		if s.catalog != nil {
			_ = s.catalog.PublishPolicy(ctx)
			_ = s.catalog.PushPathHealth(ctx)
		}
		return h, nil
	}
	oldHealth, err := s.store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	nodeHealth, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	routes := nodeRoutesFromConfigs(configs)
	oldSelection := selectAutoChainForEvent(candidates, oldHealth, routes, nodeHealth, settings.AutoChainToleranceMS, s.clock.Now(), 3*nodeChainProbeInterval(settings))

	// Candidate measurements use the chain's probe_url (or only the first global
	// target when it is empty) and skip the extra exit-profile request.
	opts := s.chainCandidateProbeOptions(settings, chain)
	concurrency := settings.ProbeConcurrency
	if concurrency <= 0 {
		concurrency = 8
	}
	if concurrency > 16 {
		concurrency = 16
	}
	if concurrency > len(candidates) {
		concurrency = len(candidates)
	}
	outcomes := make([]ProbeOutcome, len(candidates))
	errs := make([]error, len(candidates))
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	for i := range candidates {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			defer func() { <-sem }()
			cand := candidates[i]
			if len(cand.Hops) == 0 {
				errs[i] = domain.ErrInvalid
				return
			}
			tag := domain.AutoChainTerminalTag(chain.ID, cand.Slot, len(cand.Hops))
			if tag == "" {
				errs[i] = domain.ErrInvalid
				return
			}
			outcomes[i], errs[i] = s.probeLimited(ctx, probePriorityLow, ProbeTarget{
				Kind:    ProbeTargetChainCandidate,
				ChainID: chain.ID,
				Tag:     tag,
				PathKey: cand.PathKey,
			}, opts)
		}(i)
	}
	wg.Wait()

	now := s.clock.Now()
	policy := probePolicy(settings)
	for i, cand := range candidates {
		outcome := outcomes[i]
		if errs[i] != nil {
			outcome = ProbeOutcome{OK: false, Error: errs[i].Error(), At: now}
		}
		at := outcome.At
		if at.IsZero() {
			at = now
		}
		next := applyChainCandidateProbe(oldHealth[cand.PathKey], outcome, at, policy)
		if err := s.store.SetChainCandidateHealth(ctx, chain.ID, cand.PathKey, next); err != nil {
			return domain.Health{}, mapStoreErr(err)
		}
	}

	// Reload the updated candidate health so aggregate chain health reflects
	// this round, then compute the same best-usable path selection the runtime
	// uses for compatibility with the existing chain health view.
	healthIdx, err := s.store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	newSelection := selectAutoChainForEvent(candidates, healthIdx, routes, nodeHealth, settings.AutoChainToleranceMS, now, 3*nodeChainProbeInterval(settings))
	aggregate := aggregateAutoChainHealth(candidates, healthIdx, routes, nodeHealth, settings.AutoChainToleranceMS, now, 3*nodeChainProbeInterval(settings))
	if err := s.store.SetChainHealth(ctx, chain.ID, aggregate); err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if s.catalog != nil {
		_ = s.catalog.PublishPolicy(ctx)
		_ = s.catalog.PushPathHealth(ctx)
	}
	if oldSelection.PathKey != newSelection.PathKey {
		publish(ctx, s.bus, s.clock, domain.EventChainAutoSwitched, map[string]any{
			"chain_id":     chain.ID,
			"old_hops":     autoChainHopsForEvent(oldSelection.Hops),
			"new_hops":     autoChainHopsForEvent(newSelection.Hops),
			"old_state":    oldSelection.State,
			"new_state":    newSelection.State,
			"old_path_key": oldSelection.PathKey,
			"new_path_key": newSelection.PathKey,
			"old_slot":     oldSelection.Slot,
			"new_slot":     newSelection.Slot,
		})
	}
	return aggregate, nil
}

type autoChainEventSelection struct {
	PathKey string
	Slot    int
	Hops    []domain.NodeKey
	State   string
}

func selectAutoChainForEvent(candidates []domain.ChainCandidate, healthIdx domain.PathHealthIndex, routes []domain.NodeRoute, nodeHealth domain.HealthIndex, toleranceMS int, now time.Time, staleAfter time.Duration) autoChainEventSelection {
	chosen, ok := domain.PickAutoChainCandidateAt(candidates, healthIdx, routes, nodeHealth, "", toleranceMS, now, staleAfter)
	if !ok {
		return autoChainEventSelection{State: "unavailable", Hops: []domain.NodeKey{}}
	}
	state := string(domain.HealthUnknown)
	if h, found := healthIdx[chosen.PathKey]; found && h.State != "" {
		state = string(h.State)
	}
	return autoChainEventSelection{
		PathKey: chosen.PathKey,
		Slot:    chosen.Slot,
		Hops:    append([]domain.NodeKey(nil), chosen.Hops...),
		State:   state,
	}
}

func autoChainHopsForEvent(hops []domain.NodeKey) []string {
	out := make([]string, 0, len(hops))
	for _, h := range hops {
		out = append(out, string(h))
	}
	return out
}

func applyChainCandidateProbe(old domain.ChainCandidateHealth, outcome ProbeOutcome, at time.Time, policy domain.ProbePolicy) domain.ChainCandidateHealth {
	h := old
	if h.State == "" {
		h.State = domain.HealthUnknown
	}
	h.CheckedAt = &at
	h.UpdatedAt = at
	h.Stale = false
	h.Source = "active"
	sample := domain.ChainCandidateSample{At: at, OK: outcome.OK}
	if outcome.OK {
		lat := outcome.LatencyMS
		sample.LatencyMS = lat
		if h.SampleCount > 0 && h.EWMAms > 0 {
			if old.LatencyMS != nil {
				delta := math.Abs(float64(lat - *old.LatencyMS))
				h.JitterMS = autoChainEWMAAlpha*delta + (1-autoChainEWMAAlpha)*h.JitterMS
			}
			h.EWMAms = autoChainEWMAAlpha*float64(lat) + (1-autoChainEWMAAlpha)*h.EWMAms
		} else {
			h.EWMAms = float64(lat)
			h.JitterMS = 0
		}
		h.LatencyMS = &lat
		h.SuccessCount++
		h.ConsecutiveFailures = 0
		h.State = domain.HealthHealthy
		h.LastError = ""
		h.CooldownUntil = nil
		h.SampleCount++
		h.RecentSamples = domain.AppendChainCandidateSample(h.RecentSamples, sample)
		h.P95ms = domain.CandidateP95MS(h.RecentSamples)
		return h
	}
	h.RecentSamples = domain.AppendChainCandidateSample(h.RecentSamples, sample)
	h.P95ms = domain.CandidateP95MS(h.RecentSamples)
	h.LatencyMS = nil
	h.FailureCount++
	h.ConsecutiveFailures++
	h.LastError = outcome.Error
	h.SampleCount++
	if h.ConsecutiveFailures >= policy.DownAfter {
		h.State = domain.HealthDown
		base := domain.DefaultProbePolicy()
		until := at.Add(domain.NextCooldown(h.ConsecutiveFailures, policy.DownAfter, base.CooldownBase, base.CooldownMax))
		h.CooldownUntil = &until
	} else {
		h.State = domain.HealthDegraded
		h.CooldownUntil = nil
	}
	return h
}

func aggregateAutoChainHealth(candidates []domain.ChainCandidate, healthIdx domain.PathHealthIndex, routes []domain.NodeRoute, nodeHealth domain.HealthIndex, toleranceMS int, now time.Time, staleAfter time.Duration) domain.Health {
	if len(candidates) == 0 {
		return domain.Health{State: domain.HealthUnknown, CheckedAt: &now, Source: "active"}
	}
	chosen, ok := domain.PickAutoChainCandidateAt(candidates, healthIdx, routes, nodeHealth, "", toleranceMS, now, staleAfter)
	if !ok {
		return domain.Health{
			State:     domain.HealthDown,
			CheckedAt: &now,
			LastError: "no usable auto-chain candidate",
			Source:    "active",
		}
	}
	h := chosen.Health
	out := domain.Health{
		State:         h.State,
		LatencyMS:     h.LatencyMS,
		CheckedAt:     h.CheckedAt,
		FailStreak:    h.ConsecutiveFailures,
		LastError:     h.LastError,
		Stale:         h.Stale,
		Source:        h.Source,
		CooldownUntil: h.CooldownUntil,
	}
	if out.State == "" {
		out.State = domain.HealthUnknown
	}
	if out.CheckedAt == nil {
		out.CheckedAt = &now
	}
	return out
}
