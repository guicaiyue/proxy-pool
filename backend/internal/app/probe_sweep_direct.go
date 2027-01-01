package app

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// sweepCandidateDefaultProbeTimeoutMS is the effective probe timeout (milliseconds)
// when TimeoutMS is unset (<=0). It matches the probe adapter's DefaultTimeoutMS;
// app cannot import the probe adapter directly.
const sweepCandidateDefaultProbeTimeoutMS = 8000

// nodeSweepSampleForDirectCandidate reports whether one node heartbeat probe
// outcome (measured with opts) is comparable to a candidate measurement of the
// landing's direct path [L]. Success requires hitting the first heartbeat
// target, which must equal the candidate probe target; failures require at
// least the full configured timeout and must not be infrastructure failures.
// Probe-level errors and suspect rounds are filtered by the caller.
func nodeSweepSampleForDirectCandidate(outcome ProbeOutcome, opts, pathOpts ProbeOptions) bool {
	if outcome.OK {
		if outcome.LatencyTargetIndex != 1 || len(pathOpts.LatencyURLs) != 1 {
			return false
		}
		target := pathOpts.LatencyURLs[0]
		return target != "" && outcome.LatencyURL == target
	}
	if isNodeAccessProbeInfraFailure(outcome.Error) {
		return false
	}
	fullMS := pathOpts.TimeoutMS
	if fullMS <= 0 {
		fullMS = sweepCandidateDefaultProbeTimeoutMS
	}
	sampleMS := opts.TimeoutMS
	if sampleMS <= 0 {
		sampleMS = sweepCandidateDefaultProbeTimeoutMS
	}
	return sampleMS >= fullMS
}

// recordSweepDirectCandidateSamples folds usable node heartbeat samples into
// the active direct path of node access landings for those landing nodes.
// The path list already contains only managed, active paths. Re-read health
// under each landing lock to avoid overwriting a more recent comparison.
func (s *ProbeService) recordSweepDirectCandidateSamples(
	ctx context.Context,
	targets []domain.NodeKey,
	outcomes []ProbeOutcome,
	errs []error,
	optsList []ProbeOptions,
	settings domain.Settings,
	qualityByKey domain.QualityIndex,
) {
	pathOpts := pathProbeOptions(settings)
	byLanding := make(map[domain.NodeKey]ProbeOutcome, len(targets))
	for i, key := range targets {
		if i >= len(outcomes) || i >= len(optsList) || key == "" {
			continue
		}
		if errs != nil && i < len(errs) && errs[i] != nil {
			continue
		}
		sample := outcomes[i]
		if !nodeSweepSampleForDirectCandidate(sample, optsList[i], pathOpts) {
			continue
		}
		if sample.At.IsZero() {
			sample.At = s.clock.Now()
		}
		byLanding[key] = sample
	}
	if len(byLanding) == 0 {
		return
	}

	allPaths, err := s.store.ListAllNodeAccessPaths(ctx)
	if err != nil {
		s.logDebug("sweep direct path list failed", map[string]any{"error": err.Error()})
		return
	}
	if qualityByKey == nil && len(allPaths) > 0 {
		states, _ := s.store.ListNodeQualityStates(ctx)
		qualityByKey = domain.NewQualityIndex(states)
	}

	policy := probePolicy(settings)
	written := make([]domain.NodeKey, 0, len(byLanding))
	for _, key := range slices.Sorted(maps.Keys(byLanding)) {
		path, ok := findUsableNodeAccessPath(allPaths[key], domain.NodeOutboundTag(key))
		if !ok || !path.Active || len(path.Hops) != 1 || path.Hops[0] != key {
			continue
		}
		sample := byLanding[key]
		landingTier := qualityByKey.Tier(key)
		tierInterval := domain.NodeAccessTierInterval(landingTier)
		// Cooldown cap uses the tier window, while samples themselves never age
		// out (applyNodeAccessCandidateSample never writes Stale=true).
		staleAfter := domain.NodeAccessCandidateSampleTTL(landingTier)

		unlock := lockNodeAccessLanding(key)
		healthIdx, herr := s.store.GetNodeAccessPathHealth(ctx, key)
		if herr != nil {
			unlock()
			if !errors.Is(herr, domain.ErrNotFound) {
				s.logDebug("sweep direct path health read failed", map[string]any{
					"landing_node_key": string(key), "error": herr.Error(),
				})
			}
			continue
		}
		prev := healthIdx[path.Tag]
		if prev.CheckedAt != nil && prev.CheckedAt.After(sample.At) {
			unlock()
			continue
		}
		next := applyNodeAccessCandidateSample(prev, sample, sample.At, policy, tierInterval, staleAfter, "sweep")
		werr := s.store.SetNodeAccessPathHealthBatch(ctx, key, domain.PathHealthIndex{path.Tag: next})
		unlock()

		if werr != nil {
			if !errors.Is(werr, domain.ErrNotFound) && !errors.Is(werr, domain.ErrConflict) {
				s.logDebug("sweep direct path health write failed", map[string]any{
					"landing_node_key": string(key), "error": werr.Error(),
				})
			}
			continue
		}
		written = append(written, key)
	}
	if len(written) > 0 && s.catalog != nil {
		if err := s.catalog.PushNodeAccessPathHealthBatch(ctx, written); err != nil {
			s.logDebug("sweep direct path push failed", map[string]any{"error": err.Error()})
		}
	}
}
