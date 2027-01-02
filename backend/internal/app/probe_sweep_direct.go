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

// recordSweepDirectCandidateSamples refreshes the active direct path [L]
// sample when the landing's single current path is direct. Landings whose
// current path uses a transit relay keep that path's own measurements.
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

	written := make([]domain.NodeKey, 0, len(byLanding))
	for _, key := range slices.Sorted(maps.Keys(byLanding)) {
		path, ok := findUsableNodeAccessPath(allPaths[key], domain.NodeOutboundTag(key))
		if !ok || !path.Active || len(path.Hops) != 1 || path.Hops[0] != key {
			continue
		}
		sample := byLanding[key]
		unlock := lockNodeAccessLanding(key)
		if path.CheckedAt != nil && path.CheckedAt.After(sample.At) {
			unlock()
			continue
		}
		lat := path.LatencyMS
		if sample.OK {
			v := sample.LatencyMS
			lat = &v
		}
		_, werr := s.store.SetNodeAccessPathSample(ctx, key, path.Tag, lat, sample.At)
		unlock()

		if werr != nil {
			if !errors.Is(werr, domain.ErrNotFound) && !errors.Is(werr, domain.ErrConflict) {
				s.logDebug("sweep direct path sample write failed", map[string]any{
					"landing_node_key": string(key), "error": werr.Error(),
				})
			}
			continue
		}
		written = append(written, key)
	}
	if len(written) > 0 && s.catalog != nil {
		if err := s.catalog.PublishPolicy(ctx); err != nil {
			s.logDebug("sweep direct path policy publish failed", map[string]any{"error": err.Error()})
		}
	}
}
