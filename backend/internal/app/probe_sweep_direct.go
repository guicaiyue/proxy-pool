package app

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// sweepCandidateDefaultProbeTimeoutMS is the effective probe timeout (milliseconds)
// when TimeoutMS is unset (<=0). It matches the probe adapter's DefaultTimeoutMS;
// app cannot import the probe adapter directly.
const sweepCandidateDefaultProbeTimeoutMS = 8000

// nodeSweepSampleForDirectCandidate reports whether one node heartbeat probe
// outcome (measured with opts) is comparable to a candidate measurement of the
// managed chain's direct path [L]. Success requires hitting the first heartbeat
// target, which must equal the candidate probe target; failures require at
// least the full configured timeout and must not be infrastructure failures.
// Probe-level errors and suspect rounds are filtered by the caller.
func nodeSweepSampleForDirectCandidate(outcome ProbeOutcome, opts ProbeOptions, settings domain.Settings) (usable bool) {
	candOpts := (&ProbeService{}).chainCandidateProbeOptions(settings)
	if outcome.OK {
		if outcome.LatencyTargetIndex != 1 || len(candOpts.LatencyURLs) != 1 {
			return false
		}
		target := candOpts.LatencyURLs[0]
		return target != "" && outcome.LatencyURL == target
	}
	if isNodeChainProbeInfraFailure(outcome.Error) {
		return false
	}
	fullMS := settings.ProbeTimeoutMS
	if fullMS <= 0 {
		fullMS = sweepCandidateDefaultProbeTimeoutMS
	}
	sampleMS := opts.TimeoutMS
	if sampleMS <= 0 {
		sampleMS = sweepCandidateDefaultProbeTimeoutMS
	}
	return sampleMS >= fullMS
}

type sweepLandingOutcome struct {
	outcome ProbeOutcome
	at      time.Time
}

// recordSweepDirectCandidateSamples folds usable node heartbeat samples into
// the active direct path of node access landings for those landing nodes.
// It never returns an error: path-side failures are skipped (ErrNotFound /
// ErrConflict silently) or logged at debug level. Reads ListNodeAccessLandings and
// ListAllNodeAccessPaths at most once per call and locks one landing at a time,
// reading fresh path health and writing the new sample under that lock.
func (s *ProbeService) recordSweepDirectCandidateSamples(
	ctx context.Context,
	targets []domain.NodeKey,
	outcomes []ProbeOutcome,
	errs []error,
	optsList []ProbeOptions,
	settings domain.Settings,
	qualityByKey map[domain.NodeKey]domain.NodeTier,
) {
	byLanding := make(map[domain.NodeKey]sweepLandingOutcome, len(targets))
	for i, key := range targets {
		if i >= len(outcomes) || i >= len(optsList) || key == "" {
			continue
		}
		if errs != nil && i < len(errs) && errs[i] != nil {
			continue
		}
		if !nodeSweepSampleForDirectCandidate(outcomes[i], optsList[i], settings) {
			continue
		}
		at := outcomes[i].At
		if at.IsZero() {
			at = s.clock.Now()
		}
		byLanding[key] = sweepLandingOutcome{outcome: outcomes[i], at: at}
	}
	if len(byLanding) == 0 {
		return
	}

	landings, err := s.store.ListNodeAccessLandings(ctx)
	if err != nil {
		s.logDebug("sweep direct path landing list failed", map[string]any{"error": err.Error()})
		return
	}
	eligible := make([]domain.NodeAccessLanding, 0)
	for _, l := range landings {
		if l.LandingNodeKey == "" {
			continue
		}
		if _, ok := byLanding[l.LandingNodeKey]; !ok {
			continue
		}
		eligible = append(eligible, l)
	}
	if len(eligible) == 0 {
		return
	}

	allPaths, err := s.store.ListAllNodeAccessPaths(ctx)
	if err != nil {
		s.logDebug("sweep direct path list failed", map[string]any{"error": err.Error()})
		return
	}
	type landingPath struct {
		landing domain.NodeKey
		path    domain.NodeAccessPath
	}
	pending := make([]landingPath, 0, len(eligible))
	for _, l := range eligible {
		for _, cand := range allPaths[l.LandingNodeKey] {
			if cand.Active && len(cand.Hops) == 1 && cand.Hops[0] == l.LandingNodeKey {
				pending = append(pending, landingPath{landing: l.LandingNodeKey, path: cand})
				break
			}
		}
	}
	if len(pending) == 0 {
		return
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].landing < pending[j].landing })

	tiers := qualityByKey
	if tiers == nil {
		tiers = map[domain.NodeKey]domain.NodeTier{}
		if states, terr := s.store.ListNodeQualityStates(ctx); terr == nil {
			for _, st := range states {
				if st.Tier.Valid() {
					tiers[st.NodeKey] = st.Tier
				}
			}
		}
	}

	policy := probePolicy(settings)
	written := make([]domain.NodeKey, 0, len(pending))
	for _, p := range pending {
		sample := byLanding[p.landing]
		landingTier := tiers[p.landing]
		if !landingTier.Valid() {
			landingTier = domain.NodeTierNormal
		}
		tierInterval := domain.NodeAccessTierInterval(domain.NodeAccessSchedulingTier(landingTier))
		staleAfter := nodeAccessSampleTTL(landingTier)

		unlock := lockNodeAccessLanding(p.landing)
		healthIdx, herr := s.store.GetNodeAccessPathHealth(ctx, p.landing)
		if herr != nil {
			unlock()
			if !errors.Is(herr, domain.ErrNotFound) {
				s.logDebug("sweep direct path health read failed", map[string]any{
					"landing_node_key": string(p.landing), "error": herr.Error(),
				})
			}
			continue
		}
		prev, _ := nodeAccessPathHealthFor(p.path, healthIdx)
		next := applyNodeAccessCandidateSample(prev, sample.outcome, sample.at, policy, tierInterval, staleAfter, "sweep")
		werr := s.store.SetNodeAccessPathHealthBatch(ctx, p.landing, map[string]domain.NodeAccessPathHealth{
			p.path.Tag: next,
		})
		unlock()

		if werr != nil {
			if !errors.Is(werr, domain.ErrNotFound) && !errors.Is(werr, domain.ErrConflict) {
				s.logDebug("sweep direct path health write failed", map[string]any{
					"landing_node_key": string(p.landing), "error": werr.Error(),
				})
			}
			continue
		}
		written = append(written, p.landing)
	}
	if len(written) > 0 && s.catalog != nil {
		if err := s.catalog.PushNodeAccessPathHealthBatch(ctx, written); err != nil {
			s.logDebug("sweep direct path push failed", map[string]any{"error": err.Error()})
		}
	}
}
