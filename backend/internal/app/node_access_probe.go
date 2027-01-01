package app

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessMaxDuePerTick caps due landings processed in one tier tick.
const nodeAccessMaxDuePerTick = 32

// errNodeAccessProbeSkipped marks a tier probe that did not need to run.
var errNodeAccessProbeSkipped = errors.New("node access probe skipped")

// nodeAccessProbeLight contains just enough state to identify due landings.
type nodeAccessProbeLight struct {
	landings []domain.NodeAccessLanding
	quality  domain.QualityIndex
}

// nodeAccessProbeSnapshot is shared across a round. Leaders copy it before
// updating state re-read under the landing lock.
type nodeAccessProbeSnapshot struct {
	settings    domain.Settings
	configByKey map[domain.NodeKey]domain.NodeConfig
	routes      []domain.NodeRoute
	health      domain.HealthIndex
	quality     domain.QualityIndex
	entries     []domain.Entry
}

// loadNodeAccessProbeLight loads only landings and tiers, the minimum
// needed to filter by tier and due state without reading settings, configs or health.
func (s *ProbeService) loadNodeAccessProbeLight(ctx context.Context) (*nodeAccessProbeLight, error) {
	landings, err := s.store.ListNodeAccessLandings(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	quality, err := s.loadNodeAccessProbeQuality(ctx)
	if err != nil {
		return nil, err
	}
	return &nodeAccessProbeLight{landings: landings, quality: quality}, nil
}

func (s *ProbeService) loadNodeAccessProbeQuality(ctx context.Context) (domain.QualityIndex, error) {
	states, err := s.store.ListNodeQualityStates(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return domain.NewQualityIndex(states), nil
}

// loadNodeAccessProbeSnapshotFrom adds settings, node configs and health.
func (s *ProbeService) loadNodeAccessProbeSnapshotFrom(ctx context.Context, quality domain.QualityIndex) (*nodeAccessProbeSnapshot, error) {
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	configByKey := make(map[domain.NodeKey]domain.NodeConfig, len(configs))
	for _, cfg := range configs {
		configByKey[cfg.Key] = cfg
	}
	return &nodeAccessProbeSnapshot{
		settings:    settings,
		configByKey: configByKey,
		routes:      nodeRoutesFromConfigs(configs),
		health:      health,
		quality:     quality,
	}, nil
}

// loadNodeAccessProbeSnapshot loads the shared inputs for a manual probe.
func (s *ProbeService) loadNodeAccessProbeSnapshot(ctx context.Context) (*nodeAccessProbeSnapshot, error) {
	quality, err := s.loadNodeAccessProbeQuality(ctx)
	if err != nil {
		return nil, err
	}
	return s.loadNodeAccessProbeSnapshotFrom(ctx, quality)
}

// nodeAccessProbeRoundStats counts landing and path outcomes for a tier round.
type nodeAccessProbeRoundStats struct {
	landingsProbed            atomic.Int64
	landingsSkippedLanding    atomic.Int64
	landingsSkippedCandidates atomic.Int64
	landingsSkippedInflight   atomic.Int64
	landingsSkippedNotDue     atomic.Int64
	candidatesProbed          atomic.Int64
}

// nodeAccessProbeRoundOutcome reports whether a probe round advanced the
// landing schedule, with an earlier retry when a failed path is cooling down.
type nodeAccessProbeRoundOutcome struct {
	advanced bool
	retryAt  time.Time
	// samples counts candidate measurements actually sent this round. A round
	// that only met infrastructure errors must not be cached as a measured
	// result: manual "measure now" would otherwise reuse the empty result and
	// keep reporting success after the engine becomes ready.
	samples int
}

// nodeAccessLandingProbeable is the pre-dial landing gate shared by the tier
// pre-cap filter and the in-lock probe check. A missing, blank or disabled
// landing is not probeable. Transit can work even when the landing
// direct probe is down, so landing health is deliberately not
// consulted (the landing must still exist and be enabled). The tier filter
// applies this from the round's read-once snapshot so clearly unprobeable
// landings do not consume a per-tick slot; the leader still re-reads the
// landing config under lock and applies the same gate again.
func nodeAccessLandingProbeable(landing domain.NodeKey, configByKey map[domain.NodeKey]domain.NodeConfig) bool {
	cfg, ok := configByKey[landing]
	return ok && !cfg.Disabled && strings.TrimSpace(string(landing)) != ""
}

// nodeAccessProbeOldestFirst orders landings by persisted probe time, with
// unmeasured landings first and ties broken by node key.
func nodeAccessProbeOldestFirst(a, b domain.NodeAccessLanding) bool {
	at := time.Time{}
	if a.Health.CheckedAt != nil {
		at = *a.Health.CheckedAt
	}
	bt := time.Time{}
	if b.Health.CheckedAt != nil {
		bt = *b.Health.CheckedAt
	}
	if !at.Equal(bt) {
		return at.Before(bt)
	}
	return a.LandingNodeKey < b.LandingNodeKey
}

// ProbeNodeAccessForTier verifies paths for enabled landings whose
// scheduling tier and deterministic slot are due. Empty rounds read only landings
// and landing tiers. Individual landing failures are logged without failing the job.
func (s *ProbeService) ProbeNodeAccessForTier(ctx context.Context, tier domain.NodeTier) error {
	if !tier.Valid() || tier == domain.NodeTierBad {
		return nil
	}
	started := s.clock.Now()
	light, err := s.loadNodeAccessProbeLight(ctx)
	if err != nil {
		return err
	}
	now := s.clock.Now()
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)
	stats := &nodeAccessProbeRoundStats{}

	matching := 0
	dueCandidates := make([]domain.NodeAccessLanding, 0)
	for _, l := range light.landings {
		if l.LandingNodeKey == "" {
			continue
		}
		landingTier := light.quality.Tier(l.LandingNodeKey)
		if domain.NodeAccessSchedulingTier(landingTier) != tier {
			continue
		}
		matching++
		if s.nodeFlights.inFlight(l.LandingNodeKey) {
			stats.landingsSkippedInflight.Add(1)
			continue
		}
		firstProbe := l.Health.CheckedAt == nil
		if !firstProbe && !s.nodeFlights.due(l.LandingNodeKey, l.Health.CheckedAt, interval, tick, now) {
			stats.landingsSkippedNotDue.Add(1)
			continue
		}
		dueCandidates = append(dueCandidates, l)
	}

	logRound := func(workCount int) {
		attrs := map[string]any{
			"tier":                         int(tier),
			"landings":                     matching,
			"due_landings":                 workCount,
			"probed_landings":              stats.landingsProbed.Load(),
			"skipped_inflight_landings":    stats.landingsSkippedInflight.Load(),
			"skipped_not_due_landings":     stats.landingsSkippedNotDue.Load(),
			"skipped_unprobeable_landings": stats.landingsSkippedLanding.Load(),
			"skipped_no_path_landings":     stats.landingsSkippedCandidates.Load(),
			"probed_candidates":            stats.candidatesProbed.Load(),
			"duration_ms":                  s.clock.Now().Sub(started).Milliseconds(),
		}
		if workCount == 0 {
			// Empty/no-work rounds go to the process debug logger only; they
			// must not write a logs-table row or fan out over SSE.
			s.logDebug("node access tier probe round finished", attrs)
			return
		}
		s.logNodeAccessProbe(ctx, "info", "node access tier probe round finished", attrs)
	}

	if len(dueCandidates) == 0 {
		logRound(0)
		return nil
	}

	snap, err := s.loadNodeAccessProbeSnapshotFrom(ctx, light.quality)
	if err != nil {
		return err
	}
	snap.entries, err = s.store.ListEntries(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	s.applyProbeConcurrency(snap.settings)

	// Disabled or missing landings must not consume the per-tick work cap.
	work := dueCandidates[:0]
	for _, l := range dueCandidates {
		if !nodeAccessLandingProbeable(l.LandingNodeKey, snap.configByKey) {
			stats.landingsSkippedLanding.Add(1)
			continue
		}
		work = append(work, l)
	}
	if len(work) == 0 {
		// Report due landings that were skipped; a truly empty round only logs at debug level.
		logRound(len(dueCandidates))
		return nil
	}
	if len(work) > nodeAccessMaxDuePerTick {
		sort.SliceStable(work, func(i, j int) bool {
			return nodeAccessProbeOldestFirst(work[i], work[j])
		})
		work = work[:nodeAccessMaxDuePerTick]
	}

	concurrency := snap.settings.ProbeConcurrency
	if concurrency <= 0 {
		concurrency = defaultProbeConcurrency
	}
	if concurrency > 16 {
		concurrency = 16
	}
	if concurrency > len(work) {
		concurrency = len(work)
	}
	priority := probePriorityLow
	if tier == domain.NodeTierHigh {
		priority = probePriorityHigh
	}
	jobs := make(chan domain.NodeAccessLanding)
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for l := range jobs {
				if _, _, perr := s.probeNodeAccessLandingShared(ctx, l, nodeAccessProbeTier, snap, priority, stats); perr != nil {
					if errors.Is(perr, errNodeAccessProbeSkipped) {
						continue
					}
					s.logNodeAccessProbe(ctx, "warn", "node access path probe failed", map[string]any{
						"landing_node_key": string(l.LandingNodeKey),
						"error":            perr.Error(),
					})
				}
			}
		}()
	}
	for _, l := range work {
		jobs <- l
	}
	close(jobs)
	wg.Wait()
	logRound(len(work))
	return nil
}

// ProbeNodeAccessLanding verifies published paths and reports whether the
// result includes measurements and whether this caller reused another probe.
func (s *ProbeService) ProbeNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.Health, NodeAccessProbeOutcome, error) {
	l, err := s.store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			s.nodeFlights.forget(landing)
		}
		return domain.Health{}, NodeAccessProbeOutcome{}, mapStoreErr(err)
	}
	return s.probeNodeAccessLandingShared(ctx, l, nodeAccessProbeManual, nil, probePriorityHigh, nil)
}

func isNodeAccessContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func nodeAccessHealthState(h domain.Health) string {
	if h.State == "" {
		return "unknown"
	}
	return string(h.State)
}

// probeNodeAccessLandingShared implements single-flight for manual and tier
// probes. Waiters never hold the landing lock or a limiter slot.
func (s *ProbeService) probeNodeAccessLandingShared(ctx context.Context, l domain.NodeAccessLanding, mode nodeAccessProbeMode, snap *nodeAccessProbeSnapshot, priority probePriority, stats *nodeAccessProbeRoundStats) (domain.Health, NodeAccessProbeOutcome, error) {
	if s.prober == nil {
		return domain.Health{}, NodeAccessProbeOutcome{}, InternalError("prober is not configured", nil)
	}
	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return domain.Health{}, NodeAccessProbeOutcome{}, err
		}
		now := s.clock.Now()
		var tier domain.NodeTier
		if snap != nil {
			tier = snap.quality.Tier(l.LandingNodeKey)
		}
		interval, tick := domain.NodeAccessTierInterval(tier), domain.NodeAccessTierTick(tier)
		forceDue := mode == nodeAccessProbeTier && l.Health.CheckedAt == nil
		st := s.nodeFlights.start(l.LandingNodeKey, mode, now, interval, tick, l.Health.CheckedAt, forceDue)
		switch {
		case st.skip == "inflight":
			if stats != nil {
				stats.landingsSkippedInflight.Add(1)
			}
			return domain.Health{}, NodeAccessProbeOutcome{}, errNodeAccessProbeSkipped
		case st.skip == "not_due":
			if stats != nil {
				stats.landingsSkippedNotDue.Add(1)
			}
			return domain.Health{}, NodeAccessProbeOutcome{}, errNodeAccessProbeSkipped
		case st.reuse != nil:
			s.logNodeAccessProbe(ctx, "info", "node access path probe reused", map[string]any{
				"landing_node_key": string(l.LandingNodeKey),
				"reused":           true,
				"source":           "window",
				"age_ms":           now.Sub(st.reuse.completedAt).Milliseconds(),
				"window_ms":        nodeAccessProbeReuseWindow.Milliseconds(),
				"health_state":     nodeAccessHealthState(st.reuse.health),
			})
			return st.reuse.health, NodeAccessProbeOutcome{Reused: true, Sampled: true}, nil
		case !st.leader:
			select {
			case <-ctx.Done():
				return domain.Health{}, NodeAccessProbeOutcome{}, ctx.Err()
			case <-st.call.done:
				if st.call.mode == nodeAccessProbeTier {
					// Keepalive verifies only a subset. Wait for it to release
					// the landing, then obtain a full manual result.
					continue
				}
				if ctx.Err() == nil && isNodeAccessContextError(st.call.err) && attempt == 0 {
					attempt++
					continue
				}
				s.logNodeAccessProbe(ctx, "info", "node access path probe reused", map[string]any{
					"landing_node_key": string(l.LandingNodeKey),
					"reused":           true,
					"source":           "inflight",
					"age_ms":           s.clock.Now().Sub(now).Milliseconds(),
					"health_state":     nodeAccessHealthState(st.call.health),
				})
				return st.call.health, NodeAccessProbeOutcome{Reused: true, Sampled: st.call.sampled}, st.call.err
			}
		default:
			preloaded := snap
			if mode == nodeAccessProbeManual || preloaded == nil {
				loaded, err := s.loadNodeAccessProbeSnapshot(ctx)
				if err != nil {
					s.nodeFlights.complete(l.LandingNodeKey, st.call, domain.Health{}, err, s.clock.Now(), false, false, nil)
					return domain.Health{}, NodeAccessProbeOutcome{}, err
				}
				s.applyProbeConcurrency(loaded.settings)
				preloaded = loaded
			}
			health, err := s.executeNodeAccessFlight(ctx, l, st.call, preloaded, mode, priority, stats)
			return health, NodeAccessProbeOutcome{Sampled: st.call.sampled}, err
		}
	}
}

// executeNodeAccessFlight runs the leader under the single per-landing lock.
// After acquiring the lock it re-reads the landing row and landing node
// availability so a concurrent delete cannot be probed with a stale snapshot.
// The leader alone writes path health, landing health and pushes incremental
// evaluation; waiters never hold the landing lock.
func (s *ProbeService) executeNodeAccessFlight(ctx context.Context, l domain.NodeAccessLanding, call *nodeAccessFlightCall, snap *nodeAccessProbeSnapshot, mode nodeAccessProbeMode, priority probePriority, stats *nodeAccessProbeRoundStats) (health domain.Health, err error) {
	landing := l.LandingNodeKey
	interval := domain.NodeAccessTierInterval(snap.quality.Tier(landing))
	round := &nodeAccessProbeRoundOutcome{}
	defer func() {
		usable := !isNodeAccessContextError(err) && ctx.Err() == nil
		sampled := usable && round.samples > 0
		advanced := round.advanced && usable && err == nil
		var nextDue *time.Time
		if !round.retryAt.IsZero() && usable && err == nil {
			now := s.clock.Now()
			wait := round.retryAt.Sub(now)
			if wait < 0 {
				wait = 0
			}
			if wait > interval {
				wait = interval
			}
			t := now.Add(wait)
			nextDue = &t
		}
		s.nodeFlights.complete(landing, call, health, err, s.clock.Now(), sampled, advanced && nextDue == nil, nextDue)
	}()

	unlock := lockNodeAccessLanding(landing)
	defer unlock()

	fresh, rerr := s.store.GetNodeAccessLanding(ctx, landing)
	if rerr != nil {
		if errors.Is(rerr, domain.ErrNotFound) {
			s.nodeFlights.forget(landing)
		}
		if mode == nodeAccessProbeTier {
			return domain.Health{}, errNodeAccessProbeSkipped
		}
		return domain.Health{}, mapStoreErr(rerr)
	}

	// Re-read landing availability under the landing lock. Copy the shared
	// snapshot maps so the round snapshot stays immutable for other workers.
	landingCfg, cfgErr := s.store.GetNodeConfig(ctx, landing)
	if cfgErr != nil && !errors.Is(cfgErr, domain.ErrNotFound) {
		return domain.Health{}, mapStoreErr(cfgErr)
	}
	healthIdx, herr := s.store.GetHealthIndex(ctx)
	if herr != nil {
		return domain.Health{}, mapStoreErr(herr)
	}
	localSnap := *snap
	cfgByKey := make(map[domain.NodeKey]domain.NodeConfig, len(snap.configByKey))
	for k, v := range snap.configByKey {
		cfgByKey[k] = v
	}
	if cfgErr == nil {
		cfgByKey[landing] = landingCfg
	} else {
		delete(cfgByKey, landing)
	}
	localSnap.configByKey = cfgByKey
	localSnap.health = healthIdx

	return s.probeNodeAccessLandingLocked(ctx, fresh, &localSnap, priority, stats, round, mode)
}

// nodeAccessPathHopsUsable reports whether every hop node of a candidate
// exists and is enabled, and every transit hop is not health-down. Degraded or
// stale transit nodes remain usable, matching the node routing rule. The last
// (landing) hop only needs to exist and be enabled so transit paths to a
// down-landing remain eligible for verification.
func nodeAccessPathHopsUsable(hops []domain.NodeKey, snap *nodeAccessProbeSnapshot) bool {
	if len(hops) == 0 {
		return false
	}
	for i, key := range hops {
		cfg, ok := snap.configByKey[key]
		if !ok || cfg.Disabled {
			return false
		}
		if i == len(hops)-1 {
			continue
		}
		if !snap.health.Usable(key) {
			return false
		}
	}
	return true
}

// probeNodeAccessLandingLocked probes the selected subset of active paths of
// one node access landing. It never regenerates candidates. The landing node is checked
// first: a missing or disabled landing skips the whole round without writing
// candidate failures and returns target_unavailable. Candidates whose
// transit hop is missing or disabled are skipped. Only scheduled keepalive
// skips a down transit hop; manual measurement ignores its health. All snapshots are
// read once per round by the caller.
func (s *ProbeService) probeNodeAccessLandingLocked(ctx context.Context, l domain.NodeAccessLanding, snap *nodeAccessProbeSnapshot, priority probePriority, stats *nodeAccessProbeRoundStats, round *nodeAccessProbeRoundOutcome, mode nodeAccessProbeMode) (domain.Health, error) {
	settings := snap.settings
	landing := l.LandingNodeKey
	nodeHealth := snap.health
	if !nodeAccessLandingProbeable(landing, snap.configByKey) {
		if stats != nil {
			stats.landingsSkippedLanding.Add(1)
		}
		return domain.Health{}, landingUnavailableError(landing)
	}

	candidates, err := s.store.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	// Isolated scan results remain stored, but neither manual probes nor
	// keepalive can dial a relay that is outside the published policy.
	if s.catalog != nil && s.catalog.relayCapped(landing) {
		if direct, ok := findUsableNodeAccessPath(candidates, directPath(landing).Tag); ok {
			candidates = []domain.NodeAccessPath{direct}
		} else {
			candidates = nil
		}
	}
	if len(candidates) == 0 {
		if stats != nil {
			stats.landingsSkippedCandidates.Add(1)
		}
		round.advanced = true
		now := s.clock.Now()
		h := domain.Health{State: domain.HealthUnknown, CheckedAt: &now, Source: "active"}
		if err := s.store.SetNodeAccessLandingHealth(ctx, landing, h); err != nil {
			return domain.Health{}, mapStoreErr(err)
		}
		if s.catalog != nil {
			_ = s.catalog.PushNodeAccessPathHealth(ctx, landing)
		}
		return h, nil
	}
	// ListNodeAccessPaths already joined the active paths and their health
	// under the landing lock. Only changed samples need a separate map.
	routes := snap.routes

	pathSnap := *snap
	if mode == nodeAccessProbeManual {
		pathSnap.health = nil
	}
	usable := make([]domain.NodeAccessPath, 0, len(candidates))
	for _, cand := range candidates {
		if cand.Active && domain.ValidateNodeAccessPath(landing, cand.RelayNodeKey, cand.Tag, cand.Hops) == nil && nodeAccessPathHopsUsable(cand.Hops, &pathSnap) {
			usable = append(usable, cand)
		}
	}
	if len(usable) == 0 && stats != nil {
		stats.landingsSkippedCandidates.Add(1)
	}

	landingTier := snap.quality.Tier(landing)
	tierInterval := domain.NodeAccessTierInterval(landingTier)
	// Path samples never expire by age: manual probes only refresh measured
	// health and must never mark older standby samples stale in storage.
	staleAfter := time.Duration(0)
	if mode == nodeAccessProbeTier {
		staleAfter = domain.NodeAccessCandidateSampleTTL(landingTier)
	}
	opts := pathProbeOptions(settings)
	policy := probePolicy(settings)
	healthMap := make(domain.PathHealthIndex)
	probe := func(cand domain.NodeAccessPath) (domain.NodeAccessPathHealth, bool) {
		if ctx.Err() != nil {
			return domain.NodeAccessPathHealth{}, false
		}
		if stats != nil {
			stats.candidatesProbed.Add(1)
		}
		outcome, err := s.probeLimited(ctx, priority, ProbeTarget{
			Kind: ProbeTargetNodeAccessPath, NodeKey: landing, Tag: cand.Tag,
		}, opts)
		if err != nil || (!outcome.OK && isNodeAccessProbeInfraFailure(outcome.Error)) {
			return domain.NodeAccessPathHealth{}, false
		}
		at := outcome.At
		if at.IsZero() {
			at = s.clock.Now()
		}
		next := applyNodeAccessCandidateSample(cand.Health, outcome, at, policy, tierInterval, staleAfter, "active")
		healthMap[cand.Tag] = next
		round.samples++
		return next, true
	}
	attempts := len(usable)
	if mode == nodeAccessProbeManual {
		for _, cand := range usable {
			probe(cand)
		}
	} else {
		var ready int
		current, _ := s.catalog.currentNodeAccessPath(landing)
		limit := nodeAccessKeepaliveLimit(landing, landingTier, routes, snap.entries)
		ready, attempts, round.retryAt = nodeAccessKeepalive(usable, current, limit, s.clock.Now, tierInterval, staleAfter, probe)
		round.advanced = ready > 0 || len(usable) == 0 || round.samples > 0
	}
	if ctx.Err() != nil {
		return domain.Health{}, ctx.Err()
	}
	now := s.clock.Now()
	if attempts > 0 && stats != nil {
		stats.landingsProbed.Add(1)
	}
	// An infrastructure-only round cannot update any health or pretend to be
	// a completed measurement. Fresh reuse likewise generates no event.
	if len(healthMap) == 0 && len(usable) > 0 {
		aggregate := aggregateNodeAccessHealth(landing, candidates, nil, routes, nodeHealth, now, staleAfter)
		if attempts == 0 && l.Health.CheckedAt == nil && round.advanced {
			if err := s.store.SetNodeAccessLandingHealth(ctx, landing, aggregate); err != nil {
				return domain.Health{}, mapStoreErr(err)
			}
		}
		return aggregate, nil
	}
	round.advanced = true
	for _, cand := range candidates {
		if _, measured := healthMap[cand.Tag]; measured {
			continue
		}
		if next := markNodeCandidateStale(cand.Health, now, staleAfter); next.Stale != cand.Health.Stale {
			healthMap[cand.Tag] = next
		}
	}

	if len(healthMap) > 0 {
		// One transaction per landing: the store guards landing existence and
		// active path tags, discarding the whole batch if any guard fails
		// (e.g. a concurrent landing delete).
		if err := s.store.SetNodeAccessPathHealthBatch(ctx, landing, healthMap); err != nil {
			// No committed sample: do not cache the result or publish a
			// synthetic aggregate for a path that has already been replaced.
			round.samples, round.advanced, round.retryAt = 0, false, time.Time{}
			if !errors.Is(err, domain.ErrNotFound) && !errors.Is(err, domain.ErrConflict) {
				return domain.Health{}, mapStoreErr(err)
			}
			return domain.Health{}, nil
		}
	}

	aggregate := aggregateNodeAccessHealth(landing, candidates, healthMap, routes, nodeHealth, now, staleAfter)
	if err := s.store.SetNodeAccessLandingHealth(ctx, landing, aggregate); err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if s.catalog != nil {
		// Publish incremental health and evaluate only this landing.
		_ = s.catalog.PushNodeAccessPathHealth(ctx, landing)
	}
	return aggregate, nil
}

func landingUnavailableError(landing domain.NodeKey) error {
	detail := "landing node unavailable"
	if landing != "" {
		detail += ": " + string(landing)
	}
	return &Error{Code: CodeTargetUnavailable, Detail: detail}
}

// isNodeAccessProbeInfraFailure reports whether a failed probe outcome carries
// an infrastructure error (missing outbound tag, engine rebuilding/closed,
// policy not loaded, dialer not configured) that must not be recorded as a
// candidate failure.
func isNodeAccessProbeInfraFailure(msg string) bool {
	m := strings.ToLower(strings.TrimSpace(msg))
	if m == "" {
		return false
	}
	markers := []string{
		"runtime closed",
		"runtime: closed",
		"engine not ready",
		"policy not loaded",
		"outbound not available",
		"outbound not built",
		"tag is empty",
		"dialer unavailable",
		"dialer is not configured",
		"not configured",
		"engine rebuilding",
		"rebuilding",
		"engine_build_failed",
		"engine build failed",
		"context canceled",
	}
	for _, marker := range markers {
		if strings.Contains(m, marker) {
			return true
		}
	}
	return false
}

func markNodeCandidateStale(h domain.NodeAccessPathHealth, now time.Time, staleAfter time.Duration) domain.NodeAccessPathHealth {
	if h.CheckedAt != nil && staleAfter > 0 && now.Sub(*h.CheckedAt) > staleAfter {
		h.Stale = true
	}
	return h
}

func aggregateNodeAccessHealth(landing domain.NodeKey, candidates []domain.NodeAccessPath, healthIdx domain.PathHealthIndex, routes []domain.NodeRoute, nodeHealth domain.HealthIndex, now time.Time, staleAfter time.Duration) domain.Health {
	if len(candidates) == 0 {
		return domain.Health{State: domain.HealthUnknown, CheckedAt: &now, Source: "active"}
	}
	chosen, ok := domain.SelectNodeAccessCandidate(
		candidates, healthIdx, routes, nodeHealth, landing,
		domain.NodeAccessSelection{}, now, 0, staleAfter,
	)
	if !ok {
		return domain.Health{
			State:     domain.HealthDown,
			CheckedAt: &now,
			LastError: "no usable node access path",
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

func (s *ProbeService) logNodeAccessProbe(ctx context.Context, level, message string, attrs map[string]any) {
	if s.bus == nil {
		return
	}
	s.bus.PublishLog(ctx, domain.LogEntry{
		At:      s.clock.Now(),
		Level:   level,
		Message: message,
		Attrs:   attrs,
	})
}
