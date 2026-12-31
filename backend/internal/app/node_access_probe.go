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

// nodeChainMaxDuePerTick is the defensive cap on how many due chains one tier
// tick processes. Deterministic slots normally spread chains far below this.
const nodeChainMaxDuePerTick = 32

// errNodeChainProbeSkipped marks a tier round where the chain was skipped
// (in-flight, not due, or changed while waiting for the per-chain lock) and is
// not an error worth logging as a failed probe.
var errNodeChainProbeSkipped = errors.New("node chain probe skipped")

// nodeChainProbeInterval returns the effective node-chain probe interval:
// node_access_probe_interval_s when configured, otherwise probe_interval_s.
// This drives stale marking and slow candidate refresh; tier semantic periods
// live in domain (NodeAccessTierInterval).
func nodeChainProbeInterval(settings domain.Settings) time.Duration {
	sec := settings.NodeAccessProbeIntervalS
	if sec <= 0 {
		sec = settings.ProbeIntervalS
	}
	if sec <= 0 {
		sec = 300
	}
	return time.Duration(sec) * time.Second
}

// nodeChainSlowRefreshInterval is the low-frequency candidate refresh period:
// max(10 x probe interval, 600s).
func nodeChainSlowRefreshInterval(settings domain.Settings) time.Duration {
	d := 10 * nodeChainProbeInterval(settings)
	if d < 600*time.Second {
		d = 600 * time.Second
	}
	return d
}

func nodeAccessPathsExpired(landing domain.NodeAccessLanding, now time.Time, slow time.Duration) bool {
	if landing.PathsUpdatedAt == nil {
		return true
	}
	return now.Sub(*landing.PathsUpdatedAt) >= slow
}

// nodeChainProbeLight is the cheap per-round input used to decide which chains
// are due before loading the full probe snapshot (settings/configs/health/
// references). Empty rounds read only chains and landing tiers.
type nodeChainProbeLight struct {
	landings []domain.NodeAccessLanding
	tiers    map[domain.NodeKey]domain.NodeTier
}

func (light *nodeChainProbeLight) tierOf(landing domain.NodeKey) domain.NodeTier {
	if t, ok := light.tiers[landing]; ok && t.Valid() {
		return t
	}
	return domain.NodeTierNormal
}

// nodeChainProbeSnapshot is the per-round, read-once state shared by every
// node chain probed in a round (settings, node configs/routes, node health,
// chains, references and the landing tier map). It is never mutated after
// loading; per-chain leaders make a shallow local copy before applying a
// re-read landing state.
type nodeChainProbeSnapshot struct {
	settings    domain.Settings
	configs     []domain.NodeConfig
	configByKey map[domain.NodeKey]domain.NodeConfig
	routes      []domain.NodeRoute
	health      domain.HealthIndex
	landings    []domain.NodeAccessLanding
	refs        map[domain.NodeKey]bool
	tiers       map[domain.NodeKey]domain.NodeTier
}

func (snap *nodeChainProbeSnapshot) tierOf(landing domain.NodeKey) domain.NodeTier {
	if t, ok := snap.tiers[landing]; ok && t.Valid() {
		return t
	}
	return domain.NodeTierNormal
}

// nodeChainSchedulingTier delegates to the one domain scheduling rule: a
// managed node-access chain whose landing is T3 runs at T2 so transit paths to
// that landing keep being explored; explicit chains keep their landing tier.
func nodeChainSchedulingTier(landingTier domain.NodeTier) domain.NodeTier {
	return domain.NodeAccessSchedulingTier(landingTier)
}

// loadNodeChainProbeLight loads only chains and landing tiers, the minimum
// needed to filter by tier and due state without touching refs/settings/
// configs/health.
func (s *ProbeService) loadNodeChainProbeLight(ctx context.Context) (*nodeChainProbeLight, error) {
	landings, err := s.store.ListNodeAccessLandings(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	states, err := s.store.ListNodeQualityStates(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	tiers := make(map[domain.NodeKey]domain.NodeTier, len(states))
	for _, st := range states {
		if st.Tier.Valid() {
			tiers[st.NodeKey] = st.Tier
		}
	}
	return &nodeChainProbeLight{landings: landings, tiers: tiers}, nil
}

// loadNodeChainProbeSnapshotFrom completes a light round input with settings,
// node configs, node health and entry/account references. Chains and tiers are
// reused from the light snapshot.
func (s *ProbeService) loadNodeChainProbeSnapshotFrom(ctx context.Context, light *nodeChainProbeLight) (*nodeChainProbeSnapshot, error) {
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
	refs, err := s.nodeAccessReferences(ctx, light.landings)
	if err != nil {
		return nil, err
	}
	configByKey := make(map[domain.NodeKey]domain.NodeConfig, len(configs))
	for _, cfg := range configs {
		configByKey[cfg.Key] = cfg
	}
	return &nodeChainProbeSnapshot{
		settings:    settings,
		configs:     configs,
		configByKey: configByKey,
		routes:      nodeRoutesFromConfigs(configs),
		health:      health,
		landings:    light.landings,
		refs:        refs,
		tiers:       light.tiers,
	}, nil
}

// loadNodeChainProbeSnapshot loads all global inputs used by a manual probe
// once: light (chains/tiers) plus settings, node configs, node health and
// entry/account references. Per-chain candidate reads still happen inside the
// chain critical section.
func (s *ProbeService) loadNodeChainProbeSnapshot(ctx context.Context) (*nodeChainProbeSnapshot, error) {
	light, err := s.loadNodeChainProbeLight(ctx)
	if err != nil {
		return nil, err
	}
	return s.loadNodeChainProbeSnapshotFrom(ctx, light)
}

// nodeChainProbeRoundStats counts chain/candidate outcomes for one tier round
// so the round summary log reports probed versus skipped chains/candidates.
type nodeChainProbeRoundStats struct {
	chainsProbed            atomic.Int64
	chainsSkippedLanding    atomic.Int64
	chainsSkippedCandidates atomic.Int64
	chainsSkippedInflight   atomic.Int64
	chainsSkippedNotDue     atomic.Int64
	chainsRefreshed         atomic.Int64
	candidatesProbed        atomic.Int64
	candidatesSkipped       atomic.Int64
	candidatesCooldown      atomic.Int64
	candidatesBudget        atomic.Int64
	candidatesReusedSweep   atomic.Int64
}

// nodeChainProbeRoundOutcome reports whether a probe round advanced the
// per-chain schedule and whether it was a zero-probe all-cooldown round.
type nodeChainProbeRoundOutcome struct {
	advanced          bool
	zeroProbeCooldown bool
	earliestCooldown  time.Time
	// samples counts candidate measurements actually sent this round. A round
	// that only met infrastructure errors must not be cached as a measured
	// result: manual "measure now" would otherwise reuse the empty result and
	// keep reporting success after the engine becomes ready.
	samples int
}

// nodeChainLandingProbeable is the pre-dial landing gate shared by the tier
// pre-cap filter and the in-lock probe check. A missing, blank or disabled
// landing is not probeable. A node-access chain keeps exploring transit when
// the landing direct probe is down, so landing health is deliberately not
// consulted (the landing must still exist and be enabled). The tier filter
// applies this from the round's read-once snapshot so clearly unprobeable
// chains do not consume a per-tick slot; the leader still re-reads landing
// config/health under the chain lock and applies the same gate again.
func nodeChainLandingProbeable(landing domain.NodeKey, configByKey map[domain.NodeKey]domain.NodeConfig, health domain.HealthIndex) bool {
	if strings.TrimSpace(string(landing)) == "" {
		return false
	}
	cfg, ok := configByKey[landing]
	if !ok || cfg.Disabled {
		return false
	}
	return true
}

// nodeChainProbeOldestFirst orders due chains by their last persisted probe
// time (missing/zero first; ties deterministic by ID) so the per-tick cap
// serves the longest-unmeasured chains first.
func nodeChainProbeOldestFirst(a, b domain.NodeAccessLanding) bool {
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

// ProbeNodeChainsForTier probes enabled, referenced node chains whose landing
// node belongs to tier and whose deterministic slot is due. T3 chains are
// skipped entirely (node probes own recovery). Empty rounds read only chains
// and landing tiers; the full snapshot is loaded only when a due chain exists.
// Individual chain failures are logged and never fail the job.
func (s *ProbeService) ProbeNodeChainsForTier(ctx context.Context, tier domain.NodeTier) error {
	if !tier.Valid() || tier == domain.NodeTierBad {
		return nil
	}
	started := s.clock.Now()
	light, err := s.loadNodeChainProbeLight(ctx)
	if err != nil {
		return err
	}
	now := s.clock.Now()
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)
	stats := &nodeChainProbeRoundStats{}

	matching := 0
	dueCandidates := make([]domain.NodeAccessLanding, 0)
	for _, l := range light.landings {
		if l.LandingNodeKey == "" {
			continue
		}
		landingTier := light.tierOf(l.LandingNodeKey)
		schedulingTier := nodeChainSchedulingTier(landingTier)
		if schedulingTier == domain.NodeTierBad || schedulingTier != tier {
			continue
		}
		matching++
		if s.nodeFlights.inFlight(l.LandingNodeKey) {
			stats.chainsSkippedInflight.Add(1)
			continue
		}
		firstProbe := l.Health.CheckedAt == nil
		if !firstProbe && !s.nodeFlights.due(l.LandingNodeKey, l.Health.CheckedAt, interval, tick, now) {
			stats.chainsSkippedNotDue.Add(1)
			continue
		}
		dueCandidates = append(dueCandidates, l)
	}

	logRound := func(workCount int) {
		attrs := map[string]any{
			"tier":                         int(tier),
			"landings":                     matching,
			"due_landings":                 workCount,
			"probed_landings":              stats.chainsProbed.Load(),
			"skipped_inflight_landings":    stats.chainsSkippedInflight.Load(),
			"skipped_not_due_landings":     stats.chainsSkippedNotDue.Load(),
			"skipped_unprobeable_landings": stats.chainsSkippedLanding.Load(),
			"skipped_no_path_landings":     stats.chainsSkippedCandidates.Load(),
			"probed_candidates":            stats.candidatesProbed.Load(),
			"skipped_candidates":           stats.candidatesSkipped.Load(),
			"skipped_cooldown_candidates":  stats.candidatesCooldown.Load(),
			"skipped_budget_candidates":    stats.candidatesBudget.Load(),
			"reused_sweep_candidates":      stats.candidatesReusedSweep.Load(),
			"refreshed_landings":           stats.chainsRefreshed.Load(),
			"duration_ms":                  s.clock.Now().Sub(started).Milliseconds(),
		}
		if workCount == 0 {
			// Empty/no-work rounds go to the process debug logger only; they
			// must not write a logs-table row or fan out over SSE.
			s.logDebug("node chain tier probe round finished", attrs)
			return
		}
		s.logNodeChainProbe(ctx, "info", "node chain tier probe round finished", attrs)
	}

	if len(dueCandidates) == 0 {
		logRound(0)
		return nil
	}

	snap, err := s.loadNodeChainProbeSnapshotFrom(ctx, light)
	if err != nil {
		return err
	}
	s.applyProbeConcurrency(snap.settings)

	// Apply the per-tick cap only after the reference and landing filters:
	// unreferenced explicit chains and chains whose landing is clearly
	// unprobeable this round never consume slots, and never sit ahead of real
	// work. The in-lock check below re-verifies the landing state.
	referenced := make([]domain.NodeAccessLanding, 0, len(dueCandidates))
	for _, l := range dueCandidates {
		if !snap.refs[l.LandingNodeKey] {
			continue
		}
		referenced = append(referenced, l)
	}
	if len(referenced) == 0 {
		logRound(0)
		return nil
	}
	work := make([]domain.NodeAccessLanding, 0, len(referenced))
	for _, l := range referenced {
		if !nodeChainLandingProbeable(l.LandingNodeKey, snap.configByKey, snap.health) {
			stats.chainsSkippedLanding.Add(1)
			continue
		}
		work = append(work, l)
	}
	if len(work) == 0 {
		// Keep a summary row for a referenced due round whose only chains
		// were skipped for landing reasons (matching the in-lock skip count);
		// a truly empty round still logs at debug level only.
		logRound(len(referenced))
		return nil
	}
	s.refreshExpiredNodeAccessPaths(ctx, light, snap, tier, stats)
	if len(work) > nodeChainMaxDuePerTick {
		sort.SliceStable(work, func(i, j int) bool {
			return nodeChainProbeOldestFirst(work[i], work[j])
		})
		work = work[:nodeChainMaxDuePerTick]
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
				if _, _, perr := s.probeNodeAccessLandingShared(ctx, l, nodeChainProbeTier, snap, priority, stats); perr != nil {
					if errors.Is(perr, errNodeChainProbeSkipped) {
						continue
					}
					s.logNodeChainProbe(ctx, "warn", "node access path probe failed", map[string]any{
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

// refreshExpiredNodeAccessPaths refreshes every expired node access landing of
// this scheduling tier in one batch before probe workers start, and publishes
// the catalog at most once when any active path tag set changed. Unlike the
// per-tick probe cap, the slow refresh is not limited to landings due in this
// tick.
func (s *ProbeService) refreshExpiredNodeAccessPaths(ctx context.Context, light *nodeChainProbeLight, snap *nodeChainProbeSnapshot, tier domain.NodeTier, stats *nodeChainProbeRoundStats) {
	slow := nodeChainSlowRefreshInterval(snap.settings)
	relays := rankNodeChainRelays(snap.configs, snap.health)
	refreshed := 0
	for _, l := range light.landings {
		if l.LandingNodeKey == "" {
			continue
		}
		if nodeChainSchedulingTier(light.tierOf(l.LandingNodeKey)) != tier {
			continue
		}
		if !snap.refs[l.LandingNodeKey] || !nodeChainLandingProbeable(l.LandingNodeKey, snap.configByKey, snap.health) {
			continue
		}
		if !nodeAccessPathsExpired(l, s.clock.Now(), slow) || s.nodeFlights.inFlight(l.LandingNodeKey) {
			continue
		}

		unlock := lockNodeAccessLanding(l.LandingNodeKey)
		fresh, gerr := s.store.GetNodeAccessLanding(ctx, l.LandingNodeKey)
		if gerr != nil {
			if errors.Is(gerr, domain.ErrNotFound) {
				s.nodeFlights.forget(l.LandingNodeKey)
			}
			unlock()
			s.logNodeChainProbe(ctx, "warn", "node access path refresh failed", map[string]any{
				"landing_node_key": string(l.LandingNodeKey),
				"error":            gerr.Error(),
			})
			continue
		}
		if !nodeAccessPathsExpired(fresh, s.clock.Now(), slow) {
			unlock()
			continue
		}
		changed, rerr := replaceNodeAccessPathsWithSnapshot(ctx, s.store, fresh, relays, s.clock.Now())
		unlock()
		if rerr != nil {
			s.logNodeChainProbe(ctx, "warn", "node access path refresh failed", map[string]any{
				"landing_node_key": string(l.LandingNodeKey),
				"error":            rerr.Error(),
			})
			continue
		}
		if changed {
			refreshed++
			if stats != nil {
				stats.chainsRefreshed.Add(1)
			}
		}
	}
	if refreshed > 0 && s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
	}
}

// ProbeNodeAccessLanding is the public entry point for probing one landing's
// active paths.
func (s *ProbeService) ProbeNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.Health, error) {
	health, _, err := s.probeNodeAccessLandingWithOutcome(ctx, landing)
	return health, err
}

// probeNodeAccessLandingWithOutcome is ProbeNodeAccessLanding plus the
// coordinator outcome: whether the call ran a fresh leader probe that wrote
// samples, or reused a valid result from the reuse window / an in-flight leader.
func (s *ProbeService) probeNodeAccessLandingWithOutcome(ctx context.Context, landing domain.NodeKey) (domain.Health, nodeChainProbeOutcome, error) {
	l, err := s.store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			s.nodeFlights.forget(landing)
		}
		return domain.Health{}, nodeChainProbeOutcome{}, mapStoreErr(err)
	}
	return s.probeNodeAccessLandingShared(ctx, l, nodeChainProbeManual, nil, probePriorityHigh, nil)
}

func isNodeChainContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func nodeChainHealthState(h domain.Health) string {
	if h.State == "" {
		return "unknown"
	}
	return string(h.State)
}

// probeNodeChainShared implements the single-flight entry for manual and tier
// probes. Waiters never hold the per-chain lock or a limiter slot. The leader
// loads the snapshot (manual only; tier passes the round snapshot), takes the
// per-chain lock, re-reads the chain/landing and then probes.
func (s *ProbeService) probeNodeAccessLandingShared(ctx context.Context, l domain.NodeAccessLanding, mode nodeChainProbeMode, snap *nodeChainProbeSnapshot, priority probePriority, stats *nodeChainProbeRoundStats) (domain.Health, nodeChainProbeOutcome, error) {
	if s.prober == nil {
		return domain.Health{}, nodeChainProbeOutcome{}, InternalError("prober is not configured", nil)
	}
	attempt := 0
	for {
		now := s.clock.Now()
		interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
		tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
		if mode == nodeChainProbeTier && snap != nil {
			tier := nodeChainSchedulingTier(snap.tierOf(l.LandingNodeKey))
			interval = domain.NodeAccessTierInterval(tier)
			tick = domain.NodeAccessTierTick(tier)
		}
		forceDue := mode == nodeChainProbeTier && l.Health.CheckedAt == nil
		st := s.nodeFlights.start(l.LandingNodeKey, mode, now, interval, tick, l.Health.CheckedAt, forceDue)
		switch {
		case st.skip == "inflight":
			if stats != nil {
				stats.chainsSkippedInflight.Add(1)
			}
			return domain.Health{}, nodeChainProbeOutcome{}, errNodeChainProbeSkipped
		case st.skip == "not_due":
			if stats != nil {
				stats.chainsSkippedNotDue.Add(1)
			}
			return domain.Health{}, nodeChainProbeOutcome{}, errNodeChainProbeSkipped
		case st.reuse != nil:
			s.logNodeChainProbe(ctx, "info", "node access path probe reused", map[string]any{
				"landing_node_key": string(l.LandingNodeKey),
				"reused":           true,
				"source":           "window",
				"age_ms":           now.Sub(st.reuse.completedAt).Milliseconds(),
				"window_ms":        nodeChainProbeReuseWindow.Milliseconds(),
				"health_state":     nodeChainHealthState(st.reuse.health),
			})
			return st.reuse.health, nodeChainProbeOutcome{Reused: true, Sampled: st.reuse.sampled}, st.reuse.err
		case !st.leader:
			select {
			case <-ctx.Done():
				return domain.Health{}, nodeChainProbeOutcome{}, ctx.Err()
			case <-st.call.done:
				if ctx.Err() == nil && isNodeChainContextError(st.call.err) && attempt == 0 {
					attempt++
					continue
				}
				s.logNodeChainProbe(ctx, "info", "node access path probe reused", map[string]any{
					"landing_node_key": string(l.LandingNodeKey),
					"reused":           true,
					"source":           "inflight",
					"age_ms":           s.clock.Now().Sub(now).Milliseconds(),
					"health_state":     nodeChainHealthState(st.call.health),
				})
				return st.call.health, nodeChainProbeOutcome{Reused: true, Sampled: st.call.sampled}, st.call.err
			}
		default:
			preloaded := snap
			if mode == nodeChainProbeManual || preloaded == nil {
				loaded, err := s.loadNodeChainProbeSnapshot(ctx)
				if err != nil {
					cache := !isNodeChainContextError(err) && ctx.Err() == nil
					s.nodeFlights.complete(l.LandingNodeKey, st.call, domain.Health{}, err, s.clock.Now(), cache, false, nil)
					return domain.Health{}, nodeChainProbeOutcome{}, err
				}
				s.applyProbeConcurrency(loaded.settings)
				preloaded = loaded
			}
			health, err := s.executeNodeAccessFlight(ctx, l, st.call, preloaded, mode, priority, stats)
			return health, nodeChainProbeOutcome{Sampled: st.call.sampled}, err
		}
	}
}

// executeNodeAccessFlight runs the leader under the single per-landing lock.
// After acquiring the lock it re-reads the landing row and landing node
// availability so a concurrent delete cannot be probed with a stale snapshot.
// The leader alone writes path health, landing health and pushes incremental
// evaluation; waiters never hold the landing lock.
func (s *ProbeService) executeNodeAccessFlight(ctx context.Context, l domain.NodeAccessLanding, call *nodeChainFlightCall, snap *nodeChainProbeSnapshot, mode nodeChainProbeMode, priority probePriority, stats *nodeChainProbeRoundStats) (health domain.Health, err error) {
	landing := l.LandingNodeKey
	interval := domain.NodeAccessTierInterval(nodeChainSchedulingTier(snap.tierOf(landing)))
	round := &nodeChainProbeRoundOutcome{}
	defer func() {
		usable := !isNodeChainContextError(err) && ctx.Err() == nil
		cache := usable && round.samples > 0
		advanced := round.advanced && cache
		var nextDue *time.Time
		if round.zeroProbeCooldown && !round.earliestCooldown.IsZero() && usable {
			now := s.clock.Now()
			wait := round.earliestCooldown.Sub(now)
			if wait < 0 {
				wait = 0
			}
			if wait > interval {
				wait = interval
			}
			t := now.Add(wait)
			nextDue = &t
		}
		s.nodeFlights.complete(landing, call, health, err, s.clock.Now(), cache, advanced, nextDue)
	}()

	unlock := lockNodeAccessLanding(landing)
	defer unlock()

	fresh, rerr := s.store.GetNodeAccessLanding(ctx, landing)
	if rerr != nil {
		if errors.Is(rerr, domain.ErrNotFound) {
			s.nodeFlights.forget(landing)
		}
		if mode == nodeChainProbeTier {
			return domain.Health{}, errNodeChainProbeSkipped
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
// down-landing keep being explored.
func nodeAccessPathHopsUsable(hops []domain.NodeKey, snap *nodeChainProbeSnapshot) bool {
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
// transit hop is missing/disabled/down are skipped (the landing hop only needs
// to exist and be enabled); degraded hops are still probed. All snapshots are
// read once per round by the caller.
func (s *ProbeService) probeNodeAccessLandingLocked(ctx context.Context, l domain.NodeAccessLanding, snap *nodeChainProbeSnapshot, priority probePriority, stats *nodeChainProbeRoundStats, round *nodeChainProbeRoundOutcome, mode nodeChainProbeMode) (domain.Health, error) {
	if round == nil {
		round = &nodeChainProbeRoundOutcome{}
	}
	if s.prober == nil {
		return domain.Health{}, InternalError("prober is not configured", nil)
	}
	settings := snap.settings
	landing := l.LandingNodeKey
	nodeHealth := snap.health
	if !nodeChainLandingProbeable(landing, snap.configByKey, nodeHealth) {
		if stats != nil {
			stats.chainsSkippedLanding.Add(1)
		}
		round.advanced = true
		return domain.Health{}, landingUnavailableError(landing)
	}

	candidates, err := s.store.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if len(candidates) == 0 {
		if stats != nil {
			stats.chainsSkippedCandidates.Add(1)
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
	oldHealth, err := s.store.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	routes := snap.routes

	valid := make([]domain.NodeAccessPath, 0, len(candidates))
	for _, cand := range candidates {
		if !cand.Active {
			continue
		}
		if err := domain.ValidateNodeAccessPath(landing, cand.RelayNodeKey, cand.Tag, cand.Hops); err != nil {
			continue
		}
		valid = append(valid, cand)
	}
	usable := make([]domain.NodeAccessPath, 0, len(valid))
	for _, cand := range valid {
		if !nodeAccessPathHopsUsable(cand.Hops, snap) {
			if stats != nil {
				stats.candidatesSkipped.Add(1)
			}
			continue
		}
		usable = append(usable, cand)
	}

	now := s.clock.Now()
	tierInterval := domain.NodeAccessTierInterval(nodeChainSchedulingTier(snap.tierOf(landing)))
	staleAfter := nodeAccessSampleTTL(snap.tierOf(landing))

	currentTag := ""
	if p, ok := s.catalog.currentNodeAccessPath(landing); ok {
		currentTag = p
	} else if chosen, ok := domain.SelectNodeAccessCandidate(usable, oldHealth, routes, nodeHealth, landing, domain.NodeAccessSelection{}, now, 0, staleAfter); ok {
		currentTag = chosen.Tag
	}
	// Tier rounds reuse a fresh direct-candidate sample (from a sweep or an
	// earlier candidate probe, regardless of Source) instead of probing [L]
	// again: remove it from the selectable set before slot selection so the
	// budget goes to transit candidates and it is not counted as skipped for
	// cooldown or budget. Stale/missing direct samples stay in the selection.
	selectUsable := usable
	if mode == nodeChainProbeTier {
		for i, cand := range usable {
			if len(cand.Hops) != 1 || cand.Hops[0] != landing {
				continue
			}
			h, ok := nodeAccessPathHealthFor(cand, oldHealth)
			if !nodeAccessPathExploration(h, ok, now, staleAfter) {
				selectUsable = make([]domain.NodeAccessPath, 0, len(usable)-1)
				selectUsable = append(selectUsable, usable[:i]...)
				selectUsable = append(selectUsable, usable[i+1:]...)
				if stats != nil {
					stats.candidatesReusedSweep.Add(1)
				}
			}
			break
		}
	}
	selection := selectNodeChainProbeSet(selectUsable, oldHealth, currentTag, now, tierInterval, staleAfter, nodeChainMaxProbeCandidates)
	if stats != nil {
		stats.candidatesCooldown.Add(int64(selection.skippedCooldown))
		stats.candidatesBudget.Add(int64(selection.skippedBudget))
	}

	if len(usable) == 0 {
		if stats != nil {
			stats.chainsSkippedCandidates.Add(1)
		}
		round.advanced = true
	} else if len(selectUsable) > 0 && len(selection.probes) == 0 && selection.skippedCooldown == len(selectUsable) {
		// Every remaining selectable candidate is in failure cooldown: zero
		// probes this round. Keep health/stale untouched and let the coordinator
		// push the next due time to min(cooldown expiry, interval).
		round.zeroProbeCooldown = true
		round.earliestCooldown = selection.earliestCooldown
		round.advanced = false
		aggregate := aggregateNodeAccessHealth(landing, candidates, oldHealth, routes, nodeHealth, settings.NodeAccessToleranceMS, now, staleAfter)
		return aggregate, nil
	} else {
		if stats != nil && len(selection.probes) > 0 {
			stats.chainsProbed.Add(1)
		}
		round.advanced = true
	}

	// Candidate measurements use only the first global heartbeat target and
	// skip the extra exit-profile request.
	opts := s.chainCandidateProbeOptions(settings)

	type nodeProbeSample struct {
		cand    domain.NodeAccessPath
		outcome ProbeOutcome
		at      time.Time
	}
	samples := make([]nodeProbeSample, 0, len(selection.probes))
	for _, cand := range selection.probes {
		tag := cand.Tag
		if tag == "" {
			continue
		}
		if stats != nil {
			stats.candidatesProbed.Add(1)
		}
		outcome, perr := s.probeLimited(ctx, priority, ProbeTarget{
			Kind:    ProbeTargetNodeAccessPath,
			NodeKey: landing,
			Tag:     tag,
		}, opts)
		if perr != nil {
			if ctx.Err() != nil {
				return domain.Health{}, ctx.Err()
			}
			// Prober errors indicate unusable inputs/infrastructure, not a
			// measured failure; skip the sample and do not record a failure.
			continue
		}
		if !outcome.OK && isNodeChainProbeInfraFailure(outcome.Error) {
			continue
		}
		at := outcome.At
		if at.IsZero() {
			at = s.clock.Now()
		}
		samples = append(samples, nodeProbeSample{cand: cand, outcome: outcome, at: at})
		round.samples++
	}

	if len(selection.probes) > 0 && len(samples) == 0 {
		// Every scheduled probe was skipped for infrastructure reasons (the
		// candidate outbound tag is not in the active engine yet, the engine
		// is rebuilding, or the prober failed before measuring). Nothing was
		// measured, so do not write candidate health, mark stale or update
		// chain health, and do not advance the tier schedule: the next tick
		// retries instead of waiting a whole interval.
		round.advanced = false
		aggregate := aggregateNodeAccessHealth(landing, candidates, oldHealth, routes, nodeHealth, settings.NodeAccessToleranceMS, now, staleAfter)
		return aggregate, nil
	}

	failed := 0
	for _, sm := range samples {
		if !sm.outcome.OK {
			failed++
		}
	}
	if domain.ProbeRoundSuspect(failed, len(samples), settings.ProbeRoundSuspectRatio, domain.DefaultProbeRoundMinSample) {
		// Discard the whole round: no candidate health is written. With the
		// per-round probe budget of 2 a single-chain round cannot reach the
		// 5-sample suspect threshold; this remains for larger explicit budgets.
		s.logNodeChainProbe(ctx, "warn", "node chain probe round suspect; results discarded", map[string]any{
			"landing_node_key": string(landing),
			"total":            len(samples),
			"failed":           failed,
		})
		aggregate := aggregateNodeAccessHealth(landing, candidates, oldHealth, routes, nodeHealth, settings.NodeAccessToleranceMS, now, staleAfter)
		return aggregate, nil
	}

	newHealth := make(domain.PathHealthIndex, len(candidates))
	for _, cand := range candidates {
		h, ok := oldHealth[cand.Tag]
		if !ok {
			continue
		}
		if selection.cooldownTags[cand.Tag] {
			// Cooldown-skipped candidates keep their Stale flag unchanged so
			// backoff does not trigger a false selection switch.
			newHealth[cand.Tag] = h
			continue
		}
		newHealth[cand.Tag] = markNodeCandidateStale(h, now, staleAfter)
	}
	policy := probePolicy(settings)
	probed := make(map[string]bool, len(samples))
	for _, sm := range samples {
		prev := newHealth[sm.cand.Tag]
		if prev.State == "" {
			prev.State = domain.HealthUnknown
		}
		next := applyNodeAccessCandidateSample(prev, sm.outcome, sm.at, policy, tierInterval, staleAfter, "active")
		probed[sm.cand.Tag] = true
		newHealth[sm.cand.Tag] = next
	}
	healthMap := domain.PathHealthIndex{}
	for _, cand := range candidates {
		next, ok := newHealth[cand.Tag]
		if !ok {
			continue
		}
		old, hadOld := oldHealth[cand.Tag]
		if !probed[cand.Tag] && hadOld && old.Stale == next.Stale {
			continue
		}
		healthMap[cand.Tag] = next
	}
	if len(healthMap) > 0 {
		// One transaction per landing: the store guards landing existence and
		// active path tags, discarding the whole batch if any guard fails
		// (e.g. a concurrent landing delete).
		if err := s.store.SetNodeAccessPathHealthBatch(ctx, landing, healthMap); err != nil {
			if !errors.Is(err, domain.ErrNotFound) && !errors.Is(err, domain.ErrConflict) {
				return domain.Health{}, mapStoreErr(err)
			}
		}
	}

	aggregate := aggregateNodeAccessHealth(landing, candidates, newHealth, routes, nodeHealth, settings.NodeAccessToleranceMS, now, staleAfter)
	if err := s.store.SetNodeAccessLandingHealth(ctx, landing, aggregate); err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if s.catalog != nil {
		// Incremental per-chain path-health push + single-chain selection
		// evaluation; the full catalog policy is not rebuilt here.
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

// isNodeChainProbeInfraFailure reports whether a failed probe outcome carries
// an infrastructure error (missing outbound tag, engine rebuilding/closed,
// policy not loaded, dialer not configured) that must not be recorded as a
// candidate failure.
func isNodeChainProbeInfraFailure(msg string) bool {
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

func aggregateNodeAccessHealth(landing domain.NodeKey, candidates []domain.NodeAccessPath, healthIdx domain.PathHealthIndex, routes []domain.NodeRoute, nodeHealth domain.HealthIndex, toleranceMS int, now time.Time, staleAfter time.Duration) domain.Health {
	if len(candidates) == 0 {
		return domain.Health{State: domain.HealthUnknown, CheckedAt: &now, Source: "active"}
	}
	chosen, ok := domain.SelectNodeAccessCandidate(
		candidates, healthIdx, routes, nodeHealth, landing,
		domain.NodeAccessSelection{}, now, toleranceMS, staleAfter,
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

// nodeAccessReferences returns the landing keys the engine builds node-access
// outbounds for, matching BuildSpec: every non-empty landing in
// PolicySnapshot.NodeAccessLandings is implicitly referenced.
func (s *ProbeService) nodeAccessReferences(ctx context.Context, landings []domain.NodeAccessLanding) (map[domain.NodeKey]bool, error) {
	refs := map[domain.NodeKey]bool{}
	for _, l := range landings {
		if l.LandingNodeKey != "" {
			refs[l.LandingNodeKey] = true
		}
	}
	return refs, nil
}

func (s *ProbeService) logNodeChainProbe(ctx context.Context, level, message string, attrs map[string]any) {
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
