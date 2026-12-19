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
// auto_chain_probe_interval_s when configured, otherwise probe_interval_s.
// This drives stale marking and slow candidate refresh; tier semantic periods
// live in domain (NodeChainTierInterval).
func nodeChainProbeInterval(settings domain.Settings) time.Duration {
	sec := settings.AutoChainProbeIntervalS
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

func nodeChainCandidatesExpired(chain domain.Chain, now time.Time, slow time.Duration) bool {
	if chain.CandidatesUpdatedAt == nil {
		return true
	}
	return now.Sub(*chain.CandidatesUpdatedAt) >= slow
}

// nodeChainProbeLight is the cheap per-round input used to decide which chains
// are due before loading the full probe snapshot (settings/configs/health/
// references). Empty rounds read only chains and landing tiers.
type nodeChainProbeLight struct {
	chains []domain.Chain
	tiers  map[domain.NodeKey]domain.NodeTier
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
	chains      []domain.Chain
	refs        map[int64]bool
	tiers       map[domain.NodeKey]domain.NodeTier
}

func (snap *nodeChainProbeSnapshot) tierOf(landing domain.NodeKey) domain.NodeTier {
	if t, ok := snap.tiers[landing]; ok && t.Valid() {
		return t
	}
	return domain.NodeTierNormal
}

// loadNodeChainProbeLight loads only chains and landing tiers, the minimum
// needed to filter by tier and due state without touching refs/settings/
// configs/health.
func (s *ProbeService) loadNodeChainProbeLight(ctx context.Context) (*nodeChainProbeLight, error) {
	chains, err := s.store.ListChains(ctx)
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
	return &nodeChainProbeLight{chains: chains, tiers: tiers}, nil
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
	refs, err := s.nodeChainReferences(ctx)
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
		chains:      light.chains,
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
}

// nodeChainProbeRoundOutcome reports whether a probe round advanced the
// per-chain schedule and whether it was a zero-probe all-cooldown round.
type nodeChainProbeRoundOutcome struct {
	advanced          bool
	zeroProbeCooldown bool
	earliestCooldown  time.Time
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
	interval := domain.NodeChainTierInterval(tier)
	tick := domain.NodeChainTierTick(tier)
	stats := &nodeChainProbeRoundStats{}

	matching := 0
	dueChains := make([]domain.Chain, 0)
	for _, chain := range light.chains {
		if chain.Mode != domain.ChainModeNode || !chain.Enabled {
			continue
		}
		landingTier := light.tierOf(chain.LandingNodeKey)
		if landingTier == domain.NodeTierBad || landingTier != tier {
			continue
		}
		matching++
		if s.nodeFlights.inFlight(chain.ID) {
			stats.chainsSkippedInflight.Add(1)
			continue
		}
		if !s.nodeFlights.due(chain.ID, chain.Health.CheckedAt, interval, tick, now) {
			stats.chainsSkippedNotDue.Add(1)
			continue
		}
		if len(dueChains) >= nodeChainMaxDuePerTick {
			// Defensive cap: remaining due chains wait for a later tick.
			continue
		}
		dueChains = append(dueChains, chain)
	}

	logRound := func(workCount int) {
		attrs := map[string]any{
			"tier":                        int(tier),
			"chains":                      matching,
			"due_chains":                  workCount,
			"probed_chains":               stats.chainsProbed.Load(),
			"skipped_inflight_chains":     stats.chainsSkippedInflight.Load(),
			"skipped_not_due_chains":      stats.chainsSkippedNotDue.Load(),
			"skipped_landing_chains":      stats.chainsSkippedLanding.Load(),
			"skipped_candidate_chains":    stats.chainsSkippedCandidates.Load(),
			"probed_candidates":           stats.candidatesProbed.Load(),
			"skipped_candidates":          stats.candidatesSkipped.Load(),
			"skipped_cooldown_candidates": stats.candidatesCooldown.Load(),
			"skipped_budget_candidates":   stats.candidatesBudget.Load(),
			"refreshed_chains":            stats.chainsRefreshed.Load(),
			"duration_ms":                 s.clock.Now().Sub(started).Milliseconds(),
		}
		if workCount == 0 {
			// Empty/no-work rounds go to the process debug logger only; they
			// must not write a logs-table row or fan out over SSE.
			s.logDebug("node chain tier probe round finished", attrs)
			return
		}
		s.logNodeChainProbe(ctx, "info", "node chain tier probe round finished", attrs)
	}

	if len(dueChains) == 0 {
		logRound(0)
		return nil
	}

	snap, err := s.loadNodeChainProbeSnapshotFrom(ctx, light)
	if err != nil {
		return err
	}
	s.applyProbeConcurrency(snap.settings)

	work := make([]domain.Chain, 0, len(dueChains))
	for _, chain := range dueChains {
		if !snap.refs[chain.ID] {
			continue
		}
		work = append(work, chain)
	}
	if len(work) == 0 {
		logRound(0)
		return nil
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
	jobs := make(chan domain.Chain)
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for chain := range jobs {
				if _, perr := s.probeNodeChainShared(ctx, chain, nodeChainProbeTier, snap, priority, stats); perr != nil {
					if errors.Is(perr, errNodeChainProbeSkipped) {
						continue
					}
					s.logNodeChainProbe(ctx, "warn", "node chain probe failed", map[string]any{
						"chain_id": chain.ID,
						"error":    perr.Error(),
					})
				}
			}
		}()
	}
	for _, chain := range work {
		jobs <- chain
	}
	close(jobs)
	wg.Wait()
	logRound(len(work))
	return nil
}

// replaceNodeChainCandidatesWithSnapshot is the candidate-refresh path for a
// tier round. It mirrors replaceNodeChainCandidates (same pure generator,
// stable slots, change detection on active path_key sets) but uses the
// round's read-once configs/health snapshot so a round does not re-read the
// node catalog per expired chain.
func replaceNodeChainCandidatesWithSnapshot(ctx context.Context, st Store, chain domain.Chain, configs []domain.NodeConfig, health domain.HealthIndex) (bool, error) {
	if chain.Mode != domain.ChainModeNode {
		return false, nil
	}
	candidates := buildNodeChainCandidates(chain, configs, health)
	old, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		return false, mapStoreErr(err)
	}
	changed := !sameNodeChainPathKeySet(old, candidates)

	oldSlots := make(map[string]int, len(old))
	for _, c := range old {
		if !c.Active {
			continue
		}
		oldSlots[c.PathKey] = c.Slot
	}
	used := make(map[int]bool)
	for _, c := range candidates {
		if slot, ok := oldSlots[c.PathKey]; ok {
			used[slot] = true
		}
	}
	nextFree := 0
	for i := range candidates {
		if slot, ok := oldSlots[candidates[i].PathKey]; ok {
			candidates[i].Slot = slot
			continue
		}
		for used[nextFree] {
			nextFree++
		}
		candidates[i].Slot = nextFree
		used[nextFree] = true
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].Slot < candidates[j].Slot })

	if err := st.ReplaceChainCandidates(ctx, chain.ID, candidates); err != nil {
		return false, mapStoreErr(err)
	}
	if changed {
		// A zero time lets the store stamp the current time without the app
		// calling time.Now directly (archtest forbids it).
		if err := st.SetChainCandidatesUpdatedAt(ctx, chain.ID, time.Time{}); err != nil {
			return changed, mapStoreErr(err)
		}
	}
	return changed, nil
}

// ProbeNodeChain is the public entry point for probing one node chain's active
// candidates (used by ProbeChain and callers/tests).
func (s *ProbeService) ProbeNodeChain(ctx context.Context, chainID int64) (domain.Health, error) {
	chain, err := s.store.GetChain(ctx, chainID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			s.nodeFlights.forget(chainID)
		}
		return domain.Health{}, mapStoreErr(err)
	}
	if chain.Mode != domain.ChainModeNode {
		return domain.Health{}, WrapInvalid("chain", domain.ErrInvalid)
	}
	return s.probeNodeChainShared(ctx, chain, nodeChainProbeManual, nil, probePriorityHigh, nil)
}

func (s *ProbeService) probeNodeChain(ctx context.Context, chain domain.Chain) (domain.Health, error) {
	return s.probeNodeChainShared(ctx, chain, nodeChainProbeManual, nil, probePriorityHigh, nil)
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
func (s *ProbeService) probeNodeChainShared(ctx context.Context, chain domain.Chain, mode nodeChainProbeMode, snap *nodeChainProbeSnapshot, priority probePriority, stats *nodeChainProbeRoundStats) (domain.Health, error) {
	if s.prober == nil {
		return domain.Health{}, InternalError("prober is not configured", nil)
	}
	attempt := 0
	for {
		now := s.clock.Now()
		interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
		tick := domain.NodeChainTierTick(domain.NodeTierNormal)
		if mode == nodeChainProbeTier && snap != nil {
			tier := snap.tierOf(chain.LandingNodeKey)
			interval = domain.NodeChainTierInterval(tier)
			tick = domain.NodeChainTierTick(tier)
		}
		st := s.nodeFlights.start(chain.ID, mode, now, interval, tick, chain.Health.CheckedAt)
		switch {
		case st.skip == "inflight":
			if stats != nil {
				stats.chainsSkippedInflight.Add(1)
			}
			return domain.Health{}, errNodeChainProbeSkipped
		case st.skip == "not_due":
			if stats != nil {
				stats.chainsSkippedNotDue.Add(1)
			}
			return domain.Health{}, errNodeChainProbeSkipped
		case st.reuse != nil:
			s.logNodeChainProbe(ctx, "info", "node chain probe reused", map[string]any{
				"chain_id":     chain.ID,
				"reused":       true,
				"source":       "window",
				"age_ms":       now.Sub(st.reuse.completedAt).Milliseconds(),
				"window_ms":    nodeChainProbeReuseWindow.Milliseconds(),
				"health_state": nodeChainHealthState(st.reuse.health),
			})
			return st.reuse.health, st.reuse.err
		case !st.leader:
			select {
			case <-ctx.Done():
				return domain.Health{}, ctx.Err()
			case <-st.call.done:
				if ctx.Err() == nil && isNodeChainContextError(st.call.err) && attempt == 0 {
					attempt++
					continue
				}
				s.logNodeChainProbe(ctx, "info", "node chain probe reused", map[string]any{
					"chain_id":     chain.ID,
					"reused":       true,
					"source":       "inflight",
					"age_ms":       s.clock.Now().Sub(now).Milliseconds(),
					"health_state": nodeChainHealthState(st.call.health),
				})
				return st.call.health, st.call.err
			}
		default:
			preloaded := snap
			if mode == nodeChainProbeManual || preloaded == nil {
				loaded, err := s.loadNodeChainProbeSnapshot(ctx)
				if err != nil {
					cache := !isNodeChainContextError(err) && ctx.Err() == nil
					s.nodeFlights.complete(chain.ID, st.call, domain.Health{}, err, s.clock.Now(), cache, false, nil)
					return domain.Health{}, err
				}
				s.applyProbeConcurrency(loaded.settings)
				preloaded = loaded
			}
			return s.executeNodeChainFlight(ctx, chain, st.call, preloaded, mode, priority, stats)
		}
	}
}

// executeNodeChainFlight runs the leader under the per-chain lock. After
// acquiring the lock it re-reads the chain and landing availability so a
// concurrent disable/delete/landing change cannot be probed with a stale
// snapshot. The leader alone writes candidate health, chain health and pushes
// the incremental evaluation; waiters only read the shared result.
func (s *ProbeService) executeNodeChainFlight(ctx context.Context, chain domain.Chain, call *nodeChainFlightCall, snap *nodeChainProbeSnapshot, mode nodeChainProbeMode, priority probePriority, stats *nodeChainProbeRoundStats) (health domain.Health, err error) {
	interval := domain.NodeChainTierInterval(snap.tierOf(chain.LandingNodeKey))
	round := &nodeChainProbeRoundOutcome{}
	defer func() {
		cache := !isNodeChainContextError(err) && ctx.Err() == nil
		advanced := round.advanced && cache
		var nextDue *time.Time
		if round.zeroProbeCooldown && !round.earliestCooldown.IsZero() && cache {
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
		s.nodeFlights.complete(chain.ID, call, health, err, s.clock.Now(), cache, advanced, nextDue)
	}()

	unlock := lockNodeChain(chain.ID)
	defer unlock()

	fresh, rerr := s.store.GetChain(ctx, chain.ID)
	if rerr != nil {
		if mode == nodeChainProbeTier {
			return domain.Health{}, errNodeChainProbeSkipped
		}
		if errors.Is(rerr, domain.ErrNotFound) {
			s.nodeFlights.forget(chain.ID)
		}
		return domain.Health{}, mapStoreErr(rerr)
	}
	if fresh.Mode != domain.ChainModeNode {
		if mode == nodeChainProbeTier {
			return domain.Health{}, errNodeChainProbeSkipped
		}
		return domain.Health{}, WrapInvalid("chain", domain.ErrInvalid)
	}
	if !fresh.Enabled {
		if mode == nodeChainProbeTier {
			return domain.Health{}, errNodeChainProbeSkipped
		}
		return domain.Health{}, &Error{Code: CodeChainUnavailable, Detail: "chain is disabled"}
	}
	if fresh.LandingNodeKey != chain.LandingNodeKey {
		if mode == nodeChainProbeTier {
			return domain.Health{}, errNodeChainProbeSkipped
		}
		return domain.Health{}, &Error{Code: CodeChainUnavailable, Detail: "chain landing changed during probe"}
	}

	// Re-read landing availability under the chain lock. Copy the shared
	// snapshot maps so the round snapshot stays immutable for other workers.
	landing := fresh.LandingNodeKey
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

	if mode == nodeChainProbeTier && nodeChainCandidatesExpired(fresh, s.clock.Now(), nodeChainSlowRefreshInterval(snap.settings)) {
		// Exempt this leader's own catalog refresh from invalidating its
		// in-flight result (generation-based).
		s.nodeFlights.exemptNextInvalidation(chain.ID)
		changed, rerr := replaceNodeChainCandidatesWithSnapshot(ctx, s.store, fresh, snap.configs, localSnap.health)
		if rerr != nil {
			s.logNodeChainProbe(ctx, "warn", "node chain candidate refresh failed", map[string]any{
				"chain_id": chain.ID,
				"error":    rerr.Error(),
			})
		} else if changed {
			if stats != nil {
				stats.chainsRefreshed.Add(1)
			}
			if s.catalog != nil {
				_ = s.catalog.Refresh(ctx)
			}
		}
	}
	return s.probeNodeChainLocked(ctx, fresh, &localSnap, priority, stats, round)
}

// nodeChainCandidateHopsUsable reports whether every hop node of a candidate
// exists, is enabled and is not health-down. Degraded/stale nodes remain
// usable, matching the node routing rule. Candidates with an unavailable hop
// can never be selected or routed, so probing them is wasted work.
func nodeChainCandidateHopsUsable(hops []domain.NodeKey, snap *nodeChainProbeSnapshot) bool {
	if len(hops) == 0 {
		return false
	}
	for _, key := range hops {
		cfg, ok := snap.configByKey[key]
		if !ok || cfg.Disabled {
			return false
		}
		if !snap.health.Usable(key) {
			return false
		}
	}
	return true
}

// probeNodeChainLocked probes the selected subset of active candidates of one
// node chain. It never regenerates candidates. The landing node is checked
// first: missing, disabled or down landing skips the whole round without
// writing candidate failures and returns target_unavailable. Candidates whose
// transit or landing hop is missing/disabled/down are skipped; degraded hops
// are still probed. All snapshots are read once per round by the caller.
func (s *ProbeService) probeNodeChainLocked(ctx context.Context, chain domain.Chain, snap *nodeChainProbeSnapshot, priority probePriority, stats *nodeChainProbeRoundStats, round *nodeChainProbeRoundOutcome) (domain.Health, error) {
	if round == nil {
		round = &nodeChainProbeRoundOutcome{}
	}
	if s.prober == nil {
		return domain.Health{}, InternalError("prober is not configured", nil)
	}
	if chain.Mode != domain.ChainModeNode {
		return domain.Health{}, WrapInvalid("chain", domain.ErrInvalid)
	}
	settings := snap.settings
	landing := chain.LandingNodeKey
	if strings.TrimSpace(string(landing)) == "" {
		if stats != nil {
			stats.chainsSkippedLanding.Add(1)
		}
		round.advanced = true
		return domain.Health{}, landingUnavailableError(landing)
	}

	landingCfg, found := snap.configByKey[landing]
	if !found || landingCfg.Disabled {
		if stats != nil {
			stats.chainsSkippedLanding.Add(1)
		}
		round.advanced = true
		return domain.Health{}, landingUnavailableError(landing)
	}
	nodeHealth := snap.health
	if !nodeHealth.Usable(landing) {
		if stats != nil {
			stats.chainsSkippedLanding.Add(1)
		}
		round.advanced = true
		return domain.Health{}, landingUnavailableError(landing)
	}

	candidates, err := s.store.ListChainCandidates(ctx, chain.ID)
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
		if err := s.store.SetChainHealth(ctx, chain.ID, h); err != nil {
			return domain.Health{}, mapStoreErr(err)
		}
		if s.catalog != nil {
			_ = s.catalog.PushNodeChainPathHealth(ctx, chain.ID)
		}
		return h, nil
	}
	oldHealth, err := s.store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	routes := snap.routes

	valid := make([]domain.ChainCandidate, 0, len(candidates))
	for _, cand := range candidates {
		if !cand.Active {
			continue
		}
		if err := domain.ValidateNodeChainCandidate(chain.ID, landing, cand.Hops); err != nil {
			continue
		}
		valid = append(valid, cand)
	}
	usable := make([]domain.ChainCandidate, 0, len(valid))
	for _, cand := range valid {
		if !nodeChainCandidateHopsUsable(cand.Hops, snap) {
			if stats != nil {
				stats.candidatesSkipped.Add(1)
			}
			continue
		}
		usable = append(usable, cand)
	}

	now := s.clock.Now()
	staleAfter := 3 * nodeChainProbeInterval(settings)
	tierInterval := domain.NodeChainTierInterval(snap.tierOf(landing))

	currentPathKey := ""
	if p, ok := s.catalog.currentNodeChainPath(chain.ID); ok {
		currentPathKey = p
	} else if chosen, ok := domain.SelectNodeChainCandidate(usable, oldHealth, routes, nodeHealth, landing, domain.NodeChainSelection{}, now, 0); ok {
		currentPathKey = chosen.PathKey
	}
	selection := selectNodeChainProbeSet(usable, oldHealth, currentPathKey, now, tierInterval, staleAfter, nodeChainMaxProbeCandidates)
	if stats != nil {
		stats.candidatesCooldown.Add(int64(selection.skippedCooldown))
		stats.candidatesBudget.Add(int64(selection.skippedBudget))
	}

	if len(usable) == 0 {
		if stats != nil {
			stats.chainsSkippedCandidates.Add(1)
		}
		round.advanced = true
	} else if len(selection.probes) == 0 && selection.skippedCooldown == len(usable) {
		// Every usable candidate is in failure cooldown: zero probes this
		// round. Keep health/stale untouched and let the coordinator push the
		// next due time to min(cooldown expiry, interval).
		round.zeroProbeCooldown = true
		round.earliestCooldown = selection.earliestCooldown
		round.advanced = false
		aggregate := aggregateNodeChainHealth(candidates, oldHealth, routes, nodeHealth, landing, settings.AutoChainToleranceMS, now)
		return aggregate, nil
	} else {
		if stats != nil {
			stats.chainsProbed.Add(1)
		}
		round.advanced = true
	}

	opts := s.probeOptions(settings)
	if chain.ProbeURL != "" {
		opts.LatencyURL = chain.ProbeURL
	}
	// Candidate measurements are end-to-end latency/TTFB only; skip the extra
	// exit-profile request.
	opts.IPURL = ""

	type nodeProbeSample struct {
		cand    domain.ChainCandidate
		outcome ProbeOutcome
		at      time.Time
	}
	samples := make([]nodeProbeSample, 0, len(selection.probes))
	for _, cand := range selection.probes {
		tag := domain.AutoChainTerminalTag(chain.ID, cand.Slot, len(cand.Hops))
		if tag == "" {
			continue
		}
		if stats != nil {
			stats.candidatesProbed.Add(1)
		}
		outcome, perr := s.probeLimited(ctx, priority, ProbeTarget{
			Kind:    ProbeTargetChainCandidate,
			ChainID: chain.ID,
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
			"chain_id": chain.ID,
			"total":    len(samples),
			"failed":   failed,
		})
		aggregate := aggregateNodeChainHealth(candidates, oldHealth, routes, nodeHealth, landing, settings.AutoChainToleranceMS, now)
		return aggregate, nil
	}

	newHealth := make(domain.PathHealthIndex, len(candidates))
	for _, cand := range candidates {
		h, ok := oldHealth[cand.PathKey]
		if !ok {
			continue
		}
		if selection.cooldownPathKeys[cand.PathKey] {
			// Cooldown-skipped candidates keep their Stale flag unchanged so
			// backoff does not trigger a false selection switch.
			newHealth[cand.PathKey] = h
			continue
		}
		newHealth[cand.PathKey] = markNodeCandidateStale(h, now, staleAfter)
	}
	policy := probePolicy(settings)
	probed := make(map[string]bool, len(samples))
	for _, sm := range samples {
		prev := newHealth[sm.cand.PathKey]
		if prev.State == "" {
			prev.State = domain.HealthUnknown
		}
		next := applyChainCandidateProbe(prev, sm.outcome, sm.at, policy)
		if !sm.outcome.OK && next.ConsecutiveFailures > 0 {
			if cd := domain.NodeChainCandidateCooldown(tierInterval, next.ConsecutiveFailures, staleAfter); cd > 0 {
				until := sm.at.Add(cd)
				if next.CooldownUntil == nil || until.Before(*next.CooldownUntil) {
					next.CooldownUntil = &until
				}
			}
		}
		probed[sm.cand.PathKey] = true
		newHealth[sm.cand.PathKey] = next
	}
	healthMap := domain.PathHealthIndex{}
	for _, cand := range candidates {
		next, ok := newHealth[cand.PathKey]
		if !ok {
			continue
		}
		old, hadOld := oldHealth[cand.PathKey]
		if !probed[cand.PathKey] && hadOld && old.Stale == next.Stale {
			continue
		}
		healthMap[cand.PathKey] = next
	}
	if len(healthMap) > 0 {
		// One transaction per chain: the store guards chain existence, node
		// mode, the fixed landing node and active candidate paths, discarding
		// the batch if any guard fails (concurrent delete/mode/landing change).
		if err := s.store.SetChainCandidateHealthBatch(ctx, chain.ID, landing, healthMap); err != nil {
			if !errors.Is(err, domain.ErrNotFound) && !errors.Is(err, domain.ErrConflict) {
				return domain.Health{}, mapStoreErr(err)
			}
		}
	}

	aggregate := aggregateNodeChainHealth(candidates, newHealth, routes, nodeHealth, landing, settings.AutoChainToleranceMS, now)
	if err := s.store.SetChainHealth(ctx, chain.ID, aggregate); err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if s.catalog != nil {
		// Incremental per-chain path-health push + single-chain selection
		// evaluation; the full catalog policy is not rebuilt here.
		_ = s.catalog.PushNodeChainPathHealth(ctx, chain.ID)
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

func markNodeCandidateStale(h domain.ChainCandidateHealth, now time.Time, staleAfter time.Duration) domain.ChainCandidateHealth {
	if h.CheckedAt != nil && staleAfter > 0 && now.Sub(*h.CheckedAt) > staleAfter {
		h.Stale = true
	}
	return h
}

func aggregateNodeChainHealth(candidates []domain.ChainCandidate, healthIdx domain.PathHealthIndex, routes []domain.NodeRoute, nodeHealth domain.HealthIndex, landing domain.NodeKey, toleranceMS int, now time.Time) domain.Health {
	if len(candidates) == 0 {
		return domain.Health{State: domain.HealthUnknown, CheckedAt: &now, Source: "active"}
	}
	chosen, ok := domain.SelectNodeChainCandidate(
		candidates, healthIdx, routes, nodeHealth, landing,
		domain.NodeChainSelection{}, now, toleranceMS,
	)
	if !ok {
		return domain.Health{
			State:     domain.HealthDown,
			CheckedAt: &now,
			LastError: "no usable node-chain candidate",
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

// nodeChainReferences returns chain IDs referenced by an entry (mode=chain's
// chain_id) or by a specify account targeting a chain, matching BuildSpec's
// reference collection.
func (s *ProbeService) nodeChainReferences(ctx context.Context) (map[int64]bool, error) {
	refs := map[int64]bool{}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	for _, e := range entries {
		if e.ChainID != nil && *e.ChainID > 0 {
			refs[*e.ChainID] = true
		}
		accounts, err := s.store.ListAccounts(ctx, e.ID)
		if err != nil {
			return nil, mapStoreErr(err)
		}
		for _, a := range accounts {
			if a.Target != nil && a.Target.Kind == domain.TargetKindChain && a.Target.ChainID != nil && *a.Target.ChainID > 0 {
				refs[*a.Target.ChainID] = true
			}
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
