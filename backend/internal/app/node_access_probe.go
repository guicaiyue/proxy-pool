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
	landings         []domain.NodeAccessLanding
	quality          domain.QualityIndex
	checkedByLanding map[domain.NodeKey]*time.Time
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

// loadNodeAccessProbeLight loads landings, tiers and current path check times.
func (s *ProbeService) loadNodeAccessProbeLight(ctx context.Context) (*nodeAccessProbeLight, error) {
	landings, err := s.store.ListNodeAccessLandings(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	quality, err := s.loadNodeAccessProbeQuality(ctx)
	if err != nil {
		return nil, err
	}
	paths, err := s.store.ListAllNodeAccessPaths(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	checked := make(map[domain.NodeKey]*time.Time, len(paths))
	for key, list := range paths {
		if len(list) > 0 {
			checked[key] = list[0].CheckedAt
		}
	}
	return &nodeAccessProbeLight{landings: landings, quality: quality, checkedByLanding: checked}, nil
}

func (s *ProbeService) loadNodeAccessProbeQuality(ctx context.Context) (domain.QualityIndex, error) {
	states, err := s.store.ListNodeQualityStates(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return domain.NewQualityIndex(states), nil
}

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

func (s *ProbeService) loadNodeAccessProbeSnapshot(ctx context.Context) (*nodeAccessProbeSnapshot, error) {
	quality, err := s.loadNodeAccessProbeQuality(ctx)
	if err != nil {
		return nil, err
	}
	return s.loadNodeAccessProbeSnapshotFrom(ctx, quality)
}

type nodeAccessProbeRoundStats struct {
	landingsProbed            atomic.Int64
	landingsSkippedLanding    atomic.Int64
	landingsSkippedCandidates atomic.Int64
	landingsSkippedInflight   atomic.Int64
	landingsSkippedNotDue     atomic.Int64
	candidatesProbed          atomic.Int64
}

type nodeAccessProbeRoundOutcome struct {
	advanced    bool
	retryAt     time.Time
	samples     int
	wrote       bool
	reselect    bool
	disableKeys []domain.NodeKey
}

func nodeAccessLandingProbeable(landing domain.NodeKey, configByKey map[domain.NodeKey]domain.NodeConfig) bool {
	cfg, ok := configByKey[landing]
	return ok && !cfg.Disabled && strings.TrimSpace(string(landing)) != ""
}

func nodeAccessProbeOldestFirst(a, b domain.NodeAccessLanding, checked map[domain.NodeKey]*time.Time) bool {
	at := time.Time{}
	if t := checked[a.LandingNodeKey]; t != nil {
		at = *t
	}
	bt := time.Time{}
	if t := checked[b.LandingNodeKey]; t != nil {
		bt = *t
	}
	if !at.Equal(bt) {
		return at.Before(bt)
	}
	return a.LandingNodeKey < b.LandingNodeKey
}

// ProbeNodeAccessForTier verifies the current path of enabled landings whose
// scheduling tier and deterministic slot are due. Each landing holds at most
// one active path, so a round probes at most that single path.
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
		checked := light.checkedByLanding[l.LandingNodeKey]
		if checked != nil && !s.nodeFlights.due(l.LandingNodeKey, checked, interval, tick, now) {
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

	work := dueCandidates[:0]
	for _, l := range dueCandidates {
		if !nodeAccessLandingProbeable(l.LandingNodeKey, snap.configByKey) {
			stats.landingsSkippedLanding.Add(1)
			continue
		}
		work = append(work, l)
	}
	if len(work) == 0 {
		logRound(len(dueCandidates))
		return nil
	}
	if len(work) > nodeAccessMaxDuePerTick {
		sort.SliceStable(work, func(i, j int) bool {
			return nodeAccessProbeOldestFirst(work[i], work[j], light.checkedByLanding)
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
				if _, _, perr := s.probeNodeAccessLandingShared(ctx, l, nil, nodeAccessProbeTier, snap, priority, stats); perr != nil {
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
	if stats.landingsProbed.Load() > 0 && s.catalog != nil && ctx.Err() == nil {
		_ = s.catalog.Refresh(ctx)
	}
	logRound(len(work))
	return nil
}

// ProbeNodeAccessLanding verifies the current published path of a landing.
func (s *ProbeService) ProbeNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.Health, NodeAccessProbeOutcome, error) {
	l, err := s.store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			s.nodeFlights.forget(landing)
		}
		return domain.Health{}, NodeAccessProbeOutcome{}, mapStoreErr(err)
	}
	return s.probeNodeAccessLandingShared(ctx, l, nil, nodeAccessProbeManual, nil, probePriorityHigh, nil)
}

func isNodeAccessContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (s *ProbeService) probeNodeAccessLandingShared(ctx context.Context, l domain.NodeAccessLanding, lastChecked *time.Time, mode nodeAccessProbeMode, snap *nodeAccessProbeSnapshot, priority probePriority, stats *nodeAccessProbeRoundStats) (domain.Health, NodeAccessProbeOutcome, error) {
	if s.prober == nil {
		return domain.Health{}, NodeAccessProbeOutcome{}, InternalError("prober is not configured", nil)
	}
	landing := l.LandingNodeKey
	if lastChecked == nil {
		if paths, err := s.store.ListNodeAccessPaths(ctx, landing); err == nil && len(paths) > 0 {
			lastChecked = paths[0].CheckedAt
		}
	}
	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return domain.Health{}, NodeAccessProbeOutcome{}, err
		}
		now := s.clock.Now()
		var tier domain.NodeTier
		if snap != nil {
			tier = snap.quality.Tier(landing)
		}
		interval, tick := domain.NodeAccessTierInterval(tier), domain.NodeAccessTierTick(tier)
		forceDue := mode == nodeAccessProbeTier && lastChecked == nil
		st := s.nodeFlights.start(landing, mode, now, interval, tick, lastChecked, forceDue)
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
			return st.reuse.health, NodeAccessProbeOutcome{Reused: true, Sampled: true}, nil
		case !st.leader:
			select {
			case <-ctx.Done():
				return domain.Health{}, NodeAccessProbeOutcome{}, ctx.Err()
			case <-st.call.done:
				if st.call.mode == nodeAccessProbeTier {
					continue
				}
				if ctx.Err() == nil && isNodeAccessContextError(st.call.err) && attempt == 0 {
					attempt++
					continue
				}
				return st.call.health, NodeAccessProbeOutcome{Reused: true, Sampled: st.call.sampled}, st.call.err
			}
		default:
			preloaded := snap
			if mode == nodeAccessProbeManual || preloaded == nil {
				loaded, err := s.loadNodeAccessProbeSnapshot(ctx)
				if err != nil {
					s.nodeFlights.complete(landing, st.call, domain.Health{}, err, s.clock.Now(), false, false, nil)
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

	health, err = func() (domain.Health, error) {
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

		return s.probeNodeAccessLandingLocked(ctx, fresh, &localSnap, priority, stats, round)
	}()

	// Run side effects after releasing the landing lock so reselect / catalog
	// refresh never re-enter this landing's lock. handleDisabledNodes also
	// reselects relays for landings using a disabled relay and refreshes catalog.
	if ctx.Err() == nil {
		if len(round.disableKeys) > 0 {
			s.handleDisabledNodes(ctx, round.disableKeys)
			round.wrote = false
		} else {
			if round.reselect && s.nodeAccess != nil {
				if changed, rerr := s.nodeAccess.reselectRelayPath(ctx, landing); rerr == nil && changed {
					round.wrote = true
				}
			}
			if mode == nodeAccessProbeManual && round.wrote && s.catalog != nil {
				// Publish the refreshed policy/health without rebuilding the engine:
				// a manual path probe only changes latency/checked_at on the current
				// path, and a full Refresh would invalidate this manual result's own
				// reuse window (forgetAll) right after it was measured.
				_ = s.catalog.PublishPolicy(ctx)
			}
		}
	}
	return health, err
}

func nodeAccessPathHopsUsable(hops []domain.NodeKey, now time.Time, snap *nodeAccessProbeSnapshot) bool {
	if len(hops) == 0 {
		return false
	}
	for _, key := range hops {
		cfg, ok := snap.configByKey[key]
		if !ok || cfg.Disabled || !snap.health.UsableAt(key, now) {
			return false
		}
	}
	return true
}

// probeNodeAccessLandingLocked probes the single active current path of one
// landing. It persists path latency/checked_at and node target_health outcome,
// leaving relay reselection, recovery goroutine startup and catalog refresh to
// the caller after the landing lock is released.
func (s *ProbeService) probeNodeAccessLandingLocked(ctx context.Context, l domain.NodeAccessLanding, snap *nodeAccessProbeSnapshot, priority probePriority, stats *nodeAccessProbeRoundStats, round *nodeAccessProbeRoundOutcome) (domain.Health, error) {
	settings := snap.settings
	landing := l.LandingNodeKey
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
	if s.catalog != nil && s.catalog.relayCapped(landing) {
		if direct, ok := findUsableNodeAccessPath(candidates, directPath(landing).Tag); ok {
			candidates = []domain.NodeAccessPath{direct}
		} else {
			candidates = nil
		}
	}
	curHealth := snap.health[landing]
	if len(candidates) == 0 {
		if stats != nil {
			stats.landingsSkippedCandidates.Add(1)
		}
		round.advanced = true
		return curHealth, nil
	}
	path := candidates[0]
	now := s.clock.Now()
	if domain.ValidateNodeAccessPath(landing, path.RelayNodeKey, path.Tag, path.Hops) != nil ||
		!nodeAccessPathHopsUsable(path.Hops, now, snap) {
		if stats != nil {
			stats.landingsSkippedCandidates.Add(1)
		}
		// Current path has an unavailable hop (e.g. transit relay disabled):
		// reselect a replacement relay for this landing.
		round.reselect = true
		round.advanced = true
		return curHealth, nil
	}

	opts := pathProbeOptions(settings)
	probe := func(c domain.NodeAccessPath) (bool, bool) {
		if ctx.Err() != nil {
			return false, false
		}
		if stats != nil {
			stats.candidatesProbed.Add(1)
		}
		outcome, err := s.probeLimited(ctx, priority, ProbeTarget{
			Kind: ProbeTargetNodeAccessPath, NodeKey: landing, Tag: c.Tag,
		}, opts)
		if err != nil || (!outcome.OK && isNodeAccessProbeInfraFailure(outcome.Error)) {
			return false, false
		}
		if outcome.At.IsZero() {
			outcome.At = s.clock.Now()
		}
		next, disableKeys, reselect, werr := commitLandingPathProbe(ctx, s.store, &s.pathFails, landing, c, outcome, outcome.At, settings)
		if werr != nil {
			return false, false
		}
		curHealth = next
		round.samples++
		round.wrote = true
		round.disableKeys = append(round.disableKeys, disableKeys...)
		round.reselect = round.reselect || reselect
		return outcome.OK, true
	}
	_, attempts := nodeAccessKeepalive(path, probe)
	round.advanced = attempts > 0
	if attempts > 0 && stats != nil {
		stats.landingsProbed.Add(1)
	}
	return curHealth, nil
}

// pathFailCounter tracks consecutive end-to-end failures per (landing, path tag)
// separately from node target_health.fail_streak (which belongs to node probes
// and direct [L] failures). Zero value is ready to use.
type pathFailCounter struct {
	mu sync.Mutex
	m  map[string]int
}

func (c *pathFailCounter) hit(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = make(map[string]int)
	}
	c.m[key]++
	return c.m[key]
}

func (c *pathFailCounter) reset(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m != nil {
		delete(c.m, key)
	}
}

// commitLandingPathProbe writes one measured outcome to the landing's active
// path row (latency_ms/checked_at) and updates node target_health:
//   - direct [L]: success refreshes latency/fail_streak=0/disabled_until=nil;
//     failure increments landing fail_streak and from the 2nd consecutive
//     failure disables the landing (disabled_until) for handleDisabledNodes.
//   - transit [R, ...]: failure never increments the landing's fail_streak.
//     It counts consecutive failures of this path via counter; from the 2nd
//     consecutive failure it disables the chain-head relay Hops[0] (FailStreak++,
//     DisabledUntil = at + ladder[...]) so recovery probes Hops[0] and the
//     landing switches to another relay (returned in disableKeys/reselect).
func commitLandingPathProbe(ctx context.Context, store Store, counter *pathFailCounter, landing domain.NodeKey, path domain.NodeAccessPath, out ProbeOutcome, at time.Time, settings domain.Settings) (domain.Health, []domain.NodeKey, bool, error) {
	lat := path.LatencyMS
	if out.OK {
		v := out.LatencyMS
		lat = &v
	}
	updated, err := store.SetNodeAccessPathSample(ctx, landing, path.Tag, lat, at)
	if err != nil {
		return domain.Health{}, nil, false, err
	}
	node, err := store.GetNode(ctx, landing)
	if err != nil {
		return domain.Health{}, nil, false, err
	}
	if !updated {
		return node.Health, nil, false, nil
	}
	direct := len(path.Hops) == 1
	pathKey := string(landing) + "|" + path.Tag
	checked := at

	if out.OK {
		if counter != nil {
			counter.reset(pathKey)
		}
		next := node.Health
		v := out.LatencyMS
		next.LatencyMS = &v
		next.CheckedAt = &checked
		if direct {
			next.FailStreak = 0
			next.LastError = ""
			next.DisabledUntil = nil
		}
		stored, uerr := store.UpdateNodeHealth(ctx, landing, func(h *domain.Health) error {
			*h = next
			return nil
		})
		return stored, nil, false, uerr
	}

	// Infrastructure failures never count as candidate/node failures.
	if isNodeAccessProbeInfraFailure(out.Error) {
		return node.Health, nil, false, nil
	}
	if direct {
		next := node.Health
		next.FailStreak++
		next.LastError = out.Error
		next.CheckedAt = &checked
		var disableKeys []domain.NodeKey
		if next.FailStreak >= 2 {
			until := at.Add(domain.ProbeLadderDelay(next.FailStreak, settings.NodeProbeLadderS))
			next.DisabledUntil = &until
			disableKeys = append(disableKeys, landing)
		}
		stored, uerr := store.UpdateNodeHealth(ctx, landing, func(h *domain.Health) error {
			*h = next
			return nil
		})
		return stored, disableKeys, false, uerr
	}

	// Transit path failure: landing's own direct health fail_streak is untouched.
	cnt := 1
	if counter != nil {
		cnt = counter.hit(pathKey)
	}
	stored, uerr := store.UpdateNodeHealth(ctx, landing, func(h *domain.Health) error {
		h.CheckedAt = &checked
		return nil
	})
	if uerr != nil {
		return domain.Health{}, nil, false, uerr
	}
	if cnt < 2 || len(path.Hops) < 2 {
		return stored, nil, false, nil
	}
	if counter != nil {
		counter.reset(pathKey)
	}
	// Disable the chain-head relay so it enters ladder recovery and is excluded
	// from immediate relay reselection.
	relayKey := path.Hops[0]
	_, rerr := store.UpdateNodeHealth(ctx, relayKey, func(h *domain.Health) error {
		h.FailStreak++
		h.LastError = out.Error
		h.CheckedAt = &checked
		streak := h.FailStreak
		if streak < 2 {
			streak = 2
		}
		until := at.Add(domain.ProbeLadderDelay(streak, settings.NodeProbeLadderS))
		h.DisabledUntil = &until
		return nil
	})
	if rerr != nil {
		return domain.Health{}, nil, false, rerr
	}
	return stored, []domain.NodeKey{relayKey}, true, nil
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
