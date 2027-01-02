package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// relayScanRelayLimit is the number of leading non-self relay-pool members
// measured for one landing during relay optimization. Direct is measured too.
const relayScanRelayLimit = 3

func relayScanRelaysForLanding(landing domain.NodeKey, members []domain.NodeKey) []domain.NodeKey {
	relays := make([]domain.NodeKey, 0, relayScanRelayLimit)
	for _, relay := range members {
		if relay == "" || relay == landing {
			continue
		}
		relays = append(relays, relay)
		if len(relays) == relayScanRelayLimit {
			break
		}
	}
	return relays
}

// relayChainCandidates builds up to three candidate transit chains from the
// pool's leading non-self relays using each pool relay's current best-path
// prefix. A direct member Q yields [Q, L]; a member optimized via R1 yields
// [R1, Q, L] (two relay nodes). Chains exceeding NodeAccessMaxHops fall back
// to the one-hop [Q, L].
func relayChainCandidates(landing domain.NodeKey, members []domain.NodeKey, prefixes map[domain.NodeKey][]domain.NodeKey) []domain.NodeAccessPath {
	relays := relayScanRelaysForLanding(landing, members)
	out := make([]domain.NodeAccessPath, 0, len(relays))
	seen := map[string]bool{}
	for _, q := range relays {
		hops := []domain.NodeKey{q, landing}
		if pref := prefixes[q]; len(pref) > 0 && pref[len(pref)-1] == q {
			candidate := make([]domain.NodeKey, 0, len(pref)+1)
			candidate = append(candidate, pref...)
			candidate = append(candidate, landing)
			if domain.ValidateNodeAccessHops(candidate, landing) == nil && !slices.Contains(candidate[:len(candidate)-1], landing) {
				hops = candidate
			}
		}
		tag := domain.PathTerminalTag(hops)
		if tag == "" || seen[tag] {
			continue
		}
		seen[tag] = true
		out = append(out, domain.NodeAccessPath{
			LandingNodeKey: landing,
			RelayNodeKey:   hops[0],
			Hops:           hops,
			Tag:            tag,
			Active:         true,
		})
	}
	return out
}

type relayMeasurement struct {
	job     relayScanJob
	paths   []domain.NodeAccessPath
	results []ProbeOutcome
}

func relayProbeInput(jobs []relayScanJob, pathSets [][]domain.NodeAccessPath, configs []domain.NodeConfig, settings domain.Settings) (EngineInput, []relayMeasurement) {
	input := EngineInput{Settings: &settings}
	needed := map[domain.NodeKey]bool{}
	rows := make([]relayMeasurement, 0, len(jobs))
	for i, job := range jobs {
		var paths []domain.NodeAccessPath
		if i < len(pathSets) {
			paths = pathSets[i]
		}
		if len(paths) == 0 {
			continue
		}
		for _, p := range paths {
			for _, h := range p.Hops {
				needed[h] = true
			}
		}
		input.Policy.NodeAccessLandings = append(input.Policy.NodeAccessLandings, domain.NodeAccessLanding{LandingNodeKey: job.key, Paths: paths})
		rows = append(rows, relayMeasurement{job: job, paths: paths, results: make([]ProbeOutcome, len(paths))})
	}
	for _, cfg := range configs {
		if needed[cfg.Key] {
			input.Nodes = append(input.Nodes, cfg)
		}
	}
	input.Policy.Nodes = nodeRoutesFromConfigs(input.Nodes)
	return input, rows
}

func (q *relayScanner) measure(ctx context.Context, factory RelayProbeFactory, input EngineInput, rows []relayMeasurement) error {
	prober, closeBatch, err := factory(ctx, input)
	if err != nil {
		return err
	}
	defer closeBatch()
	settings := *input.Settings
	q.probes.applyProbeConcurrency(settings)
	opts := pathProbeOptions(settings)
	type task struct{ row, idx int }
	jobs := make(chan task)
	var wg sync.WaitGroup
	for range max(1, min(settings.ProbeConcurrency, len(rows)*(settings.RelayPoolSize+1))) {
		wg.Go(func() {
			for job := range jobs {
				row := rows[job.row]
				// A non-zero result pre-populated by an earlier phase of this
				// cycle (e.g. direct already measured in Phase 1) is reused.
				if !row.results[job.idx].At.IsZero() {
					continue
				}
				target := ProbeTarget{Kind: ProbeTargetNodeAccessPath, NodeKey: row.job.key, Tag: row.paths[job.idx].Tag}
				if err := q.probes.limiter.Acquire(ctx, probePriorityLow); err != nil {
					return
				}
				out, err := prober.Probe(ctx, target, opts)
				q.probes.limiter.Release()
				if err != nil || (!out.OK && isNodeAccessProbeInfraFailure(out.Error)) {
					continue
				}
				if out.At.IsZero() {
					out.At = q.probes.clock.Now()
				}
				row.results[job.idx] = out
			}
		})
	}
submit:
	for i, row := range rows {
		for j := range row.paths {
			select {
			case <-ctx.Done():
				break submit
			case jobs <- task{i, j}:
			}
		}
	}
	close(jobs)
	wg.Wait()
	return ctx.Err()
}

// winners returns the single fastest successful path (including direct when
// direct is fastest) by measured latency ascending, ties broken by tag. When no
// candidate succeeded it returns an empty slice and keeps the current path.
func (r relayMeasurement) winners() ([]int, error) {
	best := -1
	for i, out := range r.results {
		if out.At.IsZero() {
			return nil, errors.New("incomplete relay measurement")
		}
		if !out.OK || out.LatencyMS <= 0 {
			continue
		}
		if best == -1 || out.LatencyMS < r.results[best].LatencyMS ||
			(out.LatencyMS == r.results[best].LatencyMS && r.paths[i].Tag < r.paths[best].Tag) {
			best = i
		}
	}
	if best < 0 {
		return nil, nil
	}
	return []int{best}, nil
}

// commitRelayMeasurement writes the single fastest measured path of a
// comparison and advances paths_updated_at, without forcing direct inclusion.
func (s *NodeAccessService) commitRelayMeasurement(ctx context.Context, r relayMeasurement, settings domain.Settings) (bool, error) {
	indices, err := r.winners()
	if err != nil {
		return false, err
	}
	if len(indices) == 0 {
		return false, nil
	}
	key := r.job.key
	unlock := lockNodeAccessLanding(key)
	defer unlock()
	l, err := s.store.GetNodeAccessLanding(ctx, key)
	if err != nil {
		return false, err
	}
	var stamp time.Time
	if l.PathsUpdatedAt != nil {
		stamp = *l.PathsUpdatedAt
	}
	if !l.CreatedAt.Equal(r.job.created) || !stamp.Equal(r.job.updated) {
		return false, domain.ErrConflict
	}
	path := r.paths[indices[0]]
	out := r.results[indices[0]]
	checkedAt := out.At
	lat := out.LatencyMS
	if cur, err := s.store.ListNodeAccessPaths(ctx, key); err == nil {
		for _, existing := range cur {
			if existing.Tag == path.Tag && existing.CheckedAt != nil && existing.CheckedAt.After(out.At) {
				latPtr := existing.LatencyMS
				if latPtr != nil {
					lat = *latPtr
				}
				checkedAt = *existing.CheckedAt
			}
		}
	}
	path = pathForHops(key, path.Hops)
	if lat > 0 {
		path.LatencyMS = &lat
	}
	path.CheckedAt = &checkedAt
	l.Paths = []domain.NodeAccessPath{path}
	at := s.clock.Now()
	if _, err := s.store.CommitRelayScan(ctx, l, at); err != nil {
		return false, err
	}
	// Refresh the node's current-best-path latency for pool ranking; only a
	// direct winner clears a direct-level failure streak/disable.
	_, _ = s.store.UpdateNodeHealth(ctx, key, func(h *domain.Health) error {
		lat := out.LatencyMS
		h.LatencyMS = &lat
		t := out.At
		h.CheckedAt = &t
		if len(path.Hops) == 1 {
			h.FailStreak = 0
			h.LastError = ""
			h.DisabledUntil = nil
		}
		return nil
	})
	return true, nil
}

// commitKeepMeasurement refreshes latency_ms/checked_at of the current path
// without changing the active path tag set or paths_updated_at.
func (s *NodeAccessService) commitKeepMeasurement(ctx context.Context, job relayScanJob, path domain.NodeAccessPath, out ProbeOutcome, settings domain.Settings) (bool, error) {
	key := job.key
	if out.At.IsZero() {
		return false, errors.New("incomplete current path measurement")
	}
	unlock := lockNodeAccessLanding(key)
	l, err := s.store.GetNodeAccessLanding(ctx, key)
	if err != nil {
		unlock()
		if errors.Is(err, domain.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if !l.CreatedAt.Equal(job.created) {
		unlock()
		return false, domain.ErrConflict
	}
	cands, err := s.store.ListNodeAccessPaths(ctx, key)
	if err != nil {
		unlock()
		return false, err
	}
	if len(cands) == 0 || cands[0].Tag != path.Tag {
		unlock()
		return false, nil
	}
	_, disableKeys, reselect, werr := commitLandingPathProbe(ctx, s.store, &s.pathFails, key, path, out, out.At, settings)
	unlock()
	if werr != nil {
		return false, werr
	}
	if len(disableKeys) > 0 {
		if s.probes != nil {
			s.probes.handleDisabledNodes(ctx, disableKeys)
		}
	} else if reselect {
		if _, rerr := s.reselectRelayPath(ctx, key); rerr != nil {
			return false, rerr
		}
	}
	return true, nil
}

func poolPrefixesEqual(a, b map[domain.NodeKey][]domain.NodeKey) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !slices.Equal(av, bv) {
			return false
		}
	}
	return true
}

type keepMeasurementRow struct {
	job  relayScanJob
	path domain.NodeAccessPath
	out  ProbeOutcome
}

// runRelayBatch runs one scan cycle batch in two phases:
//  1. Measure every landing's current best path and refresh its latency/check time.
//  2. Landings whose current path failed, reached relay_landing_min_latency_ms
//     or exceeded the strictest port max_latency_ms are compared against direct
//     plus the top 3 non-self pool relay chains; only the single fastest path is
//     written back (advancing paths_updated_at). Keep rounds never change the
//     path tag set or paths_updated_at. Infrastructure failures back off 1m.
func (s *NodeAccessService) runRelayBatch(ctx context.Context, factory RelayProbeFactory, batch []relayScanJob) error {
	q := s.scans
	members, prefixes := q.pool.snapshot()
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return err
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return err
	}

	p1Jobs := make([]relayScanJob, len(batch))
	p1Sets := make([][]domain.NodeAccessPath, len(batch))
	for i, job := range batch {
		cur := job.current
		if len(cur.Hops) == 0 {
			cur = directPath(job.key)
		}
		cur = pathForHops(job.key, cur.Hops)
		cur.Active = true
		p1Jobs[i] = job
		p1Sets[i] = []domain.NodeAccessPath{cur}
	}
	input1, rows1 := relayProbeInput(p1Jobs, p1Sets, configs, settings)
	if err := q.measure(ctx, factory, input1, rows1); err != nil {
		return err
	}

	threshold := int64(settings.RelayLandingMinLatencyMS)
	if threshold <= 0 {
		threshold = int64(domain.DefaultSettings().RelayLandingMinLatencyMS)
	}
	var keepRows []keepMeasurementRow
	var optJobs []relayScanJob
	var optSets [][]domain.NodeAccessPath
	p1OutByKey := make(map[domain.NodeKey]ProbeOutcome, len(rows1))
	p1PathByKey := make(map[domain.NodeKey]domain.NodeAccessPath, len(rows1))
	for _, row := range rows1 {
		if len(row.results) == 0 {
			continue
		}
		out := row.results[0]
		key := row.job.key
		p1OutByKey[key] = out
		p1PathByKey[key] = row.paths[0]
		if out.At.IsZero() {
			continue
		}
		curOK := out.OK && out.LatencyMS > 0
		if len(members) > 0 && (!curOK || out.LatencyMS >= threshold || (row.job.limitMS > 0 && out.LatencyMS > row.job.limitMS)) {
			optJobs = append(optJobs, row.job)
			optSets = append(optSets, append([]domain.NodeAccessPath{directPath(key)}, relayChainCandidates(key, members, prefixes)...))
		} else {
			keepRows = append(keepRows, keepMeasurementRow{job: row.job, path: row.paths[0], out: out})
		}
	}

	var firstErr error
	written := make([]domain.NodeKey, 0, len(batch))
	keepFailed, keepTotal := 0, 0
	for _, r := range rows1 {
		if len(r.results) == 0 || r.results[0].At.IsZero() {
			continue
		}
		keepTotal++
		if !r.results[0].OK {
			keepFailed++
		}
	}
	keepSuspect := domain.ProbeRoundSuspect(keepFailed, keepTotal, settings.ProbeRoundSuspectRatio, domain.DefaultProbeRoundMinSample)
	for _, kr := range keepRows {
		if keepSuspect && !kr.out.OK {
			if firstErr == nil {
				firstErr = errors.New("suspect current-path probe round; preserving unverified paths")
			}
			continue
		}
		ok, err := s.commitKeepMeasurement(ctx, kr.job, kr.path, kr.out, settings)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("%s: %w", kr.job.key, err)
			}
			continue
		}
		if ok {
			written = append(written, kr.job.key)
		}
	}
	for _, row := range rows1 {
		out := row.results[0]
		if out.At.IsZero() {
			if firstErr == nil {
				firstErr = errors.New("current path measurement skipped by infrastructure failure")
			}
		}
	}

	changed := false
	if len(optJobs) > 0 {
		input2, rows2 := relayProbeInput(optJobs, optSets, configs, settings)
		for i := range rows2 {
			key := rows2[i].job.key
			if rows2[i].paths[0].Tag == p1PathByKey[key].Tag {
				rows2[i].results[0] = p1OutByKey[key]
			}
		}
		if err := q.measure(ctx, factory, input2, rows2); err != nil {
			return err
		}
		s.reconcileMu.Lock()
		curMembers, curPrefixes := q.pool.snapshot()
		if !slices.Equal(curMembers, members) || !poolPrefixesEqual(curPrefixes, prefixes) {
			return errors.New("relay pool changed during measurement")
		}
		current, err := s.store.ListNodeConfigs(ctx)
		if err != nil {
			return err
		}
		currentSettings, err := s.store.GetSettings(ctx)
		if err != nil {
			return err
		}
		if currentSettings.Revision != settings.Revision {
			return errors.New("settings changed during relay comparison")
		}
		currentInput, _ := relayProbeInput(optJobs, optSets, current, settings)
		if nodeCatalogFingerprint(currentInput.Nodes) != nodeCatalogFingerprint(input2.Nodes) {
			return errors.New("relay catalog changed during measurement")
		}
		healthNow, err := s.store.GetHealthIndex(ctx)
		if err != nil {
			return err
		}
		now := s.clock.Now()
		usedRelays := map[domain.NodeKey]bool{}
		for _, row := range rows2 {
			for _, p := range row.paths {
				for _, h := range p.Hops[:max(0, len(p.Hops)-1)] {
					usedRelays[h] = true
				}
			}
		}
		for key := range usedRelays {
			if !healthNow.UsableAt(key, now) {
				return errors.New("relay went down during measurement")
			}
		}
		failed, total := 0, 0
		for _, row := range rows2 {
			for _, out := range row.results {
				if !out.At.IsZero() {
					total++
					if !out.OK {
						failed++
					}
				}
			}
		}
		suspect := domain.ProbeRoundSuspect(failed, total, settings.ProbeRoundSuspectRatio, domain.DefaultProbeRoundMinSample)
		for _, row := range rows2 {
			key := row.job.key
			cur1 := p1OutByKey[key]
			anyOK := cur1.OK || slices.ContainsFunc(row.results, func(out ProbeOutcome) bool { return out.OK })
			if suspect && !anyOK {
				if firstErr == nil {
					firstErr = errors.New("suspect relay comparison; preserving unverified paths")
				}
				continue
			}
			// Include Phase 1's current path as a candidate only if it was also
			// measured in Phase 2? winners measures row.results; Phase 1's current
			// path failed or was slow enough to trigger comparison, so compare
			// fresh pool chains + direct only.
			updated, err := s.commitRelayMeasurement(ctx, row, settings)
			if err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("%s: %w", key, err)
				}
				continue
			}
			changed = changed || updated
			written = append(written, key)
		}
		s.reconcileMu.Unlock()
	}
	// A committed path change must reach the published policy even when the
	// batch context was canceled (daemon shutdown or a stopped test worker):
	// skipping the publish would leave the store's path and the engine's
	// outbound tags diverged until the next process start, and every view of
	// the landing would report pending_engine for a tag no generation carries.
	if s.catalog != nil {
		publishCtx := ctx
		if ctx.Err() != nil {
			var cancel context.CancelFunc
			publishCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
		}
		if changed {
			if err := s.catalog.Refresh(publishCtx); err != nil {
				s.publishPending = true
				return err
			}
			s.publishPending = false
		} else if len(written) > 0 {
			// Keep rounds only changed latency_ms on the current path; publish
			// policy (no engine rebuild) plus node health so routing sees it.
			if err := s.catalog.PublishPolicy(publishCtx); err != nil {
				return err
			}
			_ = s.catalog.PushHealth(publishCtx)
		}
	}
	s.logNodeAccess(ctx, "info", "relay comparison finished", map[string]any{"landings": len(rows1), "committed": len(written), "optimized": len(optJobs), "relays": len(members)})
	return firstErr
}
