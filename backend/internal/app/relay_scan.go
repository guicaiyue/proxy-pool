package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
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

// Winners are ordered by measured end-to-end latency, never the relay's
// first-hop ranking. paths[0] is always direct [L]; best keeps the fastest
// up to NodeAccessCandidateLimit-1 transit entries and inserts direct by latency
// (direct wins ties; failed direct ranks last among materialized paths).
func (r relayMeasurement) winners() ([]int, error) {
	best := make([]int, 0, len(r.paths))
	for i, out := range r.results {
		if out.At.IsZero() {
			return nil, errors.New("incomplete relay measurement")
		}
		if i > 0 && out.OK && out.LatencyMS > 0 {
			best = append(best, i)
		}
	}
	sort.Slice(best, func(i, j int) bool {
		a, b := best[i], best[j]
		if r.results[a].LatencyMS != r.results[b].LatencyMS {
			return r.results[a].LatencyMS < r.results[b].LatencyMS
		}
		return r.paths[a].Tag < r.paths[b].Tag
	})
	best = best[:min(len(best), domain.NodeAccessCandidateLimit-1)]
	direct := r.results[0]
	rank := 1
	for _, i := range best {
		if !direct.OK || direct.LatencyMS <= 0 || r.results[i].LatencyMS < direct.LatencyMS {
			rank++
		}
	}
	r.paths[0].ScanRank = rank
	for pos, i := range best {
		r.paths[i].ScanRank = pos + 1
		if pos+1 >= rank {
			r.paths[i].ScanRank++
		}
	}
	return append([]int{0}, best...), nil
}

func (s *NodeAccessService) commitRelayMeasurement(ctx context.Context, r relayMeasurement, settings domain.Settings, routes []domain.NodeRoute, health domain.HealthIndex) (bool, error) {
	indices, err := r.winners()
	if err != nil {
		return false, err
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
	old, err := s.store.GetNodeAccessPathHealth(ctx, key)
	if err != nil {
		return false, err
	}
	at := s.clock.Now()
	interval := time.Duration(settings.RelayScanIntervalS) * time.Second
	measured := domain.PathHealthIndex{}
	l.Paths = nil
	for _, i := range indices {
		path, out := r.paths[i], r.results[i]
		prev := old[path.Tag]
		if prev.CheckedAt != nil && prev.CheckedAt.After(out.At) {
			// A concurrent live probe is newer. Never rewind its health clock.
			prev.Stale = false
			measured[path.Tag] = prev
		} else {
			measured[path.Tag] = applyNodeAccessCandidateSample(prev, out, out.At, probePolicy(settings), interval, domain.NodeAccessCandidateSampleTTL(domain.NodeTierNormal), domain.RelayScanSource)
		}
		path.LandingNodeKey = key
		path.Active = true
		l.Paths = append(l.Paths, path)
	}
	direct := r.results[0]
	nodeHealth := health
	if !direct.At.IsZero() {
		next := domain.ApplyProbe(health[key], domain.ProbeResult{
			OK:        direct.OK,
			LatencyMS: direct.LatencyMS,
			Error:     direct.Error,
			At:        direct.At,
			Source:    domain.RelayScanSource,
		}, scanNodeProbePolicy(settings))
		nodeHealth = make(domain.HealthIndex, len(health)+1)
		for k, v := range health {
			nodeHealth[k] = v
		}
		nodeHealth[key] = next
	}
	aggregate := aggregateNodeAccessHealth(key, l.Paths, measured, routes, nodeHealth, at, 0)
	aggregate.CheckedAt = &at
	aggregate.Stale = false
	if _, err := s.store.CommitRelayScan(ctx, l, measured, aggregate, at); err != nil {
		return false, err
	}
	if !direct.At.IsZero() {
		if _, err := s.store.UpdateNodeHealth(ctx, key, func(h *domain.Health) error {
			*h = nodeHealth[key]
			return nil
		}); err != nil {
			return false, err
		}
	}
	return true, nil
}

// commitKeepMeasurement records one cycle's current-best-path test without
// changing materialized paths, scan_rank or paths_updated_at (so runtime sticky
// selection is not reset). Landing aggregate health CheckedAt advances to mark
// the cycle as done. Direct tests also refresh node direct health.
func (s *NodeAccessService) commitKeepMeasurement(ctx context.Context, job relayScanJob, path domain.NodeAccessPath, out ProbeOutcome, settings domain.Settings, routes []domain.NodeRoute, health domain.HealthIndex) (bool, error) {
	key := job.key
	if out.At.IsZero() {
		return false, errors.New("incomplete current path measurement")
	}
	unlock := lockNodeAccessLanding(key)
	defer unlock()
	l, err := s.store.GetNodeAccessLanding(ctx, key)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if !l.CreatedAt.Equal(job.created) {
		return false, domain.ErrConflict
	}
	cands, err := s.store.ListNodeAccessPaths(ctx, key)
	if err != nil {
		return false, err
	}
	old, err := s.store.GetNodeAccessPathHealth(ctx, key)
	if err != nil {
		return false, err
	}
	prev := old[path.Tag]
	next := prev
	if prev.CheckedAt == nil || !prev.CheckedAt.After(out.At) {
		next = applyNodeAccessCandidateSample(prev, out, out.At, probePolicy(settings), time.Duration(settings.RelayScanIntervalS)*time.Second, domain.NodeAccessCandidateSampleTTL(domain.NodeTierNormal), domain.RelayScanSource)
	}
	next.Stale = false
	if err := s.store.SetNodeAccessPathHealthBatch(ctx, key, domain.PathHealthIndex{path.Tag: next}); err != nil {
		return false, err
	}
	measured := domain.PathHealthIndex{path.Tag: next}
	now := s.clock.Now()
	aggregate := aggregateNodeAccessHealth(key, cands, measured, routes, health, now, 0)
	aggregate.CheckedAt = &now
	aggregate.Stale = false
	if err := s.store.SetNodeAccessLandingHealth(ctx, key, aggregate); err != nil {
		return false, err
	}
	if len(path.Hops) == 1 {
		nh := domain.ApplyProbe(health[key], domain.ProbeResult{
			OK: out.OK, LatencyMS: out.LatencyMS, Error: out.Error, At: out.At, Source: domain.RelayScanSource,
		}, scanNodeProbePolicy(settings))
		if _, err := s.store.UpdateNodeHealth(ctx, key, func(h *domain.Health) error {
			*h = nh
			return nil
		}); err != nil {
			return false, err
		}
	}
	return true, nil
}

func scanNodeProbePolicy(settings domain.Settings) domain.ProbePolicy {
	p := probePolicy(settings)
	p.DownAfter = 1
	return p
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

// runRelayBatch runs one scan-only cycle batch in two phases:
//  1. Measure every landing's last current best path (direct or its transit chain).
//  2. Only landings NOT in the relay pool whose current path failed or exceeded
//     relay_landing_min_latency_ms are compared against direct plus the top 3
//     pool relay chains (including two-relay chains via a member's prefix).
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
	routes := nodeRoutesFromConfigs(configs)
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return err
	}

	// Phase 1: current best path for every job.
	p1Jobs := make([]relayScanJob, len(batch))
	p1Sets := make([][]domain.NodeAccessPath, len(batch))
	for i, job := range batch {
		cur := job.current
		if len(cur.Hops) == 0 {
			cur = directPath(job.key)
		}
		cur.LandingNodeKey = job.key
		cur.RelayNodeKey = ""
		if len(cur.Hops) > 1 {
			cur.RelayNodeKey = cur.Hops[0]
		}
		cur.Tag = domain.PathTerminalTag(cur.Hops)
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
			// Infrastructure failure: never commit a fake failure or optimize
			// on missing evidence; report error so the batch backs off and retries.
			continue
		}
		poolMember := slices.Contains(members, key)
		curOK := out.OK && out.LatencyMS > 0
		// Never run relay optimization against an empty pool (cold-start seed
		// rounds only record current-path samples so the pool can form first).
		if !poolMember && len(members) > 0 && (!curOK || out.LatencyMS >= threshold || (row.job.limitMS > 0 && out.LatencyMS > row.job.limitMS)) {
			optJobs = append(optJobs, row.job)
			optSets = append(optSets, append([]domain.NodeAccessPath{directPath(key)}, relayChainCandidates(key, members, prefixes)...))
		} else {
			keepRows = append(keepRows, keepMeasurementRow{job: row.job, path: row.paths[0], out: out})
		}
	}

	var firstErr error
	written := make([]domain.NodeKey, 0, len(batch))
	// Commit keep-only rows first: they do not depend on relay pool membership.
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
		ok, err := s.commitKeepMeasurement(ctx, kr.job, kr.path, kr.out, settings, routes, health)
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

	if len(optJobs) > 0 {
		input2, rows2 := relayProbeInput(optJobs, optSets, configs, settings)
		for i := range rows2 {
			key := rows2[i].job.key
			// Reuse Phase 1's fresh direct measurement when current path was
			// already direct; avoids dialing the same direct route twice.
			if rows2[i].paths[0].Tag == p1PathByKey[key].Tag {
				rows2[i].results[0] = p1OutByKey[key]
			}
		}
		if err := q.measure(ctx, factory, input2, rows2); err != nil {
			return err
		}
		// Serialize commits with discovery and verify pool/settings/catalog did
		// not change while relay candidates were being measured.
		s.reconcileMu.Lock()
		defer s.reconcileMu.Unlock()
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
		usedRelays := map[domain.NodeKey]bool{}
		for _, row := range rows2 {
			for _, p := range row.paths {
				for _, h := range p.Hops[:max(0, len(p.Hops)-1)] {
					usedRelays[h] = true
				}
			}
		}
		for key := range usedRelays {
			if !healthNow.Usable(key) {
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
		changed := false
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
			merged := row
			// Merge Phase 1's current transit measurement so a slower pool
			// scan can never displace a faster known current path, and winners
			// still materializes the fastest ≤3 transit chains.
			curPath := p1PathByKey[key]
			if len(curPath.Hops) > 1 && !slices.ContainsFunc(row.paths, func(p domain.NodeAccessPath) bool { return p.Tag == curPath.Tag }) {
				merged.paths = append(append([]domain.NodeAccessPath(nil), row.paths...), curPath)
				merged.results = append(append([]ProbeOutcome(nil), row.results...), cur1)
			}
			updated, err := s.commitRelayMeasurement(ctx, merged, settings, input2.Policy.Nodes, healthNow)
			if err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("%s: %w", key, err)
				}
				continue
			}
			changed = changed || updated
			written = append(written, key)
		}
		if changed {
			if err := s.catalog.Refresh(ctx); err != nil {
				s.publishPending = true
				return err
			}
			s.publishPending = false
		}
	}
	if len(written) > 0 {
		if err := s.catalog.PushNodeAccessPathHealthBatch(ctx, written); err != nil {
			return err
		}
	}
	s.logNodeAccess(ctx, "info", "relay comparison finished", map[string]any{"landings": len(rows1), "committed": len(written), "optimized": len(optJobs), "relays": len(members)})
	return firstErr
}
