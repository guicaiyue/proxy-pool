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

// relayScanRelayLimit is the number of leading relay-pool members measured by
// one 4h scan. The direct path is always measured in addition to these.
const relayScanRelayLimit = 3

func relayScanMembers(members []domain.NodeKey) []domain.NodeKey {
	if len(members) > relayScanRelayLimit {
		return members[:relayScanRelayLimit]
	}
	return members
}

// A measured row contains one direct sample followed by every eligible relay
// except the landing itself. The temporary paths never enter the policy.
type relayMeasurement struct {
	job     relayScanJob
	paths   []domain.NodeAccessPath
	results []ProbeOutcome
}

func relayProbeInput(batch []relayScanJob, members []domain.NodeKey, configs []domain.NodeConfig, settings domain.Settings) (EngineInput, []relayMeasurement) {
	input := EngineInput{Settings: &settings}
	needed := keySet(members)
	rows := make([]relayMeasurement, 0, len(batch))
	for _, job := range batch {
		paths := relayPaths(job.key, members)
		if len(paths) < 1 {
			continue
		}
		needed[job.key] = true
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
// first-hop ranking. Only a real measurement can replace an existing path.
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
	// Direct always stays materialized, even when it failed. Its storage
	// position is not its routing priority. Prefer direct on equal latency.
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
	ttl := domain.NodeAccessSampleTTLForScanInterval(interval)
	measured := domain.PathHealthIndex{}
	l.Paths = nil
	for _, i := range indices {
		path, out := r.paths[i], r.results[i]
		prev := old[path.Tag]
		if at.Sub(out.At) > ttl {
			return false, errors.New("relay scan sample expired before publication")
		}
		if prev.CheckedAt != nil && prev.CheckedAt.After(out.At) {
			// A concurrent live probe is newer. Never rewind its health clock.
			measured[path.Tag] = prev
		} else {
			measured[path.Tag] = applyNodeAccessCandidateSample(prev, out, out.At, probePolicy(settings), interval, ttl, domain.RelayScanSource)
		}
		l.Paths = append(l.Paths, path)
	}
	// Fold the direct [L] result into node health before deriving the landing
	// aggregate, so a recovered direct path is not masked by a stale down node.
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
	aggregate := aggregateNodeAccessHealth(key, l.Paths, measured, routes, nodeHealth, at, ttl)
	if _, err := s.store.CommitRelayScan(ctx, l, measured, aggregate, at); err != nil {
		return false, err
	}
	// The direct [L] row is also the node-level direct measurement. Refresh node
	// health in the same full-pool comparison so the relay pool and the direct
	// path bootstrap use the same 4h evidence.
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

// scanNodeProbePolicy is the node-health state machine for the scan-only
// cadence: one failed 4h direct measurement is a confirmed down, because there
// is no faster retry signal to wait for.
func scanNodeProbePolicy(settings domain.Settings) domain.ProbePolicy {
	p := probePolicy(settings)
	p.DownAfter = 1
	return p
}

// Only the publication step serializes with discovery. Hold the landing lock
// for the final re-read and atomic write, never for building or probing.
func (s *NodeAccessService) runRelayBatch(ctx context.Context, factory RelayProbeFactory, batch []relayScanJob) error {
	q := s.scans
	members := s.relayMembers()
	scanMembers := relayScanMembers(members)
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return err
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return err
	}
	input, rows := relayProbeInput(batch, scanMembers, configs, settings)
	if len(rows) == 0 {
		return nil
	}
	if err := q.measure(ctx, factory, input, rows); err != nil {
		return err
	}
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()
	if !slices.Equal(s.relayMembers(), members) {
		return errors.New("relay membership changed during measurement")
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
	currentInput, _ := relayProbeInput(batch, scanMembers, current, settings)
	if nodeCatalogFingerprint(currentInput.Nodes) != nodeCatalogFingerprint(input.Nodes) {
		return errors.New("relay catalog changed during measurement")
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return err
	}
	for _, key := range scanMembers {
		if !health.Usable(key) {
			return errors.New("relay went down during measurement")
		}
	}
	// A batch-wide heartbeat outage must not evict every known-good path.
	failed, total := 0, 0
	for _, row := range rows {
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
	written := make([]domain.NodeKey, 0, len(rows))
	var firstErr error
	for _, row := range rows {
		// A slow/unreachable landing can legitimately have a single working
		// relay. Do not discard that evidence due to neighboring failures.
		if suspect && !slices.ContainsFunc(row.results, func(out ProbeOutcome) bool { return out.OK }) {
			firstErr = errors.New("suspect relay comparison; preserving unverified paths")
			continue
		}
		updated, err := s.commitRelayMeasurement(ctx, row, settings, input.Policy.Nodes, health)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("%s: %w", row.job.key, err)
			}
			continue
		}
		changed = changed || updated
		written = append(written, row.job.key)
	}
	if changed {
		if err := s.catalog.Refresh(ctx); err != nil {
			s.publishPending = true
			return err
		}
		s.publishPending = false
	}
	if len(written) > 0 {
		if err := s.catalog.PushNodeAccessPathHealthBatch(ctx, written); err != nil {
			return err
		}
	}
	s.logNodeAccess(ctx, "info", "relay comparison finished", map[string]any{"landings": len(rows), "committed": len(written), "relays": len(scanMembers), "paths_changed": changed})
	return firstErr
}
