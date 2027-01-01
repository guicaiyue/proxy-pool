package app

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// RelayProbeFactory builds an isolated, short-lived batch of probe outbounds.
// The caller closes it only after every dial has returned.
type RelayProbeFactory func(context.Context, EngineInput) (Prober, func(), error)

type relayScanJob struct {
	key              domain.NodeKey
	created, updated time.Time
	tier             domain.NodeTier
	initial          bool
	seed             bool
}

type relayScanner struct {
	pool   relayPool
	probes *ProbeService
	wake   chan struct{}

	// Reconcile supplies the latest set, not a growing FIFO of stale work.
	mu         sync.Mutex
	pending    map[domain.NodeKey]relayScanJob
	active     map[domain.NodeKey]time.Time
	retry      map[domain.NodeKey]relayRetry
	batchLimit int
}

type relayRetry struct{ created, until time.Time }

func newRelayScanner(probes *ProbeService) *relayScanner {
	return &relayScanner{probes: probes, wake: make(chan struct{}, 1), retry: make(map[domain.NodeKey]relayRetry), active: make(map[domain.NodeKey]time.Time)}
}

func (s *NodeAccessService) relayMembers() []domain.NodeKey {
	return s.scans.pool.members()
}

// Source additions must not be swallowed by the ten-second discovery throttle.
// Wake still coalesces overlapping notifications, and no HTTP handler waits for I/O.
func (c *CatalogService) wakeAfterSourceApply(result SourceApplyResult) {
	if s := c.nodeAccess; s != nil && len(result.Diff.Added) > 0 {
		s.wakeRelayDiscovery()
		return
	}
	c.wakeNodeAccess()
}

func (s *NodeAccessService) wakeRelayDiscovery() {
	s.maybeMu.Lock()
	s.lastMaybe = time.Time{}
	s.maybeMu.Unlock()
	s.Wake()
}

// Reconcile holds reconcileMu from the snapshot read through pruning, excluding
// scan commits. The landing lock also serializes the write with health probes.
// A repair is not a comparison and must not advance the full-scan clock.
func (s *NodeAccessService) pruneRelayPaths(ctx context.Context, l domain.NodeAccessLanding, paths []domain.NodeAccessPath, members []domain.NodeKey) (bool, error) {
	departed := func(path domain.NodeAccessPath) bool {
		return path.RelayNodeKey != "" && !slices.Contains(members, path.RelayNodeKey)
	}
	direct := slices.ContainsFunc(paths, func(p domain.NodeAccessPath) bool { return p.RelayNodeKey == "" })
	if direct && !slices.ContainsFunc(paths, departed) {
		return false, nil
	}
	keep := slices.DeleteFunc(slices.Clone(paths), departed)
	if !direct {
		keep = append(keep, directPath(l.LandingNodeKey))
	}
	unlock := lockNodeAccessLanding(l.LandingNodeKey)
	defer unlock()
	return s.store.ReplaceNodeAccessPaths(ctx, l.LandingNodeKey, l.Revision, keep, nil)
}

func relayScanDue(n relayScanTarget, h domain.Health, settings domain.Settings, now, last time.Time) bool {
	if now.Sub(last) < time.Duration(settings.RelayScanIntervalS)*time.Second {
		return false
	}
	// Always compare the direct baseline, not the already optimized latency.
	// A working relay must not hide the very landing we want to re-evaluate.
	if h.State == domain.HealthDown {
		return true
	}
	ms := n.directMS
	if ms <= 0 {
		// A stale low direct latency must not suppress this comparison.
		if h.State != domain.HealthHealthy || h.LatencyMS == nil || h.CheckedAt == nil || h.Stale || now.Sub(*h.CheckedAt) > healthSampleTTL {
			return true
		}
		ms = *h.LatencyMS
	}
	return ms <= 0 || ms >= int64(settings.RelayLandingMinLatencyMS) || (n.limitMS > 0 && ms > n.limitMS)
}

func (q *relayScanner) schedule(now time.Time, targets map[domain.NodeKey]relayScanTarget, health domain.HealthIndex, settings domain.Settings) {
	members := q.pool.members()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pending = make(map[domain.NodeKey]relayScanJob)
	// Even if every dial times out, leave ample headroom before the
	// shortest path TTL. A single row is the minimum unit of comparison.
	waves := int(time.Minute / (time.Duration(max(1, settings.ProbeTimeoutMS)) * time.Millisecond))
	q.batchLimit = max(1, min(relayScanBatchSize, waves*settings.ProbeConcurrency/(1+len(members))))
	for key, retry := range q.retry {
		if target, ok := targets[key]; !ok || !now.Before(retry.until) || !target.row.CreatedAt.Equal(retry.created) {
			delete(q.retry, key)
		}
	}
	for key, n := range targets {
		if _, retry := q.retry[key]; retry {
			continue
		}
		l := n.row
		job := relayScanJob{key: key, created: l.CreatedAt, tier: n.tier}
		if l.PathsUpdatedAt != nil {
			job.updated = *l.PathsUpdatedAt
		}
		if started, ok := q.active[key]; ok && started.Equal(job.created) {
			continue
		}
		// The direct-only row stays due even across an empty pool or restart.
		job.initial = job.updated.IsZero()
		if !job.initial && !relayScanDue(n, health[key], settings, now, job.updated) {
			continue
		}
		if len(members) == 0 || (len(members) == 1 && members[0] == key) {
			// Cold start: get real direct samples to seed the pool. Never fill
			// it with unmeasured nodes, nor mark an empty scan as complete.
			if health[key].CheckedAt != nil || !n.outbound {
				continue
			}
			job.seed = true
		}
		q.pending[key] = job
	}
	if len(q.pending) > 0 {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

// Bound temporary outbounds independently of the persistent engine budget.
// Re-check the queue between batches so new nodes can leapfrog a long sweep.
const relayScanBatchSize = 24

func (q *relayScanner) take() []relayScanJob {
	q.mu.Lock()
	defer q.mu.Unlock()
	jobs := make([]relayScanJob, 0, len(q.pending))
	for _, job := range q.pending {
		jobs = append(jobs, job)
	}
	sort.Slice(jobs, func(i, j int) bool {
		a, b := jobs[i], jobs[j]
		if a.seed != b.seed {
			return !a.seed
		}
		if a.initial != b.initial {
			return a.initial
		}
		if !a.updated.Equal(b.updated) {
			return a.updated.Before(b.updated)
		}
		return a.key < b.key
	})
	jobs = jobs[:min(len(jobs), q.batchLimit)]
	for i, job := range jobs {
		if job.seed != jobs[0].seed {
			return jobs[:i]
		}
		q.active[job.key] = job.created
		delete(q.pending, job.key)
	}
	return jobs
}

// Infrastructure failures and suspect seed rounds must not spin. A failed
// batch is eligible again after a short backoff, not after a full scan period.
func (q *relayScanner) finish(batch []relayScanJob, now time.Time, failed bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, job := range batch {
		delete(q.active, job.key)
		if failed {
			q.retry[job.key] = relayRetry{created: job.created, until: now.Add(time.Minute)}
		}
	}
}

// RunRelayScans is owned by the daemon lifetime. Discovery only queues work;
// no budget, catalog or landing lock is held across network measurements.
func (s *NodeAccessService) RunRelayScans(ctx context.Context, factory RelayProbeFactory) {
	q := s.scans
	for {
		select {
		case <-ctx.Done():
			return
		case <-q.wake:
		}
		for ctx.Err() == nil {
			batch := q.take()
			if len(batch) == 0 {
				break
			}
			if batch[0].seed {
				keys := make([]domain.NodeKey, len(batch))
				for i, job := range batch {
					keys[i] = job.key
				}
				result, err := q.probes.Sweep(ctx, keys...)
				q.finish(batch, s.clock.Now(), err != nil || !result.Applied || result.Suspect || result.Total == 0)
				if err != nil {
					s.logNodeAccess(ctx, "warn", "relay seed probe failed", map[string]any{"error": err.Error()})
				}
				if ctx.Err() == nil {
					_, _ = s.Reconcile(ctx)
				}
				continue
			}
			err := s.runRelayBatch(ctx, factory, batch)
			q.finish(batch, s.clock.Now(), err != nil)
			if err != nil && ctx.Err() == nil {
				s.logNodeAccess(ctx, "warn", "relay comparison failed", map[string]any{"landings": len(batch), "error": err.Error()})
			}
		}
	}
}
