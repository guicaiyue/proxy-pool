package app

import (
	"context"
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
	// lastCycle is the landing aggregate health CheckedAt of the last completed
	// cycle test (used for due scheduling and fairness, never for CAS).
	lastCycle time.Time
	// current is the materialized best path measured first each cycle.
	current domain.NodeAccessPath
	limitMS int64
	initial bool
	// seed marks cold-start batches queued while the relay pool is empty.
	seed bool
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
	cycled     map[domain.NodeKey]bool
	poolSet    map[domain.NodeKey]bool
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

// pruneRelayPaths replaces a current path whose nodes are missing or disabled
// with direct [L] (without advancing paths_updated_at or cycle clock). A
// landing that has no active path gets direct [L] published locally in paths.
func (s *NodeAccessService) pruneRelayPaths(ctx context.Context, l domain.NodeAccessLanding, paths []domain.NodeAccessPath, validNodes map[domain.NodeKey]bool) (bool, error) {
	broken := false
	var keep *domain.NodeAccessPath
	for i := range paths {
		if !paths[i].Active {
			continue
		}
		p := paths[i]
		if len(p.Hops) == 0 || domain.ValidateNodeAccessPath(l.LandingNodeKey, p.RelayNodeKey, p.Tag, p.Hops) != nil {
			broken = true
			break
		}
		for _, hop := range p.Hops {
			if !validNodes[hop] {
				broken = true
				break
			}
		}
		if !broken {
			keep = &p
		}
		break
	}
	if keep != nil && !broken {
		return false, nil
	}
	direct := directPath(l.LandingNodeKey)
	unlock := lockNodeAccessLanding(l.LandingNodeKey)
	defer unlock()
	return s.store.ReplaceNodeAccessPaths(ctx, l.LandingNodeKey, l.Revision, []domain.NodeAccessPath{direct}, nil)
}

func relayScanDue(settings domain.Settings, now, last time.Time) bool {
	return now.Sub(last) >= time.Duration(settings.RelayScanIntervalS)*time.Second
}

func (q *relayScanner) schedule(now time.Time, targets map[domain.NodeKey]relayScanTarget, settings domain.Settings) {
	members := q.pool.members()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pending = make(map[domain.NodeKey]relayScanJob)
	waves := int(time.Minute / (time.Duration(max(1, settings.ProbeTimeoutMS)) * time.Millisecond))
	q.batchLimit = max(1, min(relayScanBatchSize, waves*settings.ProbeConcurrency/(1+len(members))))
	for key, retry := range q.retry {
		if target, ok := targets[key]; !ok || !now.Before(retry.until) || !target.row.CreatedAt.Equal(retry.created) {
			delete(q.retry, key)
		}
	}
	// Landings that just left the relay pool must get a fresh non-seed pass
	// (while in the pool their keep-only round legitimately set cycled).
	curPool := make(map[domain.NodeKey]bool, len(members))
	for _, m := range members {
		curPool[m] = true
	}
	if q.cycled != nil {
		for k := range q.poolSet {
			if !curPool[k] {
				delete(q.cycled, k)
			}
		}
	}
	q.poolSet = curPool
	for key, n := range targets {
		if _, retry := q.retry[key]; retry {
			continue
		}
		l := n.row
		job := relayScanJob{key: key, created: l.CreatedAt, current: n.current, limitMS: n.limitMS}
		if l.PathsUpdatedAt != nil {
			job.updated = *l.PathsUpdatedAt
		}
		if n.current.CheckedAt != nil {
			job.lastCycle = *n.current.CheckedAt
		}
		// A landing is "initial" until it has completed a real path-set commit
		// or one non-seed cycle in this process. Pool membership no longer
		// exempts a landing from comparison, so a keep-only round is just its
		// completed cycle.
		if q.cycled == nil {
			q.cycled = map[domain.NodeKey]bool{}
		}
		if l.PathsUpdatedAt == nil && !q.cycled[key] {
			job.initial = true
		}
		if started, ok := q.active[key]; ok && started.Equal(job.created) {
			continue
		}
		if !job.initial && !relayScanDue(settings, now, job.lastCycle) {
			continue
		}
		// Empty pool: run seed current-path tests to form the pool, but back
		// off at least 1m between seed-only tests of the same landing so an
		// empty pool never causes a probe spin loop.
		if len(members) == 0 {
			if n.current.CheckedAt != nil && now.Sub(*n.current.CheckedAt) < time.Minute {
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
		if !a.lastCycle.Equal(b.lastCycle) {
			return a.lastCycle.Before(b.lastCycle)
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

// Infrastructure failures and suspect rounds must not spin. A failed batch
// is eligible again after a short backoff, not after a full scan period.
func (q *relayScanner) finish(batch []relayScanJob, now time.Time, failed bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.cycled == nil {
		q.cycled = map[domain.NodeKey]bool{}
	}
	for _, job := range batch {
		delete(q.active, job.key)
		if failed {
			q.retry[job.key] = relayRetry{created: job.created, until: now.Add(time.Minute)}
		} else if !job.seed {
			q.cycled[job.key] = true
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
			err := s.runRelayBatch(ctx, factory, batch)
			q.finish(batch, s.clock.Now(), err != nil)
			if err != nil && ctx.Err() == nil {
				s.logNodeAccess(ctx, "warn", "relay comparison failed", map[string]any{"landings": len(batch), "error": err.Error()})
			}
			// Refresh pool membership and due jobs from measured health after
			// every batch (seed samples form the pool; keep/opt samples can
			// also move nodes in or out of the pool). schedule() only queues
			// initial or interval-due jobs, so this never spins.
			if ctx.Err() == nil {
				if _, rerr := s.Reconcile(ctx); rerr != nil {
					s.logNodeAccess(ctx, "warn", "relay post-batch reconcile failed", map[string]any{"error": rerr.Error()})
				}
			}
		}
	}
}
