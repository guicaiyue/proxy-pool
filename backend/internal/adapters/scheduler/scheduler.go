// Package scheduler implements app.Scheduler on top of gocron/v2.
//
// Source refreshes are driven by each source's schedule interval and
// next_attempt_at backoff deadline: a lightweight scan job wakes on a short
// tick, selects every enabled source whose next_attempt_at is due, and calls
// app.SourceService.Refresh with trigger "schedule". Probe sweeps run on their
// own periodic gocron job created from settings.ProbeIntervalS via
// EnsureProbe. All kinds of work are single-flight per target so a slow run
// never piles up duplicate executions.
//
// Node-access probes run as independent T1 and T2 jobs. The app decides
// which landings are due on each tick; T3 landings are covered by T2.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/google/uuid"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// DefaultTickInterval is how often the scheduler checks for due sources.
const DefaultTickInterval = time.Second

// SourceRefresher is the subset of app.SourceService the scheduler needs.
type SourceRefresher interface {
	Refresh(ctx context.Context, sourceID int64, trigger string) (domain.SourceRun, error)
}

// Sweeper is the subset of app.ProbeService the scheduler needs.
type Sweeper interface {
	Sweep(ctx context.Context, keys ...domain.NodeKey) (app.SweepResult, error)
}

// NodeAccessTierProber handles the work for a node-access tier tick.
type NodeAccessTierProber interface {
	ProbeNodeAccessForTier(ctx context.Context, tier domain.NodeTier) error
}

// NodeAccessReconciler is the subset of app.NodeAccessService the periodic
// managed node-access reconcile job needs: it creates/prunes managed paths
// for landing nodes demanded by ordinary entry traffic. The app throttles the
// call itself (MaybeReconcile), so the job only has to wake it periodically.
type NodeAccessReconciler interface {
	MaybeReconcile(ctx context.Context) error
}

// NodeAccessReconcileInterval is how often the scheduler wakes the managed
// node-access reconcile pass. Newly used or pinned landing nodes are picked up
// within this interval; the app-side throttle and single-flight keep repeated
// wakes cheap.
const NodeAccessReconcileInterval = 10 * time.Second

// FailoverReconciler is the subset of app.FailoverService the periodic
// failover job needs: it evaluates/commits automatic account switches and
// schedules the service/latency retests that keep the pool evidence fresh. The
// app-side single-flight keeps repeated wakes cheap.
type FailoverReconciler interface {
	MaybeReconcile(ctx context.Context) error
	MaybeRetest(ctx context.Context) error
}

// FailoverInterval is how often the scheduler wakes the account-failover pass.
const FailoverInterval = 10 * time.Second

// Options configure a Scheduler.
type Options struct {
	// Store is used to enumerate sources and read their schedule/backoff state.
	Store app.Store
	// Clock supplies the current time for due checks.
	Clock app.Clock
	// Logger receives structured scheduler logs. Nil discards them.
	Logger *slog.Logger
	// Bus optionally receives durable log entries for scheduled work.
	Bus app.EventBus
	// TickInterval overrides DefaultTickInterval (tests use a short tick).
	TickInterval time.Duration
}

// Scheduler implements app.Scheduler.
type Scheduler struct {
	store  app.Store
	clock  app.Clock
	logger *slog.Logger
	bus    app.EventBus

	tick time.Duration

	sched gocron.Scheduler

	mu         sync.Mutex
	started    bool
	baseCtx    context.Context
	baseStop   context.CancelFunc
	sources    SourceRefresher
	sweeper    Sweeper
	tierProber NodeAccessTierProber
	nodeAccess NodeAccessReconciler
	failover   FailoverReconciler
	probeJob   uuid.UUID
	probeSet   bool
	inflight   map[string]struct{}
	wg         sync.WaitGroup
	stopOnce   sync.Once
	stopErr    error
	closed     bool
}

var _ app.Scheduler = (*Scheduler)(nil)

// New creates a scheduler. It does not start background work; callers wire
// the source/probe services with Bind and call Start.
func New(opts Options) (*Scheduler, error) {
	if opts.Store == nil {
		return nil, errors.New("scheduler: store is required")
	}
	if opts.Clock == nil {
		return nil, errors.New("scheduler: clock is required")
	}
	gs, err := gocron.NewScheduler(gocron.WithLocation(time.UTC))
	if err != nil {
		return nil, fmt.Errorf("scheduler: create gocron scheduler: %w", err)
	}
	tick := opts.TickInterval
	if tick <= 0 {
		tick = DefaultTickInterval
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(discard{}, nil))
	}
	return &Scheduler{
		store:    opts.Store,
		clock:    opts.Clock,
		logger:   logger,
		bus:      opts.Bus,
		tick:     tick,
		sched:    gs,
		inflight: make(map[string]struct{}),
	}, nil
}

// Bind attaches the app services invoked by scheduled jobs. It exists because
// app.New needs the Scheduler in its Deps before the services exist.
func (s *Scheduler) Bind(sources SourceRefresher, sweeper Sweeper) {
	s.mu.Lock()
	s.sources = sources
	s.sweeper = sweeper
	s.mu.Unlock()
}

// BindNodeAccessTierProber attaches the prober invoked by the T1 and T2 jobs.
func (s *Scheduler) BindNodeAccessTierProber(prober NodeAccessTierProber) {
	s.mu.Lock()
	s.tierProber = prober
	s.mu.Unlock()
}

// BindNodeAccessReconciler attaches the managed node-access reconciler invoked
// by the periodic node-access job. It is separate from Bind so existing
// callers keep their wiring unchanged.
func (s *Scheduler) BindNodeAccessReconciler(reconciler NodeAccessReconciler) {
	s.mu.Lock()
	s.nodeAccess = reconciler
	s.mu.Unlock()
}

// BindFailoverReconciler attaches the port-pool failover reconciler invoked
// by the periodic failover job. It is separate from Bind so existing callers
// keep their wiring unchanged.
func (s *Scheduler) BindFailoverReconciler(reconciler FailoverReconciler) {
	s.mu.Lock()
	s.failover = reconciler
	s.mu.Unlock()
}

// EnsureSource registers a source schedule. Sources are discovered from the
// store on every scan, so this only wakes an already-running scheduler so a
// new or edited source becomes due without waiting for the next tick.
func (s *Scheduler) EnsureSource(source domain.Source) error {
	if !source.Enabled || source.Schedule.IntervalSeconds <= 0 {
		return nil
	}
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	if started {
		go s.scanDue()
	}
	return nil
}

// RemoveSource drops a source schedule. The next scan no longer sees the
// deleted source in the store; an in-flight refresh is allowed to finish.
func (s *Scheduler) RemoveSource(sourceID int64) error {
	_ = sourceID
	return nil
}

// EnsureProbe (re)registers the periodic probe sweep job. A non-positive
// interval removes the probe schedule.
func (s *Scheduler) EnsureProbe(interval time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("scheduler: stopped")
	}
	if interval <= 0 {
		if s.probeSet {
			_ = s.sched.RemoveJob(s.probeJob)
			s.probeSet = false
		}
		return nil
	}
	if s.probeSet {
		if err := s.sched.RemoveJob(s.probeJob); err != nil && !errors.Is(err, gocron.ErrJobNotFound) {
			// Removing an already-gone job is harmless; keep going.
			s.logger.Debug("scheduler: remove previous probe job", "error", err)
		}
		s.probeSet = false
	}
	job, err := s.sched.NewJob(
		gocron.DurationJob(interval),
		gocron.NewTask(func() { s.TriggerProbe() }),
		gocron.WithName("probe.sweep"),
		gocron.WithTags("probe"),
		gocron.WithSingletonMode(gocron.LimitModeReschedule),
	)
	if err != nil {
		return fmt.Errorf("scheduler: register probe sweep: %w", err)
	}
	s.probeJob = job.ID()
	s.probeSet = true
	return nil
}

const (
	nodeAccessTier1Job = "node_access_tier1"
	nodeAccessTier2Job = "node_access_tier2"
)

// Start begins background scheduling. It is idempotent while running.
func (s *Scheduler) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("scheduler: stopped")
	}
	if s.started {
		s.mu.Unlock()
		return nil
	}
	if err := s.registerStartupJobs(); err != nil {
		s.mu.Unlock()
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.baseCtx, s.baseStop = context.WithCancel(ctx)
	s.started = true
	baseCtx := s.baseCtx
	s.mu.Unlock()

	s.sched.Start()

	// Seed the probe sweep schedule from persisted settings
	// when the caller did not register them already (e.g. at startup).
	if settings, err := s.store.GetSettings(baseCtx); err == nil {
		if settings.ProbeIntervalS > 0 {
			s.mu.Lock()
			set := s.probeSet
			s.mu.Unlock()
			if !set {
				if err := s.EnsureProbe(time.Duration(settings.ProbeIntervalS) * time.Second); err != nil {
					s.logger.Warn("scheduler: initial probe schedule", "error", err)
				}
			}
		}
	} else {
		s.logger.Warn("scheduler: load settings for schedules", "error", err)
	}

	// Run one scan so due sources and never-run sources start promptly.
	go s.scanDue()
	return nil
}

// registerStartupJobs is called with s.mu held before gocron starts.
func (s *Scheduler) registerStartupJobs() error {
	var added []uuid.UUID
	register := func(name, tag string, interval time.Duration, task func()) error {
		job, err := s.sched.NewJob(
			gocron.DurationJob(interval),
			gocron.NewTask(task),
			gocron.WithName(name),
			gocron.WithTags(tag),
			gocron.WithSingletonMode(gocron.LimitModeReschedule),
		)
		if err != nil {
			for _, id := range added {
				_ = s.sched.RemoveJob(id)
			}
			return fmt.Errorf("scheduler: register %s: %w", name, err)
		}
		added = append(added, job.ID())
		return nil
	}
	if err := register("sources.scan", "sources", s.tick, s.scanDue); err != nil {
		return err
	}
	if s.nodeAccess != nil {
		if err := register("node_access.reconcile", "node_access", NodeAccessReconcileInterval, s.triggerNodeAccessReconcile); err != nil {
			return err
		}
	}
	if s.failover != nil {
		if err := register("failover.reconcile", "failover", FailoverInterval, s.triggerFailover); err != nil {
			return err
		}
	}
	for _, job := range []struct {
		name string
		tier domain.NodeTier
	}{
		{nodeAccessTier1Job, domain.NodeTierT1},
		{nodeAccessTier2Job, domain.NodeTierT2},
	} {
		if err := register(job.name, "node_access", domain.NodeAccessTierTick(job.tier), func() {
			s.triggerNodeAccessTierProbe(job.name, job.tier)
		}); err != nil {
			return err
		}
	}
	return nil
}

// Stop shuts the scheduler down and waits for in-flight jobs until ctx ends.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		started := s.started
		s.started = false
		cancel := s.baseStop
		s.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		var errs []error
		if started || s.sched != nil {
			if ctx != nil {
				if err := s.sched.ShutdownWithContext(ctx); err != nil {
					errs = append(errs, fmt.Errorf("scheduler: shutdown: %w", err))
				}
			} else if err := s.sched.Shutdown(); err != nil {
				errs = append(errs, fmt.Errorf("scheduler: shutdown: %w", err))
			}
		}
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		if ctx != nil {
			select {
			case <-done:
			case <-ctx.Done():
				errs = append(errs, fmt.Errorf("scheduler: wait for in-flight jobs: %w", ctx.Err()))
			}
		} else {
			<-done
		}
		s.stopErr = errors.Join(errs...)
	})
	return s.stopErr
}

// TriggerSource starts a one-off source refresh in the background. It returns
// false when the same source already has a refresh in flight.
func (s *Scheduler) TriggerSource(sourceID int64) bool {
	s.mu.Lock()
	ctx := s.baseCtx
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Unlock()
	return s.startSourceRefresh(ctx, sourceID)
}

// TriggerProbe starts a one-off probe sweep in the background. It returns
// false when a sweep is already running.
func (s *Scheduler) TriggerProbe() bool {
	s.mu.Lock()
	ctx := s.baseCtx
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Unlock()
	return s.startProbe(ctx)
}

// Trigger dispatches a one-off source, probe or node-access tier job.
func (s *Scheduler) Trigger(kind string, sourceID int64) bool {
	switch kind {
	case "source":
		return s.TriggerSource(sourceID)
	case "probe":
		return s.TriggerProbe()
	case nodeAccessTier1Job:
		return s.triggerNodeAccessTierProbe(nodeAccessTier1Job, domain.NodeTierT1)
	case nodeAccessTier2Job:
		return s.triggerNodeAccessTierProbe(nodeAccessTier2Job, domain.NodeTierT2)
	default:
		return false
	}
}

// IsRunning reports whether Start has been called and Stop has not.
func (s *Scheduler) IsRunning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started
}

func (s *Scheduler) scanDue() {
	if !s.tryStart("scan") {
		return
	}
	defer s.finish("scan")

	s.mu.Lock()
	ctx := s.baseCtx
	s.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	sources, err := s.store.ListSources(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("scheduler: list sources", "error", err)
		}
		return
	}
	now := s.clock.Now()
	for _, src := range sources {
		if !src.Enabled || src.Schedule.IntervalSeconds <= 0 {
			continue
		}
		if src.State.NextAttemptAt != nil && now.Before(*src.State.NextAttemptAt) {
			continue
		}
		s.startSourceRefresh(ctx, src.ID)
	}
}

func (s *Scheduler) startSourceRefresh(ctx context.Context, sourceID int64) bool {
	key := fmt.Sprintf("source:%d", sourceID)
	if !s.tryStart(key) {
		return false
	}
	s.mu.Lock()
	refresher := s.sources
	s.mu.Unlock()
	if refresher == nil {
		s.finish(key)
		return false
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.finish(key)
		run, err := refresher.Refresh(ctx, sourceID, "schedule")
		attrs := map[string]any{"source_id": sourceID}
		if run.ID != 0 {
			attrs["run_id"] = run.ID
			attrs["state"] = string(run.State)
		}
		if err != nil {
			attrs["error"] = err.Error()
			if ctx.Err() == nil {
				s.logger.Warn("scheduler: source refresh failed", "source_id", sourceID, "error", err)
				s.publishLog(ctx, "warn", "scheduled source refresh failed", attrs)
			}
			return
		}
		s.logger.Info("scheduler: source refresh finished", "source_id", sourceID, "run_id", run.ID, "state", run.State)
		s.publishLog(ctx, "info", "scheduled source refresh finished", attrs)
	}()
	return true
}

func (s *Scheduler) startProbe(ctx context.Context) bool {
	if !s.tryStart("probe") {
		return false
	}
	s.mu.Lock()
	sweeper := s.sweeper
	s.mu.Unlock()
	if sweeper == nil {
		s.finish("probe")
		return false
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.finish("probe")
		res, err := sweeper.Sweep(ctx)
		if err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("scheduler: probe sweep failed", "error", err)
				s.publishLog(ctx, "warn", "probe sweep failed", map[string]any{"error": err.Error()})
			}
			return
		}
		attrs := map[string]any{
			"total":     res.Total,
			"succeeded": res.Succeeded,
			"failed":    res.Failed,
			"suspect":   res.Suspect,
			"applied":   res.Applied,
		}
		s.logger.Info("scheduler: probe sweep finished", "total", res.Total, "failed", res.Failed, "suspect", res.Suspect, "applied", res.Applied)
		s.publishLog(ctx, "info", "probe sweep finished", attrs)
	}()
	return true
}

// triggerNodeAccessReconcile runs one throttled managed node-access reconcile
// pass in the background. A slow pass never piles up: the app-side single
// flight makes a concurrent wake a cheap no-op.
func (s *Scheduler) triggerNodeAccessReconcile() {
	const key = "node_access_reconcile"
	if !s.tryStart(key) {
		return
	}
	s.mu.Lock()
	reconciler := s.nodeAccess
	ctx := s.baseCtx
	s.mu.Unlock()
	if reconciler == nil {
		s.finish(key)
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.finish(key)
		if err := reconciler.MaybeReconcile(ctx); err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("scheduler: node-access reconcile failed", "error", err)
				s.publishLog(ctx, "warn", "node-access reconcile failed", map[string]any{"error": err.Error()})
			}
		}
	}()
}

// triggerFailover runs one allocation pass followed by one retest pass in the
// background. The app-side single-flights make a concurrent wake a cheap
// no-op; failures are logged and retried on the next tick.
func (s *Scheduler) triggerFailover() {
	const key = "failover_reconcile"
	if !s.tryStart(key) {
		return
	}
	s.mu.Lock()
	reconciler := s.failover
	ctx := s.baseCtx
	s.mu.Unlock()
	if reconciler == nil {
		s.finish(key)
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.finish(key)
		if err := reconciler.MaybeReconcile(ctx); err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("scheduler: failover reconcile failed", "error", err)
				s.publishLog(ctx, "warn", "failover reconcile failed", map[string]any{"error": err.Error()})
			}
		}
		if err := reconciler.MaybeRetest(ctx); err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("scheduler: failover retest failed", "error", err)
				s.publishLog(ctx, "warn", "failover retest failed", map[string]any{"error": err.Error()})
			}
		}
	}()
}

func (s *Scheduler) triggerNodeAccessTierProbe(key string, tier domain.NodeTier) bool {
	s.mu.Lock()
	prober := s.tierProber
	if _, busy := s.inflight[key]; busy || s.closed || prober == nil {
		s.mu.Unlock()
		return false
	}
	ctx := s.baseCtx
	if ctx == nil {
		ctx = context.Background()
	}
	s.inflight[key] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.wg.Done()
		defer s.finish(key)
		attrs := map[string]any{"tier": int(tier)}
		if err := prober.ProbeNodeAccessForTier(ctx, tier); err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("scheduler: node-access tier probe failed", "tier", int(tier), "error", err)
				attrs["error"] = err.Error()
				s.publishLog(ctx, "warn", "node-access tier probe failed", attrs)
			}
			return
		}
		// Success is routine (every 10s per tier): keep it on the process
		// debug logger only so it does not write a logs row / SSE message.
		s.logger.Debug("scheduler: node-access tier probe finished", "tier", int(tier))
	}()
	return true
}

func (s *Scheduler) publishLog(ctx context.Context, level, message string, attrs map[string]any) {
	if s.bus == nil {
		return
	}
	entry := domain.LogEntry{At: s.clock.Now(), Level: level, Message: message, Attrs: attrs}
	s.bus.PublishLog(ctx, entry)
}

func (s *Scheduler) tryStart(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, busy := s.inflight[key]; busy {
		return false
	}
	s.inflight[key] = struct{}{}
	return true
}

func (s *Scheduler) finish(key string) {
	s.mu.Lock()
	delete(s.inflight, key)
	s.mu.Unlock()
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
