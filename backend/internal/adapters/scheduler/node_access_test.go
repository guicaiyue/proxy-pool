package scheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type fakeNodeAccessReconciler struct {
	mu      sync.Mutex
	calls   int
	started chan struct{}
	err     error
}

func (f *fakeNodeAccessReconciler) MaybeReconcile(context.Context) error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.started != nil {
		select {
		case f.started <- struct{}{}:
		default:
		}
	}
	return f.err
}

func (f *fakeNodeAccessReconciler) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// TestNodeAccessReconcileJobWiring proves the periodic node-access reconcile
// job is registered only when a reconciler is bound, and that one wake runs a
// single throttled reconcile pass in the background.
func TestNodeAccessReconcileJobWiring(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{settings: domain.DefaultSettings()}
	s := newTestScheduler(t, store, clock, 5*time.Millisecond)
	rec := &fakeNodeAccessReconciler{started: make(chan struct{}, 4)}
	s.BindNodeAccessReconciler(rec)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = s.Stop(context.Background()) }()
	hasReconcileJob := func(s *Scheduler) bool {
		for _, job := range s.sched.Jobs() {
			if job.Name() == "node_access.reconcile" {
				return true
			}
		}
		return false
	}
	if !hasReconcileJob(s) {
		t.Fatal("node_access.reconcile job not registered after binding")
	}
	want := NodeAccessReconcileInterval
	if want != 10*time.Second {
		t.Fatalf("NodeAccessReconcileInterval = %s, want 10s", want)
	}

	s.triggerNodeAccessReconcile()
	select {
	case <-rec.started:
	case <-time.After(2 * time.Second):
		t.Fatal("node-access reconcile did not run")
	}
	if got := rec.count(); got != 1 {
		t.Fatalf("reconcile calls = %d, want 1", got)
	}

	// Without a bound reconciler Start registers no job and a wake is a no-op.
	s2 := newTestScheduler(t, store, clock, 5*time.Millisecond)
	if err := s2.Start(ctx); err != nil {
		t.Fatalf("Start unbound: %v", err)
	}
	defer func() { _ = s2.Stop(context.Background()) }()
	if hasReconcileJob(s2) {
		t.Fatal("node_access.reconcile registered without a reconciler")
	}
	s2.triggerNodeAccessReconcile()
}
