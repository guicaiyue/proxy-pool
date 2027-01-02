package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type recoveryProbeStep struct {
	ok      bool
	latency int64
	errMsg  string
}

type recoveryTestProber struct {
	mu      sync.Mutex
	steps   []recoveryProbeStep
	targets []ProbeTarget
	calls   int
}

func (p *recoveryTestProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	p.targets = append(p.targets, target)
	step := recoveryProbeStep{ok: true, latency: 50}
	if len(p.steps) > 0 {
		step = p.steps[0]
		p.steps = p.steps[1:]
	}
	return ProbeOutcome{
		Target: target, OK: step.ok,
		LatencyMS: step.latency, Error: step.errMsg,
	}, nil
}

func (p *recoveryTestProber) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// recoverySleeper blocks each requested sleep until the test releases it (or
// ctx is canceled), reporting requested durations on slept.
type recoverySleeper struct {
	slept chan time.Duration
	wake  chan struct{}
}

func newRecoverySleeper() *recoverySleeper {
	return &recoverySleeper{
		slept: make(chan time.Duration, 32),
		wake:  make(chan struct{}, 32),
	}
}

func (s *recoverySleeper) sleep(ctx context.Context, d time.Duration) bool {
	s.slept <- d
	select {
	case <-ctx.Done():
		return false
	case <-s.wake:
		return true
	}
}

func (s *recoverySleeper) nextSleep(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-s.slept:
		return d
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for recovery sleep")
		return 0
	}
}

func (s *recoverySleeper) assertNoSleep(t *testing.T) {
	t.Helper()
	select {
	case d := <-s.slept:
		t.Fatalf("unexpected extra recovery sleep %v", d)
	case <-time.After(50 * time.Millisecond):
	}
}

func (s *recoverySleeper) release() {
	s.wake <- struct{}{}
}

func waitRecoveryExited(t *testing.T, r *NodeRecovery, key domain.NodeKey) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		_, ok := r.running[key]
		r.mu.Unlock()
		if !ok {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("recovery goroutine for %s did not exit", key)
}

func seedRecoveryNode(st *memStore, clk *manualClock, key domain.NodeKey, disabled bool, h domain.Health) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.configs = append(st.configs, domain.NodeConfig{
		Key: key, Name: string(key), Protocol: "socks5", Server: "127.0.0.1", Port: 12000, Disabled: disabled,
	})
	st.health[key] = h
}

func runRecoveryForTest(t *testing.T, ctx context.Context, r *NodeRecovery) chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()
	return done
}

func TestRecoveryLadderProgressionAndLastRungCap(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
	st := newMemStore()
	st.settings.NodeProbeLadderS = []int{5, 20, 60}
	until := clk.Now().Add(5 * time.Second)
	seedRecoveryNode(st, clk, "L", false, domain.Health{FailStreak: 2, DisabledUntil: &until, LastError: "first two failed"})

	// Three ladder probe failures then success.
	pr := &recoveryTestProber{steps: []recoveryProbeStep{
		{ok: false, errMsg: "ladder fail 1"},
		{ok: false, errMsg: "ladder fail 2"},
		{ok: false, errMsg: "ladder fail 3"},
		{ok: true, latency: 77},
	}}
	probes := &ProbeService{clock: clk, store: st, prober: pr}
	sleeper := newRecoverySleeper()
	rec := NewNodeRecovery(clk, st, probes, nil, nil)
	rec.sleep = sleeper.sleep

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runRecoveryForTest(t, ctx, rec)

	// Initial wait until the stored disabled_until (5s).
	if d := sleeper.nextSleep(t); d != 5*time.Second {
		t.Fatalf("initial sleep = %v, want 5s", d)
	}
	clk.Advance(5 * time.Second)
	sleeper.release()

	// After 1st ladder failure fail_streak=3 -> ladder[min(3-2, 2)] = ladder[1] = 20s.
	if d := sleeper.nextSleep(t); d != 20*time.Second {
		t.Fatalf("after first ladder failure sleep = %v, want 20s", d)
	}
	clk.Advance(20 * time.Second)
	sleeper.release()

	// fail_streak=4 -> ladder[2] = 60s.
	if d := sleeper.nextSleep(t); d != 60*time.Second {
		t.Fatalf("second ladder failure sleep = %v, want 60s", d)
	}
	clk.Advance(60 * time.Second)
	sleeper.release()

	// fail_streak=5 -> still capped at ladder last rung 60s.
	if d := sleeper.nextSleep(t); d != 60*time.Second {
		t.Fatalf("third ladder failure sleep (cap) = %v, want 60s", d)
	}
	clk.Advance(60 * time.Second)
	sleeper.release()

	waitRecoveryExited(t, rec, "L")
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not join after ctx cancel")
	}
	sleeper.assertNoSleep(t)

	if pr.callCount() != 4 {
		t.Fatalf("probe calls = %d, want 4", pr.callCount())
	}
	st.mu.Lock()
	h := st.health["L"]
	st.mu.Unlock()
	if h.DisabledUntil != nil || h.FailStreak != 0 || h.LatencyMS == nil || *h.LatencyMS != 77 || h.LastError != "" {
		t.Fatalf("recovered health = %+v", h)
	}
}

func TestRecoveryStartupRebuildProbesExpiredDisabledUntilImmediately(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
	st := newMemStore()
	past := clk.Now().Add(-time.Minute)
	seedRecoveryNode(st, clk, "due1", false, domain.Health{FailStreak: 4, DisabledUntil: &past})
	seedRecoveryNode(st, clk, "healthy", false, domain.Health{FailStreak: 0})
	seedRecoveryNode(st, clk, "nodis", true, domain.Health{DisabledUntil: &past})

	pr := &recoveryTestProber{steps: []recoveryProbeStep{{ok: true, latency: 33}}}
	probes := &ProbeService{clock: clk, store: st, prober: pr}
	sleeper := newRecoverySleeper()
	rec := NewNodeRecovery(clk, st, probes, nil, nil)
	rec.sleep = sleeper.sleep

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runRecoveryForTest(t, ctx, rec)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && pr.callCount() == 0 {
		time.Sleep(2 * time.Millisecond)
	}
	waitRecoveryExited(t, rec, "due1")
	cancel()
	<-done

	// Expired disabled_until was probed immediately (no sleep first).
	sleeper.assertNoSleep(t)
	if pr.callCount() != 1 {
		t.Fatalf("probe calls = %d, want only expired non-disabled node probed once", pr.callCount())
	}
}

func TestRecoveryConvergesOnLadderChangeManualDisableDeleteAndClear(t *testing.T) {
	t.Run("ladder setting change applies on next failure", func(t *testing.T) {
		clk := newManualClock(time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
		st := newMemStore()
		st.settings.NodeProbeLadderS = []int{5, 20, 60}
		until := clk.Now().Add(5 * time.Second)
		seedRecoveryNode(st, clk, "L", false, domain.Health{FailStreak: 2, DisabledUntil: &until})
		pr := &recoveryTestProber{steps: []recoveryProbeStep{
			{ok: false, errMsg: "still down"},
			{ok: true, latency: 40},
		}}
		probes := &ProbeService{clock: clk, store: st, prober: pr}
		sleeper := newRecoverySleeper()
		rec := NewNodeRecovery(clk, st, probes, nil, nil)
		rec.sleep = sleeper.sleep
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := runRecoveryForTest(t, ctx, rec)

		if d := sleeper.nextSleep(t); d != 5*time.Second {
			t.Fatalf("first sleep = %v, want 5s", d)
		}
		// Change ladder to a single rung [7]: length shrink converges and clamps
		// index to the last rung on the next failure.
		if _, err := st.UpdateSettings(ctx, "", func(s *domain.Settings) error {
			s.NodeProbeLadderS = []int{7}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		clk.Advance(5 * time.Second)
		sleeper.release()
		if d := sleeper.nextSleep(t); d != 7*time.Second {
			t.Fatalf("sleep after ladder shrink = %v, want 7s", d)
		}
		clk.Advance(7 * time.Second)
		sleeper.release()
		waitRecoveryExited(t, rec, "L")
		cancel()
		<-done
	})

	cases := []struct {
		name  string
		mutat func(st *memStore, clk *manualClock)
	}{
		{"manual nodes.disabled=1", func(st *memStore, _ *manualClock) {
			st.mu.Lock()
			st.configs[0].Disabled = true
			st.mu.Unlock()
		}},
		{"node deleted", func(st *memStore, _ *manualClock) {
			st.mu.Lock()
			st.configs = nil
			st.mu.Unlock()
		}},
		{"disabled_until cleared externally", func(st *memStore, _ *manualClock) {
			_, _ = st.UpdateNodeHealth(context.Background(), "L", func(h *domain.Health) error {
				h.DisabledUntil = nil
				h.FailStreak = 0
				return nil
			})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newManualClock(time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
			st := newMemStore()
			until := clk.Now().Add(time.Hour)
			seedRecoveryNode(st, clk, "L", false, domain.Health{FailStreak: 2, DisabledUntil: &until})
			pr := &recoveryTestProber{}
			probes := &ProbeService{clock: clk, store: st, prober: pr}
			sleeper := newRecoverySleeper()
			rec := NewNodeRecovery(clk, st, probes, nil, nil)
			rec.sleep = sleeper.sleep
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := runRecoveryForTest(t, ctx, rec)

			sleeper.nextSleep(t)
			tc.mutat(st, clk)
			sleeper.release() // wake early to observe external change
			waitRecoveryExited(t, rec, "L")
			cancel()
			<-done
			if pr.callCount() != 0 {
				t.Fatalf("prober called %d times after convergence exit, want 0", pr.callCount())
			}
		})
	}
}

func TestRecoverySingleGoroutinePerNodeAndContextCancelNoLeak(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
	st := newMemStore()
	until := clk.Now().Add(time.Hour)
	seedRecoveryNode(st, clk, "K1", false, domain.Health{DisabledUntil: &until})
	seedRecoveryNode(st, clk, "K2", false, domain.Health{DisabledUntil: &until})
	pr := &recoveryTestProber{}
	probes := &ProbeService{clock: clk, store: st, prober: pr}
	sleeper := newRecoverySleeper()
	rec := NewNodeRecovery(clk, st, probes, nil, nil)
	rec.sleep = sleeper.sleep

	ctx, cancel := context.WithCancel(context.Background())
	done := runRecoveryForTest(t, ctx, rec)

	// Concurrent duplicate Ensure calls must all coalesce to one goroutine per key.
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec.Ensure("K1")
			rec.Ensure("K2")
		}()
	}
	wg.Wait()
	if d := sleeper.nextSleep(t); d != time.Hour {
		t.Fatalf("K sleep = %v, want 1h", d)
	}
	if d := sleeper.nextSleep(t); d != time.Hour {
		t.Fatalf("second K sleep = %v, want 1h", d)
	}
	sleeper.assertNoSleep(t)
	rec.mu.Lock()
	n := len(rec.running)
	rec.mu.Unlock()
	if n != 2 {
		t.Fatalf("running goroutines = %d, want 2", n)
	}

	// Ensure called after cancel cannot spawn new goroutines.
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return and join goroutines after ctx cancel")
	}
	rec.Ensure("K1")
	rec.mu.Lock()
	rem := len(rec.running)
	rec.mu.Unlock()
	if rem != 0 {
		t.Fatalf("running map after ctx cancel = %d, want 0", rem)
	}
	if pr.callCount() != 0 {
		t.Fatalf("prober called during long sleep = %d, want 0", pr.callCount())
	}
}
