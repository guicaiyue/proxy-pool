package app

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func raiseAtomicMax(dst *atomic.Int32, v int32) {
	for {
		cur := dst.Load()
		if v <= cur || dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

func waitLimiterQueues(t *testing.T, l *probeLimiter, wantHigh, wantLow int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		l.mu.Lock()
		h, low := len(l.high), len(l.low)
		l.mu.Unlock()
		if h == wantHigh && low == wantLow {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("limiter queues high=%d low=%d, want %d/%d", h, low, wantHigh, wantLow)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestProbeLimiterCapsConcurrencyAndReleases(t *testing.T) {
	var l probeLimiter
	l.SetCapacity(3)
	if got := l.Capacity(); got != 3 {
		t.Fatalf("capacity = %d, want 3", got)
	}
	const workers = 24
	var active, maxActive atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := l.Acquire(context.Background(), probePriorityLow); err != nil {
				t.Errorf("Acquire: %v", err)
				return
			}
			cur := active.Add(1)
			raiseAtomicMax(&maxActive, cur)
			time.Sleep(2 * time.Millisecond)
			active.Add(-1)
			l.Release()
		}()
	}
	wg.Wait()
	if maxActive.Load() > 3 {
		t.Fatalf("max concurrent probes = %d, cap 3", maxActive.Load())
	}
	if maxActive.Load() < 2 {
		t.Fatalf("max concurrent probes = %d, expected parallelism", maxActive.Load())
	}
	l.mu.Lock()
	activeNow, high, low := l.active, len(l.high), len(l.low)
	l.mu.Unlock()
	if activeNow != 0 || high != 0 || low != 0 {
		t.Fatalf("limiter leaked state after completion: active=%d high=%d low=%d", activeNow, high, low)
	}
}

func TestProbeLimiterPriorityHighBeforeLow(t *testing.T) {
	var l probeLimiter
	l.SetCapacity(1)
	unlock := func() { l.Release() }
	defer func() {
		l.mu.Lock()
		a := l.active
		l.mu.Unlock()
		if a != 0 {
			t.Fatalf("active=%d, want 0", a)
		}
	}()

	if err := l.Acquire(context.Background(), probePriorityLow); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	order := make([]string, 0, 2)
	record := func(s string) {
		mu.Lock()
		order = append(order, s)
		mu.Unlock()
	}
	lowDone := make(chan struct{})
	highDone := make(chan struct{})
	go func() {
		defer close(lowDone)
		if err := l.Acquire(context.Background(), probePriorityLow); err != nil {
			t.Errorf("low Acquire: %v", err)
			return
		}
		record("low")
		l.Release()
	}()
	waitLimiterQueues(t, &l, 0, 1)
	go func() {
		defer close(highDone)
		if err := l.Acquire(context.Background(), probePriorityHigh); err != nil {
			t.Errorf("high Acquire: %v", err)
			return
		}
		record("high")
		l.Release()
	}()
	waitLimiterQueues(t, &l, 1, 1)

	unlock()
	<-highDone
	<-lowDone
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "high" || order[1] != "low" {
		t.Fatalf("grant order = %v, want [high low]", order)
	}
}

func TestProbeLimiterLowPriorityNotStarved(t *testing.T) {
	var l probeLimiter
	l.SetCapacity(1)
	if err := l.Acquire(context.Background(), probePriorityLow); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	order := make([]string, 0, 6)
	record := func(s string) {
		mu.Lock()
		order = append(order, s)
		mu.Unlock()
	}
	const highWaiters = 5
	var wg sync.WaitGroup
	lowDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(lowDone)
		if err := l.Acquire(context.Background(), probePriorityLow); err != nil {
			t.Errorf("low Acquire: %v", err)
			return
		}
		record("low")
		l.Release()
	}()
	waitLimiterQueues(t, &l, 0, 1)
	for i := 0; i < highWaiters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := l.Acquire(context.Background(), probePriorityHigh); err != nil {
				t.Errorf("high Acquire: %v", err)
				return
			}
			record("high")
			l.Release()
		}()
	}
	waitLimiterQueues(t, &l, highWaiters, 1)

	l.Release() // release the held slot
	select {
	case <-lowDone:
	case <-time.After(2 * time.Second):
		t.Fatal("low-priority waiter was starved")
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	lowIndex := -1
	for i, s := range order {
		if s == "low" {
			lowIndex = i
			break
		}
	}
	if lowIndex < 0 || lowIndex > 1 {
		t.Fatalf("low waiter served at index %d of %v, want after at most one high grant", lowIndex, order)
	}
	if len(order) != highWaiters+1 {
		t.Fatalf("grant order = %v, want %d entries", order, highWaiters+1)
	}
}

func TestProbeLimiterCancellationReleasesWaiter(t *testing.T) {
	var l probeLimiter
	l.SetCapacity(1)
	if err := l.Acquire(context.Background(), probePriorityHigh); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- l.Acquire(ctx, probePriorityHigh) }()
	waitLimiterQueues(t, &l, 1, 0)
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Acquire error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled Acquire did not return")
	}
	l.mu.Lock()
	active, high, low := l.active, len(l.high), len(l.low)
	l.mu.Unlock()
	if active != 1 || high != 0 || low != 0 {
		t.Fatalf("state after cancel: active=%d high=%d low=%d, want 1/0/0", active, high, low)
	}
	l.Release()

	// The canceled waiter did not consume the released slot.
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := l.Acquire(ctx2, probePriorityHigh); err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
	l.Release()

	// An already canceled context is rejected without taking a slot.
	canceled, cancel3 := context.WithCancel(context.Background())
	cancel3()
	if err := l.Acquire(canceled, probePriorityLow); !errors.Is(err, context.Canceled) {
		t.Fatalf("already canceled Acquire error = %v, want context.Canceled", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active != 0 || len(l.high) != 0 || len(l.low) != 0 {
		t.Fatalf("state after canceled acquire: active=%d high=%d low=%d", l.active, len(l.high), len(l.low))
	}
}

func TestProbeLimiterSetCapacityDispatchesAndShrinks(t *testing.T) {
	var l probeLimiter
	l.SetCapacity(1)
	if err := l.Acquire(context.Background(), probePriorityLow); err != nil {
		t.Fatal(err)
	}
	granted := make(chan error, 1)
	go func() { granted <- l.Acquire(context.Background(), probePriorityHigh) }()
	waitLimiterQueues(t, &l, 1, 0)

	l.SetCapacity(2) // growth dispatches the queued waiter immediately
	select {
	case err := <-granted:
		if err != nil {
			t.Fatalf("waiter after growth: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("SetCapacity growth did not dispatch waiter")
	}
	l.mu.Lock()
	if l.active != 2 {
		l.mu.Unlock()
		t.Fatalf("active after growth = %d, want 2", l.active)
	}
	l.mu.Unlock()
	l.Release()
	l.Release()

	l.SetCapacity(1)
	if err := l.Acquire(context.Background(), probePriorityLow); err != nil {
		t.Fatal(err)
	}
	blocked := make(chan error, 1)
	go func() { blocked <- l.Acquire(context.Background(), probePriorityHigh) }()
	waitLimiterQueues(t, &l, 1, 0)
	select {
	case err := <-blocked:
		t.Fatalf("waiter granted over shrunken capacity: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	l.Release()
	select {
	case err := <-blocked:
		if err != nil {
			t.Fatalf("waiter after release: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter not granted after release")
	}
	l.Release()

	l.SetCapacity(0)
	if got := l.Capacity(); got != defaultProbeConcurrency {
		t.Fatalf("capacity with zero setting = %d, want %d", got, defaultProbeConcurrency)
	}
}

func TestProbeLimiterCancellationStressNoSlotLeak(t *testing.T) {
	var l probeLimiter
	l.SetCapacity(2)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := context.Background()
			if i%3 == 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 2*time.Millisecond)
				defer cancel()
			}
			prio := probePriorityLow
			if i%2 == 0 {
				prio = probePriorityHigh
			}
			if err := l.Acquire(ctx, prio); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
			l.Release()
		}(i)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("limiter acquire/release deadlocked under cancellation stress")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active != 0 || len(l.high) != 0 || len(l.low) != 0 {
		t.Fatalf("leaked limiter state: active=%d high=%d low=%d", l.active, len(l.high), len(l.low))
	}
}

// concurrencyTrackingProber records peak concurrent Prober.Probe calls. It is
// used across entry points to verify the global limiter and per-job clamps.
type concurrencyTrackingProber struct {
	cur       atomic.Int32
	max       atomic.Int32
	calls     atomic.Int32
	sleep     time.Duration
	mu        sync.Mutex
	callbacks map[string]ProbeOutcome
}

func newConcurrencyTrackingProber(sleep time.Duration) *concurrencyTrackingProber {
	return &concurrencyTrackingProber{sleep: sleep}
}

func (p *concurrencyTrackingProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.calls.Add(1)
	n := p.cur.Add(1)
	raiseAtomicMax(&p.max, n)
	if p.sleep > 0 {
		time.Sleep(p.sleep)
	}
	p.cur.Add(-1)
	if p.callbacks != nil {
		p.mu.Lock()
		out, ok := p.callbacks[target.Tag]
		p.mu.Unlock()
		if ok {
			out.Target = target
			if out.At.IsZero() {
				out.At = time.Now().UTC()
			}
			return out, nil
		}
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 80, At: time.Now().UTC()}, nil
}

func TestProbeServiceGlobalLimiterAcrossEntryPoints(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy}
	store.settings.ProbeConcurrency = 2

	chainT1 := nodeProbeTestChain(t, store, 1, 2, 4)
	chainT2 := nodeProbeTestChain(t, store, 1, 2, 4)
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	for _, ch := range []domain.Chain{chainT1, chainT2} {
		if err := store.SetChainCandidatesUpdatedAt(ctx, ch.ID, clock.now); err != nil {
			t.Fatal(err)
		}
	}
	// Move chainT2's landing to nk_b and regenerate candidates so both chains
	// have a fixed landing tied to a different tier.
	for i := range store.chains {
		if store.chains[i].ID == chainT2.ID {
			store.chains[i].LandingNodeKey = "nk_b"
		}
	}
	chainT2, err := store.GetChain(ctx, chainT2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replaceNodeChainCandidates(ctx, store, chainT2); err != nil {
		t.Fatal(err)
	}
	if err := store.SetChainCandidatesUpdatedAt(ctx, chainT2.ID, clock.now); err != nil {
		t.Fatal(err)
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	store.quality["nk_b"] = domain.NodeQualityState{NodeKey: "nk_b", Tier: domain.NodeTierHigh}
	store.entries = []domain.Entry{
		{ID: 1, Name: "e1", Mode: domain.EntryModeChain, ChainID: &chainT1.ID},
		{ID: 2, Name: "e2", Mode: domain.EntryModeChain, ChainID: &chainT2.ID},
	}
	wrapped := &lockedMemStore{memStore: store}
	prober := newConcurrencyTrackingProber(5 * time.Millisecond)
	a, err := New(Deps{Clock: clock, Store: wrapped, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	wg.Add(3)
	go func() {
		defer wg.Done()
		errs <- a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal)
	}()
	go func() {
		defer wg.Done()
		errs <- a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierHigh)
	}()
	go func() {
		defer wg.Done()
		_, err := a.Probes.ProbeNodeChain(ctx, chainT1.ID)
		errs <- err
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent probe entry: %v", err)
		}
	}
	if got := a.Probes.limiter.Capacity(); got != 2 {
		t.Fatalf("limiter capacity = %d, want 2 (settings.probe_concurrency)", got)
	}
	if max := prober.max.Load(); max > 2 {
		t.Fatalf("peak concurrent probe calls = %d across entry points, cap 2", max)
	}
	if prober.calls.Load() == 0 {
		t.Fatal("no probe calls executed")
	}
}

func TestProbeAutoChainConcurrencyClamped(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	configs := make([]domain.NodeConfig, 0, 16)
	for i := 0; i < 16; i++ {
		key := domain.NodeKey("nk_" + string(rune('a'+i)))
		configs = append(configs, domain.NodeConfig{
			Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example",
			Port: 443, Country: "JP", SourceIDs: []int64{1},
		})
	}
	store.configs = configs
	store.settings.ProbeConcurrency = 64
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	chain, err := store.CreateChain(ctx, domain.Chain{
		Name: "auto", Enabled: true, Mode: domain.ChainModeAuto,
		MinHops: 1, MaxHops: 2, CandidateLimit: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replaceAutoChainCandidates(ctx, store, chain); err != nil {
		t.Fatal(err)
	}
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) <= 16 {
		t.Fatalf("auto chain candidates = %d, want > 16 to exercise the local clamp", len(cands))
	}
	prober := newConcurrencyTrackingProber(3 * time.Millisecond)
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Probes.ProbeAutoChain(ctx, chain.ID); err != nil {
		t.Fatalf("ProbeAutoChain: %v", err)
	}
	if max := prober.max.Load(); max > 16 {
		t.Fatalf("auto-chain peak concurrency = %d, local clamp is 16", max)
	}
	if got := a.Probes.limiter.Capacity(); got != 64 {
		t.Fatalf("limiter capacity = %d, want 64 from settings", got)
	}
}
