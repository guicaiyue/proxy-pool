package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ---- fakes ----------------------------------------------------------------

// reachabilityTestStore is an in-memory Store with the optional reachability
// persistence capability. It embeds tierTestStore so node, profile, settings
// and event behavior come from the shared test fake.
type reachabilityTestStore struct {
	*tierTestStore
	mu    sync.Mutex
	reach map[domain.NodeKey]domain.NodeReachability
	puts  int
}

func newReachabilityTestStore() *reachabilityTestStore {
	return &reachabilityTestStore{
		tierTestStore: newTierTestStore(),
		reach:         map[domain.NodeKey]domain.NodeReachability{},
	}
}

func (s *reachabilityTestStore) GetNodeReachability(_ context.Context, key domain.NodeKey) (domain.NodeReachability, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.reach[key]
	if !ok {
		return domain.NodeReachability{}, false, nil
	}
	cp := rec
	cp.Items = append([]domain.ReachabilityItem(nil), rec.Items...)
	return cp, true, nil
}

func (s *reachabilityTestStore) PutNodeReachability(_ context.Context, rec domain.NodeReachability) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := rec
	cp.Items = append([]domain.ReachabilityItem(nil), rec.Items...)
	s.reach[rec.NodeKey] = cp
	s.puts++
	return nil
}

func (s *reachabilityTestStore) putCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.puts
}

func (s *reachabilityTestStore) record(key domain.NodeKey) (domain.NodeReachability, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.reach[key]
	return rec, ok
}

func (s *reachabilityTestStore) reachEvents() []domain.Event {
	s.tierTestStore.mu.Lock()
	defer s.tierTestStore.mu.Unlock()
	out := make([]domain.Event, 0)
	for _, e := range s.events {
		if e.Type == domain.EventNodeReachabilityChecked {
			out = append(out, e)
		}
	}
	return out
}

func (s *reachabilityTestStore) setProbeConcurrency(n int) {
	s.tierTestStore.mu.Lock()
	defer s.tierTestStore.mu.Unlock()
	s.settings.ProbeConcurrency = n
}

func (s *reachabilityTestStore) setExitIP(key domain.NodeKey, ip string) {
	s.tierTestStore.mu.Lock()
	defer s.tierTestStore.mu.Unlock()
	p := s.profiles[key]
	p.ExitIP = ip
	s.profiles[key] = p
}

func (s *reachabilityTestStore) setNodeCountry(key domain.NodeKey, country string) {
	s.tierTestStore.mu.Lock()
	defer s.tierTestStore.mu.Unlock()
	n := s.nodes[key]
	n.Country = country
	s.nodes[key] = n
}

func (s *reachabilityTestStore) healthWrites() int {
	s.tierTestStore.mu.Lock()
	defer s.tierTestStore.mu.Unlock()
	return len(s.health)
}

// reachabilityTestEngine is a fake EngineRuntime that also reports node
// outbounds, so the service can confirm local conditions without a real engine.
type reachabilityTestEngine struct {
	mu        sync.Mutex
	state     string
	outbounds map[domain.NodeKey]bool
	outErr    error
}

func newReachabilityTestEngine(keys ...domain.NodeKey) *reachabilityTestEngine {
	e := &reachabilityTestEngine{state: EngineStateReady, outbounds: map[domain.NodeKey]bool{}}
	for _, k := range keys {
		e.outbounds[k] = true
	}
	return e
}

func (e *reachabilityTestEngine) BuildSpec(EngineInput) (domain.EngineSpec, error) {
	return domain.EngineSpec{}, nil
}

func (e *reachabilityTestEngine) Apply(context.Context, domain.EngineSpec) (EngineStatus, error) {
	return e.Status(), nil
}

func (e *reachabilityTestEngine) SetPolicy(domain.PolicySnapshot) {}
func (e *reachabilityTestEngine) SetHealth(domain.HealthIndex)    {}
func (e *reachabilityTestEngine) Close() error                    { return nil }

func (e *reachabilityTestEngine) Status() EngineStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	return EngineStatus{State: e.state}
}

func (e *reachabilityTestEngine) NodeOutbounds() (map[domain.NodeKey]bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.outErr != nil {
		return nil, e.outErr
	}
	out := make(map[domain.NodeKey]bool, len(e.outbounds))
	for k, v := range e.outbounds {
		out[k] = v
	}
	return out, nil
}

func (e *reachabilityTestEngine) setState(state string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.state = state
}

func (e *reachabilityTestEngine) setOutbound(key domain.NodeKey, present bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if present {
		e.outbounds[key] = true
	} else {
		delete(e.outbounds, key)
	}
}

// reachabilityTestProber is a fake Prober with the optional per-target
// reachability capability. It never touches the network.
type reachabilityTestProber struct {
	mu          sync.Mutex
	calls       map[domain.NodeKey]int
	targetCalls map[string]int
	targetURLs  map[string]string
	status      map[string]domain.ReachabilityStatus
	block       <-chan struct{}
	active      int
	maxActive   int
	err         error
}

func newReachabilityTestProber() *reachabilityTestProber {
	return &reachabilityTestProber{
		calls:       map[domain.NodeKey]int{},
		targetCalls: map[string]int{},
		targetURLs:  map[string]string{},
		status:      map[string]domain.ReachabilityStatus{},
	}
}

func (p *reachabilityTestProber) Probe(_ context.Context, _ ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	return ProbeOutcome{}, errors.New("reachability test prober: Probe is not used")
}

func (p *reachabilityTestProber) ProbeReachabilityTarget(ctx context.Context, key domain.NodeKey, target domain.ReachabilityTarget) (domain.ReachabilityItem, error) {
	p.mu.Lock()
	p.calls[key]++
	p.targetCalls[target.Key]++
	p.targetURLs[target.Key] = target.URL
	p.active++
	if p.active > p.maxActive {
		p.maxActive = p.active
	}
	block := p.block
	status := p.status[target.Key]
	err := p.err
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.active--
		p.mu.Unlock()
	}()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return domain.ReachabilityItem{}, ctx.Err()
		}
	}
	if err != nil {
		return domain.ReachabilityItem{Target: target.Key, Name: target.Name}, err
	}
	if status == "" {
		status = domain.ReachabilityPass
	}
	code := 401
	latency := int64(120)
	return domain.ReachabilityItem{
		Target:     target.Key,
		Name:       target.Name,
		Status:     status,
		HTTPStatus: &code,
		LatencyMS:  &latency,
		Message:    "expected response",
		CFRay:      "ray-" + target.Key,
	}, nil
}

func (p *reachabilityTestProber) setBlock(ch <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.block = ch
}

func (p *reachabilityTestProber) setError(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.err = err
}

func (p *reachabilityTestProber) setStatus(target string, status domain.ReachabilityStatus) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.status[target] = status
}

func (p *reachabilityTestProber) nodeCalls(key domain.NodeKey) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[key]
}

func (p *reachabilityTestProber) urlsByKey() map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]string, len(p.targetURLs))
	for k, v := range p.targetURLs {
		out[k] = v
	}
	return out
}

func (p *reachabilityTestProber) totalCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, v := range p.calls {
		n += v
	}
	return n
}

func (p *reachabilityTestProber) peakActive() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.maxActive
}

// ---- helpers --------------------------------------------------------------

func newReachabilityTestApp(t *testing.T, store *reachabilityTestStore, prober *reachabilityTestProber, engine *reachabilityTestEngine, clock Clock) *App {
	t.Helper()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if a.Reachability == nil {
		t.Fatal("App.Reachability is nil, want the capability wired")
	}
	return a
}

func waitForReach(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func limiterActive(l *probeLimiter) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active
}

func seedReachabilityNode(store *reachabilityTestStore, key domain.NodeKey, disabled bool) {
	store.addNode(key, disabled)
	store.setProfile(key, 90)
}

// ---- tests ----------------------------------------------------------------

func TestReachabilityCheckPersistsOnceAndPublishesOnce(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	rec, err := a.Reachability.Check(context.Background(), "nk_a", false)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if rec.NodeKey != "nk_a" || rec.Status != domain.ReachabilityPass {
		t.Fatalf("record = %+v", rec)
	}
	if len(rec.Items) != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("items = %d, want %d built-in targets", len(rec.Items), len(domain.DefaultReachabilityTargets()))
	}
	if !rec.CheckedAt.Equal(start) {
		t.Fatalf("checked_at = %s, want %s", rec.CheckedAt, start)
	}
	if rec.ExitIP != "198.51.100.10" || rec.ExitCountry != "JP" {
		t.Fatalf("exit = %q/%q, want the node's known exit", rec.ExitIP, rec.ExitCountry)
	}
	if prober.totalCalls() != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("target probes = %d, want %d", prober.totalCalls(), len(domain.DefaultReachabilityTargets()))
	}
	if got := store.putCount(); got != 1 {
		t.Fatalf("store writes = %d, want 1", got)
	}
	events := store.reachEvents()
	if len(events) != 1 {
		t.Fatalf("reachability events = %d, want 1", len(events))
	}
	data := events[0].Data
	if data["node_key"] != "nk_a" || data["status"] != "pass" {
		t.Fatalf("event payload = %v", data)
	}
	if _, ok := data["checked_at"].(time.Time); !ok {
		t.Fatalf("event payload checked_at = %T, want time.Time", data["checked_at"])
	}

	got, ok, err := a.Reachability.Get(context.Background(), "nk_a")
	if err != nil || !ok {
		t.Fatalf("Get: ok=%v err=%v", ok, err)
	}
	if got.Status != domain.ReachabilityPass || !got.CheckedAt.Equal(start) {
		t.Fatalf("Get record = %+v", got)
	}
	// The check is read-only for node state: no health write, no quality row.
	if store.healthWrites() != 0 {
		t.Fatalf("health writes = %d, want 0", store.healthWrites())
	}
	store.tierTestStore.mu.Lock()
	qualityRows := len(store.quality)
	store.tierTestStore.mu.Unlock()
	if qualityRows != 0 {
		t.Fatalf("quality rows = %d, want 0", qualityRows)
	}
}

func TestReachabilityTTLReusesPersistedResultAcrossRestart(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	first, err := a.Reachability.Check(context.Background(), "nk_a", false)
	if err != nil {
		t.Fatalf("first Check: %v", err)
	}

	// A fresh service instance (process restart) reads the same store and
	// reuses the persisted result inside the 600s window.
	clock.Advance(599 * time.Second)
	restarted := newReachabilityTestApp(t, store, prober, engine, clock)
	reused, err := restarted.Reachability.Check(context.Background(), "nk_a", false)
	if err != nil {
		t.Fatalf("reused Check: %v", err)
	}
	if !reused.CheckedAt.Equal(first.CheckedAt) || reused.Status != first.Status {
		t.Fatalf("reused record = %+v, want %+v", reused, first)
	}
	if prober.totalCalls() != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("target probes after reuse = %d, want %d (no new probe)", prober.totalCalls(), len(domain.DefaultReachabilityTargets()))
	}
	if store.putCount() != 1 || len(store.reachEvents()) != 1 {
		t.Fatalf("reuse wrote store=%d events=%d, want 1/1", store.putCount(), len(store.reachEvents()))
	}

	// At exactly 600s the result is stale and a real check runs again.
	clock.Advance(time.Second)
	fresh, err := restarted.Reachability.Check(context.Background(), "nk_a", false)
	if err != nil {
		t.Fatalf("expired Check: %v", err)
	}
	if !fresh.CheckedAt.After(first.CheckedAt) {
		t.Fatalf("checked_at did not advance: %s", fresh.CheckedAt)
	}
	if want := 2 * len(domain.DefaultReachabilityTargets()); prober.totalCalls() != want {
		t.Fatalf("target probes after expiry = %d, want %d", prober.totalCalls(), want)
	}
	if store.putCount() != 2 || len(store.reachEvents()) != 2 {
		t.Fatalf("expired check wrote store=%d events=%d, want 2/2", store.putCount(), len(store.reachEvents()))
	}
}

func TestReachabilityForceBypassesCacheButRespectsCooldown(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)
	ctx := context.Background()

	if _, err := a.Reachability.Check(ctx, "nk_a", false); err != nil {
		t.Fatalf("initial Check: %v", err)
	}

	// Plain request inside the TTL: reused, no new probe.
	clock.Advance(2 * time.Second)
	if _, err := a.Reachability.Check(ctx, "nk_a", false); err != nil {
		t.Fatalf("cached Check: %v", err)
	}
	if prober.totalCalls() != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("target probes = %d, want %d", prober.totalCalls(), len(domain.DefaultReachabilityTargets()))
	}

	// force inside the 10s start cooldown: rejected with a retryable error,
	// nothing probed, written or published.
	_, err := a.Reachability.Check(ctx, "nk_a", true)
	if err == nil {
		t.Fatal("forced Check inside cooldown succeeded, want conflict")
	}
	if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("cooldown code = %q, want %q", code, CodeConflict)
	}
	if prober.totalCalls() != len(domain.DefaultReachabilityTargets()) || store.putCount() != 1 || len(store.reachEvents()) != 1 {
		t.Fatalf("cooldown did work: probes=%d puts=%d events=%d", prober.totalCalls(), store.putCount(), len(store.reachEvents()))
	}

	// After 10s the forced check may start again.
	clock.Advance(8 * time.Second)
	rec, err := a.Reachability.Check(ctx, "nk_a", true)
	if err != nil {
		t.Fatalf("forced Check after cooldown: %v", err)
	}
	if !rec.CheckedAt.Equal(start.Add(10 * time.Second)) {
		t.Fatalf("checked_at = %s, want %s", rec.CheckedAt, start.Add(10*time.Second))
	}
	if want := 2 * len(domain.DefaultReachabilityTargets()); prober.totalCalls() != want || store.putCount() != 2 || len(store.reachEvents()) != 2 {
		t.Fatalf("forced check: probes=%d puts=%d events=%d", prober.totalCalls(), store.putCount(), len(store.reachEvents()))
	}
}

func TestReachabilitySingleFlightProbesOnce(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	block := make(chan struct{})
	prober.setBlock(block)
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	const callers = 6
	var ready sync.WaitGroup
	ready.Add(callers)
	startGate := make(chan struct{})
	results := make([]domain.NodeReachability, callers)
	errs := make([]error, callers)
	var done sync.WaitGroup
	done.Add(callers)
	for i := 0; i < callers; i++ {
		go func(i int) {
			defer done.Done()
			ready.Done()
			<-startGate
			results[i], errs[i] = a.Reachability.Check(context.Background(), "nk_a", false)
		}(i)
	}
	ready.Wait()
	close(startGate)
	waitForReach(t, "the leader to enter the prober", func() bool { return prober.nodeCalls("nk_a") > 0 })
	time.Sleep(30 * time.Millisecond)
	close(block)
	done.Wait()

	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d: %v", i, errs[i])
		}
		if !results[i].CheckedAt.Equal(start) || results[i].Status != domain.ReachabilityPass {
			t.Fatalf("caller %d result = %+v", i, results[i])
		}
	}
	if prober.totalCalls() != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("target probes = %d, want one round of 4", prober.totalCalls())
	}
	if store.putCount() != 1 || len(store.reachEvents()) != 1 {
		t.Fatalf("puts=%d events=%d, want 1/1", store.putCount(), len(store.reachEvents()))
	}
}

func TestReachabilityDifferentNodesProbeIndependently(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	seedReachabilityNode(store, "nk_b", false)
	prober := newReachabilityTestProber()
	block := make(chan struct{})
	prober.setBlock(block)
	engine := newReachabilityTestEngine("nk_a", "nk_b")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, key := range []domain.NodeKey{"nk_a", "nk_b"} {
		wg.Add(1)
		go func(i int, key domain.NodeKey) {
			defer wg.Done()
			_, errs[i] = a.Reachability.Check(context.Background(), key, false)
		}(i, key)
	}
	waitForReach(t, "both nodes to enter the prober", func() bool {
		return prober.nodeCalls("nk_a") > 0 && prober.nodeCalls("nk_b") > 0
	})
	close(block)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("node %d: %v", i, err)
		}
	}
	if want := len(domain.DefaultReachabilityTargets()); prober.nodeCalls("nk_a") != want || prober.nodeCalls("nk_b") != want {
		t.Fatalf("per-node target probes = %d/%d, want %d/%d", prober.nodeCalls("nk_a"), prober.nodeCalls("nk_b"), len(domain.DefaultReachabilityTargets()), len(domain.DefaultReachabilityTargets()))
	}
	if store.putCount() != 2 || len(store.reachEvents()) != 2 {
		t.Fatalf("puts=%d events=%d, want 2/2", store.putCount(), len(store.reachEvents()))
	}
	for _, key := range []domain.NodeKey{"nk_a", "nk_b"} {
		if _, ok := store.record(key); !ok {
			t.Fatalf("missing persisted result for %s", key)
		}
	}
}

func TestReachabilityCanceledCheckReleasesSlotAndPersistsNothing(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	block := make(chan struct{})
	prober.setBlock(block)
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := a.Reachability.Check(ctx, "nk_a", false)
		errCh <- err
	}()
	waitForReach(t, "the probe to start", func() bool { return prober.nodeCalls("nk_a") > 0 })
	cancel()
	err := <-errCh
	if err == nil {
		t.Fatal("canceled Check succeeded, want an error")
	}
	if code, _ := CodeOf(err); code != CodeOperationFailed {
		t.Fatalf("canceled code = %q, want %q", code, CodeOperationFailed)
	}
	if store.putCount() != 0 || len(store.reachEvents()) != 0 {
		t.Fatalf("canceled check wrote puts=%d events=%d, want 0/0", store.putCount(), len(store.reachEvents()))
	}
	if active := limiterActive(&a.Probes.limiter); active != 0 {
		t.Fatalf("limiter slots still held after cancel = %d, want 0", active)
	}
	if prober.peakActive() > reachabilityTargetConcurrency {
		t.Fatalf("peak concurrency = %d, cap %d", prober.peakActive(), reachabilityTargetConcurrency)
	}

	// The canceled probe still counts as a start, so an immediate retry is in
	// cooldown; after the cooldown a normal check succeeds.
	if _, err := a.Reachability.Check(context.Background(), "nk_a", false); err == nil {
		t.Fatal("immediate retry after cancel succeeded, want cooldown conflict")
	}
	clock.Advance(reachabilityStartCooldown)
	prober.setBlock(nil)
	close(block)
	if _, err := a.Reachability.Check(context.Background(), "nk_a", false); err != nil {
		t.Fatalf("Check after cooldown: %v", err)
	}
	if store.putCount() != 1 || len(store.reachEvents()) != 1 {
		t.Fatalf("puts=%d events=%d, want 1/1", store.putCount(), len(store.reachEvents()))
	}
}

func TestReachabilityCanceledFollowerDoesNotCancelLeader(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	block := make(chan struct{})
	prober.setBlock(block)
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	leaderErr := make(chan error, 1)
	go func() {
		_, err := a.Reachability.Check(context.Background(), "nk_a", false)
		leaderErr <- err
	}()
	waitForReach(t, "the leader to enter the prober", func() bool { return prober.nodeCalls("nk_a") > 0 })

	followerCtx, cancelFollower := context.WithCancel(context.Background())
	followerErr := make(chan error, 1)
	go func() {
		_, err := a.Reachability.Check(followerCtx, "nk_a", false)
		followerErr <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancelFollower()
	if err := <-followerErr; err == nil {
		t.Fatal("canceled follower succeeded, want an error")
	}
	close(block)
	if err := <-leaderErr; err != nil {
		t.Fatalf("leader failed after follower cancel: %v", err)
	}
	if store.putCount() != 1 || len(store.reachEvents()) != 1 {
		t.Fatalf("puts=%d events=%d, want 1/1", store.putCount(), len(store.reachEvents()))
	}
}

func TestReachabilityNodeMissingIsNotFound(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine()
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	if _, err := a.Reachability.Check(context.Background(), "nk_missing", false); err == nil {
		t.Fatal("Check on missing node succeeded, want not_found")
	} else if code, _ := CodeOf(err); code != CodeNotFound {
		t.Fatalf("code = %q, want %q", code, CodeNotFound)
	}
	if _, ok, err := a.Reachability.Get(context.Background(), "nk_missing"); err == nil || ok {
		t.Fatalf("Get on missing node: ok=%v err=%v, want not_found error", ok, err)
	} else if code, _ := CodeOf(err); code != CodeNotFound {
		t.Fatalf("Get code = %q, want %q", code, CodeNotFound)
	}
	if prober.totalCalls() != 0 || store.putCount() != 0 {
		t.Fatalf("missing node probed=%d wrote=%d", prober.totalCalls(), store.putCount())
	}
}

func TestReachabilityDisabledNodeUnavailableButKeepsLastResult(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	seedReachabilityNode(store, "nk_disabled", true)
	prober := newReachabilityTestProber()
	// The engine still carries the disabled node's outbound (the disable has
	// not rebuilt the generation yet). The manual check must still refuse it
	// locally and send no request.
	engine := newReachabilityTestEngine("nk_a", "nk_disabled")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	first, err := a.Reachability.Check(context.Background(), "nk_a", false)
	if err != nil {
		t.Fatalf("Check nk_a: %v", err)
	}
	callsBefore := prober.totalCalls()
	putsBefore := store.putCount()
	clock.Advance(reachabilityStartCooldown)
	if _, err := a.Reachability.Check(context.Background(), "nk_disabled", false); err == nil {
		t.Fatal("Check disabled node succeeded")
	} else if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("Check disabled node code = %q, want %q (err=%v)", code, CodeTargetUnavailable, err)
	}
	if prober.totalCalls() != callsBefore || store.putCount() != putsBefore {
		t.Fatalf("disabled check probed/wrote: calls %d->%d puts %d->%d", callsBefore, prober.totalCalls(), putsBefore, store.putCount())
	}

	// Disabling a node after a check keeps the previous result readable, but
	// a new check is refused locally without target requests.
	store.tierTestStore.mu.Lock()
	n := store.nodes["nk_a"]
	n.Disabled = true
	store.nodes["nk_a"] = n
	store.tierTestStore.mu.Unlock()
	if _, err := a.Reachability.Check(context.Background(), "nk_a", true); err == nil {
		t.Fatal("Check on newly disabled node succeeded")
	} else if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("Check newly disabled node code = %q, want %q (err=%v)", code, CodeTargetUnavailable, err)
	}
	if prober.totalCalls() != callsBefore {
		t.Fatalf("newly disabled check probed: calls %d->%d", callsBefore, prober.totalCalls())
	}
	got, ok, err := a.Reachability.Get(context.Background(), "nk_a")
	if err != nil || !ok {
		t.Fatalf("Get disabled node: ok=%v err=%v", ok, err)
	}
	if !got.CheckedAt.Equal(first.CheckedAt) {
		t.Fatalf("disabled node result changed: %+v", got)
	}
}

func TestReachabilityLocalConditionsUnavailable(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)
	ctx := context.Background()

	cases := []struct {
		name   string
		break_ func()
		fix    func()
	}{
		{
			name:   "engine not ready",
			break_: func() { engine.setState(EngineStateEmpty) },
			fix:    func() { engine.setState(EngineStateReady) },
		},
		{
			name:   "node has no outbound",
			break_: func() { engine.setOutbound("nk_a", false) },
			fix:    func() { engine.setOutbound("nk_a", true) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseCalls := prober.totalCalls()
			basePuts := store.putCount()
			baseEvents := len(store.reachEvents())
			tc.break_()
			// force bypasses a result cached by the previous case; the refusal
			// must happen before any request, so nothing is probed or written.
			_, err := a.Reachability.Check(ctx, "nk_a", true)
			if err == nil {
				t.Fatal("Check succeeded, want target_unavailable")
			}
			if code, _ := CodeOf(err); code != CodeTargetUnavailable {
				t.Fatalf("code = %q, want %q", code, CodeTargetUnavailable)
			}
			if prober.totalCalls() != baseCalls {
				t.Fatalf("target probes = %d, want %d (no direct fallback)", prober.totalCalls(), baseCalls)
			}
			if store.putCount() != basePuts || len(store.reachEvents()) != baseEvents {
				t.Fatalf("wrote puts=%d events=%d, want %d/%d", store.putCount(), len(store.reachEvents()), basePuts, baseEvents)
			}
			// A refused check sent no request, so fixing the engine allows an
			// immediate retry without waiting for the cooldown.
			tc.fix()
			if _, err := a.Reachability.Check(ctx, "nk_a", true); err != nil {
				t.Fatalf("Check after fix: %v", err)
			}
			if want := baseCalls + len(domain.DefaultReachabilityTargets()); prober.totalCalls() != want {
				t.Fatalf("target probes after fix = %d, want %d", prober.totalCalls(), want)
			}
			if store.putCount() != basePuts+1 || len(store.reachEvents()) != baseEvents+1 {
				t.Fatalf("puts=%d events=%d, want %d/%d", store.putCount(), len(store.reachEvents()), basePuts+1, baseEvents+1)
			}
			clock.Advance(reachabilityStartCooldown)
		})
	}
}

func TestReachabilityExitChangeMarksResultStale(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)
	ctx := context.Background()

	first, err := a.Reachability.Check(ctx, "nk_a", false)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if first.Stale || first.StaleReason != "" {
		t.Fatalf("fresh result marked stale: %+v", first)
	}
	got, ok, err := a.Reachability.Get(ctx, "nk_a")
	if err != nil || !ok {
		t.Fatalf("Get before change: ok=%v err=%v", ok, err)
	}
	if got.Stale || got.StaleReason != "" {
		t.Fatalf("current result marked stale: %+v", got)
	}

	// Exit IP moves: the result is still returned, but marked stale so the
	// panel can show it next to a "re-check recommended" hint.
	store.setExitIP("nk_a", "203.0.113.7")
	stale, ok, err := a.Reachability.Get(ctx, "nk_a")
	if err != nil || !ok {
		t.Fatalf("Get after exit IP change: ok=%v err=%v, want ok=true", ok, err)
	}
	if !stale.Stale || stale.StaleReason != domain.ReachabilityStaleExitChanged {
		t.Fatalf("stale markers = %v/%q, want true/%q", stale.Stale, stale.StaleReason, domain.ReachabilityStaleExitChanged)
	}
	if !stale.CheckedAt.Equal(first.CheckedAt) || len(stale.Items) != len(domain.DefaultReachabilityTargets()) || stale.Status != first.Status {
		t.Fatalf("stale record lost its measured content: %+v", stale)
	}

	// A stale record never counts as a cache hit: inside the start cooldown the
	// check is refused instead of returning the stale record as if it were new.
	if _, err := a.Reachability.Check(ctx, "nk_a", false); err == nil {
		t.Fatal("Check inside the cooldown succeeded, want conflict")
	} else if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("cooldown code = %q, want %q", code, CodeConflict)
	}
	if prober.totalCalls() != len(domain.DefaultReachabilityTargets()) || store.putCount() != 1 || len(store.reachEvents()) != 1 {
		t.Fatalf("cooldown did work: probes=%d puts=%d events=%d", prober.totalCalls(), store.putCount(), len(store.reachEvents()))
	}

	// After the cooldown the non-forced check probes again although the TTL has
	// not expired, and the new record is current.
	clock.Advance(reachabilityStartCooldown)
	rec, err := a.Reachability.Check(ctx, "nk_a", false)
	if err != nil {
		t.Fatalf("Check after exit change: %v", err)
	}
	if rec.ExitIP != "203.0.113.7" || rec.Stale {
		t.Fatalf("re-checked record = %+v", rec)
	}
	if want := 2 * len(domain.DefaultReachabilityTargets()); prober.totalCalls() != want || store.putCount() != 2 || len(store.reachEvents()) != 2 {
		t.Fatalf("probes=%d puts=%d events=%d, want %d/2/2", prober.totalCalls(), store.putCount(), len(store.reachEvents()), want)
	}
	current, ok, err := a.Reachability.Get(ctx, "nk_a")
	if err != nil || !ok {
		t.Fatalf("Get after re-check: ok=%v err=%v", ok, err)
	}
	if current.Stale || current.StaleReason != "" {
		t.Fatalf("re-checked result still stale: %+v", current)
	}

	// The routed exit country also marks the result stale.
	store.setNodeCountry("nk_a", "US")
	afterCountry, ok, err := a.Reachability.Get(ctx, "nk_a")
	if err != nil || !ok {
		t.Fatalf("Get after country change: ok=%v err=%v, want ok=true", ok, err)
	}
	if !afterCountry.Stale || afterCountry.StaleReason != domain.ReachabilityStaleExitChanged {
		t.Fatalf("country change markers = %v/%q, want true/%q", afterCountry.Stale, afterCountry.StaleReason, domain.ReachabilityStaleExitChanged)
	}
}

func TestReachabilityUsesBuiltInTargetsByDefault(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	if _, err := a.Reachability.Check(context.Background(), "nk_a", false); err != nil {
		t.Fatalf("Check: %v", err)
	}
	urls := prober.urlsByKey()
	if want := len(domain.DefaultReachabilityTargets()); len(urls) != want {
		t.Fatalf("probed targets = %d, want %d", len(urls), want)
	}
	for _, target := range domain.DefaultReachabilityTargets() {
		if urls[target.Key] != target.URL {
			t.Fatalf("target %s url = %q, want built-in %q", target.Key, urls[target.Key], target.URL)
		}
	}
}

func TestReachabilityUsesInjectedTargets(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine("nk_a")

	// e2e/local runs replace only the URLs; the built-in keys stay so the
	// aggregate and the classifier still describe the built-in AI entries.
	injected := domain.DefaultReachabilityTargets()
	for i := range injected {
		injected[i].URL = "http://127.0.0.1:18080/" + injected[i].Key
	}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine, ReachabilityTargets: injected})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if a.Reachability == nil {
		t.Fatal("App.Reachability is nil with the capability wired")
	}
	if _, err := a.Reachability.Check(context.Background(), "nk_a", false); err != nil {
		t.Fatalf("Check: %v", err)
	}
	urls := prober.urlsByKey()
	if len(urls) != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("probed targets = %d, want %d", len(urls), len(domain.DefaultReachabilityTargets()))
	}
	for _, target := range injected {
		if urls[target.Key] != target.URL {
			t.Fatalf("target %s url = %q, want injected %q", target.Key, urls[target.Key], target.URL)
		}
	}
}

func TestReachabilityPartialResultsAggregateToWorst(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	prober.setStatus("openai", domain.ReachabilityPass)
	prober.setStatus("anthropic", domain.ReachabilityWarn)
	prober.setStatus("gemini", domain.ReachabilityChallenge)
	prober.setStatus("grok", domain.ReachabilityPass)
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	rec, err := a.Reachability.Check(context.Background(), "nk_a", false)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if rec.Status != domain.ReachabilityChallenge {
		t.Fatalf("aggregate = %q, want challenge", rec.Status)
	}
	if len(rec.Items) != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("items = %d, want %d", len(rec.Items), len(domain.DefaultReachabilityTargets()))
	}
}

func TestReachabilityTargetErrorsAreUnknownNotFail(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	prober.setError(errors.New("local prober failure"))
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	rec, err := a.Reachability.Check(context.Background(), "nk_a", false)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if rec.Status != domain.ReachabilityUnknown {
		t.Fatalf("aggregate = %q, want unknown", rec.Status)
	}
	for _, item := range rec.Items {
		if item.Status != domain.ReachabilityUnknown {
			t.Fatalf("item %s status = %q, want unknown", item.Target, item.Status)
		}
		if item.Message == "" {
			t.Fatalf("item %s has no message", item.Target)
		}
	}
}

func TestProbeNodeTargetsUsesLimiterSlots(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	store.setProbeConcurrency(1)
	prober := newReachabilityTestProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	items, err := a.Probes.ProbeNodeTargets(context.Background(), "nk_a", domain.DefaultReachabilityTargets(), reachabilityTargetConcurrency)
	if err != nil {
		t.Fatalf("ProbeNodeTargets: %v", err)
	}
	if len(items) != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("items = %d, want %d", len(items), len(domain.DefaultReachabilityTargets()))
	}
	if peak := prober.peakActive(); peak != 1 {
		t.Fatalf("peak concurrent target requests = %d, want 1 with ProbeConcurrency=1", peak)
	}
	if prober.totalCalls() != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("target calls = %d, want %d", prober.totalCalls(), len(domain.DefaultReachabilityTargets()))
	}
	if active := limiterActive(&a.Probes.limiter); active != 0 {
		t.Fatalf("limiter slots still held = %d, want 0", active)
	}
	if cap := a.Probes.limiter.Capacity(); cap != 1 {
		t.Fatalf("limiter capacity = %d, want 1 from settings", cap)
	}
}

func TestProbeNodeTargetsCapsConcurrencyAtThree(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	store.setProbeConcurrency(8)
	prober := newReachabilityTestProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	// Ask for more than the cap: the service must clamp to three.
	items, err := a.Probes.ProbeNodeTargets(context.Background(), "nk_a", domain.DefaultReachabilityTargets(), 8)
	if err != nil {
		t.Fatalf("ProbeNodeTargets: %v", err)
	}
	if len(items) != len(domain.DefaultReachabilityTargets()) || prober.totalCalls() != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("items=%d calls=%d, want %d/%d", len(items), prober.totalCalls(), len(domain.DefaultReachabilityTargets()), len(domain.DefaultReachabilityTargets()))
	}
	if peak := prober.peakActive(); peak > reachabilityTargetConcurrency {
		t.Fatalf("peak concurrent target requests = %d, cap %d", peak, reachabilityTargetConcurrency)
	}
}

func TestProbeNodeTargetsWithoutCapability(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	prober := newScriptedNodeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	_, err = a.Probes.ProbeNodeTargets(context.Background(), "nk_a", domain.DefaultReachabilityTargets(), reachabilityTargetConcurrency)
	if err == nil {
		t.Fatal("ProbeNodeTargets succeeded without the capability")
	}
	if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("code = %q, want %q", code, CodeTargetUnavailable)
	}
}

func TestAppReachabilityCapabilityWiring(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	engine := newReachabilityTestEngine("nk_a")

	// Store without the reachability persistence capability.
	plainStore := newTierTestStore()
	a, err := New(Deps{Clock: clock, Store: plainStore, Prober: newReachabilityTestProber(), Engine: engine})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if a.Reachability != nil {
		t.Fatal("App.Reachability is wired without a reachability store")
	}

	// Prober without the per-target reachability capability.
	store := newReachabilityTestStore()
	a, err = New(Deps{Clock: clock, Store: store, Prober: newScriptedNodeProber(), Engine: engine})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if a.Reachability != nil {
		t.Fatal("App.Reachability is wired without a reachability prober")
	}

	// Engine runtime without the outbound source capability.
	a, err = New(Deps{Clock: clock, Store: store, Prober: newReachabilityTestProber(), Engine: &fakeEngine{}})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if a.Reachability != nil {
		t.Fatal("App.Reachability is wired without an engine outbound source")
	}

	// All capabilities present.
	a, err = New(Deps{Clock: clock, Store: store, Prober: newReachabilityTestProber(), Engine: engine})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if a.Reachability == nil {
		t.Fatal("App.Reachability is nil with all capabilities present")
	}
}

// TestReachabilityCheckLocalPolicyInterruptionKeepsPreviousResult: a target
// refused locally at dial time (for example the node was disabled mid-check)
// aborts the whole batch with target_unavailable; the previous completed result
// and timestamp stay intact and no second completion event is published. This
// holds regardless of whether the node is re-enabled before completion.
func TestReachabilityCheckLocalPolicyInterruptionKeepsPreviousResult(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newReachabilityTestStore()
	seedReachabilityNode(store, "nk_a", false)
	prober := newReachabilityTestProber()
	engine := newReachabilityTestEngine("nk_a")
	a := newReachabilityTestApp(t, store, prober, engine, clock)

	first, err := a.Reachability.Check(context.Background(), "nk_a", false)
	if err != nil {
		t.Fatalf("first Check: %v", err)
	}
	if first.Status != domain.ReachabilityPass {
		t.Fatalf("first status = %q, want pass", first.Status)
	}
	clock.Advance(reachabilityStartCooldown + 5*time.Second)
	callsBefore := prober.totalCalls()
	prober.setError(NewError(CodeTargetUnavailable, "node became disabled at dial"))
	if _, err := a.Reachability.Check(context.Background(), "nk_a", true); err == nil {
		t.Fatal("local policy interruption succeeded")
	} else if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("interruption code = %q, want %q (err=%v)", code, CodeTargetUnavailable, err)
	}
	if prober.totalCalls() == callsBefore {
		t.Fatal("forced check did not attempt any target before hitting the local refusal")
	}
	got, ok, err := a.Reachability.Get(context.Background(), "nk_a")
	if err != nil || !ok {
		t.Fatalf("Get after interruption: ok=%v err=%v", ok, err)
	}
	if got.Status != first.Status || !got.CheckedAt.Equal(first.CheckedAt) {
		t.Fatalf("interruption overwrote previous result: before=%+v after=%+v", first, got)
	}
	if events := store.reachEvents(); len(events) != 1 {
		t.Fatalf("completion events = %d, want 1 (no event on local interruption)", len(events))
	}

	// Re-enable and run a clean check: only then does a new result and event
	// get committed.
	prober.setError(nil)
	clock.Advance(reachabilityStartCooldown + 5*time.Second)
	next, err := a.Reachability.Check(context.Background(), "nk_a", true)
	if err != nil {
		t.Fatalf("clean Check after interruption: %v", err)
	}
	if next.CheckedAt.Equal(first.CheckedAt) || next.Status != domain.ReachabilityPass {
		t.Fatalf("clean check = %+v, want new pass after %v", next, first.CheckedAt)
	}
	if events := store.reachEvents(); len(events) != 2 {
		t.Fatalf("completion events after clean check = %d, want 2", len(events))
	}
}
