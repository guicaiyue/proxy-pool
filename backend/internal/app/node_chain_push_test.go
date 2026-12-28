package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// basePushEngine implements EngineRuntime, PathHealthSetter and
// NodeChainSelectionEvaluator but NOT PathHealthUpdater, so it exercises the
// fallback path. updatingPushEngine adds incremental path-health merging.
type basePushEngine struct {
	mu          sync.Mutex
	updates     []domain.PathHealthIndex
	sets        []domain.PathHealthIndex
	evaluated   []int64
	transitions map[int64]NodeChainSelectionTransition
	setPolicy   int
	setHealth   int
	applies     int
}

func (e *basePushEngine) BuildSpec(EngineInput) (domain.EngineSpec, error) {
	return domain.EngineSpec{}, nil
}

func (e *basePushEngine) Apply(context.Context, domain.EngineSpec) (EngineStatus, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.applies++
	return EngineStatus{State: EngineStateReady}, nil
}

func (e *basePushEngine) SetPolicy(domain.PolicySnapshot) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.setPolicy++
}

func (e *basePushEngine) SetHealth(domain.HealthIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.setHealth++
}

func (e *basePushEngine) Status() EngineStatus { return EngineStatus{State: EngineStateReady} }
func (e *basePushEngine) Close() error         { return nil }

func (e *basePushEngine) SetPathHealth(index domain.PathHealthIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sets = append(e.sets, index)
}

func (e *basePushEngine) EvaluateNodeChainSelection(chainID int64) (NodeChainSelectionTransition, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evaluated = append(e.evaluated, chainID)
	if tr, ok := e.transitions[chainID]; ok {
		delete(e.transitions, chainID)
		return tr, true
	}
	return NodeChainSelectionTransition{}, false
}

type updatingPushEngine struct {
	*basePushEngine
}

func (e *updatingPushEngine) UpdatePathHealth(index domain.PathHealthIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.updates = append(e.updates, index)
}

type captureBus struct {
	mu          sync.Mutex
	events      []domain.Event
	failPublish bool
}

func (b *captureBus) Publish(_ context.Context, evt domain.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failPublish {
		return errors.New("publish failed")
	}
	evt.Seq = int64(len(b.events) + 1)
	b.events = append(b.events, evt)
	return nil
}

func (b *captureBus) PublishLog(context.Context, domain.LogEntry) {}

func (b *captureBus) Subscribe([]string, int64) (<-chan StreamMessage, func()) {
	ch := make(chan StreamMessage)
	return ch, func() {}
}

func (b *captureBus) LatestSeq() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return int64(len(b.events))
}

func (b *captureBus) snapshot() []domain.Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]domain.Event(nil), b.events...)
}

func pushTestNodeChain(t *testing.T, store *memStore, name string, landing domain.NodeKey, paths ...[]domain.NodeKey) (domain.Chain, []domain.ChainCandidate) {
	t.Helper()
	ctx := context.Background()
	chain, err := store.CreateChain(ctx, domain.Chain{
		Name: name, Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
	})
	if err != nil {
		t.Fatalf("CreateChain %s: %v", name, err)
	}
	cands := make([]domain.ChainCandidate, 0, len(paths))
	for i, hops := range paths {
		cands = append(cands, domain.ChainCandidate{
			ChainID: chain.ID, Slot: i, Hops: hops,
			PathKey: domain.NodeChainPathKey(chain.ID, landing, hops), Active: true,
		})
	}
	// Health-push fixtures only seed candidate rows; they never stamp a refresh
	// time (nil refreshedAt).
	if err := store.ReplaceChainCandidates(ctx, chain.ID, cands, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates %s: %v", name, err)
	}
	return chain, cands
}

func TestPushNodeChainPathHealthIncrementalSingleChain(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	chainA, candsA := pushTestNodeChain(t, store, "node-a", landing,
		[]domain.NodeKey{"nk_a", landing},
		[]domain.NodeKey{landing},
	)
	chainB, candsB := pushTestNodeChain(t, store, "node-b", landing,
		[]domain.NodeKey{"nk_b", landing},
	)
	healthA := map[string]domain.ChainCandidateHealth{
		candsA[0].PathKey: {State: domain.HealthHealthy, EWMAms: 80, Source: "probe"},
		candsA[1].PathKey: {State: domain.HealthDegraded, EWMAms: 200, Source: "probe"},
	}
	if err := store.SetChainCandidateHealthBatch(ctx, chainA.ID, landing, healthA); err != nil {
		t.Fatal(err)
	}
	if err := store.SetChainCandidateHealthBatch(ctx, chainB.ID, landing, map[string]domain.ChainCandidateHealth{
		candsB[0].PathKey: {State: domain.HealthHealthy, EWMAms: 55, Source: "probe"},
	}); err != nil {
		t.Fatal(err)
	}

	trA := NodeChainSelectionTransition{
		ChainID: chainA.ID, LandingNodeKey: landing,
		NewPathKey: candsA[0].PathKey, NewHops: candsA[0].Hops, NewSlot: 0,
		NewState: string(domain.HealthHealthy), Reason: "initial", ToleranceMS: 50,
	}
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{
		transitions: map[int64]NodeChainSelectionTransition{
			chainA.ID: trA,
			// A transition for another chain must never be emitted by this call.
			chainB.ID: {ChainID: chainB.ID, LandingNodeKey: landing, NewPathKey: candsB[0].PathKey, NewState: "healthy", Reason: "initial"},
		},
	}}
	bus := &captureBus{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	if err := a.Catalog.PushNodeChainPathHealth(ctx, chainA.ID); err != nil {
		t.Fatalf("PushNodeChainPathHealth: %v", err)
	}
	engine.mu.Lock()
	if len(engine.updates) != 1 {
		t.Fatalf("UpdatePathHealth calls = %d, want 1", len(engine.updates))
	}
	gotIdx := engine.updates[0]
	if len(gotIdx) != len(healthA) {
		t.Fatalf("pushed index = %+v, want only chain A's %d entries", gotIdx, len(healthA))
	}
	for k, want := range healthA {
		if got := gotIdx[k]; got.State != want.State || got.EWMAms != want.EWMAms {
			t.Fatalf("pushed health[%s] = %+v, want %+v", k, got, want)
		}
	}
	if _, leaked := gotIdx[candsB[0].PathKey]; leaked {
		t.Fatalf("pushed index leaked chain B: %+v", gotIdx)
	}
	if len(engine.sets) != 0 {
		t.Fatalf("incremental push called SetPathHealth %d times", len(engine.sets))
	}
	if engine.setPolicy != 0 || engine.setHealth != 0 || engine.applies != 0 {
		t.Fatalf("push triggered full work: setPolicy=%d setHealth=%d applies=%d", engine.setPolicy, engine.setHealth, engine.applies)
	}
	if len(engine.evaluated) != 1 || engine.evaluated[0] != chainA.ID {
		t.Fatalf("evaluated chains = %v, want [%d]", engine.evaluated, chainA.ID)
	}
	engine.mu.Unlock()

	events := bus.snapshot()
	if len(events) != 1 {
		t.Fatalf("events = %+v, want 1", events)
	}
	evt := events[0]
	if evt.Type != domain.EventChainNodeSwitched {
		t.Fatalf("event type = %q, want %q", evt.Type, domain.EventChainNodeSwitched)
	}
	if evt.Data["chain_id"] != chainA.ID || evt.Data["new_path_key"] != candsA[0].PathKey ||
		evt.Data["reason"] != "initial" || evt.Data["landing_node_key"] != string(landing) {
		t.Fatalf("event data = %+v", evt.Data)
	}

	// A repeated push (same health, no new transition) must not emit a
	// duplicate event and still only evaluates the requested chain.
	if err := a.Catalog.PushNodeChainPathHealth(ctx, chainA.ID); err != nil {
		t.Fatalf("second PushNodeChainPathHealth: %v", err)
	}
	if events = bus.snapshot(); len(events) != 1 {
		t.Fatalf("duplicate events after second push: %+v", events)
	}
	engine.mu.Lock()
	if len(engine.evaluated) != 2 || engine.evaluated[1] != chainA.ID {
		t.Fatalf("evaluated chains after second push = %v", engine.evaluated)
	}
	engine.mu.Unlock()
}

func TestPushNodeChainPathHealthNoTransitionNoEvent(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	chain, cands := pushTestNodeChain(t, store, "node", landing, []domain.NodeKey{"nk_a", landing})
	if err := store.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: {State: domain.HealthHealthy, EWMAms: 90, Source: "probe"},
	}); err != nil {
		t.Fatal(err)
	}
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{}}
	bus := &captureBus{}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	if err := a.Catalog.PushNodeChainPathHealth(ctx, chain.ID); err != nil {
		t.Fatalf("PushNodeChainPathHealth: %v", err)
	}
	if len(bus.snapshot()) != 0 {
		t.Fatalf("events without transition = %+v", bus.snapshot())
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.evaluated) != 1 || engine.evaluated[0] != chain.ID {
		t.Fatalf("evaluated = %v, want [%d]", engine.evaluated, chain.ID)
	}
	if len(engine.updates) != 1 {
		t.Fatalf("updates = %d, want 1", len(engine.updates))
	}
}

func TestPushNodeChainPathHealthPublishFailureIgnored(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	chain, cands := pushTestNodeChain(t, store, "node", landing, []domain.NodeKey{"nk_a", landing})
	if err := store.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: {State: domain.HealthHealthy, EWMAms: 90},
	}); err != nil {
		t.Fatal(err)
	}
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{
		transitions: map[int64]NodeChainSelectionTransition{
			chain.ID: {ChainID: chain.ID, LandingNodeKey: landing, NewPathKey: cands[0].PathKey, NewState: "healthy", Reason: "initial"},
		},
	}}
	bus := &captureBus{failPublish: true}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	if err := a.Catalog.PushNodeChainPathHealth(ctx, chain.ID); err != nil {
		t.Fatalf("publish failure must be ignored, got %v", err)
	}
	if len(bus.snapshot()) != 0 {
		t.Fatalf("failed publish recorded events: %+v", bus.snapshot())
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.evaluated) != 1 || engine.evaluated[0] != chain.ID {
		t.Fatalf("evaluated = %v", engine.evaluated)
	}
}

func TestPushNodeChainPathHealthFallbackWithoutUpdater(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	chainA, candsA := pushTestNodeChain(t, store, "node-a", landing, []domain.NodeKey{"nk_a", landing})
	chainB, candsB := pushTestNodeChain(t, store, "node-b", landing, []domain.NodeKey{"nk_b", landing})
	if err := store.SetChainCandidateHealthBatch(ctx, chainA.ID, landing, map[string]domain.ChainCandidateHealth{
		candsA[0].PathKey: {State: domain.HealthHealthy, EWMAms: 80},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetChainCandidateHealthBatch(ctx, chainB.ID, landing, map[string]domain.ChainCandidateHealth{
		candsB[0].PathKey: {State: domain.HealthHealthy, EWMAms: 70},
	}); err != nil {
		t.Fatal(err)
	}
	engine := &basePushEngine{transitions: map[int64]NodeChainSelectionTransition{
		chainA.ID: {ChainID: chainA.ID, LandingNodeKey: landing, NewPathKey: candsA[0].PathKey, NewState: "healthy", Reason: "initial"},
		chainB.ID: {ChainID: chainB.ID, LandingNodeKey: landing, NewPathKey: candsB[0].PathKey, NewState: "healthy", Reason: "initial"},
	}}
	bus := &captureBus{}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	if err := a.Catalog.PushNodeChainPathHealth(ctx, chainA.ID); err != nil {
		t.Fatalf("PushNodeChainPathHealth fallback: %v", err)
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.sets) != 1 {
		t.Fatalf("fallback SetPathHealth calls = %d, want 1", len(engine.sets))
	}
	full := engine.sets[0]
	if _, ok := full[candsA[0].PathKey]; !ok {
		t.Fatalf("fallback index missing chain A: %+v", full)
	}
	if _, ok := full[candsB[0].PathKey]; !ok {
		t.Fatalf("fallback index missing chain B: %+v", full)
	}
	if len(engine.evaluated) != 1 || engine.evaluated[0] != chainA.ID {
		t.Fatalf("fallback evaluated chains = %v, want only [%d]", engine.evaluated, chainA.ID)
	}
	if engine.setPolicy != 0 || engine.applies != 0 {
		t.Fatalf("fallback triggered full work: setPolicy=%d applies=%d", engine.setPolicy, engine.applies)
	}
	events := bus.snapshot()
	if len(events) != 1 || events[0].Data["chain_id"] != chainA.ID {
		t.Fatalf("fallback events = %+v, want only chain A", events)
	}
}

type missingChainHealthStore struct {
	*memStore
}

func (s *missingChainHealthStore) GetChainCandidateHealth(context.Context, int64) (domain.PathHealthIndex, error) {
	return nil, domain.ErrNotFound
}

func TestPushNodeChainPathHealthMissingChain(t *testing.T) {
	store := &missingChainHealthStore{memStore: newMemStore()}
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{}}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	err = a.Catalog.PushNodeChainPathHealth(context.Background(), 999)
	if code, _ := CodeOf(err); code != CodeNotFound {
		t.Fatalf("missing chain err = %v, want code %s", err, CodeNotFound)
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.updates) != 0 || len(engine.evaluated) != 0 || len(engine.sets) != 0 {
		t.Fatalf("missing chain touched engine: updates=%d evaluated=%d sets=%d", len(engine.updates), len(engine.evaluated), len(engine.sets))
	}
}

func TestPushPathHealthFullRegression(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	chainA, candsA := pushTestNodeChain(t, store, "node-a", landing, []domain.NodeKey{"nk_a", landing})
	chainB, candsB := pushTestNodeChain(t, store, "node-b", landing, []domain.NodeKey{"nk_b", landing})
	if err := store.SetChainCandidateHealthBatch(ctx, chainA.ID, landing, map[string]domain.ChainCandidateHealth{
		candsA[0].PathKey: {State: domain.HealthHealthy, EWMAms: 80},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetChainCandidateHealthBatch(ctx, chainB.ID, landing, map[string]domain.ChainCandidateHealth{
		candsB[0].PathKey: {State: domain.HealthHealthy, EWMAms: 70},
	}); err != nil {
		t.Fatal(err)
	}
	engine := &basePushEngine{transitions: map[int64]NodeChainSelectionTransition{
		chainA.ID: {ChainID: chainA.ID, LandingNodeKey: landing, NewPathKey: candsA[0].PathKey, NewState: "healthy", Reason: "initial"},
		chainB.ID: {ChainID: chainB.ID, LandingNodeKey: landing, NewPathKey: candsB[0].PathKey, NewState: "healthy", Reason: "initial"},
	}}
	bus := &captureBus{}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	// Full push keeps its existing semantics: one SetPathHealth with every
	// chain's health and evaluation of every node chain.
	if err := a.Catalog.PushPathHealth(ctx); err != nil {
		t.Fatalf("PushPathHealth: %v", err)
	}
	engine.mu.Lock()
	if len(engine.sets) != 1 {
		t.Fatalf("PushPathHealth SetPathHealth calls = %d, want 1", len(engine.sets))
	}
	if _, ok := engine.sets[0][candsA[0].PathKey]; !ok {
		t.Fatalf("full index missing chain A: %+v", engine.sets[0])
	}
	if _, ok := engine.sets[0][candsB[0].PathKey]; !ok {
		t.Fatalf("full index missing chain B: %+v", engine.sets[0])
	}
	if len(engine.evaluated) != 2 || engine.evaluated[0] != chainA.ID || engine.evaluated[1] != chainB.ID {
		t.Fatalf("full push evaluated = %v, want both node chains", engine.evaluated)
	}
	engine.mu.Unlock()
	if events := bus.snapshot(); len(events) != 2 {
		t.Fatalf("full push events = %d, want 2", len(events))
	}
}
