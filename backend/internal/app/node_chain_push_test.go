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
// NodeAccessSelectionEvaluator but NOT PathHealthUpdater, so it exercises the
// fallback path. updatingPushEngine adds incremental path-health merging.
type basePushEngine struct {
	mu          sync.Mutex
	updates     []domain.PathHealthIndex
	sets        []domain.PathHealthIndex
	evaluated   []domain.NodeKey
	transitions map[domain.NodeKey]NodeAccessSelectionTransition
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

func (e *basePushEngine) EvaluateNodeAccessSelection(landing domain.NodeKey) (NodeAccessSelectionTransition, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evaluated = append(e.evaluated, landing)
	if tr, ok := e.transitions[landing]; ok {
		delete(e.transitions, landing)
		return tr, true
	}
	return NodeAccessSelectionTransition{}, false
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

// pushTestNodeChain creates one landing row with the given active paths and
// returns the created landing plus the materialized paths in the caller's
// order. The landing is identified by its node key now, so the legacy `name`
// positional argument is retained only to keep the call shape stable and is
// ignored.
func pushTestNodeChain(t *testing.T, store *memStore, _ string, landing domain.NodeKey, paths ...[]domain.NodeKey) (domain.NodeAccessLanding, []domain.NodeAccessPath) {
	t.Helper()
	ctx := context.Background()
	cands := make([]domain.NodeAccessPath, 0, len(paths))
	for _, hops := range paths {
		cands = append(cands, testPath(landing, hops...))
	}
	created, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing},
		time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC), func(domain.NodeAccessLanding) []domain.NodeAccessPath {
			return cands
		})
	if err != nil {
		t.Fatalf("CreateNodeAccessLandingWithPaths %s: %v", landing, err)
	}
	return created, cands
}

func TestPushNodeAccessPathHealthIncrementalSingleLanding(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	otherLanding := domain.NodeKey("nk_b")
	_, candsA := pushTestNodeChain(t, store, "node-a", landing,
		[]domain.NodeKey{"nk_a", landing},
		[]domain.NodeKey{landing},
	)
	_, candsB := pushTestNodeChain(t, store, "node-b", otherLanding,
		[]domain.NodeKey{"nk_c", otherLanding},
	)
	healthA := map[string]domain.NodeAccessPathHealth{
		candsA[0].Tag: {State: domain.HealthHealthy, EWMAms: 80, Source: "probe"},
		candsA[1].Tag: {State: domain.HealthDegraded, EWMAms: 200, Source: "probe"},
	}
	if err := store.SetNodeAccessPathHealthBatch(ctx, landing, healthA); err != nil {
		t.Fatal(err)
	}
	if err := store.SetNodeAccessPathHealthBatch(ctx, otherLanding, map[string]domain.NodeAccessPathHealth{
		candsB[0].Tag: {State: domain.HealthHealthy, EWMAms: 55, Source: "probe"},
	}); err != nil {
		t.Fatal(err)
	}

	trA := NodeAccessSelectionTransition{
		LandingNodeKey: landing,
		NewTag:         candsA[0].Tag, NewHops: candsA[0].Hops,
		NewState: string(domain.HealthHealthy), Reason: "initial", ToleranceMS: 50,
	}
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{
		transitions: map[domain.NodeKey]NodeAccessSelectionTransition{
			landing: trA,
			// A transition for another landing must never be emitted by this call.
			otherLanding: {LandingNodeKey: otherLanding, NewTag: candsB[0].Tag, NewState: "healthy", Reason: "initial"},
		},
	}}
	bus := &captureBus{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	if err := a.Catalog.PushNodeAccessPathHealth(ctx, landing); err != nil {
		t.Fatalf("PushNodeAccessPathHealth: %v", err)
	}
	engine.mu.Lock()
	if len(engine.updates) != 1 {
		t.Fatalf("UpdatePathHealth calls = %d, want 1", len(engine.updates))
	}
	gotIdx := engine.updates[0]
	if len(gotIdx) != len(healthA) {
		t.Fatalf("pushed index = %+v, want only landing %s's %d entries", gotIdx, landing, len(healthA))
	}
	for k, want := range healthA {
		if got := gotIdx[k]; got.State != want.State || got.EWMAms != want.EWMAms {
			t.Fatalf("pushed health[%s] = %+v, want %+v", k, got, want)
		}
	}
	if _, leaked := gotIdx[candsB[0].Tag]; leaked {
		t.Fatalf("pushed index leaked landing %s: %+v", otherLanding, gotIdx)
	}
	if len(engine.sets) != 0 {
		t.Fatalf("incremental push called SetPathHealth %d times", len(engine.sets))
	}
	if engine.setPolicy != 0 || engine.setHealth != 0 || engine.applies != 0 {
		t.Fatalf("push triggered full work: setPolicy=%d setHealth=%d applies=%d", engine.setPolicy, engine.setHealth, engine.applies)
	}
	if len(engine.evaluated) != 1 || engine.evaluated[0] != landing {
		t.Fatalf("evaluated landings = %v, want [%s]", engine.evaluated, landing)
	}
	engine.mu.Unlock()

	events := bus.snapshot()
	if len(events) != 2 || events[0].Type != domain.EventNodeAccessPathSwitched || events[1].Type != domain.EventNodeAccessMeasured {
		t.Fatalf("events = %+v, want [node.access_path_switched, node.access_measured]", events)
	}
	evt := events[0]
	if evt.Data["new_tag"] != "p:nk_a/nk_l" || evt.Data["new_tag"] != domain.PathTerminalTag(candsA[0].Hops) ||
		evt.Data["reason"] != "initial" || evt.Data["landing_node_key"] != string(landing) {
		t.Fatalf("event data = %+v, want landing %s new_tag p:nk_a/nk_l", evt.Data, landing)
	}
	for _, forbidden := range []string{"chain_id", "managed", "old_path_key", "new_path_key", "path_key"} {
		if _, has := evt.Data[forbidden]; has {
			t.Fatalf("switch event must not carry %s: %+v", forbidden, evt.Data)
		}
	}
	if events[1].Data["node_key"] != string(landing) || events[1].Data["measured_at"] == nil {
		t.Fatalf("measured event data = %+v, want node_key and measured_at", events[1].Data)
	}
	for _, forbidden := range []string{"chain_id", "managed", "candidates_updated_at"} {
		if _, has := events[1].Data[forbidden]; has {
			t.Fatalf("measured event must not carry %s: %+v", forbidden, events[1].Data)
		}
	}

	// A repeated push (same health, no new transition) must not emit a
	// duplicate switch event (only the measured notification), and still only
	// evaluates the requested chain.
	if err := a.Catalog.PushNodeAccessPathHealth(ctx, landing); err != nil {
		t.Fatalf("second PushNodeAccessPathHealth: %v", err)
	}
	if events = bus.snapshot(); len(events) != 3 ||
		events[2].Type != domain.EventNodeAccessMeasured || events[2].Data["node_key"] != string(landing) {
		t.Fatalf("events after second push = %+v, want no duplicate switch event", events)
	}
	engine.mu.Lock()
	if len(engine.evaluated) != 2 || engine.evaluated[1] != landing {
		t.Fatalf("evaluated landings after second push = %v", engine.evaluated)
	}
	engine.mu.Unlock()
}

func TestPushNodeAccessPathHealthNoTransitionNoEvent(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	_, cands := pushTestNodeChain(t, store, "node", landing, []domain.NodeKey{"nk_a", landing})
	if err := store.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		cands[0].Tag: {State: domain.HealthHealthy, EWMAms: 90, Source: "probe"},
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
	if err := a.Catalog.PushNodeAccessPathHealth(ctx, landing); err != nil {
		t.Fatalf("PushNodeAccessPathHealth: %v", err)
	}
	// No transition suppresses node.access_path_switched, while the probe round's
	// measured notification is still published.
	events := bus.snapshot()
	if len(events) != 1 || events[0].Type != domain.EventNodeAccessMeasured || events[0].Data["node_key"] != string(landing) {
		t.Fatalf("events without transition = %+v, want only node.access_measured for the landing", events)
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.evaluated) != 1 || engine.evaluated[0] != landing {
		t.Fatalf("evaluated = %v, want [%s]", engine.evaluated, landing)
	}
	if len(engine.updates) != 1 {
		t.Fatalf("updates = %d, want 1", len(engine.updates))
	}
}

func TestPushNodeAccessPathHealthPublishFailureIgnored(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	_, cands := pushTestNodeChain(t, store, "node", landing, []domain.NodeKey{"nk_a", landing})
	if err := store.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		cands[0].Tag: {State: domain.HealthHealthy, EWMAms: 90},
	}); err != nil {
		t.Fatal(err)
	}
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{
		transitions: map[domain.NodeKey]NodeAccessSelectionTransition{
			landing: {LandingNodeKey: landing, NewTag: cands[0].Tag, NewState: "healthy", Reason: "initial"},
		},
	}}
	bus := &captureBus{failPublish: true}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	if err := a.Catalog.PushNodeAccessPathHealth(ctx, landing); err != nil {
		t.Fatalf("publish failure must be ignored, got %v", err)
	}
	if len(bus.snapshot()) != 0 {
		t.Fatalf("failed publish recorded events: %+v", bus.snapshot())
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.evaluated) != 1 || engine.evaluated[0] != landing {
		t.Fatalf("evaluated = %v", engine.evaluated)
	}
}

func TestPushNodeAccessPathHealthFallbackWithoutUpdater(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	otherLanding := domain.NodeKey("nk_b")
	_, candsA := pushTestNodeChain(t, store, "node-a", landing, []domain.NodeKey{"nk_a", landing})
	_, candsB := pushTestNodeChain(t, store, "node-b", otherLanding, []domain.NodeKey{"nk_c", otherLanding})
	if err := store.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		candsA[0].Tag: {State: domain.HealthHealthy, EWMAms: 80},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetNodeAccessPathHealthBatch(ctx, otherLanding, map[string]domain.NodeAccessPathHealth{
		candsB[0].Tag: {State: domain.HealthHealthy, EWMAms: 70},
	}); err != nil {
		t.Fatal(err)
	}
	engine := &basePushEngine{transitions: map[domain.NodeKey]NodeAccessSelectionTransition{
		landing:      {LandingNodeKey: landing, NewTag: candsA[0].Tag, NewState: "healthy", Reason: "initial"},
		otherLanding: {LandingNodeKey: otherLanding, NewTag: candsB[0].Tag, NewState: "healthy", Reason: "initial"},
	}}
	bus := &captureBus{}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	if err := a.Catalog.PushNodeAccessPathHealth(ctx, landing); err != nil {
		t.Fatalf("PushNodeAccessPathHealth fallback: %v", err)
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.sets) != 1 {
		t.Fatalf("fallback SetPathHealth calls = %d, want 1", len(engine.sets))
	}
	full := engine.sets[0]
	if _, ok := full[candsA[0].Tag]; !ok {
		t.Fatalf("fallback index missing landing %s: %+v", landing, full)
	}
	if _, ok := full[candsB[0].Tag]; !ok {
		t.Fatalf("fallback index missing landing %s: %+v", otherLanding, full)
	}
	if len(engine.evaluated) != 1 || engine.evaluated[0] != landing {
		t.Fatalf("fallback evaluated landings = %v, want only [%s]", engine.evaluated, landing)
	}
	if engine.setPolicy != 0 || engine.applies != 0 {
		t.Fatalf("fallback triggered full work: setPolicy=%d applies=%d", engine.setPolicy, engine.applies)
	}
	events := bus.snapshot()
	if len(events) != 2 || events[0].Type != domain.EventNodeAccessPathSwitched || events[1].Type != domain.EventNodeAccessMeasured ||
		events[0].Data["landing_node_key"] != string(landing) || events[1].Data["node_key"] != string(landing) {
		t.Fatalf("fallback events = %+v, want only landing %s switch and measured events", events, landing)
	}
}

type missingLandingHealthStore struct {
	*memStore
}

func (s *missingLandingHealthStore) GetNodeAccessPathHealth(context.Context, domain.NodeKey) (domain.PathHealthIndex, error) {
	return nil, domain.ErrNotFound
}

func TestPushNodeAccessPathHealthMissingLanding(t *testing.T) {
	store := &missingLandingHealthStore{memStore: newMemStore()}
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{}}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	err = a.Catalog.PushNodeAccessPathHealth(context.Background(), domain.NodeKey("nk_missing"))
	if code, _ := CodeOf(err); code != CodeNotFound {
		t.Fatalf("missing landing err = %v, want code %s", err, CodeNotFound)
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.updates) != 0 || len(engine.evaluated) != 0 || len(engine.sets) != 0 {
		t.Fatalf("missing landing touched engine: updates=%d evaluated=%d sets=%d", len(engine.updates), len(engine.evaluated), len(engine.sets))
	}
}

func TestPushPathHealthFullRegression(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landingA := domain.NodeKey("nk_a")
	landingB := domain.NodeKey("nk_b")
	_, candsA := pushTestNodeChain(t, store, "node-a", landingA, []domain.NodeKey{"nk_l", landingA})
	_, candsB := pushTestNodeChain(t, store, "node-b", landingB, []domain.NodeKey{"nk_l", landingB})
	if err := store.SetNodeAccessPathHealthBatch(ctx, landingA, map[string]domain.NodeAccessPathHealth{
		candsA[0].Tag: {State: domain.HealthHealthy, EWMAms: 80},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetNodeAccessPathHealthBatch(ctx, landingB, map[string]domain.NodeAccessPathHealth{
		candsB[0].Tag: {State: domain.HealthHealthy, EWMAms: 70},
	}); err != nil {
		t.Fatal(err)
	}
	engine := &basePushEngine{transitions: map[domain.NodeKey]NodeAccessSelectionTransition{
		landingA: {LandingNodeKey: landingA, NewTag: candsA[0].Tag, NewState: "healthy", Reason: "initial"},
		landingB: {LandingNodeKey: landingB, NewTag: candsB[0].Tag, NewState: "healthy", Reason: "initial"},
	}}
	bus := &captureBus{}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	// Full push keeps its existing semantics: one SetPathHealth with every
	// landing's path health and evaluation of every landing.
	if err := a.Catalog.PushPathHealth(ctx); err != nil {
		t.Fatalf("PushPathHealth: %v", err)
	}
	engine.mu.Lock()
	if len(engine.sets) != 1 {
		t.Fatalf("PushPathHealth SetPathHealth calls = %d, want 1", len(engine.sets))
	}
	if _, ok := engine.sets[0][candsA[0].Tag]; !ok {
		t.Fatalf("full index missing landing %s: %+v", landingA, engine.sets[0])
	}
	if _, ok := engine.sets[0][candsB[0].Tag]; !ok {
		t.Fatalf("full index missing landing %s: %+v", landingB, engine.sets[0])
	}
	if len(engine.evaluated) != 2 || engine.evaluated[0] != landingA || engine.evaluated[1] != landingB {
		t.Fatalf("full push evaluated = %v, want both landings", engine.evaluated)
	}
	engine.mu.Unlock()
	if events := bus.snapshot(); len(events) != 2 {
		t.Fatalf("full push events = %d, want 2", len(events))
	}
}
