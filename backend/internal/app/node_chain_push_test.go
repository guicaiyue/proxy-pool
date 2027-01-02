package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// basePushEngine implements EngineRuntime and NodeAccessSelectionEvaluator so
// PushHealth exercises node-access selection evaluation without rebuilding.
// The retired PathHealthSetter/PathHealthUpdater capabilities are gone: path
// samples live on node_access_paths and reach the runtime only through the
// policy snapshot, never through a separate path-health push.
type basePushEngine struct {
	mu          sync.Mutex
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

// pushTestNodeAccess creates one landing row with a single active path (the new
// model keeps at most one active path per landing) carrying a measured sample.
func pushTestNodeAccess(t *testing.T, store *memStore, landing domain.NodeKey, hops ...domain.NodeKey) domain.NodeAccessPath {
	t.Helper()
	ctx := context.Background()
	path := memSamplePath(testPath(landing, hops...), 80, time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC))
	_, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing},
		time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC), func(domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{path}
		})
	if err != nil {
		t.Fatalf("CreateNodeAccessLandingWithPaths %s: %v", landing, err)
	}
	return path
}

func TestPushHealthEvaluatesNodeAccessSelectionsAndEmitsSwitchEvents(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	otherLanding := domain.NodeKey("nk_b")
	pathA := pushTestNodeAccess(t, store, landing, "nk_a", landing)
	pathB := pushTestNodeAccess(t, store, otherLanding, "nk_c", otherLanding)

	trA := NodeAccessSelectionTransition{
		LandingNodeKey: landing,
		NewTag:         pathA.Tag, NewHops: pathA.Hops,
		NewState: string(domain.HealthHealthy), Reason: "initial",
	}
	engine := &basePushEngine{transitions: map[domain.NodeKey]NodeAccessSelectionTransition{
		landing: trA,
		otherLanding: {LandingNodeKey: otherLanding, NewTag: pathB.Tag, NewHops: pathB.Hops,
			NewState: string(domain.HealthHealthy), Reason: "initial"},
	}}
	bus := &captureBus{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)

	if err := a.Catalog.PushHealth(ctx); err != nil {
		t.Fatalf("PushHealth: %v", err)
	}
	engine.mu.Lock()
	if engine.setPolicy != 0 || engine.setHealth != 1 || engine.applies != 0 {
		t.Fatalf("push triggered full work: setPolicy=%d setHealth=%d applies=%d", engine.setPolicy, engine.setHealth, engine.applies)
	}
	if len(engine.evaluated) != 2 || engine.evaluated[0] != otherLanding || engine.evaluated[1] != landing {
		t.Fatalf("evaluated landings = %v, want [%s %s]", engine.evaluated, otherLanding, landing)
	}
	engine.mu.Unlock()

	events := bus.snapshot()
	if len(events) != 2 {
		t.Fatalf("events = %+v, want two node.access_path_switched", events)
	}
	for i, evt := range events {
		if evt.Type != domain.EventNodeAccessPathSwitched {
			t.Fatalf("event %d = %q, want node.access_path_switched", i, evt.Type)
		}
	}
	first := events[0]
	if first.Data["landing_node_key"] != string(otherLanding) || first.Data["new_tag"] != pathB.Tag || first.Data["reason"] != "initial" {
		t.Fatalf("first event data = %+v, want landing %s new_tag %s", first.Data, otherLanding, pathB.Tag)
	}
	second := events[1]
	if second.Data["new_tag"] != "p:nk_a/nk_l" || second.Data["new_tag"] != domain.PathTerminalTag(pathA.Hops) ||
		second.Data["reason"] != "initial" || second.Data["landing_node_key"] != string(landing) {
		t.Fatalf("second event data = %+v, want landing %s new_tag p:nk_a/nk_l", second.Data, landing)
	}
	for _, forbidden := range []string{"chain_id", "managed", "old_path_key", "new_path_key", "path_key"} {
		if _, has := second.Data[forbidden]; has {
			t.Fatalf("switch event must not carry %s: %+v", forbidden, second.Data)
		}
	}
	oldHops, _ := second.Data["old_hops"].([]string)
	newHops, _ := second.Data["new_hops"].([]string)
	if len(oldHops) != 0 || len(newHops) != 2 || newHops[0] != "nk_a" || newHops[1] != "nk_l" {
		t.Fatalf("event hops = %#v %#v", second.Data["old_hops"], second.Data["new_hops"])
	}

	// A repeated push with no new transition must not emit duplicate switch
	// events, while still evaluating every landing.
	if err := a.Catalog.PushHealth(ctx); err != nil {
		t.Fatalf("second PushHealth: %v", err)
	}
	if got := bus.snapshot(); len(got) != 2 {
		t.Fatalf("events after repeated push = %+v, want no duplicate switch event", got)
	}
	engine.mu.Lock()
	if len(engine.evaluated) != 4 {
		t.Fatalf("evaluated landings after second push = %v, want 4 evaluations", engine.evaluated)
	}
	engine.mu.Unlock()
}

func TestPushHealthNoTransitionNoEvent(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	path := pushTestNodeAccess(t, store, landing, "nk_a", landing)
	engine := &basePushEngine{}
	bus := &captureBus{}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	if err := a.Catalog.PushHealth(ctx); err != nil {
		t.Fatalf("PushHealth: %v", err)
	}
	// No transition suppresses node.access_path_switched entirely.
	if events := bus.snapshot(); len(events) != 0 {
		t.Fatalf("events without transition = %+v, want none", events)
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.evaluated) != 1 || engine.evaluated[0] != landing {
		t.Fatalf("evaluated = %v, want [%s]", engine.evaluated, landing)
	}
	if engine.setHealth != 1 || engine.setPolicy != 0 || engine.applies != 0 {
		t.Fatalf("push counts: setHealth=%d setPolicy=%d applies=%d", engine.setHealth, engine.setPolicy, engine.applies)
	}
	// The landing's active path sample is untouched by the health push.
	paths, err := store.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(paths) != 1 || paths[0].Tag != path.Tag || paths[0].LatencyMS == nil || *paths[0].LatencyMS != 80 {
		t.Fatalf("paths after push = %+v, %v", paths, err)
	}
}

func TestPushHealthPublishFailureIgnored(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	path := pushTestNodeAccess(t, store, landing, "nk_a", landing)
	engine := &basePushEngine{transitions: map[domain.NodeKey]NodeAccessSelectionTransition{
		landing: {LandingNodeKey: landing, NewTag: path.Tag, NewState: "healthy", Reason: "initial"},
	}}
	bus := &captureBus{failPublish: true}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	if err := a.Catalog.PushHealth(ctx); err != nil {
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

func TestPushHealthFullRegression(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landingA := domain.NodeKey("nk_a")
	landingB := domain.NodeKey("nk_b")
	pathA := pushTestNodeAccess(t, store, landingA, "nk_l", landingA)
	pathB := pushTestNodeAccess(t, store, landingB, "nk_l", landingB)
	engine := &basePushEngine{transitions: map[domain.NodeKey]NodeAccessSelectionTransition{
		landingA: {LandingNodeKey: landingA, NewTag: pathA.Tag, NewState: "healthy", Reason: "initial"},
		landingB: {LandingNodeKey: landingB, NewTag: pathB.Tag, NewState: "healthy", Reason: "initial"},
	}}
	bus := &captureBus{}
	a, err := New(Deps{Clock: &fixedClock{now: time.Unix(1, 0).UTC()}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	// Full push evaluates every landing and emits one switch event per reported
	// transition, without rebuilding the policy or engine.
	if err := a.Catalog.PushHealth(ctx); err != nil {
		t.Fatalf("PushHealth: %v", err)
	}
	engine.mu.Lock()
	if len(engine.evaluated) != 2 || engine.evaluated[0] != landingA || engine.evaluated[1] != landingB {
		t.Fatalf("full push evaluated = %v, want both landings", engine.evaluated)
	}
	if engine.setPolicy != 0 || engine.applies != 0 {
		t.Fatalf("push triggered policy/apply: setPolicy=%d applies=%d", engine.setPolicy, engine.applies)
	}
	engine.mu.Unlock()
	events := bus.snapshot()
	if len(events) != 2 || events[0].Data["landing_node_key"] != string(landingA) || events[1].Data["landing_node_key"] != string(landingB) {
		t.Fatalf("full push events = %+v, want one switch event per landing", events)
	}
}
