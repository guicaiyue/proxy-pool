package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// countBusEvents returns how many captured events have the given type.
func countBusEvents(bus *captureBus, eventType string) int {
	n := 0
	for _, evt := range bus.snapshot() {
		if evt.Type == eventType {
			n++
		}
	}
	return n
}

// TestNodeAccessRefreshTimestampDoesNotRebuildEngine advances only a landing's
// paths_updated_at (via the manual path replacement with an unchanged path
// set), then republishes policy through Catalog.Refresh and through the
// independent EngineService.Reconcile. The timestamp participates in the policy
// revision (so the published snapshot and /snapshot revision change), but the
// engine spec hash does not: no extra Apply and no engine.rebuilt event may
// happen.
func TestNodeAccessRefreshTimestampDoesNotRebuildEngine(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clk := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	engine := &fakeEngine{}
	bus := &captureBus{}
	a, err := New(Deps{Store: store, Clock: clk, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	landing := domain.NodeKey("nk_l")
	created, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, clk.now,
		func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{testPath(l.LandingNodeKey, "nk_a", l.LandingNodeKey)}
		})
	if err != nil {
		t.Fatalf("CreateNodeAccessLandingWithPaths: %v", err)
	}
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("Apply calls after create = %d, want 1", engine.applyCalls)
	}
	rebuiltAfterCreate := countBusEvents(bus, domain.EventEngineRebuilt)
	if rebuiltAfterCreate != 1 {
		t.Fatalf("engine.rebuilt events after create = %d, want 1", rebuiltAfterCreate)
	}
	before, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if before.NodeAccessLandings[0].PathsUpdatedAt == nil || !before.NodeAccessLandings[0].PathsUpdatedAt.Equal(clk.now) {
		t.Fatalf("initial policy refresh time = %v, want %v", before.NodeAccessLandings[0].PathsUpdatedAt, clk.now)
	}

	// Only the refresh time moves: the active tag set is unchanged and a new
	// clock time is stamped (the slow-refresh path).
	clk.now = clk.now.Add(5 * time.Minute)
	paths, err := store.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths: %v", err)
	}
	if _, err := store.ReplaceNodeAccessPaths(ctx, landing, created.Revision, paths, &clk.now); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths: %v", err)
	}
	stamped, err := store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if stamped.PathsUpdatedAt == nil || !stamped.PathsUpdatedAt.Equal(clk.now) {
		t.Fatalf("landing refresh time = %v, want %v", stamped.PathsUpdatedAt, clk.now)
	}
	after, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision == before.Revision {
		t.Fatalf("timestamp-only refresh left policy revision unchanged: %q", after.Revision)
	}

	// Publishing the newer snapshot must not rebuild the engine.
	setPolicyBefore := engine.setPolicy
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("Apply calls after timestamp-only refresh = %d, want 1 (no rebuild)", engine.applyCalls)
	}
	if got := countBusEvents(bus, domain.EventEngineRebuilt); got != rebuiltAfterCreate {
		t.Fatalf("engine.rebuilt events after timestamp-only refresh = %d, want %d", got, rebuiltAfterCreate)
	}
	if engine.setPolicy <= setPolicyBefore {
		t.Fatal("timestamp-only Catalog.Refresh did not republish the policy snapshot")
	}
	if engine.lastPolicy.Revision != after.Revision {
		t.Fatalf("published policy revision = %q, want %q", engine.lastPolicy.Revision, after.Revision)
	}
	if len(engine.lastPolicy.NodeAccessLandings) != 1 || engine.lastPolicy.NodeAccessLandings[0].PathsUpdatedAt == nil ||
		!engine.lastPolicy.NodeAccessLandings[0].PathsUpdatedAt.Equal(clk.now) {
		t.Fatalf("published landing refresh time = %+v, want %v", engine.lastPolicy.NodeAccessLandings, clk.now)
	}

	// The independent reconcile path reaches the same no-op decision.
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("Apply calls after independent Reconcile = %d, want 1 (no rebuild)", engine.applyCalls)
	}
	if got := countBusEvents(bus, domain.EventEngineRebuilt); got != rebuiltAfterCreate {
		t.Fatalf("engine.rebuilt events after independent Reconcile = %d, want %d", got, rebuiltAfterCreate)
	}

	// /snapshot reports the same revision and the new refresh time.
	view, err := a.Catalog.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if view.Revision != after.Revision {
		t.Fatalf("snapshot revision = %q, want %q", view.Revision, after.Revision)
	}
	if len(view.NodeAccessLandings) != 1 || view.NodeAccessLandings[0].PathsUpdatedAt == nil ||
		!view.NodeAccessLandings[0].PathsUpdatedAt.Equal(clk.now) {
		t.Fatalf("snapshot landing refresh time = %+v, want %v", view.NodeAccessLandings, clk.now)
	}
}
