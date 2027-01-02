package app

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func nodeTestConfigs() []domain.NodeConfig {
	return []domain.NodeConfig{
		{Key: "nk_l", Name: "landing", Protocol: "vless", Server: "l.example", Port: 443, Country: "US", SourceIDs: []int64{1}, Tags: []string{"landing"}},
		{Key: "nk_a", Name: "a", Protocol: "vless", Server: "a.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}},
		{Key: "nk_b", Name: "b", Protocol: "vless", Server: "b.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}},
		{Key: "nk_c", Name: "c", Protocol: "trojan", Server: "c.example", Port: 443, Country: "JP", SourceIDs: []int64{2}, Tags: []string{"other"}},
	}
}

// createNodeAccessTestLanding seeds a managed landing with its single active
// direct path. This is fixture data, not a calculation based on node health or
// the catalog.
func createNodeAccessTestLanding(t *testing.T, store *memStore, landing domain.NodeKey, now time.Time) domain.NodeAccessLanding {
	t.Helper()
	created, err := store.CreateNodeAccessLandingWithPaths(context.Background(), domain.NodeAccessLanding{LandingNodeKey: landing}, now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		return []domain.NodeAccessPath{testPath(l.LandingNodeKey, l.LandingNodeKey)}
	})
	if err != nil {
		t.Fatalf("seed measured landing %s: %v", landing, err)
	}
	return created
}

// mustListNodeAccessPaths returns the active paths of one landing.
func mustListNodeAccessPaths(t *testing.T, store *memStore, landing domain.NodeKey) []domain.NodeAccessPath {
	t.Helper()
	paths, err := store.ListNodeAccessPaths(context.Background(), landing)
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

// pathTags flattens the content tags of a path slice in slice order.
func pathTags(paths []domain.NodeAccessPath) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		out = append(out, p.Tag)
	}
	return out
}

func TestCatalogNodeAccessViewAndCatalogRefresh(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	stamped := time.Date(2026, 12, 18, 11, 59, 0, 0, time.UTC)
	store.health["nk_l"] = domain.Health{LatencyMS: int64Ptr(60), CheckedAt: &stamped}
	createNodeAccessTestLanding(t, store, "nk_l", stamped)
	if ok, err := store.SetNodeAccessPathSample(ctx, "nk_l", "n:nk_l", int64Ptr(60), stamped); err != nil || !ok {
		t.Fatalf("SetNodeAccessPathSample = %v, %v", ok, err)
	}
	engine := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}, view: RoutingView{
		Loaded: true,
		Effective: map[domain.NodeKey]domain.EffectivePathObservation{
			"nk_l": {Known: true, Usable: true, Managed: true, Tag: "n:nk_l"},
		},
	}}
	clock := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(policy.NodeAccessLandings) != 1 || len(policy.NodeAccessLandings[0].Paths) != 1 {
		t.Fatalf("policy node access paths = %+v, want 1 landing with its single active path", policy.NodeAccessLandings)
	}
	view, err := a.Catalog.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.NodeAccessLandings) != 1 || len(view.NodeAccessLandings[0].Hops) != 1 || view.NodeAccessLandings[0].Hops[0] != "nk_l" {
		t.Fatalf("snapshot node access hops = %+v, want direct [nk_l]", view.NodeAccessLandings)
	}
	if view.Counts.NodeAccessLandings != 1 {
		t.Fatalf("snapshot node_access_landings count = %d, want 1", view.Counts.NodeAccessLandings)
	}
	// A verified failover wins over the persisted direct path once that path
	// is the landing's active (single) path. The snapshot copies the runtime
	// effective tag's hops from the published path set.
	stamp := stamped
	replaceProbeLandingPaths(t, store, "nk_l", []domain.NodeAccessPath{testPath("nk_l", "nk_b", "nk_l")}, &stamp)
	engine.view.Effective["nk_l"] = domain.EffectivePathObservation{Known: true, Usable: true, Managed: true, Transit: true, Tag: "p:nk_b/nk_l"}
	view, err = a.Catalog.Snapshot(ctx)
	if err != nil || !reflect.DeepEqual(view.NodeAccessLandings[0].Hops, []domain.NodeKey{"nk_b", "nk_l"}) {
		t.Fatalf("snapshot lost runtime failover: %+v err=%v", view.NodeAccessLandings, err)
	}
	engine.view.Loaded = false
	view, err = a.Catalog.Snapshot(ctx)
	if err != nil || len(view.NodeAccessLandings[0].Hops) != 0 {
		t.Fatalf("snapshot invented a path: %+v err=%v", view.NodeAccessLandings, err)
	}

	// Catalog changes are not measurements. A new, fast first hop does not
	// become a candidate or modify the comparison timestamp.
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443, SourceIDs: []int64{1}})
	store.health["nk_d"] = domain.Health{LatencyMS: int64Ptr(10)}
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := store.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil || got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(stamped) {
		t.Fatalf("catalog refresh altered comparison timestamp: %v, %v", got.PathsUpdatedAt, err)
	}
	if tags := pathTags(mustListNodeAccessPaths(t, store, "nk_l")); !reflect.DeepEqual(tags, []string{"p:nk_b/nk_l"}) {
		t.Fatalf("catalog refresh altered the current path: %v", tags)
	}
}
