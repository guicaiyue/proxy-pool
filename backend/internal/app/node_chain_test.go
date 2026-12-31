package app

import (
	"context"
	"errors"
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

// testReplaceNodeAccessPathsFromStore is the test fixture equivalent of the
// retired per-chain refresh entry: it reads configs/health once and delegates
// to the snapshot write path with freshly ranked relays.
func testReplaceNodeAccessPathsFromStore(ctx context.Context, st Store, l domain.NodeAccessLanding, now time.Time) (bool, error) {
	configs, err := st.ListNodeConfigs(ctx)
	if err != nil {
		return false, mapStoreErr(err)
	}
	health, err := st.GetHealthIndex(ctx)
	if err != nil {
		return false, mapStoreErr(err)
	}
	return replaceNodeAccessPathsWithSnapshot(ctx, st, l, rankNodeChainRelays(configs, health), now)
}

// newNodeAccessTestLanding creates a bare landing row (no paths) for nk_l-style
// fixtures.
func newNodeAccessTestLanding(t *testing.T, store *memStore, landing domain.NodeKey) domain.NodeAccessLanding {
	t.Helper()
	created, err := store.CreateNodeAccessLanding(context.Background(), domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding %s: %v", landing, err)
	}
	return created
}

// createNodeAccessTestLanding creates a landing row whose initial active paths
// are the direct path plus the top relays ranked from the store's current
// configs/health, stamped with now as paths_updated_at. It is the fixture
// equivalent of the retired per-chain create entry.
func createNodeAccessTestLanding(t *testing.T, store *memStore, landing domain.NodeKey, now time.Time) domain.NodeAccessLanding {
	t.Helper()
	ctx := context.Background()
	configs, err := store.ListNodeConfigs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	health, err := store.GetHealthIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	relays := rankNodeChainRelays(configs, health)
	created, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		return nodeAccessPathsFromRelays(l.LandingNodeKey, relays)
	})
	if err != nil {
		t.Fatalf("CreateNodeAccessLandingWithPaths %s: %v", landing, err)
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

// memPathRows returns every stored path row of one landing, including
// soft-disabled (active=0) rows that ListNodeAccessPaths hides.
func memPathRows(store *memStore, landing domain.NodeKey) []domain.NodeAccessPath {
	store.chainMu.RLock()
	defer store.chainMu.RUnlock()
	out := make([]domain.NodeAccessPath, 0, len(store.paths[landing]))
	for _, p := range store.paths[landing] {
		out = append(out, cloneMemPath(p))
	}
	return out
}

// memPathHealth returns the raw path health map of one landing, including rows
// kept for soft-disabled paths.
func memPathHealth(store *memStore, landing domain.NodeKey) domain.PathHealthIndex {
	store.chainMu.RLock()
	defer store.chainMu.RUnlock()
	out := domain.PathHealthIndex{}
	for tag, h := range store.pathHealth[landing] {
		out[tag] = h
	}
	return out
}

// pathTags flattens the content tags of a path slice in slice order.
func pathTags(paths []domain.NodeAccessPath) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		out = append(out, p.Tag)
	}
	return out
}

func TestNodeAccessPathsFromRelaysInvariantsAndDeterminism(t *testing.T) {
	configs := nodeTestConfigs()
	health := domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, LatencyMS: int64Ptr(80)},
		"nk_b": {State: domain.HealthHealthy, LatencyMS: int64Ptr(120)},
	}
	landing := domain.NodeKey("nk_l")
	paths := nodeAccessPathsFromRelays(landing, rankNodeChainRelays(configs, health))
	if len(paths) == 0 {
		t.Fatal("no node access paths")
	}
	// The direct [landing] baseline is always first.
	if len(paths[0].Hops) != 1 || paths[0].Hops[0] != landing {
		t.Fatalf("first path = %v, want direct [nk_l]", paths[0].Hops)
	}
	seenTags := map[string]bool{}
	for i, c := range paths {
		if !c.Active || c.LandingNodeKey != landing {
			t.Fatalf("path %d metadata = %+v", i, c)
		}
		if len(c.Hops) < 1 || len(c.Hops) > domain.NodeAccessMaxHops {
			t.Fatalf("path hops = %v", c.Hops)
		}
		if c.Hops[len(c.Hops)-1] != landing {
			t.Fatalf("path last hop = %v, want landing", c.Hops)
		}
		for _, h := range c.Hops[:len(c.Hops)-1] {
			if h == landing {
				t.Fatalf("prefix contains landing: %v", c.Hops)
			}
		}
		if err := domain.ValidateNodeAccessHops(c.Hops, landing); err != nil {
			t.Fatalf("invalid path hops %v: %v", c.Hops, err)
		}
		if err := domain.ValidateNodeAccessPath(landing, c.RelayNodeKey, c.Tag, c.Hops); err != nil {
			t.Fatalf("invalid path %+v: %v", c, err)
		}
		// Tag is the content tag PathTerminalTag(Hops), never a legacy path key.
		if want := domain.PathTerminalTag(c.Hops); c.Tag != want {
			t.Fatalf("tag = %s, want %s", c.Tag, want)
		}
		wantRelay := domain.NodeKey("")
		if len(c.Hops) == 2 {
			wantRelay = c.Hops[0]
		}
		if c.RelayNodeKey != wantRelay {
			t.Fatalf("relay_node_key = %q, want %q", c.RelayNodeKey, wantRelay)
		}
		if seenTags[c.Tag] {
			t.Fatalf("duplicate path tag %s", c.Tag)
		}
		seenTags[c.Tag] = true
	}

	// Input config order must not change the deterministic result.
	rev := append([]domain.NodeConfig(nil), configs...)
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	paths2 := nodeAccessPathsFromRelays(landing, rankNodeChainRelays(rev, health))
	if len(paths2) != len(paths) {
		t.Fatalf("reversed paths = %d, want %d", len(paths2), len(paths))
	}
	for i := range paths {
		if paths[i].Tag != paths2[i].Tag || !sameNodeChainHops(paths[i].Hops, paths2[i].Hops) {
			t.Fatalf("path %d not deterministic: %v vs %v", i, paths[i].Hops, paths2[i].Hops)
		}
	}

	// No transit nodes: only the landing itself is available, so only the
	// direct path is generated.
	onlyLanding := configs[:1]
	if got := nodeAccessPathsFromRelays(landing, rankNodeChainRelays(onlyLanding, health)); len(got) != 1 || len(got[0].Hops) != 1 || got[0].Hops[0] != landing {
		t.Fatalf("landing-only pool = %+v, want direct [nk_l] only", got)
	}

	// An empty landing key never generates paths (non-nil empty slice).
	if got := nodeAccessPathsFromRelays("", rankNodeChainRelays(configs, health)); got == nil || len(got) != 0 {
		t.Fatalf("empty landing = %#v, want non-nil empty slice", got)
	}
}

// TestReplaceNodeAccessPathsActiveTagSetAndHealth replaces the retired
// slot-preservation test. Slots are deleted in the landing/tag model: path
// identity is (landing_node_key, tag) where tag == PathTerminalTag(Hops), and
// the store orders rows by tag. This test pins the replacement contract:
//   - a prior-only reorder keeps the active tag set and reports changed=false
//     while still stamping paths_updated_at;
//   - removing a node soft-disables its path (active=0) keeping its stored
//     health row instead of deleting it or compacting anything;
//   - re-adding the node re-activates the same row with the kept health;
//   - adding a new node that enters the relay top 3 adds its tag (and
//     soft-disables the dropped one);
//   - changed is true exactly when the active tag set changed.
func TestReplaceNodeAccessPathsActiveTagSetAndHealth(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	landing := newNodeAccessTestLanding(t, store, "nk_l")
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	changed, err := testReplaceNodeAccessPathsFromStore(ctx, store, landing, t0)
	if err != nil || !changed {
		t.Fatalf("first replace changed=%v err=%v", changed, err)
	}
	if stored, _ := store.GetNodeAccessLanding(ctx, "nk_l"); stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t0) {
		t.Fatalf("first refresh timestamp = %v, want %v", stored.PathsUpdatedAt, t0)
	}
	paths := mustListNodeAccessPaths(t, store, "nk_l")
	if len(paths) != 4 {
		t.Fatalf("paths = %d, want 4", len(paths))
	}
	wantTags := []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"}
	if got := pathTags(paths); !reflect.DeepEqual(got, wantTags) {
		t.Fatalf("active tags = %v, want %v (ordered by tag)", got, wantTags)
	}

	// A prior-only reorder (health latency changes) keeps the same active tag
	// set: changed=false and no tag is added or removed, but the successful
	// refresh still records the caller's clock time.
	t1 := t0.Add(time.Hour)
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(500)}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(100)}
	store.health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(300)}
	changed, err = testReplaceNodeAccessPathsFromStore(ctx, store, landing, t1)
	if err != nil || changed {
		t.Fatalf("prior reorder changed=%v err=%v, want false", changed, err)
	}
	paths = mustListNodeAccessPaths(t, store, "nk_l")
	if got := pathTags(paths); !reflect.DeepEqual(got, wantTags) {
		t.Fatalf("active tags after reorder = %v, want %v", got, wantTags)
	}
	stored, _ := store.GetNodeAccessLanding(ctx, "nk_l")
	if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t1) {
		t.Fatalf("refresh timestamp after unchanged set = %v, want %v", stored.PathsUpdatedAt, t1)
	}

	// Give one path a health sample so the soft-disable can be checked for
	// health preservation.
	lat := int64(90)
	if err := store.SetNodeAccessPathHealth(ctx, "nk_l", "p:nk_b/nk_l", domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 90, SuccessCount: 1, SampleCount: 1,
	}); err != nil {
		t.Fatal(err)
	}

	// Removing a node soft-disables its path (active=0) instead of deleting the
	// row: it leaves the active list, its health row is kept, and the active
	// tag set changes.
	t2 := t1.Add(time.Hour)
	removed := []domain.NodeConfig{nodeTestConfigs()[0], nodeTestConfigs()[1], nodeTestConfigs()[3]}
	store.configs = removed
	changed, err = testReplaceNodeAccessPathsFromStore(ctx, store, landing, t2)
	if err != nil || !changed {
		t.Fatalf("removal changed=%v err=%v", changed, err)
	}
	paths = mustListNodeAccessPaths(t, store, "nk_l")
	wantRemoved := []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_c/nk_l"}
	if got := pathTags(paths); !reflect.DeepEqual(got, wantRemoved) {
		t.Fatalf("active tags after removal = %v, want %v", got, wantRemoved)
	}
	rows := memPathRows(store, "nk_l")
	if len(rows) != 4 {
		t.Fatalf("stored path rows after removal = %d, want 4 (removed row kept inactive)", len(rows))
	}
	foundInactive := false
	for _, row := range rows {
		if row.Tag != "p:nk_b/nk_l" {
			continue
		}
		foundInactive = true
		if row.Active {
			t.Fatalf("removed path %s is still active", row.Tag)
		}
	}
	if !foundInactive {
		t.Fatal("removed path row p:nk_b/nk_l was deleted instead of soft-disabled")
	}
	// The active path health index hides the inactive tag, but the stored row
	// health is kept.
	activeHealth, err := store.GetNodeAccessPathHealth(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := activeHealth["p:nk_b/nk_l"]; ok {
		t.Fatalf("inactive path leaked into active path health: %+v", activeHealth)
	}
	rawHealth := memPathHealth(store, "nk_l")
	if got, ok := rawHealth["p:nk_b/nk_l"]; !ok || got.SuccessCount != 1 || got.SampleCount != 1 {
		t.Fatalf("soft-disabled path health = %+v, want the kept sample", got)
	}
	if stored, _ := store.GetNodeAccessLanding(ctx, "nk_l"); stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t2) {
		t.Fatalf("refresh timestamp after removal = %v, want %v", stored.PathsUpdatedAt, t2)
	}

	// Re-adding the node re-activates its existing row with the kept health and
	// does not create a duplicate row for the same tag.
	t3 := t2.Add(time.Hour)
	store.configs = append(append([]domain.NodeConfig(nil), removed...), nodeTestConfigs()[2])
	changed, err = testReplaceNodeAccessPathsFromStore(ctx, store, landing, t3)
	if err != nil || !changed {
		t.Fatalf("re-addition changed=%v err=%v", changed, err)
	}
	paths = mustListNodeAccessPaths(t, store, "nk_l")
	wantReadded := []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"}
	if got := pathTags(paths); !reflect.DeepEqual(got, wantReadded) {
		t.Fatalf("active tags after re-addition = %v, want %v", got, wantReadded)
	}
	if rows := memPathRows(store, "nk_l"); len(rows) != 4 {
		t.Fatalf("stored path rows after re-addition = %d, want 4 (no duplicate row)", len(rows))
	}
	activeHealth, err = store.GetNodeAccessPathHealth(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if got := activeHealth["p:nk_b/nk_l"]; got.SuccessCount != 1 || got.SampleCount != 1 {
		t.Fatalf("re-activated path health = %+v, want the kept sample", got)
	}

	// Adding a brand new node that enters the relay top 3 adds its tag and
	// soft-disables the dropped relay's tag.
	t4 := t3.Add(time.Hour)
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	store.health["nk_d"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(10)}
	changed, err = testReplaceNodeAccessPathsFromStore(ctx, store, landing, t4)
	if err != nil || !changed {
		t.Fatalf("addition changed=%v err=%v", changed, err)
	}
	paths = mustListNodeAccessPaths(t, store, "nk_l")
	// nk_d (10ms) enters the top 3 relays and nk_a (500ms) drops out: its tag
	// is soft-disabled while nk_b (100ms) and nk_c (300ms) stay active.
	wantAdded := []string{"n:nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l", "p:nk_d/nk_l"}
	if got := pathTags(paths); !reflect.DeepEqual(got, wantAdded) {
		t.Fatalf("active tags after addition = %v, want %v", got, wantAdded)
	}
	rows = memPathRows(store, "nk_l")
	if len(rows) != 5 {
		t.Fatalf("stored path rows after addition = %d, want 5 (new tag row plus inactive rows)", len(rows))
	}
	// Raw rows are ordered by tag, matching the store's ORDER BY tag contract.
	rowTags := make([]string, 0, len(rows))
	for _, row := range rows {
		rowTags = append(rowTags, row.Tag)
	}
	wantRowTags := []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l", "p:nk_d/nk_l"}
	if !reflect.DeepEqual(rowTags, wantRowTags) {
		t.Fatalf("stored row tags = %v, want %v (ordered by tag)", rowTags, wantRowTags)
	}
	// nk_a's row is kept but soft-disabled.
	for _, row := range rows {
		if row.Tag == "p:nk_a/nk_l" && row.Active {
			t.Fatalf("dropped relay path %s is still active", row.Tag)
		}
	}
	if stored, _ := store.GetNodeAccessLanding(ctx, "nk_l"); stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t4) {
		t.Fatalf("refresh timestamp after addition = %v, want %v", stored.PathsUpdatedAt, t4)
	}
}

// nodeChainWriteFaultStore records and can fail the shared path write path so
// timestamp and rollback ordering can be observed without a database. It
// records the refreshedAt pointer passed by the app so tests can assert node
// callers always pass their injected clock time.
type nodeChainWriteFaultStore struct {
	*memStore
	replaceErr   error
	replaceCalls int
	refreshTimes []*time.Time
}

func (s *nodeChainWriteFaultStore) ReplaceNodeAccessPaths(ctx context.Context, landing domain.NodeKey, expectRevision string, paths []domain.NodeAccessPath, refreshedAt *time.Time) (bool, error) {
	s.replaceCalls++
	if refreshedAt == nil {
		s.refreshTimes = append(s.refreshTimes, nil)
	} else {
		v := *refreshedAt
		s.refreshTimes = append(s.refreshTimes, &v)
	}
	if s.replaceErr != nil {
		return false, s.replaceErr
	}
	return s.memStore.ReplaceNodeAccessPaths(ctx, landing, expectRevision, paths, refreshedAt)
}

// nodeChainReadCountingStore counts and can fail the node catalog/health reads
// made by the ordinary path-refresh entry.
type nodeChainReadCountingStore struct {
	*memStore
	listConfigsErr   error
	getHealthErr     error
	listConfigsCalls int
	getHealthCalls   int
}

func (s *nodeChainReadCountingStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.listConfigsCalls++
	if s.listConfigsErr != nil {
		return nil, s.listConfigsErr
	}
	return s.memStore.ListNodeConfigs(ctx)
}

func (s *nodeChainReadCountingStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.getHealthCalls++
	if s.getHealthErr != nil {
		return nil, s.getHealthErr
	}
	return s.memStore.GetHealthIndex(ctx)
}

// TestReplaceNodeAccessPathsSnapshotTagAndTimestampRules drives the shared
// write path directly with injected configs/health: a prior-only order change
// keeps the active tag set and reports no change, a removed node's path is
// soft-disabled (active=0) without compacting or deleting rows, a new path adds
// its tag, and the automatic timestamp advances to the caller's clock time on
// every successful refresh even when the active tag set is unchanged, while
// paths are written every time.
func TestReplaceNodeAccessPathsSnapshotTagAndTimestampRules(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	landing := newNodeAccessTestLanding(t, base, "nk_l")
	store := &nodeChainWriteFaultStore{memStore: base}
	t0 := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

	configs := nodeTestConfigs()
	health := domain.HealthIndex{"nk_l": {State: domain.HealthHealthy}}
	changed, err := replaceNodeAccessPathsWithSnapshot(ctx, store, landing, rankNodeChainRelays(configs, health), t0)
	if err != nil || !changed {
		t.Fatalf("first replace changed=%v err=%v", changed, err)
	}
	if store.replaceCalls != 1 || len(store.refreshTimes) != 1 || store.refreshTimes[0] == nil || !store.refreshTimes[0].Equal(t0) {
		t.Fatalf("first replace calls: replace=%d refreshTimes=%v, want one call stamped %v", store.replaceCalls, store.refreshTimes, t0)
	}
	firstTags := pathTags(mustListNodeAccessPaths(t, base, "nk_l"))
	if len(firstTags) != 4 {
		t.Fatalf("first active tags = %v, want 4", firstTags)
	}
	stored, err := base.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t0) {
		t.Fatalf("first refresh timestamp = %v, want %v", stored.PathsUpdatedAt, t0)
	}

	// Prior-only reorder: same active tag set, so paths are written again and
	// the set is unchanged; changed is false, but the successful refresh still
	// records the new clock time as the last refresh time.
	t1 := t0.Add(time.Hour)
	health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(500)}
	health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(100)}
	health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(300)}
	changed, err = replaceNodeAccessPathsWithSnapshot(ctx, store, landing, rankNodeChainRelays(configs, health), t1)
	if err != nil || changed {
		t.Fatalf("prior reorder changed=%v err=%v, want false", changed, err)
	}
	if store.replaceCalls != 2 {
		t.Fatalf("path write skipped when the tag set is unchanged: replace calls = %d, want 2", store.replaceCalls)
	}
	if len(store.refreshTimes) != 2 || store.refreshTimes[1] == nil || !store.refreshTimes[1].Equal(t1) {
		t.Fatalf("unchanged-set refresh times = %v, want the second call stamped %v", store.refreshTimes, t1)
	}
	stored, err = base.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t1) {
		t.Fatalf("refresh timestamp after unchanged set = %v, want %v", stored.PathsUpdatedAt, t1)
	}
	if got := pathTags(mustListNodeAccessPaths(t, base, "nk_l")); !reflect.DeepEqual(got, firstTags) {
		t.Fatalf("active tags after reorder = %v, want %v", got, firstTags)
	}

	// Removing a node soft-disables its path (active=0) without deleting rows.
	t2 := t1.Add(time.Hour)
	removed := []domain.NodeConfig{nodeTestConfigs()[0], nodeTestConfigs()[1], nodeTestConfigs()[3]}
	changed, err = replaceNodeAccessPathsWithSnapshot(ctx, store, landing, rankNodeChainRelays(removed, health), t2)
	if err != nil || !changed {
		t.Fatalf("removal changed=%v err=%v", changed, err)
	}
	if stored, _ = base.GetNodeAccessLanding(ctx, "nk_l"); stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t2) {
		t.Fatalf("refresh timestamp after removal = %v, want %v", stored.PathsUpdatedAt, t2)
	}
	paths := mustListNodeAccessPaths(t, base, "nk_l")
	wantAfterRemoval := []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_c/nk_l"}
	if got := pathTags(paths); !reflect.DeepEqual(got, wantAfterRemoval) {
		t.Fatalf("active tags after removal = %v, want %v", got, wantAfterRemoval)
	}
	rows := memPathRows(base, "nk_l")
	if len(rows) != 4 {
		t.Fatalf("stored path rows after removal = %d, want 4", len(rows))
	}
	activeCount := 0
	for _, row := range rows {
		if row.Active {
			activeCount++
		}
	}
	if activeCount != 3 {
		t.Fatalf("active rows after removal = %d, want 3", activeCount)
	}

	// A new relay path enters the top 3 and adds its tag.
	t3 := t2.Add(time.Hour)
	added := append(append([]domain.NodeConfig(nil), removed...), domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	health["nk_d"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(10)}
	changed, err = replaceNodeAccessPathsWithSnapshot(ctx, store, landing, rankNodeChainRelays(added, health), t3)
	if err != nil || !changed {
		t.Fatalf("addition changed=%v err=%v", changed, err)
	}
	if stored, _ = base.GetNodeAccessLanding(ctx, "nk_l"); stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t3) {
		t.Fatalf("refresh timestamp after addition = %v, want %v", stored.PathsUpdatedAt, t3)
	}
	wantAfterAddition := []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_c/nk_l", "p:nk_d/nk_l"}
	if got := pathTags(mustListNodeAccessPaths(t, base, "nk_l")); !reflect.DeepEqual(got, wantAfterAddition) {
		t.Fatalf("active tags after addition = %v, want %v", got, wantAfterAddition)
	}
}

// TestReplaceNodeAccessPathsSnapshotErrors covers the error returns of the
// shared write path: a write failure surfaces as an error with changed=false
// and leaves the previous paths, refresh time and path health untouched (the
// store commits paths and timestamp atomically). The retired candidate-read
// failure case no longer exists because the new write path performs no read
// before writing (the store computes the active tag set diff inside its
// transaction).
func TestReplaceNodeAccessPathsSnapshotErrors(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	landing := newNodeAccessTestLanding(t, base, "nk_l")
	configs := nodeTestConfigs()
	health := domain.HealthIndex{"nk_l": {State: domain.HealthHealthy}}
	t0 := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)

	// Path write failure: changed is false, the caller's clock time was passed
	// but never committed, no timestamp is advanced and no path is persisted.
	if err := base.setPathsUpdatedAt(ctx, landing.LandingNodeKey, t0); err != nil {
		t.Fatal(err)
	}
	store := &nodeChainWriteFaultStore{memStore: base, replaceErr: errors.New("replace paths failed")}
	if changed, err := replaceNodeAccessPathsWithSnapshot(ctx, store, landing, rankNodeChainRelays(configs, health), t1); err == nil || changed {
		t.Fatalf("write failure changed=%v err=%v, want false and an error", changed, err)
	}
	if len(store.refreshTimes) != 1 || store.refreshTimes[0] == nil || !store.refreshTimes[0].Equal(t1) {
		t.Fatalf("write failure refresh times = %v, want one call stamped %v", store.refreshTimes, t1)
	}
	stored, err := base.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t0) {
		t.Fatalf("updated_at advanced despite write failure: %v", stored.PathsUpdatedAt)
	}
	if paths := mustListNodeAccessPaths(t, base, "nk_l"); len(paths) != 0 {
		t.Fatalf("paths persisted despite write failure: %+v", paths)
	}

	// Establish a committed path set with health, then fail the combined
	// replacement: the whole transaction rolls back.
	if changed, err := replaceNodeAccessPathsWithSnapshot(ctx, &nodeChainWriteFaultStore{memStore: base}, landing, rankNodeChainRelays(configs, health), t0); err != nil || !changed {
		t.Fatalf("baseline replace changed=%v err=%v, want true and nil", changed, err)
	}
	before := mustListNodeAccessPaths(t, base, "nk_l")
	if len(before) != 4 {
		t.Fatalf("baseline paths = %d, want 4", len(before))
	}
	lat := int64(90)
	if err := base.SetNodeAccessPathHealth(ctx, "nk_l", before[0].Tag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 90, SuccessCount: 1, SampleCount: 1,
	}); err != nil {
		t.Fatal(err)
	}
	before = mustListNodeAccessPaths(t, base, "nk_l")
	store = &nodeChainWriteFaultStore{memStore: base, replaceErr: errors.New("stamp updated_at failed")}
	changed, err := replaceNodeAccessPathsWithSnapshot(ctx, store, landing, rankNodeChainRelays(configs, health), t1)
	if err == nil || changed {
		t.Fatalf("timestamp failure changed=%v err=%v, want false and an error", changed, err)
	}
	if len(store.refreshTimes) != 1 || store.refreshTimes[0] == nil || !store.refreshTimes[0].Equal(t1) {
		t.Fatalf("timestamp failure refresh times = %v, want one call stamped %v", store.refreshTimes, t1)
	}
	after := mustListNodeAccessPaths(t, base, "nk_l")
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("paths changed after rolled-back write failure:\n before=%+v\n after=%+v", before, after)
	}
	if stored, _ := base.GetNodeAccessLanding(ctx, "nk_l"); stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(t0) {
		t.Fatalf("refresh time advanced after rolled-back write failure: %v", stored.PathsUpdatedAt)
	}
	idx, err := base.GetNodeAccessPathHealth(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if got := idx[before[0].Tag]; got.SuccessCount != 1 || got.SampleCount != 1 {
		t.Fatalf("path health after rolled-back write failure = %+v", got)
	}
}

// TestRefreshNodeAccessPathsForCatalogReadsAndErrors pins the catalog refresh
// entry's read/error guarantees: one pass reads configs/health once for all
// landings, reads no configs/health when no landing rows exist or the catalog
// fingerprint is unchanged, and a configs or health read failure aborts before
// writing paths or recording the fingerprint so the next pass retries.
func TestRefreshNodeAccessPathsForCatalogReadsAndErrors(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store := &nodeChainReadCountingStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 4, 5, 6, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	// Catalog without node access landings: only ListNodeAccessLandings runs
	// (no node config/health read).
	a.Catalog.refreshNodeAccessPathsForCatalog(ctx)
	if store.listConfigsCalls != 0 || store.getHealthCalls != 0 {
		t.Fatalf("landing-less catalog read configs/health: %d/%d", store.listConfigsCalls, store.getHealthCalls)
	}

	landing := newNodeAccessTestLanding(t, base, "nk_l")

	// Configs read failure: no health read, no path write, no fingerprint.
	store.listConfigsErr = errors.New("configs failed")
	a.Catalog.refreshNodeAccessPathsForCatalog(ctx)
	if store.listConfigsCalls != 1 || store.getHealthCalls != 0 {
		t.Fatalf("config read failure reads: configs=%d health=%d, want 1/0", store.listConfigsCalls, store.getHealthCalls)
	}
	if len(mustListNodeAccessPaths(t, base, landing.LandingNodeKey)) != 0 || a.Catalog.nodeCatalogFP != "" {
		t.Fatal("config read failure wrote paths or recorded fingerprint")
	}
	store.listConfigsErr = nil

	// Health read failure: fingerprint not recorded, paths untouched.
	store.getHealthErr = errors.New("health failed")
	a.Catalog.refreshNodeAccessPathsForCatalog(ctx)
	if store.listConfigsCalls != 2 || store.getHealthCalls != 1 {
		t.Fatalf("health read failure reads: configs=%d health=%d, want 2/1", store.listConfigsCalls, store.getHealthCalls)
	}
	if len(mustListNodeAccessPaths(t, base, landing.LandingNodeKey)) != 0 || a.Catalog.nodeCatalogFP != "" {
		t.Fatal("health read failure wrote paths or recorded fingerprint")
	}
	store.getHealthErr = nil

	// Successful retry: 1 configs + 1 health read, 4 paths written, caller
	// clock stamped, fingerprint recorded.
	a.Catalog.refreshNodeAccessPathsForCatalog(ctx)
	if store.listConfigsCalls != 3 || store.getHealthCalls != 2 {
		t.Fatalf("successful retry reads: configs=%d health=%d, want 3/2 cumulative", store.listConfigsCalls, store.getHealthCalls)
	}
	if paths := mustListNodeAccessPaths(t, base, landing.LandingNodeKey); len(paths) != 4 {
		t.Fatalf("paths after retry = %d, want 4", len(paths))
	}
	if stored, _ := base.GetNodeAccessLanding(ctx, landing.LandingNodeKey); stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(clock.now) {
		t.Fatalf("retry refresh time = %v, want %v", stored.PathsUpdatedAt, clock.now)
	}
	if a.Catalog.nodeCatalogFP == "" {
		t.Fatal("successful refresh did not record node catalog fingerprint")
	}

	// Unchanged fingerprint: one configs read to compute fingerprint, zero
	// health reads, no path writes.
	store.listConfigsCalls = 0
	store.getHealthCalls = 0
	before := mustListNodeAccessPaths(t, base, landing.LandingNodeKey)
	a.Catalog.refreshNodeAccessPathsForCatalog(ctx)
	if store.listConfigsCalls != 1 || store.getHealthCalls != 0 {
		t.Fatalf("unchanged fingerprint reads: configs=%d health=%d, want 1/0", store.listConfigsCalls, store.getHealthCalls)
	}
	after := mustListNodeAccessPaths(t, base, landing.LandingNodeKey)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("unchanged fingerprint rewrote paths:\n before=%+v\n after=%+v", before, after)
	}
}

func TestSelectNodeAccessHops(t *testing.T) {
	configs := nodeTestConfigs()
	routes := nodeRoutesFromConfigs(configs)
	landing := domain.NodeKey("nk_l")
	health := domain.HealthIndex{
		"nk_l": {State: domain.HealthHealthy},
		"nk_a": {State: domain.HealthHealthy},
		"nk_b": {State: domain.HealthHealthy},
		"nk_c": {State: domain.HealthUnknown},
	}
	cands := nodeAccessPathsFromRelays(landing, rankNodeChainRelays(configs, health))
	byHops := func(hops ...domain.NodeKey) domain.NodeAccessPath {
		for _, c := range cands {
			if sameNodeChainHops(c.Hops, hops) {
				return c
			}
		}
		t.Fatalf("candidate %v not found in %+v", hops, cands)
		return domain.NodeAccessPath{}
	}
	latA, latB, latL := int64(80), int64(200), int64(300)
	pathHealth := domain.PathHealthIndex{
		byHops("nk_a", "nk_l").Tag: {State: domain.HealthHealthy, LatencyMS: &latA, EWMAms: 80, SampleCount: 1},
		byHops("nk_b", "nk_l").Tag: {State: domain.HealthHealthy, LatencyMS: &latB, EWMAms: 200, SampleCount: 1},
		byHops("nk_l").Tag:         {State: domain.HealthHealthy, LatencyMS: &latL, EWMAms: 300, SampleCount: 1},
	}
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	selectHops := func(cands []domain.NodeAccessPath, ph domain.PathHealthIndex, h domain.HealthIndex) []domain.NodeKey {
		return selectNodeAccessHopsAt(landing, cands, ph, routes, h, now, 50, 0)
	}
	hops := selectHops(cands, pathHealth, health)
	want := []domain.NodeKey{"nk_a", "nk_l"}
	if !sameNodeChainHops(hops, want) {
		t.Fatalf("selected hops = %v, want %v", hops, want)
	}

	// A down transit node is never selected even if its path health is fastest.
	health["nk_b"] = domain.Health{State: domain.HealthDown}
	fast := int64(10)
	pathHealth[byHops("nk_b", "nk_l").Tag] = domain.NodeAccessPathHealth{State: domain.HealthHealthy, LatencyMS: &fast, EWMAms: 10, SampleCount: 1}
	if got := selectHops(cands, pathHealth, health); !sameNodeChainHops(got, want) {
		t.Fatalf("selected down-transit hops = %v, want %v", got, want)
	}

	// Unmeasured candidates rank behind measured ones.
	delete(pathHealth, byHops("nk_a", "nk_l").Tag)
	got := selectHops(cands, pathHealth, health)
	if !sameNodeChainHops(got, []domain.NodeKey{"nk_l"}) {
		t.Fatalf("selected with unmeasured fast path = %v, want direct", got)
	}

	// Landing down without a fresh end-to-end sample means nothing is
	// selectable.
	downHealth := domain.HealthIndex{"nk_l": {State: domain.HealthDown}}
	if got := selectHops(cands, pathHealth, downHealth); len(got) != 0 {
		t.Fatalf("selected hops with down landing = %v", got)
	}

	// A candidate whose hops end at a different landing is ignored instead of
	// being selected: the landing is an explicit input now, so the retired
	// "mixed landings are rejected" branch is replaced by per-candidate
	// validation (hops must end at the requested landing).
	mixed := append([]domain.NodeAccessPath(nil), cands...)
	mixed = append(mixed, testPath("nk_b", "nk_a", "nk_b"))
	if got := selectHops(mixed, pathHealth, health); !sameNodeChainHops(got, []domain.NodeKey{"nk_l"}) {
		t.Fatalf("selected hops with a foreign-landing candidate = %v, want direct [nk_l]", got)
	}

	// An empty landing selects nothing (non-nil empty slice).
	if got := selectNodeAccessHopsAt("", cands, pathHealth, routes, health, now, 50, 0); got == nil || len(got) != 0 {
		t.Fatalf("selected hops for empty landing = %#v, want non-nil empty slice", got)
	}
}

func TestCatalogNodeAccessViewAndCatalogRefresh(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	landing, err := store.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_l"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testReplaceNodeAccessPathsFromStore(ctx, store, landing, time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	landing, err = store.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if got := len(mustListNodeAccessPaths(t, store, landing.LandingNodeKey)); got != 4 {
		t.Fatalf("landing paths after replace = %d, want 4", got)
	}
	engine := &fakeEngine{}
	clock := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}

	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(policy.NodeAccessLandings) != 1 || len(policy.NodeAccessLandings[0].Paths) != 4 {
		t.Fatalf("policy node access paths = %+v, want 1 landing with 4 paths", policy.NodeAccessLandings)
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
	hops, ok := a.Catalog.NodeAccessHops(ctx, "nk_l")
	if !ok || len(hops) != 1 || hops[0] != "nk_l" {
		t.Fatalf("NodeAccessHops = %v, %v, want [nk_l]", hops, ok)
	}

	// First Refresh records the node catalog fingerprint.
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := store.GetNodeAccessLanding(ctx, "nk_l"); got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(clock.now) {
		t.Fatalf("catalog refresh timestamp = %v, want %v", got.PathsUpdatedAt, clock.now)
	}
	// Catalog change adds a fast transit node: Refresh regenerates the enabled
	// landing's paths (count stays at the managed cap of 4; nk_d enters top 3
	// relays) without any recursive Refresh call.
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	store.health["nk_d"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(10)}
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	paths, err := store.ListNodeAccessPaths(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	hasD := false
	for _, c := range paths {
		if len(c.Hops) == 2 && c.Hops[0] == "nk_d" {
			hasD = true
		}
	}
	if len(paths) != 4 || !hasD {
		t.Fatalf("paths after catalog refresh = %+v, want 4 including nk_d relay", paths)
	}
}
