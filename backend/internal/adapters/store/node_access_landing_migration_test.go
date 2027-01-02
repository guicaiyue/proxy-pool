package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestNodeAccessLandingCreateReadAndPathsTimestamp(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding: %v", err)
	}
	if created.LandingNodeKey != landing || created.Revision != "1" {
		t.Fatalf("new landing = %+v", created)
	}
	if created.PathsUpdatedAt != nil {
		t.Fatalf("new landing paths_updated_at = %v", created.PathsUpdatedAt)
	}
	at := time.Date(2026, 12, 19, 3, 4, 5, 0, time.UTC)
	paths := []domain.NodeAccessPath{sampleOf(naTestPath(landing, "nk_a"), 75, at)}
	changed, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, paths, &at)
	if err != nil || !changed {
		t.Fatalf("ReplaceNodeAccessPaths with time changed=%v err=%v", changed, err)
	}
	got, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != created.Revision {
		t.Fatalf("paths timestamp bumped revision: %q -> %q", created.Revision, got.Revision)
	}
	if got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(at) {
		t.Fatalf("paths_updated_at = %v, want %v", got.PathsUpdatedAt, at)
	}
	// A nil refreshedAt leaves the stored refresh time untouched.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, paths, nil)
	if err != nil || changed {
		t.Fatalf("ReplaceNodeAccessPaths without time changed=%v err=%v", changed, err)
	}
	got, _ = st.GetNodeAccessLanding(ctx, landing)
	if got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(at) {
		t.Fatalf("nil refreshedAt changed paths_updated_at: %v, want %v", got.PathsUpdatedAt, at)
	}
	// A non-nil zero time is rejected instead of falling back to the store
	// clock, and it must not write anything.
	zero := time.Time{}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, paths, &zero); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("zero refreshedAt err = %v, want ErrInvalid", err)
	}
	if got, _ = st.GetNodeAccessLanding(ctx, landing); got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(at) {
		t.Fatalf("zero refreshedAt changed paths_updated_at: %v", got.PathsUpdatedAt)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "missing_landing", created.Revision, nil, &at); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing landing err = %v, want ErrNotFound", err)
	}

	list, err := st.ListNodeAccessLandings(ctx)
	if err != nil || len(list) != 1 || list[0].LandingNodeKey != landing {
		t.Fatalf("ListNodeAccessLandings = %+v, %v", list, err)
	}
}

func TestReplaceNodeAccessPathsValidation(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatal(err)
	}
	hops := []domain.NodeKey{"nk_a", landing}
	valid := domain.NodeAccessPath{
		LandingNodeKey: landing, RelayNodeKey: "nk_a", Hops: hops,
		Tag: domain.PathTerminalTag(hops), Active: true,
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{valid}, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths valid path: %v", err)
	}
	list, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(list) != 1 || list[0].Tag != valid.Tag || list[0].Hops[0] != "nk_a" {
		t.Fatalf("landing paths = %+v, %v", list, err)
	}

	bad := []struct {
		name string
		path domain.NodeAccessPath
	}{
		{"tail not landing", domain.NodeAccessPath{
			LandingNodeKey: landing, Hops: []domain.NodeKey{"nk_a"},
			Tag: domain.PathTerminalTag([]domain.NodeKey{"nk_a"}),
		}},
		{"landing repeated in prefix", domain.NodeAccessPath{
			LandingNodeKey: landing, Hops: []domain.NodeKey{"nk_land", "nk_a", "nk_land"},
			Tag: domain.PathTerminalTag([]domain.NodeKey{"nk_land", "nk_a", "nk_land"}),
		}},
		{"wrong tag", domain.NodeAccessPath{
			LandingNodeKey: landing, RelayNodeKey: "nk_a", Hops: hops, Tag: "deadbeef",
		}},
		{"wrong relay", domain.NodeAccessPath{
			LandingNodeKey: landing, RelayNodeKey: "nk_b", Hops: hops, Tag: domain.PathTerminalTag(hops),
		}},
	}
	for _, tc := range bad {
		_, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{tc.path}, nil)
		if !errors.Is(err, domain.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", tc.name, err)
		}
	}
	// Failed replacements must leave the existing path set untouched.
	list, err = st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(list) != 1 || list[0].Tag != valid.Tag {
		t.Fatalf("paths after rejected replace = %+v, %v", list, err)
	}

	// Direct [landing] path is valid and becomes the single active path.
	direct := naTestPath(landing)
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct}, nil); err != nil {
		t.Fatalf("direct landing path: %v", err)
	}
	list, err = st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(list) != 1 || list[0].Tag != direct.Tag {
		t.Fatalf("paths with direct = %+v, %v", list, err)
	}
	// A landing holds at most one active path.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{valid, direct}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("two active paths err = %v, want ErrInvalid", err)
	}
}

func TestNodeAccessLandingSourceNotProtected(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	src := mustCreateSource(t, st, tsrc("main", 10))
	nodes := []domain.NodeRecord{
		trec("nk_land", "Land", "land.example", 443, "pl"),
		trec("nk_a", "A", "a.example", 443, "pa"),
	}
	_, res := applySnapshot(t, st, src.ID, nodes, domain.SourceRunApplied)
	if len(res.Protected) != 0 {
		t.Fatalf("unexpected protected = %+v", res.Protected)
	}
	landing, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_land"})
	if err != nil {
		t.Fatal(err)
	}
	if len(landing.Hops) != 0 {
		t.Fatalf("landing hops = %v, want empty", landing.Hops)
	}

	// The source drops nk_land (referenced only by the landing's
	// landing_node_key); landings never pin nodes, so the node is deleted and
	// the landing row is left for reconcile to clean up.
	_, res2 := applySnapshot(t, st, src.ID, []domain.NodeRecord{trec("nk_a", "A", "a.example", 443, "pa")}, domain.SourceRunApplied)
	if len(res2.Protected) != 0 {
		t.Fatalf("protected = %+v, want none", res2.Protected)
	}
	if _, err := st.GetNode(ctx, "nk_land"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("landing node still present: %v", err)
	}
	if _, err := st.GetNodeAccessLanding(ctx, "nk_land"); err != nil {
		t.Fatalf("landing row should be left for reconcile: %v", err)
	}
}

func TestNodeQualityStateCRUD(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	src := mustCreateSource(t, st, tsrc("main", 10))
	applySnapshot(t, st, src.ID, []domain.NodeRecord{
		trec("nk_a", "A", "a.example", 443, "pa"),
		trec("nk_b", "B", "b.example", 443, "pb"),
	}, domain.SourceRunApplied)

	if _, ok, err := st.GetNodeQualityState(ctx, "nk_a"); err != nil || ok {
		t.Fatalf("missing quality state = ok:%v err:%v", ok, err)
	}
	now := time.Date(2026, 12, 19, 5, 6, 7, 0, time.UTC)
	changed := now.Add(-time.Hour)
	probed := now.Add(-2 * time.Minute)
	bw := 120.5
	state := domain.NodeQualityState{
		NodeKey: "nk_a", Tier: domain.NodeTierHigh, QualityScore: 0.87,
		PurityNorm: 0.9, StabilityNorm: 0.8, BandwidthMbps: &bw,
		LastProbeAt: &probed, LastTierChangeAt: &changed, Reason: "stable high quality",
		UpdatedAt: now,
	}
	if err := st.SetNodeQualityState(ctx, state); err != nil {
		t.Fatalf("SetNodeQualityState: %v", err)
	}
	got, ok, err := st.GetNodeQualityState(ctx, "nk_a")
	if err != nil || !ok {
		t.Fatalf("GetNodeQualityState = ok:%v err:%v", ok, err)
	}
	if !reflect.DeepEqual(got, state) {
		t.Fatalf("quality state = %+v, want %+v", got, state)
	}
	// Zero tier defaults to T2 and zero updated_at uses the store clock.
	if err := st.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: "nk_b", QualityScore: 0.1, Reason: "trial"}); err != nil {
		t.Fatalf("SetNodeQualityState default: %v", err)
	}
	b, ok, err := st.GetNodeQualityState(ctx, "nk_b")
	if err != nil || !ok || b.Tier != domain.NodeTierNormal || b.UpdatedAt.IsZero() {
		t.Fatalf("default quality state = %+v ok=%v err=%v", b, ok, err)
	}
	// Upsert updates tier/score.
	state.QualityScore = 0.4
	state.Tier = domain.NodeTierNormal
	if err := st.SetNodeQualityState(ctx, state); err != nil {
		t.Fatalf("update quality state: %v", err)
	}
	list, err := st.ListNodeQualityStates(ctx)
	if err != nil || len(list) != 2 || list[0].NodeKey != "nk_a" || list[1].NodeKey != "nk_b" {
		t.Fatalf("ListNodeQualityStates = %+v, %v", list, err)
	}
	if list[0].QualityScore != 0.4 || list[0].Tier != domain.NodeTierNormal {
		t.Fatalf("updated quality state = %+v", list[0])
	}
	// Invalid tier is rejected; missing node violates the FK.
	bad := state
	bad.Tier = domain.NodeTier(9)
	if err := st.SetNodeQualityState(ctx, bad); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid tier err = %v", err)
	}
	if err := st.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: "nk_missing"}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("missing node FK err = %v", err)
	}
	// Delete is idempotent; node deletion cascades quality state.
	if err := st.DeleteNodeQualityState(ctx, "nk_b"); err != nil {
		t.Fatalf("DeleteNodeQualityState: %v", err)
	}
	if err := st.DeleteNodeQualityState(ctx, "nk_b"); err != nil {
		t.Fatalf("DeleteNodeQualityState missing: %v", err)
	}
	if _, ok, _ := st.GetNodeQualityState(ctx, "nk_b"); ok {
		t.Fatal("quality state still present after delete")
	}
	if _, err := st.writeDB.ExecContext(ctx, `DELETE FROM nodes WHERE node_key = 'nk_a'`); err != nil {
		t.Fatalf("delete node: %v", err)
	}
	if _, ok, _ := st.GetNodeQualityState(ctx, "nk_a"); ok {
		t.Fatal("quality state not cascaded on node delete")
	}
}
