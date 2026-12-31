package store

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestListAllNodeAccessPathsMatchesPerLandingList(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 1, 2, 3, 0, time.UTC)

	// Landing 1: several active paths with partial health coverage.
	l1 := domain.NodeKey("l1")
	batchNodeAccessLanding(t, st, l1, "nk_a", "nk_b")
	lat := int64(42)
	relayATag := domain.PathTerminalTag([]domain.NodeKey{"nk_a", l1})
	if err := st.SetNodeAccessPathHealth(ctx, l1, relayATag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 42, P95ms: 50, JitterMS: 2,
		SuccessCount: 7, SampleCount: 8, CheckedAt: &now, Source: "probe", UpdatedAt: now,
		RecentSamples: []domain.NodeAccessPathSample{{At: now, LatencyMS: 42, OK: true}},
	}); err != nil {
		t.Fatal(err)
	}
	// l1Paths[1] and l1Paths[2] intentionally have no health rows.

	// Landing 2: no paths at all -> omitted from the batch map.
	l2 := domain.NodeKey("l2")
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: l2}); err != nil {
		t.Fatal(err)
	}

	// Landing 3: active path plus an inactive path that still has a retained
	// health row (must appear in neither ListNodeAccessPaths nor the batch map).
	l3 := domain.NodeKey("l3")
	_, l3Paths := batchNodeAccessLanding(t, st, l3, "nk_old")
	oldTag := l3Paths[1].Tag
	if err := st.SetNodeAccessPathHealth(ctx, l3, oldTag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, l3, "1", []domain.NodeAccessPath{l3Paths[0]}, nil); err != nil {
		t.Fatalf("soft-disable l3 relay path: %v", err)
	}

	// Landing 4: has a landing row, but every path is inactive -> omitted.
	l4 := domain.NodeKey("l4")
	batchNodeAccessLanding(t, st, l4, "nk_only_inactive")
	if _, err := st.ReplaceNodeAccessPaths(ctx, l4, "1", nil, nil); err != nil {
		t.Fatalf("disable all l4 paths: %v", err)
	}

	// Landing 5: active paths without any health rows (default unknown).
	l5 := domain.NodeKey("l5")
	batchNodeAccessLanding(t, st, l5, "nk_c")

	landings := []domain.NodeKey{l1, l2, l3, l4, l5}
	counter := &countingDBTX{inner: st.r}
	st.r = counter
	all, err := st.ListAllNodeAccessPaths(ctx)
	st.r = counter.inner
	if err != nil {
		t.Fatalf("ListAllNodeAccessPaths: %v", err)
	}
	if counter.n != 2 {
		t.Fatalf("ListAllNodeAccessPaths issued %d SQL queries, want fixed 2", counter.n)
	}
	for _, l := range landings {
		want, err := st.ListNodeAccessPaths(ctx, l)
		if err != nil {
			t.Fatalf("ListNodeAccessPaths(%s): %v", l, err)
		}
		got, ok := all[l]
		if len(want) == 0 {
			if ok {
				t.Fatalf("landing %s has no active paths but is present in batch map: %+v", l, got)
			}
			continue
		}
		if !ok {
			t.Fatalf("landing %s with %d active paths missing from batch map", l, len(want))
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("landing %s batch paths differ from ListNodeAccessPaths:\n got=%+v\nwant=%+v", l, got, want)
		}
	}
	for _, p := range all[l3] {
		if p.Tag == oldTag {
			t.Fatalf("inactive path %s leaked into batch result for landing %s", oldTag, l3)
		}
	}
}
