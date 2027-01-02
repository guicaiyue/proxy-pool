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

	// Landing 1: one active relay path carrying its latest sample.
	l1 := domain.NodeKey("l1")
	_, l1Paths := batchNodeAccessLanding(t, st, l1, "nk_a")
	lat := int64(42)
	if ok, err := st.SetNodeAccessPathSample(ctx, l1, l1Paths[0].Tag, &lat, now); err != nil || !ok {
		t.Fatalf("SetNodeAccessPathSample l1: %v %v", ok, err)
	}

	// Landing 2: no paths at all -> omitted from the batch map.
	l2 := domain.NodeKey("l2")
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: l2}); err != nil {
		t.Fatal(err)
	}

	// Landing 3: active direct path plus a soft-inactive relay path that keeps
	// its retained sample (must appear in neither ListNodeAccessPaths nor the
	// batch map).
	l3 := domain.NodeKey("l3")
	_, l3Paths := batchNodeAccessLanding(t, st, l3, "nk_old")
	oldTag := l3Paths[0].Tag
	if ok, err := st.SetNodeAccessPathSample(ctx, l3, oldTag, &lat, now); err != nil || !ok {
		t.Fatalf("SetNodeAccessPathSample l3: %v %v", ok, err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, l3, "1", []domain.NodeAccessPath{naTestPath(l3)}, nil); err != nil {
		t.Fatalf("soft-disable l3 relay path: %v", err)
	}

	// Landing 4: has a landing row, but every path is inactive -> omitted.
	l4 := domain.NodeKey("l4")
	batchNodeAccessLanding(t, st, l4, "nk_only_inactive")
	if _, err := st.ReplaceNodeAccessPaths(ctx, l4, "1", nil, nil); err != nil {
		t.Fatalf("disable all l4 paths: %v", err)
	}

	// Landing 5: active path without any sample (latency nil).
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
	if counter.n != 1 {
		t.Fatalf("ListAllNodeAccessPaths issued %d SQL queries, want fixed 1", counter.n)
	}
	if len(all[l1]) != 1 || all[l1][0].LatencyMS == nil || *all[l1][0].LatencyMS != lat || all[l1][0].CheckedAt == nil || !all[l1][0].CheckedAt.Equal(now) {
		t.Fatalf("batch l1 path sample = %+v", all[l1])
	}
	if len(all[l5]) != 1 || all[l5][0].LatencyMS != nil {
		t.Fatalf("batch l5 unmeasured path = %+v", all[l5])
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
