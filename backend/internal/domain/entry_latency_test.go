package domain

import (
	"errors"
	"testing"
)

func int64Ptr(v int64) *int64 { return &v }

func TestFilterMaxLatencyAdmitsOnlyMeasuredFastNodes(t *testing.T) {
	route := NodeRoute{Key: "nk_a", Protocol: "vless", Country: "jp"}
	filter := Filter{MaxLatencyMS: int64Ptr(500)}
	cases := []struct {
		name  string
		lat   *int64
		state HealthState
		want  bool
	}{
		{"fast", int64Ptr(420), HealthHealthy, true},
		{"exactly at the limit", int64Ptr(500), HealthHealthy, true},
		{"too slow", int64Ptr(501), HealthHealthy, false},
		{"never measured", nil, HealthHealthy, false},
		{"down", int64Ptr(100), HealthDown, false},
	}
	for _, tc := range cases {
		health := Health{State: tc.state, LatencyMS: tc.lat}
		if got := filter.Matches(route, health, 0); got != tc.want {
			t.Errorf("%s: Matches = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestFilterWithoutLatencyKeepsUnknownLatencyUsable(t *testing.T) {
	route := NodeRoute{Key: "nk_a"}
	if !(Filter{}).Matches(route, Health{State: HealthUnknown}, 0) {
		t.Fatal("unbounded filter rejected an unmeasured node")
	}
}

func TestSelectCandidatesAppliesLatencyGate(t *testing.T) {
	routes := []NodeRoute{{Key: "nk_fast"}, {Key: "nk_slow"}, {Key: "nk_unmeasured"}}
	health := HealthIndex{
		"nk_fast":       {State: HealthHealthy, LatencyMS: int64Ptr(120)},
		"nk_slow":       {State: HealthHealthy, LatencyMS: int64Ptr(900)},
		"nk_unmeasured": {State: HealthUnknown},
	}
	got := SelectCandidates(routes, health, nil, Filter{MaxLatencyMS: int64Ptr(SystemCategoryLowLatencyMS)})
	if len(got) != 1 || got[0] != "nk_fast" {
		t.Fatalf("candidates = %v, want [nk_fast]", got)
	}
}

func TestFilterNormalizeKeepsLatencyAndCopiesPointer(t *testing.T) {
	limit := int64(500)
	f := Filter{MaxLatencyMS: &limit}.Normalize()
	if f.MaxLatencyMS == nil || *f.MaxLatencyMS != 500 {
		t.Fatalf("latency lost in Normalize: %+v", f.MaxLatencyMS)
	}
	if f.MaxLatencyMS == &limit {
		t.Fatal("Normalize kept the caller's pointer instead of a copy")
	}
	if !f.LatencyBounded() {
		t.Fatal("LatencyBounded = false for a bounded filter")
	}
	if (Filter{}).LatencyBounded() {
		t.Fatal("LatencyBounded = true for an unbounded filter")
	}
}

func TestEntryValidateLatencyBounds(t *testing.T) {
	base := Entry{
		Name:       "low latency",
		ListenHost: "127.0.0.1",
		Port:       20000,
		Mode:       EntryModeRandom,
		Strategy:   StrategyRotate,
	}
	ok := base
	ok.Filter = Filter{MaxLatencyMS: int64Ptr(MaxLatencyLimitMS)}
	if err := ok.Validate(); err != nil {
		t.Fatalf("boundary latency rejected: %v", err)
	}
	for _, bad := range []int64{0, -1, MaxLatencyLimitMS + 1} {
		e := base
		e.Filter = Filter{MaxLatencyMS: int64Ptr(bad)}
		if err := e.Validate(); !errors.Is(err, ErrInvalid) {
			t.Fatalf("latency %d: err = %v, want ErrInvalid", bad, err)
		}
	}
	badCategory := base
	badCategory.CategoryID = int64Ptr(0)
	if err := badCategory.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("category_id 0 accepted: %v", err)
	}
}

func TestEntryCategoryValidate(t *testing.T) {
	if err := (EntryCategory{Name: " 低延迟 "}).Validate(); err != nil {
		t.Fatalf("valid category rejected: %v", err)
	}
	if err := (EntryCategory{Name: "   "}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatal("empty category name accepted")
	}
	long := make([]rune, MaxEntryCategoryNameLen+1)
	for i := range long {
		long[i] = 'a'
	}
	if err := (EntryCategory{Name: string(long)}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatal("over-long category name accepted")
	}
}
