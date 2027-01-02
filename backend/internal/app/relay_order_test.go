package app

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestRelayComparisonRejectsObsoleteInputs(t *testing.T) {
	now := time.Unix(50000, 0)
	last := now.Add(-4 * time.Hour)
	settings := domain.DefaultSettings()
	if !relayScanDue(settings, now, last) {
		t.Fatal("the periodic cycle is due once the 4h interval has passed")
	}
	if relayScanDue(settings, now, now.Add(-4*time.Hour+time.Second)) {
		t.Fatal("cycle before the interval must not run")
	}
	configs := []domain.NodeConfig{relayPoolTestConfig("L")}
	before := nodeCatalogFingerprint(configs)
	configs[0].DNSServers = []string{"1.1.1.1"}
	if nodeCatalogFingerprint(configs) == before {
		t.Fatal("changed effective node DNS must invalidate an in-flight comparison")
	}
}

func TestRelayWinnersSelectsSingleFastestPath(t *testing.T) {
	// relayPaths yields [direct n:L, p:a/L (90ms), p:b/L (30ms), p:c/L (20ms),
	// p:d/L (10ms)]; the new model writes back only the single fastest path.
	for _, tc := range []struct {
		name   string
		direct int64
		want   int
	}{
		{"direct wins tie by tag", 10, 0},
		{"fastest relay wins between", 15, 4},
		{"slow direct loses", 700, 4},
		{"failed direct loses", 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := relayMeasurement{paths: relayPaths("L", []domain.NodeKey{"a", "b", "c", "d"})}
			for _, ms := range []int64{tc.direct, 90, 30, 20, 10} {
				row.results = append(row.results, ProbeOutcome{At: time.Unix(1, 0), OK: ms > 0, LatencyMS: ms})
			}
			selected, err := row.winners()
			if err != nil || !slices.Equal(selected, []int{tc.want}) {
				t.Fatalf("winners=%v err=%v, want [%d]", selected, err, tc.want)
			}
		})
	}
	// An incomplete measurement (any outcome missing At) never selects a path.
	incomplete := relayMeasurement{
		paths:   relayPaths("L", []domain.NodeKey{"a"}),
		results: []ProbeOutcome{{OK: true, LatencyMS: 10, At: time.Unix(1, 0)}, {OK: true, LatencyMS: 5}},
	}
	if got, err := incomplete.winners(); err == nil || len(got) != 0 {
		t.Fatalf("incomplete winners = %v, %v; want an error and no selection", got, err)
	}
	// All failures select nothing (the current path is kept).
	failed := relayMeasurement{
		paths:   relayPaths("L", []domain.NodeKey{"a"}),
		results: []ProbeOutcome{{At: time.Unix(1, 0)}, {At: time.Unix(1, 0)}},
	}
	if got, err := failed.winners(); err != nil || len(got) != 0 {
		t.Fatalf("failed winners = %v, %v; want no selection without error", got, err)
	}
}

type pruneStore struct {
	Store
	paths []domain.NodeAccessPath
	stamp *time.Time
}

func (s *pruneStore) ReplaceNodeAccessPaths(_ context.Context, _ domain.NodeKey, _ string, paths []domain.NodeAccessPath, stamp *time.Time) (bool, error) {
	s.paths, s.stamp = paths, stamp
	return true, nil
}

func TestRelayPruneKeepsValidCurrentPathOrFallsBackToDirect(t *testing.T) {
	// A valid current transit path survives pruning untouched: no replace call,
	// no paths_updated_at stamp.
	st := &pruneStore{}
	s := &NodeAccessService{store: st}
	valid := []domain.NodeAccessPath{testPath("L", "b", "L")}
	changed, err := s.pruneRelayPaths(context.Background(), domain.NodeAccessLanding{LandingNodeKey: "L"}, valid, map[domain.NodeKey]bool{"L": true, "b": true})
	if err != nil || changed || st.stamp != nil || st.paths != nil {
		t.Fatalf("valid prune changed=%v err=%v stamp=%v paths=%v, want untouched", changed, err, st.stamp, st.paths)
	}
	// A current path through a missing/disabled hop falls back to direct [L]
	// without advancing paths_updated_at.
	st = &pruneStore{}
	s = &NodeAccessService{store: st}
	broken := []domain.NodeAccessPath{testPath("L", "a", "L")}
	changed, err = s.pruneRelayPaths(context.Background(), domain.NodeAccessLanding{LandingNodeKey: "L"}, broken, map[domain.NodeKey]bool{"L": true, "b": true})
	if err != nil || !changed || st.stamp != nil || len(st.paths) != 1 || st.paths[0].Tag != "n:L" {
		t.Fatalf("broken prune changed=%v err=%v stamp=%v paths=%v, want direct n:L without stamp", changed, err, st.stamp, st.paths)
	}
}
