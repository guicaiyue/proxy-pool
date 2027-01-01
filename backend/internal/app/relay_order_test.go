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
	h := relayPoolTestHealth(now, 60)
	settings := domain.DefaultSettings()
	if !relayScanDue(relayScanTarget{}, h, settings, now, last) {
		t.Fatal("the full-pool comparison is due once the 4h interval has passed")
	}
	h.CheckedAt = &last
	if !relayScanDue(relayScanTarget{}, h, settings, now, last) {
		t.Fatal("a stale direct sample must not suppress the due comparison")
	}
	configs := []domain.NodeConfig{relayPoolTestConfig("L")}
	before := nodeCatalogFingerprint(configs)
	configs[0].DNSServers = []string{"1.1.1.1"}
	if nodeCatalogFingerprint(configs) == before {
		t.Fatal("changed effective node DNS must invalidate an in-flight comparison")
	}
}

func TestRelayOrderIncludesDirectWithoutDisplacingVerifiedBackups(t *testing.T) {
	for _, tc := range []struct {
		name   string
		direct int64
		ranks  []int
	}{
		{"direct wins tie", 10, []int{1, 2, 3, 4}},
		{"direct between relays", 15, []int{2, 1, 3, 4}},
		{"direct last", 700, []int{4, 1, 2, 3}},
		{"failed direct", 0, []int{4, 1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := relayMeasurement{paths: relayPaths("L", []domain.NodeKey{"a", "b", "c", "d"})}
			for _, ms := range []int64{tc.direct, 90, 30, 20, 10} {
				row.results = append(row.results, ProbeOutcome{At: time.Unix(1, 0), OK: ms > 0, LatencyMS: ms})
			}
			selected, err := row.winners()
			if err != nil || !slices.Equal(selected, []int{0, 4, 3, 2}) {
				t.Fatalf("winners=%v err=%v", selected, err)
			}
			for pos, idx := range selected {
				if path := row.paths[idx]; path.ScanRank != tc.ranks[pos] {
					t.Fatalf("%s rank=%d want %d", path.Tag, path.ScanRank, tc.ranks[pos])
				}
			}
		})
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

func TestRelayDeparturePreservesSurvivingRanksAndScanClock(t *testing.T) {
	st := &pruneStore{}
	s := &NodeAccessService{store: st}
	paths := relayPaths("L", []domain.NodeKey{"a", "b", "c"})
	for i, rank := range []int{4, 1, 3, 2} {
		paths[i].ScanRank = rank
	}
	changed, err := s.pruneRelayPaths(context.Background(), domain.NodeAccessLanding{LandingNodeKey: "L"}, paths, []domain.NodeKey{"b", "c"})
	if err != nil || !changed || st.stamp != nil || len(st.paths) != 3 {
		t.Fatalf("prune changed=%v err=%v stamp=%v paths=%v", changed, err, st.stamp, st.paths)
	}
	for i, old := range []int{0, 2, 3} {
		if st.paths[i].Tag != paths[old].Tag || st.paths[i].ScanRank != paths[old].ScanRank {
			t.Fatalf("unexpected rank or tag after pruning: %+v", st.paths[i])
		}
	}
}
