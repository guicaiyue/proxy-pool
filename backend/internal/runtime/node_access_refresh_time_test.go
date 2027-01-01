package runtime

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestBuildSpecIgnoresNodeAccessPathsRefreshTimestamp proves the real
// Manager's BuildSpec/EngineHash ignores paths_updated_at and scan ranks:
// policy-only changes keep the engine hash identical, while a real path
// change still changes it.
func TestBuildSpecIgnoresNodeAccessPathsRefreshTimestamp(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	landing := domain.NodeKey("nk_l")
	base := []domain.NodeAccessPath{
		testPath(landing, "nk_a", landing),
		testPath(landing, landing),
	}
	nodes := nodeAccessNodeConfigs()
	t0 := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(6 * time.Hour)

	build := func(revision string, stamp time.Time, paths []domain.NodeAccessPath) string {
		t.Helper()
		policy := nodeAccessLandingPolicy(landing, paths)
		policy.Revision = revision
		policy.NodeAccessLandings[0].PathsUpdatedAt = &stamp
		spec, err := m.BuildSpec(app.EngineInput{Revision: revision, Policy: policy, Nodes: nodes})
		if err != nil {
			t.Fatalf("BuildSpec(%s): %v", revision, err)
		}
		hash, err := domain.EngineHash(spec)
		if err != nil {
			t.Fatalf("EngineHash(%s): %v", revision, err)
		}
		return hash
	}

	hashT0 := build("rev_timestamp_0", t0, base)
	reranked := append([]domain.NodeAccessPath(nil), base...)
	reranked[0].ScanRank, reranked[1].ScanRank = reranked[1].ScanRank, reranked[0].ScanRank
	hashT1 := build("rev_timestamp_1", t1, reranked)
	if hashT0 != hashT1 {
		t.Fatalf("advancing paths_updated_at and changing rank changed the engine spec hash: %s vs %s", hashT0, hashT1)
	}
	// Sanity check: a real path change does change the spec hash.
	more := append(append([]domain.NodeAccessPath(nil), base...),
		testPath(landing, "nk_b", landing))
	hashChanged := build("rev_timestamp_1", t1, more)
	if hashChanged == hashT1 {
		t.Fatalf("adding a path did not change the engine spec hash: %s", hashChanged)
	}
}
