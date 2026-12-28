package runtime

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestBuildSpecIgnoresNodeChainRefreshTimestamp proves the real Manager's
// BuildSpec/EngineHash ignores a node chain's candidates_updated_at (and the
// policy revision derived from it): advancing only that timestamp and the
// snapshot revision keeps the engine spec hash identical, while a real
// candidate path change still changes it.
func TestBuildSpecIgnoresNodeChainRefreshTimestamp(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	chainID := int64(70)
	landing := domain.NodeKey("nk_l")
	base := []domain.ChainCandidate{
		nodeChainCandidate(chainID, 0, landing, "nk_a", landing),
		nodeChainCandidate(chainID, 1, landing, landing),
	}
	nodes := nodeChainNodeConfigs()
	t0 := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(6 * time.Hour)

	build := func(revision string, stamp time.Time, candidates []domain.ChainCandidate) string {
		t.Helper()
		policy := nodeChainPolicy(chainID, landing, candidates)
		// Only managed node-access chains are built by BuildSpec now, so the
		// chain must be managed for its candidates to reach the engine hash.
		policy.Chains[0].Managed = true
		policy.Revision = revision
		policy.Chains[0].CandidatesUpdatedAt = &stamp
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
	hashT1 := build("rev_timestamp_1", t1, base)
	if hashT0 != hashT1 {
		t.Fatalf("advancing candidates_updated_at changed the engine spec hash: %s vs %s", hashT0, hashT1)
	}
	// Sanity check: a real candidate path change does change the spec hash.
	more := append(append([]domain.ChainCandidate(nil), base...),
		nodeChainCandidate(chainID, 2, landing, "nk_b", landing))
	hashChanged := build("rev_timestamp_1", t1, more)
	if hashChanged == hashT1 {
		t.Fatalf("adding a candidate path did not change the engine spec hash: %s", hashChanged)
	}
}
