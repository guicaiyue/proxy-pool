package store

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func atomicNodeChain(t *testing.T, st *Store, name string) domain.Chain {
	t.Helper()
	chain, err := st.CreateChain(context.Background(), domain.Chain{
		Name: name, Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l",
		MinHops: 2, MaxHops: 2, CandidateLimit: 8,
	})
	if err != nil {
		t.Fatalf("CreateChain %s: %v", name, err)
	}
	return chain
}

func atomicNodeCandidate(chainID int64, slot int, node domain.NodeKey) domain.ChainCandidate {
	hops := []domain.NodeKey{node, "nk_l"}
	return domain.ChainCandidate{
		ChainID: chainID, Slot: slot, Hops: hops,
		PathKey: domain.NodeChainPathKey(chainID, "nk_l", hops), Active: true,
	}
}

func installStampWriteCounter(t *testing.T, st *Store) {
	t.Helper()
	for _, stmt := range []string{
		`CREATE TABLE stamp_writes (chain_id INTEGER)`,
		`CREATE TRIGGER count_stamp AFTER UPDATE OF candidates_updated_at ON chains
		 BEGIN INSERT INTO stamp_writes (chain_id) VALUES (NEW.id); END`,
	} {
		if _, err := st.writeDB.Exec(stmt); err != nil {
			t.Fatalf("install stamp counter: %v", err)
		}
	}
}

func stampWriteCount(t *testing.T, st *Store, chainID int64) int {
	t.Helper()
	var n int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM stamp_writes WHERE chain_id = ?`, chainID).Scan(&n); err != nil {
		t.Fatalf("read stamp write count: %v", err)
	}
	return n
}

// TestReplaceChainCandidatesStampsRefreshTimeAtomically covers first write,
// partial path replacement, identical set and empty set: every successful
// refresh with a non-nil refreshedAt commits exactly one timestamp write, while
// stable path_keys keep their candidate row ID/slot and health. A nil
// refreshedAt writes candidates without touching the refresh time.
func TestReplaceChainCandidatesStampsRefreshTimeAtomically(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	chain := atomicNodeChain(t, st, "atomic-stamps")
	installStampWriteCounter(t, st)

	if got, _ := st.GetChain(ctx, chain.ID); got.CandidatesUpdatedAt != nil {
		t.Fatalf("new chain candidates_updated_at = %v, want nil", got.CandidatesUpdatedAt)
	}
	t0 := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	t3 := t2.Add(time.Minute)
	t4 := t3.Add(time.Minute)

	// First write.
	a := atomicNodeCandidate(chain.ID, 0, "nk_a")
	b := atomicNodeCandidate(chain.ID, 1, "nk_b")
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, b}, &t0); err != nil {
		t.Fatalf("first replace: %v", err)
	}
	first, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(first) != 2 {
		t.Fatalf("first candidates = %+v, %v", first, err)
	}
	aID, bID := first[0].ID, first[1].ID
	if first[0].PathKey != a.PathKey || first[0].Slot != 0 || first[1].PathKey != b.PathKey || first[1].Slot != 1 {
		t.Fatalf("first candidates = %+v", first)
	}
	// Health rows for both paths.
	latA, latB := int64(80), int64(120)
	healthA := domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &latA, EWMAms: 80,
		SuccessCount: 2, SampleCount: 2, Source: "probe", UpdatedAt: t0,
	}
	healthB := domain.ChainCandidateHealth{
		State: domain.HealthDegraded, LatencyMS: &latB, EWMAms: 120,
		FailureCount: 1, ConsecutiveFailures: 1, SampleCount: 2, Source: "probe", UpdatedAt: t0,
	}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, a.PathKey, healthA); err != nil {
		t.Fatal(err)
	}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, b.PathKey, healthB); err != nil {
		t.Fatal(err)
	}
	mustStamp := func(want time.Time) {
		t.Helper()
		got, err := st.GetChain(ctx, chain.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Revision != chain.Revision {
			t.Fatalf("refresh timestamp bumped chain revision: %q -> %q", chain.Revision, got.Revision)
		}
		if got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(want) {
			t.Fatalf("candidates_updated_at = %v, want %v", got.CandidatesUpdatedAt, want)
		}
	}
	mustStamp(t0)
	if got := stampWriteCount(t, st, chain.ID); got != 1 {
		t.Fatalf("stamp writes after first replace = %d, want 1", got)
	}

	// Identical set: IDs, slots and health stay; the refresh time still moves.
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, b}, &t1); err != nil {
		t.Fatalf("same-set replace: %v", err)
	}
	same, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(same) != 2 {
		t.Fatalf("same-set candidates = %+v, %v", same, err)
	}
	if same[0].ID != aID || same[1].ID != bID || !reflect.DeepEqual(same[0].Health, healthA) || !reflect.DeepEqual(same[1].Health, healthB) {
		t.Fatalf("same-set replace changed row identity or health: %+v", same)
	}
	mustStamp(t1)
	if got := stampWriteCount(t, st, chain.ID); got != 2 {
		t.Fatalf("stamp writes after same-set replace = %d, want 2", got)
	}

	// Partial replacement: a keeps ID/slot/health, c is new, b is removed.
	c := atomicNodeCandidate(chain.ID, 1, "nk_c")
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, c}, &t2); err != nil {
		t.Fatalf("partial replace: %v", err)
	}
	partial, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(partial) != 2 {
		t.Fatalf("partial candidates = %+v, %v", partial, err)
	}
	if partial[0].PathKey != a.PathKey || partial[0].ID != aID || partial[0].Slot != 0 || !reflect.DeepEqual(partial[0].Health, healthA) {
		t.Fatalf("retained candidate = %+v, want ID %d slot 0 and preserved health", partial[0], aID)
	}
	if partial[1].PathKey != c.PathKey || partial[1].ID == aID || partial[1].ID == bID {
		t.Fatalf("new candidate = %+v", partial[1])
	}
	if _, ok := idxOrEmpty(t, st, chain.ID)[b.PathKey]; ok {
		t.Fatal("removed candidate b still returned by GetChainCandidateHealth")
	}
	mustStamp(t2)
	if got := stampWriteCount(t, st, chain.ID); got != 3 {
		t.Fatalf("stamp writes after partial replace = %d, want 3", got)
	}

	// nil refreshedAt (auto refresh / candidate clear): candidates are written
	// but the refresh time is left untouched, and stable rows keep their IDs.
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, c}, nil); err != nil {
		t.Fatalf("nil-time replace: %v", err)
	}
	kept, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(kept) != 2 {
		t.Fatalf("nil-time candidates = %+v, %v", kept, err)
	}
	if kept[0].ID != aID || kept[0].PathKey != a.PathKey || kept[1].PathKey != c.PathKey {
		t.Fatalf("nil-time replace changed retained rows: %+v", kept)
	}
	mustStamp(t2)
	if got := stampWriteCount(t, st, chain.ID); got != 3 {
		t.Fatalf("stamp writes after nil refreshedAt = %d, want 3", got)
	}

	// Empty set: still a successful node refresh and still stamps the time.
	if err := st.ReplaceChainCandidates(ctx, chain.ID, nil, &t3); err != nil {
		t.Fatalf("empty replace: %v", err)
	}
	if empty, err := st.ListChainCandidates(ctx, chain.ID); err != nil || len(empty) != 0 {
		t.Fatalf("empty candidates = %+v, %v", empty, err)
	}
	mustStamp(t3)
	if got := stampWriteCount(t, st, chain.ID); got != 4 {
		t.Fatalf("stamp writes after empty replace = %d, want 4", got)
	}

	// Re-adding the earlier paths from an empty set preserves their retained
	// health snapshots (candidate row IDs are naturally new after removal).
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, b}, &t4); err != nil {
		t.Fatalf("re-add b: %v", err)
	}
	readded, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(readded) != 2 {
		t.Fatalf("re-added candidates = %+v, %v", readded, err)
	}
	if readded[0].PathKey != a.PathKey || readded[1].PathKey != b.PathKey {
		t.Fatalf("re-added candidates = %+v", readded)
	}
	if !reflect.DeepEqual(readded[0].Health, healthA) || !reflect.DeepEqual(readded[1].Health, healthB) {
		t.Fatalf("re-added health not preserved: %+v", readded)
	}
	mustStamp(t4)
	if got := stampWriteCount(t, st, chain.ID); got != 5 {
		t.Fatalf("stamp writes after re-add = %d, want 5", got)
	}
}

func idxOrEmpty(t *testing.T, st *Store, chainID int64) domain.PathHealthIndex {
	t.Helper()
	idx, err := st.GetChainCandidateHealth(context.Background(), chainID)
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

// TestReplaceChainCandidatesTimestampFailureRollsBack installs a SQLite
// BEFORE UPDATE OF candidates_updated_at trigger that aborts the stamp write.
// The whole replacement must roll back: the previous candidate rows (IDs,
// slots, health) and the previous refresh time stay intact, no timestamp write
// fires, and a retry after removing the trigger succeeds while retaining the
// unchanged row's identity. The first write of a chain behaves the same way.
func TestReplaceChainCandidatesTimestampFailureRollsBack(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	chain := atomicNodeChain(t, st, "atomic-rollback")
	installStampWriteCounter(t, st)

	t0 := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t1.Add(time.Hour)
	a := atomicNodeCandidate(chain.ID, 0, "nk_a")
	b := atomicNodeCandidate(chain.ID, 1, "nk_b")
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, b}, &t0); err != nil {
		t.Fatalf("baseline replace: %v", err)
	}
	latA, latB := int64(80), int64(120)
	healthA := domain.ChainCandidateHealth{State: domain.HealthHealthy, LatencyMS: &latA, EWMAms: 80, SuccessCount: 2, SampleCount: 2, Source: "probe", UpdatedAt: t0}
	healthB := domain.ChainCandidateHealth{State: domain.HealthDegraded, LatencyMS: &latB, EWMAms: 120, FailureCount: 1, SampleCount: 1, Source: "probe", UpdatedAt: t0}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, a.PathKey, healthA); err != nil {
		t.Fatal(err)
	}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, b.PathKey, healthB); err != nil {
		t.Fatal(err)
	}
	before, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(before) != 2 {
		t.Fatalf("baseline candidates = %+v, %v", before, err)
	}
	beforeHealth := idxOrEmpty(t, st, chain.ID)
	beforeChain, err := st.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	baselineWrites := stampWriteCount(t, st, chain.ID)
	if baselineWrites != 1 {
		t.Fatalf("baseline stamp writes = %d, want 1", baselineWrites)
	}
	if _, err := st.writeDB.Exec(`CREATE TRIGGER fail_stamp BEFORE UPDATE OF candidates_updated_at ON chains
		BEGIN SELECT RAISE(ABORT, 'stamp failure'); END`); err != nil {
		t.Fatalf("install failing trigger: %v", err)
	}

	c := atomicNodeCandidate(chain.ID, 1, "nk_c")
	err = st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, c}, &t1)
	if err == nil || !strings.Contains(err.Error(), "stamp failure") {
		t.Fatalf("replace with failing stamp err = %v, want stamp failure", err)
	}
	if got := stampWriteCount(t, st, chain.ID); got != baselineWrites {
		t.Fatalf("stamp writes after aborted replacement = %d, want %d", got, baselineWrites)
	}
	after, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("candidates escaped a rolled-back replacement:\n before=%+v\n after=%+v", before, after)
	}
	afterHealth := idxOrEmpty(t, st, chain.ID)
	if !reflect.DeepEqual(beforeHealth, afterHealth) {
		t.Fatalf("candidate health escaped a rolled-back replacement:\n before=%+v\n after=%+v", beforeHealth, afterHealth)
	}
	afterChain, err := st.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterChain.CandidatesUpdatedAt == nil || !afterChain.CandidatesUpdatedAt.Equal(t0) {
		t.Fatalf("refresh time advanced after aborted replacement: %v", afterChain.CandidatesUpdatedAt)
	}
	if afterChain.Revision != beforeChain.Revision {
		t.Fatalf("revision changed after aborted replacement: %q -> %q", beforeChain.Revision, afterChain.Revision)
	}
	// Both health rows (including the path that was about to be removed) survive.
	var healthRows int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM chain_candidate_health WHERE chain_id = ?`, chain.ID).Scan(&healthRows); err != nil {
		t.Fatal(err)
	}
	if healthRows != 2 {
		t.Fatalf("health rows after aborted replacement = %d, want 2", healthRows)
	}

	if _, err := st.writeDB.Exec(`DROP TRIGGER fail_stamp`); err != nil {
		t.Fatal(err)
	}
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, c}, &t1); err != nil {
		t.Fatalf("retry after dropping trigger: %v", err)
	}
	rows, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(rows) != 2 {
		t.Fatalf("retry candidates = %+v, %v", rows, err)
	}
	if rows[0].ID != before[0].ID || rows[0].Slot != before[0].Slot || !reflect.DeepEqual(rows[0].Health, healthA) {
		t.Fatalf("retry changed retained row identity/health: %+v, want ID %d", rows[0], before[0].ID)
	}
	if rows[1].PathKey != c.PathKey {
		t.Fatalf("retry new row = %+v, want %s", rows[1], c.PathKey)
	}
	if got, _ := st.GetChain(ctx, chain.ID); got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(t1) {
		t.Fatalf("retry refresh time = %v, want %v", got.CandidatesUpdatedAt, t1)
	}
	if got := stampWriteCount(t, st, chain.ID); got != baselineWrites+1 {
		t.Fatalf("stamp writes after retry = %d, want %d", got, baselineWrites+1)
	}

	// Re-adding the removed path keeps its retained health.
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{a, b}, &t2); err != nil {
		t.Fatalf("re-add b: %v", err)
	}
	if got := idxOrEmpty(t, st, chain.ID)[b.PathKey]; !reflect.DeepEqual(got, healthB) {
		t.Fatalf("re-added b health = %+v, want %+v", got, healthB)
	}

	// First write of a fresh chain: an aborted stamp leaves no candidates and
	// no refresh time; a retry commits both.
	fresh := atomicNodeChain(t, st, "atomic-first-write")
	if _, err := st.writeDB.Exec(`CREATE TRIGGER fail_stamp BEFORE UPDATE OF candidates_updated_at ON chains
		BEGIN SELECT RAISE(ABORT, 'stamp failure'); END`); err != nil {
		t.Fatalf("install failing trigger again: %v", err)
	}
	first := atomicNodeCandidate(fresh.ID, 0, "nk_a")
	if err := st.ReplaceChainCandidates(ctx, fresh.ID, []domain.ChainCandidate{first}, &t1); err == nil || !strings.Contains(err.Error(), "stamp failure") {
		t.Fatalf("fresh replace with failing stamp err = %v, want stamp failure", err)
	}
	if got, _ := st.ListChainCandidates(ctx, fresh.ID); len(got) != 0 {
		t.Fatalf("fresh chain candidates escaped a failed first write: %+v", got)
	}
	if got, _ := st.GetChain(ctx, fresh.ID); got.CandidatesUpdatedAt != nil {
		t.Fatalf("fresh chain refresh time escaped a failed first write: %v", got.CandidatesUpdatedAt)
	}
	if got := stampWriteCount(t, st, fresh.ID); got != 0 {
		t.Fatalf("fresh chain stamp writes after failure = %d, want 0", got)
	}
	if _, err := st.writeDB.Exec(`DROP TRIGGER fail_stamp`); err != nil {
		t.Fatal(err)
	}
	if err := st.ReplaceChainCandidates(ctx, fresh.ID, []domain.ChainCandidate{first}, &t1); err != nil {
		t.Fatalf("fresh retry: %v", err)
	}
	if got, _ := st.ListChainCandidates(ctx, fresh.ID); len(got) != 1 || got[0].PathKey != first.PathKey {
		t.Fatalf("fresh retry candidates = %+v", got)
	}
	if got, _ := st.GetChain(ctx, fresh.ID); got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(t1) {
		t.Fatalf("fresh retry refresh time = %v, want %v", got.CandidatesUpdatedAt, t1)
	}
	if got := stampWriteCount(t, st, fresh.ID); got != 1 {
		t.Fatalf("fresh retry stamp writes = %d, want 1", got)
	}
}
