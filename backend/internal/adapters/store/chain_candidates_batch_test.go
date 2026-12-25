package store

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func batchNodeChain(t *testing.T, st *Store, name string, landing domain.NodeKey, paths ...[]domain.NodeKey) (domain.Chain, []domain.ChainCandidate) {
	t.Helper()
	ctx := context.Background()
	chain, err := st.CreateChain(ctx, domain.Chain{
		Name: name, Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
	})
	if err != nil {
		t.Fatalf("CreateChain %s: %v", name, err)
	}
	cands := make([]domain.ChainCandidate, 0, len(paths))
	for i, hops := range paths {
		cands = append(cands, domain.ChainCandidate{
			ChainID: chain.ID, Slot: i, Hops: hops,
			PathKey: domain.NodeChainPathKey(chain.ID, landing, hops), Active: true,
		})
	}
	if err := st.ReplaceChainCandidates(ctx, chain.ID, cands, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates %s: %v", name, err)
	}
	return chain, cands
}

func TestSetChainCandidateHealthBatchWritesAllInOneTransaction(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	chain, cands := batchNodeChain(t, st, "node", landing,
		[]domain.NodeKey{"nk_a", "nk_land"},
		[]domain.NodeKey{"nk_land"},
	)
	checked := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	updated := checked.Add(time.Second)
	latency := int64(88)
	samples := make([]domain.ChainCandidateSample, 0, 25)
	for i := 0; i < 25; i++ {
		samples = append(samples, domain.ChainCandidateSample{
			At: checked.Add(time.Duration(i) * time.Second), LatencyMS: int64(50 + i), OK: i%5 != 0,
		})
	}
	hA := domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &latency, EWMAms: 77.5, P95ms: 99.5,
		JitterMS: 5.5, SuccessCount: 20, FailureCount: 5, ConsecutiveFailures: 1,
		SampleCount: 25, LastError: "last", CheckedAt: &checked, Stale: true,
		Source: "probe", CooldownUntil: &checked, UpdatedAt: updated, RecentSamples: samples,
	}
	// Empty state/UpdatedAt must normalize to unknown and a store timestamp.
	hB := domain.ChainCandidateHealth{EWMAms: 120, SampleCount: 1}

	if err := st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: hA,
		cands[1].PathKey: hB,
	}); err != nil {
		t.Fatalf("SetChainCandidateHealthBatch: %v", err)
	}

	idx, err := st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth: %v", err)
	}
	if len(idx) != 2 {
		t.Fatalf("health rows = %d, want 2: %+v", len(idx), idx)
	}
	gotA := idx[cands[0].PathKey]
	wantA := hA
	wantA.RecentSamples = samples[len(samples)-domain.ChainCandidateSampleWindow:]
	if !reflect.DeepEqual(gotA, wantA) {
		t.Fatalf("health A = %+v, want %+v", gotA, wantA)
	}
	gotB := idx[cands[1].PathKey]
	if gotB.State != domain.HealthUnknown || gotB.EWMAms != 120 || gotB.SampleCount != 1 {
		t.Fatalf("health B = %+v", gotB)
	}
	if gotB.UpdatedAt.IsZero() {
		t.Fatal("health B updated_at was not defaulted")
	}
	if len(gotA.RecentSamples) != domain.ChainCandidateSampleWindow ||
		gotA.RecentSamples[0].LatencyMS != 55 || gotA.RecentSamples[len(gotA.RecentSamples)-1].LatencyMS != 74 {
		t.Fatalf("recent samples not trimmed to the newest window: %+v", gotA.RecentSamples)
	}

	// ListChainCandidates exposes the batch-written snapshots as well.
	list, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatalf("ListChainCandidates: %v", err)
	}
	if len(list) != 2 || list[0].Health.EWMAms != 77.5 || list[1].Health.EWMAms != 120 {
		t.Fatalf("candidates after batch = %+v", list)
	}

	// A second batch overwrites selected rows and keeps the others.
	hA2 := domain.ChainCandidateHealth{State: domain.HealthDegraded, EWMAms: 200, Source: "probe2"}
	if err := st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: hA2,
	}); err != nil {
		t.Fatalf("second batch: %v", err)
	}
	idx, err = st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth second: %v", err)
	}
	if idx[cands[0].PathKey].State != domain.HealthDegraded || idx[cands[0].PathKey].EWMAms != 200 {
		t.Fatalf("health A second = %+v", idx[cands[0].PathKey])
	}
	if idx[cands[1].PathKey].EWMAms != 120 {
		t.Fatalf("health B changed by partial batch: %+v", idx[cands[1].PathKey])
	}
}

func TestSetChainCandidateHealthBatchGuardsRollback(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	chain, cands := batchNodeChain(t, st, "node", landing,
		[]domain.NodeKey{"nk_a", "nk_land"},
		[]domain.NodeKey{"nk_b", "nk_land"},
	)
	baselineAt := time.Date(2026, 12, 19, 7, 0, 0, 0, time.UTC)
	baseline := domain.ChainCandidateHealth{
		State: domain.HealthDegraded, EWMAms: 111, SampleCount: 3, Source: "base", UpdatedAt: baselineAt,
	}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, cands[0].PathKey, baseline); err != nil {
		t.Fatalf("baseline SetChainCandidateHealth: %v", err)
	}
	updated := domain.ChainCandidateHealth{State: domain.HealthHealthy, EWMAms: 10, SampleCount: 4, Source: "new"}
	ts := fmtTime(nowUTC())

	assertBaseline := func(label string) {
		t.Helper()
		idx, err := st.GetChainCandidateHealth(ctx, chain.ID)
		if err != nil {
			t.Fatalf("%s: GetChainCandidateHealth: %v", label, err)
		}
		if !reflect.DeepEqual(idx[cands[0].PathKey], baseline) {
			t.Fatalf("%s: health A = %+v, want baseline %+v", label, idx[cands[0].PathKey], baseline)
		}
		if _, ok := idx[cands[1].PathKey]; ok {
			t.Fatalf("%s: rollback leaked a health row for B: %+v", label, idx[cands[1].PathKey])
		}
		if len(idx) != 1 {
			t.Fatalf("%s: health rows = %d, want 1", label, len(idx))
		}
	}

	// Wrong landing => conflict, nothing written.
	err := st.SetChainCandidateHealthBatch(ctx, chain.ID, "nk_other", map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: updated, cands[1].PathKey: updated,
	})
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("wrong landing err = %v, want ErrConflict", err)
	}
	assertBaseline("wrong landing")

	// Missing chain => not found.
	err = st.SetChainCandidateHealthBatch(ctx, 999999, landing, map[string]domain.ChainCandidateHealth{cands[0].PathKey: updated})
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing chain err = %v, want ErrNotFound", err)
	}

	// Auto chain => conflict.
	auto, err := st.CreateChain(ctx, domain.Chain{Name: "auto", Enabled: true, Mode: domain.ChainModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.ReplaceChainCandidates(ctx, auto.ID, []domain.ChainCandidate{storeAutoCandidate(auto.ID, 0, "pa", "nk_a")}, nil); err != nil {
		t.Fatal(err)
	}
	err = st.SetChainCandidateHealthBatch(ctx, auto.ID, landing, map[string]domain.ChainCandidateHealth{"pa": updated})
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("auto chain err = %v, want ErrConflict", err)
	}
	if idx, err := st.GetChainCandidateHealth(ctx, auto.ID); err != nil || len(idx) != 0 {
		t.Fatalf("auto chain health = %+v, %v; want none", idx, err)
	}

	// A missing path_key in the same batch must roll back the valid update.
	// "zzzz" sorts after the hex path_key and "0000" sorts before it; both
	// orders must leave the baseline untouched.
	for _, missing := range []string{"zzzz-not-active", "0000-not-active"} {
		err = st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
			cands[0].PathKey: updated,
			cands[1].PathKey: updated,
			missing:          updated,
		})
		if !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("missing path %q err = %v, want ErrNotFound", missing, err)
		}
		assertBaseline("missing path " + missing)
	}

	// Inactive candidate row => not found; active row with invalid hops or a
	// mismatched path_key => invalid. None may write other rows.
	insertCand := func(slot int, hopsRaw, pathKey string, active int) {
		t.Helper()
		if _, err := st.writeDB.ExecContext(ctx, `INSERT INTO chain_candidates
			(chain_id, slot, hops, path_key, active, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			chain.ID, slot, hopsRaw, pathKey, active, ts, ts); err != nil {
			t.Fatalf("insert candidate: %v", err)
		}
	}
	inactiveHops := `["nk_c","nk_land"]`
	inactiveKey := domain.NodeChainPathKey(chain.ID, landing, []domain.NodeKey{"nk_c", "nk_land"})
	insertCand(10, inactiveHops, inactiveKey, 0)
	err = st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: updated, inactiveKey: updated,
	})
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("inactive candidate err = %v, want ErrNotFound", err)
	}
	assertBaseline("inactive candidate")

	// Active row with hops whose tail is not the landing.
	badHops := `["nk_a"]`
	badKey := domain.NodeChainPathKey(chain.ID, landing, []domain.NodeKey{"nk_a"})
	insertCand(11, badHops, badKey, 1)
	err = st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: updated, badKey: updated,
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid candidate hops err = %v, want ErrInvalid", err)
	}
	assertBaseline("invalid candidate hops")

	// Active row with valid hops but a mismatched path_key.
	goodHops := `["nk_c","nk_land"]`
	insertCand(12, goodHops, "not-the-hash", 1)
	err = st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: updated, "not-the-hash": updated,
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("mismatched path_key err = %v, want ErrInvalid", err)
	}
	assertBaseline("mismatched path_key")

	// Invalid health state / empty path_key => invalid before any write.
	err = st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: updated, cands[1].PathKey: {State: domain.HealthState("bogus")},
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid health state err = %v, want ErrInvalid", err)
	}
	assertBaseline("invalid health state")

	err = st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
		cands[0].PathKey: updated, "   ": updated,
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("blank path_key err = %v, want ErrInvalid", err)
	}
	assertBaseline("blank path_key")
}

func TestSetChainCandidateHealthBatchEmptyMap(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	chain, cands := batchNodeChain(t, st, "node", landing, []domain.NodeKey{"nk_a", "nk_land"})

	// Empty map still validates chain/mode/landing and writes nothing.
	if err := st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, nil); err != nil {
		t.Fatalf("empty map: %v", err)
	}
	if err := st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{}); err != nil {
		t.Fatalf("empty map literal: %v", err)
	}
	if err := st.SetChainCandidateHealthBatch(ctx, chain.ID, "nk_other", map[string]domain.ChainCandidateHealth{}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("empty map wrong landing err = %v, want ErrConflict", err)
	}
	if err := st.SetChainCandidateHealthBatch(ctx, 424242, landing, nil); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("empty map missing chain err = %v, want ErrNotFound", err)
	}
	if err := st.SetChainCandidateHealthBatch(ctx, chain.ID, "", nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("empty map blank landing err = %v, want ErrInvalid", err)
	}
	idx, err := st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil || len(idx) != 0 {
		t.Fatalf("health after empty batch = %+v, %v; want none", idx, err)
	}
	if _, ok := idx[cands[0].PathKey]; ok {
		t.Fatal("empty batch wrote a health row")
	}
}

func TestSetChainCandidateHealthBatchInsideCallerTxRollsBack(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	chain, cands := batchNodeChain(t, st, "node", landing, []domain.NodeKey{"nk_a", "nk_land"})
	health := domain.ChainCandidateHealth{State: domain.HealthHealthy, EWMAms: 42, Source: "tx"}

	// A successful batch joins the caller's transaction and commits with it.
	if err := st.Tx(ctx, func(tx *Store) error {
		return tx.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
			cands[0].PathKey: health,
		})
	}); err != nil {
		t.Fatalf("batch in committed tx: %v", err)
	}
	idx, err := st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil || idx[cands[0].PathKey].EWMAms != 42 {
		t.Fatalf("health after committed tx = %+v, %v", idx, err)
	}

	// A caller rollback after a successful batch must discard the batch.
	sentinel := errors.New("caller rollback")
	err = st.Tx(ctx, func(tx *Store) error {
		if err := tx.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
			cands[0].PathKey: {State: domain.HealthDown, EWMAms: 999},
		}); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("tx err = %v, want sentinel", err)
	}
	idx, err = st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil || idx[cands[0].PathKey].EWMAms != 42 || idx[cands[0].PathKey].State != domain.HealthHealthy {
		t.Fatalf("health after caller rollback = %+v, %v; want original", idx, err)
	}

	// A failing batch inside a caller tx leaves no partial rows and the
	// caller sees the guard error.
	err = st.Tx(ctx, func(tx *Store) error {
		return tx.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
			cands[0].PathKey: {State: domain.HealthDown},
			"missing":        {State: domain.HealthDown},
		})
	})
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("failing batch in tx err = %v, want ErrNotFound", err)
	}
	idx, err = st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil || idx[cands[0].PathKey].State != domain.HealthHealthy || len(idx) != 1 {
		t.Fatalf("health after failing batch in tx = %+v, %v", idx, err)
	}
}

func TestSetChainCandidateHealthBatchConcurrentWrites(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	paths := make([][]domain.NodeKey, 0, 4)
	for _, prefix := range []string{"nk_a", "nk_b", "nk_c", "nk_d"} {
		paths = append(paths, []domain.NodeKey{domain.NodeKey(prefix), landing})
	}
	chain, cands := batchNodeChain(t, st, "node", landing, paths...)

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers*3)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cand := cands[w%len(cands)]
			errs <- st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
				cand.PathKey: {State: domain.HealthHealthy, EWMAms: float64(100 + w), SampleCount: w + 1, Source: "probe"},
			})
		}(w)
	}
	// Concurrent whole-chain batches and readers must not race or corrupt rows.
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			all := make(map[string]domain.ChainCandidateHealth, len(cands))
			for i, c := range cands {
				all[c.PathKey] = domain.ChainCandidateHealth{State: domain.HealthDegraded, EWMAms: float64(1000 + i), Source: "all"}
			}
			errs <- st.SetChainCandidateHealthBatch(ctx, chain.ID, landing, all)
		}()
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, err := st.GetChainCandidateHealth(ctx, chain.ID); err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent batch error: %v", err)
		}
	}
	idx, err := st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth: %v", err)
	}
	if len(idx) != len(cands) {
		t.Fatalf("health rows after concurrent writes = %d, want %d", len(idx), len(cands))
	}
	for _, c := range cands {
		h, ok := idx[c.PathKey]
		if !ok {
			t.Fatalf("missing health row for %s", c.PathKey)
		}
		if h.State != domain.HealthHealthy && h.State != domain.HealthDegraded {
			t.Fatalf("unexpected health state for %s: %+v", c.PathKey, h)
		}
		if h.EWMAms <= 0 || h.SampleCount < 0 {
			t.Fatalf("unexpected health values for %s: %+v", c.PathKey, h)
		}
	}
}
