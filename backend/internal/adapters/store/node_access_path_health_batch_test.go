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

func batchNodeAccessLanding(t *testing.T, st *Store, landing domain.NodeKey, relays ...domain.NodeKey) (domain.NodeAccessLanding, []domain.NodeAccessPath) {
	t.Helper()
	ctx := context.Background()
	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding %s: %v", landing, err)
	}
	paths := make([]domain.NodeAccessPath, 0, len(relays)+1)
	paths = append(paths, naTestPath(landing))
	for _, relay := range relays {
		paths = append(paths, naTestPath(landing, relay))
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, paths, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths %s: %v", landing, err)
	}
	return created, paths
}

func TestSetNodeAccessPathHealthBatchWritesAllInOneTransaction(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	_, paths := batchNodeAccessLanding(t, st, landing, "nk_a")
	directTag := domain.PathTerminalTag([]domain.NodeKey{landing})
	relayTag := domain.PathTerminalTag([]domain.NodeKey{"nk_a", landing})

	checked := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	updated := checked.Add(time.Second)
	latency := int64(88)
	samples := make([]domain.NodeAccessPathSample, 0, 25)
	for i := 0; i < 25; i++ {
		samples = append(samples, domain.NodeAccessPathSample{
			At: checked.Add(time.Duration(i) * time.Second), LatencyMS: int64(50 + i), OK: i%5 != 0,
		})
	}
	hA := domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &latency, EWMAms: 77.5, P95ms: 99.5,
		JitterMS: 5.5, SuccessCount: 20, FailureCount: 5, ConsecutiveFailures: 1,
		SampleCount: 25, LastError: "last", CheckedAt: &checked, Stale: true,
		Source: "probe", CooldownUntil: &checked, UpdatedAt: updated, RecentSamples: samples,
	}
	// Empty state/UpdatedAt must normalize to unknown and a store timestamp.
	hB := domain.NodeAccessPathHealth{EWMAms: 120, SampleCount: 1}

	if err := st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		relayTag:  hA,
		directTag: hB,
	}); err != nil {
		t.Fatalf("SetNodeAccessPathHealthBatch: %v", err)
	}

	idx, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessPathHealth: %v", err)
	}
	if len(idx) != 2 {
		t.Fatalf("health rows = %d, want 2: %+v", len(idx), idx)
	}
	gotA := idx[relayTag]
	wantA := hA
	wantA.RecentSamples = samples[len(samples)-domain.NodeAccessPathSampleWindow:]
	if !reflect.DeepEqual(gotA, wantA) {
		t.Fatalf("health A = %+v, want %+v", gotA, wantA)
	}
	gotB := idx[directTag]
	if gotB.State != domain.HealthUnknown || gotB.EWMAms != 120 || gotB.SampleCount != 1 {
		t.Fatalf("health B = %+v", gotB)
	}
	if gotB.UpdatedAt.IsZero() {
		t.Fatal("health B updated_at was not defaulted")
	}
	if len(gotA.RecentSamples) != domain.NodeAccessPathSampleWindow ||
		gotA.RecentSamples[0].LatencyMS != 55 || gotA.RecentSamples[len(gotA.RecentSamples)-1].LatencyMS != 74 {
		t.Fatalf("recent samples not trimmed to the newest window: %+v", gotA.RecentSamples)
	}

	// ListNodeAccessPaths exposes the batch-written snapshots as well.
	list, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths: %v", err)
	}
	if len(list) != 2 || len(paths) != 2 {
		t.Fatalf("paths after batch = %+v", list)
	}
	for _, p := range list {
		switch p.Tag {
		case relayTag:
			if p.Health.EWMAms != 77.5 || p.Health.CooldownUntil == nil || !p.Health.CooldownUntil.Equal(checked) {
				t.Fatalf("relay path health = %+v", p.Health)
			}
		case directTag:
			if p.Health.EWMAms != 120 {
				t.Fatalf("direct path health = %+v", p.Health)
			}
		default:
			t.Fatalf("unexpected path tag %q", p.Tag)
		}
	}

	// A second batch overwrites selected rows and keeps the others.
	hA2 := domain.NodeAccessPathHealth{State: domain.HealthDegraded, EWMAms: 200, Source: "probe2"}
	if err := st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		relayTag: hA2,
	}); err != nil {
		t.Fatalf("second batch: %v", err)
	}
	idx, err = st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessPathHealth second: %v", err)
	}
	if idx[relayTag].State != domain.HealthDegraded || idx[relayTag].EWMAms != 200 || idx[relayTag].CooldownUntil != nil {
		t.Fatalf("health A second = %+v", idx[relayTag])
	}
	if idx[directTag].EWMAms != 120 {
		t.Fatalf("health B changed by partial batch: %+v", idx[directTag])
	}
}

func TestSetNodeAccessPathHealthBatchGuardsRollback(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	batchNodeAccessLanding(t, st, landing, "nk_a", "nk_b")
	tagA := domain.PathTerminalTag([]domain.NodeKey{"nk_a", landing})
	tagB := domain.PathTerminalTag([]domain.NodeKey{"nk_b", landing})

	baselineAt := time.Date(2026, 12, 19, 7, 0, 0, 0, time.UTC)
	baseline := domain.NodeAccessPathHealth{
		State: domain.HealthDegraded, EWMAms: 111, SampleCount: 3, Source: "base", UpdatedAt: baselineAt,
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, tagA, baseline); err != nil {
		t.Fatalf("baseline SetNodeAccessPathHealth: %v", err)
	}
	updated := domain.NodeAccessPathHealth{State: domain.HealthHealthy, EWMAms: 10, SampleCount: 4, Source: "new"}
	ts := fmtTime(nowUTC())

	assertBaseline := func(label string) {
		t.Helper()
		idx, err := st.GetNodeAccessPathHealth(ctx, landing)
		if err != nil {
			t.Fatalf("%s: GetNodeAccessPathHealth: %v", label, err)
		}
		if !reflect.DeepEqual(idx[tagA], baseline) {
			t.Fatalf("%s: health A = %+v, want baseline %+v", label, idx[tagA], baseline)
		}
		if _, ok := idx[tagB]; ok {
			t.Fatalf("%s: rollback leaked a health row for B: %+v", label, idx[tagB])
		}
		if len(idx) != 1 {
			t.Fatalf("%s: health rows = %d, want 1", label, len(idx))
		}
	}

	// Missing landing => not found, nothing written.
	err := st.SetNodeAccessPathHealthBatch(ctx, "nk_missing", map[string]domain.NodeAccessPathHealth{
		tagA: updated, tagB: updated,
	})
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing landing err = %v, want ErrNotFound", err)
	}
	assertBaseline("missing landing")

	// A missing tag in the same batch must roll back the valid update.
	// "zzzz" sorts after the content tags and "0000" sorts before them; both
	// orders must leave the baseline untouched.
	for _, missing := range []string{"zzzz-not-active", "0000-not-active"} {
		err = st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
			tagA:    updated,
			tagB:    updated,
			missing: updated,
		})
		if !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("missing tag %q err = %v, want ErrNotFound", missing, err)
		}
		assertBaseline("missing tag " + missing)
	}

	// Inactive path row => not found. Add then remove a relay path so it is
	// soft-disabled (active=0) with no health row.
	relayC := naTestPath(landing, "nk_c")
	withC := []domain.NodeAccessPath{naTestPath(landing), naTestPath(landing, "nk_a"), naTestPath(landing, "nk_b"), relayC}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, "1", withC, nil); err != nil {
		t.Fatalf("add relay c: %v", err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, "1", []domain.NodeAccessPath{naTestPath(landing), naTestPath(landing, "nk_a"), naTestPath(landing, "nk_b")}, nil); err != nil {
		t.Fatalf("disable relay c: %v", err)
	}
	err = st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		tagA: updated, relayC.Tag: updated,
	})
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("inactive path err = %v, want ErrNotFound", err)
	}
	assertBaseline("inactive path")

	// Raw active row with hops whose tail is not the landing.
	insertPath := func(relay, hopsRaw, tag string, active int) {
		t.Helper()
		if _, err := st.writeDB.ExecContext(ctx, `INSERT INTO node_access_paths
			(landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			string(landing), relay, hopsRaw, tag, active, ts, ts); err != nil {
			t.Fatalf("insert path %s: %v", tag, err)
		}
	}
	insertPath("nk_bad", `["nk_bad"]`, "p:nk_bad/nk_land", 1)
	err = st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		tagA: updated, "p:nk_bad/nk_land": updated,
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid path hops err = %v, want ErrInvalid", err)
	}
	assertBaseline("invalid path hops")

	// Raw active row with valid hops but a mismatched tag.
	insertPath("nk_c2", `["nk_c2","nk_land"]`, "not-the-tag", 1)
	err = st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		tagA: updated, "not-the-tag": updated,
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("mismatched tag err = %v, want ErrInvalid", err)
	}
	assertBaseline("mismatched tag")

	// Invalid health state / blank tag => invalid before any write.
	err = st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		tagA: updated, tagB: {State: domain.HealthState("bogus")},
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid health state err = %v, want ErrInvalid", err)
	}
	assertBaseline("invalid health state")

	err = st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		tagA: updated, "   ": updated,
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("blank tag err = %v, want ErrInvalid", err)
	}
	assertBaseline("blank tag")
}

func TestSetNodeAccessPathHealthBatchEmptyMap(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	batchNodeAccessLanding(t, st, landing, "nk_a")
	tagA := domain.PathTerminalTag([]domain.NodeKey{"nk_a", landing})

	// Empty map still validates landing existence and writes nothing.
	if err := st.SetNodeAccessPathHealthBatch(ctx, landing, nil); err != nil {
		t.Fatalf("empty map: %v", err)
	}
	if err := st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{}); err != nil {
		t.Fatalf("empty map literal: %v", err)
	}
	if err := st.SetNodeAccessPathHealthBatch(ctx, "nk_other", map[string]domain.NodeAccessPathHealth{}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("empty map missing landing err = %v, want ErrNotFound", err)
	}
	if err := st.SetNodeAccessPathHealthBatch(ctx, "nk_land", nil); err != nil {
		t.Fatalf("empty map on existing landing err = %v", err)
	}
	if err := st.SetNodeAccessPathHealthBatch(ctx, "", nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("empty map blank landing err = %v, want ErrInvalid", err)
	}
	idx, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil || len(idx) != 0 {
		t.Fatalf("health after empty batch = %+v, %v; want none", idx, err)
	}
	if _, ok := idx[tagA]; ok {
		t.Fatal("empty batch wrote a health row")
	}
}

func TestSetNodeAccessPathHealthBatchInsideCallerTxRollsBack(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	batchNodeAccessLanding(t, st, landing, "nk_a")
	tagA := domain.PathTerminalTag([]domain.NodeKey{"nk_a", landing})
	health := domain.NodeAccessPathHealth{State: domain.HealthHealthy, EWMAms: 42, Source: "tx"}

	// A successful batch joins the caller's transaction and commits with it.
	if err := st.Tx(ctx, func(tx *Store) error {
		return tx.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
			tagA: health,
		})
	}); err != nil {
		t.Fatalf("batch in committed tx: %v", err)
	}
	idx, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil || idx[tagA].EWMAms != 42 {
		t.Fatalf("health after committed tx = %+v, %v", idx, err)
	}

	// A caller rollback after a successful batch must discard the batch.
	sentinel := errors.New("caller rollback")
	err = st.Tx(ctx, func(tx *Store) error {
		if err := tx.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
			tagA: {State: domain.HealthDown, EWMAms: 999},
		}); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("tx err = %v, want sentinel", err)
	}
	idx, err = st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil || idx[tagA].EWMAms != 42 || idx[tagA].State != domain.HealthHealthy {
		t.Fatalf("health after caller rollback = %+v, %v; want original", idx, err)
	}

	// A failing batch inside a caller tx leaves no partial rows and the
	// caller sees the guard error.
	err = st.Tx(ctx, func(tx *Store) error {
		return tx.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
			tagA:      {State: domain.HealthDown},
			"missing": {State: domain.HealthDown},
		})
	})
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("failing batch in tx err = %v, want ErrNotFound", err)
	}
	idx, err = st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil || idx[tagA].State != domain.HealthHealthy || len(idx) != 1 {
		t.Fatalf("health after failing batch in tx = %+v, %v", idx, err)
	}
}

func TestSetNodeAccessPathHealthBatchConcurrentWrites(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_land")
	relays := []domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_d"}
	_, paths := batchNodeAccessLanding(t, st, landing, relays...)

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers*3)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			p := paths[w%len(paths)]
			errs <- st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
				p.Tag: {State: domain.HealthHealthy, EWMAms: float64(100 + w), SampleCount: w + 1, Source: "probe"},
			})
		}(w)
	}
	// Concurrent whole-landing batches and readers must not race or corrupt rows.
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			all := make(map[string]domain.NodeAccessPathHealth, len(paths))
			for i, p := range paths {
				all[p.Tag] = domain.NodeAccessPathHealth{State: domain.HealthDegraded, EWMAms: float64(1000 + i), Source: "all"}
			}
			errs <- st.SetNodeAccessPathHealthBatch(ctx, landing, all)
		}()
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, err := st.GetNodeAccessPathHealth(ctx, landing); err != nil {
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
	idx, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessPathHealth: %v", err)
	}
	if len(idx) != len(paths) {
		t.Fatalf("health rows after concurrent writes = %d, want %d", len(idx), len(paths))
	}
	for _, p := range paths {
		h, ok := idx[p.Tag]
		if !ok {
			t.Fatalf("missing health row for %s", p.Tag)
		}
		if h.State != domain.HealthHealthy && h.State != domain.HealthDegraded {
			t.Fatalf("unexpected health state for %s: %+v", p.Tag, h)
		}
		if h.EWMAms <= 0 || h.SampleCount < 0 {
			t.Fatalf("unexpected health values for %s: %+v", p.Tag, h)
		}
	}
}
