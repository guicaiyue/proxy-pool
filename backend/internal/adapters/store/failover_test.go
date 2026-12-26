package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Failover fixtures ---------------------------------------------------------

func failoverTestEntry(t *testing.T, st *Store, name string, port int) domain.Entry {
	t.Helper()
	ensureFailoverTestNodes(t, st)
	entry, err := st.CreateEntry(context.Background(), domain.Entry{
		Name: name, ListenHost: "127.0.0.1", Port: port, Enabled: true, Mode: domain.EntryModeSpecify,
		Listener: domain.ListenerStatus{State: domain.ListenerStopped},
	})
	if err != nil {
		t.Fatalf("CreateEntry(%s): %v", name, err)
	}
	return entry
}

// ensureFailoverTestNodes seeds the node catalog used by the switch-commit
// tests. A committed switch now revalidates the replacement node inside the
// transaction, so the test nodes must exist with a present source instead of
// being bare account-target identifiers.
func ensureFailoverTestNodes(t *testing.T, st *Store) {
	t.Helper()
	ctx := context.Background()
	if _, err := st.GetNode(ctx, "nk_a"); err == nil {
		return
	}
	src := mustCreateSource(t, st, tsrc("failover-fixture", 1))
	records := []domain.NodeRecord{
		trec("nk_a", "A", "a.example", 443, "pa"),
		trec("nk_b", "B", "b.example", 443, "pb"),
		trec("nk_c", "C", "c.example", 443, "pc"),
		trec("nk_d", "D", "d.example", 443, "pd"),
		trec("nk_e", "E", "e.example", 443, "pe"),
	}
	applySnapshot(t, st, src.ID, records, domain.SourceRunApplied)
}

func failoverTestNodeAccount(t *testing.T, st *Store, entryID int64, username string, node domain.NodeKey, enabled bool) domain.Account {
	t.Helper()
	acc, err := st.CreateAccount(context.Background(), domain.Account{
		EntryID: entryID, Username: username, Enabled: enabled,
		Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: node},
	}, "pw-"+username)
	if err != nil {
		t.Fatalf("CreateAccount(%s): %v", username, err)
	}
	return acc
}

func failoverTestChainAccount(t *testing.T, st *Store, entryID int64, username string) domain.Account {
	t.Helper()
	ctx := context.Background()
	chain, err := st.CreateChain(ctx, domain.Chain{Name: "chain-" + username, Enabled: true, Hops: []domain.NodeKey{"nk_x", "nk_y"}})
	if err != nil {
		t.Fatalf("CreateChain: %v", err)
	}
	acc, err := st.CreateAccount(ctx, domain.Account{
		EntryID: entryID, Username: username, Enabled: true,
		Target: &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &chain.ID},
	}, "pw-"+username)
	if err != nil {
		t.Fatalf("CreateAccount(%s): %v", username, err)
	}
	return acc
}

func failoverTestHistoryCount(t *testing.T, st *Store, entryID int64) int {
	t.Helper()
	var n int
	if err := st.writeDB.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM account_failover_switches WHERE entry_id = ?`, entryID).Scan(&n); err != nil {
		t.Fatalf("count switch history: %v", err)
	}
	return n
}

// assertFailoverUnchanged verifies a rejected batch left no account change and
// no history row behind.
func assertFailoverUnchanged(t *testing.T, st *Store, entryID int64, initial []domain.Account) {
	t.Helper()
	ctx := context.Background()
	if n := failoverTestHistoryCount(t, st, entryID); n != 0 {
		t.Fatalf("history rows after rejected batch = %d, want 0", n)
	}
	stored, err := st.ListAccounts(ctx, entryID)
	if err != nil {
		t.Fatalf("ListAccounts: %v", err)
	}
	if len(stored) != len(initial) {
		t.Fatalf("accounts after rejected batch = %d, want %d", len(stored), len(initial))
	}
	for i := range initial {
		if !reflect.DeepEqual(stored[i], initial[i]) {
			t.Errorf("account %d changed after rejected batch:\n got %+v\nwant %+v", initial[i].ID, stored[i], initial[i])
		}
	}
	latest, err := st.LatestAccountFailoverSwitches(ctx, entryID)
	if err != nil {
		t.Fatalf("LatestAccountFailoverSwitches: %v", err)
	}
	if len(latest) != 0 {
		t.Fatalf("latest switches after rejected batch = %+v, want empty map", latest)
	}
}

func TestEntryFailoverRoundTrip(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()

	// Schema: the migration adds the column and the history table.
	if has, err := tableHasColumn(ctx, st.writeDB, "entries", "failover"); err != nil || !has {
		t.Fatalf("entries.failover present = %v, %v", has, err)
	}
	if has, err := tableHasColumn(ctx, st.writeDB, "account_failover_switches", "basis"); err != nil || !has {
		t.Fatalf("account_failover_switches.basis present = %v, %v", has, err)
	}

	order := []string{"jp", "us", "de"}
	failover := &domain.EntryFailover{
		RankBy:        domain.FailoverRankCountry,
		MinimizeReuse: true,
		CountryOrder:  order,
	}
	entry, err := st.CreateEntry(ctx, domain.Entry{
		Name: "pool", ListenHost: "127.0.0.1", Port: 2080, Enabled: true, Mode: domain.EntryModeSpecify,
		Failover: failover, Listener: domain.ListenerStatus{State: domain.ListenerStopped},
	})
	if err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if entry.Failover == nil || !reflect.DeepEqual(entry.Failover, failover) {
		t.Fatalf("created failover = %+v, want %+v", entry.Failover, failover)
	}

	got, err := st.GetEntry(ctx, entry.ID)
	if err != nil {
		t.Fatalf("GetEntry: %v", err)
	}
	if got.Failover == nil || !reflect.DeepEqual(got.Failover, failover) {
		t.Fatalf("reloaded failover = %+v, want %+v", got.Failover, failover)
	}
	entries, err := st.ListEntries(ctx)
	if err != nil || len(entries) != 1 || entries[0].Failover == nil || !reflect.DeepEqual(entries[0].Failover, failover) {
		t.Fatalf("ListEntries failover = %+v, %v", entries, err)
	}

	// The stored JSON keeps country_order's declared preference order (it is
	// not a sorted set) and its rank.
	var raw string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT failover FROM entries WHERE id = ?`, entry.ID).Scan(&raw); err != nil {
		t.Fatalf("read raw failover: %v", err)
	}
	for _, want := range []string{`"rank_by":"country"`, `"minimize_reuse":true`, `"country_order":["jp","us","de"]`} {
		if !strings.Contains(raw, want) {
			t.Errorf("stored failover %s missing %s", raw, want)
		}
	}
	if strings.Index(raw, `"jp"`) > strings.Index(raw, `"us"`) || strings.Index(raw, `"us"`) > strings.Index(raw, `"de"`) {
		t.Errorf("country_order order not preserved in %s", raw)
	}

	// Updating clears failover: explicit nil writes the empty string and reads
	// back as nil (disabled).
	cleared, err := st.UpdateEntry(ctx, entry.ID, entry.Revision, func(e *domain.Entry) error {
		e.Failover = nil
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateEntry clear: %v", err)
	}
	if cleared.Failover != nil || cleared.Revision != "2" {
		t.Fatalf("cleared entry = %+v", cleared)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT failover FROM entries WHERE id = ?`, entry.ID).Scan(&raw); err != nil {
		t.Fatalf("read raw cleared failover: %v", err)
	}
	if raw != "" {
		t.Fatalf("cleared failover column = %q, want empty", raw)
	}
	reloaded, err := st.GetEntry(ctx, entry.ID)
	if err != nil || reloaded.Failover != nil {
		t.Fatalf("reloaded cleared failover = %+v, %v", reloaded.Failover, err)
	}

	// Setting a policy again round-trips a different order and rank.
	next := &domain.EntryFailover{
		RankBy:        domain.FailoverRankQuality,
		MinimizeReuse: false,
		CountryOrder:  []string{"sg", "hk"},
	}
	updated, err := st.UpdateEntry(ctx, entry.ID, cleared.Revision, func(e *domain.Entry) error {
		e.Failover = next
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateEntry set: %v", err)
	}
	if updated.Failover == nil || !reflect.DeepEqual(updated.Failover, next) {
		t.Fatalf("updated failover = %+v, want %+v", updated.Failover, next)
	}
}

func TestApplyAccountFailoverSwitchesBatch(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	entry := failoverTestEntry(t, st, "pool", 2081)
	alice := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_a", true)
	bob := failoverTestNodeAccount(t, st, entry.ID, "bob", "nk_b", true)

	at := time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)
	res, err := st.ApplyAccountFailoverSwitches(ctx, domain.FailoverBatch{
		EntryID:             entry.ID,
		ExpectEntryRevision: entry.Revision,
		At:                  at,
		Switches: []domain.FailoverSwitchRequest{
			{
				AccountID: alice.ID, ExpectRevision: alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_c",
				Reason: domain.FailoverReasonLatencyExceeded, Basis: "effective 720ms >= 2x300ms",
			},
			{
				AccountID: bob.ID, ExpectRevision: bob.Revision, OldNodeKey: "nk_b", NewNodeKey: "nk_d",
				Reason: domain.FailoverReasonNodeUnavailable, Basis: "health down, path unavailable",
			},
		},
	})
	if err != nil {
		t.Fatalf("ApplyAccountFailoverSwitches: %v", err)
	}
	if res.EntryRevision != entry.Revision {
		t.Errorf("EntryRevision = %q, want %q", res.EntryRevision, entry.Revision)
	}
	if len(res.Applied) != 2 || len(res.Accounts) != 2 {
		t.Fatalf("result applied=%d accounts=%d, want 2/2", len(res.Applied), len(res.Accounts))
	}
	if res.Applied[0].ID <= 0 || res.Applied[1].ID <= res.Applied[0].ID {
		t.Errorf("switch ids = %d, %d; want increasing positive ids", res.Applied[0].ID, res.Applied[1].ID)
	}
	wantApplied := []domain.AccountFailoverSwitch{
		{ID: res.Applied[0].ID, EntryID: entry.ID, AccountID: alice.ID, OldNodeKey: "nk_a", NewNodeKey: "nk_c",
			Reason: domain.FailoverReasonLatencyExceeded, Basis: "effective 720ms >= 2x300ms", CreatedAt: at},
		{ID: res.Applied[1].ID, EntryID: entry.ID, AccountID: bob.ID, OldNodeKey: "nk_b", NewNodeKey: "nk_d",
			Reason: domain.FailoverReasonNodeUnavailable, Basis: "health down, path unavailable", CreatedAt: at},
	}
	for i := range wantApplied {
		if !reflect.DeepEqual(res.Applied[i], wantApplied[i]) {
			t.Errorf("applied[%d] = %+v, want %+v", i, res.Applied[i], wantApplied[i])
		}
	}

	// Reloaded accounts carry the new binding and bumped revision.
	for i, want := range []struct {
		id   int64
		user string
		key  domain.NodeKey
	}{
		{alice.ID, "alice", "nk_c"},
		{bob.ID, "bob", "nk_d"},
	} {
		got := res.Accounts[i]
		if got.ID != want.id || got.Username != want.user || !got.Enabled || got.Revision != "2" {
			t.Errorf("returned account[%d] = %+v", i, got)
		}
		if got.Target == nil || got.Target.Kind != domain.TargetKindNode || got.Target.NodeKey != want.key || got.Target.ChainID != nil {
			t.Errorf("returned account[%d] target = %+v, want node %q", i, got.Target, want.key)
		}
		loaded, err := st.GetAccount(ctx, entry.ID, want.id)
		if err != nil || !reflect.DeepEqual(loaded, got) {
			t.Errorf("reloaded account %d = %+v, %v; want %+v", want.id, loaded, err, got)
		}
	}

	// Persisted row: target kind is node, chain target is NULL, revision 2,
	// updated_at is the batch timestamp.
	var kind, nodeKey, updated string
	var chainID sql.NullInt64
	var rev int64
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT target_kind, target_node_key, target_chain_id, revision, updated_at FROM accounts WHERE id = ?`, alice.ID).
		Scan(&kind, &nodeKey, &chainID, &rev, &updated); err != nil {
		t.Fatalf("read alice row: %v", err)
	}
	if kind != "node" || nodeKey != "nk_c" || chainID.Valid || rev != 2 || updated != fmtTime(at) {
		t.Errorf("alice row = kind:%q key:%q chain:%v rev:%d updated:%q", kind, nodeKey, chainID, rev, updated)
	}

	// One history row per switch, readable newest-first.
	hist, err := st.ListAccountFailoverSwitches(ctx, alice.ID, 0)
	if err != nil {
		t.Fatalf("ListAccountFailoverSwitches: %v", err)
	}
	if len(hist) != 1 || !reflect.DeepEqual(hist[0], res.Applied[0]) {
		t.Fatalf("alice history = %+v, want [%+v]", hist, res.Applied[0])
	}
	var storedCreated string
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT created_at FROM account_failover_switches WHERE id = ?`, res.Applied[0].ID).Scan(&storedCreated); err != nil {
		t.Fatalf("read history created_at: %v", err)
	}
	if storedCreated != fmtTime(at) {
		t.Errorf("history created_at = %q, want %q", storedCreated, fmtTime(at))
	}

	latest, err := st.LatestAccountFailoverSwitches(ctx, entry.ID)
	if err != nil {
		t.Fatalf("LatestAccountFailoverSwitches: %v", err)
	}
	if len(latest) != 2 || !reflect.DeepEqual(latest[alice.ID], res.Applied[0]) || !reflect.DeepEqual(latest[bob.ID], res.Applied[1]) {
		t.Fatalf("latest switches = %+v", latest)
	}

	// Zero At uses the store clock; the entry revision is re-read and stays the
	// same because a switch does not edit the entry row.
	before := nowUTC()
	res2, err := st.ApplyAccountFailoverSwitches(ctx, domain.FailoverBatch{
		EntryID:             entry.ID,
		ExpectEntryRevision: res.EntryRevision,
		Switches: []domain.FailoverSwitchRequest{{
			AccountID: alice.ID, ExpectRevision: "2", OldNodeKey: "nk_c", NewNodeKey: "nk_e",
			Reason: domain.FailoverReasonCountry, Basis: "country preferred",
		}},
	})
	after := nowUTC()
	if err != nil {
		t.Fatalf("second ApplyAccountFailoverSwitches: %v", err)
	}
	if res2.EntryRevision != entry.Revision {
		t.Errorf("second EntryRevision = %q, want %q", res2.EntryRevision, entry.Revision)
	}
	if len(res2.Applied) != 1 || len(res2.Accounts) != 1 {
		t.Fatalf("second result applied=%d accounts=%d, want 1/1", len(res2.Applied), len(res2.Accounts))
	}
	created := res2.Applied[0].CreatedAt
	if created.IsZero() || created.Before(before.Add(-time.Second)) || created.After(after.Add(time.Second)) {
		t.Errorf("default switch time = %v, want within [%v, %v]", created, before, after)
	}
	if res2.Accounts[0].Revision != "3" || res2.Accounts[0].Target == nil || res2.Accounts[0].Target.NodeKey != "nk_e" {
		t.Errorf("second account = %+v", res2.Accounts[0])
	}
	hist, err = st.ListAccountFailoverSwitches(ctx, alice.ID, 0)
	if err != nil {
		t.Fatalf("ListAccountFailoverSwitches after second: %v", err)
	}
	if len(hist) != 2 || hist[0].ID != res2.Applied[0].ID || hist[0].NewNodeKey != "nk_e" || hist[1].ID != res.Applied[0].ID {
		t.Fatalf("alice history after second = %+v", hist)
	}
	latest, err = st.LatestAccountFailoverSwitches(ctx, entry.ID)
	if err != nil || latest[alice.ID].ID != res2.Applied[0].ID || latest[bob.ID].ID != res.Applied[1].ID {
		t.Fatalf("latest after second = %+v, %v", latest, err)
	}

	// An empty batch still validates the entry revision and reports it.
	noop, err := st.ApplyAccountFailoverSwitches(ctx, domain.FailoverBatch{
		EntryID: entry.ID, ExpectEntryRevision: res2.EntryRevision,
	})
	if err != nil || noop.EntryRevision != entry.Revision || len(noop.Applied) != 0 || len(noop.Accounts) != 0 {
		t.Fatalf("empty batch = %+v, %v", noop, err)
	}
	if _, err := st.ApplyAccountFailoverSwitches(ctx, domain.FailoverBatch{
		EntryID: entry.ID, ExpectEntryRevision: "stale",
	}); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("empty batch stale entry err = %v, want ErrPrecondition", err)
	}
}

func TestApplyAccountFailoverSwitchesRollback(t *testing.T) {
	// Each case builds a separate store so "no partial change" is easy to
	// assert against the untouched initial rows.
	type fixture struct {
		entry   domain.Entry
		alice   domain.Account
		bob     domain.Account
		carol   domain.Account // disabled
		chained domain.Account // targets a chain, not a node
		initial []domain.Account
	}
	setup := func(t *testing.T) (*Store, fixture) {
		t.Helper()
		st, _ := openTestStore(t)
		entry := failoverTestEntry(t, st, "pool", 2082)
		alice := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_a", true)
		bob := failoverTestNodeAccount(t, st, entry.ID, "bob", "nk_b", true)
		carol := failoverTestNodeAccount(t, st, entry.ID, "carol", "nk_c", false)
		chained := failoverTestChainAccount(t, st, entry.ID, "dave")
		initial := []domain.Account{alice, bob, carol, chained}
		return st, fixture{entry: entry, alice: alice, bob: bob, carol: carol, chained: chained, initial: initial}
	}

	t.Run("entry revision", func(t *testing.T) {
		st, f := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: f.entry.ID, ExpectEntryRevision: "bogus",
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
				{AccountID: f.bob.ID, ExpectRevision: f.bob.Revision, OldNodeKey: "nk_b", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrPrecondition) {
			t.Fatalf("err = %v, want ErrPrecondition", err)
		}
		assertFailoverUnchanged(t, st, f.entry.ID, f.initial)
	})

	t.Run("account revision", func(t *testing.T) {
		st, f := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: f.entry.ID, ExpectEntryRevision: f.entry.Revision,
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
				{AccountID: f.bob.ID, ExpectRevision: "9", OldNodeKey: "nk_b", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrConflict) || !strings.Contains(err.Error(), fmt.Sprintf("account %d revision changed", f.bob.ID)) {
			t.Fatalf("err = %v, want ErrConflict mentioning account %d revision changed", err, f.bob.ID)
		}
		assertFailoverUnchanged(t, st, f.entry.ID, f.initial)
	})

	t.Run("current target changed", func(t *testing.T) {
		st, f := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: f.entry.ID, ExpectEntryRevision: f.entry.Revision,
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
				{AccountID: f.bob.ID, ExpectRevision: f.bob.Revision, OldNodeKey: "nk_wrong", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict", err)
		}
		assertFailoverUnchanged(t, st, f.entry.ID, f.initial)
	})

	t.Run("disabled account", func(t *testing.T) {
		st, f := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: f.entry.ID, ExpectEntryRevision: f.entry.Revision,
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
				{AccountID: f.carol.ID, ExpectRevision: f.carol.Revision, OldNodeKey: "nk_c", NewNodeKey: "nk_e", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict", err)
		}
		assertFailoverUnchanged(t, st, f.entry.ID, f.initial)
	})

	t.Run("chain target is not a node binding", func(t *testing.T) {
		st, f := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: f.entry.ID, ExpectEntryRevision: f.entry.Revision,
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
				{AccountID: f.chained.ID, ExpectRevision: f.chained.Revision, OldNodeKey: "", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict", err)
		}
		assertFailoverUnchanged(t, st, f.entry.ID, f.initial)
	})

	t.Run("duplicate account ids", func(t *testing.T) {
		st, f := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: f.entry.ID, ExpectEntryRevision: f.entry.Revision,
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_d", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrInvalid) {
			t.Fatalf("err = %v, want ErrInvalid", err)
		}
		assertFailoverUnchanged(t, st, f.entry.ID, f.initial)
	})

	t.Run("unknown account", func(t *testing.T) {
		st, f := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: f.entry.ID, ExpectEntryRevision: f.entry.Revision,
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
				{AccountID: 9999, ExpectRevision: "1", OldNodeKey: "nk_b", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		assertFailoverUnchanged(t, st, f.entry.ID, f.initial)
	})

	t.Run("unknown entry", func(t *testing.T) {
		st, _ := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: 9999, ExpectEntryRevision: "1",
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: 1, ExpectRevision: "1", OldNodeKey: "nk_a", NewNodeKey: "nk_c", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("empty new node key", func(t *testing.T) {
		st, f := setup(t)
		_, err := st.ApplyAccountFailoverSwitches(context.Background(), domain.FailoverBatch{
			EntryID: f.entry.ID, ExpectEntryRevision: f.entry.Revision,
			Switches: []domain.FailoverSwitchRequest{
				{AccountID: f.alice.ID, ExpectRevision: f.alice.Revision, OldNodeKey: "nk_a", NewNodeKey: "  ", Reason: domain.FailoverReasonLatencyExceeded},
			},
		})
		if !errors.Is(err, domain.ErrInvalid) {
			t.Fatalf("err = %v, want ErrInvalid", err)
		}
		assertFailoverUnchanged(t, st, f.entry.ID, f.initial)
	})
}

func TestAccountFailoverSwitchListAndLatest(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	entry := failoverTestEntry(t, st, "pool", 2083)
	other := failoverTestEntry(t, st, "pool2", 2084)
	alice := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_a", true)
	bob := failoverTestNodeAccount(t, st, entry.ID, "bob", "nk_b", true)
	carol := failoverTestNodeAccount(t, st, entry.ID, "carol", "nk_c", true)
	dave := failoverTestNodeAccount(t, st, other.ID, "dave", "nk_a", true)

	// interleaved switches: alice1, bob1, alice2, other-entry dave.
	alice1 := switchOne(t, st, entry, alice, "nk_a", "nk_b", domain.FailoverReasonLatencyExceeded, "a1")
	bob1 := switchOne(t, st, entry, bob, "nk_b", "nk_c", domain.FailoverReasonNodeUnavailable, "b1")
	alice2 := switchOne(t, st, entry, alice, "nk_b", "nk_d", domain.FailoverReasonCountry, "a2")
	_ = switchOne(t, st, other, dave, "nk_a", "nk_e", domain.FailoverReasonQuality, "d1")

	latest, err := st.LatestAccountFailoverSwitches(ctx, entry.ID)
	if err != nil {
		t.Fatalf("LatestAccountFailoverSwitches: %v", err)
	}
	// Only accounts of this entry; latest per account wins.
	if len(latest) != 2 {
		t.Fatalf("latest len = %d, want 2 (%+v)", len(latest), latest)
	}
	if !reflect.DeepEqual(latest[alice.ID], alice2) {
		t.Errorf("latest alice = %+v, want %+v", latest[alice.ID], alice2)
	}
	if !reflect.DeepEqual(latest[bob.ID], bob1) {
		t.Errorf("latest bob = %+v, want %+v", latest[bob.ID], bob1)
	}
	if _, ok := latest[carol.ID]; ok {
		t.Errorf("latest includes carol who never switched")
	}
	if _, ok := latest[dave.ID]; ok {
		t.Errorf("latest of entry %d includes another entry's account", entry.ID)
	}
	missing, err := st.LatestAccountFailoverSwitches(ctx, 9999)
	if err != nil {
		t.Fatalf("LatestAccountFailoverSwitches missing entry: %v", err)
	}
	if missing == nil || len(missing) != 0 {
		t.Errorf("latest for missing entry = %+v, want empty map", missing)
	}

	// Newest first.
	hist, err := st.ListAccountFailoverSwitches(ctx, alice.ID, 0)
	if err != nil {
		t.Fatalf("ListAccountFailoverSwitches: %v", err)
	}
	if len(hist) != 2 || hist[0].ID != alice2.ID || hist[1].ID != alice1.ID {
		t.Fatalf("alice history = %+v, want [alice2, alice1]", hist)
	}
	if hist[1].Basis != "a1" || hist[1].OldNodeKey != "nk_a" || hist[1].NewNodeKey != "nk_b" {
		t.Errorf("oldest alice switch = %+v", hist[1])
	}
	// limit selects the newest rows; default is applied for non-positive.
	if got, err := st.ListAccountFailoverSwitches(ctx, alice.ID, 1); err != nil || len(got) != 1 || got[0].ID != alice2.ID {
		t.Fatalf("alice history limit 1 = %+v, %v", got, err)
	}
	if got, err := st.ListAccountFailoverSwitches(ctx, carol.ID, 0); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("carol history = %+v, %v; want non-nil empty", got, err)
	}

	// More than the default page: 205 switches on one account. The default
	// page is 20 newest-first; an oversized limit is capped at 200.
	oldKey := domain.NodeKey("nk_d")
	var newestID, oldestID int64
	for i := 0; i < 205; i++ {
		newKey := domain.NodeKey("nk_e")
		if oldKey == "nk_e" {
			newKey = "nk_d"
		}
		sw := switchOne(t, st, entry, alice, oldKey, newKey, domain.FailoverReasonLatencyExceeded, fmt.Sprintf("loop-%03d", i))
		if i == 0 {
			oldestID = sw.ID
		}
		newestID = sw.ID
		oldKey = newKey
	}
	page, err := st.ListAccountFailoverSwitches(ctx, alice.ID, 0)
	if err != nil {
		t.Fatalf("default page: %v", err)
	}
	if len(page) != 20 {
		t.Fatalf("default page size = %d, want 20", len(page))
	}
	if page[0].ID != newestID || page[0].Basis != "loop-204" {
		t.Errorf("default page newest = %+v, want id %d basis loop-204", page[0], newestID)
	}
	capped, err := st.ListAccountFailoverSwitches(ctx, alice.ID, 999)
	if err != nil {
		t.Fatalf("capped page: %v", err)
	}
	if len(capped) != 200 {
		t.Fatalf("capped page size = %d, want 200", len(capped))
	}
	if capped[0].ID != newestID || capped[len(capped)-1].ID <= oldestID {
		t.Errorf("capped page bounds = first %d last %d (oldest %d)", capped[0].ID, capped[len(capped)-1].ID, oldestID)
	}
	for i := 1; i < len(capped); i++ {
		if capped[i].ID >= capped[i-1].ID {
			t.Fatalf("capped page not newest-first at %d: %d then %d", i, capped[i-1].ID, capped[i].ID)
		}
	}
	all, err := st.ListAccountFailoverSwitches(ctx, alice.ID, 200)
	if err != nil || len(all) != 200 {
		t.Fatalf("limit 200 = %d, %v", len(all), err)
	}
}

// switchOne applies a single-account batch using the account's current
// revision and returns the committed switch record.
func switchOne(t *testing.T, st *Store, entry domain.Entry, acc domain.Account, oldKey, newKey domain.NodeKey, reason domain.FailoverReason, basis string) domain.AccountFailoverSwitch {
	t.Helper()
	ctx := context.Background()
	cur, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatalf("GetAccount(%s): %v", acc.Username, err)
	}
	curEntry, err := st.GetEntry(ctx, entry.ID)
	if err != nil {
		t.Fatalf("GetEntry(%d): %v", entry.ID, err)
	}
	res, err := st.ApplyAccountFailoverSwitches(ctx, domain.FailoverBatch{
		EntryID: entry.ID, ExpectEntryRevision: curEntry.Revision,
		Switches: []domain.FailoverSwitchRequest{{
			AccountID: acc.ID, ExpectRevision: cur.Revision, OldNodeKey: oldKey, NewNodeKey: newKey,
			Reason: reason, Basis: basis,
		}},
	})
	if err != nil {
		t.Fatalf("switch %s %s->%s: %v", acc.Username, oldKey, newKey, err)
	}
	if len(res.Applied) != 1 {
		t.Fatalf("switch %s applied = %d, want 1", acc.Username, len(res.Applied))
	}
	return res.Applied[0]
}

func TestListNodeReachabilityAllRows(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()

	empty, err := st.ListNodeReachability(ctx)
	if err != nil {
		t.Fatalf("ListNodeReachability empty: %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("empty list = %#v, want non-nil empty", empty)
	}

	seedReachabilityNodes(t, st)
	checkedAt := time.Date(2026, 12, 26, 9, 30, 0, 0, time.UTC)
	recB := domain.NodeReachability{
		NodeKey: "nk_b", CheckedAt: checkedAt, Status: domain.ReachabilityWarn,
		Items: []domain.ReachabilityItem{{
			Target: "openai", Name: "OpenAI", Status: domain.ReachabilityWarn, Message: "unexpected status",
		}},
		ExitIP: "198.51.100.2", ExitCountry: "US",
	}
	recA := domain.NodeReachability{
		NodeKey: "nk_a", CheckedAt: checkedAt.Add(time.Minute), Status: domain.ReachabilityPass,
		Items: reachabilityItems(), ExitIP: "203.0.113.9", ExitCountry: "JP",
	}
	// Insert in reverse key order to prove the list is ordered by node_key.
	if err := st.PutNodeReachability(ctx, recB); err != nil {
		t.Fatalf("PutNodeReachability(nk_b): %v", err)
	}
	if err := st.PutNodeReachability(ctx, recA); err != nil {
		t.Fatalf("PutNodeReachability(nk_a): %v", err)
	}
	got, err := st.ListNodeReachability(ctx)
	if err != nil {
		t.Fatalf("ListNodeReachability: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("list len = %d, want 2", len(got))
	}
	if got[0].NodeKey != "nk_a" || got[1].NodeKey != "nk_b" {
		t.Fatalf("order = [%s, %s], want [nk_a, nk_b]", got[0].NodeKey, got[1].NodeKey)
	}
	if !reflect.DeepEqual(got[0], recA) {
		t.Errorf("nk_a record = %+v, want %+v", got[0], recA)
	}
	if !reflect.DeepEqual(got[1], recB) {
		t.Errorf("nk_b record = %+v, want %+v", got[1], recB)
	}
}
