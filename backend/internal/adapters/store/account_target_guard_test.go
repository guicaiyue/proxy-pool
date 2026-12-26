package store

import (
	"context"
	"errors"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// accountTargetRaceStore pauses just before the real account write and runs a
// hook that models a subscription snapshot (or an entry update) committed
// between the app's snapshot check and the store transaction.
type accountTargetRaceStore struct {
	*Store
	onCreate    func(ctx context.Context, account domain.Account, call int)
	onUpdate    func(ctx context.Context, entryID, id int64, mutate func(*domain.Account) error, call int)
	createCalls int
	updateCalls int
}

func (s *accountTargetRaceStore) CreateAccount(ctx context.Context, a domain.Account, password string) (domain.Account, error) {
	s.createCalls++
	if s.onCreate != nil {
		s.onCreate(ctx, a, s.createCalls)
	}
	return s.Store.CreateAccount(ctx, a, password)
}

func (s *accountTargetRaceStore) UpdateAccount(ctx context.Context, entryID, id int64, expectRevision string, mutate func(*domain.Account) error) (domain.Account, error) {
	s.updateCalls++
	if s.onUpdate != nil {
		s.onUpdate(ctx, entryID, id, mutate, s.updateCalls)
	}
	return s.Store.UpdateAccount(ctx, entryID, id, expectRevision, mutate)
}

func accountGuardApp(t *testing.T, st app.Store) *app.App {
	t.Helper()
	a, err := app.New(app.Deps{Engine: &portPoolGuardEngine{}, Store: st, Clock: restartReviewClock{}})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	return a
}

func nodeTarget(key domain.NodeKey) *domain.AccountTarget {
	return &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: key}
}

// dropSnapshotNode applies a new source snapshot without one node, as a
// subscription refresh would.
func dropSnapshotNode(t *testing.T, st *Store, src domain.Source, nodes []domain.NodeRecord, drop domain.NodeKey) {
	t.Helper()
	remaining := make([]domain.NodeRecord, 0, len(nodes))
	for _, n := range nodes {
		if n.Key == drop {
			continue
		}
		remaining = append(remaining, n)
	}
	applySnapshot(t, st, src.ID, remaining, domain.SourceRunApplied)
	if _, err := st.GetNode(context.Background(), drop); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("node %q after snapshot drop = %v, want ErrNotFound", drop, err)
	}
}

func clearFixturePresent(t *testing.T, st *Store, key domain.NodeKey) {
	t.Helper()
	if _, err := st.writeDB.ExecContext(context.Background(), `UPDATE source_nodes SET present = 0 WHERE node_key = ?`, string(key)); err != nil {
		t.Fatalf("clear present of %q: %v", key, err)
	}
}

// TestAccountCreateRejectsTargetChangedBeforeCommit covers manual creation:
// when the target node is removed, disabled or loses its present source
// between the app's check and the store transaction, the write conflicts and
// no account row is left behind. The app must call the existing CreateAccount
// method with the entry revision it checked.
func TestAccountCreateRejectsTargetChangedBeforeCommit(t *testing.T) {
	ctx := context.Background()
	const targetKey domain.NodeKey = "nk_new"
	cases := []struct {
		name   string
		mutate func(t *testing.T, st *Store, src domain.Source, nodes []domain.NodeRecord, key domain.NodeKey)
	}{
		{
			name: "node removed",
			mutate: func(t *testing.T, st *Store, src domain.Source, nodes []domain.NodeRecord, key domain.NodeKey) {
				dropSnapshotNode(t, st, src, nodes, key)
			},
		},
		{
			name: "node disabled",
			mutate: func(t *testing.T, st *Store, _ domain.Source, _ []domain.NodeRecord, key domain.NodeKey) {
				if _, err := st.UpdateNode(ctx, key, func(n *domain.Node) error { n.Disabled = true; return nil }); err != nil {
					t.Fatalf("disable node: %v", err)
				}
			},
		},
		{
			name: "present cleared",
			mutate: func(t *testing.T, st *Store, _ domain.Source, _ []domain.NodeRecord, key domain.NodeKey) {
				clearFixturePresent(t, st, key)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, entry, src, nodes := portPoolGuardFixture(t)
			var expectedRev string
			var calls int
			paused := &accountTargetRaceStore{Store: st}
			paused.onCreate = func(ctx context.Context, account domain.Account, call int) {
				calls = call
				if call != 1 {
					t.Fatalf("manual create re-entered the store: call %d", call)
				}
				if account.Target == nil || account.Target.NodeKey != targetKey {
					t.Fatalf("store create target = %+v, want %q", account.Target, targetKey)
				}
				expectedRev, _ = domain.ExpectedEntryRevision(ctx)
				tc.mutate(t, st, src, nodes, targetKey)
			}
			a := accountGuardApp(t, paused)
			_, err := a.Accounts.Create(ctx, entry.ID, app.AccountInput{
				Username: "alice", Enabled: true, Target: nodeTarget(targetKey),
			})
			if err == nil {
				t.Fatal("manual create succeeded although the target changed before commit")
			}
			if code, _ := app.CodeOf(err); code != app.CodeConflict {
				t.Fatalf("error code = %q (%v), want %q", code, err, app.CodeConflict)
			}
			if calls != 1 {
				t.Fatalf("store create calls = %d, want 1", calls)
			}
			if expectedRev != entry.Revision {
				t.Fatalf("expected entry revision = %q, want %q", expectedRev, entry.Revision)
			}
			rows, err := st.ListAccounts(ctx, entry.ID)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 0 {
				t.Fatalf("accounts after rejected create = %+v, want none", rows)
			}
		})
	}
}

// TestAccountCreateAutoRetriesAfterStoreConflict covers auto-assign creation:
// the first picked target is removed and the entry revision moved before the
// store commit. The store conflicts, the app re-reads the entry (new revision)
// and accounts under the held entry lock, re-picks a surviving node and the
// retry lands a valid binding.
func TestAccountCreateAutoRetriesAfterStoreConflict(t *testing.T) {
	ctx := context.Background()
	st, entry, src, nodes := portPoolGuardFixture(t)
	var firstRev, secondRev string
	var picked, retried domain.NodeKey
	paused := &accountTargetRaceStore{Store: st}
	paused.onCreate = func(ctx context.Context, account domain.Account, call int) {
		rev, _ := domain.ExpectedEntryRevision(ctx)
		if account.Target == nil || account.Target.Kind != domain.TargetKindNode {
			t.Fatalf("auto create target = %+v, want node", account.Target)
		}
		switch call {
		case 1:
			firstRev = rev
			picked = account.Target.NodeKey
			if _, err := st.UpdateEntry(ctx, entry.ID, entry.Revision, func(e *domain.Entry) error {
				e.Name = "port-pool-guard-renamed"
				return nil
			}); err != nil {
				t.Fatalf("bump entry revision: %v", err)
			}
			dropSnapshotNode(t, st, src, nodes, picked)
		case 2:
			secondRev = rev
			retried = account.Target.NodeKey
		default:
			t.Fatalf("unexpected auto create attempt %d", call)
		}
	}
	a := accountGuardApp(t, paused)
	created, err := a.Accounts.Create(ctx, entry.ID, app.AccountInput{
		Username: "auto", Enabled: true, AutoAssign: true,
	})
	if err != nil {
		t.Fatalf("auto create after conflict: %v", err)
	}
	if paused.createCalls != 2 {
		t.Fatalf("create attempts = %d, want 2", paused.createCalls)
	}
	if firstRev != entry.Revision {
		t.Fatalf("first attempt expected entry revision = %q, want %q", firstRev, entry.Revision)
	}
	if secondRev != "2" {
		t.Fatalf("retry expected entry revision = %q, want 2", secondRev)
	}
	if picked == "" || retried == "" || picked == retried {
		t.Fatalf("picked=%q retried=%q, want a different surviving node", picked, retried)
	}
	if created.Target == nil || created.Target.NodeKey != retried {
		t.Fatalf("created target = %+v, want %q", created.Target, retried)
	}
	if _, err := st.GetNode(ctx, retried); err != nil {
		t.Fatalf("persisted target lookup %q: %v", retried, err)
	}
	if _, err := st.GetNode(ctx, picked); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("removed target %q still resolves: %v", picked, err)
	}
	rows, err := st.ListAccounts(ctx, entry.ID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("accounts = %+v, err=%v, want exactly 1", rows, err)
	}
	if rows[0].Target == nil || rows[0].Target.NodeKey != retried {
		t.Fatalf("persisted account target = %+v, want %q", rows[0].Target, retried)
	}
}

// TestAccountCreateAutoTargetConflictRetries checks that auto-assign re-reads
// and picks again when its first target vanishes between selection and commit,
// even though the entry revision did not move.
func TestAccountCreateAutoTargetConflictRetries(t *testing.T) {
	ctx := context.Background()
	st, entry, src, nodes := portPoolGuardFixture(t)
	var calls int
	var firstPicked domain.NodeKey
	paused := &accountTargetRaceStore{Store: st}
	paused.onCreate = func(ctx context.Context, account domain.Account, call int) {
		calls = call
		if account.Target == nil || account.Target.Kind != domain.TargetKindNode {
			t.Fatalf("auto create target = %+v, want node", account.Target)
		}
		if call == 1 {
			firstPicked = account.Target.NodeKey
			dropSnapshotNode(t, st, src, nodes, firstPicked)
		}
	}
	a := accountGuardApp(t, paused)
	created, err := a.Accounts.Create(ctx, entry.ID, app.AccountInput{
		Username: "auto", Enabled: true, AutoAssign: true,
	})
	if err != nil {
		t.Fatalf("auto create after target vanished: %v", err)
	}
	pick, err := a.Failover.AutoPickTarget(ctx, entry.ID, 0)
	if err != nil || pick == "" {
		t.Fatalf("AutoPickTarget after commit = %q, err=%v", pick, err)
	}
	if calls < 2 {
		t.Fatalf("store create calls = %d, want at least 2 (auto re-picks after target conflict)", calls)
	}
	if created.Target == nil || created.Target.NodeKey != pick {
		t.Fatalf("created target = %+v, want surviving eligible %q", created.Target, pick)
	}
	rows, err := st.ListAccounts(ctx, entry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Target == nil || rows[0].Target.NodeKey != pick {
		t.Fatalf("accounts after auto create = %+v, want one on %q", rows, pick)
	}
	if firstPicked == "" || firstPicked == pick {
		t.Fatalf("first picked %q, surviving %q; fixture did not drop first target", firstPicked, pick)
	}
}

// TestAccountUpdateManualTargetConflictKeepsOldBinding covers manual edit:
// when the chosen replacement target is removed, disabled, loses its present
// source or the entry revision moved before commit, the update conflicts and
// the old binding survives unchanged.
func TestAccountUpdateManualTargetConflictKeepsOldBinding(t *testing.T) {
	ctx := context.Background()
	const newTarget domain.NodeKey = "nk_new"
	cases := []struct {
		name   string
		mutate func(t *testing.T, st *Store, src domain.Source, nodes []domain.NodeRecord, entry domain.Entry, key domain.NodeKey)
	}{
		{
			name: "node removed",
			mutate: func(t *testing.T, st *Store, src domain.Source, nodes []domain.NodeRecord, _ domain.Entry, key domain.NodeKey) {
				dropSnapshotNode(t, st, src, nodes, key)
			},
		},
		{
			name: "node disabled",
			mutate: func(t *testing.T, st *Store, _ domain.Source, _ []domain.NodeRecord, _ domain.Entry, key domain.NodeKey) {
				if _, err := st.UpdateNode(ctx, key, func(n *domain.Node) error { n.Disabled = true; return nil }); err != nil {
					t.Fatalf("disable node: %v", err)
				}
			},
		},
		{
			name: "present cleared",
			mutate: func(t *testing.T, st *Store, _ domain.Source, _ []domain.NodeRecord, _ domain.Entry, key domain.NodeKey) {
				clearFixturePresent(t, st, key)
			},
		},
		{
			name: "entry revision moved",
			mutate: func(t *testing.T, st *Store, _ domain.Source, _ []domain.NodeRecord, entry domain.Entry, _ domain.NodeKey) {
				if _, err := st.UpdateEntry(ctx, entry.ID, entry.Revision, func(e *domain.Entry) error {
					e.Name = "port-pool-guard-moved"
					return nil
				}); err != nil {
					t.Fatalf("bump entry revision: %v", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, entry, src, nodes := portPoolGuardFixture(t)
			acc := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_old", true)
			var expectedRev string
			paused := &accountTargetRaceStore{Store: st}
			paused.onUpdate = func(ctx context.Context, entryID, id int64, _ func(*domain.Account) error, call int) {
				if call != 1 {
					t.Fatalf("manual update re-entered the store: call %d", call)
				}
				expectedRev, _ = domain.ExpectedEntryRevision(ctx)
				tc.mutate(t, st, src, nodes, entry, newTarget)
			}
			a := accountGuardApp(t, paused)
			_, err := a.Accounts.Update(ctx, entry.ID, acc.ID, acc.Revision, app.AccountPatch{Target: nodeTarget(newTarget)})
			if err == nil {
				t.Fatal("manual update succeeded although the target changed before commit")
			}
			if code, _ := app.CodeOf(err); code != app.CodeConflict {
				t.Fatalf("error code = %q (%v), want %q", code, err, app.CodeConflict)
			}
			if paused.updateCalls != 1 {
				t.Fatalf("store update calls = %d, want 1", paused.updateCalls)
			}
			if expectedRev != entry.Revision {
				t.Fatalf("expected entry revision = %q, want %q", expectedRev, entry.Revision)
			}
			row, err := st.GetAccount(ctx, entry.ID, acc.ID)
			if err != nil {
				t.Fatal(err)
			}
			if row.Revision != acc.Revision || row.Target == nil || row.Target.NodeKey != "nk_old" {
				t.Fatalf("account after rejected update = %+v, want unchanged nk_old binding", row)
			}
		})
	}
}

// TestAccountUpdateAutoRetriesAfterStoreConflict covers automatic re-pick on
// edit: the first pick is removed and the entry revision moved, the store
// conflicts, and the app re-reads/re-picks with its own account excluded and
// lands a surviving node. The retry also uses the new entry revision.
func TestAccountUpdateAutoRetriesAfterStoreConflict(t *testing.T) {
	ctx := context.Background()
	st, entry, src, nodes := portPoolGuardFixture(t)
	acc := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_old", true)
	var firstRev, secondRev string
	var picked domain.NodeKey
	paused := &accountTargetRaceStore{Store: st}
	paused.onUpdate = func(ctx context.Context, entryID, id int64, mutate func(*domain.Account) error, call int) {
		rev, _ := domain.ExpectedEntryRevision(ctx)
		switch call {
		case 1:
			firstRev = rev
			cur, err := st.GetAccount(ctx, entryID, id)
			if err != nil {
				t.Fatalf("read account before mutated write: %v", err)
			}
			next := cur
			if cur.Target != nil {
				copied := *cur.Target
				next.Target = &copied
			}
			if err := mutate(&next); err != nil {
				t.Fatalf("apply insight mutate: %v", err)
			}
			if next.Target == nil || next.Target.Kind != domain.TargetKindNode {
				t.Fatalf("auto update target = %+v, want node", next.Target)
			}
			picked = next.Target.NodeKey
			if _, err := st.UpdateEntry(ctx, entry.ID, entry.Revision, func(e *domain.Entry) error {
				e.Name = "port-pool-guard-moved"
				return nil
			}); err != nil {
				t.Fatalf("bump entry revision: %v", err)
			}
			dropSnapshotNode(t, st, src, nodes, picked)
		case 2:
			secondRev = rev
		default:
			t.Fatalf("unexpected auto update attempt %d", call)
		}
	}
	a := accountGuardApp(t, paused)
	updated, err := a.Accounts.Update(ctx, entry.ID, acc.ID, acc.Revision, app.AccountPatch{AutoAssign: true})
	if err != nil {
		t.Fatalf("auto update after conflict: %v", err)
	}
	if paused.updateCalls != 2 {
		t.Fatalf("update attempts = %d, want 2", paused.updateCalls)
	}
	if firstRev != entry.Revision {
		t.Fatalf("first attempt expected entry revision = %q, want %q", firstRev, entry.Revision)
	}
	if secondRev != "2" {
		t.Fatalf("retry expected entry revision = %q, want 2", secondRev)
	}
	if picked == "" || updated.Target == nil || updated.Target.Kind != domain.TargetKindNode {
		t.Fatalf("picked=%q updated target=%+v", picked, updated.Target)
	}
	if updated.Target.NodeKey == picked {
		t.Fatalf("retry kept removed target %q", picked)
	}
	if _, err := st.GetNode(ctx, updated.Target.NodeKey); err != nil {
		t.Fatalf("persisted target lookup %q: %v", updated.Target.NodeKey, err)
	}
	if _, err := st.GetNode(ctx, picked); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("removed target %q still resolves: %v", picked, err)
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Target == nil || row.Target.NodeKey != updated.Target.NodeKey || row.Revision != "2" {
		t.Fatalf("account after auto update = %+v, want target %q revision 2", row, updated.Target.NodeKey)
	}
}

// TestAccountUpdateAutoTargetConflictRetries checks that auto re-pick retries
// when its first target vanishes between selection and commit, while the
// account revision precondition still protects concurrent manual edits.
func TestAccountUpdateAutoTargetConflictRetries(t *testing.T) {
	ctx := context.Background()
	st, entry, src, nodes := portPoolGuardFixture(t)
	acc := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_old", true)
	var calls int
	var picked domain.NodeKey
	var firstPicked domain.NodeKey
	paused := &accountTargetRaceStore{Store: st}
	paused.onUpdate = func(ctx context.Context, entryID, id int64, mutate func(*domain.Account) error, call int) {
		calls = call
		cur, err := st.GetAccount(ctx, entryID, id)
		if err != nil {
			t.Fatalf("read account before mutated write: %v", err)
		}
		next := cur
		if cur.Target != nil {
			copied := *cur.Target
			next.Target = &copied
		}
		if err := mutate(&next); err != nil {
			t.Fatalf("apply update mutate: %v", err)
		}
		if next.Target == nil || next.Target.Kind != domain.TargetKindNode {
			t.Fatalf("auto update target = %+v, want node", next.Target)
		}
		picked = next.Target.NodeKey
		if call == 1 {
			firstPicked = next.Target.NodeKey
			dropSnapshotNode(t, st, src, nodes, firstPicked)
		}
	}
	a := accountGuardApp(t, paused)
	updated, err := a.Accounts.Update(ctx, entry.ID, acc.ID, acc.Revision, app.AccountPatch{AutoAssign: true})
	if err != nil {
		t.Fatalf("auto update after target vanished: %v", err)
	}
	if picked == "" {
		t.Fatal("auto update did not pick a target")
	}
	if calls < 2 {
		t.Fatalf("store update calls = %d, want at least 2 (auto re-picks after target conflict)", calls)
	}
	if firstPicked == "" || firstPicked == picked {
		t.Fatalf("first picked %q, surviving %q; fixture did not drop first target", firstPicked, picked)
	}
	if updated.Target == nil || updated.Target.NodeKey != picked {
		t.Fatalf("updated target = %+v, want surviving eligible %q", updated.Target, picked)
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Target == nil || row.Target.NodeKey != picked {
		t.Fatalf("account after auto update = %+v, want surviving target %q", row, picked)
	}
	if _, err := st.GetNode(ctx, firstPicked); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("first removed target %q still resolves: %v", firstPicked, err)
	}
}

// TestAccountUpdateOtherFieldsKeepsUnavailableTarget covers P2 #4: editing
// fields other than the target must succeed even when the existing target
// node was disabled, removed or lost its present source, and the old binding
// must be retained. Explicitly selecting the same target is also a no-op
// target change.
func TestAccountUpdateOtherFieldsKeepsUnavailableTarget(t *testing.T) {
	ctx := context.Background()
	disabled := false
	cases := []struct {
		name            string
		patch           app.AccountPatch
		makeUnavailable func(t *testing.T, st *Store, key domain.NodeKey)
	}{
		{
			name:  "node disabled",
			patch: app.AccountPatch{Enabled: &disabled},
			makeUnavailable: func(t *testing.T, st *Store, key domain.NodeKey) {
				if _, err := st.UpdateNode(ctx, key, func(n *domain.Node) error { n.Disabled = true; return nil }); err != nil {
					t.Fatalf("disable node: %v", err)
				}
			},
		},
		{
			name:  "node deleted",
			patch: app.AccountPatch{Enabled: &disabled},
			makeUnavailable: func(t *testing.T, st *Store, key domain.NodeKey) {
				if _, err := st.writeDB.ExecContext(ctx, `DELETE FROM nodes WHERE node_key = ?`, string(key)); err != nil {
					t.Fatalf("delete node: %v", err)
				}
			},
		},
		{
			name:  "present cleared",
			patch: app.AccountPatch{Enabled: &disabled},
			makeUnavailable: func(t *testing.T, st *Store, key domain.NodeKey) {
				clearFixturePresent(t, st, key)
			},
		},
		{
			name: "same target selected explicitly",
			patch: app.AccountPatch{
				Enabled: &disabled,
				Target:  nodeTarget("nk_old"),
			},
			makeUnavailable: func(t *testing.T, st *Store, key domain.NodeKey) {
				if _, err := st.UpdateNode(ctx, key, func(n *domain.Node) error { n.Disabled = true; return nil }); err != nil {
					t.Fatalf("disable node: %v", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, entry, _, _ := portPoolGuardFixture(t)
			acc := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_old", true)
			tc.makeUnavailable(t, st, "nk_old")
			a := accountGuardApp(t, st)
			updated, err := a.Accounts.Update(ctx, entry.ID, acc.ID, acc.Revision, tc.patch)
			if err != nil {
				t.Fatalf("update other fields with unavailable target: %v", err)
			}
			if updated.Enabled || updated.Target == nil || updated.Target.Kind != domain.TargetKindNode || updated.Target.NodeKey != "nk_old" {
				t.Fatalf("updated account = %+v, want disabled with retained nk_old target", updated)
			}
			if updated.Revision != "2" {
				t.Fatalf("updated revision = %q, want 2", updated.Revision)
			}
			row, err := st.GetAccount(ctx, entry.ID, acc.ID)
			if err != nil {
				t.Fatal(err)
			}
			if row.Target == nil || row.Target.NodeKey != "nk_old" || row.Enabled {
				t.Fatalf("persisted account = %+v, want retained nk_old target", row)
			}
		})
	}
}

// TestStoreUpdateAccountUnchangedTargetSkipsValidation checks the store-level
// contract directly: an update that does not move the target preserves the
// binding even when its node is unavailable, while a moved target is
// validated.
func TestStoreUpdateAccountUnchangedTargetSkipsValidation(t *testing.T) {
	ctx := context.Background()
	st, entry, src, nodes := portPoolGuardFixture(t)
	acc := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_old", true)
	clearFixturePresent(t, st, "nk_old")
	clearFixturePresent(t, st, "nk_new")
	updated, err := st.UpdateAccount(ctx, entry.ID, acc.ID, acc.Revision, func(a *domain.Account) error {
		a.Enabled = false
		return nil
	})
	if err != nil {
		t.Fatalf("update other fields with unavailable target: %v", err)
	}
	if updated.Enabled || updated.Target == nil || updated.Target.NodeKey != "nk_old" {
		t.Fatalf("updated account = %+v, want disabled with retained nk_old", updated)
	}
	if _, err := st.UpdateAccount(ctx, entry.ID, acc.ID, updated.Revision, func(a *domain.Account) error {
		a.Target = nodeTarget("nk_new")
		return nil
	}); err == nil {
		t.Fatal("moving to a target without a present source was accepted")
	} else if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("moved target err = %v, want ErrConflict", err)
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Target == nil || row.Target.NodeKey != "nk_old" || row.Enabled {
		t.Fatalf("account after rejected move = %+v, want nk_old retained", row)
	}
	// Restoring the present source makes the move valid again.
	applySnapshot(t, st, src.ID, nodes, domain.SourceRunApplied)
	if _, err := st.UpdateAccount(ctx, entry.ID, acc.ID, row.Revision, func(a *domain.Account) error {
		a.Target = nodeTarget("nk_new")
		return nil
	}); err != nil {
		t.Fatalf("move after restoring present source: %v", err)
	}
}

// TestAccountDisableAfterNodeDisabledThroughApp is the app-level equivalent of
// P2 #4: the user disables the node a bound account points at, then disables
// the account itself. The edit only changes another field, so it must succeed
// and keep the old target binding instead of failing target validation.
func TestAccountDisableAfterNodeDisabledThroughApp(t *testing.T) {
	ctx := context.Background()
	st, entry, _, _ := portPoolGuardFixture(t)
	acc := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_old", true)
	a := accountGuardApp(t, st)
	// Disable the other exits first (directly, so it does not by itself wake
	// the allocator). After nk_old is disabled through the app there is no
	// replacement for the background allocator to switch alice to, so this
	// test observes only the account edit keeping its old binding. With
	// available replacements the allocator would legitimately move the
	// account and bump its revision before the edit lands.
	for _, key := range []domain.NodeKey{"nk_new", "nk_spare"} {
		if _, err := st.UpdateNode(ctx, key, func(n *domain.Node) error { n.Disabled = true; return nil }); err != nil {
			t.Fatalf("disable substitute node %q: %v", key, err)
		}
	}
	node, err := st.GetNode(ctx, "nk_old")
	if err != nil {
		t.Fatal(err)
	}
	disabled := true
	if _, err := a.Nodes.Update(ctx, "nk_old", node.Revision, app.NodePatch{Disabled: &disabled}); err != nil {
		t.Fatalf("disable node through app: %v", err)
	}
	enabled := false
	updated, err := a.Accounts.Update(ctx, entry.ID, acc.ID, acc.Revision, app.AccountPatch{Enabled: &enabled})
	if err != nil {
		t.Fatalf("disable account after node disabled: %v", err)
	}
	if updated.Enabled || updated.Target == nil || updated.Target.NodeKey != "nk_old" {
		t.Fatalf("updated account = %+v, want disabled with retained nk_old target", updated)
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Enabled || row.Target == nil || row.Target.NodeKey != "nk_old" {
		t.Fatalf("persisted account = %+v, want disabled with retained nk_old target", row)
	}
}

// TestAccountChainTargetValidation covers the chain-target invariants in the
// account write transaction: the chain must exist, be enabled and not be a
// managed node-access chain.
func TestAccountChainTargetValidation(t *testing.T) {
	ctx := context.Background()
	st, entry, _, _ := portPoolGuardFixture(t)
	enabled, err := st.CreateChain(ctx, domain.Chain{Name: "account-chain-ok", Enabled: true, Hops: []domain.NodeKey{"nk_old"}})
	if err != nil {
		t.Fatalf("create enabled chain: %v", err)
	}
	disabled, err := st.CreateChain(ctx, domain.Chain{Name: "account-chain-off", Enabled: false, Hops: []domain.NodeKey{"nk_old"}})
	if err != nil {
		t.Fatalf("create disabled chain: %v", err)
	}
	managed, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_new", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_new", MinHops: 1, MaxHops: 2, CandidateLimit: 4, Managed: true,
	})
	if err != nil {
		t.Fatalf("create managed chain: %v", err)
	}
	chainTarget := func(id int64) *domain.AccountTarget {
		return &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &id}
	}
	for _, tc := range []struct {
		name string
		user string
		id   int64
	}{
		{name: "missing chain", user: "chain-missing", id: 99999},
		{name: "disabled chain", user: "chain-disabled", id: disabled.ID},
		{name: "managed chain", user: "chain-managed", id: managed.ID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := st.CreateAccount(ctx, domain.Account{
				EntryID: entry.ID, Username: tc.user, Enabled: true, Target: chainTarget(tc.id),
			}, "pw")
			if !errors.Is(err, domain.ErrConflict) {
				t.Fatalf("create account with %s err = %v, want ErrConflict", tc.name, err)
			}
		})
	}
	acc, err := st.CreateAccount(ctx, domain.Account{
		EntryID: entry.ID, Username: "chain-ok", Enabled: true, Target: chainTarget(enabled.ID),
	}, "pw")
	if err != nil {
		t.Fatalf("create account with enabled chain: %v", err)
	}
	// Moving an existing account to a disabled chain conflicts and keeps the
	// old binding.
	if _, err := st.UpdateAccount(ctx, entry.ID, acc.ID, acc.Revision, func(a *domain.Account) error {
		a.Target = chainTarget(disabled.ID)
		return nil
	}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("move to disabled chain err = %v, want ErrConflict", err)
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Target == nil || row.Target.Kind != domain.TargetKindChain || row.Target.ChainID == nil || *row.Target.ChainID != enabled.ID {
		t.Fatalf("account after rejected chain move = %+v, want chain %d", row.Target, enabled.ID)
	}
}

// TestStoreAccountWritesCheckExpectedEntryRevision checks the port-version
// contract: the app passes the entry revision it read; the store compares it
// inside the write transaction and returns ErrConflict when the entry moved,
// leaving no partial account write behind.
func TestStoreAccountWritesCheckExpectedEntryRevision(t *testing.T) {
	ctx := context.Background()
	st, entry, _, _ := portPoolGuardFixture(t)
	staleCtx := domain.WithExpectedEntryRevision(ctx, entry.Revision)
	updatedEntry, err := st.UpdateEntry(ctx, entry.ID, entry.Revision, func(e *domain.Entry) error {
		e.Name = "port-pool-guard-moved"
		return nil
	})
	if err != nil {
		t.Fatalf("bump entry revision: %v", err)
	}
	if updatedEntry.Revision == entry.Revision {
		t.Fatalf("entry revision did not move: %q", updatedEntry.Revision)
	}
	if _, err := st.CreateAccount(staleCtx, domain.Account{
		EntryID: entry.ID, Username: "stale", Enabled: true, Target: nodeTarget("nk_new"),
	}, "pw"); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("create with stale entry revision err = %v, want ErrConflict", err)
	}
	rows, err := st.ListAccounts(ctx, entry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("accounts after stale create = %+v, want none", rows)
	}
	created, err := st.CreateAccount(domain.WithExpectedEntryRevision(ctx, updatedEntry.Revision), domain.Account{
		EntryID: entry.ID, Username: "fresh", Enabled: true, Target: nodeTarget("nk_new"),
	}, "pw")
	if err != nil {
		t.Fatalf("create with current entry revision: %v", err)
	}
	if _, err := st.UpdateAccount(staleCtx, entry.ID, created.ID, created.Revision, func(a *domain.Account) error {
		a.Enabled = false
		return nil
	}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("update with stale entry revision err = %v, want ErrConflict", err)
	}
	row, err := st.GetAccount(ctx, entry.ID, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Revision != created.Revision || !row.Enabled {
		t.Fatalf("account after stale update = %+v, want unchanged", row)
	}
}
