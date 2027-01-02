package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// portPoolGuardStore pauses a switch transaction so the test can mutate the
// node catalog between the app's snapshot check and the store commit.
type portPoolGuardStore struct {
	*Store
	switchReady chan struct{}
	resume      chan struct{}
}

func (s *portPoolGuardStore) ApplyAccountFailoverSwitches(ctx context.Context, b domain.FailoverBatch) (domain.FailoverBatchResult, error) {
	if s.switchReady != nil {
		close(s.switchReady)
		<-s.resume
		s.switchReady = nil
	}
	return s.Store.ApplyAccountFailoverSwitches(ctx, b)
}

type portPoolGuardEngine struct{ staleCatalogEngine }

func (e *portPoolGuardEngine) NodeOutbounds() (map[domain.NodeKey]bool, error) {
	return map[domain.NodeKey]bool{"nk_old": true, "nk_new": true, "nk_spare": true}, nil
}

func portPoolGuardFixture(t *testing.T) (*Store, domain.Entry, domain.Source, []domain.NodeRecord) {
	t.Helper()
	ctx := context.Background()
	st, _ := openTestStore(t)
	src := mustCreateSource(t, st, tsrc("source", 1))
	nodes := []domain.NodeRecord{
		trec("nk_old", "old", "old.example", 443, "test"),
		trec("nk_new", "new", "new.example", 443, "test"),
		trec("nk_spare", "spare", "spare.example", 443, "test"),
	}
	applySnapshot(t, st, src.ID, nodes, domain.SourceRunApplied)
	ips := []string{"192.0.2.1", "192.0.2.2", "192.0.2.3"}
	for i, n := range nodes {
		now := time.Now().UTC()
		if err := st.PutNodeProfile(ctx, n.Key, domain.NodeProfile{ExitIP: ips[i], Country: "us", UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.UpdateNodeHealth(ctx, n.Key, func(h *domain.Health) error {
			v := int64(50 + i*10)
			h.LatencyMS = &v
			h.CheckedAt = &now
			h.FailStreak = 0
			h.DisabledUntil = nil
			if i == 0 {
				// nk_old starts inside a disabled_until window.
				until := now.Add(time.Hour)
				h.FailStreak = 2
				h.DisabledUntil = &until
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	entry, err := st.CreateEntry(ctx, domain.Entry{
		Name: "port-pool-guard", ListenHost: "127.0.0.1", Port: 23333, Enabled: true,
		Strategy: domain.StrategyRotate,
		Failover: &domain.EntryFailover{
			RankBy: domain.FailoverRankLatency, MinimizeReuse: true,
		},
		Listener: domain.ListenerStatus{State: domain.ListenerStopped},
	})
	if err != nil {
		t.Fatal(err)
	}
	return st, entry, src, nodes
}

// TestPortPoolSwitchRecomputesAfterReplacementDeleted proves the transaction
// revalidates the replacement node and a conflict causes a fresh decision:
// deleting the planned target before commit must not leave a committed binding
// or history row pointing at the removed node.
func TestPortPoolSwitchRecomputesAfterReplacementDeleted(t *testing.T) {
	ctx := context.Background()
	st, entry, src, nodes := portPoolGuardFixture(t)
	acc := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_old", true)
	paused := &portPoolGuardStore{Store: st, switchReady: make(chan struct{}), resume: make(chan struct{})}
	a, err := app.New(app.Deps{Engine: &portPoolGuardEngine{}, Store: paused, Clock: restartReviewClock{}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- a.Failover.ReconcileEntry(ctx, entry.ID) }()
	select {
	case <-paused.switchReady:
	case err := <-done:
		t.Fatalf("reconcile ended before commit: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("allocator did not reach the switch commit")
	}
	// The source refresh removes the planned replacement while the allocator
	// is paused at the transaction boundary.
	applySnapshot(t, st, src.ID, []domain.NodeRecord{nodes[0], nodes[2]}, domain.SourceRunApplied)
	if _, err := st.GetNode(ctx, "nk_new"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("nk_new after source removal = %v, want ErrNotFound", err)
	}
	close(paused.resume)
	if err := <-done; err != nil {
		t.Fatalf("reconcile after conflict: %v", err)
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Target == nil || row.Target.NodeKey != "nk_spare" {
		t.Fatalf("persisted target = %+v, want surviving nk_spare", row.Target)
	}
	if _, err := st.GetNode(ctx, row.Target.NodeKey); err != nil {
		t.Fatalf("persisted target lookup: %v", err)
	}
	history, err := st.ListAccountFailoverSwitches(ctx, acc.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 1 || history[0].NewNodeKey != "nk_spare" {
		t.Fatalf("switch history = %+v, want exactly one switch to nk_spare", history)
	}
	for _, sw := range history {
		if sw.NewNodeKey == "nk_new" {
			t.Fatalf("history records removed target: %+v", sw)
		}
	}
}

// TestPortPoolTransactionRejectsInvalidReplacement checks the other durable
// target invariants enforced inside the switch transaction: a disabled node
// and a node without any present source both conflict and roll back.
func TestPortPoolTransactionRejectsInvalidReplacement(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, st *Store, src domain.Source, nodes []domain.NodeRecord)
	}{
		{
			name: "disabled node",
			prepare: func(t *testing.T, st *Store, _ domain.Source, _ []domain.NodeRecord) {
				if _, err := st.UpdateNode(ctx, "nk_new", func(n *domain.Node) error { n.Disabled = true; return nil }); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "no present source",
			prepare: func(t *testing.T, st *Store, _ domain.Source, _ []domain.NodeRecord) {
				if _, err := st.writeDB.ExecContext(ctx, `UPDATE source_nodes SET present = 0 WHERE node_key = 'nk_new'`); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, entry, src, nodes := portPoolGuardFixture(t)
			acc := failoverTestNodeAccount(t, st, entry.ID, "alice", "nk_old", true)
			tc.prepare(t, st, src, nodes)
			_, err := st.ApplyAccountFailoverSwitches(ctx, domain.FailoverBatch{
				EntryID:             entry.ID,
				ExpectEntryRevision: entry.Revision,
				Switches: []domain.FailoverSwitchRequest{{
					AccountID: acc.ID, ExpectRevision: acc.Revision,
					OldNodeKey: "nk_old", NewNodeKey: "nk_new",
					Reason: domain.FailoverReasonNodeUnavailable,
				}},
			})
			if !errors.Is(err, domain.ErrConflict) {
				t.Fatalf("err = %v, want ErrConflict", err)
			}
			row, err := st.GetAccount(ctx, entry.ID, acc.ID)
			if err != nil {
				t.Fatal(err)
			}
			if row.Target == nil || row.Target.NodeKey != "nk_old" {
				t.Fatalf("target after rejected batch = %+v, want nk_old", row.Target)
			}
			if n := failoverTestHistoryCount(t, st, entry.ID); n != 0 {
				t.Fatalf("history rows after rejected batch = %d, want 0", n)
			}
		})
	}
}

// portPoolCreateStore pauses the first account insert so a second concurrent
// auto-assign request can start while the first still holds the entry lock.
type portPoolCreateStore struct {
	*Store
	ready  chan struct{}
	resume chan struct{}
	once   sync.Once
}

func (s *portPoolCreateStore) CreateAccount(ctx context.Context, a domain.Account, pass string) (domain.Account, error) {
	if a.Username == "alice" {
		s.once.Do(func() {
			close(s.ready)
			<-s.resume
		})
	}
	return s.Store.CreateAccount(ctx, a, pass)
}

// TestPortPoolConcurrentAutoAssignSerialized covers two concurrent creates
// with minimize_reuse enabled: the second waits for the first allocation and
// commit, then chooses the other exit instead of duplicating it.
func TestPortPoolConcurrentAutoAssignSerialized(t *testing.T) {
	ctx := context.Background()
	for _, parallel := range []bool{false, true} {
		t.Run(map[bool]string{false: "sequential", true: "parallel"}[parallel], func(t *testing.T) {
			st, entry, _, _ := portPoolGuardFixture(t)
			paused := &portPoolCreateStore{Store: st, ready: make(chan struct{}), resume: make(chan struct{})}
			a, err := app.New(app.Deps{Engine: &portPoolGuardEngine{}, Store: paused, Clock: restartReviewClock{}})
			if err != nil {
				t.Fatal(err)
			}
			create := func(u string) error {
				_, err := a.Accounts.Create(ctx, entry.ID, app.AccountInput{Username: u, Enabled: true, AutoAssign: true})
				return err
			}
			done := make(chan error, 2)
			go func() { done <- create("alice") }()
			select {
			case <-paused.ready:
			case err := <-done:
				t.Fatalf("first account err=%v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("first create did not reach the store")
			}
			if parallel {
				go func() { done <- create("bob") }()
				select {
				case err := <-done:
					close(paused.resume)
					t.Fatalf("second auto-assign completed while the first held the entry lock: %v", err)
				case <-time.After(300 * time.Millisecond):
					// Expected: the second request waits on the entry lock.
				}
				close(paused.resume)
				for i := 0; i < 2; i++ {
					if err := <-done; err != nil {
						t.Fatalf("create err=%v", err)
					}
				}
			} else {
				close(paused.resume)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				go func() { done <- create("bob") }()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			if err := a.Failover.Reconcile(ctx); err != nil {
				t.Fatal(err)
			}
			rows, err := st.ListAccounts(ctx, entry.ID)
			if err != nil || len(rows) != 2 {
				t.Fatalf("accounts=%d err=%v", len(rows), err)
			}
			if rows[0].Target == nil || rows[1].Target == nil {
				t.Fatalf("accounts missing targets: %+v", rows)
			}
			if rows[0].Target.NodeKey == rows[1].Target.NodeKey {
				t.Fatalf("both auto-assigned accounts share %s while another eligible exit is unused", rows[0].Target.NodeKey)
			}
		})
	}
}

// TestPortPoolAutoAssignSpreadTwelveAccountsAcrossThreeExits checks the batch
// case from the review: twelve concurrent auto-assign creates over three
// distinct exits with minimize_reuse enabled must spread evenly.
func TestPortPoolAutoAssignSpreadTwelveAccountsAcrossThreeExits(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	src := mustCreateSource(t, st, tsrc("spread", 1))
	keys := []domain.NodeKey{"nk_old", "nk_new", "nk_spare"}
	records := []domain.NodeRecord{
		trec("nk_old", "old", "old.example", 443, "test"),
		trec("nk_new", "new", "new.example", 443, "test"),
		trec("nk_spare", "spare", "spare.example", 443, "test"),
	}
	applySnapshot(t, st, src.ID, records, domain.SourceRunApplied)
	for i, key := range keys {
		now := time.Now().UTC()
		if err := st.PutNodeProfile(ctx, key, domain.NodeProfile{ExitIP: []string{"192.0.2.10", "192.0.2.11", "192.0.2.12"}[i], Country: "us", UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.UpdateNodeHealth(ctx, key, func(h *domain.Health) error {
			v := int64(50 + i*10)
			h.LatencyMS = &v
			h.CheckedAt = &now
			h.FailStreak = 0
			h.DisabledUntil = nil
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	entry, err := st.CreateEntry(ctx, domain.Entry{
		Name: "port-pool-spread", ListenHost: "127.0.0.1", Port: 23334, Enabled: true,
		Strategy: domain.StrategyRotate,
		Failover: &domain.EntryFailover{
			RankBy: domain.FailoverRankLatency, MinimizeReuse: true,
		},
		Listener: domain.ListenerStatus{State: domain.ListenerStopped},
	})
	if err != nil {
		t.Fatal(err)
	}
	a, err := app.New(app.Deps{Engine: &portPoolGuardEngine{}, Store: st, Clock: restartReviewClock{}})
	if err != nil {
		t.Fatal(err)
	}
	const total = 12
	start := make(chan struct{})
	errs := make(chan error, total)
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			<-start
			_, err := a.Accounts.Create(ctx, entry.ID, app.AccountInput{
				Username: "user-" + string(rune('a'+n)), Enabled: true, AutoAssign: true,
			})
			errs <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("auto-assign create: %v", err)
		}
	}
	rows, err := st.ListAccounts(ctx, entry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != total {
		t.Fatalf("accounts = %d, want %d", len(rows), total)
	}
	counts := map[domain.NodeKey]int{}
	for _, row := range rows {
		if row.Target == nil {
			t.Fatalf("account %s target = %+v", row.Username, row.Target)
		}
		counts[row.Target.NodeKey]++
	}
	for _, key := range keys {
		if counts[key] != 4 {
			t.Fatalf("exit distribution = %v, want 4 per exit over %v", counts, keys)
		}
	}
}
