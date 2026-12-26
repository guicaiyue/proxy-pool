package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

type portPoolPausedGateManager struct {
	*runtime.Manager
	paused, release chan struct{}
	armed           atomic.Bool
}

func (m *portPoolPausedGateManager) SetAccountGates(g map[domain.AccountGateKey]domain.AccountGate) {
	if m.armed.Swap(false) {
		close(m.paused)
		<-m.release
	}
	m.Manager.SetAccountGates(g)
}

// TestPortPoolConcurrentGatePublicationKeepsSwitchedAccountGated reproduces
// the concurrent-publisher race: port B's older gate snapshot is held just
// before publication while port A commits a switch and enters the wait gate.
// Releasing B must not overwrite A's gate (the old snapshot would otherwise
// erase the wait and let Decide route the obsolete target while the database
// already holds the new binding).
func TestPortPoolConcurrentGatePublicationKeepsSwitchedAccountGated(t *testing.T) {
	ctx := context.Background()
	st, entry := portPoolPublishFixture(t)
	acc, err := st.CreateAccount(ctx, domain.Account{
		EntryID: entry.ID, Username: "alice", Enabled: true,
		Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_old"},
	}, "pw-alice")
	if err != nil {
		t.Fatalf("CreateAccount(alice): %v", err)
	}
	// Create the pre-existing binding while nk_old is still a JP node, then
	// restrict the port to US: the binding must be migrated by the allocator.
	if _, err := st.UpdateNode(ctx, "nk_old", func(n *domain.Node) error { n.Country = "JP"; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateNodeHealth(ctx, "nk_old", func(h *domain.Health) error { h.State = domain.HealthHealthy; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateEntry(ctx, entry.ID, entry.Revision, func(e *domain.Entry) error {
		e.Filter.Countries = []string{"us"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sibling, err := st.CreateEntry(ctx, domain.Entry{
		Name: "sibling", ListenHost: "127.0.0.1", Port: 23334, Enabled: true,
		Mode: domain.EntryModeSpecify, Failover: &domain.EntryFailover{RankBy: domain.FailoverRankLatency},
		Filter: domain.Filter{Countries: []string{"de"}}, Listener: domain.ListenerStatus{State: domain.ListenerStopped},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateAccount(ctx, domain.Account{EntryID: sibling.ID, Username: "bob", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_spare"}}, "pw-bob"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateNodeHealth(ctx, "nk_spare", func(h *domain.Health) error { h.State = domain.HealthDown; return nil }); err != nil {
		t.Fatal(err)
	}
	mgr := &portPoolPausedGateManager{Manager: runtime.NewManager(singbox.NewBuilder(), runtime.Options{}), paused: make(chan struct{}), release: make(chan struct{})}
	mgr.armed.Store(true)
	defer func() { _ = mgr.Close() }()
	published := &portPoolPublishWindowStore{
		Store: st, paused: make(chan struct{}), release: make(chan struct{}),
	}
	a, err := app.New(app.Deps{Store: published, Engine: mgr, Clock: portPoolPublishClock{}})
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetAccountUnavailableNotifier(a.Failover.NotifyAccountUnavailable)
	p, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfgs, err := st.ListNodeConfigs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := mgr.BuildSpec(app.EngineInput{Policy: p, Nodes: cfgs})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Apply(ctx, spec); err != nil {
		t.Fatal(err)
	}
	health, err := st.GetHealthIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetPolicy(p)
	mgr.SetHealth(health)

	siblingDone := make(chan error, 1)
	go func() { _, err := mgr.Decide(sibling.ID, "bob"); siblingDone <- err }()
	select {
	case <-mgr.paused:
	case err := <-siblingDone:
		t.Fatalf("sibling skipped gate: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("sibling timeout")
	}
	var unblocked atomic.Bool
	unblock := func() {
		if unblocked.CompareAndSwap(false, true) {
			close(mgr.release)
		}
	}
	// Also allow an implementation serializing the two publishers to make progress.
	timer := time.AfterFunc(1*time.Second, unblock)
	defer timer.Stop()
	done := make(chan error, 1)
	go func() { done <- a.Failover.Reconcile(ctx) }()
	select {
	case <-published.paused:
	case err := <-done:
		t.Fatalf("no policy publication after switch: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("publication timeout")
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil || row.Target == nil || row.Target.NodeKey != "nk_new" {
		close(published.release)
		t.Fatalf("commit failure: %v %+v", err, row.Target)
	}
	// The switch is committed but publication is paused: the runtime gate for
	// the switched account must already be wait, so Decide refuses instead of
	// returning the obsolete nk_old target (or the unpublished nk_new).
	unblock()
	t.Logf("sibling decision: %v", <-siblingDone)
	d, derr := mgr.Decide(entry.ID, "alice")
	t.Logf("US only DB=%s decision=%s error=%v", row.Target.NodeKey, d.Node, derr)
	close(published.release)
	if err := <-done; err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if derr == nil {
		t.Fatalf("Decide during publish window routed %q, want gated refusal", d.Node)
	}
	after, aerr := mgr.Decide(entry.ID, "alice")
	if aerr != nil || after.Node != "nk_new" {
		t.Fatalf("after publication decision = %+v, err=%v; want nk_new allowed", after, aerr)
	}
}

type portPoolPausedRefreshStore struct {
	*store.Store
	paused, release chan struct{}
	pause           atomic.Bool
}

func (s *portPoolPausedRefreshStore) ListNodeReachability(ctx context.Context) ([]domain.NodeReachability, error) {
	rows, err := s.Store.ListNodeReachability(ctx)
	if s.pause.Swap(false) {
		close(s.paused)
		<-s.release
	}
	return rows, err
}

// TestPortPoolRefreshPublicationOrdering reproduces the concurrent refresh
// race: an older refresh read pass then pauses, a newer fail is stored and
// published, and the older refresh resumes. Service reads and SetServices are
// serialized, so the runtime retains fail and the binding moves to the only
// currently passing node.
func TestPortPoolRefreshPublicationOrdering(t *testing.T) {
	ctx := context.Background()
	raw, entry := portPoolPublishFixture(t)
	st := &portPoolPausedRefreshStore{Store: raw, paused: make(chan struct{}), release: make(chan struct{})}
	acc, err := st.CreateAccount(ctx, domain.Account{
		EntryID: entry.ID, Username: "alice", Enabled: true,
		Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_old"},
	}, "pw-alice")
	if err != nil {
		t.Fatalf("CreateAccount(alice): %v", err)
	}
	if _, err := st.UpdateNodeHealth(ctx, "nk_old", func(h *domain.Health) error { h.State = domain.HealthHealthy; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateEntry(ctx, entry.ID, entry.Revision, func(e *domain.Entry) error {
		e.Filter.RequiredServices = []string{"anthropic"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	defer func() { _ = mgr.Close() }()
	a, err := app.New(app.Deps{Store: st, Engine: mgr, Clock: portPoolPublishClock{}})
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetAccountUnavailableNotifier(a.Failover.NotifyAccountUnavailable)
	p, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfgs, err := st.ListNodeConfigs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := mgr.BuildSpec(app.EngineInput{Policy: p, Nodes: cfgs})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Apply(ctx, spec); err != nil {
		t.Fatal(err)
	}
	health, err := st.GetHealthIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetPolicy(p)
	mgr.SetHealth(health)

	for _, n := range p.Nodes {
		status := domain.ReachabilityPass
		if n.Key == "nk_old" {
			status = domain.ReachabilityFail
		}
		if err := st.PutNodeReachability(ctx, domain.NodeReachability{
			NodeKey: n.Key, CheckedAt: time.Now().UTC(), Status: status,
			ExitIP: n.ExitIP, ExitCountry: n.EffectiveCountry(),
			Items: []domain.ReachabilityItem{{Target: "anthropic", Status: status}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	a.Failover.RefreshServices(ctx)
	original := mgr.Services()["nk_new"]
	if !original.Fresh || original.ExitIP != "192.0.2.2" {
		t.Fatalf("initial service index = %+v, want fresh nk_new at 192.0.2.2", original)
	}
	st.pause.Store(true)
	oldDone := make(chan struct{})
	go func() { a.Failover.RefreshServices(ctx); close(oldDone) }()
	select {
	case <-st.paused:
	case <-time.After(time.Second):
		t.Fatal("no refresh observed")
	}
	rec, ok, err := st.GetNodeReachability(ctx, "nk_new")
	if err != nil || !ok {
		t.Fatal(err)
	}
	rec.Status = domain.ReachabilityFail
	rec.Items[0].Status = rec.Status
	rec.CheckedAt = time.Now().UTC()
	if err := st.PutNodeReachability(ctx, rec); err != nil {
		t.Fatal(err)
	}
	newDone := make(chan struct{})
	go func() { a.Failover.RefreshServices(ctx); close(newDone) }()
	select {
	case <-newDone:
		t.Logf("second refresh finished first: %s", mgr.Services()["nk_new"].Statuses["anthropic"])
	case <-time.After(500 * time.Millisecond):
		t.Log("refresh serialized")
	}
	close(st.release)
	<-oldDone
	<-newDone
	if err := a.Failover.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	decision, err := mgr.Decide(entry.ID, "alice")
	rec, _, _ = st.GetNodeReachability(ctx, "nk_new")
	t.Logf("nk_new db=%s runtime=%s committed=%s routed=%s err=%v", rec.Status, mgr.Services()["nk_new"].Statuses["anthropic"], row.Target.NodeKey, decision.Node, err)
	if row.Target.NodeKey != "nk_spare" || decision.Node != "nk_spare" {
		t.Error("want only current Claude pass nk_spare")
	}
}
