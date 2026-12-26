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

// portPoolPublishWindowStore pauses the first policy read after a switch
// transaction commits, holding the allocator inside the commit-to-publish
// window so a concurrent connection decision can be observed there.
type portPoolPublishWindowStore struct {
	*store.Store
	pause      atomic.Bool
	paused     chan struct{}
	release    chan struct{}
	pauseCount atomic.Int32
}

func (s *portPoolPublishWindowStore) ApplyAccountFailoverSwitches(ctx context.Context, b domain.FailoverBatch) (domain.FailoverBatchResult, error) {
	r, err := s.Store.ApplyAccountFailoverSwitches(ctx, b)
	if err == nil {
		s.pause.Store(true)
	}
	return r, err
}

func (s *portPoolPublishWindowStore) ListChains(ctx context.Context) ([]domain.Chain, error) {
	if s.pause.Swap(false) {
		s.pauseCount.Add(1)
		close(s.paused)
		<-s.release
	}
	return s.Store.ListChains(ctx)
}

// TestPortPoolPublishWindowKeepsSwitchedAccountGated drives the real SQLite
// store, runtime manager and sing-box builder. While the switch is committed
// in SQLite but the new policy has not been published, the switched account
// must be gated (wait) so a new connection cannot dial either the obsolete
// old target or an unpublished new target. After publication completes the
// account is released to the committed new target.
func TestPortPoolPublishWindowKeepsSwitchedAccountGated(t *testing.T) {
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
	mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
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
	d, derr := mgr.Decide(entry.ID, "alice")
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

// TestPortPoolChangedExitRevalidatesServiceEvidence drives the real store and
// runtime: nk_new's service pass was recorded for 192.0.2.2, then its exit IP
// changes to 192.0.2.99 and the policy is published without refreshing the
// service index. The allocator must not trust the stale nk_new pass; with
// nk_old failing and nk_spare passing, only nk_spare is a verified replacement.
func TestPortPoolChangedExitRevalidatesServiceEvidence(t *testing.T) {
	ctx := context.Background()
	st, entry := portPoolPublishFixture(t)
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
	if err := st.PutNodeProfile(ctx, "nk_new", domain.NodeProfile{
		ExitIP: "192.0.2.99", Country: "us", UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	// Publishing the policy updates the runtime route to 192.0.2.99 without
	// calling RefreshServices; allocation must revalidate the index itself.
	if err := a.Catalog.PublishPolicy(ctx); err != nil {
		t.Fatal(err)
	}
	routeIP := ""
	for _, n := range mgr.RoutingView().Nodes {
		if n.Key == "nk_new" {
			routeIP = n.ExitIP
		}
	}
	if routeIP != "192.0.2.99" {
		t.Fatalf("published route exit = %q, want 192.0.2.99", routeIP)
	}
	if err := a.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Target == nil || row.Target.NodeKey != "nk_spare" {
		t.Fatalf("committed target = %+v, want verified replacement nk_spare (stale nk_new must not be selected)", row.Target)
	}
}
