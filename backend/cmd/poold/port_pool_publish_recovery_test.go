package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// portPoolPublishStore injects a policy read failure after a switch
// transaction commits. While the failure is active, the runtime policy still
// contains the old binding and the new binding has not been published.
type portPoolPublishStore struct {
	*store.Store
	fail atomic.Bool
}

func (s *portPoolPublishStore) ApplyAccountFailoverSwitches(ctx context.Context, b domain.FailoverBatch) (domain.FailoverBatchResult, error) {
	r, err := s.Store.ApplyAccountFailoverSwitches(ctx, b)
	if err == nil {
		s.fail.Store(true)
	}
	return r, err
}

func (s *portPoolPublishStore) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	if s.fail.Load() {
		return nil, errors.New("injected policy read failure")
	}
	return s.Store.ListNodeAccessLandings(ctx)
}

type portPoolPublishClock struct{}

func (portPoolPublishClock) Now() time.Time { return time.Now().UTC() }

// TestPortPoolPublishFailureKeepsOldTargetBlockedUntilRecovery drives the real
// SQLite store, runtime manager and sing-box builder. After the switch is
// committed and the first policy publication fails, every scheduler pass
// (MaybeReconcile) must keep the old JP target blocked until publication
// succeeds; no tick may route a new connection to the obsolete target.
func TestPortPoolPublishFailureKeepsOldTargetBlockedUntilRecovery(t *testing.T) {
	ctx := context.Background()
	st, entry := portPoolPublishFixture(t)
	acc, err := st.CreateAccount(ctx, domain.Account{
		EntryID: entry.ID, Username: "alice", Enabled: true,
		Target: &domain.AccountTarget{NodeKey: "nk_old"},
	}, "pw-alice")
	if err != nil {
		t.Fatalf("CreateAccount(alice): %v", err)
	}
	// Create the existing binding while the old node is still the JP node,
	// then change the port rule to US-only: the account is a pre-existing
	// binding that must be migrated, not a binding admitted under the new rule.
	if _, err := st.UpdateNode(ctx, "nk_old", func(n *domain.Node) error { n.Country = "JP"; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateNodeHealth(ctx, "nk_old", func(h *domain.Health) error { h.FailStreak = 0; h.DisabledUntil = nil; return nil }); err != nil {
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
	published := &portPoolPublishStore{Store: st}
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

	if err := a.Failover.Reconcile(ctx); err == nil {
		t.Fatal("Reconcile succeeded despite the injected publication failure")
	}
	row, err := st.GetAccount(ctx, entry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Target == nil || row.Target.NodeKey != "nk_new" {
		t.Fatalf("committed target = %+v, want nk_new", row.Target)
	}
	if d, derr := mgr.Decide(entry.ID, "alice"); derr == nil && d.Node == "nk_old" {
		t.Fatalf("obsolete JP target routed before publication: %+v", d)
	}

	// A scheduler pass while publication is still failing must return the
	// error, keep the pending flag, and never route to the old target.
	if err := a.Failover.MaybeReconcile(ctx); err == nil {
		t.Fatal("MaybeReconcile succeeded while publication was still failing")
	}
	if d, derr := mgr.Decide(entry.ID, "alice"); derr == nil && d.Node == "nk_old" {
		t.Fatalf("obsolete JP target routed while publication failed: %+v", d)
	}

	// The injected failure clears; the next scheduler pass retries publication
	// first and then evaluates the already committed target.
	published.fail.Store(false)
	for tick := 1; tick <= 3; tick++ {
		if err := a.Failover.MaybeReconcile(ctx); err != nil {
			t.Fatalf("tick %d MaybeReconcile: %v", tick, err)
		}
		d, derr := mgr.Decide(entry.ID, "alice")
		if derr != nil || d.Node != "nk_new" {
			t.Fatalf("tick %d decision = %+v, err=%v; want nk_new", tick, d, derr)
		}
	}
}

// portPoolPublishFixture seeds the real store with the three nodes and a
// custom specify port whose failover policy makes nk_new the replacement.
func portPoolPublishFixture(t *testing.T) (*store.Store, domain.Entry) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	opts := domain.DefaultSourceOptions()
	opts.UserAgent = "test-agent"
	src, err := st.CreateSource(ctx, domain.Source{
		Name: "source", URL: "https://example.test/source", Kind: domain.SourceKindURL,
		Enabled: true, Schedule: domain.SourceSchedule{IntervalSeconds: 3600}, Priority: 1, Options: opts,
		Headers: map[string]string{},
	})
	if err != nil {
		t.Fatalf("CreateSource: %v", err)
	}
	nodes := []domain.NodeRecord{
		portPoolPublishRecord("nk_old", "old", "old.example", 443, "test"),
		portPoolPublishRecord("nk_new", "new", "new.example", 443, "test"),
		portPoolPublishRecord("nk_spare", "spare", "spare.example", 443, "test"),
	}
	run, err := st.CreateSourceRun(ctx, domain.SourceRun{
		SourceID: src.ID, State: domain.SourceRunApplied, Trigger: "manual",
		StartedAt: time.Now().UTC(), NodeCount: len(nodes), CandidateNodes: nodes,
	})
	if err != nil {
		t.Fatalf("CreateSourceRun: %v", err)
	}
	if _, err := st.ApplySourceRun(ctx, src.ID, run.ID); err != nil {
		t.Fatalf("ApplySourceRun: %v", err)
	}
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
			if i == 0 {
				// nk_old starts inside a disabled_until window: the new model
				// stores only the disable deadline, never a state label.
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
	return st, entry
}

func portPoolPublishRecord(key, name, server string, port int, pass string) domain.NodeRecord {
	sec := domain.Security{Type: "tls", SNI: server}.Normalize()
	cfg := map[string]any{
		"type": "trojan", "server": server, "server_port": json.Number(strconv.Itoa(port)), "password": pass,
		"tls": map[string]any{"enabled": true, "server_name": server},
	}
	return domain.NodeRecord{
		NodeConfig: domain.NodeConfig{
			Key: domain.NodeKey(key), Name: name, Protocol: "trojan", Server: server, Port: port,
			Transport: domain.Transport{}, Security: sec, Tags: []string{}, SourceIDs: []int64{}, Config: cfg,
		},
	}
}
