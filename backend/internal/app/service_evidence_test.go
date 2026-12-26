package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// appServiceEntry builds a service index whose snapshot claims Fresh=true for
// every node; the allocator must still revalidate CheckedAt and the exit
// signature against the current route.
func appServiceEntry(at time.Time, statuses map[domain.NodeKey]domain.ReachabilityStatus, checked map[domain.NodeKey]time.Time) domain.ServiceIndex {
	exits := map[domain.NodeKey][2]string{
		"nk_a": {"203.0.113.1", "JP"},
		"nk_b": {"203.0.113.2", "JP"},
		"nk_c": {"203.0.113.3", "SG"},
	}
	out := make(domain.ServiceIndex, len(statuses))
	for key, status := range statuses {
		atForKey := at
		if t, ok := checked[key]; ok {
			atForKey = t
		}
		out[key] = domain.ServiceIndexEntry{
			CheckedAt: atForKey, ExitIP: exits[key][0], ExitCountry: exits[key][1], Fresh: true,
			Statuses: map[string]domain.ReachabilityStatus{"anthropic": status},
		}
	}
	return out
}

func serviceEvidenceEntry() domain.Entry {
	entry := failoverEntryWithLimit(300)
	entry.Filter.RequiredServices = []string{"anthropic"}
	return entry
}

// TestPortPoolServiceEvidenceKeepsBindingAndRestrictsNewConnections pins the
// unknown/warn policy: inconclusive service evidence is not a confirmed
// violation, so the binding stays and its gate waits for a retest instead of
// switching to a valid replacement. Explicit fail still switches when a fully
// admissible replacement exists.
func TestPortPoolServiceEvidenceKeepsBindingAndRestrictsNewConnections(t *testing.T) {
	for _, status := range []domain.ReachabilityStatus{domain.ReachabilityUnknown, domain.ReachabilityWarn, domain.ReachabilityChallenge} {
		t.Run(string(status), func(t *testing.T) {
			fx := newFailoverFixture(t, serviceEvidenceEntry(), []domain.Account{
				failoverAccount(1, "u1", "nk_b"),
			}, nil)
			at := fx.clock.Now()
			fx.engine.view.Services = appServiceEntry(at,
				map[domain.NodeKey]domain.ReachabilityStatus{
					"nk_a": domain.ReachabilityPass,
					"nk_b": status,
					"nk_c": domain.ReachabilityPass,
				}, nil)

			if err := fx.svc.Reconcile(context.Background()); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if fx.store.applyCalls != 0 || len(fx.store.switches) != 0 {
				t.Fatalf("inconclusive evidence switched the binding: calls=%d switches=%+v", fx.store.applyCalls, fx.store.switches)
			}
			acc, _ := fx.store.GetAccount(context.Background(), 1, 1)
			if acc.Target == nil || acc.Target.NodeKey != "nk_b" {
				t.Fatalf("binding after reconcile = %+v, want nk_b kept", acc.Target)
			}
			if g := fx.engine.gate(1, "u1"); g.Status != domain.AccountGateWait || g.Reason != domain.FailoverReasonServiceEvidence {
				t.Fatalf("gate = %+v, want wait/service_evidence (new connections restricted, binding kept)", g)
			}
		})
	}

	t.Run("explicit fail switches to admissible replacement", func(t *testing.T) {
		fx := newFailoverFixture(t, serviceEvidenceEntry(), []domain.Account{
			failoverAccount(1, "u1", "nk_b"),
		}, nil)
		at := fx.clock.Now()
		fx.engine.view.Services = appServiceEntry(at,
			map[domain.NodeKey]domain.ReachabilityStatus{
				"nk_a": domain.ReachabilityPass,
				"nk_b": domain.ReachabilityFail,
				"nk_c": domain.ReachabilityPass,
			}, nil)
		if err := fx.svc.Reconcile(context.Background()); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		acc, _ := fx.store.GetAccount(context.Background(), 1, 1)
		if acc.Target == nil || acc.Target.NodeKey != "nk_c" {
			t.Fatalf("binding after explicit fail = %+v, want nk_c", acc.Target)
		}
		if g := fx.engine.gate(1, "u1"); g.Status != domain.AccountGateAllow {
			t.Fatalf("gate after switch = %+v, want allow", g)
		}
	})
}

// TestPortPoolServiceEvidenceStaleOrChangedKeepsBinding pins that stale,
// exit-changed or non-pass replacement evidence can never be selected as a
// new binding; the current binding is kept and gated until a fresh retest.
func TestPortPoolServiceEvidenceStaleOrChangedKeepsBinding(t *testing.T) {
	cases := []struct {
		name             string
		current          domain.ReachabilityStatus
		staleCurrent     bool
		movedCurrent     bool
		staleReplacement bool
		movedReplacement bool
	}{
		{name: "stale current waits", current: domain.ReachabilityPass, staleCurrent: true},
		{name: "exit changed current waits", current: domain.ReachabilityPass, movedCurrent: true},
		{name: "explicit fail with stale replacement keeps binding", current: domain.ReachabilityFail, staleReplacement: true},
		{name: "explicit fail with exit-changed replacement keeps binding", current: domain.ReachabilityFail, movedReplacement: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newFailoverFixture(t, serviceEvidenceEntry(), []domain.Account{
				failoverAccount(1, "u1", "nk_b"),
			}, nil)
			at := fx.clock.Now()
			staleAt := at.Add(-reachabilityResultTTL - time.Second)
			checked := map[domain.NodeKey]time.Time{}
			if tc.staleCurrent {
				checked["nk_b"] = staleAt
			}
			if tc.staleReplacement {
				checked["nk_c"] = staleAt
			}
			fx.engine.view.Services = appServiceEntry(at,
				map[domain.NodeKey]domain.ReachabilityStatus{
					"nk_a": domain.ReachabilityFail,
					"nk_b": tc.current,
					"nk_c": domain.ReachabilityPass,
				}, checked)
			nodes := append([]domain.NodeRoute(nil), fx.engine.view.Nodes...)
			for i := range nodes {
				if nodes[i].Key == "nk_c" && tc.movedReplacement {
					nodes[i].ExitIP = "203.0.113.99"
				}
				if nodes[i].Key == "nk_b" && tc.movedCurrent {
					nodes[i].ExitIP = "203.0.113.98"
				}
			}
			fx.engine.view.Nodes = nodes
			if err := fx.svc.Reconcile(context.Background()); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if fx.store.applyCalls != 0 || len(fx.store.switches) != 0 {
				t.Fatalf("unsafe switch committed: calls=%d switches=%+v", fx.store.applyCalls, fx.store.switches)
			}
			acc, _ := fx.store.GetAccount(context.Background(), 1, 1)
			if acc.Target == nil || acc.Target.NodeKey != "nk_b" {
				t.Fatalf("binding = %+v, want nk_b kept", acc.Target)
			}
			if g := fx.engine.gate(1, "u1"); g.Status == domain.AccountGateAllow {
				t.Fatalf("gate = %+v, want restricted until fresh evidence or replacement", g)
			}
		})
	}
}

// TestPortPoolServiceEvidencePreviewRevalidatesAtCurrentClock pins that
// candidate preview and account views report evidence as stale/expired or
// exit_changed even when the published snapshot still says Fresh=true, and
// that a stale candidate is not admitted.
func TestPortPoolServiceEvidencePreviewRevalidatesAtCurrentClock(t *testing.T) {
	fx := newFailoverFixture(t, serviceEvidenceEntry(), []domain.Account{
		failoverAccount(1, "u1", "nk_b"),
	}, nil)
	at := fx.clock.Now()
	fx.engine.view.Services = appServiceEntry(at,
		map[domain.NodeKey]domain.ReachabilityStatus{
			"nk_a": domain.ReachabilityPass,
			"nk_b": domain.ReachabilityPass,
			"nk_c": domain.ReachabilityPass,
		},
		map[domain.NodeKey]time.Time{
			"nk_c": at.Add(-reachabilityResultTTL - time.Second),
		})

	ctx := context.Background()
	preview, err := fx.svc.previewEntry(ctx, fx.entry, fx.store.configs, RoutingViewToCandidate(fx.engine))
	if err != nil {
		t.Fatalf("previewEntry: %v", err)
	}
	foundC := false
	for _, item := range preview.Items {
		if item.NodeKey == "nk_c" {
			foundC = true
		}
		if item.NodeKey == "nk_b" {
			for _, svc := range item.Services {
				if svc.Service == "anthropic" && (svc.Status != domain.ReachabilityPass || !svc.Fresh || svc.Stale) {
					t.Fatalf("nk_b service row = %+v, want current pass", svc)
				}
			}
		}
	}
	if foundC {
		t.Fatalf("stale nk_c was admitted in preview: %+v", preview.Items)
	}

	accounts, _ := fx.store.ListAccounts(ctx, 1)
	fx.svc.DecorateAccounts(ctx, fx.entry, accounts)
	if len(accounts) != 1 || accounts[0].Failover == nil {
		t.Fatalf("decorated accounts = %+v, want one failover view", accounts)
	}
	for _, svc := range accounts[0].Failover.Services {
		if svc.Service != "anthropic" {
			continue
		}
		if !svc.Fresh || svc.Stale || svc.StaleReason != "" {
			t.Fatalf("account service view = %+v, want current fresh evidence", svc)
		}
	}

	// Mark the bound node's evidence expired and re-render the account view:
	// the view must revalidate at the request clock, not trust Fresh=true.
	fx.engine.view.Services = appServiceEntry(at,
		map[domain.NodeKey]domain.ReachabilityStatus{
			"nk_a": domain.ReachabilityPass,
			"nk_b": domain.ReachabilityPass,
			"nk_c": domain.ReachabilityPass,
		},
		map[domain.NodeKey]time.Time{
			"nk_b": at.Add(-reachabilityResultTTL - time.Second),
		})
	accounts, _ = fx.store.ListAccounts(ctx, 1)
	fx.svc.DecorateAccounts(ctx, fx.entry, accounts)
	for _, svc := range accounts[0].Failover.Services {
		if svc.Service != "anthropic" {
			continue
		}
		if svc.Fresh || !svc.Stale || svc.StaleReason != "expired" {
			t.Fatalf("expired account service view = %+v, want stale expired", svc)
		}
	}
}

// TestPortPoolLatencyTriggerWithExpiredServiceEvidence pins the ordering
// between the proven 2x latency trigger and missing service evidence: an
// expired service pass must not hide a fresh measured latency at or above
// twice the admission limit. 599ms stays (wait gate); 600/700ms switch to the
// eligible replacement even while the service evidence is stale.
func TestPortPoolLatencyTriggerWithExpiredServiceEvidence(t *testing.T) {
	for _, expired := range []bool{true, false} {
		for _, ms := range []int64{599, 600, 700} {
			t.Run(fmt.Sprintf("expired_%t_%d", expired, ms), func(t *testing.T) {
				fx := newFailoverFixture(t, serviceEvidenceEntry(), []domain.Account{failoverAccount(1, "bob", "nk_a")}, func(v *RoutingView, _ *failoverTestStore) {
					path := v.Effective["nk_a"]
					path.LatencyMS = int64Ptr(ms)
					v.Effective["nk_a"] = path
					health := v.Health["nk_a"]
					health.LatencyMS = int64Ptr(ms)
					v.Health["nk_a"] = health
				})
				at := fx.clock.Now()
				when := at
				if expired {
					when = at.Add(-601 * time.Second)
				}
				fx.engine.view.Services = appServiceEntry(at, map[domain.NodeKey]domain.ReachabilityStatus{
					"nk_a": domain.ReachabilityPass,
					"nk_b": domain.ReachabilityPass,
				}, map[domain.NodeKey]time.Time{"nk_a": when})
				ctx := context.Background()
				if err := fx.svc.Reconcile(ctx); err != nil {
					t.Fatal(err)
				}
				row, err := fx.store.GetAccount(ctx, 1, 1)
				if err != nil {
					t.Fatal(err)
				}
				want := domain.NodeKey("nk_a")
				if ms >= 600 {
					want = "nk_b"
				}
				t.Logf("limit=300 measured=%d expired=%t replacement=120 committed=%s gate=%v", ms, expired, row.Target.NodeKey, fx.engine.gate(1, "bob"))
				if row.Target.NodeKey != want {
					t.Errorf("committed=%s, want %s", row.Target.NodeKey, want)
				}
				if ms == 599 && expired {
					if g := fx.engine.gate(1, "bob"); g.Status != domain.AccountGateWait {
						t.Errorf("599ms gate = %+v, want wait", g)
					}
				}
			})
		}
	}
}
