package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestPortPoolServiceCountryNormalization pins the real reachability path: the
// probe records the country in display case ("JP") while the route's effective
// country is lower-case ("jp"). The unchanged exit must still be fresh and
// admissible; a real country/IP change must still invalidate it.
func TestPortPoolServiceCountryNormalization(t *testing.T) {
	ctx := context.Background()
	clock := newManualClock(time.Now().UTC())
	st := newReachabilityTestStore()
	seedReachabilityNode(st, "nk_a", false)
	p := newReachabilityTestProber()
	a := newReachabilityTestApp(t, st, p, newReachabilityTestEngine("nk_a"), clock)
	rec, err := a.Reachability.Check(ctx, "nk_a", false)
	if err != nil {
		t.Fatal(err)
	}
	route := domain.NodeRoute{Key: rec.NodeKey, ExitIP: rec.ExitIP, ExitCountry: rec.ExitCountry}
	ix := buildServiceIndex(ctx, st, []domain.NodeRoute{route}, clock.Now())
	if route.EffectiveCountry() != "jp" {
		t.Fatalf("effective country = %q, want jp", route.EffectiveCountry())
	}
	if !ix[rec.NodeKey].Fresh || ix[rec.NodeKey].StaleReason != "" || !ix.PassesAt(rec.NodeKey, route, "openai", clock.Now(), reachabilityResultTTL) {
		t.Fatalf("same exit with recorded %q and effective %q = %+v, want fresh pass", rec.ExitCountry, route.EffectiveCountry(), ix[rec.NodeKey])
	}
	if !domain.ExitSignatureMatches(rec.ExitIP, rec.ExitCountry, route.ExitIP, route.EffectiveCountry()) {
		t.Fatal("exit signature should match across country case")
	}
	if domain.ExitSignatureMatches(rec.ExitIP, rec.ExitCountry, "203.0.113.99", route.EffectiveCountry()) {
		t.Fatal("changed exit IP must invalidate the signature")
	}
	if domain.ExitSignatureMatches(rec.ExitIP, rec.ExitCountry, route.ExitIP, "us") {
		t.Fatal("changed exit country must invalidate the signature")
	}
}

// portPoolPortCases are the port shapes that can require service evidence now
// that entry modes are gone: a failover-enabled port, a plain port, and the
// permanent system ports (which participate in retests in the new model).
var portPoolPortCases = []struct {
	name  string
	apply func(*domain.Entry)
}{
	{name: "failover", apply: func(*domain.Entry) {}},
	{name: "no-failover", apply: func(e *domain.Entry) { e.Failover = nil }},
	{name: "system-failover", apply: func(e *domain.Entry) { e.SystemSlot = domain.SystemSlotJapan }},
	{
		name: "system-no-failover",
		apply: func(e *domain.Entry) {
			e.SystemSlot = domain.SystemSlotJapan
			e.Failover = nil
		},
	},
}

// TestPortPoolRetestAllPorts covers cold start, the pre-expiry refresh window
// and real expiry for every port shape that can require services.
func TestPortPoolRetestAllPorts(t *testing.T) {
	for _, tc := range portPoolPortCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			entry := failoverEntryWithLimit(1500)
			entry.Filter.RequiredServices = []string{"openai"}
			entry.Filter.Countries = []string{"jp"}
			fx := newFailoverFixture(t, entry, []domain.Account{failoverAccount(1, "u", "nk_a")}, nil)
			e := &fx.store.entries[0]
			tc.apply(e)
			if err := e.Validate(); err != nil {
				t.Fatal(err)
			}
			st := newReachabilityTestStore()
			seedReachabilityNode(st, "nk_a", false)
			seedReachabilityNode(st, "nk_b", false)
			p := newReachabilityTestProber()
			a := newReachabilityTestApp(t, st, p, newReachabilityTestEngine("nk_a", "nk_b"), fx.clock)
			fx.svc.SetReachability(a.Reachability)

			if err := fx.svc.RetestOnce(ctx); err != nil {
				t.Fatal(err)
			}
			coldA, coldB := p.nodeCalls("nk_a"), p.nodeCalls("nk_b")
			if coldA == 0 || coldB == 0 {
				t.Fatalf("cold-start probes nk_a=%d nk_b=%d, want both custom-pool nodes probed", coldA, coldB)
			}
			rec0, ok := st.record("nk_a")
			if !ok {
				t.Fatal("cold-start probe did not persist nk_a")
			}

			// Publish the cold-start sample and enter the pre-expiry refresh
			// window (550s into the 600s TTL). The node must be re-probed with
			// force=true even though the cached result is still technically
			// fresh, and checked_at must advance.
			fx.engine.view.Services = domain.ServiceIndex{
				"nk_a": {CheckedAt: rec0.CheckedAt, Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass}},
				"nk_b": {CheckedAt: rec0.CheckedAt, Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass}},
			}
			fx.clock.now = fx.clock.now.Add(550 * time.Second)
			if err := fx.svc.RetestOnce(ctx); err != nil {
				t.Fatal(err)
			}
			rec1, _ := st.record("nk_a")
			if p.nodeCalls("nk_a") <= coldA {
				t.Fatalf("pre-expiry retest made no additional probe: before=%d after=%d", coldA, p.nodeCalls("nk_a"))
			}
			if !rec1.CheckedAt.After(rec0.CheckedAt) {
				t.Fatalf("checked_at did not advance in refresh window: %v -> %v", rec0.CheckedAt, rec1.CheckedAt)
			}

			// A published pass past the TTL is no longer evidence.
			route := domain.NodeRoute{Key: "nk_a", ExitIP: rec1.ExitIP, ExitCountry: rec1.ExitCountry}
			expired := buildServiceIndex(ctx, st, []domain.NodeRoute{route}, rec1.CheckedAt.Add(reachabilityResultTTL+time.Second))
			expiredAt := rec1.CheckedAt.Add(reachabilityResultTTL + time.Second)
			if expired["nk_a"].Fresh || expired["nk_a"].StaleReason != "expired" || expired.PassesAt("nk_a", route, "openai", expiredAt, reachabilityResultTTL) {
				t.Fatalf("expired service sample = %+v, want stale expired and not passing", expired["nk_a"])
			}

			// Even if the published view still claims fresh, an expired
			// checked_at must force a real probe and advance it again.
			fx.engine.view.Services = domain.ServiceIndex{
				"nk_a": {CheckedAt: rec1.CheckedAt, Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass}},
				"nk_b": {CheckedAt: rec1.CheckedAt, Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass}},
			}
			fx.clock.now = rec1.CheckedAt.Add(reachabilityResultTTL + time.Second)
			beforeExpired := p.nodeCalls("nk_a")
			if err := fx.svc.RetestOnce(ctx); err != nil {
				t.Fatal(err)
			}
			rec2, _ := st.record("nk_a")
			if p.nodeCalls("nk_a") <= beforeExpired {
				t.Fatalf("expired evidence was reused without a probe: before=%d after=%d", beforeExpired, p.nodeCalls("nk_a"))
			}
			if !rec2.CheckedAt.After(rec1.CheckedAt) {
				t.Fatalf("expired retest did not refresh checked_at: %v -> %v", rec1.CheckedAt, rec2.CheckedAt)
			}
		})
	}
}

// TestPortPoolRetestSkipsWithoutRequiredServices makes sure the broader port
// coverage does not add background probes for ports that require no services.
func TestPortPoolRetestSkipsWithoutRequiredServices(t *testing.T) {
	for _, tc := range portPoolPortCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			entry := failoverEntryWithLimit(1500)
			entry.Filter.Countries = []string{"jp"}
			fx := newFailoverFixture(t, entry, []domain.Account{failoverAccount(1, "u", "nk_a")}, nil)
			e := &fx.store.entries[0]
			tc.apply(e)
			if err := e.Validate(); err != nil {
				t.Fatal(err)
			}
			st := newReachabilityTestStore()
			seedReachabilityNode(st, "nk_a", false)
			seedReachabilityNode(st, "nk_b", false)
			p := newReachabilityTestProber()
			a := newReachabilityTestApp(t, st, p, newReachabilityTestEngine("nk_a", "nk_b"), fx.clock)
			fx.svc.SetReachability(a.Reachability)
			if err := fx.svc.RetestOnce(ctx); err != nil {
				t.Fatal(err)
			}
			if p.nodeCalls("nk_a") != 0 || p.nodeCalls("nk_b") != 0 {
				t.Fatalf("port without required services probed nk_a=%d nk_b=%d", p.nodeCalls("nk_a"), p.nodeCalls("nk_b"))
			}
		})
	}
}
