package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func followupRefreshPool(t *testing.T, st *memStore, rt *nodeAccessRoutingEngine, now time.Time, transit map[domain.NodeKey]int64, improved map[domain.NodeKey]bool) {
	t.Helper()
	for k, h := range st.health {
		h.CheckedAt = &now
		st.health[k] = h
		rt.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
	}
	setDiscoveryTransitSamples(t, st, rt, now, transit, improved)
}

func TestNodeAccessEvidenceExpiryAndRecovery(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 64, 64)
	configureDiscoveryJPNodes(st, rt)
	st.entries[0].Filter.RequiredServices = []string{"anthropic"}
	rt.view.Services = domain.ServiceIndex{}
	now := clock.now
	via := map[domain.NodeKey]int64{}
	improved := map[domain.NodeKey]bool{}
	for k, h := range st.health {
		h.CheckedAt = &now
		st.health[k] = h
		via[k] = 70
		improved[k] = true
	}
	followupRefreshPool(t, st, rt, now, via, improved)
	for _, c := range st.configs {
		schedulerSetService(rt, c, now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
	}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	// The first pass created the managed chains; refresh the transit samples
	// now that candidate rows exist so the managed path is effective.
	setDiscoveryTransitSamples(t, st, rt, now, via, improved)
	pool, err := a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pool.Items) == 0 {
		t.Fatalf("no candidate with fresh service PASS landings=%d services=%d effective=%+v", len(mustDiscoveryLandings(t, st)), len(rt.view.Services), rt.view.Effective["nk_000"])
	}
	// Move past the reachability TTL while refreshing path samples only: the
	// service evidence is now stale and must stop counting as PASS.
	clock.now = clock.now.Add(domain.ReachabilityResultTTL + time.Minute)
	now = clock.now
	via = map[domain.NodeKey]int64{}
	improved = map[domain.NodeKey]bool{}
	for k, h := range st.health {
		h.CheckedAt = &now
		st.health[k] = h
		via[k] = 70
		improved[k] = true
	}
	followupRefreshPool(t, st, rt, now, via, improved)
	pool, err = a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pool.Items) != 0 {
		t.Fatal("stale service evidence still admitted candidates")
	}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range st.configs {
		schedulerSetService(rt, c, now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
	}
	pool, err = a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pool.Items) == 0 {
		t.Fatal("fresh service PASS did not recover candidates")
	}
}
