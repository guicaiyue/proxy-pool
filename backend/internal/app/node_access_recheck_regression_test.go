package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessSpecifyUsesCurrentAdmissionEvidence pins the specify branch to
// the same fresh landing view as ordinary ports: service, quality, country,
// effective/direct path and time all come from the pre-delete read. The
// "after" cases publish the new fact only after the plan snapshot was built.
func TestNodeAccessSpecifyUsesCurrentAdmissionEvidence(t *testing.T) {
	ctx := context.Background()
	t.Run("late_service_pass", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		st.entries[0].Mode = domain.EntryModeSpecify
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		st.entries[0].Filter.RequiredServices = []string{"anthropic"}
		configureDiscoveryJPNodes(st, rt)
		rt.view.Services = domain.ServiceIndex{}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		refresh := func() {
			now := clock.now
			via := map[domain.NodeKey]int64{}
			improved := map[domain.NodeKey]bool{}
			for key, h := range st.health {
				h.CheckedAt = &now
				st.health[key] = h
				rt.view.Effective[key] = schedulerObs(300, now, false, "")
				via[key] = 80
				improved[key] = true
			}
			setDiscoveryTransitSamples(t, st, rt, now, via, improved)
			for _, cfg := range st.configs {
				status := domain.ReachabilityChallenge
				if cfg.Key == "nk_064" {
					status = domain.ReachabilityPass
				}
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"anthropic": status})
			}
		}
		clock.now = clock.now.Add(16 * time.Minute)
		refresh()
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		clock.now = clock.now.Add(61 * time.Second)
		refresh()
		admitted := func() int {
			pool, err := a.Entries.Candidates(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			return len(pool.Items)
		}
		target := domain.NodeKey("nk_000")
		pre := -1
		s.beforeGetChain = func(key domain.NodeKey) {
			if key != target || pre != -1 {
				return
			}
			clock.now = clock.now.Add(time.Millisecond)
			schedulerSetService(rt, st.configs[0], clock.now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
			pre = admitted()
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pre != 1 {
			t.Fatalf("precondition pool=%d want sole eligible specify landing", pre)
		}
		if discoveryKeySetHas(res.Removed, target) || schedulerChainCount(t, st, target) != 1 {
			t.Fatalf("late specify PASS still evicted %s: removed=%v chains=%d", target, res.Removed, schedulerChainCount(t, st, target))
		}
		if post := admitted(); post != 1 {
			t.Fatalf("post-admission specify pool=%d want 1", post)
		}
	})

	t.Run("quality_promoted", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		st.entries[0].Mode = domain.EntryModeSpecify
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		configureDiscoveryJPNodes(st, rt)
		rt.view.Quality = domain.QualityIndex{}
		for k := range st.health {
			rt.view.Quality[k] = domain.NodeTierT2
		}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		st.entries[0].Filter.QualityTiers = []domain.NodeTier{domain.NodeTierT1}
		rt.view.Quality["nk_064"] = domain.NodeTierT1
		clock.now = clock.now.Add(16 * time.Minute)
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = schedulerObs(300, now, false, "")
			via[key] = 80
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		target := domain.NodeKey("nk_063")
		admitted := func() int {
			pool, err := a.Entries.Candidates(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			return len(pool.Items)
		}
		pre := -1
		s.beforeGetChain = func(key domain.NodeKey) {
			if key != target || pre != -1 {
				return
			}
			q := rt.view.Quality.Clone()
			q[target] = domain.NodeTierT1
			rt.view.Quality = q
			pre = admitted()
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pre != 1 {
			t.Fatalf("precondition specify T1 pool=%d want 1", pre)
		}
		if discoveryKeySetHas(res.Removed, target) || schedulerChainCount(t, st, target) != 1 {
			t.Fatalf("late specify tier promotion evicted %s: removed=%v chains=%d", target, res.Removed, schedulerChainCount(t, st, target))
		}
		if post := admitted(); post != 1 {
			t.Fatalf("post-tier specify pool=%d want 1", post)
		}
	})

	t.Run("country_changed", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		st.entries[0].Mode = domain.EntryModeSpecify
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		configureDiscoveryJPNodes(st, rt)
		for i := range st.configs {
			st.configs[i].Country = ""
		}
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		rt.view.Quality = domain.QualityIndex{}
		for k := range st.health {
			rt.view.Quality[k] = domain.NodeTierT2
		}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		st.entries[0].Filter.Countries = []string{"SG"}
		st.configs[64].ExitCountry = "SG"
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		clock.now = clock.now.Add(16 * time.Minute)
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = schedulerObs(300, now, false, "")
			via[key] = 80
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		target := domain.NodeKey("nk_063")
		admitted := func() int {
			pool, err := a.Entries.Candidates(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			return len(pool.Items)
		}
		pre := -1
		s.beforeGetChain = func(key domain.NodeKey) {
			if key != target || pre != -1 {
				return
			}
			st.configs[63].ExitCountry = "SG"
			rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
			pre = admitted()
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pre != 1 {
			t.Fatalf("precondition specify SG pool=%d want 1", pre)
		}
		if discoveryKeySetHas(res.Removed, target) || schedulerChainCount(t, st, target) != 1 {
			t.Fatalf("late specify country change evicted %s: removed=%v chains=%d", target, res.Removed, schedulerChainCount(t, st, target))
		}
		if post := admitted(); post != 1 {
			t.Fatalf("post-country specify pool=%d want 1", post)
		}
	})
}

// TestNodeAccessEmptyPoolRetryYieldsToBackground is the formal regression for
// the persistent-empty-pool counterexample. The JP port has only two JP
// exploration candidates and one releasable slot; after its first coverage
// round a repeated retry must yield to the untried SG background landing, then
// resume once no globally untried landing remains.
func TestNodeAccessEmptyPoolRetryYieldsToBackground(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 66, 66)
	st.entries = append(st.entries, domain.Entry{ID: 2, Name: "SG", Mode: domain.EntryModeSpecify, Enabled: true, Filter: domain.Filter{Countries: []string{"SG"}, MaxLatencyMS: int64Ptr(400)}})
	st.entries[1].Filter.MaxLatencyMS = int64Ptr(400)
	st.entries = append(st.entries, domain.Entry{ID: 4, Name: "pinned", Mode: domain.EntryModeSpecify, Enabled: true})
	for i := 0; i < 63; i++ {
		k := st.configs[i].Key
		st.configs[i].Country = "US"
		st.accounts[4] = append(st.accounts[4], domain.Account{ID: int64(i + 1), EntryID: 4, Enabled: true, Username: string(k), Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: k}})
	}
	appendDiscoverySystemPorts(st, 100)
	target := st.configs[65].Key
	st.configs[65].Country = "SG"
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	seen := map[domain.NodeKey]bool{}
	targetRound := 0
	retryAfterTarget := false
	for round := 1; round <= 8; round++ {
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for k, h := range st.health {
			h.CheckedAt = &now
			st.health[k] = h
			rt.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
			via[k] = 500
			if k == target {
				via[k] = 70
			}
			improved[k] = k == target
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		pool, err := a.Entries.Candidates(ctx, 2)
		if err != nil {
			t.Fatal(err)
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range res.Created {
			seen[k] = true
			if k == target && targetRound == 0 {
				targetRound = round
			}
		}
		if targetRound > 0 && round > targetRound && len(res.Created) > 0 {
			retryAfterTarget = true
		}
		if len(pool.Items) == 0 {
			t.Fatalf("round %d SG pool empty despite admitted direct landing", round)
		}
		if targetRound > 0 && round >= targetRound+1 {
			break
		}
		clock.now = now.Add(16 * time.Minute)
	}
	if targetRound == 0 || !seen[target] {
		t.Fatalf("untried SG background landing never allocated: seen=%v", seen)
	}
	if targetRound > 3 {
		t.Fatalf("SG background waited until round %d; expected the first retry to yield", targetRound)
	}
	if !retryAfterTarget {
		t.Fatal("empty-pool retry did not resume after the untried background was covered")
	}
}
