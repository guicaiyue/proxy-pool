package app

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func schedulerObs(ms int64, at time.Time, managed bool, pathKey string) domain.EffectivePathObservation {
	v := ms
	return domain.EffectivePathObservation{
		Known: true, Usable: true, Managed: managed, LatencyFresh: true,
		LatencyMS: &v, CheckedAt: &at, PathKey: pathKey,
	}
}

func schedulerTransitObs(ms int64, at time.Time, pathKey string) domain.EffectivePathObservation {
	ep := schedulerObs(ms, at, true, pathKey)
	ep.Transit = true
	return ep
}

func schedulerServiceEntry(cfg domain.NodeConfig, at time.Time, statuses map[string]domain.ReachabilityStatus) domain.ServiceIndexEntry {
	return domain.ServiceIndexEntry{
		CheckedAt: at, ExitIP: cfg.ExitIP, ExitCountry: cfg.ExitCountry, Fresh: true,
		Statuses: statuses,
	}
}

func schedulerSetService(rt *nodeAccessRoutingEngine, cfg domain.NodeConfig, at time.Time, statuses map[string]domain.ReachabilityStatus) {
	if rt.view.Services == nil {
		rt.view.Services = domain.ServiceIndex{}
	}
	rt.view.Services[cfg.Key] = schedulerServiceEntry(cfg, at, statuses)
}

func schedulerRefreshServices(rt *nodeAccessRoutingEngine, at time.Time) {
	for key, entry := range rt.view.Services {
		entry.CheckedAt = at
		rt.view.Services[key] = entry
	}
}

func schedulerChainForLanding(t *testing.T, st *memStore, landing domain.NodeKey) domain.Chain {
	t.Helper()
	chains, err := st.ListChains(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range chains {
		if c.Managed && c.Mode == domain.ChainModeNode && c.LandingNodeKey == landing {
			return c
		}
	}
	t.Fatalf("no managed chain for landing %s", landing)
	return domain.Chain{}
}

func schedulerChainCount(t *testing.T, st *memStore, landing domain.NodeKey) int {
	t.Helper()
	chains, err := st.ListChains(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, c := range chains {
		if c.Managed && c.Mode == domain.ChainModeNode && c.LandingNodeKey == landing {
			n++
		}
	}
	return n
}

func schedulerMarkOptimization(t *testing.T, st *memStore, rt *nodeAccessRoutingEngine, landing domain.NodeKey, directMS, effectiveMS int64, at time.Time) {
	t.Helper()
	chain := schedulerChainForLanding(t, st, landing)
	cands, err := st.ListChainCandidates(context.Background(), chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) == 0 {
		t.Fatalf("chain %d for %s has no candidates", chain.ID, landing)
	}
	rt.view.Direct[landing] = schedulerObs(directMS, at, false, "")
	rt.view.Effective[landing] = schedulerObs(effectiveMS, at, true, cands[0].PathKey)
}

// TestNodeAccessEmptyPoolsShareOneReleasableSlot pins the empty-port
// round-robin rule: with 63 hard-protected slots and only one releasable
// optimization slot, three empty ports with different needs each receive a
// grant within three successful allocations. A 10-second tick without capacity
// does not rotate progress, input order does not change the result, and a
// landing that serves two ports is created once.
func TestNodeAccessEmptyPoolsShareOneReleasableSlot(t *testing.T) {
	type roundResult struct {
		Created []domain.NodeKey
		Removed []domain.NodeKey
	}
	run := func(t *testing.T, reverse bool) []roundResult {
		t.Helper()
		ctx := context.Background()
		const pinned = 63
		st := newMemStore()
		rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
		a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
		a.NodeAccess.SetChainProber(func(context.Context, int64) (bool, error) { return true, nil })
		now := clock.now
		rt.view = RoutingView{
			Loaded: true, Health: domain.HealthIndex{}, Outbounds: map[domain.NodeKey]bool{},
			Effective: map[domain.NodeKey]domain.EffectivePathObservation{},
			Direct:    map[domain.NodeKey]domain.EffectivePathObservation{},
			Services:  domain.ServiceIndex{},
		}
		// nk_000..062 are pinned hard slots. nk_063 is the one releasable
		// optimization chain (KR/openai). nk_064..066 are the three empty-port
		// targets (JP/openai, US/claude, SG/gemini).
		country := func(i int) string {
			switch {
			case i < pinned:
				return "ZZ"
			case i == pinned:
				return "KR"
			case i == pinned+1:
				return "JP"
			case i == pinned+2:
				return "US"
			default:
				return "SG"
			}
		}
		for i := 0; i < pinned+4; i++ {
			key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
			c := country(i)
			cfg := domain.NodeConfig{
				Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example",
				Port: 443, Country: c, ExitCountry: c, ExitIP: fmt.Sprintf("10.0.0.%d", i+1), SourceIDs: []int64{1},
			}
			st.configs = append(st.configs, cfg)
			lat := int64(90)
			st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat, CheckedAt: &now}
			rt.view.Outbounds[key] = true
			rt.view.Health[key] = st.health[key]
			rt.view.Direct[key] = schedulerObs(90, now, false, "")
			if i < pinned+1 {
				rt.view.Effective[key] = schedulerObs(90, now, false, "")
			} else {
				// The three empty-port candidates have no ready effective path
				// yet; their direct fallback is safe and fresh.
				rt.view.Effective[key] = domain.EffectivePathObservation{}
			}
			switch i {
			case pinned:
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{
					"openai": domain.ReachabilityPass, "claude": domain.ReachabilityFail, "gemini": domain.ReachabilityFail,
				})
			case pinned + 1:
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{
					"openai": domain.ReachabilityPass, "claude": domain.ReachabilityFail, "gemini": domain.ReachabilityFail,
				})
			case pinned + 2:
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{
					"openai": domain.ReachabilityFail, "claude": domain.ReachabilityPass, "gemini": domain.ReachabilityFail,
				})
			case pinned + 3:
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{
					"openai": domain.ReachabilityFail, "claude": domain.ReachabilityFail, "gemini": domain.ReachabilityPass,
				})
			}
		}
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		entries := []domain.Entry{
			{ID: 100, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify},
			{ID: 1, Name: "kr", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"KR"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}},
			{ID: 2, Name: "jp", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}},
			{ID: 3, Name: "us", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"US"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"claude"}}},
			{ID: 4, Name: "sg", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"SG"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"gemini"}}},
		}
		accounts := make([]domain.Account, 0, pinned)
		for i := 0; i < pinned; i++ {
			accounts = append(accounts, domain.Account{
				ID: int64(i + 1), EntryID: 100, Username: fmt.Sprintf("u%d", i), Enabled: true,
				Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: domain.NodeKey(fmt.Sprintf("nk_%03d", i))},
			})
		}
		if reverse {
			for i, j := 0, len(st.configs)-1; i < j; i, j = i+1, j-1 {
				st.configs[i], st.configs[j] = st.configs[j], st.configs[i]
			}
			for i, j := 0, len(entries)-1; i < j; i, j = i+1, j-1 {
				entries[i], entries[j] = entries[j], entries[i]
			}
			for i, j := 0, len(accounts)-1; i < j; i, j = i+1, j-1 {
				accounts[i], accounts[j] = accounts[j], accounts[i]
			}
		}
		st.entries = entries
		st.accounts[100] = accounts
		// Seed the single releasable optimization chain for nk_063 and mark it
		// as out of its dwell so it is an eligible donor.
		donor := domain.NodeKey(fmt.Sprintf("nk_%03d", pinned))
		if _, err := st.CreateChainWithCandidates(ctx, nodeAccessManagedChain(donor), now, func(c domain.Chain) []domain.ChainCandidate {
			return buildNodeChainCandidates(c, st.configs, st.health)
		}); err != nil {
			t.Fatal(err)
		}
		schedulerMarkOptimization(t, st, rt, donor, 90, 70, now)
		a.NodeAccess.mu.Lock()
		a.NodeAccess.managedSince[donor] = now.Add(-2 * time.Hour)
		a.NodeAccess.mu.Unlock()

		out := make([]roundResult, 0, 3)
		do := func() roundResult {
			t.Helper()
			res, err := a.NodeAccess.Reconcile(ctx)
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if res.Managed != NodeAccessMaxLandings {
				t.Fatalf("managed=%d, want %d", res.Managed, NodeAccessMaxLandings)
			}
			return roundResult{Created: append([]domain.NodeKey(nil), res.Created...), Removed: append([]domain.NodeKey(nil), res.Removed...)}
		}
		out = append(out, do())
		if len(out[0].Created) != NodeAccessMaxLandings || !discoveryKeySetHas(out[0].Created, "nk_064") || discoveryKeySetHas(out[0].Created, "nk_063") {
			t.Fatalf("round 1 created=%v, want 63 pinned plus nk_064 (not nk_063)", out[0].Created)
		}
		if len(out[0].Removed) != 1 || out[0].Removed[0] != "nk_063" {
			t.Fatalf("round 1 removed=%v, want nk_063 released", out[0].Removed)
		}
		// A 10-second tick with no capacity must not advance the cursor or
		// rebuild anything.
		clock.now = clock.now.Add(10 * time.Second)
		tick := do()
		if len(tick.Created) != 0 || len(tick.Removed) != 0 {
			t.Fatalf("capacity-less 10s tick created=%v removed=%v, want no changes", tick.Created, tick.Removed)
		}
		if schedulerChainCount(t, st, "nk_064") != 1 || schedulerChainCount(t, st, "nk_063") != 0 {
			t.Fatalf("chains after tick: nk_064=%d nk_063=%d, want 1/0", schedulerChainCount(t, st, "nk_064"), schedulerChainCount(t, st, "nk_063"))
		}
		// Let the freshly created nk_064 batch leave its measurement dwell,
		// measure it into an optimization chain, and let the next empty port
		// take the one releasable slot.
		clock.now = clock.now.Add(16 * time.Minute)
		now = clock.now
		schedulerRefreshServices(rt, now)
		schedulerMarkOptimization(t, st, rt, "nk_064", 90, 70, now)
		rt.view.Effective[donor] = schedulerObs(90, now, false, "")
		out = append(out, do())
		if len(out[1].Created) != 1 || out[1].Created[0] != "nk_065" || len(out[1].Removed) != 1 || out[1].Removed[0] != "nk_064" {
			t.Fatalf("round 2 created=%v removed=%v, want nk_065 created and nk_064 released", out[1].Created, out[1].Removed)
		}
		clock.now = clock.now.Add(16 * time.Minute)
		now = clock.now
		schedulerRefreshServices(rt, now)
		schedulerMarkOptimization(t, st, rt, "nk_065", 90, 70, now)
		rt.view.Effective["nk_064"] = schedulerObs(90, now, false, "")
		out = append(out, do())
		if len(out[2].Created) != 1 || out[2].Created[0] != "nk_066" || len(out[2].Removed) != 1 || out[2].Removed[0] != "nk_065" {
			t.Fatalf("round 3 created=%v removed=%v, want nk_066 created and nk_065 released", out[2].Created, out[2].Removed)
		}
		// After measuring the third landing, all three empty ports have a
		// formally admitted candidate.
		schedulerMarkOptimization(t, st, rt, "nk_066", 90, 70, now)
		for _, id := range []int64{2, 3, 4} {
			pool, err := a.Entries.Candidates(ctx, id)
			if err != nil {
				t.Fatalf("Candidates(%d): %v", id, err)
			}
			if len(pool.Items) != 1 {
				t.Fatalf("port %d candidates=%d, want 1: %+v", id, len(pool.Items), pool.Items)
			}
		}
		return out
	}
	forward := run(t, false)
	reversed := run(t, true)
	for i := range forward {
		if fmt.Sprint(forward[i]) != fmt.Sprint(reversed[i]) {
			t.Fatalf("round %d differs by input order: forward=%+v reversed=%+v", i+1, forward[i], reversed[i])
		}
	}

	t.Run("shared landing", func(t *testing.T) {
		ctx := context.Background()
		const pinned = 63
		st := newMemStore()
		rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
		a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
		a.NodeAccess.SetChainProber(func(context.Context, int64) (bool, error) { return true, nil })
		now := clock.now
		rt.view = RoutingView{
			Loaded: true, Health: domain.HealthIndex{}, Outbounds: map[domain.NodeKey]bool{},
			Effective: map[domain.NodeKey]domain.EffectivePathObservation{},
			Direct:    map[domain.NodeKey]domain.EffectivePathObservation{},
			Services:  domain.ServiceIndex{},
		}
		for i := 0; i < pinned+2; i++ {
			key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
			c := "ZZ"
			switch i {
			case pinned:
				c = "KR"
			case pinned + 1:
				c = "JP"
			}
			cfg := domain.NodeConfig{Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: c, ExitCountry: c, ExitIP: fmt.Sprintf("10.1.0.%d", i+1), SourceIDs: []int64{1}}
			st.configs = append(st.configs, cfg)
			lat := int64(90)
			st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat, CheckedAt: &now}
			rt.view.Outbounds[key] = true
			rt.view.Health[key] = st.health[key]
			rt.view.Direct[key] = schedulerObs(90, now, false, "")
			if i == pinned+1 {
				rt.view.Effective[key] = domain.EffectivePathObservation{}
			} else {
				rt.view.Effective[key] = schedulerObs(90, now, false, "")
			}
			if i >= pinned {
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass})
			}
		}
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		st.entries = []domain.Entry{
			{ID: 100, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify},
			{ID: 1, Name: "kr", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"KR"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}},
			{ID: 2, Name: "jp-a", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}},
			{ID: 3, Name: "jp-b", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}},
		}
		for i := 0; i < pinned; i++ {
			st.accounts[100] = append(st.accounts[100], domain.Account{ID: int64(i + 1), EntryID: 100, Username: fmt.Sprintf("u%d", i), Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: domain.NodeKey(fmt.Sprintf("nk_%03d", i))}})
		}
		donor := domain.NodeKey(fmt.Sprintf("nk_%03d", pinned))
		if _, err := st.CreateChainWithCandidates(ctx, nodeAccessManagedChain(donor), now, func(c domain.Chain) []domain.ChainCandidate {
			return buildNodeChainCandidates(c, st.configs, st.health)
		}); err != nil {
			t.Fatal(err)
		}
		schedulerMarkOptimization(t, st, rt, donor, 90, 70, now)
		a.NodeAccess.mu.Lock()
		a.NodeAccess.managedSince[donor] = now.Add(-2 * time.Hour)
		a.NodeAccess.mu.Unlock()
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != NodeAccessMaxLandings || !discoveryKeySetHas(res.Created, "nk_064") || len(res.Removed) != 1 || res.Removed[0] != "nk_063" {
			t.Fatalf("shared landing reconcile created=%v removed=%v, want 63 pinned plus nk_064 and nk_063 released", res.Created, res.Removed)
		}
		if got := schedulerChainCount(t, st, "nk_064"); got != 1 {
			t.Fatalf("chains for shared landing nk_064 = %d, want 1", got)
		}
		now = clock.now
		schedulerMarkOptimization(t, st, rt, "nk_064", 90, 70, now)
		for _, id := range []int64{2, 3} {
			pool, err := a.Entries.Candidates(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if len(pool.Items) != 1 || pool.Items[0].NodeKey != "nk_064" {
				t.Fatalf("port %d pool = %+v, want shared landing nk_064", id, pool.Items)
			}
		}
	})
}

// TestNodeAccessServiceEvidenceIsolationAndExitChange pins that service
// evidence is per service and per exit: OpenAI pass plus Claude fail never
// cross-admits, changing the required service re-evaluates the same evidence,
// and changing the exit IP invalidates the old record until new evidence is
// published for the new exit.
func TestNodeAccessServiceEvidenceIsolationAndExitChange(t *testing.T) {
	ctx := context.Background()
	st := newMemStore()
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
	now := clock.now
	cfg := domain.NodeConfig{Key: "nk_0", Name: "nk_0", Protocol: "vless", Server: "nk_0.example", Port: 443, Country: "JP", ExitCountry: "JP", ExitIP: "1.1.1.1", SourceIDs: []int64{1}}
	st.configs = []domain.NodeConfig{cfg}
	lat := int64(90)
	st.health["nk_0"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat, CheckedAt: &now}
	rt.view = RoutingView{
		Loaded: true, Health: st.health, Outbounds: map[domain.NodeKey]bool{"nk_0": true},
		Nodes:     nodeRoutesFromConfigs(st.configs),
		Effective: map[domain.NodeKey]domain.EffectivePathObservation{"nk_0": schedulerObs(90, now, false, "")},
		Direct:    map[domain.NodeKey]domain.EffectivePathObservation{"nk_0": schedulerObs(90, now, false, "")},
	}
	st.entries = []domain.Entry{
		{ID: 1, Name: "openai", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}},
		{ID: 2, Name: "claude", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"claude"}}},
	}
	schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{
		"openai": domain.ReachabilityPass, "claude": domain.ReachabilityFail,
	})
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	pool := func(id int64) []domain.NodeKey {
		t.Helper()
		p, err := a.Entries.Candidates(ctx, id)
		if err != nil {
			t.Fatalf("Candidates(%d): %v", id, err)
		}
		out := make([]domain.NodeKey, 0, len(p.Items))
		for _, row := range p.Items {
			out = append(out, row.NodeKey)
		}
		return out
	}
	if got := pool(1); len(got) != 1 || got[0] != "nk_0" {
		t.Fatalf("openai pool=%v, want [nk_0]", got)
	}
	if got := pool(2); len(got) != 0 {
		t.Fatalf("claude pool=%v, want empty (Claude failed; OpenAI pass must not leak)", got)
	}
	// Changing the required service from claude to openai admits the landing;
	// the old claude failure does not poison the OpenAI evidence.
	st.entries[1].Filter.RequiredServices = []string{"openai"}
	if got := pool(2); len(got) != 1 || got[0] != "nk_0" {
		t.Fatalf("claude port after requirement change to openai pool=%v, want [nk_0]", got)
	}
	// Changing it back to claude still sees the failure.
	st.entries[1].Filter.RequiredServices = []string{"claude"}
	if got := pool(2); len(got) != 0 {
		t.Fatalf("claude pool after restoring requirement=%v, want empty", got)
	}
	// Exit IP change invalidates both ports until new evidence is published.
	st.configs[0].ExitIP = "2.2.2.2"
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	if got := pool(1); len(got) != 0 {
		t.Fatalf("openai pool after exit IP change=%v, want empty (old exit evidence must not be reused)", got)
	}
	if got := pool(2); len(got) != 0 {
		t.Fatalf("claude pool after exit IP change=%v, want empty", got)
	}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if got := pool(1); len(got) != 0 {
		t.Fatalf("openai pool after reconcile with stale exit evidence=%v, want empty", got)
	}
	schedulerSetService(rt, st.configs[0], now, map[string]domain.ReachabilityStatus{
		"openai": domain.ReachabilityPass, "claude": domain.ReachabilityFail,
	})
	if got := pool(1); len(got) != 1 || got[0] != "nk_0" {
		t.Fatalf("openai pool with fresh new-exit evidence=%v, want [nk_0]", got)
	}
	if got := pool(2); len(got) != 0 {
		t.Fatalf("claude pool with fresh new-exit evidence=%v, want empty", got)
	}
}

// TestNodeAccessPendingChallengeWindowAndUnknownAdmission covers a full batch
// of paths that keep returning Challenge. A fresh PASS landing and a brand-new
// unknown landing both get a limited chance after the first normal retest
// window expires; a new Challenge record does not extend that window. The
// unknown landing is admitted only after its path is measured and a fresh
// service PASS is actually published.
func TestNodeAccessPendingChallengeWindowAndUnknownAdmission(t *testing.T) {
	ctx := context.Background()
	prepare := func(t *testing.T) (*memStore, *nodeAccessRoutingEngine, *App, *fixedClock) {
		t.Helper()
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		st.entries[0].Filter.RequiredServices = []string{"anthropic"}
		configureDiscoveryJPNodes(st, rt)
		rt.view.Services = domain.ServiceIndex{}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != NodeAccessMaxLandings {
			t.Fatalf("seed created=%d, want %d", len(res.Created), NodeAccessMaxLandings)
		}
		return st, rt, a, clock
	}
	refreshRound := func(t *testing.T, st *memStore, rt *nodeAccessRoutingEngine, clock *fixedClock, targetPass bool, targetPresent bool) {
		t.Helper()
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			via[key] = 80
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		rt.view.Effective["nk_064"] = schedulerObs(300, now, false, "")
		for _, cfg := range st.configs {
			if cfg.Key == "nk_064" {
				if targetPresent {
					status := domain.ReachabilityUnknown
					if targetPass {
						status = domain.ReachabilityPass
					}
					schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"anthropic": status})
				} else {
					delete(rt.view.Services, cfg.Key)
				}
				continue
			}
			schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityChallenge})
		}
	}
	poolKeys := func(t *testing.T, a *App) []domain.NodeKey {
		t.Helper()
		pool, err := a.Entries.Candidates(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		out := make([]domain.NodeKey, 0, len(pool.Items))
		for _, row := range pool.Items {
			out = append(out, row.NodeKey)
		}
		return out
	}

	t.Run("fresh pass", func(t *testing.T) {
		st, rt, a, clock := prepare(t)
		// Let the first batch leave its measurement dwell; the pending window
		// still starts when the Challenge evidence is first observed.
		clock.now = clock.now.Add(16 * time.Minute)
		refreshRound(t, st, rt, clock, true, true)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 0 {
			t.Fatalf("round 2 created=%v, want none while the first retest window is active", res.Created)
		}
		if len(res.Removed) != 0 {
			t.Fatalf("round 2 removed=%v, want none", res.Removed)
		}
		// A new Challenge record with a newer CheckedAt but the same exit must
		// not extend the pending window.
		clock.now = clock.now.Add(61 * time.Second)
		refreshRound(t, st, rt, clock, true, true)
		res, err = a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 1 || res.Created[0] != "nk_064" {
			t.Fatalf("round 3 created=%v, want exactly nk_064 after the first window expires", res.Created)
		}
		if len(res.Removed) != 1 || res.Removed[0] != "nk_000" {
			t.Fatalf("round 3 removed=%v, want oldest pending nk_000 released", res.Removed)
		}
		// The fresh PASS landing is admitted only after its path is measured
		// inside the latency limit.
		if got := poolKeys(t, a); len(got) != 0 {
			t.Fatalf("pool before path measurement=%v, want empty", got)
		}
		clock.now = clock.now.Add(30 * time.Second)
		refreshRound(t, st, rt, clock, true, true)
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key := range st.health {
			via[key] = 80
			improved[key] = true
		}
		via["nk_064"] = 70
		improved["nk_064"] = true
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		rt.view.Effective["nk_064"] = schedulerObs(70, now, true, schedulerFirstCandidatePath(t, st, "nk_064"))
		res, err = a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 0 || len(res.Removed) != 0 {
			t.Fatalf("round 4 created=%v removed=%v, want stable retained set", res.Created, res.Removed)
		}
		got := poolKeys(t, a)
		if len(got) != 1 || got[0] != "nk_064" {
			t.Fatalf("pool after path measurement=%v, want [nk_064]", got)
		}
	})

	t.Run("brand new unknown", func(t *testing.T) {
		st, rt, a, clock := prepare(t)
		clock.now = clock.now.Add(16 * time.Minute)
		refreshRound(t, st, rt, clock, false, false)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 0 || len(res.Removed) != 0 {
			t.Fatalf("round 2 created=%v removed=%v, want none while the window is active", res.Created, res.Removed)
		}
		clock.now = clock.now.Add(61 * time.Second)
		refreshRound(t, st, rt, clock, false, false)
		res, err = a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 1 || res.Created[0] != "nk_064" {
			t.Fatalf("round 3 created=%v, want exactly the unknown landing nk_064", res.Created)
		}
		// Path is now measured inside the limit, but service evidence is still
		// unknown: the landing must not be admitted.
		clock.now = clock.now.Add(30 * time.Second)
		refreshRound(t, st, rt, clock, false, false)
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key := range st.health {
			via[key] = 80
			improved[key] = true
		}
		via["nk_064"] = 70
		improved["nk_064"] = true
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		rt.view.Effective["nk_064"] = schedulerObs(70, now, true, schedulerFirstCandidatePath(t, st, "nk_064"))
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if got := poolKeys(t, a); len(got) != 0 {
			t.Fatalf("unknown landing pool with path ready but no service PASS=%v, want empty", got)
		}
		if schedulerChainCount(t, st, "nk_064") != 1 {
			t.Fatalf("unknown landing chain count=%d, want 1 retained while pending", schedulerChainCount(t, st, "nk_064"))
		}
		// Publishing a fresh PASS for the same exit admits it.
		clock.now = clock.now.Add(1 * time.Second)
		refreshRound(t, st, rt, clock, true, true)
		now = clock.now
		rt.view.Effective["nk_064"] = schedulerObs(70, now, true, schedulerFirstCandidatePath(t, st, "nk_064"))
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if got := poolKeys(t, a); len(got) != 1 || got[0] != "nk_064" {
			t.Fatalf("pool after fresh service PASS=%v, want [nk_064]", got)
		}
	})
}

func schedulerFirstCandidatePath(t *testing.T, st *memStore, landing domain.NodeKey) string {
	t.Helper()
	chain := schedulerChainForLanding(t, st, landing)
	cands, err := st.ListChainCandidates(context.Background(), chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) == 0 {
		t.Fatalf("chain %d for %s has no candidates", chain.ID, landing)
	}
	return cands[0].PathKey
}

// TestNodeAccessHardProtectedCapRecoversSlot covers a cap filled entirely by
// genuinely protected pinned bindings: a further pinned demand waits with an
// explicit capacity reason and no protected chain is wrongly deleted. Removing
// one protected demand frees a slot that is automatically granted to the
// waiting pinned landing on the next pass.
func TestNodeAccessHardProtectedCapRecoversSlot(t *testing.T) {
	ctx := context.Background()
	const total = 66
	st := newMemStore()
	for i := 0; i < total; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		st.configs = append(st.configs, domain.NodeConfig{Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: "ZZ", SourceIDs: []int64{1}})
		lat := int64(90)
		st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
	}
	engine := &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}
	a, _ := newNodeProbeApp(t, st, newNodeFakeProber(), engine)
	st.entries = []domain.Entry{{ID: 1, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify}}
	addPinned := func(n int) {
		st.accounts[1] = nil
		for i := 0; i < n; i++ {
			st.accounts[1] = append(st.accounts[1], domain.Account{
				ID: int64(i + 1), EntryID: 1, Username: fmt.Sprintf("u%d", i), Enabled: true,
				Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: domain.NodeKey(fmt.Sprintf("nk_%03d", i))},
			})
		}
	}
	// nk_064 is also pinned while the cap is full.
	addPinned(NodeAccessMaxLandings)
	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Created) != NodeAccessMaxLandings || first.Managed != NodeAccessMaxLandings {
		t.Fatalf("seed created=%d managed=%d, want cap", len(first.Created), first.Managed)
	}
	// Add a 65th pinned demand.
	addPinned(NodeAccessMaxLandings + 1)
	before, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if second.Managed != NodeAccessMaxLandings || len(second.Removed) != 0 || len(second.Created) != 0 {
		t.Fatalf("over-cap pinned reconcile created=%v removed=%v managed=%d, want no changes at cap", second.Created, second.Removed, second.Managed)
	}
	if !discoveryKeySetHas(second.Capped, "nk_064") || !discoveryKeySetHas(second.Capped, "nk_065") {
		t.Fatalf("capped=%v, want nk_064 and nk_065 waiting", second.Capped)
	}
	after, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != len(after) {
		t.Fatalf("protected chains changed count %d -> %d", len(before), len(after))
	}
	for _, c := range before {
		if !c.Managed {
			continue
		}
		found := false
		for _, c2 := range after {
			if c2.ID == c.ID && c2.LandingNodeKey == c.LandingNodeKey {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("protected chain %d (%s) was wrongly deleted", c.ID, c.LandingNodeKey)
		}
	}
	// Drop one protected demand (nk_063); the waiting pinned nk_064 takes the
	// freed slot automatically on the next pass.
	kept := make([]domain.Account, 0, len(st.accounts[1]))
	for _, acc := range st.accounts[1] {
		if acc.Target != nil && acc.Target.NodeKey == "nk_063" {
			continue
		}
		kept = append(kept, acc)
	}
	st.accounts[1] = kept
	third, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(third.Created) != 1 || third.Created[0] != "nk_064" {
		t.Fatalf("after releasing a protected slot created=%v, want nk_064", third.Created)
	}
	if len(third.Removed) != 1 || third.Removed[0] != "nk_063" {
		t.Fatalf("after releasing a protected slot removed=%v, want nk_063", third.Removed)
	}
	if third.Managed != NodeAccessMaxLandings {
		t.Fatalf("managed after recovery=%d, want cap", third.Managed)
	}
}

// TestNodeAccessConcurrentManualMeasureKeepsInflight protects concurrent
// manual measurement: two requests for the same landing share one chain, a
// second in-flight target is not evicted by a background pass, and canceling
// one request does not delete the chain or disturb the other in-flight probe.
func TestNodeAccessConcurrentManualMeasureKeepsInflight(t *testing.T) {
	ctx := context.Background()
	st, rt, a, _ := mixedPriorityDiscoveryFixture(t, 66, 66)
	_ = rt
	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Created) != NodeAccessMaxLandings {
		t.Fatalf("seed created=%d, want %d", len(first.Created), NodeAccessMaxLandings)
	}
	var mu sync.Mutex
	calls := 0
	started := make(chan struct{})
	twoStarted := make(chan struct{})
	release := make(chan struct{})
	var twoOnce sync.Once
	a.NodeAccess.SetChainProber(func(ctx context.Context, _ int64) (bool, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		switch n {
		case 1:
			close(started)
		case 2:
			twoOnce.Do(func() { close(twoStarted) })
		}
		if n <= 2 {
			<-release
			return true, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return true, nil
	})
	type measureResult struct {
		res NodeAccessMeasureResult
		err error
	}
	runMeasure := func(ctx context.Context, key domain.NodeKey) <-chan measureResult {
		ch := make(chan measureResult, 1)
		go func() {
			res, err := a.NodeAccess.MeasureNow(ctx, key)
			ch <- measureResult{res: res, err: err}
		}()
		return ch
	}
	chA := runMeasure(ctx, "nk_064")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first manual measure did not reach the prober")
	}
	chC := runMeasure(ctx, "nk_065")
	select {
	case <-twoStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("second in-flight target did not reach the prober")
	}
	// Background pass while both targets are in-flight must keep both.
	bg, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if discoveryKeySetHas(bg.Removed, "nk_064") || discoveryKeySetHas(bg.Removed, "nk_065") {
		t.Fatalf("background pass removed in-flight targets: %v", bg.Removed)
	}
	if schedulerChainCount(t, st, "nk_064") != 1 || schedulerChainCount(t, st, "nk_065") != 1 {
		t.Fatalf("in-flight chains: nk_064=%d nk_065=%d, want 1/1", schedulerChainCount(t, st, "nk_064"), schedulerChainCount(t, st, "nk_065"))
	}
	if bg.Managed != NodeAccessMaxLandings {
		t.Fatalf("managed=%d during concurrent manual measure, want cap", bg.Managed)
	}
	// A second request for the same landing with a canceled context joins the
	// in-flight state, does not delete the chain, and finishes without error.
	ctxB, cancelB := context.WithCancel(ctx)
	cancelB()
	chB := runMeasure(ctxB, "nk_064")
	select {
	case got := <-chB:
		if got.err != nil {
			t.Fatalf("canceled concurrent MeasureNow error: %v", got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled concurrent MeasureNow did not finish")
	}
	if schedulerChainCount(t, st, "nk_064") != 1 {
		t.Fatalf("chain for nk_064 after canceled concurrent request=%d, want 1", schedulerChainCount(t, st, "nk_064"))
	}
	close(release)
	gotA := <-chA
	gotC := <-chC
	if gotA.err != nil || gotC.err != nil {
		t.Fatalf("in-flight manual measure errors: nk_064=%v nk_065=%v", gotA.err, gotC.err)
	}
	if !gotA.res.Managed || !gotA.res.Probed || !gotC.res.Managed || !gotC.res.Probed {
		t.Fatalf("manual results: nk_064=%+v nk_065=%+v, want managed+probed", gotA.res, gotC.res)
	}
	// Each of the three MeasureNow calls (A, C, canceled B) invoked the chain
	// prober exactly once; no hidden retry or background re-probe is counted
	// as part of a manual request.
	mu.Lock()
	totalCalls := calls
	mu.Unlock()
	if totalCalls != 3 {
		t.Fatalf("prober calls=%d, want 3 (one per MeasureNow)", totalCalls)
	}
	if schedulerChainCount(t, st, "nk_064") != 1 || schedulerChainCount(t, st, "nk_065") != 1 {
		t.Fatalf("final chains: nk_064=%d nk_065=%d, want 1/1", schedulerChainCount(t, st, "nk_064"), schedulerChainCount(t, st, "nk_065"))
	}
}

type schedulerDeleteFaultStore struct {
	*memStore
	mu          sync.Mutex
	failLanding domain.NodeKey
	fail        bool
}

func (s *schedulerDeleteFaultStore) DeleteChain(ctx context.Context, id int64, expectRevision string) error {
	s.mu.Lock()
	fail, landing := s.fail, s.failLanding
	s.mu.Unlock()
	if fail {
		c, err := s.GetChain(ctx, id)
		if err == nil && c.LandingNodeKey == landing {
			return &domain.PreconditionError{Revision: "stale"}
		}
	}
	return s.memStore.DeleteChain(ctx, id, expectRevision)
}

func (s *schedulerDeleteFaultStore) setFail(fail bool) {
	s.mu.Lock()
	s.fail = fail
	s.mu.Unlock()
}

type schedulerCreateConflictStore struct {
	*memStore
	mu      sync.Mutex
	landing domain.NodeKey
	fired   bool
}

func (s *schedulerCreateConflictStore) CreateChainWithCandidates(ctx context.Context, chain domain.Chain, now time.Time, build func(domain.Chain) []domain.ChainCandidate) (domain.Chain, error) {
	s.mu.Lock()
	conflict := !s.fired && chain.LandingNodeKey == s.landing
	if conflict {
		s.fired = true
	}
	s.mu.Unlock()
	out, err := s.memStore.CreateChainWithCandidates(ctx, chain, now, build)
	if err != nil {
		return out, err
	}
	if conflict {
		return domain.Chain{}, domain.ErrConflict
	}
	return out, nil
}

// TestNodeAccessDeleteFailureAndCreateConflictNoDrift covers two execution
// faults after planning: a failed delete keeps its row and blocks the planned
// create without exceeding the cap, then recovers; a create conflict adopts
// the concurrently created managed chain without creating a duplicate or
// drifting capacity.
func TestNodeAccessDeleteFailureAndCreateConflictNoDrift(t *testing.T) {
	ctx := context.Background()
	t.Run("delete failure", func(t *testing.T) {
		st := newMemStore()
		for i := 0; i < 66; i++ {
			key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
			st.configs = append(st.configs, domain.NodeConfig{Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: "ZZ", SourceIDs: []int64{1}})
			lat := int64(90)
			st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
		}
		store := &schedulerDeleteFaultStore{memStore: st}
		clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
		a, err := New(Deps{Clock: clock, Store: store, Prober: newNodeFakeProber(), Engine: &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}})
		if err != nil {
			t.Fatal(err)
		}
		pauseNodeAccessWake(a)
		st.entries = []domain.Entry{{ID: 1, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify}}
		seed, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(seed.Created) != NodeAccessMaxLandings {
			t.Fatalf("seed created=%d, want %d", len(seed.Created), NodeAccessMaxLandings)
		}
		st.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_064"}}}
		store.mu.Lock()
		store.failLanding = "nk_063"
		store.fail = true
		store.mu.Unlock()
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatalf("reconcile with delete failure: %v", err)
		}
		if res.Managed != NodeAccessMaxLandings {
			t.Fatalf("managed after delete failure=%d, want cap", res.Managed)
		}
		if len(res.Created) != 0 || len(res.Removed) != 0 {
			t.Fatalf("delete failure created=%v removed=%v, want neither", res.Created, res.Removed)
		}
		if schedulerChainCount(t, st, "nk_063") != 1 || schedulerChainCount(t, st, "nk_064") != 0 {
			t.Fatalf("chains after delete failure: nk_063=%d nk_064=%d, want 1/0", schedulerChainCount(t, st, "nk_063"), schedulerChainCount(t, st, "nk_064"))
		}
		store.setFail(false)
		res, err = a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 1 || res.Created[0] != "nk_064" || len(res.Removed) != 1 || res.Removed[0] != "nk_063" {
			t.Fatalf("recovery created=%v removed=%v, want nk_064/nk_063", res.Created, res.Removed)
		}
		if res.Managed != NodeAccessMaxLandings {
			t.Fatalf("managed after recovery=%d, want cap", res.Managed)
		}
	})

	t.Run("create conflict", func(t *testing.T) {
		st := newMemStore()
		for i := 0; i < 66; i++ {
			key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
			st.configs = append(st.configs, domain.NodeConfig{Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: "ZZ", SourceIDs: []int64{1}})
			lat := int64(90)
			st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
		}
		store := &schedulerCreateConflictStore{memStore: st, landing: "nk_064"}
		clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
		a, err := New(Deps{Clock: clock, Store: store, Prober: newNodeFakeProber(), Engine: &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}})
		if err != nil {
			t.Fatal(err)
		}
		pauseNodeAccessWake(a)
		st.entries = []domain.Entry{{ID: 1, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify}}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		st.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_064"}}}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatalf("reconcile with create conflict: %v", err)
		}
		if res.Managed != NodeAccessMaxLandings {
			t.Fatalf("managed after create conflict=%d, want cap", res.Managed)
		}
		if len(res.Created) != 0 {
			t.Fatalf("created=%v on conflict, want empty (adopted row is not reported as created)", res.Created)
		}
		if len(res.Failed) != 0 {
			t.Fatalf("failed=%v on adopted conflict row, want empty", res.Failed)
		}
		if len(res.Removed) != 1 || res.Removed[0] != "nk_063" {
			t.Fatalf("removed=%v on conflict, want nk_063", res.Removed)
		}
		if schedulerChainCount(t, st, "nk_064") != 1 {
			t.Fatalf("chains for nk_064 after conflict=%d, want 1", schedulerChainCount(t, st, "nk_064"))
		}
		again, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if again.Managed != NodeAccessMaxLandings || len(again.Created) != 0 || len(again.Removed) != 0 {
			t.Fatalf("pass after conflict created=%v removed=%v managed=%d, want stable cap", again.Created, again.Removed, again.Managed)
		}
		if schedulerChainCount(t, st, "nk_064") != 1 {
			t.Fatalf("chains for nk_064 after stable pass=%d, want 1", schedulerChainCount(t, st, "nk_064"))
		}
	})
}

// TestNodeAccessTransitAdmissionAndRevocation covers direct 300 ms, transit
// 70 ms, port limit 100 ms: admission requires the actual effective path to be
// dialable and all other conditions to pass. Revoking the transit, expiring
// the sample or losing the engine outbound removes admission; the stale 70 ms
// value is never reused.
func TestNodeAccessTransitAdmissionAndRevocation(t *testing.T) {
	ctx := context.Background()
	st := newMemStore()
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
	now := clock.now
	cfg := domain.NodeConfig{Key: "nk_0", Name: "nk_0", Protocol: "vless", Server: "nk_0.example", Port: 443, Country: "JP", ExitCountry: "JP", ExitIP: "1.1.1.1", SourceIDs: []int64{1}}
	relay := domain.NodeConfig{Key: "nk_1", Name: "nk_1", Protocol: "vless", Server: "nk_1.example", Port: 443, Country: "ZZ", ExitCountry: "ZZ", ExitIP: "1.1.1.2", SourceIDs: []int64{1}}
	st.configs = []domain.NodeConfig{cfg, relay}
	lat := int64(300)
	lat1 := int64(90)
	st.health["nk_0"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat, CheckedAt: &now}
	st.health["nk_1"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat1, CheckedAt: &now}
	rt.view = RoutingView{
		Loaded: true, Health: st.health, Outbounds: map[domain.NodeKey]bool{"nk_0": true, "nk_1": true},
		Nodes: nodeRoutesFromConfigs(st.configs),
		Effective: map[domain.NodeKey]domain.EffectivePathObservation{
			"nk_0": schedulerObs(300, now, false, ""),
			"nk_1": schedulerObs(90, now, false, ""),
		},
		Direct: map[domain.NodeKey]domain.EffectivePathObservation{
			"nk_0": schedulerObs(300, now, false, ""),
			"nk_1": schedulerObs(90, now, false, ""),
		},
	}
	st.entries = []domain.Entry{{ID: 1, Name: "jp", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}}}
	schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass})
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	pool := func() []EntryCandidateRow {
		t.Helper()
		p, err := a.Entries.Candidates(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		return p.Items
	}
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool with direct 300 > 100 = %+v, want empty", got)
	}
	chain := schedulerChainForLanding(t, st, "nk_0")
	cands, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	var transitPath string
	for _, c := range cands {
		if len(c.Hops) > 1 {
			transitPath = c.PathKey
			break
		}
	}
	if transitPath == "" {
		t.Fatalf("chain candidates have no transit path: %+v", cands)
	}
	v70 := int64(70)
	if err := st.SetChainCandidateHealth(ctx, chain.ID, transitPath, domain.ChainCandidateHealth{State: domain.HealthHealthy, LatencyMS: &v70, SuccessCount: 2, SampleCount: 2, CheckedAt: &now}); err != nil {
		t.Fatal(err)
	}
	rt.view.Effective["nk_0"] = schedulerTransitObs(70, now, transitPath)
	if got := pool(); len(got) != 1 || got[0].LatencyMS == nil || *got[0].LatencyMS != 70 || got[0].PathType != "transit" {
		t.Fatalf("pool with fresh transit 70 = %+v, want transit candidate at 70ms", got)
	}
	// Revoke the transit: the effective path falls back to direct 300, which
	// is over the limit; the old 70 ms must not be reused.
	rt.view.Effective["nk_0"] = schedulerObs(300, now, false, "")
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool after transit revocation = %+v, want empty", got)
	}
	// Sample expiry: even a managed 70 ms observation with stale freshness is
	// not admitted.
	stale := schedulerTransitObs(70, now, transitPath)
	stale.LatencyFresh = false
	rt.view.Effective["nk_0"] = stale
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool with expired transit sample = %+v, want empty", got)
	}
	// A service failure blocks admission even with a fresh 70 ms path.
	rt.view.Effective["nk_0"] = schedulerTransitObs(70, now, transitPath)
	schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityFail})
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool with failed service = %+v, want empty", got)
	}
	schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass})
	if got := pool(); len(got) != 1 {
		t.Fatalf("pool after service pass = %+v, want 1", got)
	}
	// Losing the active engine outbound (generation without the node) also
	// removes admission until the outbound is present again.
	rt.view.Outbounds = map[domain.NodeKey]bool{}
	delete(rt.view.Effective, "nk_0")
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool without engine outbound/effective path = %+v, want empty", got)
	}
	rt.view.Outbounds = map[domain.NodeKey]bool{"nk_0": true, "nk_1": true}
	rt.view.Effective["nk_0"] = schedulerTransitObs(70, now, transitPath)
	if got := pool(); len(got) != 1 {
		t.Fatalf("pool after engine outbound restored = %+v, want 1", got)
	}
}

// TestNodeAccessExplicitNodeChainNotManagedOrMutated pins the boundary
// between user-owned explicit node chains and managed discovery chains: an
// explicit chain on the same landing must neither satisfy the managed slot nor
// be deleted, refreshed, or counted as a managed chain.
func TestNodeAccessExplicitNodeChainNotManagedOrMutated(t *testing.T) {
	ctx := context.Background()
	st := newMemStore()
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
	now := clock.now
	rt.view = RoutingView{
		Loaded: true, Health: domain.HealthIndex{}, Outbounds: map[domain.NodeKey]bool{},
		Effective: map[domain.NodeKey]domain.EffectivePathObservation{},
		Direct:    map[domain.NodeKey]domain.EffectivePathObservation{},
		Services:  domain.ServiceIndex{},
	}
	for i, key := range []domain.NodeKey{"nk_064", "nk_065"} {
		cfg := domain.NodeConfig{
			Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example",
			Port: 443, Country: "JP", ExitCountry: "JP", ExitIP: fmt.Sprintf("10.0.0.%d", i+1), SourceIDs: []int64{1},
		}
		st.configs = append(st.configs, cfg)
		lat := int64(90)
		st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat, CheckedAt: &now}
		rt.view.Outbounds[key] = true
		rt.view.Health[key] = st.health[key]
		rt.view.Direct[key] = schedulerObs(90, now, false, "")
		rt.view.Effective[key] = schedulerObs(90, now, false, "")
		schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass})
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	explicit, err := st.CreateChain(ctx, domain.Chain{
		Name: "explicit-node", Mode: domain.ChainModeNode, Enabled: true,
		LandingNodeKey: "nk_064", MinHops: 4, MaxHops: 4, CandidateLimit: 14,
	})
	if err != nil {
		t.Fatal(err)
	}
	st.entries = []domain.Entry{
		{ID: 100, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify},
		{ID: 1, Name: "jp", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}},
		{ID: 200, Name: "explicit-port", Port: 20000, Enabled: true, Mode: domain.EntryModeChain, ChainID: &explicit.ID, ListenHost: "127.0.0.1", Listener: domain.ListenerStatus{State: domain.ListenerStopped}},
	}
	st.accounts[100] = []domain.Account{
		{ID: 1, EntryID: 100, Username: "u", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_064"}},
	}
	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !discoveryKeySetHas(res.Created, "nk_064") {
		t.Fatalf("created=%v, want a managed chain for nk_064 alongside the explicit chain", res.Created)
	}
	if len(res.Removed) != 0 {
		t.Fatalf("removed=%v, want the explicit chain untouched", res.Removed)
	}
	if got := schedulerChainCount(t, st, "nk_064"); got != 1 {
		t.Fatalf("managed chains for nk_064=%d, want 1", got)
	}
	if got := schedulerChainCount(t, st, "nk_065"); got != 1 {
		t.Fatalf("managed chains for nk_065=%d, want 1", got)
	}
	if res.Managed != 2 {
		t.Fatalf("managed=%d, want 2 (explicit chain excluded)", res.Managed)
	}
	gotExplicit, err := st.GetChain(ctx, explicit.ID)
	if err != nil {
		t.Fatalf("explicit chain missing: %v", err)
	}
	if gotExplicit.Revision != explicit.Revision || gotExplicit.Name != explicit.Name || !gotExplicit.Enabled || gotExplicit.Managed {
		t.Fatalf("explicit chain mutated: %+v, want revision=%s name=%s enabled managed=false", gotExplicit, explicit.Revision, explicit.Name)
	}
	cands, err := st.ListChainCandidates(ctx, explicit.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) != 0 {
		t.Fatalf("explicit chain candidates=%d, want 0 (must not be refreshed by discovery)", len(cands))
	}
}

// TestNodeAccessNoDemandTicksDoNotProbeOrRebuild pins the steady state when no
// demand, service or path evidence changes: repeated reconcile ticks keep the
// same 64 managed chains, create/remove nothing and never invoke the chain
// prober. Engine generation is covered by the external no-demand queue test.
func TestNodeAccessNoDemandTicksDoNotProbeOrRebuild(t *testing.T) {
	ctx := context.Background()
	st, _, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first.Managed != NodeAccessMaxLandings || len(first.Created) != NodeAccessMaxLandings {
		t.Fatalf("seed reconcile = %+v, want %d managed", first, NodeAccessMaxLandings)
	}
	before, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, 0, len(before))
	for _, c := range before {
		if c.Managed {
			ids = append(ids, c.ID)
		}
	}
	calls := 0
	a.NodeAccess.SetChainProber(func(context.Context, int64) (bool, error) {
		calls++
		return true, nil
	})
	for tick := 1; tick <= 5; tick++ {
		clock.now = clock.now.Add(10 * time.Second)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 0 || len(res.Removed) != 0 || res.Managed != NodeAccessMaxLandings {
			t.Fatalf("tick %d created=%v removed=%v managed=%d, want stable %d", tick, res.Created, res.Removed, res.Managed, NodeAccessMaxLandings)
		}
	}
	if calls != 0 {
		t.Fatalf("prober calls=%d during no-demand ticks, want 0", calls)
	}
	after, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	afterIDs := make([]int64, 0, len(after))
	for _, c := range after {
		if c.Managed {
			afterIDs = append(afterIDs, c.ID)
		}
	}
	if fmt.Sprint(ids) != fmt.Sprint(afterIDs) {
		t.Fatalf("managed chain IDs changed during no-demand ticks: before=%v after=%v", ids, afterIDs)
	}
}
