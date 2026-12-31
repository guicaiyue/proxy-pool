package app

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// discoveryDemandRoutingEngine publishes both a routing view and runtime
// landing demand, which the separate test doubles cover only one at a time.
type discoveryDemandRoutingEngine struct {
	*nodeAccessRoutingEngine
	demand []LandingDemand
}

func (e *discoveryDemandRoutingEngine) LandingDemand() []LandingDemand { return e.demand }

func discoveryKeySetHas(keys []domain.NodeKey, want domain.NodeKey) bool {
	for _, key := range keys {
		if key == want {
			return true
		}
	}
	return false
}

// mustDiscoveryLandings lists the stored landing rows.
func mustDiscoveryLandings(t *testing.T, st *memStore) []domain.NodeAccessLanding {
	t.Helper()
	landings, err := st.ListNodeAccessLandings(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return landings
}

// mixedPriorityDiscoveryFixture builds a 300-landing JP pool whose first
// `slow` landings have a 300ms direct path (over the 100ms port limit) and the
// rest are already ready at 90ms. It mirrors the review's mixed-priority
// rotation case: the first batch fills the cap with the urgent group, so the
// ready group can only be covered by the remaining-slot rotation.
func mixedPriorityDiscoveryFixture(t *testing.T, count, slow int) (*memStore, *nodeAccessRoutingEngine, *App, *fixedClock) {
	t.Helper()
	st := newMemStore()
	st.entries = []domain.Entry{{ID: 1, Name: "jp", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}}}
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
	// The routing fixture has no real engine outbounds, so the wired probe
	// would only hit the infrastructure-not-ready path. These tests assert the
	// manual action reached its chain; use a probe result for that contract.
	a.NodeAccess.SetLandingProber(func(context.Context, domain.NodeKey) (bool, error) { return true, nil })
	rt.view = RoutingView{Loaded: true, Health: st.health, Outbounds: map[domain.NodeKey]bool{}, Effective: map[domain.NodeKey]domain.EffectivePathObservation{}}
	for i := 0; i < count; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		st.configs = append(st.configs, domain.NodeConfig{Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: "JP", SourceIDs: []int64{1}})
		ms := int64(300)
		if i >= slow {
			ms = 90
		}
		at := clock.now
		st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms, CheckedAt: &at}
		rt.view.Outbounds[key] = true
		rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: &ms, CheckedAt: &at}
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	return st, rt, a, clock
}

// setDiscoveryTransitSamples writes a fresh transit sample to every materialized
// path of every landing. Direct paths keep the seeded direct baseline; transit
// paths use transitByLanding when present, otherwise 500ms (over every port
// limit used by these tests), and the effective observation is switched to
// transit only for the explicitly improved landings.
func setDiscoveryTransitSamples(t *testing.T, st *memStore, rt *nodeAccessRoutingEngine, now time.Time, transitByLanding map[domain.NodeKey]int64, improved map[domain.NodeKey]bool) {
	t.Helper()
	ctx := context.Background()
	landings, err := st.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range landings {
		landing := l.LandingNodeKey
		paths, err := st.ListNodeAccessPaths(ctx, landing)
		if err != nil {
			t.Fatal(err)
		}
		directMS, haveDirect := int64(0), false
		if h, ok := st.health[landing]; ok && h.LatencyMS != nil {
			directMS, haveDirect = *h.LatencyMS, true
		}
		for _, cand := range paths {
			ms := directMS
			if !haveDirect {
				ms = 500
			}
			if len(cand.Hops) > 1 {
				ms = 500
				if v, ok := transitByLanding[landing]; ok {
					ms = v
				}
				if improved[landing] {
					v := ms
					rt.view.Effective[landing] = domain.EffectivePathObservation{Known: true, Usable: true, Managed: true, Transit: true, LatencyFresh: true, LatencyMS: &v, CheckedAt: &now, Tag: cand.Tag}
				}
			}
			latency := ms
			if err := st.SetNodeAccessPathHealth(ctx, landing, cand.Tag, domain.NodeAccessPathHealth{State: domain.HealthHealthy, LatencyMS: &latency, SuccessCount: 2, SampleCount: 2, CheckedAt: &now}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestNodeAccessMixedPriorityRotationCoversAllLandings is the formal
// regression for the mixed-priority starvation counterexample: 300 landings
// with 0, 44 or 236 already-ready landings must all be covered in two
// independent 12-round windows without raising the 64-chain cap. The first
// window proves initial discovery; the second proves the rotation keeps going
// after the first sweep instead of letting the fixed priority group own every
// slot. Never-attempted landings get first opportunity, then the landing whose
// last exploration is oldest wins, with port need only breaking ties in the
// same round.
func TestNodeAccessMixedPriorityRotationCoversAllLandings(t *testing.T) {
	for _, slow := range []int{300, 256, 64} {
		t.Run(fmt.Sprintf("slow_%d", slow), func(t *testing.T) {
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 300, slow)
			for window := 1; window <= 2; window++ {
				active := map[domain.NodeKey]bool{}
				for round := 0; round < 12; round++ {
					setDiscoveryTransitSamples(t, st, rt, clock.now, nil, nil)
					res, err := a.NodeAccess.Reconcile(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					if res.Managed > testNodeAccessMaxLandings {
						t.Fatalf("window %d round %d managed=%d exceeds cap %d", window, round+1, res.Managed, testNodeAccessMaxLandings)
					}
					for _, l := range mustDiscoveryLandings(t, st) {
						active[l.LandingNodeKey] = true
					}
					clock.now = clock.now.Add(16 * time.Minute)
				}
				if len(active) != 300 {
					t.Fatalf("window %d rotated %d/300 landings (slow=%d), want all 300", window, len(active), slow)
				}
			}
		})
	}
}

// TestNodeAccessRetentionUsesEffectivePathUnderTolerance pins the tolerance
// counterexample: a transit candidate that the selector keeps on the direct
// path (because the gain is inside the switching tolerance) must not keep its
// managed chain. Once its dwell ends it rotates out, and later landings get a
// turn; only a transit path the runtime actually publishes and a matching port
// can admit is retained. The same fixture also covers a competing looser port,
// where a raw 260ms candidate must not pin a 290ms port's slot while the
// effective path remains the 300ms direct route.
func TestNodeAccessRetentionUsesEffectivePathUnderTolerance(t *testing.T) {
	for _, via := range []int64{120, 90} {
		t.Run(fmt.Sprintf("first_via_%d", via), func(t *testing.T) {
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 130, 130)
			ctx := context.Background()
			samples := map[domain.NodeKey]int64{}
			for k := range st.health {
				if k < "nk_064" {
					samples[k] = via
				} else {
					samples[k] = 10
				}
			}

			seen := map[domain.NodeKey]bool{}
			current := map[domain.NodeKey]domain.NodeAccessSelection{}
			best := 0
			for round := 1; round <= 12; round++ {
				now := clock.now
				for k, h := range st.health {
					direct := int64(110)
					h.LatencyMS = &direct
					h.CheckedAt = &now
					st.health[k] = h
					rt.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: &direct, CheckedAt: &now}
				}
				setDiscoveryTransitSamples(t, st, rt, now, samples, nil)
				for _, l := range mustDiscoveryLandings(t, st) {
					key := l.LandingNodeKey
					candidates, err := st.ListNodeAccessPaths(ctx, key)
					if err != nil {
						t.Fatal(err)
					}
					cur := current[key]
					if cur.Tag == "" {
						t.Fatal("newly published managed landing was not initialized")
					}
					chosen, ok := domain.SelectNodeAccessCandidate(candidates, pathHealthFromCandidates(candidates), rt.view.Nodes, st.health, key, cur, now, domain.DefaultSettings().NodeAccessToleranceMS, 15*time.Minute)
					if !ok {
						t.Fatal("no chosen")
					}
					if cur.Tag != chosen.Tag {
						current[key] = domain.NodeAccessSelection{Tag: chosen.Tag, Since: now}
					}
					rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, Managed: true, Transit: len(chosen.Hops) > 1, LatencyFresh: true, LatencyMS: chosen.Health.LatencyMS, CheckedAt: &now, Tag: chosen.Tag}
				}
				before, err := a.Entries.Candidates(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				if len(before.Items) > best {
					best = len(before.Items)
				}
				res, err := a.NodeAccess.Reconcile(ctx)
				if err != nil {
					t.Fatal(err)
				}
				createdSet := map[domain.NodeKey]bool{}
				for _, key := range res.Created {
					seen[key] = true
					createdSet[key] = true
				}
				for _, l := range mustDiscoveryLandings(t, st) {
					key := l.LandingNodeKey
					if !createdSet[key] {
						continue
					}
					candidates, err := st.ListNodeAccessPaths(ctx, key)
					if err != nil {
						t.Fatal(err)
					}
					first, ok := domain.SelectNodeAccessCandidate(candidates, pathHealthFromCandidates(candidates), rt.view.Nodes, st.health, key, domain.NodeAccessSelection{}, now, domain.DefaultSettings().NodeAccessToleranceMS, 15*time.Minute)
					if !ok || len(first.Hops) != 1 {
						t.Fatalf("initial choice not direct %v", first.Hops)
					}
					current[key] = domain.NodeAccessSelection{Tag: first.Tag, Since: now}
				}
				if round == 1 || round == 2 || round == 12 {
					t.Logf("round=%d managed=%d seen=%d pool=%d waiting=%d", round, res.Managed, len(seen), len(before.Items), res.Queued)
				}
				clock.now = now.Add(16 * time.Minute)
			}
			if best == 0 {
				t.Error("no effective improvement for 12 rounds and no admitted nodes despite waiting nodes")
			}
			if len(seen) <= 64 {
				t.Errorf("only %d/130 landings explored; an unselected candidate kept its slot", len(seen))
			}
		})
	}
}

// TestNodeAccessMeasureExistingAtCapKeepsAll pins the manual-measure capacity
// double-count: at the 64-chain cap every landing is inside its dwell, so a
// measurement of an existing chain must be booked once by chain ID. Measuring
// the first and last chain (twice each) must leave all 64 chains present and
// actually probe the requested landing.
func TestNodeAccessMeasureExistingAtCapKeepsAll(t *testing.T) {
	ctx := context.Background()
	for _, key := range []domain.NodeKey{"nk_000", "nk_063"} {
		t.Run(string(key), func(t *testing.T) {
			st, _, a, _ := mixedPriorityDiscoveryFixture(t, 64, 64)
			first, err := a.NodeAccess.Reconcile(ctx)
			if err != nil || first.Managed != testNodeAccessMaxLandings {
				t.Fatalf("initial managed=%d err=%v", first.Managed, err)
			}
			for click := 0; click < 2; click++ {
				result, err := a.NodeAccess.MeasureNow(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				managed := 0
				found := false
				for _, l := range mustDiscoveryLandings(t, st) {
					managed++
					if l.LandingNodeKey == key {
						found = true
					}
				}
				if managed != testNodeAccessMaxLandings || !found {
					t.Fatalf("click %d managed=%d found=%v, want all %d chains including %s", click, managed, found, testNodeAccessMaxLandings, key)
				}
				if !result.Managed || !result.Probed {
					t.Fatalf("click %d result managed=%v probed=%v waiting=%s", click, result.Managed, result.Probed, result.WaitingReason)
				}
			}
		})
	}
}

// TestNodeAccessServiceRetestRespectsMeasurementDwell is the formal
// regression for the automatic-retest slot steal: a periodic RetestOnce may
// wake discovery, but it must not boost per-node landings ahead of the
// existing measurement dwell. With 130 over-limit landings and a 64-chain cap,
// the first 40 seconds of periodic service retests must not replace any chain.
func TestNodeAccessServiceRetestRespectsMeasurementDwell(t *testing.T) {
	for _, required := range []bool{false, true} {
		t.Run(fmt.Sprintf("required_%t", required), func(t *testing.T) {
			ctx := context.Background()
			store := newMemStore()
			for i := 0; i < 130; i++ {
				key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
				store.configs = append(store.configs, domain.NodeConfig{Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: "JP", SourceIDs: []int64{1}})
				lat := int64(300)
				store.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
			}
			filter := domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}
			if required {
				filter.RequiredServices = []string{"anthropic"}
			}
			store.entries = []domain.Entry{{ID: 1, Name: "jp", Enabled: true, Filter: filter}}
			engine := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
			a, clock := newNodeProbeApp(t, store, newNodeFakeProber(), engine)
			engine.view = RoutingView{Loaded: true, Nodes: nodeRoutesFromConfigs(store.configs), Health: store.health, Outbounds: map[domain.NodeKey]bool{}, Effective: map[domain.NodeKey]domain.EffectivePathObservation{}}
			for k, h := range store.health {
				at := clock.Now()
				h.CheckedAt = &at
				engine.view.Outbounds[k] = true
				engine.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &at}
				store.health[k] = h
			}
			for tick := 0; tick <= 4; tick++ {
				if err := a.Failover.MaybeRetest(ctx); err != nil {
					t.Fatal(err)
				}
				res, err := a.NodeAccess.Reconcile(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if tick == 0 {
					if res.Managed != testNodeAccessMaxLandings {
						t.Fatalf("initial managed = %d, want cap %d", res.Managed, testNodeAccessMaxLandings)
					}
				} else if len(res.Created) != 0 || len(res.Removed) != 0 {
					t.Fatalf("tick %d replaced chains during initial dwell: created=%v removed=%v", tick, res.Created, res.Removed)
				}
				a.NodeAccess.mu.Lock()
				boosts := len(a.NodeAccess.boost)
				a.NodeAccess.mu.Unlock()
				if boosts != 0 {
					t.Fatalf("tick %d automatic retest set %d manual boosts", tick, boosts)
				}
				clock.now = clock.now.Add(10 * time.Second)
			}
		})
	}
}

// TestNodeAccessMultiPortRetentionUsesPerPortAdmission is the formal
// regression for the multi-limit eviction counterexample. A landing must be
// kept when a fresh transit path is useful for at least one matching port:
// a looser 200ms port keeps a 120ms transit even when a stricter 100ms port
// rejects it; a no-limit port keeps a transit faster than direct; country
// mismatches do not count; a missing service keeps the path for retest while
// still blocking admission; and a fresh explicit service failure does not
// justify retention.
func TestNodeAccessMultiPortRetentionUsesPerPortAdmission(t *testing.T) {
	ctx := context.Background()
	st := newMemStore()
	st.entries = []domain.Entry{
		{ID: 1, Name: "jp-100", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}},
		{ID: 2, Name: "us-200", Enabled: true, Filter: domain.Filter{Countries: []string{"US"}, MaxLatencyMS: int64Ptr(200)}},
		{ID: 3, Name: "sg-200-openai", Enabled: true, Filter: domain.Filter{Countries: []string{"SG"}, MaxLatencyMS: int64Ptr(200), RequiredServices: []string{"openai"}}},
		{ID: 4, Name: "de-unlimited", Enabled: true, Filter: domain.Filter{Countries: []string{"DE"}}},
		{ID: 5, Name: "ca-200-anthropic", Enabled: true, Filter: domain.Filter{Countries: []string{"CA"}, MaxLatencyMS: int64Ptr(200), RequiredServices: []string{"anthropic"}}},
		// A strict DE port makes the DE landing urgent enough for the first
		// batch; retention must still come from its separate no-limit port.
		{ID: 6, Name: "de-100", Enabled: true, Filter: domain.Filter{Countries: []string{"DE"}, MaxLatencyMS: int64Ptr(100)}},
	}
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
	rt.view = RoutingView{Loaded: true, Health: st.health, Outbounds: map[domain.NodeKey]bool{}, Effective: map[domain.NodeKey]domain.EffectivePathObservation{}}

	type nodeSpec struct {
		key     domain.NodeKey
		country string
		direct  int64
	}
	specs := []nodeSpec{
		{key: "nk_00_us", country: "US", direct: 300},
		{key: "nk_01_de_nolimit", country: "DE", direct: 250},
		{key: "nk_02_sg_svc", country: "SG", direct: 300},
		{key: "nk_03_jp_country", country: "JP", direct: 300},
		{key: "nk_04_ca_svcfail", country: "CA", direct: 300},
	}
	// 59 fillers created in the first batch plus 64 uncapped fillers that can
	// take every remaining slot in the second round, forcing all rotatable
	// chains out. This keeps positive retention assertions meaningful.
	for i := 0; i < 59; i++ {
		specs = append(specs, nodeSpec{key: domain.NodeKey(fmt.Sprintf("nk_10_%03d", i)), country: "JP", direct: 300})
	}
	for i := 0; i < 64; i++ {
		specs = append(specs, nodeSpec{key: domain.NodeKey(fmt.Sprintf("nk_20_%03d", i)), country: "JP", direct: 300})
	}
	for i, spec := range specs {
		at := clock.now
		ms := spec.direct
		st.configs = append(st.configs, domain.NodeConfig{
			Key: spec.key, Name: string(spec.key), Protocol: "vless", Server: string(spec.key) + ".example",
			Port: 443, Country: spec.country, ExitIP: fmt.Sprintf("203.0.113.%d", i+1), ExitCountry: spec.country, SourceIDs: []int64{1},
		})
		st.health[spec.key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms, CheckedAt: &at}
		rt.view.Outbounds[spec.key] = true
		rt.view.Effective[spec.key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: &ms, CheckedAt: &at}
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)

	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first.Managed != testNodeAccessMaxLandings {
		t.Fatalf("initial managed = %d, want cap %d", first.Managed, testNodeAccessMaxLandings)
	}
	clock.now = clock.now.Add(16 * time.Minute)
	// A fresh explicit failure for the CA landing's required service: the
	// path must not be retained only for this port. The SG landing has no
	// service evidence yet (missing is not a failure; retest runs over it).
	rt.view.Services = domain.ServiceIndex{
		"nk_04_ca_svcfail": {
			CheckedAt: clock.now, ExitIP: "203.0.113.5", ExitCountry: "CA", Fresh: true,
			Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityFail},
		},
	}
	improved := map[domain.NodeKey]bool{
		"nk_00_us": true, "nk_01_de_nolimit": true, "nk_02_sg_svc": true,
		"nk_03_jp_country": true, "nk_04_ca_svcfail": true,
	}
	setDiscoveryTransitSamples(t, st, rt, clock.now, map[domain.NodeKey]int64{
		"nk_00_us": 120, "nk_01_de_nolimit": 180, "nk_02_sg_svc": 120,
		"nk_03_jp_country": 120, "nk_04_ca_svcfail": 120,
	}, improved)

	beforeSG, err := a.Entries.Candidates(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(beforeSG.Items) != 0 {
		t.Fatalf("missing service evidence admitted candidates: %+v", beforeSG.Items)
	}

	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	removed := map[domain.NodeKey]bool{}
	for _, k := range res.Removed {
		removed[k] = true
	}
	for _, key := range []domain.NodeKey{"nk_00_us", "nk_01_de_nolimit", "nk_02_sg_svc"} {
		if removed[key] {
			t.Fatalf("useful landing %s evicted: removed=%v created=%v", key, res.Removed, res.Created)
		}
	}
	for _, key := range []domain.NodeKey{"nk_03_jp_country", "nk_04_ca_svcfail"} {
		if !removed[key] {
			t.Fatalf("landing %s without a matching useful port was kept: removed=%v", key, res.Removed)
		}
	}

	us, err := a.Entries.Candidates(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(us.Items) != 1 || us.Items[0].NodeKey != "nk_00_us" || us.Items[0].PathType != PathTypeTransit || us.Items[0].LatencyMS == nil || *us.Items[0].LatencyMS != 120 {
		t.Fatalf("US 200ms candidates = %+v, want the 120ms transit landing", us.Items)
	}
	jp, err := a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range jp.Items {
		if row.NodeKey == "nk_00_us" || row.NodeKey == "nk_03_jp_country" {
			t.Fatalf("JP 100ms port admitted over-limit or foreign landing: %+v", jp.Items)
		}
	}
	de, err := a.Entries.Candidates(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(de.Items) != 1 || de.Items[0].NodeKey != "nk_01_de_nolimit" || de.Items[0].PathType != PathTypeTransit {
		t.Fatalf("DE unlimited candidates = %+v, want the faster transit landing", de.Items)
	}
	ca, err := a.Entries.Candidates(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(ca.Items) != 0 {
		t.Fatalf("failed service evidence admitted CA landing: %+v", ca.Items)
	}
	// Service evidence arriving after the path was kept admits the SG landing.
	rt.view.Services["nk_02_sg_svc"] = domain.ServiceIndexEntry{
		CheckedAt: clock.now, ExitIP: "203.0.113.3", ExitCountry: "SG", Fresh: true,
		Statuses: map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass},
	}
	afterSG, err := a.Entries.Candidates(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterSG.Items) != 1 || afterSG.Items[0].NodeKey != "nk_02_sg_svc" || afterSG.Items[0].PathType != PathTypeTransit {
		t.Fatalf("SG candidates after service pass = %+v, want the kept transit landing", afterSG.Items)
	}
}

// TestNodeAccessFairRotationKeepsPinnedTrafficAndUsesFreedSlot covers the
// queue's protection and capacity edges: a pinned account and recent traffic
// keep their chains through rotation even while untried landings wait for a
// full cap; when the pin is released, its rotatable chain makes room and the
// next untried landing enters on the following round.
func TestNodeAccessFairRotationKeepsPinnedTrafficAndUsesFreedSlot(t *testing.T) {
	ctx := context.Background()
	const total = 66
	st := newMemStore()
	for i := 0; i < total; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		lat := int64(300)
		st.configs = append(st.configs, domain.NodeConfig{
			Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example",
			Port: 443, Country: "JP", SourceIDs: []int64{1},
		})
		st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
	}
	st.entries = []domain.Entry{
		{ID: 1, Name: "jp", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}},
		{ID: 2, Name: "pinned", Enabled: true, Failover: &domain.EntryFailover{}},
	}
	st.accounts[2] = []domain.Account{
		{ID: 1, EntryID: 2, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_065"}},
	}
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	engine := &discoveryDemandRoutingEngine{nodeAccessRoutingEngine: rt}
	a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), engine)
	rt.view = RoutingView{Loaded: true, Health: st.health, Outbounds: map[domain.NodeKey]bool{}, Effective: map[domain.NodeKey]domain.EffectivePathObservation{}}
	for i := 0; i < total; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		at := clock.now
		ms := int64(300)
		rt.view.Outbounds[key] = true
		rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: &ms, CheckedAt: &at}
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	engine.demand = []LandingDemand{{Key: "nk_064", LastUsed: clock.now.Add(-time.Minute)}}

	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first.Managed != testNodeAccessMaxLandings {
		t.Fatalf("initial managed = %d, want cap", first.Managed)
	}
	if !nodeAccessKeySetEqual(first.Capped, "nk_062", "nk_063") {
		t.Fatalf("capped at first round = %v, want nk_062/nk_063", first.Capped)
	}
	for _, key := range []domain.NodeKey{"nk_064", "nk_065"} {
		if !discoveryKeySetHas(first.Created, key) {
			t.Fatalf("first created = %v, want protected %s included", first.Created, key)
		}
	}

	// Add a third untried landing so the next round has more demand than the
	// freed slots, then release the pin: its now-rotatable chain makes room
	// while recent traffic is still protected and the untried queue advances.
	lateKey := domain.NodeKey("nk_066")
	at := clock.now
	lateMS := int64(300)
	st.configs = append(st.configs, domain.NodeConfig{
		Key: lateKey, Name: string(lateKey), Protocol: "vless", Server: string(lateKey) + ".example",
		Port: 443, Country: "JP", SourceIDs: []int64{1},
	})
	st.health[lateKey] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lateMS}
	rt.view.Outbounds[lateKey] = true
	rt.view.Effective[lateKey] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: &lateMS, CheckedAt: &at}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	st.accounts[2] = nil
	clock.now = clock.now.Add(16 * time.Minute)
	setDiscoveryTransitSamples(t, st, rt, clock.now, nil, nil)
	second, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !nodeAccessKeySetEqual(second.Created, "nk_062", "nk_063", "nk_066") {
		t.Fatalf("second created = %v, want nk_062/nk_063/nk_066", second.Created)
	}
	if !discoveryKeySetHas(second.Removed, "nk_065") {
		t.Fatalf("released pin chain was not rotated out: removed=%v", second.Removed)
	}
	if discoveryKeySetHas(second.Removed, "nk_064") {
		t.Fatalf("recent traffic landing was rotated out: %v", second.Removed)
	}
}

// TestNodeAccessServiceRetestContinuesAfterPathPasses pins the automatic
// retest ordering: while the effective path is over the port limit the service
// probe is deferred (path discovery must run first), and once the path passes
// the next RetestOnce still probes the required service and persists a fresh
// passing result instead of dropping the landing permanently.
func TestNodeAccessServiceRetestContinuesAfterPathPasses(t *testing.T) {
	ctx := context.Background()
	entry := failoverEntryWithLimit(100)
	entry.Filter.Countries = []string{"SG"}
	entry.Filter.RequiredServices = []string{"anthropic"}
	// No account: the landing is a potential-pool node, the same queue the
	// review's 130-node churn case exercises.
	fx := newFailoverFixture(t, entry, nil, func(view *RoutingView, _ *failoverTestStore) {
		at := view.Effective["nk_c"].CheckedAt
		ms := int64(300)
		view.Health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms, CheckedAt: at}
		view.Effective["nk_c"] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyMS: &ms, LatencyFresh: true, CheckedAt: at}
		view.Services = domain.ServiceIndex{}
	})
	st := newReachabilityTestStore()
	seedReachabilityNode(st, "nk_c", false)
	p := newReachabilityTestProber()
	reach := newReachabilityTestApp(t, st, p, newReachabilityTestEngine("nk_c"), fx.clock)
	fx.svc.SetReachability(reach.Reachability)

	if err := fx.svc.RetestOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if p.nodeCalls("nk_c") != 0 {
		t.Fatalf("service probed before path passed: calls=%d", p.nodeCalls("nk_c"))
	}

	ms := int64(65)
	fx.engine.view.Health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms, CheckedAt: &fx.clock.now}
	fx.engine.view.Effective["nk_c"] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyMS: &ms, LatencyFresh: true, CheckedAt: &fx.clock.now}
	if err := fx.svc.RetestOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if p.nodeCalls("nk_c") == 0 {
		t.Fatal("service retest stopped after the path passed")
	}
	rec, ok := st.record("nk_c")
	if !ok || rec.Status != domain.ReachabilityPass {
		t.Fatalf("service retest record = %+v ok=%v, want fresh pass", rec, ok)
	}
}

// TestNodeAccessRetentionIgnoresCompetingPortCandidate pins the multi-port
// variant of the same counterexample: a 260ms raw transit candidate is inside
// a 290ms port's limit, but the selector keeps the 300ms direct path on
// tolerance. The unselected candidate must not pin the slot; both a single
// 100ms port and the extra 290ms port must rotate through all 130 landings.
func TestNodeAccessRetentionIgnoresCompetingPortCandidate(t *testing.T) {
	for _, loose := range []bool{false, true} {
		name := "only_100"
		if loose {
			name = "also_290"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 130, 130)
			if loose {
				st.entries = append(st.entries, domain.Entry{ID: 2, Name: "jp290", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(290)}})
			}
			seen := map[domain.NodeKey]bool{}
			at := clock.now
			for round := 0; round < 12; round++ {
				samples := map[domain.NodeKey]int64{}
				for _, l := range mustDiscoveryLandings(t, st) {
					samples[l.LandingNodeKey] = 260
				}
				setDiscoveryTransitSamples(t, st, rt, clock.now, samples, nil)
				for _, l := range mustDiscoveryLandings(t, st) {
					key := l.LandingNodeKey
					candidates, err := st.ListNodeAccessPaths(ctx, key)
					if err != nil {
						t.Fatal(err)
					}
					pathHealth := domain.PathHealthIndex{}
					var directTag string
					for _, cand := range candidates {
						pathHealth[cand.Tag] = cand.Health
						if len(cand.Hops) == 1 {
							directTag = cand.Tag
						}
					}
					chosen, ok := domain.SelectNodeAccessCandidate(candidates, pathHealth, rt.view.Nodes, st.health, key, domain.NodeAccessSelection{Tag: directTag, Since: at}, clock.now, domain.DefaultSettings().NodeAccessToleranceMS, 15*time.Minute)
					if !ok || len(chosen.Hops) != 1 || chosen.Health.LatencyMS == nil || *chosen.Health.LatencyMS != 300 {
						t.Fatalf("round %d current selection %+v, want 300ms direct", round+1, chosen)
					}
					now := clock.now
					rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, Managed: true, Transit: false, LatencyFresh: true, LatencyMS: chosen.Health.LatencyMS, CheckedAt: &now, Tag: chosen.Tag}
				}
				res, err := a.NodeAccess.Reconcile(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, key := range res.Created {
					seen[key] = true
				}
				if round == 11 {
					t.Logf("round=12 created=%d seen=%d queued=%d", len(res.Created), len(seen), res.Queued)
				}
				clock.now = clock.now.Add(16 * time.Minute)
			}
			if len(seen) != 130 {
				t.Fatalf("visited %d/130 landings although no transit was ever selected", len(seen))
			}
		})
	}
}

// TestNodeAccessRetentionUsesDirectFallback pins the capacity decision to the
// path that survives chain removal. A selected transit path can qualify a port
// only because it is faster than the direct fallback; the chain-internal direct
// candidate is not a fallback and must not make the selected path look
// redundant. A plain direct observation needs no chain at all.
func TestNodeAccessRetentionUsesDirectFallback(t *testing.T) {
	now := time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)
	port := nodeAccessPort{EntryID: 1, Filter: domain.Filter{MaxLatencyMS: int64Ptr(100)}}
	path := testPath("nk_x", "nk_relay", "nk_x")
	for _, tc := range []struct {
		name                        string
		effectiveMS, fallbackMS     int64
		fallbackFresh, pathKey      bool
		wantRequired, wantOptimized bool
	}{
		{name: "transit qualifies where fallback does not", effectiveMS: 90, fallbackMS: 300, fallbackFresh: true, pathKey: true, wantRequired: true},
		{name: "managed direct qualifies where fallback does not", effectiveMS: 20, fallbackMS: 300, fallbackFresh: true, pathKey: true, wantRequired: true},
		{name: "fallback also qualifies", effectiveMS: 90, fallbackMS: 90, fallbackFresh: true, pathKey: true},
		{name: "faster than admitted fallback", effectiveMS: 80, fallbackMS: 90, fallbackFresh: true, pathKey: true, wantOptimized: true},
		{name: "unknown fallback cannot be proven safe", effectiveMS: 90, pathKey: true, wantRequired: true},
		{name: "plain direct has no chain dependency", effectiveMS: 90, fallbackMS: 300, fallbackFresh: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tag := ""
			if tc.pathKey {
				tag = path.Tag
			}
			eff := tc.effectiveMS
			fb := tc.fallbackMS
			n := &nodeAccessLanding{
				Key:         "nk_x",
				Route:       domain.NodeRoute{Key: "nk_x", Protocol: "vless", Country: "JP", SourceIDs: []int64{1}},
				Now:         now,
				PortMatched: true,
				Ports:       []nodeAccessPort{port},
				Paths:       []domain.NodeAccessPath{path},
				Effective: domain.EffectivePathObservation{
					Known: true, Usable: true, LatencyFresh: true, LatencyMS: &eff,
					Managed: tc.pathKey, Tag: tag, CheckedAt: &now,
				},
				Fallback: domain.EffectivePathObservation{
					Known: true, Usable: true, LatencyFresh: tc.fallbackFresh, LatencyMS: &fb,
				},
			}
			if tc.pathKey {
				row := domain.NodeAccessLanding{LandingNodeKey: "nk_x"}
				n.HasLanding = true
				n.Landing = &row
			}
			assessment := nodeAccessAssess(port, n, now)
			if assessment.Required != tc.wantRequired || assessment.Optimization != tc.wantOptimized {
				t.Fatalf("required=%v optimized=%v, want %v/%v", assessment.Required, assessment.Optimization, tc.wantRequired, tc.wantOptimized)
			}
		})
	}
}

// TestNodeAccessRotationSweepOutlivesHistoryCap covers a sweep larger than the
// bounded LastAttempt history. The separate sweep marker must prevent trimmed
// records from being mistaken for untried landings and starving the queue tail.
func TestNodeAccessRotationSweepOutlivesHistoryCap(t *testing.T) {
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 2176, 2112)
	seen := map[domain.NodeKey]bool{}
	for round := 0; round < 40; round++ {
		now := clock.now
		for k, h := range st.health {
			h.CheckedAt = &now
			st.health[k] = h
			path := rt.view.Effective[k]
			path.CheckedAt = &now
			rt.view.Effective[k] = path
		}
		setDiscoveryTransitSamples(t, st, rt, now, nil, nil)
		res, err := a.NodeAccess.Reconcile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range res.Created {
			seen[key] = true
		}
		clock.now = clock.now.Add(16 * time.Minute)
	}
	if len(seen) != 2176 {
		t.Fatalf("visited %d/2176 landings after history-cap trimming", len(seen))
	}
}

// TestNodeAccessCustomPortPressureExploresOptimizationSlots verifies that a
// fully occupied system-port batch cannot starve a custom port forever. The
// custom port must reach a non-empty pool while the 64-chain cap stays fixed.
func TestNodeAccessCustomPortPressureExploresOptimizationSlots(t *testing.T) {
	for _, system := range []bool{false, true} {
		t.Run(fmt.Sprintf("system_%t", system), func(t *testing.T) {
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 130, 130)
			if system {
				for i, slot := range domain.SystemSlots() {
					st.entries = append(st.entries, domain.Entry{ID: int64(2 + i), Name: slot.Name, SystemSlot: slot.Key, Enabled: true, Filter: domain.Filter{MaxLatencyMS: int64Ptr(slot.LatencyMS), Countries: slot.Countries, ExcludeCountries: slot.ExcludeCountries, QualityTiers: slot.QualityTiers}})
				}
			}
			poolCount := 0
			for round := 0; round < 12; round++ {
				now := clock.now
				transit := map[domain.NodeKey]int64{}
				improved := map[domain.NodeKey]bool{}
				for key, h := range st.health {
					h.CheckedAt = &now
					st.health[key] = h
					rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
					transit[key] = 180
					if key >= "nk_064" {
						transit[key] = 70
					}
					improved[key] = true
				}
				setDiscoveryTransitSamples(t, st, rt, now, transit, improved)
				pool, err := a.Entries.Candidates(context.Background(), 1)
				if err != nil {
					t.Fatal(err)
				}
				poolCount = len(pool.Items)
				if _, err := a.NodeAccess.Reconcile(context.Background()); err != nil {
					t.Fatal(err)
				}
				clock.now = now.Add(16 * time.Minute)
			}
			if poolCount == 0 {
				t.Fatal("custom port stayed empty although later landings can reach it through transit")
			}
		})
	}
}

// TestNodeAccessMeasureNowDoesNotReportEmptyProbe pins the distinction between
// a finished probe round and a real sample. A prober that writes no sample must
// not make the manual action report probed=true.
func TestNodeAccessMeasureNowDoesNotReportEmptyProbe(t *testing.T) {
	_, _, a, _ := mixedPriorityDiscoveryFixture(t, 8, 8)
	a.NodeAccess.SetLandingProber(func(context.Context, domain.NodeKey) (bool, error) {
		return false, nil
	})
	res, err := a.NodeAccess.MeasureNow(context.Background(), "nk_000")
	if err != nil {
		t.Fatal(err)
	}
	if res.Probed || res.WaitingReason == "" {
		t.Fatalf("empty probe result = probed:%v waiting:%q, want explicit waiting", res.Probed, res.WaitingReason)
	}
}

// TestNodeAccessNoPortRotationCoversAllLandings turns the first-review
// coverage observation into an assertion: without any matching port, a batch
// of single-hop managed paths is background exploration and must rotate after
// its measurement dwell. Six rounds must cover all 300 landings while the
// 64-landing cap stays fixed.
func TestNodeAccessNoPortRotationCoversAllLandings(t *testing.T) {
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 300, 300)
	st.entries = nil
	seen := map[domain.NodeKey]bool{}
	for round := 0; round < 6; round++ {
		now := clock.now
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			path := rt.view.Effective[key]
			path.CheckedAt = &now
			rt.view.Effective[key] = path
		}
		setDiscoveryTransitSamples(t, st, rt, now, nil, nil)
		res, err := a.NodeAccess.Reconcile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if res.Managed > testNodeAccessMaxLandings {
			t.Fatalf("round %d managed=%d exceeds cap %d", round+1, res.Managed, testNodeAccessMaxLandings)
		}
		if len(res.Created) == 0 {
			t.Fatalf("round %d created no chain although landings remain", round+1)
		}
		for _, key := range res.Created {
			seen[key] = true
		}
		clock.now = now.Add(16 * time.Minute)
	}
	if len(seen) != 300 {
		t.Fatalf("visited %d/300 landings in six rounds without any matching port", len(seen))
	}
}

// TestNodeAccessCustomPortEnabledAfterSystemSweep covers the late custom port:
// the system ports run first and explore all 130 landings; the specify port is
// then enabled while the previous exploration is stale and its removals are
// still inside the no-benefit backoff. The port must be allowed to retry and
// release only the optimization-only occupants needed for queued landings.
func TestNodeAccessCustomPortEnabledAfterSystemSweep(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 130, 130)
	st.entries[0].Failover = &domain.EntryFailover{}
	st.entries[0].Enabled = false
	for i, slot := range domain.SystemSlots() {
		st.entries = append(st.entries, domain.Entry{ID: int64(2 + i), Name: slot.Name, SystemSlot: slot.Key, Enabled: true, Filter: domain.Filter{MaxLatencyMS: int64Ptr(slot.LatencyMS), Countries: slot.Countries, ExcludeCountries: slot.ExcludeCountries, QualityTiers: slot.QualityTiers}})
	}
	seen := map[domain.NodeKey]bool{}
	slow := map[domain.NodeKey]bool{}
	poolCount := 0
	for round := 1; round <= 19; round++ {
		if round == 7 {
			for _, l := range mustDiscoveryLandings(t, st) {
				slow[l.LandingNodeKey] = true
			}
			if len(seen) != 130 || len(slow) != 64 {
				t.Fatalf("before activation: seen=%d managed=%d, want 130/64", len(seen), len(slow))
			}
			st.entries[0].Enabled = true
		}
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
			if round >= 7 {
				via[key] = 70
				if slow[key] {
					via[key] = 180
				}
				improved[key] = true
			}
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		pool, err := a.Entries.Candidates(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		poolCount = len(pool.Items)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range res.Created {
			seen[key] = true
		}
		clock.now = now.Add(16 * time.Minute)
	}
	if poolCount == 0 {
		t.Fatal("custom port stayed empty after it was enabled on stale exploration and backoff")
	}
}

// TestNodeAccessCustomPortAdmissionAndPressure pins the formal-admission
// boundary of custom-port pressure: a qualified direct path counts as served
// and blocks batch reclamation; a dwelling batch is never reclaimed; missing
// or challenge service evidence is not served but keeps the measured path for
// retest; an explicit service failure releases that path; and a direct failure
// still queues the landing for transit exploration.
func TestNodeAccessCustomPortAdmissionAndPressure(t *testing.T) {
	for _, mode := range []string{"direct", "dwell", "missing_service", "challenge", "failed_service", "down"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 130, 130)
			st.entries[0].Failover = &domain.EntryFailover{}
			for i, slot := range domain.SystemSlots() {
				st.entries = append(st.entries, domain.Entry{ID: int64(2 + i), Name: slot.Name, SystemSlot: slot.Key, Enabled: true, Filter: domain.Filter{MaxLatencyMS: int64Ptr(slot.LatencyMS), Countries: slot.Countries, ExcludeCountries: slot.ExcludeCountries, QualityTiers: slot.QualityTiers}})
			}
			svc := mode == "missing_service" || mode == "challenge" || mode == "failed_service"
			if svc {
				st.entries[0].Filter.RequiredServices = []string{"anthropic"}
				for i := range st.configs {
					st.configs[i].ExitIP = fmt.Sprintf("203.0.113.%d", i+1)
					st.configs[i].ExitCountry = "JP"
				}
				rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
			}
			if mode == "direct" {
				k := domain.NodeKey("nk_129")
				h := st.health[k]
				h.LatencyMS = int64Ptr(85)
				st.health[k] = h
			}
			step := 16 * time.Minute
			if mode == "dwell" {
				step = time.Minute
			}
			poolCount := 0
			for round := 1; round <= 12; round++ {
				now := clock.now
				via := map[domain.NodeKey]int64{}
				improved := map[domain.NodeKey]bool{}
				rt.view.Services = domain.ServiceIndex{}
				for i, c := range st.configs {
					key := c.Key
					h := st.health[key]
					h.CheckedAt = &now
					st.health[key] = h
					rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
					via[key] = 180
					if i >= 64 {
						via[key] = 70
					}
					if svc {
						if i == 0 {
							via[key] = 70
						}
						// Round 1 seeds nk_000 as a fresh PASS so the first batch
						// legally includes it. Round 2 then removes its evidence
						// or injects a real Challenge/Fail to test retention and
						// release of the already-measured path.
						status := domain.ReachabilityPass
						if round > 1 && i == 0 {
							status = domain.ReachabilityFail
							if mode == "challenge" {
								status = domain.ReachabilityChallenge
							}
						}
						if mode != "missing_service" || round <= 1 || i != 0 {
							rt.view.Services[key] = domain.ServiceIndexEntry{CheckedAt: now, ExitIP: c.ExitIP, ExitCountry: c.ExitCountry, Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"anthropic": status}}
						}
					}
					if mode == "down" && i >= 64 {
						h.State = domain.HealthDown
						st.health[key] = h
						rt.view.Effective[key] = domain.EffectivePathObservation{Known: true}
					}
					improved[key] = true
				}
				setDiscoveryTransitSamples(t, st, rt, now, via, improved)
				pool, err := a.Entries.Candidates(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				poolCount = len(pool.Items)
				res, err := a.NodeAccess.Reconcile(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if round == 2 && (mode == "direct" || mode == "dwell") && len(res.Removed) > 0 {
					t.Fatalf("round 2 removed=%d despite direct admission or active dwell", len(res.Removed))
				}
				if round == 1 && svc {
					seeded := false
					for _, l := range mustDiscoveryLandings(t, st) {
						if l.LandingNodeKey == "nk_000" {
							seeded = true
						}
					}
					if !seeded {
						t.Fatal("round 1 first batch did not legally include the seeded nk_000")
					}
				}
				if round == 3 {
					switch mode {
					case "direct":
						if poolCount != 1 {
							t.Fatalf("direct admission pool=%d, want 1", poolCount)
						}
					case "dwell":
						if poolCount != 0 {
							t.Fatalf("dwelling batch pool=%d, want 0", poolCount)
						}
					case "missing_service", "challenge":
						if poolCount == 0 {
							t.Fatal("service retest landing should leave room for passing queued landings")
						}
						kept := false
						for _, l := range mustDiscoveryLandings(t, st) {
							if l.LandingNodeKey == "nk_000" {
								kept = true
							}
						}
						if !kept {
							t.Fatal("missing/challenge landing lost its measured path before service retest")
						}
					default:
						if poolCount == 0 {
							t.Fatal("custom port stayed empty although queued landings are service capable")
						}
					}
				}
				clock.now = now.Add(step)
			}
			if mode != "dwell" && poolCount == 0 {
				t.Fatal("custom port ended empty")
			}
		})
	}
}

// TestNodeAccessCustomPortPressureReleasesOnlyDemand keeps the pressure rule
// bounded: when one service-capable landing is queued behind 64 optimization
// chains, exactly one optimization slot is released in that round. The custom
// port is served on the next round without a batch takeover.
func TestNodeAccessCustomPortPressureReleasesOnlyDemand(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
	st.entries[0].Failover = &domain.EntryFailover{}
	for i, slot := range domain.SystemSlots() {
		st.entries = append(st.entries, domain.Entry{ID: int64(2 + i), Name: slot.Name, SystemSlot: slot.Key, Enabled: true, Filter: domain.Filter{MaxLatencyMS: int64Ptr(slot.LatencyMS), Countries: slot.Countries, ExcludeCountries: slot.ExcludeCountries, QualityTiers: slot.QualityTiers}})
	}
	poolCount := 0
	for round := 1; round <= 4; round++ {
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
			via[key] = 180
			if key == "nk_064" {
				via[key] = 70
			}
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		pool, err := a.Entries.Candidates(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		poolCount = len(pool.Items)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if round == 2 {
			if len(res.Removed) != 1 || len(res.Created) != 1 {
				t.Fatalf("round 2 removed=%d created=%d, want exactly one optimization slot released for the one queued landing", len(res.Removed), len(res.Created))
			}
		}
		if round == 3 && poolCount != 1 {
			t.Fatalf("round 3 custom pool=%d, want the released slot to serve the queued landing", poolCount)
		}
		clock.now = now.Add(16 * time.Minute)
	}
}

func appendDiscoverySystemPorts(st *memStore, startID int64) {
	for i, slot := range domain.SystemSlots() {
		st.entries = append(st.entries, domain.Entry{ID: startID + int64(i), Name: slot.Name, SystemSlot: slot.Key, Enabled: true, Filter: domain.Filter{MaxLatencyMS: int64Ptr(slot.LatencyMS), Countries: slot.Countries, ExcludeCountries: slot.ExcludeCountries, QualityTiers: slot.QualityTiers}})
	}
}

func configureDiscoveryJPNodes(st *memStore, rt *nodeAccessRoutingEngine) {
	for i := range st.configs {
		st.configs[i].ExitIP = fmt.Sprintf("203.0.113.%d", i+1)
		st.configs[i].ExitCountry = "JP"
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
}

// TestNodeAccessColdServiceEvidenceExploresThenRetests covers a fresh
// subscription with no service record at all: after its dwell, a landing with
// no evidence gets a limited exploration slot, but it is admitted only after
// the path is measured inside the latency gate and RetestOnce actually probes
// the service. The probe order and count are asserted so an unknown status can
// never be treated as a pass.
func TestNodeAccessColdServiceEvidenceExploresThenRetests(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failover bool
	}{{name: "failover", failover: true}, {name: "plain"}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
			st.entries[0].Failover = nil
			if tc.failover {
				st.entries[0].Failover = &domain.EntryFailover{}
			}
			appendDiscoverySystemPorts(st, 100)
			st.entries[0].Filter.RequiredServices = []string{"anthropic"}
			configureDiscoveryJPNodes(st, rt)
			rt.view.Services = domain.ServiceIndex{}
			rs := newReachabilityTestStore()
			seedReachabilityNode(rs, "nk_064", false)
			p := newReachabilityTestProber()
			reach := newReachabilityTestApp(t, rs, p, newReachabilityTestEngine("nk_064"), clock)
			a.Failover.SetReachability(reach.Reachability)

			chainRound, firstProbeRound, firstProbeCalls := 0, 0, 0
			poolCount := 0
			for round := 1; round <= 4; round++ {
				now := clock.now
				via := map[domain.NodeKey]int64{}
				improved := map[domain.NodeKey]bool{}
				for key, h := range st.health {
					h.CheckedAt = &now
					st.health[key] = h
					rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
					via[key] = 180
					if key == "nk_064" {
						via[key] = 70
					}
					improved[key] = true
				}
				setDiscoveryTransitSamples(t, st, rt, now, via, improved)
				if err := a.Failover.RetestOnce(ctx); err != nil {
					t.Fatal(err)
				}
				calls := p.nodeCalls("nk_064")
				if calls > 0 && firstProbeRound == 0 {
					firstProbeRound = round
					firstProbeCalls = calls
				}
				rec, ok := rs.record("nk_064")
				passObserved := ok && rec.Status == domain.ReachabilityPass && rec.CheckedAt.Equal(now)
				if firstProbeRound == round {
					before, err := a.Entries.Candidates(ctx, 1)
					if err != nil {
						t.Fatal(err)
					}
					if len(before.Items) != 0 {
						t.Fatalf("round %d admitted the landing before the service result was published: %v", round, before.Items)
					}
				}
				if passObserved {
					rt.view.Services["nk_064"] = domain.ServiceIndexEntry{CheckedAt: now, ExitIP: "203.0.113.65", ExitCountry: "JP", Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass}}
				}
				pool, err := a.Entries.Candidates(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				poolCount = len(pool.Items)
				res, err := a.NodeAccess.Reconcile(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if discoveryKeySetHas(res.Created, "nk_064") && chainRound == 0 {
					chainRound = round
				}
				switch round {
				case 1:
					if len(res.Created) != 64 {
						t.Fatalf("round 1 created=%d, want the initial 64-landing batch", len(res.Created))
					}
					if calls != 0 {
						t.Fatalf("round 1 serviceCalls=%d, want 0 before a measured path exists", calls)
					}
					if poolCount != 0 {
						t.Fatalf("round 1 pool=%d, want 0 without service evidence", poolCount)
					}
				case 2:
					if !discoveryKeySetHas(res.Created, "nk_064") {
						t.Fatalf("round 2 created=%v, want the queued no-evidence landing nk_064 to get a limited exploration slot", res.Created)
					}
					if calls != 0 {
						t.Fatalf("round 2 serviceCalls=%d, want 0 until the transit path is measured", calls)
					}
					if poolCount != 0 {
						t.Fatalf("round 2 pool=%d, want 0: missing service evidence is not a pass", poolCount)
					}
				case 3:
					if want := len(domain.DefaultReachabilityTargets()); calls != want {
						t.Fatalf("round 3 serviceCalls=%d, want exactly one service probe pass (%d targets) after the path became eligible", calls, want)
					}
					if poolCount != 1 {
						t.Fatalf("round 3 pool=%d, want 1 after the service probe passed", poolCount)
					}
					if len(res.Created) != 0 {
						t.Fatalf("round 3 created=%v, want no extra chain once the port is served", res.Created)
					}
				}
				clock.now = now.Add(16 * time.Minute)
			}
			if chainRound != 2 || firstProbeRound != 3 {
				t.Fatalf("chainRound=%d firstProbeRound=%d, want chain at 2 then service probe at 3", chainRound, firstProbeRound)
			}
			if want := len(domain.DefaultReachabilityTargets()); firstProbeCalls != want {
				t.Fatalf("first service probe calls=%d, want %d (one per reachability target)", firstProbeCalls, want)
			}
			if poolCount != 1 {
				t.Fatalf("final pool=%d, want 1", poolCount)
			}
		})
	}
}

// TestNodeAccessEmptyPortDemandPicksDemandLanding pins the empty-pool slot
// identity: the released slot must go to the landing that actually produces
// the empty-port demand, not to an earlier explicit service failure.
func TestNodeAccessEmptyPortDemandPicksDemandLanding(t *testing.T) {
	for _, target := range []domain.NodeKey{"nk_064", "nk_129"} {
		t.Run(string(target), func(t *testing.T) {
			ctx := context.Background()
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 130, 130)
			st.entries[0].Failover = &domain.EntryFailover{}
			appendDiscoverySystemPorts(st, 100)
			st.entries[0].Filter.RequiredServices = []string{"anthropic"}
			configureDiscoveryJPNodes(st, rt)
			rt.view.Services = domain.ServiceIndex{}
			rs := newReachabilityTestStore()
			seedReachabilityNode(rs, target, false)
			p := newReachabilityTestProber()
			reach := newReachabilityTestApp(t, rs, p, newReachabilityTestEngine(target), clock)
			a.Failover.SetReachability(reach.Reachability)

			poolCount := 0
			for round := 1; round <= 4; round++ {
				now := clock.now
				via := map[domain.NodeKey]int64{}
				improved := map[domain.NodeKey]bool{}
				for key, h := range st.health {
					h.CheckedAt = &now
					st.health[key] = h
					rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
					via[key] = 180
					if key == target {
						via[key] = 70
					}
					improved[key] = true
				}
				if round == 2 {
					for _, c := range st.configs {
						status := domain.ReachabilityFail
						if c.Key == target {
							status = domain.ReachabilityPass
						}
						rt.view.Services[c.Key] = domain.ServiceIndexEntry{CheckedAt: now, ExitIP: c.ExitIP, ExitCountry: "JP", Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"anthropic": status}}
					}
				}
				setDiscoveryTransitSamples(t, st, rt, now, via, improved)
				if err := a.Failover.RetestOnce(ctx); err != nil {
					t.Fatal(err)
				}
				pool, err := a.Entries.Candidates(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				poolCount = len(pool.Items)
				res, err := a.NodeAccess.Reconcile(ctx)
				if err != nil {
					t.Fatal(err)
				}
				switch round {
				case 1:
					if len(res.Created) != 64 || poolCount != 0 {
						t.Fatalf("round 1 created=%d pool=%d, want 64/0", len(res.Created), poolCount)
					}
				case 2:
					if len(res.Created) != 1 || res.Created[0] != target {
						t.Fatalf("round 2 created=%v, want only the demand landing %s", res.Created, target)
					}
					if discoveryKeySetHas(res.Created, "nk_064") && target != "nk_064" {
						t.Fatalf("round 2 created explicit-failure nk_064 instead of demand landing %s", target)
					}
					if poolCount != 0 {
						t.Fatalf("round 2 pool=%d, want 0 before the path is measured", poolCount)
					}
				case 3:
					if poolCount != 1 {
						t.Fatalf("round 3 pool=%d, want the demand landing to serve the port", poolCount)
					}
					if len(res.Created) != 0 {
						t.Fatalf("round 3 created=%v, want no further chain after the port is served", res.Created)
					}
				}
				if round == 1 {
					clock.now = now.Add(16 * time.Minute)
				} else {
					clock.now = now.Add(time.Minute)
				}
			}
			if poolCount != 1 {
				t.Fatalf("final pool=%d, want 1", poolCount)
			}
		})
	}
}

// TestNodeAccessEmptyPortsShareDemandAndKeepUnknownOut covers multiple empty
// custom ports: per-port service state is kept separately, a landing needed by
// both ports is allocated once, and an explicit failure cannot enter either
// pool.
func TestNodeAccessEmptyPortsShareDemandAndKeepUnknownOut(t *testing.T) {
	t.Run("shared_landing", func(t *testing.T) {
		ctx := context.Background()
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		st.entries[0].Failover = &domain.EntryFailover{}
		st.entries[0].Filter.RequiredServices = []string{"anthropic"}
		st.entries = append(st.entries, domain.Entry{ID: 2, Name: "jp-second", Enabled: true, Failover: &domain.EntryFailover{}, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"anthropic"}}})
		appendDiscoverySystemPorts(st, 100)
		configureDiscoveryJPNodes(st, rt)
		rt.view.Services = domain.ServiceIndex{}
		poolCounts := [2]int{}
		for round := 1; round <= 3; round++ {
			now := clock.now
			via := map[domain.NodeKey]int64{}
			improved := map[domain.NodeKey]bool{}
			for key, h := range st.health {
				h.CheckedAt = &now
				st.health[key] = h
				rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
				via[key] = 180
				if key == "nk_064" {
					via[key] = 70
				}
				improved[key] = true
			}
			if round >= 2 {
				for _, c := range st.configs {
					status := domain.ReachabilityFail
					if c.Key == "nk_064" {
						status = domain.ReachabilityPass
					}
					rt.view.Services[c.Key] = domain.ServiceIndexEntry{CheckedAt: now, ExitIP: c.ExitIP, ExitCountry: "JP", Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"anthropic": status}}
				}
			}
			setDiscoveryTransitSamples(t, st, rt, now, via, improved)
			if err := a.Failover.RetestOnce(ctx); err != nil {
				t.Fatal(err)
			}
			for i, entryID := range []int64{1, 2} {
				pool, err := a.Entries.Candidates(ctx, entryID)
				if err != nil {
					t.Fatal(err)
				}
				poolCounts[i] = len(pool.Items)
			}
			res, err := a.NodeAccess.Reconcile(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if round == 2 {
				if len(res.Created) != 1 || res.Created[0] != "nk_064" {
					t.Fatalf("round 2 created=%v, want one shared landing nk_064", res.Created)
				}
			}
			if round == 3 {
				if poolCounts != [2]int{1, 1} {
					t.Fatalf("round 3 pools=%v, want both empty ports served by the shared landing", poolCounts)
				}
				if len(res.Created) != 0 {
					t.Fatalf("round 3 created=%v, want no extra chain", res.Created)
				}
			}
			clock.now = now.Add(16 * time.Minute)
		}
		if poolCounts != [2]int{1, 1} {
			t.Fatalf("final pools=%v, want both ports served", poolCounts)
		}
	})

	t.Run("separate_services", func(t *testing.T) {
		ctx := context.Background()
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 66, 66)
		st.entries[0].Failover = &domain.EntryFailover{}
		st.entries[0].Filter.RequiredServices = []string{"openai"}
		st.entries = append(st.entries, domain.Entry{ID: 2, Name: "jp-second", Enabled: true, Failover: &domain.EntryFailover{}, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"anthropic"}}})
		appendDiscoverySystemPorts(st, 100)
		configureDiscoveryJPNodes(st, rt)
		rt.view.Services = domain.ServiceIndex{}
		poolCounts := [2]int{}
		for round := 1; round <= 3; round++ {
			now := clock.now
			via := map[domain.NodeKey]int64{}
			improved := map[domain.NodeKey]bool{}
			for key, h := range st.health {
				h.CheckedAt = &now
				st.health[key] = h
				rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
				via[key] = 180
				if key == "nk_064" || key == "nk_065" {
					via[key] = 70
				}
				improved[key] = true
			}
			if round >= 2 {
				for _, c := range st.configs {
					statuses := map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityFail, "anthropic": domain.ReachabilityFail}
					switch c.Key {
					case "nk_064":
						statuses["openai"] = domain.ReachabilityPass
					case "nk_065":
						statuses["anthropic"] = domain.ReachabilityPass
					}
					rt.view.Services[c.Key] = domain.ServiceIndexEntry{CheckedAt: now, ExitIP: c.ExitIP, ExitCountry: "JP", Fresh: true, Statuses: statuses}
				}
			}
			setDiscoveryTransitSamples(t, st, rt, now, via, improved)
			if err := a.Failover.RetestOnce(ctx); err != nil {
				t.Fatal(err)
			}
			for i, entryID := range []int64{1, 2} {
				pool, err := a.Entries.Candidates(ctx, entryID)
				if err != nil {
					t.Fatal(err)
				}
				poolCounts[i] = len(pool.Items)
			}
			res, err := a.NodeAccess.Reconcile(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if round == 2 {
				if len(res.Created) != 2 || !discoveryKeySetHas(res.Created, "nk_064") || !discoveryKeySetHas(res.Created, "nk_065") {
					t.Fatalf("round 2 created=%v, want the two per-port demand landings nk_064/nk_065", res.Created)
				}
			}
			if round == 3 {
				if poolCounts != [2]int{1, 1} {
					t.Fatalf("round 3 pools=%v, want both ports served independently", poolCounts)
				}
				if len(res.Created) != 0 {
					t.Fatalf("round 3 created=%v, want no extra chain", res.Created)
				}
			}
			clock.now = now.Add(16 * time.Minute)
		}
		if poolCounts != [2]int{1, 1} {
			t.Fatalf("final pools=%v, want both ports served", poolCounts)
		}
	})
}

// TestNodeAccessPendingServiceDemandIsLimited verifies missing service
// evidence does not turn every unknown landing into a mandatory preemption:
// at most one pending target per empty port rotates per pass.
func TestNodeAccessPendingServiceDemandIsLimited(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 130, 130)
	st.entries[0].Failover = &domain.EntryFailover{}
	appendDiscoverySystemPorts(st, 100)
	st.entries[0].Filter.RequiredServices = []string{"anthropic"}
	configureDiscoveryJPNodes(st, rt)
	rt.view.Services = domain.ServiceIndex{}
	createdByRound := map[int][]domain.NodeKey{}
	for round := 1; round <= 3; round++ {
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
			via[key] = 180
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		if err := a.Failover.RetestOnce(ctx); err != nil {
			t.Fatal(err)
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		createdByRound[round] = append([]domain.NodeKey(nil), res.Created...)
		clock.now = now.Add(16 * time.Minute)
	}
	if len(createdByRound[1]) != 64 {
		t.Fatalf("round 1 created=%d, want 64", len(createdByRound[1]))
	}
	if len(createdByRound[2]) != 1 || !discoveryKeySetHas(createdByRound[2], "nk_064") {
		t.Fatalf("round 2 created=%v, want only the first pending target nk_064", createdByRound[2])
	}
	if len(createdByRound[3]) != 1 || !discoveryKeySetHas(createdByRound[3], "nk_065") {
		t.Fatalf("round 3 created=%v, want the next pending target nk_065 (one per pass)", createdByRound[3])
	}
}

// joinedZeroSampleProber blocks the first chain-candidate probe at a
// controllable gate and then returns an infrastructure failure, so the round
// finishes without writing a sample. The waiter joins the same in-flight call.
type joinedZeroSampleProber struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (p *joinedZeroSampleProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.once.Do(func() {
		close(p.started)
		<-p.release
	})
	return ProbeOutcome{Target: target, OK: false, Error: "engine not ready"}, nil
}

// TestNodeAccessProbeOutcomeJoinedZeroSampleIsNotReused pins the manual
// measure outcome when it joins an in-flight chain probe that finishes without
// samples. Reused only says the flight was shared; it must not be reported as
// reusable sample evidence. The prober gate is the controllable sync point.
func TestNodeAccessProbeOutcomeJoinedZeroSampleIsNotReused(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	landing := nodeProbeTestLanding(t, store)
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := &joinedZeroSampleProber{started: make(chan struct{}), release: make(chan struct{})}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, NodeAccessMaxLandings: testNodeAccessMaxLandings})
	if err != nil {
		t.Fatal(err)
	}
	pauseFailoverWake(a)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		leaderDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("leader probe did not start")
	}
	type outcomeResult struct {
		out nodeAccessProbeOutcome
		err error
	}
	waiter := make(chan outcomeResult, 1)
	go func() {
		out, err := a.NodeAccess.prober(ctx, landing.LandingNodeKey)
		waiter <- outcomeResult{out: out, err: err}
	}()
	time.Sleep(20 * time.Millisecond)
	close(prober.release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader probe error: %v", err)
	}
	got := <-waiter
	if got.err != nil {
		t.Fatalf("joined probe error: %v", got.err)
	}
	if got.out.Probed || got.out.Reused {
		t.Fatalf("joined zero-sample outcome = %+v, want Probed=false Reused=false", got.out)
	}
}
