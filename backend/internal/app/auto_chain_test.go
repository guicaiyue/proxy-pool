package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type fakeProber struct {
	mu        sync.Mutex
	latencies map[string]int64
	failing   map[string]bool
	calls     []ProbeTarget
}

func (p *fakeProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, target)
	if p.failing[target.Tag] {
		return ProbeOutcome{Target: target, OK: false, Error: "timeout", At: time.Now().UTC()}, nil
	}
	lat := int64(100)
	if v, ok := p.latencies[target.Tag]; ok {
		lat = v
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: lat, At: time.Now().UTC()}, nil
}

func (p *fakeProber) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

func autoTestConfigs() []domain.NodeConfig {
	return []domain.NodeConfig{
		{Key: "nk_a", Name: "a", Protocol: "vless", Server: "a.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}},
		{Key: "nk_b", Name: "b", Protocol: "vless", Server: "b.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}},
		{Key: "nk_c", Name: "c", Protocol: "trojan", Server: "c.example", Port: 443, Country: "US", SourceIDs: []int64{2}, Tags: []string{"other"}},
	}
}

func TestBuildAutoChainCandidatesConstraintsAndDeterminism(t *testing.T) {
	configs := autoTestConfigs()
	health := domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, LatencyMS: int64Ptr(80)},
		"nk_b": {State: domain.HealthHealthy, LatencyMS: int64Ptr(120)},
	}
	chain := domain.Chain{
		ID:             1,
		Name:           "auto",
		Enabled:        true,
		Mode:           domain.ChainModeAuto,
		Filter:         domain.Filter{Countries: []string{"jp"}, Protocols: []string{"vless"}, SourceIDs: []int64{1}, Tags: []string{"edge"}},
		MinHops:        1,
		MaxHops:        2,
		CandidateLimit: 4,
	}
	cands := buildAutoChainCandidates(chain, configs, health)
	if len(cands) != 4 {
		t.Fatalf("candidates = %d, want 4", len(cands))
	}
	for i, c := range cands {
		if c.Slot != i || !c.Active || c.PathKey == "" {
			t.Fatalf("candidate %d = %+v", i, c)
		}
		if len(c.Hops) < 1 || len(c.Hops) > 2 {
			t.Fatalf("candidate hops = %v", c.Hops)
		}
		seen := map[domain.NodeKey]bool{}
		for _, h := range c.Hops {
			if h != "nk_a" && h != "nk_b" {
				t.Fatalf("filtered node included: %v", c.Hops)
			}
			if seen[h] {
				t.Fatalf("duplicate hop: %v", c.Hops)
			}
			seen[h] = true
		}
	}
	if len(cands[0].Hops) != 1 || cands[0].Hops[0] != "nk_a" {
		t.Fatalf("first candidate = %v, want [nk_a]", cands[0].Hops)
	}

	// Input order must not change the deterministic candidate list.
	rev := append([]domain.NodeConfig(nil), configs...)
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	cands2 := buildAutoChainCandidates(chain, rev, health)
	if len(cands2) != len(cands) {
		t.Fatalf("reversed candidates = %d", len(cands2))
	}
	for i := range cands {
		if cands[i].PathKey != cands2[i].PathKey || !sameAutoChainHops(cands[i].Hops, cands2[i].Hops) {
			t.Fatalf("candidate %d not deterministic: %v vs %v", i, cands[i].Hops, cands2[i].Hops)
		}
	}

	// Two-hop-only constraint.
	chain.MinHops = 2
	chain.MaxHops = 2
	chain.CandidateLimit = 8
	twoHop := buildAutoChainCandidates(chain, configs, health)
	if len(twoHop) == 0 {
		t.Fatal("expected two-hop candidates")
	}
	for _, c := range twoHop {
		if len(c.Hops) != 2 || c.Hops[0] == c.Hops[1] {
			t.Fatalf("two-hop candidate = %v", c.Hops)
		}
	}

	// No matching nodes: empty candidate list, never an error/panic.
	chain.Filter = domain.Filter{Countries: []string{"zz"}}
	if got := buildAutoChainCandidates(chain, configs, health); len(got) != 0 {
		t.Fatalf("no-match candidates = %+v", got)
	}
}

func TestAutoChainCreateUpdateAndCatalogSelection(t *testing.T) {
	store := newMemStore()
	store.configs = autoTestConfigs()
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(80)}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(120)}
	engine := &fakeEngine{}
	a := newTestApp(t, store, engine)
	ctx := context.Background()

	created, err := a.Chains.Create(ctx, ChainInput{
		Name:           "auto",
		Enabled:        true,
		Mode:           domain.ChainModeAuto,
		Filter:         domain.Filter{Countries: []string{"jp"}},
		MinHops:        1,
		MaxHops:        2,
		CandidateLimit: 4,
	})
	if err != nil {
		t.Fatalf("Create auto chain: %v", err)
	}
	if created.Mode != domain.ChainModeAuto || len(created.Hops) != 1 || created.Hops[0] != "nk_a" {
		t.Fatalf("created auto chain = %+v", created)
	}
	cands, err := a.Chains.ListCandidates(ctx, created.ID)
	if err != nil || len(cands) != 4 {
		t.Fatalf("ListCandidates = %+v, %v", cands, err)
	}
	if len(created.Candidates) != 4 {
		t.Fatalf("created candidates not populated: %+v", created.Candidates)
	}

	got, err := a.Chains.Get(ctx, created.ID)
	if err != nil || len(got.Hops) != 1 || got.Hops[0] != "nk_a" {
		t.Fatalf("Get auto chain = %+v, %v", got, err)
	}
	list, err := a.Chains.List(ctx)
	if err != nil || len(list) != 1 || len(list[0].Hops) != 1 || list[0].Hops[0] != "nk_a" {
		t.Fatalf("List auto chain = %+v, %v", list, err)
	}
	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil || len(policy.Chains) != 1 || len(policy.Chains[0].Candidates) != 4 {
		t.Fatalf("policy candidates = %+v, %v", policy.Chains, err)
	}
	view, err := a.Catalog.Snapshot(ctx)
	if err != nil || len(view.Chains) != 1 || len(view.Chains[0].Hops) != 1 || view.Chains[0].Hops[0] != "nk_a" {
		t.Fatalf("snapshot selected hops = %+v, %v", view.Chains, err)
	}

	// Updating the filter to an empty result replaces candidates with none and
	// leaves the auto chain unavailable (no stale candidates).
	maxHops := 1
	updated, err := a.Chains.Update(ctx, created.ID, created.Revision, ChainPatch{MaxHops: &maxHops})
	if err != nil {
		t.Fatalf("Update auto chain: %v", err)
	}
	if len(updated.Candidates) != 2 {
		t.Fatalf("max_hops=1 candidates = %d, want 2", len(updated.Candidates))
	}
	// Fixed chain behavior is unchanged and does not generate candidates.
	fixed, err := a.Chains.Create(ctx, ChainInput{Name: "fixed", Enabled: true, Hops: []domain.NodeKey{"nk_a"}})
	if err != nil {
		t.Fatalf("Create fixed chain: %v", err)
	}
	if fixed.Mode != domain.ChainModeFixed || len(fixed.Candidates) != 0 {
		t.Fatalf("fixed chain = %+v", fixed)
	}
	if got, err := a.Chains.ListCandidates(ctx, fixed.ID); err != nil || len(got) != 0 {
		t.Fatalf("fixed chain candidates = %+v, %v", got, err)
	}
}

func TestProbeAutoChainUpdatesStatsSlowVsDown(t *testing.T) {
	store := newMemStore()
	store.configs = autoTestConfigs()
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(80)}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(120)}
	prober := &fakeProber{latencies: map[string]int64{}, failing: map[string]bool{}}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	chain, err := a.Chains.Create(ctx, ChainInput{
		Name:           "auto-probe",
		Enabled:        true,
		Mode:           domain.ChainModeAuto,
		MinHops:        1,
		MaxHops:        1,
		CandidateLimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	cands, err := a.Chains.ListCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 2 {
		t.Fatalf("candidates = %+v, %v", cands, err)
	}
	tagA := domain.AutoChainTerminalTag(chain.ID, cands[0].Slot, len(cands[0].Hops))
	tagB := domain.AutoChainTerminalTag(chain.ID, cands[1].Slot, len(cands[1].Hops))
	prober.latencies[tagA] = 90
	prober.latencies[tagB] = 250

	health, err := a.Probes.ProbeChain(ctx, chain.ID)
	if err != nil {
		t.Fatalf("ProbeAutoChain: %v", err)
	}
	if health.State != domain.HealthHealthy {
		t.Fatalf("aggregate health = %+v", health)
	}
	if prober.callCount() != 2 {
		t.Fatalf("candidate probe calls = %d, want 2", prober.callCount())
	}
	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if idx[cands[0].PathKey].SuccessCount != 1 || idx[cands[0].PathKey].EWMAms != 90 {
		t.Fatalf("candidate A health = %+v", idx[cands[0].PathKey])
	}
	if idx[cands[1].PathKey].SuccessCount != 1 || idx[cands[1].PathKey].EWMAms != 250 {
		t.Fatalf("candidate B health = %+v", idx[cands[1].PathKey])
	}

	// One timeout: degraded, still listed, not down yet.
	prober.failing[tagA] = true
	if _, err := a.Probes.ProbeAutoChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	idx, _ = store.GetChainCandidateHealth(ctx, chain.ID)
	if h := idx[cands[0].PathKey]; h.State != domain.HealthDegraded || h.ConsecutiveFailures != 1 {
		t.Fatalf("after one timeout = %+v", h)
	}
	if listed, _ := a.Chains.ListCandidates(ctx, chain.ID); len(listed) != 2 {
		t.Fatalf("candidate removed after timeout: %+v", listed)
	}

	// Three consecutive timeouts reach the existing down_after threshold.
	for i := 0; i < 2; i++ {
		if _, err := a.Probes.ProbeAutoChain(ctx, chain.ID); err != nil {
			t.Fatal(err)
		}
	}
	idx, _ = store.GetChainCandidateHealth(ctx, chain.ID)
	if h := idx[cands[0].PathKey]; h.State != domain.HealthDown || h.ConsecutiveFailures != 3 {
		t.Fatalf("after three timeouts = %+v", h)
	}
	if listed, _ := a.Chains.ListCandidates(ctx, chain.ID); len(listed) != 2 {
		t.Fatalf("candidate removed after down: %+v", listed)
	}

	// A success recovers the candidate and resets the failure streak.
	delete(prober.failing, tagA)
	if _, err := a.Probes.ProbeAutoChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	idx, _ = store.GetChainCandidateHealth(ctx, chain.ID)
	if h := idx[cands[0].PathKey]; h.State != domain.HealthHealthy || h.ConsecutiveFailures != 0 {
		t.Fatalf("after recovery = %+v", h)
	}
}

func TestSweepRunsAutoChainCandidatesWithoutNodes(t *testing.T) {
	store := newMemStore()
	store.configs = autoTestConfigs()
	prober := &fakeProber{latencies: map[string]int64{}, failing: map[string]bool{}}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	chain, err := a.Chains.Create(ctx, ChainInput{
		Name:           "auto-sweep",
		Enabled:        true,
		Mode:           domain.ChainModeAuto,
		MinHops:        1,
		MaxHops:        1,
		CandidateLimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := a.Probes.Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !result.Applied || result.Total != 0 {
		t.Fatalf("sweep result = %+v", result)
	}
	if prober.callCount() != 2 {
		t.Fatalf("sweep candidate calls = %d, want 2", prober.callCount())
	}
	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(idx) != 2 {
		t.Fatalf("sweep candidate health = %+v", idx)
	}
}

func TestSettingsAutoChainToleranceWhitelist(t *testing.T) {
	store := newMemStore()
	store.settings.Revision = "set_1"
	a := newTestApp(t, store, &fakeEngine{})
	ctx := context.Background()
	updated, err := a.Settings.Patch(ctx, "set_1", map[string]any{"auto_chain_tolerance_ms": 75})
	if err != nil {
		t.Fatalf("patch auto_chain_tolerance_ms: %v", err)
	}
	if updated.AutoChainToleranceMS != 75 {
		t.Fatalf("auto tolerance = %d", updated.AutoChainToleranceMS)
	}
	if _, err := a.Settings.Patch(ctx, updated.Revision, map[string]any{"auto_chain_tolerance_ms": 6000}); err == nil {
		t.Fatal("out-of-range auto_chain_tolerance_ms accepted")
	}
}

func int64Ptr(v int64) *int64 { return &v }

func TestApplyChainCandidateProbeSamplesAndP95(t *testing.T) {
	policy := domain.DefaultProbePolicy()
	base := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)

	var h domain.ChainCandidateHealth
	for i := 1; i <= 20; i++ {
		h = applyChainCandidateProbe(h, ProbeOutcome{OK: true, LatencyMS: int64(i)}, base.Add(time.Duration(i)*time.Second), policy)
	}
	if len(h.RecentSamples) != domain.ChainCandidateSampleWindow {
		t.Fatalf("recent samples = %d, want %d", len(h.RecentSamples), domain.ChainCandidateSampleWindow)
	}
	if h.RecentSamples[0].LatencyMS != 1 || h.RecentSamples[19].LatencyMS != 20 {
		t.Fatalf("sample window = %+v .. %+v", h.RecentSamples[0], h.RecentSamples[19])
	}
	// Nearest-rank p95 of 1..20 is the 19th smallest value.
	if h.P95ms != 19 {
		t.Fatalf("p95 = %v, want 19 (nearest-rank of 1..20)", h.P95ms)
	}
	if h.SuccessCount != 20 || h.SampleCount != 20 || h.State != domain.HealthHealthy {
		t.Fatalf("health after 20 successes = %+v", h)
	}

	// The 21st success drops the oldest sample.
	h = applyChainCandidateProbe(h, ProbeOutcome{OK: true, LatencyMS: 100}, base.Add(21*time.Second), policy)
	if len(h.RecentSamples) != 20 || h.RecentSamples[0].LatencyMS != 2 || h.RecentSamples[19].LatencyMS != 100 {
		t.Fatalf("window after truncation = %+v", h.RecentSamples)
	}
	// Sorted 2..20 + 100: 19th smallest is 20.
	if h.P95ms != 20 {
		t.Fatalf("p95 after truncation = %v, want 20", h.P95ms)
	}

	// Fewer than 5 successes: p95 is 0; failures are kept in the window and do
	// not update EWMA.
	var short domain.ChainCandidateHealth
	for i := 0; i < 4; i++ {
		short = applyChainCandidateProbe(short, ProbeOutcome{OK: true, LatencyMS: 50}, base, policy)
	}
	if short.P95ms != 0 {
		t.Fatalf("p95 with 4 successes = %v, want 0", short.P95ms)
	}
	ewmaBefore := short.EWMAms
	short = applyChainCandidateProbe(short, ProbeOutcome{OK: false, Error: "timeout"}, base.Add(time.Second), policy)
	if short.EWMAms != ewmaBefore {
		t.Fatalf("failure changed EWMA: %v -> %v", ewmaBefore, short.EWMAms)
	}
	if len(short.RecentSamples) != 5 || short.RecentSamples[4].OK || short.RecentSamples[4].LatencyMS != 0 {
		t.Fatalf("failure sample not recorded: %+v", short.RecentSamples)
	}
	if short.P95ms != 0 {
		t.Fatalf("p95 with 4 successes + 1 failure = %v, want 0", short.P95ms)
	}
	if short.State != domain.HealthDegraded {
		t.Fatalf("state after one failure = %q", short.State)
	}

	// A 5th success computes a real p95 over successful samples only.
	short = applyChainCandidateProbe(short, ProbeOutcome{OK: true, LatencyMS: 80}, base.Add(2*time.Second), policy)
	if short.P95ms != 80 {
		t.Fatalf("p95 with 5 successes [50x4,80] = %v, want 80", short.P95ms)
	}
}

func autoChainSwitchEvents(store *memStore) []domain.Event {
	store.mu.Lock()
	defer store.mu.Unlock()
	out := make([]domain.Event, 0)
	for _, e := range store.events {
		if e.Type == domain.EventChainAutoSwitched {
			out = append(out, e)
		}
	}
	return out
}

func TestProbeAutoChainPublishesSwitchEvent(t *testing.T) {
	store := newMemStore()
	store.configs = autoTestConfigs()
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(80)}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(120)}
	prober := &fakeProber{latencies: map[string]int64{}, failing: map[string]bool{}}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	chain, err := a.Chains.Create(ctx, ChainInput{
		Name:           "auto-switch",
		Enabled:        true,
		Mode:           domain.ChainModeAuto,
		Filter:         domain.Filter{Countries: []string{"jp"}},
		MinHops:        1,
		MaxHops:        1,
		CandidateLimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	cands, err := a.Chains.ListCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 2 {
		t.Fatalf("candidates = %+v, %v", cands, err)
	}
	tagSlow := domain.AutoChainTerminalTag(chain.ID, cands[0].Slot, len(cands[0].Hops))
	tagFast := domain.AutoChainTerminalTag(chain.ID, cands[1].Slot, len(cands[1].Hops))
	prober.latencies[tagSlow] = 220
	prober.latencies[tagFast] = 60

	if _, err := a.Probes.ProbeChain(ctx, chain.ID); err != nil {
		t.Fatalf("ProbeChain: %v", err)
	}
	events := autoChainSwitchEvents(store)
	if len(events) != 1 {
		t.Fatalf("chain.auto_switched events = %d, want 1", len(events))
	}
	evt := events[0]
	if evt.Seq == 0 || !evt.At.Equal(clock.now) {
		t.Fatalf("event envelope = %+v", evt)
	}
	data := evt.Data
	if data["chain_id"] != chain.ID {
		t.Fatalf("event chain_id = %v, want %d", data["chain_id"], chain.ID)
	}
	oldHops, ok := data["old_hops"].([]string)
	if !ok || len(oldHops) != 1 || oldHops[0] != string(cands[0].Hops[0]) {
		t.Fatalf("event old_hops = %#v", data["old_hops"])
	}
	newHops, ok := data["new_hops"].([]string)
	if !ok || len(newHops) != 1 || newHops[0] != string(cands[1].Hops[0]) {
		t.Fatalf("event new_hops = %#v", data["new_hops"])
	}
	if data["old_state"] != string(domain.HealthUnknown) || data["new_state"] != string(domain.HealthHealthy) {
		t.Fatalf("event states = %v -> %v", data["old_state"], data["new_state"])
	}
	if data["old_path_key"] != cands[0].PathKey || data["new_path_key"] != cands[1].PathKey {
		t.Fatalf("event path keys = %v -> %v", data["old_path_key"], data["new_path_key"])
	}
	if data["old_slot"] != cands[0].Slot || data["new_slot"] != cands[1].Slot {
		t.Fatalf("event slots = %v -> %v", data["old_slot"], data["new_slot"])
	}

	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cands {
		h := idx[c.PathKey]
		if len(h.RecentSamples) != 1 || !h.RecentSamples[0].OK || h.RecentSamples[0].LatencyMS == 0 {
			t.Fatalf("candidate %s samples after probe = %+v", c.PathKey, h.RecentSamples)
		}
	}

	// A second probe with unchanged latencies keeps the same path: no event.
	if _, err := a.Probes.ProbeChain(ctx, chain.ID); err != nil {
		t.Fatalf("second ProbeChain: %v", err)
	}
	if got := autoChainSwitchEvents(store); len(got) != 1 {
		t.Fatalf("chain.auto_switched events after stable probe = %d, want 1", len(got))
	}
	idx, err = store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if h := idx[cands[0].PathKey]; len(h.RecentSamples) != 2 || h.P95ms != 0 {
		t.Fatalf("candidate samples after second probe = %+v p95=%v", h.RecentSamples, h.P95ms)
	}
}

type failingEventBus struct{ noopBus }

func (failingEventBus) Publish(context.Context, domain.Event) error {
	return errors.New("publish failed")
}

func TestProbeAutoChainIgnoresEventPublishFailure(t *testing.T) {
	store := newMemStore()
	store.configs = autoTestConfigs()
	prober := &fakeProber{latencies: map[string]int64{}, failing: map[string]bool{}}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}, Bus: failingEventBus{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	chain, err := a.Chains.Create(ctx, ChainInput{
		Name:           "auto-switch-bus-fail",
		Enabled:        true,
		Mode:           domain.ChainModeAuto,
		Filter:         domain.Filter{Countries: []string{"jp"}},
		MinHops:        1,
		MaxHops:        1,
		CandidateLimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	cands, err := a.Chains.ListCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 2 {
		t.Fatalf("candidates = %+v, %v", cands, err)
	}
	prober.latencies[domain.AutoChainTerminalTag(chain.ID, cands[0].Slot, len(cands[0].Hops))] = 220
	prober.latencies[domain.AutoChainTerminalTag(chain.ID, cands[1].Slot, len(cands[1].Hops))] = 60
	health, err := a.Probes.ProbeChain(ctx, chain.ID)
	if err != nil {
		t.Fatalf("ProbeChain with failing event bus: %v", err)
	}
	if health.State != domain.HealthHealthy {
		t.Fatalf("aggregate health = %+v", health)
	}
}

type fakeScheduler struct {
	probeIntervals          []time.Duration
	autoChainProbeIntervals []time.Duration
}

func (f *fakeScheduler) EnsureSource(domain.Source) error { return nil }
func (f *fakeScheduler) RemoveSource(int64) error         { return nil }
func (f *fakeScheduler) EnsureProbe(d time.Duration) error {
	f.probeIntervals = append(f.probeIntervals, d)
	return nil
}
func (f *fakeScheduler) EnsureAutoChainProbe(d time.Duration) error {
	f.autoChainProbeIntervals = append(f.autoChainProbeIntervals, d)
	return nil
}
func (f *fakeScheduler) Start(context.Context) error { return nil }
func (f *fakeScheduler) Stop(context.Context) error  { return nil }

func TestSettingsAutoChainProbeIntervalPatch(t *testing.T) {
	store := newMemStore()
	store.settings.Revision = "set_1"
	sched := &fakeScheduler{}
	a, err := New(Deps{
		Clock:     &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)},
		Store:     store,
		Scheduler: sched,
		Engine:    &fakeEngine{},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	updated, err := a.Settings.Patch(ctx, "set_1", map[string]any{"auto_chain_probe_interval_s": 600})
	if err != nil {
		t.Fatalf("patch auto_chain_probe_interval_s: %v", err)
	}
	if updated.AutoChainProbeIntervalS != 600 {
		t.Fatalf("auto_chain_probe_interval_s = %d, want 600", updated.AutoChainProbeIntervalS)
	}
	if len(sched.autoChainProbeIntervals) != 1 || sched.autoChainProbeIntervals[0] != 600*time.Second {
		t.Fatalf("EnsureAutoChainProbe calls = %v, want [10m0s]", sched.autoChainProbeIntervals)
	}
	for _, bad := range []any{86401, -1, "600"} {
		if _, err := a.Settings.Patch(ctx, updated.Revision, map[string]any{"auto_chain_probe_interval_s": bad}); err == nil {
			t.Fatalf("auto_chain_probe_interval_s=%v accepted", bad)
		}
	}
	// 0 disables the independent job; the scheduler is notified to fall back.
	if _, err := a.Settings.Patch(ctx, updated.Revision, map[string]any{"auto_chain_probe_interval_s": 0}); err != nil {
		t.Fatalf("patch auto_chain_probe_interval_s=0: %v", err)
	}
	if len(sched.autoChainProbeIntervals) != 2 || sched.autoChainProbeIntervals[1] != 0 {
		t.Fatalf("EnsureAutoChainProbe calls after 0 = %v", sched.autoChainProbeIntervals)
	}
}
