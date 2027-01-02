package app

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// manualClock is a mutable injected clock for tier/sweep tests.
type manualClock struct {
	mu sync.Mutex
	t  time.Time
}

func newManualClock(t time.Time) *manualClock { return &manualClock{t: t} }

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *manualClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// tierTestStore is a minimal in-memory Store for ProbeService quality/tier
// tests. It embeds Store (nil) so only the methods exercised by these tests
// need explicit implementations.
type tierTestStore struct {
	Store
	mu       sync.Mutex
	settings domain.Settings
	nodes    map[domain.NodeKey]domain.Node
	health   domain.HealthIndex
	profiles map[domain.NodeKey]domain.NodeProfile
	quality  map[domain.NodeKey]domain.NodeQualityState
	landings []domain.NodeAccessLanding
	events   []domain.Event
	logs     []domain.LogEntry
}

func newTierTestStore() *tierTestStore {
	return &tierTestStore{
		settings: domain.DefaultSettings(),
		nodes:    map[domain.NodeKey]domain.Node{},
		health:   domain.HealthIndex{},
		profiles: map[domain.NodeKey]domain.NodeProfile{},
		quality:  map[domain.NodeKey]domain.NodeQualityState{},
	}
}

// addNode registers a node with a present source reference (so a default sweep
// probes it unless disabled).
func (s *tierTestStore) addNode(key domain.NodeKey, disabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes[key] = domain.Node{NodeBase: domain.NodeBase{
		Key:      key,
		Name:     string(key),
		Protocol: "vless",
		Server:   string(key) + ".example",
		Port:     443,
		Country:  "JP",
		Sources:  []domain.SourceRef{{SourceID: 1, Present: true}},
		Disabled: disabled,
	}}
}

func (s *tierTestStore) setProfile(key domain.NodeKey, score int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.profiles[key] = domain.NodeProfile{
		ExitIP: "198.51.100.10",
		Purity: domain.Purity{
			Score:        score,
			Label:        domain.PurityLabel(score),
			RulesVersion: domain.DefaultPurityRulesVersion,
		},
		UpdatedAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
	}
}

func (s *tierTestStore) setHealth(key domain.NodeKey, h domain.Health) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health[key] = h
}

func (s *tierTestStore) setQuality(q domain.NodeQualityState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quality[q.NodeKey] = q
}

func (s *tierTestStore) qualityOf(key domain.NodeKey) (domain.NodeQualityState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.quality[key]
	return q, ok
}

func (s *tierTestStore) tierEvents() []domain.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.Event, 0)
	for _, e := range s.events {
		if e.Type == domain.EventNodeTierChanged {
			out = append(out, e)
		}
	}
	return out
}

func (s *tierTestStore) GetSettings(context.Context) (domain.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settings, nil
}

func (s *tierTestStore) ListNodes(ctx context.Context, filter NodeFilter, page Page) ([]domain.Node, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]domain.NodeKey, 0, len(s.nodes))
	for k := range s.nodes {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	out := make([]domain.Node, 0, len(keys))
	for _, k := range keys {
		out = append(out, s.nodeViewLocked(k))
	}
	return out, "", nil
}

func (s *tierTestStore) nodeViewLocked(key domain.NodeKey) domain.Node {
	n := s.nodes[key]
	if h, ok := s.health[key]; ok {
		n.Health = h
	} else {
		n.Health = domain.Health{}
	}
	if p, ok := s.profiles[key]; ok {
		cp := p
		n.Profile = &cp
	} else {
		n.Profile = nil
	}
	return n
}

func (s *tierTestStore) GetNode(_ context.Context, key domain.NodeKey) (domain.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.nodes[key]; !ok {
		return domain.Node{}, domain.ErrNotFound
	}
	return s.nodeViewLocked(key), nil
}

func (s *tierTestStore) GetNodeConfig(_ context.Context, key domain.NodeKey) (domain.NodeConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodes[key]
	if !ok {
		return domain.NodeConfig{}, domain.ErrNotFound
	}
	return domain.NodeConfig{
		Key: key, Name: n.Name, Protocol: n.Protocol, Server: n.Server, Port: n.Port,
		Country: n.Country, Disabled: n.Disabled,
	}, nil
}

func (s *tierTestStore) ListNodeAccessLandings(context.Context) ([]domain.NodeAccessLanding, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.NodeAccessLanding(nil), s.landings...), nil
}

func (s *tierTestStore) ListAllNodeAccessPaths(context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	return map[domain.NodeKey][]domain.NodeAccessPath{}, nil
}

func (s *tierTestStore) DeleteNodeAccessLanding(_ context.Context, landing domain.NodeKey, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.landings {
		if s.landings[i].LandingNodeKey == landing {
			s.landings = append(s.landings[:i], s.landings[i+1:]...)
			return nil
		}
	}
	return domain.ErrNotFound
}

func (s *tierTestStore) GetHealthIndex(context.Context) (domain.HealthIndex, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := domain.HealthIndex{}
	for k, v := range s.health {
		out[k] = v
	}
	return out, nil
}

func (s *tierTestStore) UpdateNodeHealth(_ context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.nodes[key]; !ok {
		return domain.Health{}, domain.ErrNotFound
	}
	h := s.health[key]
	if err := mutate(&h); err != nil {
		return domain.Health{}, err
	}
	s.health[key] = h
	return h, nil
}

func (s *tierTestStore) GetNodeProfile(_ context.Context, key domain.NodeKey) (domain.NodeProfile, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.profiles[key]
	return p, ok, nil
}

func (s *tierTestStore) PutNodeProfile(_ context.Context, key domain.NodeKey, profile domain.NodeProfile) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.nodes[key]; !ok {
		return domain.ErrNotFound
	}
	s.profiles[key] = profile
	return nil
}

func (s *tierTestStore) GetNodeQualityState(_ context.Context, key domain.NodeKey) (domain.NodeQualityState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.quality[key]
	return q, ok, nil
}

func (s *tierTestStore) ListNodeQualityStates(context.Context) ([]domain.NodeQualityState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.NodeQualityState, 0, len(s.quality))
	for _, q := range s.quality {
		out = append(out, q)
	}
	return out, nil
}

func (s *tierTestStore) SetNodeQualityState(_ context.Context, state domain.NodeQualityState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.nodes[state.NodeKey]; !ok {
		return domain.ErrNotFound
	}
	if state.Tier == 0 {
		state.Tier = domain.NodeTierNormal
	}
	if !state.Tier.Valid() {
		return domain.ErrInvalid
	}
	s.quality[state.NodeKey] = state
	return nil
}

func (s *tierTestStore) DeleteNodeQualityState(_ context.Context, key domain.NodeKey) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.quality, key)
	return nil
}

func (s *tierTestStore) AppendEvent(_ context.Context, evt domain.Event) (domain.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	evt.Seq = int64(len(s.events) + 1)
	s.events = append(s.events, evt)
	return evt, nil
}

func (s *tierTestStore) AppendLog(_ context.Context, entry domain.LogEntry) (domain.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.Seq = int64(len(s.logs) + 1)
	s.logs = append(s.logs, entry)
	return entry, nil
}

// A probe round that persists an exit profile republishes the policy snapshot
// (catalog PublishPolicyForExitChange), which reads entries, zones and node
// configs. This fake seeds none of them, so the empty reads below are what the
// tests mean; without them the embedded nil Store would panic.
func (s *tierTestStore) ListEntries(context.Context) ([]domain.Entry, error) { return nil, nil }

func (s *tierTestStore) ListZones(context.Context) ([]domain.Zone, error) { return nil, nil }

func (s *tierTestStore) ListNodeConfigs(context.Context) ([]domain.NodeConfig, error) {
	return nil, nil
}

// scriptedNodeProber returns configured outcomes per node key: thresholds and
// health transitions stay deterministic without real dialing.
type scriptedNodeProber struct {
	mu       sync.Mutex
	outcomes map[domain.NodeKey]ProbeOutcome
	calls    int
}

func newScriptedNodeProber() *scriptedNodeProber {
	return &scriptedNodeProber{outcomes: map[domain.NodeKey]ProbeOutcome{}}
}

func (p *scriptedNodeProber) setOK(key domain.NodeKey, latency int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.outcomes[key] = ProbeOutcome{OK: true, LatencyMS: latency}
}

func (p *scriptedNodeProber) setFail(key domain.NodeKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.outcomes[key] = ProbeOutcome{OK: false, Error: "timeout"}
}

func (p *scriptedNodeProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	out, ok := p.outcomes[target.NodeKey]
	if !ok {
		out = ProbeOutcome{OK: true, LatencyMS: 100}
	}
	out.Target = target
	return out, nil
}

func newTierTestApp(t *testing.T, clock Clock, store *tierTestStore, prober Prober) *App {
	t.Helper()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

// TestSweepWritesNodeQualityStateAndTierEvent verifies that a sweep persists
// quality state for every probed node, emits node.tier_changed only on a real
// transition (T3 recovery to T2), and cleans the state of disabled nodes.
func TestSweepWritesNodeQualityStateAndTierEvent(t *testing.T) {
	start := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.addNode("nk_a", false)
	store.addNode("nk_b", false)
	store.addNode("nk_c", true)
	store.setProfile("nk_a", 100)
	store.setProfile("nk_b", 100)
	// nk_b is a previously unavailable T3 node (inside its disabled_until
	// window) that now recovers.
	downUntil := start.Add(time.Hour)
	store.setHealth("nk_b", domain.Health{FailStreak: 3, DisabledUntil: &downUntil})
	store.setQuality(domain.NodeQualityState{
		NodeKey: "nk_b", Tier: domain.NodeTierT3, QualityScore: 10,
		LastTierChangeAt: &start, Reason: "health_down", UpdatedAt: start,
	})
	// nk_c is disabled and must lose its persisted tier state.
	store.setQuality(domain.NodeQualityState{
		NodeKey: "nk_c", Tier: domain.NodeTierT1, UpdatedAt: start,
	})
	prober := newScriptedNodeProber()
	prober.setOK("nk_a", 100)
	prober.setOK("nk_b", 100)
	a := newTierTestApp(t, clock, store, prober)
	ctx := context.Background()

	// A default sweep only probes nodes usable at now: the recovering T3 node
	// inside its disabled_until window is left to the ladder recovery job.
	result, err := a.Probes.Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !result.Applied || result.Total != 1 || result.Succeeded != 1 || result.Failed != 0 {
		t.Fatalf("default sweep result = %+v, want only the usable nk_a", result)
	}
	// Explicit keys force the recovering node into a round.
	result, err = a.Probes.Sweep(ctx, "nk_a", "nk_b")
	if err != nil {
		t.Fatalf("Sweep(nk_a,nk_b): %v", err)
	}
	if !result.Applied || result.Total != 2 || result.Succeeded != 2 || result.Failed != 0 {
		t.Fatalf("explicit sweep result = %+v, want both nodes", result)
	}
	qa, ok := store.qualityOf("nk_a")
	if !ok {
		t.Fatal("sweep did not persist node quality state for nk_a")
	}
	if qa.Tier != domain.NodeTierT2 {
		t.Fatalf("nk_a tier = %v, want T2 (initial)", qa.Tier)
	}
	if qa.PurityNorm != 1 || qa.BandwidthMbps != nil || qa.QualityScore < 80 {
		t.Fatalf("nk_a quality state = %+v", qa)
	}
	if qa.LastProbeAt == nil || !qa.LastProbeAt.Equal(start) {
		t.Fatalf("nk_a last_probe_at = %v, want %v", qa.LastProbeAt, start)
	}
	qb, ok := store.qualityOf("nk_b")
	if !ok {
		t.Fatal("sweep did not persist node quality state for nk_b")
	}
	if qb.Tier != domain.NodeTierT2 || qb.Reason != "recovered" {
		t.Fatalf("nk_b tier/reason = %v/%q, want T2/recovered", qb.Tier, qb.Reason)
	}
	if _, ok := store.qualityOf("nk_c"); ok {
		t.Fatal("disabled node quality state was not cleaned")
	}
	events := store.tierEvents()
	if len(events) != 1 {
		t.Fatalf("tier events = %d, want 1", len(events))
	}
	evt := events[0]
	if evt.Data["node_key"] != "nk_b" || evt.Data["old_tier"] != 3 || evt.Data["new_tier"] != 2 {
		t.Fatalf("tier event data = %+v", evt.Data)
	}
	if evt.Data["reason"] != "recovered" {
		t.Fatalf("tier event reason = %v", evt.Data["reason"])
	}
	if _, ok := evt.Data["metrics"].(map[string]any); !ok {
		t.Fatalf("tier event missing metrics snapshot: %+v", evt.Data)
	}
	// Node health itself must remain the normal applied outcome: nk_a healthy,
	// nk_b recovered from down by the success.
	if h := store.health["nk_a"]; h.StateAt(clock.Now()) != domain.HealthHealthy || h.FailStreak != 0 {
		t.Fatalf("nk_a health = %+v", h)
	}
	if h := store.health["nk_b"]; h.StateAt(clock.Now()) != domain.HealthHealthy || h.FailStreak != 0 || h.LatencyMS == nil || *h.LatencyMS != 100 {
		t.Fatalf("nk_b health = %+v", h)
	}
}

// TestSweepSuspectRoundDoesNotWriteQualityState keeps the existing suspect
// sweep rule: a suspicious failure rate applies nothing, including tier state.
func TestSweepSuspectRoundDoesNotWriteQualityState(t *testing.T) {
	start := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	prober := newScriptedNodeProber()
	keys := []domain.NodeKey{"nk_1", "nk_2", "nk_3", "nk_4", "nk_5"}
	for _, k := range keys {
		store.addNode(k, false)
		store.setProfile(k, 100)
		prober.setFail(k)
	}
	a := newTierTestApp(t, clock, store, prober)
	result, err := a.Probes.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !result.Suspect || result.Applied {
		t.Fatalf("sweep result = %+v, want suspect and not applied", result)
	}
	if len(store.quality) != 0 {
		t.Fatalf("suspect sweep wrote quality states: %+v", store.quality)
	}
	if ev := store.tierEvents(); len(ev) != 0 {
		t.Fatalf("suspect sweep emitted tier change: %+v", ev)
	}
	if len(store.health) != 0 {
		t.Fatalf("suspect sweep changed health: %+v", store.health)
	}
}

func TestSweepHealthyStatesUnchanged(t *testing.T) {
	start := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.addNode("nk_a", false)
	store.setProfile("nk_a", 90)
	prober := newScriptedNodeProber()
	prober.setOK("nk_a", 120)
	a := newTierTestApp(t, clock, store, prober)
	result, err := a.Probes.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !result.Applied || result.Succeeded != 1 || result.Failed != 0 {
		t.Fatalf("sweep result = %+v", result)
	}
	h := store.health["nk_a"]
	if h.StateAt(clock.Now()) != domain.HealthHealthy || h.FailStreak != 0 || h.LatencyMS == nil || *h.LatencyMS != 120 {
		t.Fatalf("health = %+v", h)
	}
	if h.CheckedAt == nil || !h.CheckedAt.Equal(start) {
		t.Fatalf("checked_at = %v, want %v", h.CheckedAt, start)
	}
	if q, ok := store.qualityOf("nk_a"); !ok || q.Tier != domain.NodeTierT2 {
		t.Fatalf("quality = %+v ok=%v", q, ok)
	}
}
