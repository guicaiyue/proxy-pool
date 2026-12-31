package app

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// sweepDirectStore wraps memStore with ListNodes/UpdateNodeHealth so Sweep can
// run against memStore, plus counters and error injection on path writes.
type sweepDirectStore struct {
	*memStore
	sweepNodes []domain.Node

	listLandingsN atomic.Int32
	listAllPathsN atomic.Int32
	listPathsN    atomic.Int32
	getLandingN   atomic.Int32
	batchWriteN   atomic.Int32

	injMu   sync.Mutex
	batchEr error
}

func (s *sweepDirectStore) ListNodes(_ context.Context, _ NodeFilter, _ Page) ([]domain.Node, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.Node, 0, len(s.sweepNodes))
	for _, n := range s.sweepNodes {
		cp := n
		if h, ok := s.health[n.Key]; ok {
			cp.Health = h
		}
		out = append(out, cp)
	}
	return out, "", nil
}

func (s *sweepDirectStore) GetNode(_ context.Context, key domain.NodeKey) (domain.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.sweepNodes {
		if n.Key == key {
			cp := n
			if h, ok := s.health[key]; ok {
				cp.Health = h
			}
			return cp, nil
		}
	}
	for _, cfg := range s.configs {
		if cfg.Key == key {
			return domain.Node{NodeBase: domain.NodeBase{
				Key: cfg.Key, Name: cfg.Name, Protocol: cfg.Protocol, Server: cfg.Server, Port: cfg.Port, Disabled: cfg.Disabled,
			}}, nil
		}
	}
	return domain.Node{}, domain.ErrNotFound
}

func (s *sweepDirectStore) UpdateNodeHealth(_ context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.health[key]
	if !ok {
		h = domain.Health{State: domain.HealthUnknown}
	}
	if err := mutate(&h); err != nil {
		return domain.Health{}, err
	}
	if s.health == nil {
		s.health = domain.HealthIndex{}
	}
	s.health[key] = h
	return h, nil
}

func (s *sweepDirectStore) PutNodeProfile(context.Context, domain.NodeKey, domain.NodeProfile) error {
	return nil
}

func (s *sweepDirectStore) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	s.listLandingsN.Add(1)
	return s.memStore.ListNodeAccessLandings(ctx)
}

func (s *sweepDirectStore) ListAllNodeAccessPaths(ctx context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	s.listAllPathsN.Add(1)
	return s.memStore.ListAllNodeAccessPaths(ctx)
}

func (s *sweepDirectStore) ListNodeAccessPaths(ctx context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	s.listPathsN.Add(1)
	return s.memStore.ListNodeAccessPaths(ctx, landing)
}

func (s *sweepDirectStore) GetNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.NodeAccessLanding, error) {
	s.getLandingN.Add(1)
	return s.memStore.GetNodeAccessLanding(ctx, landing)
}

func (s *sweepDirectStore) setBatchErr(err error) {
	s.injMu.Lock()
	s.batchEr = err
	s.injMu.Unlock()
}

func (s *sweepDirectStore) SetNodeAccessPathHealthBatch(ctx context.Context, landing domain.NodeKey, health map[string]domain.NodeAccessPathHealth) error {
	s.batchWriteN.Add(1)
	s.injMu.Lock()
	err := s.batchEr
	s.injMu.Unlock()
	if err != nil {
		return err
	}
	return s.memStore.SetNodeAccessPathHealthBatch(ctx, landing, health)
}

type sweepDirectProberScript struct {
	out ProbeOutcome
	err error
}

// sweepDirectProber is a mutex-guarded prober keyed by node key for node probes
// and by target tag for path probes.
type sweepDirectProber struct {
	mu      sync.Mutex
	byNode  map[domain.NodeKey]sweepDirectProberScript
	defNode sweepDirectProberScript
	byTag   map[string]ProbeOutcome
	onCall  func(target ProbeTarget) // called under p.mu, for counters only
}

func newSweepDirectProber() *sweepDirectProber {
	return &sweepDirectProber{
		byNode: map[domain.NodeKey]sweepDirectProberScript{},
		byTag:  map[string]ProbeOutcome{},
		defNode: sweepDirectProberScript{out: ProbeOutcome{
			OK: true, LatencyMS: 120, LatencyTargetIndex: 1, LatencyURL: "https://hb1.example/204",
		}},
	}
}

func (p *sweepDirectProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.onCall != nil {
		p.onCall(target)
	}
	if target.Kind == ProbeTargetNode {
		sc, ok := p.byNode[target.NodeKey]
		if !ok {
			sc = p.defNode
		}
		out := sc.out
		out.Target = target
		return out, sc.err
	}
	if out, ok := p.byTag[target.Tag]; ok {
		out.Target = target
		return out, nil
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 110, LatencyTargetIndex: 1, LatencyURL: "https://hb1.example/204"}, nil
}

type sweepDirectChain struct {
	landing    domain.NodeKey
	paths      []domain.NodeAccessPath
	direct     domain.NodeAccessPath
	relayTags  []string
	relayCands []domain.NodeAccessPath
}

type sweepDirectFixture struct {
	store  *sweepDirectStore
	prober *sweepDirectProber
	app    *App
	clock  *fixedClock
	u1     string
	u2     string
	chains []sweepDirectChain
}

func newSweepDirectFixture(t *testing.T, count int, engine EngineRuntime, bus EventBus) *sweepDirectFixture {
	t.Helper()
	ctx := context.Background()
	base := newMemStore()
	base.settings.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
	base.settings.ProbeTimeoutMS = 8000
	store := &sweepDirectStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)}
	start := clock.now
	prober := newSweepDirectProber()
	deps := Deps{
		Clock: clock, Store: store, Prober: prober,
		Engine:                engine,
		Bus:                   bus,
		NodeAccessMaxLandings: testNodeAccessMaxLandings,
	}
	a, err := New(deps)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)

	f := &sweepDirectFixture{store: store, prober: prober, app: a, clock: clock, u1: base.settings.ProbeLatencyURLs[0], u2: base.settings.ProbeLatencyURLs[1]}
	for i := 0; i < count; i++ {
		landing := domain.NodeKey(fmt.Sprintf("nk_landing_%d", i))
		r1 := domain.NodeKey(fmt.Sprintf("nk_relay_%d_a", i))
		r2 := domain.NodeKey(fmt.Sprintf("nk_relay_%d_b", i))
		r3 := domain.NodeKey(fmt.Sprintf("nk_relay_%d_c", i))
		for j, key := range []domain.NodeKey{landing, r1, r2, r3} {
			base.configs = append(base.configs, domain.NodeConfig{
				Key: key, Name: string(key), Protocol: "socks5", Server: "127.0.0.1", Port: 20000 + i*10 + j,
			})
			base.health[key] = domain.Health{State: domain.HealthHealthy}
		}
		base.quality[landing] = domain.NodeQualityState{NodeKey: landing, Tier: domain.NodeTierNormal}
		store.sweepNodes = append(store.sweepNodes, domain.Node{
			NodeBase: domain.NodeBase{
				Key: landing, Name: string(landing), Protocol: "socks5", Server: "127.0.0.1", Port: 20000 + i*10,
				Sources: []domain.SourceRef{{SourceID: 1, Present: true}},
			},
		})
		hopsList := [][]domain.NodeKey{
			{landing},
			{r1, landing},
			{r2, landing},
			{r3, landing},
		}
		paths := make([]domain.NodeAccessPath, 0, len(hopsList))
		for _, hops := range hopsList {
			paths = append(paths, testPath(landing, hops...))
		}
		if _, err := base.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, start, func(domain.NodeAccessLanding) []domain.NodeAccessPath {
			return paths
		}); err != nil {
			t.Fatalf("CreateNodeAccessLandingWithPaths %d: %v", i, err)
		}
		listed, err := base.ListNodeAccessPaths(ctx, landing)
		if err != nil || len(listed) != 4 {
			t.Fatalf("listed paths %d: %v len=%d", i, err, len(listed))
		}
		sd := sweepDirectChain{landing: landing, paths: listed, direct: listed[0]}
		for _, c := range listed[1:] {
			sd.relayCands = append(sd.relayCands, c)
			sd.relayTags = append(sd.relayTags, c.Tag)
		}
		if sd.direct.Tag != "n:"+string(landing) {
			t.Fatalf("direct path tag = %q, want literal n:%s", sd.direct.Tag, landing)
		}
		f.chains = append(f.chains, sd)
	}
	return f
}

func (f *sweepDirectFixture) directHealth(t *testing.T, chainIdx int) (domain.NodeAccessPathHealth, bool) {
	t.Helper()
	idx, err := f.store.GetNodeAccessPathHealth(context.Background(), f.chains[chainIdx].landing)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return domain.NodeAccessPathHealth{}, false
		}
		t.Fatalf("GetNodeAccessPathHealth: %v", err)
	}
	h, ok := idx[f.chains[chainIdx].direct.Tag]
	return h, ok
}

func (f *sweepDirectFixture) setDirectHealth(t *testing.T, chainIdx int, h domain.NodeAccessPathHealth) {
	t.Helper()
	if err := f.store.SetNodeAccessPathHealth(context.Background(), f.chains[chainIdx].landing, f.chains[chainIdx].direct.Tag, h); err != nil {
		t.Fatalf("SetNodeAccessPathHealth: %v", err)
	}
}

func lastTierRoundSummary(t *testing.T, store *memStore) (map[string]any, bool) {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	for i := len(store.logs) - 1; i >= 0; i-- {
		if store.logs[i].Message == "node chain tier probe round finished" {
			return store.logs[i].Attrs, true
		}
	}
	return nil, false
}

func summaryInt(attrs map[string]any, key string) int64 {
	switch v := attrs[key].(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	default:
		return -1
	}
}

func TestNodeSweepSampleForDirectCandidateTable(t *testing.T) {
	settings := domain.DefaultSettings()
	settings.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
	settings.ProbeTimeoutMS = 8000
	u1 := settings.ProbeLatencyURLs[0]
	u2 := settings.ProbeLatencyURLs[1]
	fullOpts := ProbeOptions{LatencyURLs: []string{u1, u2}, TimeoutMS: 8000}

	zeroSettings := settings
	zeroSettings.ProbeTimeoutMS = 0
	emptyURLSettings := domain.Settings{ProbeTimeoutMS: 8000}

	cases := []struct {
		name    string
		outcome ProbeOutcome
		opts    ProbeOptions
		set     domain.Settings
		want    bool
	}{
		{"success_first_target_full_timeout", ProbeOutcome{OK: true, LatencyMS: 100, LatencyTargetIndex: 1, LatencyURL: u1}, fullOpts, settings, true},
		{"success_first_target_short_timeout", ProbeOutcome{OK: true, LatencyMS: 100, LatencyTargetIndex: 1, LatencyURL: u1}, ProbeOptions{TimeoutMS: 2000}, settings, true},
		{"success_second_target_index2", ProbeOutcome{OK: true, LatencyMS: 100, LatencyTargetIndex: 2, LatencyURL: u2}, fullOpts, settings, false},
		{"success_index1_url_mismatch", ProbeOutcome{OK: true, LatencyMS: 100, LatencyTargetIndex: 1, LatencyURL: u2}, fullOpts, settings, false},
		{"success_index_zero", ProbeOutcome{OK: true, LatencyMS: 100, LatencyTargetIndex: 0, LatencyURL: u1}, fullOpts, settings, false},
		{"success_no_candidate_target", ProbeOutcome{OK: true, LatencyMS: 100, LatencyTargetIndex: 1, LatencyURL: "https://hb1.example/204"}, fullOpts, emptyURLSettings, false},
		{"failure_full_timeout", ProbeOutcome{OK: false, Error: "context deadline exceeded"}, fullOpts, settings, true},
		{"failure_short_recovery_timeout", ProbeOutcome{OK: false, Error: "context deadline exceeded"}, ProbeOptions{TimeoutMS: 2000}, settings, false},
		{"failure_unset_timeout_with_unset_setting", ProbeOutcome{OK: false, Error: "i/o timeout"}, ProbeOptions{TimeoutMS: 0}, zeroSettings, true},
		{"failure_short_timeout_with_unset_setting", ProbeOutcome{OK: false, Error: "i/o timeout"}, ProbeOptions{TimeoutMS: 2000}, zeroSettings, false},
		{"failure_infra_engine_not_ready", ProbeOutcome{OK: false, Error: "engine not ready: outbound not built"}, fullOpts, settings, false},
		{"failure_infra_runtime_closed", ProbeOutcome{OK: false, Error: "runtime closed"}, fullOpts, settings, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := nodeSweepSampleForDirectCandidate(tc.outcome, tc.opts, tc.set)
			if got != tc.want {
				t.Fatalf("nodeSweepSampleForDirectCandidate = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSweepSuccessRecordsDirectCandidateSample(t *testing.T) {
	ctx := context.Background()
	f := newSweepDirectFixture(t, 1, nil, nil)
	idx := 0
	lat0 := int64(200)
	prev := domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &lat0, EWMAms: 200, JitterMS: 5,
		SampleCount: 2, SuccessCount: 2, Source: "active",
	}
	f.setDirectHealth(t, idx, prev)
	// Every relay path gets a pre-existing health row that must not change.
	relayPrev := map[string]domain.NodeAccessPathHealth{}
	for i, relay := range f.chains[idx].relayCands {
		h := domain.NodeAccessPathHealth{
			State: domain.HealthHealthy, SampleCount: 3 + i, SuccessCount: 3 + i,
			EWMAms: float64(300 + i*10), Source: "active",
		}
		relayPrev[relay.Tag] = h
		if err := f.store.SetNodeAccessPathHealth(ctx, f.chains[idx].landing, relay.Tag, h); err != nil {
			t.Fatal(err)
		}
	}
	outAt := f.clock.now.Add(-time.Second)
	f.prober.byNode[f.chains[idx].landing] = sweepDirectProberScript{out: ProbeOutcome{
		OK: true, LatencyMS: 140, LatencyTargetIndex: 1, LatencyURL: f.u1, At: outAt,
	}}

	res, err := f.app.Probes.Sweep(ctx, f.chains[idx].landing)
	if err != nil || !res.Applied || res.Suspect {
		t.Fatalf("Sweep result=%+v err=%v", res, err)
	}
	got, ok := f.directHealth(t, idx)
	if !ok {
		t.Fatal("direct path health row missing after sweep")
	}
	if wantTag := "n:" + string(f.chains[idx].landing); f.chains[idx].direct.Tag != wantTag {
		t.Fatalf("direct path tag = %q, want %q", f.chains[idx].direct.Tag, wantTag)
	}
	tierInterval := domain.NodeAccessTierInterval(domain.NodeAccessSchedulingTier(domain.NodeTierNormal))
	staleAfter := nodeAccessSampleTTL(domain.NodeTierNormal)
	expected := applyNodeAccessCandidateSample(prev, f.prober.byNode[f.chains[idx].landing].out, outAt, probePolicy(f.store.settings), tierInterval, staleAfter, "sweep")
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("direct health mismatch:\n got=%+v\nwant=%+v", got, expected)
	}
	if got.SampleCount != 3 || got.SuccessCount != 3 {
		t.Fatalf("SampleCount/SuccessCount = %d/%d, want 3/3", got.SampleCount, got.SuccessCount)
	}
	if got.Source != "sweep" {
		t.Fatalf("direct Source = %q, want sweep", got.Source)
	}
	if got.CheckedAt == nil || !got.CheckedAt.Equal(outAt) {
		t.Fatalf("CheckedAt = %v, want outcome.At %v", got.CheckedAt, outAt)
	}
	// Relay path health is byte-for-byte unchanged (no key mixing across paths).
	idxMap, _ := f.store.GetNodeAccessPathHealth(ctx, f.chains[idx].landing)
	for _, relay := range f.chains[idx].relayCands {
		if gotRelay := idxMap[relay.Tag]; !reflect.DeepEqual(gotRelay, relayPrev[relay.Tag]) {
			t.Fatalf("relay path %s health changed by sweep: got=%+v want=%+v", relay.Tag, gotRelay, relayPrev[relay.Tag])
		}
	}
}

func TestSweepFailureCooldownAndShortTimeoutRules(t *testing.T) {
	t.Run("full_timeout_failure_records_and_cools_down", func(t *testing.T) {
		ctx := context.Background()
		f := newSweepDirectFixture(t, 1, nil, nil)
		outAt := f.clock.now.Add(-time.Millisecond)
		f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
			OK: false, Error: "i/o timeout", LatencyTargetIndex: 0, At: outAt,
		}}
		res, err := f.app.Probes.Sweep(ctx, f.chains[0].landing)
		if err != nil || res.Suspect {
			t.Fatalf("Sweep result=%+v err=%v (total=1 below min sample, must not be suspect)", res, err)
		}
		h, ok := f.directHealth(t, 0)
		if !ok || h.SampleCount != 1 || h.FailureCount != 1 || h.SuccessCount != 0 || h.Source != "sweep" {
			t.Fatalf("direct failure sample not recorded: %+v ok=%v", h, ok)
		}
		staleAfter := nodeAccessSampleTTL(domain.NodeTierNormal)
		tierInterval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
		cd := domain.NodeAccessCandidateCooldown(tierInterval, 1, staleAfter)
		if cd <= 0 || h.CooldownUntil == nil || !h.CooldownUntil.Equal(outAt.Add(cd)) {
			t.Fatalf("CooldownUntil = %v, want %v", h.CooldownUntil, outAt.Add(cd))
		}
	})

	t.Run("short_timeout_recovery_failure_ignored", func(t *testing.T) {
		ctx := context.Background()
		f := newSweepDirectFixture(t, 1, nil, nil)
		f.store.mu.Lock()
		f.store.health[f.chains[0].landing] = domain.Health{State: domain.HealthDown, FailStreak: 4}
		f.store.mu.Unlock()
		prev := domain.NodeAccessPathHealth{State: domain.HealthHealthy, SampleCount: 5, SuccessCount: 5, EWMAms: 90, Source: "active"}
		f.setDirectHealth(t, 0, prev)
		f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
			OK: false, Error: "context deadline exceeded", At: f.clock.now,
		}}
		res, err := f.app.Probes.Sweep(ctx, f.chains[0].landing)
		if err != nil || res.Suspect || !res.Applied {
			t.Fatalf("Sweep result=%+v err=%v", res, err)
		}
		got, _ := f.directHealth(t, 0)
		if !reflect.DeepEqual(got, prev) {
			t.Fatalf("short-timeout failure changed direct health: got=%+v want=%+v", got, prev)
		}
	})
}

func TestSweepUnusableSamplesLeaveDirectCandidateUntouched(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(f *sweepDirectFixture)
	}{
		{"fallback_second_url_success", func(f *sweepDirectFixture) {
			f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
				OK: true, LatencyMS: 130, LatencyTargetIndex: 2, LatencyURL: f.u2,
			}}
		}},
		{"probe_error_outcome", func(f *sweepDirectFixture) {
			f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{
				err: errors.New("prober transport setup failed"),
			}
		}},
		{"infra_failure_full_timeout", func(f *sweepDirectFixture) {
			f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
				OK: false, Error: "engine not ready: outbound not built",
			}}
		}},
		{"short_timeout_recovery_failure", func(f *sweepDirectFixture) {
			f.store.mu.Lock()
			f.store.health[f.chains[0].landing] = domain.Health{State: domain.HealthDown, FailStreak: 3}
			f.store.mu.Unlock()
			f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
				OK: false, Error: "i/o timeout",
			}}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newSweepDirectFixture(t, 1, nil, nil)
			before := map[string]domain.NodeAccessPathHealth{}
			for _, c := range f.chains[0].paths {
				before[c.Tag] = domain.NodeAccessPathHealth{State: domain.HealthHealthy, SampleCount: 2, SuccessCount: 2, Source: "active"}
				if err := f.store.SetNodeAccessPathHealth(ctx, f.chains[0].landing, c.Tag, before[c.Tag]); err != nil {
					t.Fatal(err)
				}
			}
			afterBefore := f.chains[0].paths
			f.store.batchWriteN.Store(0)
			tc.mutate(f)
			if _, err := f.app.Probes.Sweep(ctx, f.chains[0].landing); err != nil {
				t.Fatalf("Sweep: %v", err)
			}
			idxMap, _ := f.store.GetNodeAccessPathHealth(ctx, f.chains[0].landing)
			for _, c := range afterBefore {
				got, ok := idxMap[c.Tag]
				if c.Tag == f.chains[0].direct.Tag {
					// Fallback/infra/error probes may skip the write entirely; in every
					// case the stored direct health must be byte-for-byte unchanged.
					if f.store.batchWriteN.Load() != 0 || !reflect.DeepEqual(got, before[c.Tag]) || !ok {
						t.Fatalf("direct health changed on unusable sweep sample: got=%+v want=%+v batchWrites=%d", got, before[c.Tag], f.store.batchWriteN.Load())
					}
				}
			}
			nodeHealth := f.store.health[f.chains[0].landing]
			if nodeHealth.CheckedAt == nil {
				// Node health persistence itself must have happened for non-suspect rounds.
				t.Fatalf("node health was not persisted by sweep: %+v", nodeHealth)
			}
		})
	}
}

func TestSweepSuspectRoundDoesNotTouchDirectCandidates(t *testing.T) {
	f := newSweepDirectFixture(t, 6, nil, nil)
	for i := range f.chains {
		prev := domain.NodeAccessPathHealth{State: domain.HealthHealthy, SampleCount: 1, SuccessCount: 1, Source: "active"}
		f.setDirectHealth(t, i, prev)
		f.prober.byNode[f.chains[i].landing] = sweepDirectProberScript{out: ProbeOutcome{OK: false, Error: "i/o timeout"}}
	}
	f.store.batchWriteN.Store(0)
	res, err := f.app.Probes.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !res.Suspect || res.Applied {
		t.Fatalf("expected suspect unapplied sweep, got %+v", res)
	}
	if f.store.batchWriteN.Load() != 0 {
		t.Fatalf("suspect round issued %d path batch writes, want 0", f.store.batchWriteN.Load())
	}
	for i := range f.chains {
		h, ok := f.directHealth(t, i)
		if !ok || h.SampleCount != 1 || h.FailureCount != 0 || h.Source != "active" {
			t.Fatalf("landing %d direct health changed on suspect sweep: %+v", i, h)
		}
	}
}

func TestProbeNodeRecordsDirectCandidateSampleAndSkipsErrors(t *testing.T) {
	f := newSweepDirectFixture(t, 1, nil, nil)
	landing := f.chains[0].landing
	_, err := f.app.Probes.ProbeNode(context.Background(), landing)
	if err != nil {
		t.Fatalf("ProbeNode success: %v", err)
	}
	h, ok := f.directHealth(t, 0)
	if !ok || h.SampleCount != 1 || h.SuccessCount != 1 || h.Source != "sweep" {
		t.Fatalf("ProbeNode did not record sweep sample on direct: %+v", h)
	}

	// A probe-level error (errs[i] != nil) neither updates node health nor path health.
	f2 := newSweepDirectFixture(t, 1, nil, nil)
	f2.prober.byNode[f2.chains[0].landing] = sweepDirectProberScript{err: errors.New("invalid probe URL")}
	if _, err := f2.app.Probes.ProbeNode(context.Background(), f2.chains[0].landing); err == nil {
		t.Fatal("ProbeNode with prober error must return error")
	}
	if _, ok := f2.directHealth(t, 0); ok {
		t.Fatal("ProbeNode prober error wrote a direct path sample")
	}
}

func TestSweepDirectReuseSkipsIneligibleLandingsAndPaths(t *testing.T) {
	t.Run("deleted_landing_and_missing_direct_path", func(t *testing.T) {
		ctx := context.Background()
		f := newSweepDirectFixture(t, 2, nil, nil)
		// Delete landing 0 entirely and give landing 1 only relay paths so no
		// active direct path remains.
		l0, err := f.store.GetNodeAccessLanding(ctx, f.chains[0].landing)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.store.DeleteNodeAccessLanding(ctx, f.chains[0].landing, l0.Revision); err != nil {
			t.Fatal(err)
		}
		stamp := f.clock.now
		replaceProbeLandingPaths(t, f.store.memStore, f.chains[1].landing, f.chains[1].relayCands, &stamp)
		res, err := f.app.Probes.Sweep(ctx)
		if err != nil || !res.Applied {
			t.Fatalf("Sweep must succeed: %+v %v", res, err)
		}
		for i := range f.chains {
			if h, ok := f.directHealth(t, i); ok || f.store.batchWriteN.Load() != 0 {
				t.Fatalf("ineligible landing wrote path health: %+v ok=%v", h, ok)
			}
		}
	})

	t.Run("no_direct_path_or_inactive_direct", func(t *testing.T) {
		ctx := context.Background()
		f := newSweepDirectFixture(t, 2, nil, nil)
		// Landing 0: replace stored paths with relays only (no direct path).
		relaysOnly := append([]domain.NodeAccessPath(nil), f.chains[0].relayCands...)
		stamp := f.clock.now
		replaceProbeLandingPaths(t, f.store.memStore, f.chains[0].landing, relaysOnly, &stamp)
		// Landing 1: mark its direct path inactive in the store rows.
		f.store.chainMu.Lock()
		for i := range f.store.paths[f.chains[1].landing] {
			if len(f.store.paths[f.chains[1].landing][i].Hops) == 1 {
				f.store.paths[f.chains[1].landing][i].Active = false
			}
		}
		f.store.chainMu.Unlock()

		res, err := f.app.Probes.Sweep(ctx)
		if err != nil || !res.Applied {
			t.Fatalf("Sweep must succeed: %+v %v", res, err)
		}
		if f.store.batchWriteN.Load() != 0 {
			t.Fatalf("landings without an active direct path received batch writes: %d", f.store.batchWriteN.Load())
		}
		for i := range f.chains {
			if _, ok := f.directHealth(t, i); ok {
				t.Fatalf("landing %d direct path received health", i)
			}
		}
	})
}

func TestSweepDirectCandidateWriteFailuresAreNonFatal(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"generic_db_error", errors.New("database disk full")},
		{"not_found", domain.ErrNotFound},
		{"conflict", domain.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSweepDirectFixture(t, 2, nil, nil)
			f.store.setBatchErr(tc.err)
			res, err := f.app.Probes.Sweep(context.Background())
			if err != nil || !res.Applied || res.Succeeded != 2 {
				t.Fatalf("Sweep failed because path write failed: res=%+v err=%v", res, err)
			}
			for _, ch := range f.chains {
				h, ok := f.store.health[ch.landing]
				if !ok || h.State != domain.HealthHealthy || h.SuccessStreak != 1 {
					t.Fatalf("node health not persisted for %s: %+v ok=%v", ch.landing, h, ok)
				}
			}
		})
	}
}

func TestSweepDirectCandidateCooldownClearedBySweepSuccess(t *testing.T) {
	f := newSweepDirectFixture(t, 1, nil, nil)
	now := f.clock.now
	coolUntil := now.Add(10 * time.Minute)
	f.setDirectHealth(t, 0, domain.NodeAccessPathHealth{
		State: domain.HealthDown, ConsecutiveFailures: 4, FailureCount: 4, SampleCount: 4,
		CooldownUntil: &coolUntil, LastError: "timeout", Source: "active",
	})
	f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
		OK: true, LatencyMS: 90, LatencyTargetIndex: 1, LatencyURL: f.u1, At: now,
	}}
	if _, err := f.app.Probes.Sweep(context.Background(), f.chains[0].landing); err != nil {
		t.Fatal(err)
	}
	h, ok := f.directHealth(t, 0)
	if !ok || h.CooldownUntil != nil || h.ConsecutiveFailures != 0 || h.State != domain.HealthHealthy || h.Source != "sweep" {
		t.Fatalf("sweep success did not clear direct cooldown: %+v", h)
	}
}

func TestSweepDownLandingDirectEvidenceInvariants(t *testing.T) {
	ctx := context.Background()
	f := newSweepDirectFixture(t, 2, nil, nil)
	routes := nodeRoutesFromConfigs(f.store.configs)
	now := f.clock.now
	staleAfter := nodeAccessSampleTTL(domain.NodeTierNormal)

	// Landing 0 gets a fresh sweep success on direct; landing 1 gets a fresh
	// full-timeout sweep failure on direct.
	f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
		OK: true, LatencyMS: 80, LatencyTargetIndex: 1, LatencyURL: f.u1, At: now,
	}}
	f.prober.byNode[f.chains[1].landing] = sweepDirectProberScript{out: ProbeOutcome{
		OK: false, Error: "i/o timeout", At: now,
	}}
	// Pre-seed landing 1 direct with 2 consecutive failures so this sweep
	// failure is the 3rd (state -> down).
	chain1 := f.chains[1]
	prevChecked := now.Add(-time.Hour)
	if err := f.store.SetNodeAccessPathHealth(ctx, chain1.landing, chain1.direct.Tag, domain.NodeAccessPathHealth{
		State: domain.HealthDegraded, ConsecutiveFailures: 2, FailureCount: 2, SampleCount: 2, CheckedAt: &prevChecked, Source: "active",
	}); err != nil {
		t.Fatal(err)
	}
	// Transit paths carry independent fresh end-to-end success samples.
	relayBefore := map[string]domain.NodeAccessPathHealth{}
	for _, ch := range f.chains {
		for _, rc := range ch.relayCands {
			lat := int64(120)
			if err := f.store.SetNodeAccessPathHealth(ctx, ch.landing, rc.Tag, domain.NodeAccessPathHealth{
				State: domain.HealthHealthy, SuccessCount: 2, SampleCount: 2, LatencyMS: &lat, EWMAms: 120,
				CheckedAt: &now, Source: "active",
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := f.app.Probes.Sweep(ctx); err != nil {
		t.Fatal(err)
	}

	nodeDown := domain.HealthIndex{f.chains[0].landing: {State: domain.HealthDown}, f.chains[1].landing: {State: domain.HealthDown}}

	for _, rc := range f.chains[1].relayCands {
		relayBefore[rc.Tag] = pathHealthForTest(f.store.memStore, f.chains[1].landing, rc.Tag)
	}
	if _, err := f.app.Probes.Sweep(ctx); err != nil {
		t.Fatal(err)
	}

	// C1: fresh sweep success on direct is genuine end-to-end success evidence even with node health down.
	c0 := f.chains[0]
	d0, _ := f.directHealth(t, 0)
	if !domain.NodeAccessCandidateUsable(c0.direct.Hops, c0.landing, d0, true, routes, nodeDown, now, staleAfter) {
		t.Fatal("fresh sweep success sample on direct must prove landing reachable when node health is down")
	}

	// C1: sweep failure on direct only affects direct; transit paths with fresh success stay usable.
	c1 := f.chains[1]
	d1, _ := f.directHealth(t, 1)
	if d1.State != domain.HealthDown {
		t.Fatalf("expected 3rd failure to mark direct path down, got %+v", d1)
	}
	for _, rc := range c1.relayCands {
		rh := pathHealthForTest(f.store.memStore, c1.landing, rc.Tag)
		if !reflect.DeepEqual(rh, relayBefore[rc.Tag]) {
			t.Fatalf("relay path health changed by sweep on direct: got=%+v want=%+v", rh, relayBefore[rc.Tag])
		}
		if !domain.NodeAccessCandidateUsable(rc.Hops, c1.landing, rh, true, routes, nodeDown, now, staleAfter) {
			t.Fatal("sweep failure on direct made transit-reachable landing path unusable")
		}
	}
}

func TestSweepMultiLandingPushAndReadsAreBounded(t *testing.T) {
	run := func(n int) (int32, int32, int32, int32, int32, int, int) {
		engine := &updatingPushEngine{basePushEngine: &basePushEngine{}}
		bus := &captureBus{}
		f := newSweepDirectFixture(t, n, engine, bus)
		f.store.listLandingsN.Store(0)
		f.store.listAllPathsN.Store(0)
		f.store.listPathsN.Store(0)
		f.store.getLandingN.Store(0)
		f.store.batchWriteN.Store(0)
		res, err := f.app.Probes.Sweep(context.Background())
		if err != nil || !res.Applied || res.Succeeded != n {
			t.Fatalf("Sweep N=%d: %+v %v", n, res, err)
		}
		measuredEvents := 0
		for _, evt := range bus.snapshot() {
			if evt.Type == domain.EventNodeAccessMeasured {
				measuredEvents++
			}
		}
		engine.mu.Lock()
		updates := len(engine.updates)
		engine.mu.Unlock()
		return f.store.listLandingsN.Load(), f.store.listAllPathsN.Load(), f.store.listPathsN.Load(),
			f.store.getLandingN.Load(), f.store.batchWriteN.Load(), updates, measuredEvents
	}
	lc1, la1, lp1, gl1, bw1, upd1, ev1 := run(3)
	lc2, la2, lp2, gl2, bw2, upd2, ev2 := run(40)
	if lc1 != lc2 || la1 != la2 {
		t.Fatalf("ListNodeAccessLandings/ListAllNodeAccessPaths scaled with landing count: N=3 (%d,%d) N=40 (%d,%d)", lc1, la1, lc2, la2)
	}
	// Two ListNodeAccessLandings reads per sweep: recordSweepDirectCandidateSamples
	// (landing list) and PushHealth (policy path-health state). Three
	// ListAllNodeAccessPaths reads: recordSweepDirectCandidateSamples (direct
	// lookup), PushNodeAccessPathHealthBatch (merged batch push) and PushHealth
	// (policy path-health state).
	if lc1 != 2 || la1 != 3 {
		t.Fatalf("unexpected ListNodeAccessLandings/ListAllNodeAccessPaths calls per sweep: got (%d,%d), want (2,3)", lc1, la1)
	}
	if lp1 != 0 || lp2 != 0 {
		t.Fatalf("ListNodeAccessPaths called per landing: %d / %d (sweep uses ListAllNodeAccessPaths)", lp1, lp2)
	}
	if gl1 != 0 || gl2 != 0 {
		t.Fatalf("GetNodeAccessLanding called per landing during sweep push: %d / %d", gl1, gl2)
	}
	// Exactly one guarded batch write per eligible landing, no more.
	if bw1 != 3 || bw2 != 40 {
		t.Fatalf("path batch writes = %d / %d, want one per eligible landing (3/40)", bw1, bw2)
	}
	if upd1 != 1 || upd2 != 1 {
		t.Fatalf("UpdatePathHealth calls = %d / %d, want exactly 1 per sweep", upd1, upd2)
	}
	if ev1 != 3 || ev2 != 40 {
		t.Fatalf("node.access_measured events = %d / %d, want one per affected landing", ev1, ev2)
	}
}

func TestProbeNodeAccessTierFreshDirectSkipsToTwoRelays(t *testing.T) {
	ctx := context.Background()
	newLandingEnv := func(t *testing.T) (*memStore, *nodeFakeProber, *App, *fixedClock, domain.NodeAccessLanding, domain.NodeAccessPath, []domain.NodeAccessPath) {
		store := newMemStore()
		store.configs = nodeTestConfigs()
		store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
		prober := newNodeFakeProber()
		a, clock := newNodeProbeApp(t, store, prober, nil)
		landing := nodeProbeTestLanding(t, store)
		store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
		cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
		return store, prober, a, clock, landing, cands[0], cands[1:]
	}
	freshHealth := func(now time.Time) domain.NodeAccessPathHealth {
		lat := int64(70)
		return domain.NodeAccessPathHealth{
			State: domain.HealthHealthy, SuccessCount: 1, SampleCount: 1, LatencyMS: &lat, EWMAms: 70,
			CheckedAt: &now, Source: "sweep",
		}
	}

	t.Run("fresh_direct_gives_two_relay_tags", func(t *testing.T) {
		store, prober, a, clock, landing, direct, relays := newLandingEnv(t)
		now := clock.now
		if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, direct.Tag, freshHealth(now)); err != nil {
			t.Fatal(err)
		}
		interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
		tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
		advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, time.Time{})
		if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatal(err)
		}
		got := tagsOf(prober.snapshotCalls())
		want := []string{relays[0].Tag, relays[1].Tag}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("tier probe tags with fresh direct = %v, want %v", got, want)
		}
		idxAfter, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
		if idxAfter[direct.Tag].SampleCount != 1 || idxAfter[direct.Tag].Source != "sweep" {
			t.Fatalf("direct sample changed during skipped tier round: %+v", idxAfter[direct.Tag])
		}
		attrs, ok := lastTierRoundSummary(t, store)
		if !ok || summaryInt(attrs, "reused_sweep_candidates") != 1 || summaryInt(attrs, "skipped_budget_candidates") != 1 || summaryInt(attrs, "skipped_cooldown_candidates") != 0 {
			t.Fatalf("tier summary stats mismatch: %+v ok=%v", attrs, ok)
		}
	})

	t.Run("stale_direct_reenters_selection", func(t *testing.T) {
		store, prober, _, clock, landing, direct, relays := newLandingEnv(t)
		engine := &currentPathEngine{fakeEngine: &fakeEngine{}, tag: direct.Tag}
		a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine, NodeAccessMaxLandings: testNodeAccessMaxLandings})
		if err != nil {
			t.Fatal(err)
		}
		pauseNodeAccessWake(a)
		pauseFailoverWake(a)
		staleAfter := nodeAccessSampleTTL(domain.NodeTierNormal)
		staleChecked := clock.now.Add(-staleAfter - time.Minute)
		staleH := freshHealth(staleChecked)
		if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, direct.Tag, staleH); err != nil {
			t.Fatal(err)
		}
		interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
		tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
		advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, time.Time{})
		if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatal(err)
		}
		staleTags := tagsOf(prober.snapshotCalls())
		want := []string{direct.Tag, relays[0].Tag}
		if !reflect.DeepEqual(staleTags, want) {
			t.Fatalf("stale direct tier probes = %v, want %v", staleTags, want)
		}
	})

	t.Run("manual_probe_unaffected_by_fresh_direct", func(t *testing.T) {
		store, prober, a, clock, landing, direct, relays := newLandingEnv(t)
		now := clock.now
		if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, direct.Tag, freshHealth(now)); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
			t.Fatal(err)
		}
		manualTags := tagsOf(prober.snapshotCalls())
		want := []string{direct.Tag, relays[0].Tag}
		if !reflect.DeepEqual(manualTags, want) {
			t.Fatalf("manual probe tags = %v, want %v (direct included in budget 2)", manualTags, want)
		}
	})
}

type currentPathEngine struct {
	*fakeEngine
	tag string
}

func (e *currentPathEngine) CurrentNodeAccessPath(domain.NodeKey) (string, bool) {
	return e.tag, true
}

func TestProbeNodeAccessTierFreshDirectEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("only_direct_usable_and_fresh_zero_probes_healthy_not_stale", func(t *testing.T) {
		store := newMemStore()
		store.configs = nodeTestConfigs()
		store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
		prober := newNodeFakeProber()
		a, clock := newNodeProbeApp(t, store, prober, nil)
		landing := nodeProbeTestLanding(t, store)
		store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
		cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
		direct := cands[0]
		stamp := clock.now
		replaceProbeLandingPaths(t, store, landing.LandingNodeKey, []domain.NodeAccessPath{direct}, &stamp)
		now := clock.now
		lat := int64(85)
		if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, direct.Tag, domain.NodeAccessPathHealth{
			State: domain.HealthHealthy, SuccessCount: 3, SampleCount: 3, LatencyMS: &lat, EWMAms: 85, CheckedAt: &now, Source: "sweep",
		}); err != nil {
			t.Fatal(err)
		}
		if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatal(err)
		}
		if got := prober.callCount(); got != 0 {
			t.Fatalf("prober calls = %d, want 0", got)
		}
		stored, _ := store.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
		if stored.Health.State == domain.HealthDown || stored.Health.State != domain.HealthHealthy {
			t.Fatalf("landing health became non-healthy on direct-only reused round: %+v", stored.Health)
		}
		hIdx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
		if h := hIdx[direct.Tag]; h.Stale || h.SampleCount != 3 {
			t.Fatalf("reused direct marked stale or modified: %+v", h)
		}
		attrs, ok := lastTierRoundSummary(t, store)
		if !ok || summaryInt(attrs, "skipped_no_path_landings") != 0 || summaryInt(attrs, "probed_candidates") != 0 || summaryInt(attrs, "reused_sweep_candidates") != 1 {
			t.Fatalf("summary attrs wrong for direct-only reused round: %+v ok=%v", attrs, ok)
		}
	})

	t.Run("current_direct_fresh_probes_two_best_relays", func(t *testing.T) {
		store := newMemStore()
		store.configs = nodeTestConfigs()
		store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
		prober := newNodeFakeProber()
		// Engine reader returns the direct path tag once the landing exists.
		landingTmp := nodeProbeTestLanding(t, store)
		cands, _ := store.ListNodeAccessPaths(ctx, landingTmp.LandingNodeKey)
		engine := &currentPathEngine{fakeEngine: &fakeEngine{}, tag: cands[0].Tag}
		a, clock := newNodeProbeApp(t, store, prober, engine)
		landing := landingTmp
		store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
		now := clock.now
		lat := int64(60)
		if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, cands[0].Tag, domain.NodeAccessPathHealth{
			State: domain.HealthHealthy, SuccessCount: 1, SampleCount: 1, LatencyMS: &lat, EWMAms: 60, CheckedAt: &now, Source: "sweep",
		}); err != nil {
			t.Fatal(err)
		}
		if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatal(err)
		}
		got := tagsOf(prober.snapshotCalls())
		want := []string{cands[1].Tag, cands[2].Tag}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("probed tags when current direct reused = %v, want %v", got, want)
		}
	})

	t.Run("relays_all_cooldown_and_direct_fresh_defers_to_cooldown", func(t *testing.T) {
		store := newMemStore()
		store.configs = nodeTestConfigs()
		store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
		prober := newNodeFakeProber()
		a, clock := newNodeProbeApp(t, store, prober, nil)
		landing := nodeProbeTestLanding(t, store)
		store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
		cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
		lat := int64(75)
		landingChecked := clock.now.Add(-time.Hour)
		markerHealth := domain.Health{State: domain.HealthHealthy, CheckedAt: &landingChecked, Source: "marker"}
		if err := store.SetNodeAccessLandingHealth(ctx, landing.LandingNodeKey, markerHealth); err != nil {
			t.Fatal(err)
		}
		interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
		tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
		advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, landingChecked)
		probeAt := clock.now
		cdUntil := probeAt.Add(90 * time.Second)
		directChecked := probeAt
		if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, cands[0].Tag, domain.NodeAccessPathHealth{
			State: domain.HealthHealthy, SuccessCount: 1, SampleCount: 1, LatencyMS: &lat, EWMAms: 75, CheckedAt: &directChecked, Source: "sweep",
		}); err != nil {
			t.Fatal(err)
		}
		for _, c := range cands[1:] {
			if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, c.Tag, domain.NodeAccessPathHealth{
				State: domain.HealthDegraded, ConsecutiveFailures: 2, FailureCount: 2, SampleCount: 2,
				CheckedAt: &probeAt, CooldownUntil: &cdUntil, Source: "active",
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatal(err)
		}
		if prober.callCount() != 0 {
			t.Fatalf("all relays cooldown + fresh direct must run 0 probes, got %d", prober.callCount())
		}
		attrs, ok := lastTierRoundSummary(t, store)
		if !ok || summaryInt(attrs, "reused_sweep_candidates") != 1 || summaryInt(attrs, "skipped_cooldown_candidates") != 3 || summaryInt(attrs, "probed_candidates") != 0 {
			t.Fatalf("cooldown summary attrs mismatch: %+v ok=%v", attrs, ok)
		}
		stored, _ := store.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
		if stored.Health.Source != "marker" || stored.Health.CheckedAt == nil || !stored.Health.CheckedAt.Equal(landingChecked) {
			t.Fatalf("zero-probe cooldown round overwrote landing health: %+v", stored.Health)
		}

		// Existing deferral: next due pushed to min(earliestCooldown, interval) = 90s.
		// Move just before cooldown expiry and force due check via coordinator.
		clock.now = probeAt.Add(89 * time.Second)
		if a.Probes.nodeFlights.due(landing.LandingNodeKey, &landingChecked, interval, tick, clock.now) {
			t.Fatal("landing reported due before earliest relay cooldown expiry")
		}
		clock.now = probeAt.Add(90 * time.Second)
		if !a.Probes.nodeFlights.due(landing.LandingNodeKey, &landingChecked, interval, tick, clock.now) {
			t.Fatal("landing not due at earliest relay cooldown expiry override")
		}
	})
}

func TestConcurrentSweepAndTierProbeDoNotLoseDirectSamples(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	var sweepNodeProbes atomic.Int64
	var directCandProbes atomic.Int64
	var sweepRoundsDone atomic.Int64
	raceProber := &raceCountingProber{sweepProbes: &sweepNodeProbes, directProbes: &directCandProbes}

	ls := &lockedMemStore{memStore: store}
	safeStore := &concurrentSweepStore{lockedMemStore: ls}
	clock := newManualClock(time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC))
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{}}
	a, err := New(Deps{Clock: clock, Store: safeStore, Prober: raceProber, Engine: engine, NodeAccessMaxLandings: testNodeAccessMaxLandings})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)

	landing := domain.NodeKey("nk_l")
	hopsList := [][]domain.NodeKey{{landing}, {"nk_a", landing}, {"nk_b", landing}, {"nk_c", landing}}
	paths := make([]domain.NodeAccessPath, 0, 4)
	for _, hops := range hopsList {
		paths = append(paths, testPath(landing, hops...))
	}
	if _, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, clock.Now(), func(domain.NodeAccessLanding) []domain.NodeAccessPath {
		return paths
	}); err != nil {
		t.Fatal(err)
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	safeStore.nodes = []domain.Node{{
		NodeBase: domain.NodeBase{Key: landing, Name: "L", Protocol: "socks5", Server: "127.0.0.1", Port: 23456, Sources: []domain.SourceRef{{SourceID: 1, Present: true}}},
		Health:   domain.Health{State: domain.HealthHealthy},
	}}

	done := make(chan error, 2)
	start := make(chan struct{})
	go func() {
		<-start
		var count int64
		for i := 0; i < 60; i++ {
			res, err := a.Probes.Sweep(context.Background())
			if err != nil {
				done <- fmt.Errorf("Sweep: %w", err)
				return
			}
			if !res.Applied || res.Suspect {
				done <- fmt.Errorf("Sweep unexpected result: %+v", res)
				return
			}
			count++
		}
		sweepRoundsDone.Store(count)
		done <- nil
	}()
	go func() {
		<-start
		for i := 0; i < 600; i++ {
			clock.Advance(10 * time.Second)
			if err := a.Probes.ProbeNodeChainsForTier(context.Background(), domain.NodeTierNormal); err != nil {
				done <- fmt.Errorf("tier probe: %w", err)
				return
			}
		}
		done <- nil
	}()
	close(start)

	var firstErr error
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			if err != nil && firstErr == nil {
				firstErr = err
			}
		case <-time.After(45 * time.Second):
			t.Fatal("concurrent sweep and tier probe deadlocked (45s timeout)")
		}
	}
	if firstErr != nil {
		t.Fatal(firstErr)
	}
	// Every landing node probe succeeded on first target at full timeout, so
	// every applied sweep round (sweepRoundsDone) recorded exactly one sample on
	// the direct path; every direct path probe in raceCountingProber also
	// returned a clean non-infra success, hence exactly one sample each.
	sweepsApplied := sweepRoundsDone.Load()
	candDials := directCandProbes.Load()
	if sweepsApplied == 0 || candDials == 0 {
		t.Fatalf("concurrency test vacuous: sweepsApplied=%d directPathDials=%d", sweepsApplied, candDials)
	}
	idx, err := safeStore.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	directTag := "n:" + string(landing)
	dh := idx[directTag]
	if int64(dh.SampleCount) != sweepsApplied+candDials {
		t.Fatalf("direct SampleCount = %d, want sweep samples (%d) + path probe samples (%d) = %d", dh.SampleCount, sweepsApplied, candDials, sweepsApplied+candDials)
	}
	if dh.SuccessCount != dh.SampleCount {
		t.Fatalf("direct SuccessCount = %d, SampleCount = %d (all probes succeeded)", dh.SuccessCount, dh.SampleCount)
	}
}

// raceCountingProber returns clean first-target successes and counts direct
// path dials atomically. Safe for concurrent Probe calls.
type raceCountingProber struct {
	sweepProbes  *atomic.Int64
	directProbes *atomic.Int64
}

func (p *raceCountingProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	u := ""
	if len(opts.LatencyURLs) > 0 {
		u = opts.LatencyURLs[0]
	}
	lat := int64(100)
	if target.Kind == ProbeTargetNode {
		p.sweepProbes.Add(1)
		lat = 120
	} else if target.Kind == ProbeTargetNodeAccessPath && strings.HasPrefix(target.Tag, "n:") {
		p.directProbes.Add(1)
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: lat, LatencyTargetIndex: 1, LatencyURL: u}, nil
}

// concurrentSweepStore serializes memStore access via lockedMemStore's lmu for
// every method Sweep and tier probes may call concurrently.
type concurrentSweepStore struct {
	*lockedMemStore
	nodes []domain.Node
}

func (s *concurrentSweepStore) ListNodes(context.Context, NodeFilter, Page) ([]domain.Node, string, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	out := make([]domain.Node, len(s.nodes))
	for i, n := range s.nodes {
		cp := n
		if h, ok := s.health[n.Key]; ok {
			cp.Health = h
		}
		out[i] = cp
	}
	return out, "", nil
}

func (s *concurrentSweepStore) GetNode(_ context.Context, key domain.NodeKey) (domain.Node, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	for _, n := range s.nodes {
		if n.Key == key {
			cp := n
			if h, ok := s.health[key]; ok {
				cp.Health = h
			}
			return cp, nil
		}
	}
	for _, cfg := range s.configs {
		if cfg.Key == key {
			return domain.Node{NodeBase: domain.NodeBase{Key: cfg.Key, Name: cfg.Name, Protocol: cfg.Protocol, Server: cfg.Server, Port: cfg.Port, Disabled: cfg.Disabled}}, nil
		}
	}
	return domain.Node{}, domain.ErrNotFound
}

func (s *concurrentSweepStore) UpdateNodeHealth(_ context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	h, ok := s.health[key]
	if !ok {
		h = domain.Health{State: domain.HealthUnknown}
	}
	if err := mutate(&h); err != nil {
		return domain.Health{}, err
	}
	if s.health == nil {
		s.health = domain.HealthIndex{}
	}
	s.health[key] = h
	return h, nil
}

func (s *concurrentSweepStore) PutNodeProfile(context.Context, domain.NodeKey, domain.NodeProfile) error {
	return nil
}
func (s *concurrentSweepStore) GetNodeProfile(context.Context, domain.NodeKey) (domain.NodeProfile, bool, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return domain.NodeProfile{}, false, nil
}
func (s *concurrentSweepStore) ListSources(context.Context) ([]domain.Source, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListSources(context.Background())
}
func (s *concurrentSweepStore) ListZones(context.Context) ([]domain.Zone, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListZones(context.Background())
}
func (s *concurrentSweepStore) ListEvents(context.Context, int64, int) ([]domain.Event, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return []domain.Event{}, nil
}
func (s *concurrentSweepStore) AppendEvent(_ context.Context, evt domain.Event) (domain.Event, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.AppendEvent(context.Background(), evt)
}

func tagsOf(targets []ProbeTarget) []string {
	out := make([]string, 0, len(targets))
	for _, t := range targets {
		out = append(out, t.Tag)
	}
	return out
}

func pathHealthForTest(store *memStore, landing domain.NodeKey, tag string) domain.NodeAccessPathHealth {
	store.chainMu.RLock()
	defer store.chainMu.RUnlock()
	return store.pathHealth[landing][tag]
}

func TestPushNodeAccessPathHealthBatchSemantics(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 5, 0, 0, 0, time.UTC)
	store := newMemStore()
	engine := &updatingPushEngine{basePushEngine: &basePushEngine{}}
	bus := &captureBus{}
	a, err := New(Deps{Clock: &fixedClock{now: now}, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	cat := a.Catalog
	// Ensure catalog uses the same store/engine/bus.
	landingA := domain.NodeKey("nk_pa")
	landingB := domain.NodeKey("nk_pb")
	createLanding := func(landing domain.NodeKey, relay domain.NodeKey) []domain.NodeAccessPath {
		paths := []domain.NodeAccessPath{testPath(landing, landing), testPath(landing, relay, landing)}
		if _, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now, func(domain.NodeAccessLanding) []domain.NodeAccessPath {
			return paths
		}); err != nil {
			t.Fatalf("CreateNodeAccessLandingWithPaths %s: %v", landing, err)
		}
		return paths
	}
	candsA := createLanding(landingA, "nk_r1")
	candsB := createLanding(landingB, "nk_r2")

	engine.mu.Lock()
	engine.updates = nil
	engine.evaluated = nil
	engine.mu.Unlock()
	countingStore := &sweepDirectStore{memStore: store}
	cat.store = countingStore
	defer func() { cat.store = store }()

	if err := cat.PushNodeAccessPathHealthBatch(ctx, []domain.NodeKey{landingA, landingB, landingA}); err != nil {
		t.Fatalf("PushNodeAccessPathHealthBatch: %v", err)
	}
	engine.mu.Lock()
	updates := append([]domain.PathHealthIndex(nil), engine.updates...)
	evaluated := append([]domain.NodeKey(nil), engine.evaluated...)
	engine.mu.Unlock()
	if len(updates) != 1 || len(updates[0]) != 4 {
		t.Fatalf("expected 1 UpdatePathHealth call with 4 merged paths, got %d calls %+v", len(updates), updates)
	}
	for _, c := range append(append([]domain.NodeAccessPath(nil), candsA...), candsB...) {
		if _, ok := updates[0][c.Tag]; !ok {
			t.Fatalf("merged path health missing path %s", c.Tag)
		}
	}
	if !reflect.DeepEqual(evaluated, []domain.NodeKey{landingA, landingB}) {
		t.Fatalf("evaluated landing keys = %v, want [%s %s]", evaluated, landingA, landingB)
	}
	measured := 0
	for _, evt := range bus.snapshot() {
		if evt.Type == domain.EventNodeAccessMeasured {
			measured++
		}
	}
	if measured != 2 {
		t.Fatalf("node.access_measured events = %d, want 2 (deduped landings)", measured)
	}
	if countingStore.getLandingN.Load() != 0 || countingStore.listLandingsN.Load() != 0 {
		t.Fatalf("batch push did per-landing GetNodeAccessLanding/ListNodeAccessLandings: get=%d list=%d", countingStore.getLandingN.Load(), countingStore.listLandingsN.Load())
	}
}
