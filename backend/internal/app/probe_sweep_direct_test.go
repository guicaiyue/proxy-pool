package app

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// sweepDirectStore wraps memStore with ListNodes/UpdateNodeHealth so Sweep can
// run against memStore, plus counters and error injection on path sample writes.
type sweepDirectStore struct {
	*memStore
	sweepNodes []domain.Node

	listLandingsN atomic.Int32
	listAllPathsN atomic.Int32
	listPathsN    atomic.Int32
	getLandingN   atomic.Int32
	sampleWriteN  atomic.Int32

	injMu     sync.Mutex
	sampleErr error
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
		h = domain.Health{}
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

func (s *sweepDirectStore) setSampleErr(err error) {
	s.injMu.Lock()
	s.sampleErr = err
	s.injMu.Unlock()
}

func (s *sweepDirectStore) SetNodeAccessPathSample(ctx context.Context, landing domain.NodeKey, tag string, latencyMS *int64, checkedAt time.Time) (bool, error) {
	s.sampleWriteN.Add(1)
	s.injMu.Lock()
	err := s.sampleErr
	s.injMu.Unlock()
	if err != nil {
		return false, err
	}
	return s.memStore.SetNodeAccessPathSample(ctx, landing, tag, latencyMS, checkedAt)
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
	landing domain.NodeKey
	direct  domain.NodeAccessPath
}

type sweepDirectFixture struct {
	store  *sweepDirectStore
	prober *sweepDirectProber
	app    *App
	clock  *fixedClock
	u1     string
	u2     string
	bus    *captureBus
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

	var cb *captureBus
	if b, ok := bus.(*captureBus); ok {
		cb = b
	}
	f := &sweepDirectFixture{store: store, prober: prober, app: a, clock: clock, u1: base.settings.ProbeLatencyURLs[0], u2: base.settings.ProbeLatencyURLs[1], bus: cb}
	for i := 0; i < count; i++ {
		landing := domain.NodeKey(fmt.Sprintf("nk_landing_%d", i))
		r1 := domain.NodeKey(fmt.Sprintf("nk_relay_%d_a", i))
		for j, key := range []domain.NodeKey{landing, r1} {
			base.configs = append(base.configs, domain.NodeConfig{
				Key: key, Name: string(key), Protocol: "socks5", Server: "127.0.0.1", Port: 20000 + i*10 + j, SourceIDs: []int64{1},
			})
			base.health[key] = domain.Health{LatencyMS: int64Ptr(90)}
		}
		base.quality[landing] = domain.NodeQualityState{NodeKey: landing, Tier: domain.NodeTierNormal}
		store.sweepNodes = append(store.sweepNodes, domain.Node{
			NodeBase: domain.NodeBase{
				Key: landing, Name: string(landing), Protocol: "socks5", Server: "127.0.0.1", Port: 20000 + i*10,
				Sources: []domain.SourceRef{{SourceID: 1, Present: true}},
			},
		})
		// The model keeps one active path per landing; the sweep fixture starts
		// every landing on its direct path.
		paths := []domain.NodeAccessPath{testPath(landing, landing)}
		if _, err := base.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, start, func(domain.NodeAccessLanding) []domain.NodeAccessPath {
			return paths
		}); err != nil {
			t.Fatalf("CreateNodeAccessLandingWithPaths %d: %v", i, err)
		}
		f.chains = append(f.chains, sweepDirectChain{landing: landing, direct: paths[0]})
	}
	return f
}

// directSample returns the current direct path row of one landing.
func (f *sweepDirectFixture) directSample(t *testing.T, chainIdx int) (domain.NodeAccessPath, bool) {
	t.Helper()
	paths, err := f.store.memStore.ListNodeAccessPaths(context.Background(), f.chains[chainIdx].landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths: %v", err)
	}
	if len(paths) != 1 || paths[0].Tag != f.chains[chainIdx].direct.Tag {
		return domain.NodeAccessPath{}, false
	}
	return paths[0], true
}

func (f *sweepDirectFixture) setDirectSample(t *testing.T, chainIdx int, latencyMS *int64, checkedAt time.Time) {
	t.Helper()
	landing := f.chains[chainIdx].landing
	if ok, err := f.store.memStore.SetNodeAccessPathSample(context.Background(), landing, f.chains[chainIdx].direct.Tag, latencyMS, checkedAt); err != nil || !ok {
		t.Fatalf("seed direct sample %s = %v, %v", landing, ok, err)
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
			got := nodeSweepSampleForDirectCandidate(tc.outcome, tc.opts, pathProbeOptions(tc.set))
			if got != tc.want {
				t.Fatalf("nodeSweepSampleForDirectCandidate = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestLateSweepPreservesNewerPathSample: a sweep heartbeat with an older
// outcome timestamp must not overwrite a newer path sample (e.g. from a scan).
func TestLateSweepPreservesNewerPathSample(t *testing.T) {
	f := newSweepDirectFixture(t, 1, nil, nil)
	key := f.chains[0].landing
	at, ms := f.clock.now, int64(35)
	// Seed a newer path sample (e.g. from a relay scan) before the late sweep.
	if ok, err := f.store.memStore.SetNodeAccessPathSample(context.Background(), key, f.chains[0].direct.Tag, &ms, at); err != nil || !ok {
		t.Fatalf("seed path sample = %v, %v", ok, err)
	}
	f.prober.byNode[key] = sweepDirectProberScript{out: ProbeOutcome{
		OK: true, LatencyMS: 700, LatencyTargetIndex: 1, LatencyURL: f.u1, At: at.Add(-time.Second),
	}}
	if result, err := f.app.Probes.Sweep(context.Background(), key); err != nil || !result.Applied {
		t.Fatalf("Sweep = %+v, %v", result, err)
	}
	got, ok := f.directSample(t, 0)
	if !ok || got.LatencyMS == nil || *got.LatencyMS != 35 || got.CheckedAt == nil || !got.CheckedAt.Equal(at) || f.store.sampleWriteN.Load() != 0 {
		t.Fatalf("late sweep overwrote the newer path sample: %+v writes=%d", got, f.store.sampleWriteN.Load())
	}
}

// TestSweepSuccessWritesDirectPathSample: a comparable heartbeat success on a
// direct current path refreshes that path's sample while other landings' paths
// and the retired per-path health batch are untouched.
func TestSweepSuccessWritesDirectPathSample(t *testing.T) {
	ctx := context.Background()
	f := newSweepDirectFixture(t, 1, nil, nil)
	idx := 0
	prevMS := int64(200)
	f.setDirectSample(t, idx, &prevMS, f.clock.now.Add(-time.Hour))
	outAt := f.clock.now.Add(-time.Second)
	f.prober.byNode[f.chains[idx].landing] = sweepDirectProberScript{out: ProbeOutcome{
		OK: true, LatencyMS: 140, LatencyTargetIndex: 1, LatencyURL: f.u1, At: outAt,
	}}

	res, err := f.app.Probes.Sweep(ctx, f.chains[idx].landing)
	if err != nil || !res.Applied || res.Suspect {
		t.Fatalf("Sweep result=%+v err=%v", res, err)
	}
	got, ok := f.directSample(t, idx)
	if !ok || got.LatencyMS == nil || *got.LatencyMS != 140 || got.CheckedAt == nil || !got.CheckedAt.Equal(outAt) {
		t.Fatalf("sweep success path sample = %+v, want 140ms at %v", got, outAt)
	}
	if wantTag := "n:" + string(f.chains[idx].landing); f.chains[idx].direct.Tag != wantTag {
		t.Fatalf("direct path tag = %q, want %q", f.chains[idx].direct.Tag, wantTag)
	}
	if writes := f.store.sampleWriteN.Load(); writes != 1 {
		t.Fatalf("path sample writes = %d, want 1 (single direct current path)", writes)
	}
	if h := f.store.health[f.chains[idx].landing]; h.LatencyMS == nil || *h.LatencyMS != 140 || h.CheckedAt == nil || h.FailStreak != 0 {
		t.Fatalf("node health after sweep = %+v, want heartbeat success 140ms", h)
	}
	if f.bus != nil {
		for _, evt := range f.bus.snapshot() {
			if evt.Type == domain.EventNodeAccessMeasured {
				t.Fatalf("retired node.access_measured event emitted: %+v", evt)
			}
		}
	}
}

// TestSweepFailureRefreshesCheckedAtAndNodeHealth: a full-timeout failure is
// comparable evidence: it keeps the direct latency but advances checked_at and
// records the node failure streak; the path stays active.
func TestSweepFailureRefreshesCheckedAtAndNodeHealth(t *testing.T) {
	ctx := context.Background()
	f := newSweepDirectFixture(t, 1, nil, nil)
	outAt := f.clock.now.Add(-time.Millisecond)
	prevMS := int64(200)
	f.setDirectSample(t, 0, &prevMS, f.clock.now.Add(-time.Hour))
	f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
		OK: false, Error: "i/o timeout", LatencyTargetIndex: 0, At: outAt,
	}}
	res, err := f.app.Probes.Sweep(ctx, f.chains[0].landing)
	if err != nil || res.Suspect {
		t.Fatalf("Sweep result=%+v err=%v (total=1 below min sample, must not be suspect)", res, err)
	}
	got, ok := f.directSample(t, 0)
	if !ok || got.LatencyMS == nil || *got.LatencyMS != 200 || got.CheckedAt == nil || !got.CheckedAt.Equal(outAt) {
		t.Fatalf("failure sample = %+v, want latency kept at 200ms and checked_at advanced to %v", got, outAt)
	}
	h := f.store.health[f.chains[0].landing]
	if h.FailStreak != 1 || h.CheckedAt == nil || !h.CheckedAt.Equal(outAt) || h.LastError != "i/o timeout" {
		t.Fatalf("node health after failure sweep = %+v", h)
	}
}

func TestSweepShortTimeoutRecoveryFailureIgnored(t *testing.T) {
	ctx := context.Background()
	f := newSweepDirectFixture(t, 1, nil, nil)
	until := f.clock.now.Add(time.Hour)
	f.store.mu.Lock()
	f.store.health[f.chains[0].landing] = domain.Health{FailStreak: 4, DisabledUntil: &until}
	f.store.mu.Unlock()
	prevMS := int64(90)
	prevAt := f.clock.now.Add(-time.Hour)
	f.setDirectSample(t, 0, &prevMS, prevAt)
	f.prober.byNode[f.chains[0].landing] = sweepDirectProberScript{out: ProbeOutcome{
		OK: false, Error: "context deadline exceeded", At: f.clock.now,
	}}
	res, err := f.app.Probes.Sweep(ctx, f.chains[0].landing)
	if err != nil || res.Suspect || !res.Applied {
		t.Fatalf("Sweep result=%+v err=%v", res, err)
	}
	got, _ := f.directSample(t, 0)
	if got.LatencyMS == nil || *got.LatencyMS != 90 || got.CheckedAt == nil || !got.CheckedAt.Equal(prevAt) || f.store.sampleWriteN.Load() != 0 {
		t.Fatalf("short-timeout recovery failure changed the direct sample: %+v writes=%d", got, f.store.sampleWriteN.Load())
	}
}

// TestSweepUnusableSamplesLeaveDirectPathUntouched: fallback-target success,
// prober errors, infrastructure failures and short-timeout recovery failures
// are not comparable samples, so the stored direct sample stays unchanged.
func TestSweepUnusableSamplesLeaveDirectPathUntouched(t *testing.T) {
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
			until := f.clock.now.Add(time.Hour)
			f.store.mu.Lock()
			f.store.health[f.chains[0].landing] = domain.Health{FailStreak: 3, DisabledUntil: &until}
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
			beforeMS := int64(100)
			beforeAt := f.clock.now.Add(-time.Hour)
			f.setDirectSample(t, 0, &beforeMS, beforeAt)
			f.store.sampleWriteN.Store(0)
			tc.mutate(f)
			if _, err := f.app.Probes.Sweep(ctx, f.chains[0].landing); err != nil {
				t.Fatalf("Sweep: %v", err)
			}
			got, ok := f.directSample(t, 0)
			if !ok || got.LatencyMS == nil || *got.LatencyMS != 100 || got.CheckedAt == nil || !got.CheckedAt.Equal(beforeAt) || f.store.sampleWriteN.Load() != 0 {
				t.Fatalf("direct sample changed on unusable sweep sample: got=%+v writes=%d", got, f.store.sampleWriteN.Load())
			}
			nodeHealth := f.store.health[f.chains[0].landing]
			if nodeHealth.CheckedAt == nil {
				// Node health persistence itself must have happened for non-suspect rounds.
				t.Fatalf("node health was not persisted by sweep: %+v", nodeHealth)
			}
		})
	}
}

// TestSweepSuspectRoundDoesNotTouchDirectPaths: a suspect round is not applied:
// no path sample writes and no node health or path sample changes.
func TestSweepSuspectRoundDoesNotTouchDirectPaths(t *testing.T) {
	f := newSweepDirectFixture(t, 6, nil, nil)
	for i := range f.chains {
		beforeMS := int64(100)
		beforeAt := f.clock.now.Add(-time.Hour)
		f.setDirectSample(t, i, &beforeMS, beforeAt)
		f.store.mu.Lock()
		f.store.health[f.chains[i].landing] = domain.Health{}
		f.store.mu.Unlock()
		f.prober.byNode[f.chains[i].landing] = sweepDirectProberScript{out: ProbeOutcome{OK: false, Error: "i/o timeout"}}
	}
	f.store.sampleWriteN.Store(0)
	res, err := f.app.Probes.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !res.Suspect || res.Applied {
		t.Fatalf("expected suspect unapplied sweep, got %+v", res)
	}
	if f.store.sampleWriteN.Load() != 0 {
		t.Fatalf("suspect round issued %d path sample writes, want 0", f.store.sampleWriteN.Load())
	}
	for i := range f.chains {
		got, ok := f.directSample(t, i)
		if !ok || got.LatencyMS == nil || *got.LatencyMS != 100 {
			t.Fatalf("landing %d direct sample changed on suspect sweep: %+v", i, got)
		}
		if h := f.store.health[f.chains[i].landing]; h.CheckedAt != nil || h.FailStreak != 0 {
			t.Fatalf("landing %d node health changed on suspect sweep: %+v", i, h)
		}
	}
}

// TestSweepTransitCurrentPathNotOverwritten: a landing whose single current
// path is a relay transit keeps that path's own measurement; only a direct
// current path receives the node heartbeat sample.
func TestSweepTransitCurrentPathNotOverwritten(t *testing.T) {
	ctx := context.Background()
	f := newSweepDirectFixture(t, 1, nil, nil)
	landing := f.chains[0].landing
	relay := domain.NodeKey("nk_relay_0_a")
	transit := memSamplePath(testPath(landing, relay, landing), 55, f.clock.now.Add(-time.Hour))
	replaceProbeLandingPaths(t, f.store.memStore, landing, []domain.NodeAccessPath{transit}, &f.clock.now)
	outAt := f.clock.now.Add(-time.Second)
	f.prober.byNode[landing] = sweepDirectProberScript{out: ProbeOutcome{
		OK: true, LatencyMS: 140, LatencyTargetIndex: 1, LatencyURL: f.u1, At: outAt,
	}}
	if _, err := f.app.Probes.Sweep(ctx, landing); err != nil {
		t.Fatal(err)
	}
	got := mustListNodeAccessPaths(t, f.store.memStore, landing)
	if len(got) != 1 || got[0].Tag != transit.Tag || got[0].LatencyMS == nil || *got[0].LatencyMS != 55 || got[0].CheckedAt == nil || !got[0].CheckedAt.Equal(transit.CheckedAt.UTC()) {
		t.Fatalf("transit current path changed by sweep: %+v", got)
	}
	if writes := f.store.sampleWriteN.Load(); writes != 0 {
		t.Fatalf("path sample writes = %d, want 0 for a transit current path", writes)
	}
	if h := f.store.health[landing]; h.LatencyMS == nil || *h.LatencyMS != 140 {
		t.Fatalf("node health not updated by heartbeat 140ms: %+v", h)
	}
}

func TestSweepPathSampleWriteFailuresAreNonFatal(t *testing.T) {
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
			f.store.setSampleErr(tc.err)
			res, err := f.app.Probes.Sweep(context.Background())
			if err != nil || !res.Applied || res.Succeeded != 2 {
				t.Fatalf("Sweep failed because path sample write failed: res=%+v err=%v", res, err)
			}
			for _, ch := range f.chains {
				h, ok := f.store.health[ch.landing]
				if !ok || h.CheckedAt == nil || h.LatencyMS == nil || *h.LatencyMS != 120 || h.FailStreak != 0 {
					t.Fatalf("node health not persisted for %s: %+v ok=%v", ch.landing, h, ok)
				}
			}
		})
	}
}

// TestSweepMultiLandingWritesAndReadsAreBounded: per-sweep reads do not scale
// with the landing count, and each eligible direct current path gets exactly
// one sample write.
func TestSweepMultiLandingWritesAndReadsAreBounded(t *testing.T) {
	run := func(n int) (int32, int32, int32, int32, int32, int) {
		engine := &basePushEngine{}
		bus := &captureBus{}
		f := newSweepDirectFixture(t, n, engine, bus)
		f.store.listLandingsN.Store(0)
		f.store.listAllPathsN.Store(0)
		f.store.listPathsN.Store(0)
		f.store.getLandingN.Store(0)
		f.store.sampleWriteN.Store(0)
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
		evals := len(engine.evaluated)
		engine.mu.Unlock()
		// The retired event must not be emitted at all.
		if measuredEvents != 0 {
			t.Fatalf("node.access_measured events = %d, want 0", measuredEvents)
		}
		return f.store.listLandingsN.Load(), f.store.listAllPathsN.Load(), f.store.listPathsN.Load(),
			f.store.getLandingN.Load(), f.store.sampleWriteN.Load(), evals
	}
	lc1, la1, lp1, gl1, bw1, ev1 := run(3)
	lc2, la2, lp2, gl2, bw2, ev2 := run(40)
	if lc1 != lc2 || la1 != la2 {
		t.Fatalf("ListNodeAccessLandings/ListAllNodeAccessPaths scaled with landing count: N=3 (%d,%d) N=40 (%d,%d)", lc1, la1, lc2, la2)
	}
	if la1 > 2 {
		t.Fatalf("ListAllNodeAccessPaths calls per sweep = %d, want at most 2 (direct samples + policy)", la1)
	}
	if lc1 > 3 {
		t.Fatalf("ListNodeAccessLandings calls per sweep = %d, want at most 3 (policy build + selection evaluations)", lc1)
	}
	if lp1 != 0 || lp2 != 0 {
		t.Fatalf("ListNodeAccessPaths called per landing: %d / %d (sweep uses ListAllNodeAccessPaths)", lp1, lp2)
	}
	if gl1 != 0 || gl2 != 0 {
		t.Fatalf("GetNodeAccessLanding called per landing during sweep: %d / %d", gl1, gl2)
	}
	if bw1 != 3 || bw2 != 40 {
		t.Fatalf("path sample writes = %d / %d, want one per eligible direct landing (3/40)", bw1, bw2)
	}
	// Selections are evaluated once by the sweep's policy publish and once by
	// the final PushHealth, never per extra path.
	if ev1 != 2*3 || ev2 != 2*40 {
		t.Fatalf("selection evaluations = %d / %d, want 2 per landing (6/80)", ev1, ev2)
	}
}

func tagsOf(targets []ProbeTarget) []string {
	out := make([]string, 0, len(targets))
	for _, t := range targets {
		out = append(out, t.Tag)
	}
	return out
}
