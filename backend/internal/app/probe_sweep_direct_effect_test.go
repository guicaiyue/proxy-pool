package app

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// This file is intentionally self-contained with respect to step-2c symbols:
// only APIs present before and after step 2c are used so the identical file
// compiles and runs on the pre-change tree and on the changed tree.

type effectSimStore struct {
	*memStore
	landingNodes []domain.Node
}

func (s *effectSimStore) ListNodes(context.Context, NodeFilter, Page) ([]domain.Node, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.Node, len(s.landingNodes))
	for i, n := range s.landingNodes {
		cp := n
		if h, ok := s.health[n.Key]; ok {
			cp.Health = h
		}
		out[i] = cp
	}
	return out, "", nil
}

func (s *effectSimStore) GetNode(_ context.Context, key domain.NodeKey) (domain.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.landingNodes {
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

func (s *effectSimStore) UpdateNodeHealth(_ context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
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

func (s *effectSimStore) PutNodeProfile(context.Context, domain.NodeKey, domain.NodeProfile) error {
	return nil
}

type effectSimProber struct {
	directCandDials atomic.Int64
	relayCandDials  atomic.Int64

	mu    sync.Mutex
	calls []ProbeTarget
}

func (p *effectSimProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	lat := int64(110)
	u := ""
	if len(opts.LatencyURLs) > 0 {
		u = opts.LatencyURLs[0]
	}
	if target.Kind == ProbeTargetNodeAccessPath {
		p.mu.Lock()
		p.calls = append(p.calls, target)
		p.mu.Unlock()
		if strings.HasPrefix(target.Tag, "n:") {
			p.directCandDials.Add(1)
		} else if strings.HasPrefix(target.Tag, "p:") {
			p.relayCandDials.Add(1)
			lat = 135
		}
	}
	return ProbeOutcome{OK: true, LatencyMS: lat, LatencyTargetIndex: 1, LatencyURL: u}, nil
}

// pathCallsSince returns the node-access path probe targets recorded from index from.
func (p *effectSimProber) pathCallsSince(from int) ([]ProbeTarget, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := len(p.calls)
	if from > total {
		from = total
	}
	return append([]ProbeTarget(nil), p.calls[from:]...), total
}

func TestSweepDirectReuseEffectSimulation(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.settings.ProbeLatencyURLs = []string{"https://hb.example/204"}
	base.settings.ProbeTimeoutMS = 8000
	store := &effectSimStore{memStore: base}
	start := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	clock := &fixedClock{now: start}
	prober := &effectSimProber{}

	chains := make([]domain.NodeKey, 0, 10)
	port := 31000
	for i := 0; i < 10; i++ {
		landing := domain.NodeKey(fmt.Sprintf("nk_eff_l%d", i))
		lat := int64(110)
		base.configs = append(base.configs, domain.NodeConfig{Key: landing, Name: string(landing), Protocol: "socks5", Server: "127.0.0.1", Port: port})
		base.health[landing] = domain.Health{LatencyMS: &lat}
		port++
		base.quality[landing] = domain.NodeQualityState{NodeKey: landing, Tier: domain.NodeTierNormal}
		store.landingNodes = append(store.landingNodes, domain.Node{
			NodeBase: domain.NodeBase{
				Key: landing, Name: string(landing), Protocol: "socks5", Server: "127.0.0.1",
				Port: port, Sources: []domain.SourceRef{{SourceID: 1, Present: true}},
			},
		})
		// Each landing has a single active direct path (the model keeps at most
		// one active path per landing); the relay nodes below are available if
		// a reselect ever fired.
		for j := 0; j < 3; j++ {
			relay := domain.NodeKey(fmt.Sprintf("nk_eff_r%d_%d", i, j))
			rlat := int64(130 + j*10)
			base.configs = append(base.configs, domain.NodeConfig{Key: relay, Name: string(relay), Protocol: "socks5", Server: "127.0.0.1", Port: port})
			base.health[relay] = domain.Health{LatencyMS: &rlat}
			port++
		}
		if _, err := base.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, start, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{testPath(l.LandingNodeKey, l.LandingNodeKey)}
		}); err != nil {
			t.Fatalf("CreateNodeAccessLandingWithPaths: %v", err)
		}
		chains = append(chains, landing)
	}

	a, err := New(Deps{
		Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}, NodeAccessMaxLandings: testNodeAccessMaxLandings,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)

	// Simulate 30 minutes: sweep every 300s; T2 tier job tick every 10s
	// (semantic period 300s, deterministic per-chain slots). Sweep heartbeats
	// also refresh the direct path sample, so the tier cadence is measured from
	// the node-access path probe calls themselves.
	lastProbe := map[domain.NodeKey]time.Time{}
	gaps := map[domain.NodeKey][]float64{}
	seenCalls := 0
	for tick := 0; tick < 180; tick++ {
		clock.now = start.Add(time.Duration(tick) * 10 * time.Second)
		if tick%30 == 0 {
			res, err := a.Probes.Sweep(ctx)
			if err != nil || !res.Applied {
				t.Fatalf("Sweep tick=%d res=%+v err=%v", tick, res, err)
			}
		}
		if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatalf("tier tick=%d: %v", tick, err)
		}
		for _, landing := range chains {
			paths := mustListNodeAccessPaths(t, base, landing)
			if len(paths) != 1 || paths[0].Tag != domain.PathTerminalTag([]domain.NodeKey{landing}) {
				t.Fatalf("landing %s current path changed: %+v", landing, paths)
			}
		}
		calls, total := prober.pathCallsSince(seenCalls)
		seenCalls = total
		for _, call := range calls {
			at := clock.now
			if prev, ok := lastProbe[call.NodeKey]; ok && at.After(prev) {
				gaps[call.NodeKey] = append(gaps[call.NodeKey], at.Sub(prev).Seconds())
			}
			lastProbe[call.NodeKey] = at
		}
	}

	var allGaps []float64
	for _, landing := range chains {
		g := gaps[landing]
		if len(g) < 4 {
			t.Fatalf("landing %s path probe gaps = %v, want repeated tier probes", landing, g)
		}
		// The first gap is the partial period from the fixture start to the
		// landing's first slot; every later gap is exactly one T2 interval.
		if g[0] <= 0 || g[0] > 300 {
			t.Fatalf("landing %s first gap = %.1fs, want inside the first T2 interval", landing, g[0])
		}
		for _, gap := range g[1:] {
			if gap != 300 {
				t.Fatalf("landing %s steady path probe gap = %.1fs, want one T2 interval (300s): %v", landing, gap, g)
			}
		}
		allGaps = append(allGaps, g[1:]...)
	}
	var sum float64
	for _, gap := range allGaps {
		sum += gap
	}
	meanGap := sum / float64(len(allGaps))
	directDials := prober.directCandDials.Load()
	relayDials := prober.relayCandDials.Load()
	t.Logf("direct dials=%d relay dials=%d path mean interval=%.3fs samples=%d", directDials, relayDials, meanGap, len(allGaps))
	if directDials == 0 {
		t.Fatal("simulation never probed the current direct path")
	}
	// A healthy sub-threshold direct path is kept: no relay candidate is dialed
	// and no comparison replaces the single current path.
	if relayDials != 0 {
		t.Fatalf("relay candidate dials = %d, want 0 (direct path kept under threshold)", relayDials)
	}
}
