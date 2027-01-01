package app

import (
	"context"
	"fmt"
	"strings"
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

func (s *effectSimStore) PutNodeProfile(context.Context, domain.NodeKey, domain.NodeProfile) error {
	return nil
}

type effectSimProber struct {
	directCandDials atomic.Int64
	relayCandDials  atomic.Int64
}

func (p *effectSimProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	lat := int64(110)
	u := ""
	if len(opts.LatencyURLs) > 0 {
		u = opts.LatencyURLs[0]
	}
	if target.Kind == ProbeTargetNodeAccessPath {
		if strings.HasPrefix(target.Tag, "n:") {
			p.directCandDials.Add(1)
		} else if strings.HasPrefix(target.Tag, "p:") {
			p.relayCandDials.Add(1)
			lat = 135
		}
	}
	return ProbeOutcome{OK: true, LatencyMS: lat, LatencyTargetIndex: 1, LatencyURL: u}, nil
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

	type simChain struct {
		landing   domain.NodeKey
		relayTags []string
		directTag string
	}

	chains := make([]simChain, 0, 10)
	port := 31000
	for i := 0; i < 10; i++ {
		landing := domain.NodeKey(fmt.Sprintf("nk_eff_l%d", i))
		lat := int64(110)
		base.configs = append(base.configs, domain.NodeConfig{Key: landing, Name: string(landing), Protocol: "socks5", Server: "127.0.0.1", Port: port})
		base.health[landing] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
		port++
		base.quality[landing] = domain.NodeQualityState{NodeKey: landing, Tier: domain.NodeTierNormal}
		store.landingNodes = append(store.landingNodes, domain.Node{
			NodeBase: domain.NodeBase{
				Key: landing, Name: string(landing), Protocol: "socks5", Server: "127.0.0.1",
				Port: port, Sources: []domain.SourceRef{{SourceID: 1, Present: true}},
			},
		})
		hopsList := [][]domain.NodeKey{{landing}}
		relayTags := make([]string, 0, 3)
		for j := 0; j < 3; j++ {
			relay := domain.NodeKey(fmt.Sprintf("nk_eff_r%d_%d", i, j))
			rlat := int64(130 + j*10)
			base.configs = append(base.configs, domain.NodeConfig{Key: relay, Name: string(relay), Protocol: "socks5", Server: "127.0.0.1", Port: port})
			base.health[relay] = domain.Health{State: domain.HealthHealthy, LatencyMS: &rlat}
			port++
			hopsList = append(hopsList, []domain.NodeKey{relay, landing})
		}
		cands := make([]domain.NodeAccessPath, 0, len(hopsList))
		for i, hops := range hopsList {
			path := testPath(landing, hops...)
			path.ScanRank = i + 1
			cands = append(cands, path)
			if len(hops) > 1 {
				relayTags = append(relayTags, domain.PathTerminalTag(hops))
			}
		}
		if _, err := base.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, start, func(domain.NodeAccessLanding) []domain.NodeAccessPath {
			return cands
		}); err != nil {
			t.Fatalf("CreateNodeAccessLandingWithPaths: %v", err)
		}
		chains = append(chains, simChain{landing: landing, relayTags: relayTags, directTag: domain.PathTerminalTag([]domain.NodeKey{landing})})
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
	// (semantic period 300s, deterministic per-chain slots).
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
	}

	// Per-candidate mean interval between consecutive samples in RecentSamples,
	// averaged over all 30 relay candidates with >=2 samples; also pooled mean.
	var perCandIntervals float64
	var perCandCount int
	var pooledGaps float64
	var pooledCount int
	var directSamplesTotal int
	for _, ch := range chains {
		health, err := base.GetNodeAccessPathHealth(ctx, ch.landing)
		if err != nil {
			t.Fatal(err)
		}
		directSamplesTotal += health[ch.directTag].SampleCount
		for _, tag := range ch.relayTags {
			h := health[tag]
			n := len(h.RecentSamples)
			if n < 2 {
				continue
			}
			var sum float64
			for i := 1; i < n; i++ {
				gap := h.RecentSamples[i].At.Sub(h.RecentSamples[i-1].At).Seconds()
				sum += gap
				pooledGaps += gap
				pooledCount++
			}
			perCandIntervals += sum / float64(n-1)
			perCandCount++
		}
	}
	if prober.relayCandDials.Load() == 0 || perCandCount == 0 {
		t.Fatalf("simulation probed no relays: relayDials=%d perCandCount=%d", prober.relayCandDials.Load(), perCandCount)
	}
	meanPerCand := perCandIntervals / float64(perCandCount)
	pooledMean := pooledGaps / float64(pooledCount)
	fmt.Printf("EFFECT_RESULT direct_candidate_dials=%d relay_candidate_dials=%d relay_mean_interval_s=%.3f relay_pooled_interval_s=%.3f relay_cands_ge2=%d direct_samples_total=%d\n",
		prober.directCandDials.Load(), prober.relayCandDials.Load(), meanPerCand, pooledMean, perCandCount, directSamplesTotal)
	t.Logf("direct dials=%d relay dials=%d relay mean interval=%.3fs pooled=%.3fs (cands=%d) direct candidate samples total=%d",
		prober.directCandDials.Load(), prober.relayCandDials.Load(), meanPerCand, pooledMean, perCandCount, directSamplesTotal)
}
