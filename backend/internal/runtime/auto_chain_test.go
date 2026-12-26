package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func autoChainPolicy(entryID int64, chainID int64) domain.PolicySnapshot {
	return domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: entryID, Enabled: true, Mode: domain.EntryModeChain, ChainID: &chainID}},
		Nodes: []domain.NodeRoute{
			{Key: "nk_a", Protocol: "socks"},
			{Key: "nk_b", Protocol: "socks"},
		},
		Chains: []domain.Chain{{
			ID:      chainID,
			Name:    "auto",
			Enabled: true,
			Mode:    domain.ChainModeAuto,
			Candidates: []domain.ChainCandidate{
				{ChainID: chainID, Slot: 0, Hops: []domain.NodeKey{"nk_a", "nk_b"}, PathKey: "pa", Active: true},
				{ChainID: chainID, Slot: 1, Hops: []domain.NodeKey{"nk_b"}, PathKey: "pb", Active: true},
			},
		}},
	}
}

func candidateHealth(ewma float64) domain.ChainCandidateHealth {
	lat := int64(ewma)
	now := time.Now().UTC()
	return domain.ChainCandidateHealth{
		State:        domain.HealthHealthy,
		LatencyMS:    &lat,
		EWMAms:       ewma,
		P95ms:        ewma,
		SampleCount:  10,
		SuccessCount: 10,
		Source:       "active",
		CheckedAt:    &now,
		UpdatedAt:    now,
	}
}

func TestBuildSpecAutoChainCandidatesAndHash(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	policy := autoChainPolicy(1, 20)
	nodes := []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
	}
	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	byTag := map[string]domain.OutboundSpec{}
	for _, ob := range spec.Outbounds {
		byTag[ob.Tag] = ob
	}
	hop0, ok := byTag[domain.AutoChainTag(20, 0, 0)]
	if !ok || hop0.Detour != "" || hop0.Server != "127.0.0.1" {
		t.Fatalf("auto hop0 = %+v", hop0)
	}
	hop1, ok := byTag[domain.AutoChainTag(20, 0, 1)]
	if !ok || hop1.Detour != domain.AutoChainTag(20, 0, 0) || hop1.Server != "127.0.0.2" {
		t.Fatalf("auto hop1 = %+v", hop1)
	}
	if _, ok := byTag[domain.AutoChainTag(20, 1, 0)]; !ok {
		t.Fatalf("missing second candidate outbound: %v", byTag)
	}
	hash1, err := domain.EngineHash(spec)
	if err != nil {
		t.Fatal(err)
	}
	// Changing the candidate set changes the engine hash.
	policy2 := autoChainPolicy(1, 20)
	policy2.Chains[0].Candidates = policy2.Chains[0].Candidates[:1]
	spec2, err := m.BuildSpec(buildInput(policy2, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	hash2, err := domain.EngineHash(spec2)
	if err != nil {
		t.Fatal(err)
	}
	if hash1 == hash2 {
		t.Fatal("candidate set change did not change engine hash")
	}
}

func TestBuildSpecIncludesUnreferencedAutoChainCandidates(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	policy := autoChainPolicy(1, 20)
	policy.Entries = nil // no entry references the auto chain yet
	nodes := []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
	}
	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ob := range spec.Outbounds {
		if ob.Tag == domain.AutoChainTag(20, 0, 0) {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("unreferenced auto chain candidate outbound missing: %+v", spec.Outbounds)
	}
}

func TestRuntimeAutoChainSelectionHysteresisFallbackAndDialTag(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	ctx := context.Background()
	policy := autoChainPolicy(1, 20)
	policy.Chains[0].Candidates = []domain.ChainCandidate{
		{ChainID: 20, Slot: 0, Hops: []domain.NodeKey{"nk_a"}, PathKey: "pa", Active: true},
		{ChainID: 20, Slot: 1, Hops: []domain.NodeKey{"nk_b"}, PathKey: "pb", Active: true},
	}
	nodes := []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
	}
	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx, spec); err != nil {
		t.Fatal(err)
	}
	m.SetPolicy(policy)
	m.SetAutoChainTolerance(50)
	m.SetPathHealth(domain.PathHealthIndex{
		"pa": candidateHealth(100),
		"pb": candidateHealth(140),
	})
	decision, err := m.Decide(1, "")
	if err != nil {
		t.Fatal(err)
	}
	if decision.PathKey != "pa" || decision.Tag != domain.AutoChainTerminalTag(20, 0, 1) {
		t.Fatalf("initial decision = %+v", decision)
	}
	builds := b.buildCount()
	// Within tolerance: keep current path.
	m.SetPathHealth(domain.PathHealthIndex{
		"pa": candidateHealth(100),
		"pb": candidateHealth(60),
	})
	decision, err = m.Decide(1, "")
	if err != nil || decision.PathKey != "pa" {
		t.Fatalf("hysteresis decision = %+v, err=%v", decision, err)
	}
	if b.buildCount() != builds {
		t.Fatalf("path health update rebuilt engine: %d -> %d", builds, b.buildCount())
	}
	// Beyond tolerance: switch to the faster candidate.
	m.SetPathHealth(domain.PathHealthIndex{
		"pa": candidateHealth(100),
		"pb": candidateHealth(40),
	})
	decision, err = m.Decide(1, "")
	if err != nil || decision.PathKey != "pb" || decision.Tag != domain.AutoChainTerminalTag(20, 1, 1) {
		t.Fatalf("switch decision = %+v, err=%v", decision, err)
	}
	// Selected hop down: fall back to the usable candidate.
	m.SetHealth(domain.HealthIndex{"nk_b": {State: domain.HealthDown}})
	decision, err = m.Decide(1, "")
	if err != nil || decision.PathKey != "pa" {
		t.Fatalf("fallback decision = %+v, err=%v", decision, err)
	}

	// Candidate tags can be dialed directly for probing, bypassing health.
	m.SetHealth(domain.HealthIndex{"nk_b": {State: domain.HealthDown}})
	conn, err := m.DialTag(ctx, domain.AutoChainTag(20, 1, 0), "tcp", "example.com", 443)
	if err != nil {
		t.Fatalf("DialTag candidate: %v", err)
	}
	_ = conn.Close()
	calls := b.lastEngine().callsCopy()
	if len(calls) == 0 || calls[len(calls)-1].Tag != domain.AutoChainTag(20, 1, 0) {
		t.Fatalf("DialTag calls = %+v", calls)
	}
}

func TestRuntimeAutoChainSpecifyTargetAndMissingTagFallback(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	ctx := context.Background()
	chainID := int64(21)
	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: 2, Enabled: true, Mode: domain.EntryModeSpecify}},
		Accounts: []domain.Account{{ID: 1, EntryID: 2, Username: "alice", Enabled: true, Target: &domain.AccountTarget{
			Kind: domain.TargetKindChain, ChainID: &chainID,
		}}},
		Nodes: []domain.NodeRoute{{Key: "nk_a", Protocol: "socks"}, {Key: "nk_b", Protocol: "socks"}},
		Chains: []domain.Chain{{
			ID: chainID, Name: "auto", Enabled: true, Mode: domain.ChainModeAuto,
			Candidates: []domain.ChainCandidate{
				{ChainID: chainID, Slot: 0, Hops: []domain.NodeKey{"nk_a"}, PathKey: "pa", Active: true},
				{ChainID: chainID, Slot: 1, Hops: []domain.NodeKey{"nk_b"}, PathKey: "pb", Active: true},
			},
		}},
	}
	nodes := []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
	}
	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx, spec); err != nil {
		t.Fatal(err)
	}
	m.SetPolicy(policy)
	m.SetPathHealth(domain.PathHealthIndex{"pa": candidateHealth(100), "pb": candidateHealth(20)})
	decision, err := m.Decide(2, "alice")
	if err != nil || decision.PathKey != "pb" {
		t.Fatalf("specify auto decision = %+v, err=%v", decision, err)
	}
	// Removing the selected candidate from the policy makes the runtime choose
	// the remaining usable candidate.
	policy2 := policy
	policy2.Chains = append([]domain.Chain(nil), policy.Chains...)
	policy2.Chains[0].Candidates = policy2.Chains[0].Candidates[:1]
	m.SetPolicy(policy2)
	decision, err = m.Decide(2, "alice")
	if err != nil || decision.PathKey != "pa" {
		t.Fatalf("candidate removal fallback = %+v, err=%v", decision, err)
	}
}

var _ app.EngineRuntime = (*Manager)(nil)
