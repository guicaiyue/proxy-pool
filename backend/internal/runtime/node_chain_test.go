package runtime

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type nodeChainClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *nodeChainClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *nodeChainClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func nodeChainCandidate(chainID int64, slot int, landing domain.NodeKey, hops ...domain.NodeKey) domain.ChainCandidate {
	return domain.ChainCandidate{
		ChainID: chainID,
		Slot:    slot,
		Hops:    hops,
		PathKey: domain.NodeChainPathKey(chainID, landing, hops),
		Active:  true,
	}
}

func nodeChainNodeConfigs() []domain.NodeConfig {
	return []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
		testNode("nk_l", "socks", "127.0.0.3", 1082),
	}
}

func nodeChainRoutes() []domain.NodeRoute {
	return []domain.NodeRoute{
		{Key: "nk_a", Protocol: "socks"},
		{Key: "nk_b", Protocol: "socks"},
		{Key: "nk_l", Protocol: "socks"},
	}
}

func nodeChainPolicy(chainID int64, entryIDs []int64, landing domain.NodeKey, candidates []domain.ChainCandidate) domain.PolicySnapshot {
	entries := make([]domain.Entry, 0, len(entryIDs))
	for _, id := range entryIDs {
		cid := chainID
		entries = append(entries, domain.Entry{ID: id, Enabled: true, Mode: domain.EntryModeChain, ChainID: &cid})
	}
	return domain.PolicySnapshot{
		Entries: entries,
		Nodes:   nodeChainRoutes(),
		Chains: []domain.Chain{{
			ID:             chainID,
			Name:           "node",
			Enabled:        true,
			Mode:           domain.ChainModeNode,
			LandingNodeKey: landing,
			Candidates:     candidates,
		}},
	}
}

func setupNodeChainRuntime(t *testing.T, policy domain.PolicySnapshot, nodes []domain.NodeConfig, opts Options) (*Manager, *fakeBuilder) {
	t.Helper()
	b := newFakeBuilder()
	m := newTestManager(t, b, opts)
	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	if _, err := m.Apply(context.Background(), spec); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	m.SetPolicy(policy)
	return m, b
}

func TestBuildSpecNodeChainOnlyReferencedValidCandidates(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	chainID := int64(30)
	landing := domain.NodeKey("nk_l")
	entryChain := chainID
	referencedFixed := int64(34)
	specifyChain := int64(35)
	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{
			{ID: 1, Enabled: true, Mode: domain.EntryModeChain, ChainID: &entryChain},
			{ID: 2, Enabled: true, Mode: domain.EntryModeChain, ChainID: &referencedFixed},
			{ID: 3, Enabled: true, Mode: domain.EntryModeSpecify},
		},
		Accounts: []domain.Account{{
			ID: 1, EntryID: 3, Username: "alice", Enabled: true,
			Target: &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &specifyChain},
		}},
		Nodes: nodeChainRoutes(),
		Chains: []domain.Chain{
			{
				ID: chainID, Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
				Candidates: []domain.ChainCandidate{
					nodeChainCandidate(chainID, 0, landing, "nk_a", landing),
					nodeChainCandidate(chainID, 1, landing, landing),
					// invalid: last hop is not the landing node
					{ChainID: chainID, Slot: 2, Hops: []domain.NodeKey{"nk_a", "nk_b"}, PathKey: "bad2", Active: true},
					// inactive
					{ChainID: chainID, Slot: 3, Hops: []domain.NodeKey{"nk_b", landing}, PathKey: "bad3", Active: false},
					// missing node config
					nodeChainCandidate(chainID, 4, landing, "nk_missing", landing),
					// disabled node config
					nodeChainCandidate(chainID, 5, landing, "nk_disabled", landing),
					// landing repeated in the prefix
					{ChainID: chainID, Slot: 6, Hops: []domain.NodeKey{landing, "nk_b", landing}, PathKey: "bad6", Active: true},
				},
			},
			{
				// Unreferenced enabled node chain: no outbounds are built.
				ID: 31, Name: "node-unref", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
				Candidates: []domain.ChainCandidate{nodeChainCandidate(31, 0, landing, "nk_a", landing)},
			},
			{
				// Unreferenced auto chain keeps its existing prebuild behavior.
				ID: 32, Name: "auto-unref", Enabled: true, Mode: domain.ChainModeAuto,
				Candidates: []domain.ChainCandidate{nodeChainCandidate(32, 0, landing, "nk_a", landing)},
			},
			{
				// Unreferenced fixed chains are not built.
				ID: 33, Name: "fixed-unref", Enabled: true, Mode: domain.ChainModeFixed,
				Hops: []domain.NodeKey{"nk_a"},
			},
			{
				ID: referencedFixed, Name: "fixed-ref", Enabled: true, Mode: domain.ChainModeFixed,
				Hops: []domain.NodeKey{"nk_a", "nk_b"},
			},
			{
				// Referenced only by a specify account target.
				ID: specifyChain, Name: "node-specify", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
				Candidates: []domain.ChainCandidate{nodeChainCandidate(specifyChain, 0, landing, "nk_b", landing)},
			},
		},
	}
	nodes := append(nodeChainNodeConfigs(), testNode("nk_disabled", "socks", "127.0.0.4", 1083))
	nodes[len(nodes)-1].Disabled = true

	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	byTag := map[string]domain.OutboundSpec{}
	for _, ob := range spec.Outbounds {
		byTag[ob.Tag] = ob
	}

	hop0, ok := byTag[domain.AutoChainTag(chainID, 0, 0)]
	if !ok || hop0.Detour != "" || hop0.Server != "127.0.0.1" {
		t.Fatalf("node candidate hop0 = %+v (ok=%v)", hop0, ok)
	}
	hop1, ok := byTag[domain.AutoChainTag(chainID, 0, 1)]
	if !ok || hop1.Detour != domain.AutoChainTag(chainID, 0, 0) || hop1.Server != "127.0.0.3" {
		t.Fatalf("node candidate hop1 = %+v (ok=%v)", hop1, ok)
	}
	direct, ok := byTag[domain.AutoChainTag(chainID, 1, 0)]
	if !ok || direct.Detour != "" || direct.Server != "127.0.0.3" {
		t.Fatalf("direct landing candidate = %+v (ok=%v)", direct, ok)
	}
	for _, slot := range []int{2, 3, 4, 5, 6} {
		if _, ok := byTag[domain.AutoChainTag(chainID, slot, 0)]; ok {
			t.Fatalf("invalid candidate slot %d was built", slot)
		}
	}
	for tag := range byTag {
		if strings.HasPrefix(tag, "ac:31:") {
			t.Fatalf("unreferenced node chain was built: %s", tag)
		}
		if strings.HasPrefix(tag, "c:33:") {
			t.Fatalf("unreferenced fixed chain was built: %s", tag)
		}
	}
	if _, ok := byTag[domain.AutoChainTag(32, 0, 0)]; !ok {
		t.Fatal("unreferenced auto chain candidate missing")
	}
	if _, ok := byTag[domain.ChainTag(referencedFixed, 0)]; !ok {
		t.Fatal("referenced fixed chain missing")
	}
	tag := domain.AutoChainTag(specifyChain, 0, 1)
	if ob, ok := byTag[tag]; !ok || ob.Detour != domain.AutoChainTag(specifyChain, 0, 0) || ob.Server != "127.0.0.3" {
		t.Fatalf("specify-referenced node chain candidate = %+v (ok=%v)", ob, ok)
	}
}

func TestRuntimeNodeChainSharedSelectionToleranceAndDwell(t *testing.T) {
	clock := &nodeChainClock{now: time.Unix(1_700_000_000, 0).UTC()}
	chainID := int64(40)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, []int64{1, 2}, landing, []domain.ChainCandidate{c0, c1})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{Now: clock.Now})
	m.SetAutoChainTolerance(50)
	pk0, pk1 := c0.PathKey, c1.PathKey

	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(100), pk1: candidateHealth(40)})
	for _, entry := range []int64{1, 2} {
		d, err := m.Decide(entry, "")
		if err != nil {
			t.Fatalf("Decide(entry=%d): %v", entry, err)
		}
		if d.Node != landing || d.ChainID != chainID || d.PathKey != pk1 || d.CandidateSlot != 1 ||
			d.Tag != domain.AutoChainTerminalTag(chainID, 1, 2) {
			t.Fatalf("entry %d decision = %+v", entry, d)
		}
	}
	// Both entries share one chain-level selection state key (n:<chainID>).
	m.nodeSelMu.Lock()
	if len(m.nodeSel) != 1 {
		t.Fatalf("node selection keys = %v", m.nodeSel)
	}
	if _, ok := m.nodeSel[nodeChainSelectionKey(chainID)]; !ok {
		t.Fatalf("missing shared key n:%d: %v", chainID, m.nodeSel)
	}
	m.nodeSelMu.Unlock()

	// A better candidate within tolerance is ignored even after dwell expires.
	clock.Advance(121 * time.Second)
	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(20), pk1: candidateHealth(40)})
	if d, err := m.Decide(1, ""); err != nil || d.PathKey != pk1 {
		t.Fatalf("within tolerance decision = %+v, err=%v", d, err)
	}

	// Beyond tolerance switches only after dwell; a fresh switch starts a new
	// dwell window.
	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(10), pk1: candidateHealth(100)})
	d, err := m.Decide(1, "")
	if err != nil || d.PathKey != pk0 || d.CandidateSlot != 0 || d.Node != landing ||
		d.Tag != domain.AutoChainTerminalTag(chainID, 0, 2) {
		t.Fatalf("switch decision = %+v, err=%v", d, err)
	}
	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(100), pk1: candidateHealth(10)})
	clock.Advance(119 * time.Second)
	if d, err := m.Decide(2, ""); err != nil || d.PathKey != pk0 {
		t.Fatalf("dwell-active decision = %+v, err=%v", d, err)
	}
	clock.Advance(2 * time.Second)
	if d, err := m.Decide(2, ""); err != nil || d.PathKey != pk1 || d.Node != landing {
		t.Fatalf("dwell-expired decision = %+v, err=%v", d, err)
	}
}

func TestRuntimeNodeChainLandingDownIsTargetUnavailableNoFallback(t *testing.T) {
	chainID := int64(41)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, []int64{1}, landing, []domain.ChainCandidate{c0, c1})
	m, b := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	m.SetHealth(domain.HealthIndex{landing: {State: domain.HealthDown}})

	_, err := m.Decide(1, "")
	if codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("landing down code = %q (err=%v)", codeOf(err), err)
	}
	if err == nil || !strings.Contains(err.Error(), "landing") {
		t.Fatalf("landing down error = %v", err)
	}
	// Dialing must not touch any candidate/other outbound.
	if _, err := m.Dial(context.Background(), 1, "", "tcp", "example.com", 443); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("Dial landing down code = %q", codeOf(err))
	}
	if calls := b.lastEngine().callsCopy(); len(calls) != 0 {
		t.Fatalf("landing down dialed outbounds: %+v", calls)
	}

	// Disabled landing node config also yields target_unavailable.
	m.SetHealth(domain.HealthIndex{})
	disabledPolicy := policy
	disabledPolicy.Nodes = append([]domain.NodeRoute(nil), policy.Nodes...)
	for i := range disabledPolicy.Nodes {
		if disabledPolicy.Nodes[i].Key == landing {
			disabledPolicy.Nodes[i].Disabled = true
		}
	}
	m.SetPolicy(disabledPolicy)
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("landing disabled code = %q (err=%v)", codeOf(err), err)
	}

	// Missing landing node route is also target_unavailable.
	missing := policy
	missing.Nodes = []domain.NodeRoute{{Key: "nk_a", Protocol: "socks"}, {Key: "nk_b", Protocol: "socks"}}
	m.SetPolicy(missing)
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("landing missing code = %q (err=%v)", codeOf(err), err)
	}
}

func TestRuntimeNodeChainUnavailableCases(t *testing.T) {
	chainID := int64(42)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, []int64{1}, landing, []domain.ChainCandidate{c0, c1})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})

	// All transit hops down: chain_unavailable, never fall back to another
	// landing or to direct dialing.
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthDown},
		"nk_b": {State: domain.HealthDown},
	})
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeChainUnavailable {
		t.Fatalf("all prefix hops down code = %q (err=%v)", codeOf(err), err)
	}
	m.SetHealth(domain.HealthIndex{})

	// No candidates at all.
	empty := policy
	empty.Chains = append([]domain.Chain(nil), policy.Chains...)
	empty.Chains[0].Candidates = nil
	m.SetPolicy(empty)
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeChainUnavailable {
		t.Fatalf("no candidates code = %q (err=%v)", codeOf(err), err)
	}

	// Invalid candidates (wrong landing / landing inside prefix) are ignored.
	invalid := policy
	invalid.Chains = append([]domain.Chain(nil), policy.Chains...)
	invalid.Chains[0].Candidates = []domain.ChainCandidate{
		{ChainID: chainID, Slot: 0, Hops: []domain.NodeKey{"nk_a", "nk_b"}, PathKey: "bad-last", Active: true},
		{ChainID: chainID, Slot: 1, Hops: []domain.NodeKey{landing, "nk_b", landing}, PathKey: "bad-prefix", Active: true},
	}
	m.SetPolicy(invalid)
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeChainUnavailable {
		t.Fatalf("invalid candidates code = %q (err=%v)", codeOf(err), err)
	}

	// Active candidate whose outbound tags were never built.
	unbuilt := policy
	unbuilt.Chains = append([]domain.Chain(nil), policy.Chains...)
	unbuilt.Chains[0].Candidates = []domain.ChainCandidate{nodeChainCandidate(chainID, 9, landing, "nk_a", landing)}
	m.SetPolicy(unbuilt)
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeChainUnavailable {
		t.Fatalf("unbuilt candidate code = %q (err=%v)", codeOf(err), err)
	}

	// Disabled chain.
	m.SetPolicy(policy)
	disabled := policy
	disabled.Chains = append([]domain.Chain(nil), policy.Chains...)
	disabled.Chains[0].Enabled = false
	m.SetPolicy(disabled)
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeChainUnavailable {
		t.Fatalf("disabled chain code = %q (err=%v)", codeOf(err), err)
	}

	// Candidate path health down is skipped in favor of another candidate.
	m.SetPolicy(policy)
	m.SetPathHealth(domain.PathHealthIndex{
		c0.PathKey: {State: domain.HealthDown},
		c1.PathKey: candidateHealth(80),
	})
	d, err := m.Decide(1, "")
	if err != nil || d.PathKey != c1.PathKey || d.Node != landing {
		t.Fatalf("down-candidate fallback decision = %+v, err=%v", d, err)
	}
	// All candidates down -> chain_unavailable.
	m.SetPathHealth(domain.PathHealthIndex{
		c0.PathKey: {State: domain.HealthDown},
		c1.PathKey: {State: domain.HealthDown},
	})
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeChainUnavailable {
		t.Fatalf("all candidates down code = %q (err=%v)", codeOf(err), err)
	}
}

func TestRuntimeNodeChainEvaluateTransitions(t *testing.T) {
	clock := &nodeChainClock{now: time.Unix(1_700_000_000, 0).UTC()}
	chainID := int64(43)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, []int64{1}, landing, []domain.ChainCandidate{c0, c1})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{Now: clock.Now})
	m.SetAutoChainTolerance(50)
	pk0, pk1 := c0.PathKey, c1.PathKey
	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(100), pk1: candidateHealth(40)})

	// Initial selection.
	tr, ok := m.EvaluateNodeChainSelection(chainID)
	if !ok {
		t.Fatal("initial evaluation returned no transition")
	}
	if tr.ChainID != chainID || tr.LandingNodeKey != landing || tr.OldPathKey != "" ||
		tr.NewPathKey != pk1 || len(tr.NewHops) != 2 || tr.NewHops[0] != "nk_b" || tr.NewHops[1] != landing ||
		tr.OldSlot != 0 || tr.NewSlot != 1 || tr.OldState != nodeChainStateUnavailable ||
		tr.NewState != string(domain.HealthHealthy) || tr.Reason != NodeChainReasonInitial || tr.ToleranceMS != 50 {
		t.Fatalf("initial transition = %+v", tr)
	}
	if _, ok := m.EvaluateNodeChainSelection(chainID); ok {
		t.Fatal("unchanged selection returned a transition")
	}

	// Faster candidate is only adopted after the dwell expires.
	clock.Advance(121 * time.Second)
	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(10), pk1: candidateHealth(100)})
	tr, ok = m.EvaluateNodeChainSelection(chainID)
	if !ok {
		t.Fatal("faster switch returned no transition")
	}
	if tr.OldPathKey != pk1 || tr.NewPathKey != pk0 || tr.OldSlot != 1 || tr.NewSlot != 0 ||
		len(tr.OldHops) != 2 || tr.OldHops[0] != "nk_b" || len(tr.NewHops) != 2 || tr.NewHops[0] != "nk_a" ||
		tr.Reason != NodeChainReasonFaster {
		t.Fatalf("faster transition = %+v", tr)
	}
	if _, ok := m.EvaluateNodeChainSelection(chainID); ok {
		t.Fatal("unchanged selection after switch returned a transition")
	}

	// Landing goes down: transition to unavailable, reported once.
	m.SetHealth(domain.HealthIndex{landing: {State: domain.HealthDown}})
	tr, ok = m.EvaluateNodeChainSelection(chainID)
	if !ok {
		t.Fatal("unavailable transition missing")
	}
	if tr.OldPathKey != pk0 || tr.NewPathKey != "" || len(tr.NewHops) != 0 || tr.NewSlot != 0 ||
		tr.NewState != nodeChainStateUnavailable || tr.Reason != NodeChainReasonCurrentUnavailable {
		t.Fatalf("unavailable transition = %+v", tr)
	}
	if _, ok := m.EvaluateNodeChainSelection(chainID); ok {
		t.Fatal("repeated unavailable returned a transition")
	}
	// Routing agrees with the evaluated state.
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("routing after landing down code = %q", codeOf(err))
	}

	// Landing recovers: transition back with reason recovered.
	m.SetHealth(domain.HealthIndex{})
	tr, ok = m.EvaluateNodeChainSelection(chainID)
	if !ok {
		t.Fatal("recovery transition missing")
	}
	if tr.OldPathKey != "" || tr.NewPathKey != pk0 || tr.NewState == nodeChainStateUnavailable ||
		tr.OldState != nodeChainStateUnavailable || tr.Reason != NodeChainReasonRecovered {
		t.Fatalf("recovery transition = %+v", tr)
	}

	// Disabling the chain cleans the state after reporting old -> unavailable.
	disabled := policy
	disabled.Chains = append([]domain.Chain(nil), policy.Chains...)
	disabled.Chains[0].Enabled = false
	m.SetPolicy(disabled)
	tr, ok = m.EvaluateNodeChainSelection(chainID)
	if !ok || tr.OldPathKey != pk0 || tr.NewPathKey != "" || tr.Reason != NodeChainReasonCurrentUnavailable {
		t.Fatalf("disable transition = %+v (ok=%v)", tr, ok)
	}
	if _, ok := m.EvaluateNodeChainSelection(chainID); ok {
		t.Fatal("disabled chain returned a second transition")
	}
	m.nodeSelMu.Lock()
	_, exists := m.nodeSel[nodeChainSelectionKey(chainID)]
	m.nodeSelMu.Unlock()
	if exists {
		t.Fatal("disabled chain state was not cleaned")
	}
}

func TestRuntimeNodeChainSelectionStateCleanedOnPolicyUpdate(t *testing.T) {
	chainID := int64(44)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	policy := nodeChainPolicy(chainID, []int64{1}, landing, []domain.ChainCandidate{c0})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	m.SetPathHealth(domain.PathHealthIndex{c0.PathKey: candidateHealth(50)})
	if _, err := m.Decide(1, ""); err != nil {
		t.Fatal(err)
	}
	m.setAutoPath("e:1:99", "auto-pk")
	key := nodeChainSelectionKey(chainID)
	m.nodeSelMu.Lock()
	if _, ok := m.nodeSel[key]; !ok {
		t.Fatal("node chain state missing after selection")
	}
	m.nodeSelMu.Unlock()

	deleted := policy
	deleted.Chains = nil
	m.SetPolicy(deleted)
	m.nodeSelMu.Lock()
	if _, ok := m.nodeSel[key]; ok {
		t.Fatal("deleted chain state was not pruned")
	}
	m.nodeSelMu.Unlock()
	if _, ok := m.EvaluateNodeChainSelection(chainID); ok {
		t.Fatal("deleted chain returned a transition")
	}
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeChainUnavailable {
		t.Fatalf("deleted chain code = %q", codeOf(err))
	}
	// Auto-chain selection state is untouched by node-chain cleanup.
	if got := m.currentAutoPath("e:1:99"); got != "auto-pk" {
		t.Fatalf("auto selection state = %q", got)
	}
}

func TestRuntimeFixedAndAutoChainsUnaffectedByNodeMode(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	chainID := int64(45)
	policy := basePolicy()
	policy.Entries = []domain.Entry{{ID: 4, Enabled: true, Mode: domain.EntryModeChain, ChainID: &chainID}}
	policy.Nodes = []domain.NodeRoute{{Key: "nk_a", Protocol: "socks"}, {Key: "nk_b", Protocol: "socks"}}
	policy.Chains = []domain.Chain{{ID: chainID, Enabled: true, Mode: domain.ChainModeFixed, Hops: []domain.NodeKey{"nk_a", "nk_b"}}}
	m.SetPolicy(policy)
	spec, err := m.BuildSpec(buildInput(policy,
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
	))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	d, err := m.Decide(4, "")
	if err != nil || d.Tag != "c:45:1" || d.Node != "nk_b" || d.ChainID != chainID {
		t.Fatalf("fixed decision = %+v, err=%v", d, err)
	}
}

func TestRuntimeNodeChainSpecifyAccountTarget(t *testing.T) {
	chainID := int64(46)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: 7, Enabled: true, Mode: domain.EntryModeSpecify}},
		Accounts: []domain.Account{
			{ID: 1, EntryID: 7, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &chainID}},
			{ID: 2, EntryID: 7, Username: "bob", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &chainID}},
		},
		Nodes: nodeChainRoutes(),
		Chains: []domain.Chain{{
			ID: chainID, Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
			Candidates: []domain.ChainCandidate{c0, c1},
		}},
	}
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	m.SetPathHealth(domain.PathHealthIndex{
		c0.PathKey: candidateHealth(100),
		c1.PathKey: candidateHealth(30),
	})
	for _, user := range []string{"alice", "bob"} {
		d, err := m.Decide(7, user)
		if err != nil {
			t.Fatalf("Decide(%s): %v", user, err)
		}
		if d.Node != landing || d.ChainID != chainID || d.PathKey != c1.PathKey ||
			d.Tag != domain.AutoChainTerminalTag(chainID, 1, 2) {
			t.Fatalf("specify decision(%s) = %+v", user, d)
		}
	}
}

func TestRuntimeNodeChainEvaluateSkipsDuringEngineBuildAndRecomputesAfterSwap(t *testing.T) {
	chainID := int64(47)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, []int64{1}, landing, []domain.ChainCandidate{c0, c1})
	m, b := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	m.SetPathHealth(domain.PathHealthIndex{c0.PathKey: candidateHealth(10), c1.PathKey: candidateHealth(100)})
	if d, err := m.Decide(1, ""); err != nil || d.PathKey != c0.PathKey {
		t.Fatalf("initial decision = %+v, err=%v", d, err)
	}
	if tr, ok := m.EvaluateNodeChainSelection(chainID); !ok || tr.NewPathKey != c0.PathKey {
		t.Fatalf("initial evaluation = %+v (ok=%v)", tr, ok)
	}

	// Policy drops the selected path and adds a candidate in a slot the old
	// engine never built (slot 2).
	c2 := nodeChainCandidate(chainID, 2, landing, "nk_b", landing)
	newPolicy := nodeChainPolicy(chainID, []int64{1}, landing, []domain.ChainCandidate{c2})
	m.SetPolicy(newPolicy)
	spec, err := m.BuildSpec(buildInput(newPolicy, nodeChainNodeConfigs()...))
	if err != nil {
		t.Fatal(err)
	}
	var evalDuringBuild bool
	b.mu.Lock()
	b.hook = func(ctx context.Context, spec domain.EngineSpec) error {
		_, changed := m.EvaluateNodeChainSelection(chainID)
		evalDuringBuild = changed
		return nil
	}
	b.mu.Unlock()
	if _, err := m.Apply(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	if evalDuringBuild {
		t.Fatal("evaluation during engine build reported a transient transition")
	}
	tr, ok := m.EvaluateNodeChainSelection(chainID)
	if !ok {
		t.Fatal("post-swap evaluation returned no transition")
	}
	if tr.OldPathKey != c0.PathKey || tr.NewPathKey != c2.PathKey || tr.NewSlot != 2 ||
		tr.Reason != NodeChainReasonCurrentUnavailable || tr.NewHops[len(tr.NewHops)-1] != landing {
		t.Fatalf("post-swap transition = %+v", tr)
	}
}

func TestRuntimeCurrentNodeChainPathReadOnly(t *testing.T) {
	chainID := int64(48)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, []int64{1}, landing, []domain.ChainCandidate{c0, c1})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	if _, ok := m.CurrentNodeChainPath(chainID); ok {
		t.Fatal("reader returned a path before any selection")
	}
	if _, ok := m.CurrentNodeChainPath(9999); ok {
		t.Fatal("reader returned a path for an unknown chain")
	}

	m.SetPathHealth(domain.PathHealthIndex{c0.PathKey: candidateHealth(100), c1.PathKey: candidateHealth(40)})
	decision, err := m.Decide(1, "")
	if err != nil {
		t.Fatalf("Decide: %v", err)
	}
	if decision.PathKey != c1.PathKey {
		t.Fatalf("decision path = %s, want %s", decision.PathKey, c1.PathKey)
	}
	key := nodeChainSelectionKey(chainID)
	m.nodeSelMu.Lock()
	st := m.nodeSel[key]
	if st == nil {
		m.nodeSelMu.Unlock()
		t.Fatal("selection state missing after Decide")
	}
	before := *st
	m.nodeSelMu.Unlock()

	got, ok := m.CurrentNodeChainPath(chainID)
	if !ok || got != c1.PathKey {
		t.Fatalf("CurrentNodeChainPath = %q ok=%v, want %s", got, ok, c1.PathKey)
	}
	// The reader is read-only: selection state and reported snapshot are
	// unchanged across repeated calls.
	m.nodeSelMu.Lock()
	after := *m.nodeSel[key]
	m.nodeSelMu.Unlock()
	if after.pathKey != before.pathKey || after.slot != before.slot || after.available != before.available ||
		!after.since.Equal(before.since) || !after.lastSwitch.Equal(before.lastSwitch) ||
		after.state != before.state || after.reported.pathKey != before.reported.pathKey ||
		after.reported.state != before.reported.state || after.reported.hadSelection != before.reported.hadSelection {
		t.Fatalf("reader mutated selection state: before=%+v after=%+v", before, after)
	}
	if got2, ok2 := m.CurrentNodeChainPath(chainID); !ok2 || got2 != got {
		t.Fatalf("second reader call = %q ok=%v, want stable %q", got2, ok2, got)
	}

	// Landing down clears availability; the reader reports no path.
	m.SetHealth(domain.HealthIndex{landing: {State: domain.HealthDown}})
	if _, err := m.Decide(1, ""); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("Decide with landing down code = %q", codeOf(err))
	}
	if got, ok := m.CurrentNodeChainPath(chainID); ok || got != "" {
		t.Fatalf("reader with landing down = %q ok=%v, want none", got, ok)
	}

	// Recovery selects a path again; the reader reflects it.
	m.SetHealth(domain.HealthIndex{})
	if _, err := m.Decide(1, ""); err != nil {
		t.Fatalf("Decide after recovery: %v", err)
	}
	if got, ok := m.CurrentNodeChainPath(chainID); !ok || got == "" {
		t.Fatalf("reader after recovery = %q ok=%v, want path", got, ok)
	}
}
