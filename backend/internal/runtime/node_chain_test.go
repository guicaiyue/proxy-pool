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

// nodeChainPolicy builds a policy with one managed node-access chain. Only
// system-maintained managed chains exist; BuildSpec emits their candidate
// outbounds.
func nodeChainPolicy(chainID int64, landing domain.NodeKey, candidates []domain.ChainCandidate) domain.PolicySnapshot {
	return domain.PolicySnapshot{
		Nodes: nodeChainRoutes(),
		Chains: []domain.Chain{{
			ID:             chainID,
			Name:           "node-access:" + string(landing),
			Enabled:        true,
			Mode:           domain.ChainModeNode,
			LandingNodeKey: landing,
			Managed:        true,
			MinHops:        1,
			MaxHops:        2,
			CandidateLimit: 4,
			Candidates:     candidates,
		}},
	}
}

// resolveNodeAccessForTest calls the runtime managed-path resolver directly,
// mirroring what an entry or node-bound account reaches through Decide.
func resolveNodeAccessForTest(m *Manager, landing domain.NodeKey) (RouteDecision, error) {
	p := m.policy.Load()
	if p == nil {
		return RouteDecision{}, codedError(app.CodeTargetUnavailable, "policy not loaded", ErrTargetUnavailable)
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	tags := newOutboundView(m.active.Load())
	return m.resolveNodeAccess(p, health, tags, landing)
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

// TestBuildSpecChainOutbounds pins which chain outbounds BuildSpec emits under
// the final model: only enabled managed node-access chains are built. Invalid
// candidates of a built chain are skipped.
func TestBuildSpecChainOutbounds(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	chainID := int64(30)
	landing := domain.NodeKey("nk_l")
	unmanagedChain := int64(35)
	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: 1, Enabled: true}},
		Accounts: []domain.Account{{
			ID: 1, EntryID: 1, Username: "alice", Enabled: true,
			Target: &domain.AccountTarget{NodeKey: "nk_a"},
		}},
		Nodes: nodeChainRoutes(),
		Chains: []domain.Chain{
			{
				// Managed node-access chain: its candidates are built.
				ID: chainID, Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
				Managed: true,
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
				// Unmanaged node chain: no outbounds are built.
				ID: unmanagedChain, Name: "node-specify", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
				Candidates: []domain.ChainCandidate{nodeChainCandidate(unmanagedChain, 0, landing, "nk_b", landing)},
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

	hop0, ok := byTag[domain.ChainCandidateTag(chainID, 0, 0)]
	if !ok || hop0.Detour != "" || hop0.Server != "127.0.0.1" {
		t.Fatalf("node candidate hop0 = %+v (ok=%v)", hop0, ok)
	}
	hop1, ok := byTag[domain.ChainCandidateTag(chainID, 0, 1)]
	if !ok || hop1.Detour != domain.ChainCandidateTag(chainID, 0, 0) || hop1.Server != "127.0.0.3" {
		t.Fatalf("node candidate hop1 = %+v (ok=%v)", hop1, ok)
	}
	direct, ok := byTag[domain.ChainCandidateTag(chainID, 1, 0)]
	if !ok || direct.Detour != "" || direct.Server != "127.0.0.3" {
		t.Fatalf("direct landing candidate = %+v (ok=%v)", direct, ok)
	}
	for _, slot := range []int{2, 3, 4, 5, 6} {
		if _, ok := byTag[domain.ChainCandidateTag(chainID, slot, 0)]; ok {
			t.Fatalf("invalid candidate slot %d was built", slot)
		}
	}
	for tag := range byTag {
		if strings.HasPrefix(tag, "ac:35:") {
			t.Fatalf("unmanaged node chain was built: %s", tag)
		}
	}
}

func TestRuntimeNodeChainSharedSelectionToleranceAndDwell(t *testing.T) {
	clock := &nodeChainClock{now: time.Unix(1_700_000_000, 0).UTC()}
	chainID := int64(40)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, landing, []domain.ChainCandidate{c0, c1})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{Now: clock.Now})
	m.SetAutoChainTolerance(50)
	pk0, pk1 := c0.PathKey, c1.PathKey

	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(100), pk1: candidateHealth(40)})
	for i := 0; i < 2; i++ {
		d, err := resolveNodeAccessForTest(m, landing)
		if err != nil {
			t.Fatalf("resolveNodeAccess call %d: %v", i, err)
		}
		if d.Node != landing || d.ChainID != chainID || d.PathKey != pk1 || d.CandidateSlot != 1 ||
			d.Tag != domain.ChainCandidateTerminalTag(chainID, 1, 2) || !d.Managed {
			t.Fatalf("caller %d decision = %+v", i, d)
		}
	}
	// All callers share one chain-level selection state key (n:<chainID>).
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
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.PathKey != pk1 {
		t.Fatalf("within tolerance decision = %+v, err=%v", d, err)
	}

	// Beyond tolerance switches only after dwell; a fresh switch starts a new
	// dwell window.
	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(10), pk1: candidateHealth(100)})
	d, err := resolveNodeAccessForTest(m, landing)
	if err != nil || d.PathKey != pk0 || d.CandidateSlot != 0 || d.Node != landing ||
		d.Tag != domain.ChainCandidateTerminalTag(chainID, 0, 2) {
		t.Fatalf("switch decision = %+v, err=%v", d, err)
	}
	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(100), pk1: candidateHealth(10)})
	clock.Advance(119 * time.Second)
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.PathKey != pk0 {
		t.Fatalf("dwell-active decision = %+v, err=%v", d, err)
	}
	clock.Advance(2 * time.Second)
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.PathKey != pk1 || d.Node != landing {
		t.Fatalf("dwell-expired decision = %+v, err=%v", d, err)
	}
}

func TestRuntimeNodeChainLandingDownIsTargetUnavailableNoFallback(t *testing.T) {
	chainID := int64(41)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, landing, []domain.ChainCandidate{c0, c1})
	m, b := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	m.SetHealth(domain.HealthIndex{landing: {State: domain.HealthDown}})

	_, err := resolveNodeAccessForTest(m, landing)
	if codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("landing down code = %q (err=%v)", codeOf(err), err)
	}
	if err == nil || !strings.Contains(err.Error(), "landing") {
		t.Fatalf("landing down error = %v", err)
	}
	if d, err := resolveNodeAccessForTest(m, landing); err == nil {
		if conn, derr := m.DialTag(context.Background(), d.Tag, "tcp", "example.com", 443); derr == nil {
			_ = conn.Close()
			t.Fatalf("landing down dialed %s", d.Tag)
		}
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
	if _, err := resolveNodeAccessForTest(m, landing); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("landing disabled code = %q (err=%v)", codeOf(err), err)
	}

	// Missing landing node route is also target_unavailable.
	missing := policy
	missing.Nodes = []domain.NodeRoute{{Key: "nk_a", Protocol: "socks"}, {Key: "nk_b", Protocol: "socks"}}
	m.SetPolicy(missing)
	if _, err := resolveNodeAccessForTest(m, landing); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("landing missing code = %q (err=%v)", codeOf(err), err)
	}
}

// TestRuntimeNodeChainFallbackAndCandidateFiltering keeps the candidate
// filtering assertions for managed chains: unusable/invalid candidates are
// skipped, a down candidate loses to a healthy one, and when no candidate is
// usable the ordinary landing falls back to its direct outbound.
func TestRuntimeNodeChainFallbackAndCandidateFiltering(t *testing.T) {
	chainID := int64(42)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, landing, []domain.ChainCandidate{c0, c1})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})

	assertDirectFallback := func(t *testing.T, name string) {
		t.Helper()
		d, err := resolveNodeAccessForTest(m, landing)
		if err != nil || d.Node != landing || d.Tag != NodeTag(landing) || d.ChainID != 0 {
			t.Fatalf("%s: decision = %+v, err=%v; want direct fallback", name, d, err)
		}
	}

	// All transit hops down: no candidate is usable, direct landing fallback.
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthDown},
		"nk_b": {State: domain.HealthDown},
	})
	assertDirectFallback(t, "all prefix hops down")
	m.SetHealth(domain.HealthIndex{})

	// No candidates at all.
	empty := policy
	empty.Chains = append([]domain.Chain(nil), policy.Chains...)
	empty.Chains[0].Candidates = nil
	m.SetPolicy(empty)
	assertDirectFallback(t, "no candidates")

	// Invalid candidates (wrong landing / landing inside prefix) are ignored.
	invalid := policy
	invalid.Chains = append([]domain.Chain(nil), policy.Chains...)
	invalid.Chains[0].Candidates = []domain.ChainCandidate{
		{ChainID: chainID, Slot: 0, Hops: []domain.NodeKey{"nk_a", "nk_b"}, PathKey: "bad-last", Active: true},
		{ChainID: chainID, Slot: 1, Hops: []domain.NodeKey{landing, "nk_b", landing}, PathKey: "bad-prefix", Active: true},
	}
	m.SetPolicy(invalid)
	assertDirectFallback(t, "invalid candidates")

	// Active candidate whose outbound tags were never built.
	unbuilt := policy
	unbuilt.Chains = append([]domain.Chain(nil), policy.Chains...)
	unbuilt.Chains[0].Candidates = []domain.ChainCandidate{nodeChainCandidate(chainID, 9, landing, "nk_a", landing)}
	m.SetPolicy(unbuilt)
	assertDirectFallback(t, "unbuilt candidate")

	// Disabled chain: no managed path, direct fallback.
	disabled := policy
	disabled.Chains = append([]domain.Chain(nil), policy.Chains...)
	disabled.Chains[0].Enabled = false
	m.SetPolicy(disabled)
	assertDirectFallback(t, "disabled chain")

	// Candidate path health down is skipped in favor of another candidate.
	m.SetPolicy(policy)
	m.SetPathHealth(domain.PathHealthIndex{
		c0.PathKey: {State: domain.HealthDown},
		c1.PathKey: candidateHealth(80),
	})
	d, err := resolveNodeAccessForTest(m, landing)
	if err != nil || d.PathKey != c1.PathKey || d.Node != landing {
		t.Fatalf("down-candidate fallback decision = %+v, err=%v", d, err)
	}
	// All candidates down -> direct fallback.
	m.SetPathHealth(domain.PathHealthIndex{
		c0.PathKey: {State: domain.HealthDown},
		c1.PathKey: {State: domain.HealthDown},
	})
	assertDirectFallback(t, "all candidates down")
}

func TestRuntimeNodeChainEvaluateTransitions(t *testing.T) {
	clock := &nodeChainClock{now: time.Unix(1_700_000_000, 0).UTC()}
	chainID := int64(43)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, landing, []domain.ChainCandidate{c0, c1})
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

	// Landing goes down with no fresh end-to-end sample: transition to
	// unavailable, reported once.
	m.SetPathHealth(domain.PathHealthIndex{})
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
	if _, err := resolveNodeAccessForTest(m, landing); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("routing after landing down code = %q", codeOf(err))
	}

	// Landing recovers: transition back with reason recovered.
	m.SetHealth(domain.HealthIndex{})
	m.SetPathHealth(domain.PathHealthIndex{pk0: candidateHealth(10), pk1: candidateHealth(100)})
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
	policy := nodeChainPolicy(chainID, landing, []domain.ChainCandidate{c0})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	m.SetPathHealth(domain.PathHealthIndex{c0.PathKey: candidateHealth(50)})
	if _, err := resolveNodeAccessForTest(m, landing); err != nil {
		t.Fatal(err)
	}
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
	// Without a managed chain the ordinary landing still resolves directly.
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.Node != landing || d.ChainID != 0 {
		t.Fatalf("deleted chain decision = %+v, err=%v; want direct", d, err)
	}
}

// TestRuntimeNodeChainAccountTargetsUseManagedPath keeps the shared-selection
// assertions for node-bound accounts: two accounts targeting the same landing
// node both route through the landing's managed node-access chain and share its
// path selection.
func TestRuntimeNodeChainAccountTargetsUseManagedPath(t *testing.T) {
	chainID := int64(46)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: 7, Enabled: true}},
		Accounts: []domain.Account{
			{ID: 1, EntryID: 7, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: landing}},
			{ID: 2, EntryID: 7, Username: "bob", Enabled: true, Target: &domain.AccountTarget{NodeKey: landing}},
		},
		Nodes: nodeChainRoutes(),
		Chains: []domain.Chain{{
			ID: chainID, Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
			Managed:    true,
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
			d.Tag != domain.ChainCandidateTerminalTag(chainID, 1, 2) {
			t.Fatalf("specify decision(%s) = %+v", user, d)
		}
	}
}

func TestRuntimeNodeChainEvaluateSkipsDuringEngineBuildAndRecomputesAfterSwap(t *testing.T) {
	chainID := int64(47)
	landing := domain.NodeKey("nk_l")
	c0 := nodeChainCandidate(chainID, 0, landing, "nk_a", landing)
	c1 := nodeChainCandidate(chainID, 1, landing, "nk_b", landing)
	policy := nodeChainPolicy(chainID, landing, []domain.ChainCandidate{c0, c1})
	m, b := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	m.SetPathHealth(domain.PathHealthIndex{c0.PathKey: candidateHealth(10), c1.PathKey: candidateHealth(100)})
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.PathKey != c0.PathKey {
		t.Fatalf("initial decision = %+v, err=%v", d, err)
	}
	if tr, ok := m.EvaluateNodeChainSelection(chainID); !ok || tr.NewPathKey != c0.PathKey {
		t.Fatalf("initial evaluation = %+v (ok=%v)", tr, ok)
	}

	// Policy drops the selected path and adds a candidate in a slot the old
	// engine never built (slot 2).
	c2 := nodeChainCandidate(chainID, 2, landing, "nk_b", landing)
	newPolicy := nodeChainPolicy(chainID, landing, []domain.ChainCandidate{c2})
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
	policy := nodeChainPolicy(chainID, landing, []domain.ChainCandidate{c0, c1})
	m, _ := setupNodeChainRuntime(t, policy, nodeChainNodeConfigs(), Options{})
	if _, ok := m.CurrentNodeChainPath(chainID); ok {
		t.Fatal("reader returned a path before any selection")
	}
	if _, ok := m.CurrentNodeChainPath(9999); ok {
		t.Fatal("reader returned a path for an unknown chain")
	}

	m.SetPathHealth(domain.PathHealthIndex{c0.PathKey: candidateHealth(100), c1.PathKey: candidateHealth(40)})
	decision, err := resolveNodeAccessForTest(m, landing)
	if err != nil {
		t.Fatalf("resolveNodeAccess: %v", err)
	}
	if decision.PathKey != c1.PathKey {
		t.Fatalf("decision path = %s, want %s", decision.PathKey, c1.PathKey)
	}
	key := nodeChainSelectionKey(chainID)
	m.nodeSelMu.Lock()
	st := m.nodeSel[key]
	if st == nil {
		m.nodeSelMu.Unlock()
		t.Fatal("selection state missing after resolve")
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

	// Landing down without a fresh sample clears availability; the reader
	// reports no path.
	m.SetPathHealth(domain.PathHealthIndex{})
	m.SetHealth(domain.HealthIndex{landing: {State: domain.HealthDown}})
	if _, err := resolveNodeAccessForTest(m, landing); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("resolve with landing down code = %q", codeOf(err))
	}
	if got, ok := m.CurrentNodeChainPath(chainID); ok || got != "" {
		t.Fatalf("reader with landing down = %q ok=%v, want none", got, ok)
	}

	// Recovery selects a path again; the reader reflects it.
	m.SetHealth(domain.HealthIndex{})
	m.SetPathHealth(domain.PathHealthIndex{c0.PathKey: candidateHealth(100), c1.PathKey: candidateHealth(40)})
	if _, err := resolveNodeAccessForTest(m, landing); err != nil {
		t.Fatalf("resolve after recovery: %v", err)
	}
	if got, ok := m.CurrentNodeChainPath(chainID); !ok || got == "" {
		t.Fatalf("reader after recovery = %q ok=%v, want path", got, ok)
	}
}
