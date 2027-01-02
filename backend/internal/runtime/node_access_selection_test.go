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

type nodeAccessClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *nodeAccessClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *nodeAccessClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func nodeAccessNodeConfigs() []domain.NodeConfig {
	return []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
		testNode("nk_l", "socks", "127.0.0.3", 1082),
	}
}

func nodeAccessNodeRoutes() []domain.NodeRoute {
	return []domain.NodeRoute{
		{Key: "nk_a", Protocol: "socks"},
		{Key: "nk_b", Protocol: "socks"},
		{Key: "nk_l", Protocol: "socks"},
	}
}

// nodeAccessLandingPolicy builds a policy with one node-access landing row and
// its materialized paths. Landings are system-maintained; BuildSpec emits their
// path outbounds.
func nodeAccessLandingPolicy(landing domain.NodeKey, paths []domain.NodeAccessPath) domain.PolicySnapshot {
	return domain.PolicySnapshot{
		Nodes: nodeAccessNodeRoutes(),
		NodeAccessLandings: []domain.NodeAccessLanding{{
			LandingNodeKey: landing,
			Paths:          paths,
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

// setupNodeAccessManager builds the engine from policy and publishes it.
func setupNodeAccessManager(t *testing.T, policy domain.PolicySnapshot, nodes []domain.NodeConfig, opts Options) (*Manager, *fakeBuilder) {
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

// TestBuildSpecNodeAccessPathOutbounds pins which path outbounds BuildSpec
// emits under the final model: node-access landing paths are built. Invalid
// paths of a built landing are skipped.
func TestBuildSpecNodeAccessPathOutbounds(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	landing := domain.NodeKey("nk_l")
	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: 1, Enabled: true}},
		Accounts: []domain.Account{{
			ID: 1, EntryID: 1, Username: "alice", Enabled: true,
			Target: &domain.AccountTarget{NodeKey: "nk_a"},
		}},
		Nodes: nodeAccessNodeRoutes(),
		NodeAccessLandings: []domain.NodeAccessLanding{{
			// Node-access landing: its active paths are built.
			LandingNodeKey: landing,
			Paths: []domain.NodeAccessPath{
				testPath(landing, "nk_a", landing),
				testPath(landing, landing),
				// invalid: last hop is not the landing node
				testPath(landing, "nk_a", "nk_b"),
				// inactive
				inactivePath(testPath(landing, "nk_b", landing)),
				// missing node config
				testPath(landing, "nk_missing", landing),
				// disabled node config
				testPath(landing, "nk_disabled", landing),
				// landing repeated (duplicate hop) in the path
				testPath(landing, landing, landing),
			},
		}},
	}
	nodes := append(nodeAccessNodeConfigs(), testNode("nk_disabled", "socks", "127.0.0.4", 1083))
	nodes[len(nodes)-1].Disabled = true

	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	byTag := map[string]domain.OutboundSpec{}
	for _, ob := range spec.Outbounds {
		byTag[ob.Tag] = ob
	}

	hop0Node, ok := byTag[NodeTag("nk_a")]
	if !ok || hop0Node.Detour != "" || hop0Node.Server != "127.0.0.1" {
		t.Fatalf("path hop0 node outbound = %+v (ok=%v)", hop0Node, ok)
	}
	hop1, ok := byTag["p:nk_a/nk_l"]
	if !ok || hop1.Detour != NodeTag("nk_a") || hop1.Server != "127.0.0.3" {
		t.Fatalf("path hop1 = %+v (ok=%v)", hop1, ok)
	}
	directNode, ok := byTag[NodeTag(landing)]
	if !ok || directNode.Detour != "" || directNode.Server != "127.0.0.3" {
		t.Fatalf("direct landing node outbound = %+v (ok=%v)", directNode, ok)
	}
	invalidPaths := [][]domain.NodeKey{
		{"nk_a", "nk_b"},          // last hop is not the landing
		{"nk_b", landing},         // inactive
		{"nk_missing", landing},   // missing node config
		{"nk_disabled", landing},  // disabled node config
		{landing, landing},        // duplicate landing hop
		{"nk_a", "nk_b", landing}, // exceeds max hops (3)
	}
	for _, p := range invalidPaths {
		for i := 1; i < len(p); i++ {
			if tag := domain.PathHopTag(p, i); tag != "" {
				if _, ok := byTag[tag]; ok {
					t.Fatalf("invalid candidate path %v outbound %s was built", p, tag)
				}
			}
		}
	}
	// The only path outbounds emitted are p: tags for hop i>=1 of valid active
	// paths: [nk_a, nk_l] -> p:nk_a/nk_l. Direct [nk_l] emits n:nk_l (no p:
	// tag), and the inactive [nk_b, nk_l] path is skipped.
	wantPTags := map[string]bool{"p:nk_a/nk_l": true}
	gotPTags := map[string]bool{}
	for tag := range byTag {
		if strings.HasPrefix(tag, "p:") {
			gotPTags[tag] = true
		}
	}
	if len(gotPTags) != len(wantPTags) {
		t.Fatalf("p: outbound tags = %v, want %v", gotPTags, wantPTags)
	}
	for tag := range wantPTags {
		if !gotPTags[tag] {
			t.Fatalf("missing expected p: outbound tag %s (got %v)", tag, gotPTags)
		}
	}
}

func TestRuntimeNodeAccessLandingDownIsTargetUnavailableNoFallback(t *testing.T) {
	landing := domain.NodeKey("nk_l")
	c0 := testPath(landing, "nk_a", landing)
	c1 := testPath(landing, "nk_b", landing)
	policy := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{c0, c1})
	m, b := setupNodeAccessManager(t, policy, nodeAccessNodeConfigs(), Options{})
	m.SetHealth(domain.HealthIndex{landing: downHealth(time.Now())})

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

// TestRuntimeNodeAccessFallbackAndCandidateFiltering keeps the candidate
// filtering assertions for node-access landings: unusable/invalid paths are
// skipped, a down path loses to a healthy one, and when no path is usable the
// managed landing is unavailable.
func TestRuntimeNodeAccessFallbackAndCandidateFiltering(t *testing.T) {
	landing := domain.NodeKey("nk_l")
	c0 := testPath(landing, "nk_a", landing)
	c1 := testPath(landing, "nk_b", landing)
	policy := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{c0, c1})
	m, _ := setupNodeAccessManager(t, policy, nodeAccessNodeConfigs(), Options{})

	assertUnavailable := func(t *testing.T, name string) {
		t.Helper()
		d, err := resolveNodeAccessForTest(m, landing)
		if codeOf(err) != app.CodeTargetUnavailable {
			t.Fatalf("%s: decision = %+v, err=%v; want unavailable", name, d, err)
		}
	}

	// All transit hops down: no path is usable.
	m.SetHealth(domain.HealthIndex{
		"nk_a": downHealth(time.Now()),
		"nk_b": downHealth(time.Now()),
	})
	assertUnavailable(t, "all prefix hops down")
	m.SetHealth(domain.HealthIndex{})

	// No paths at all.
	empty := policy
	empty.NodeAccessLandings = append([]domain.NodeAccessLanding(nil), policy.NodeAccessLandings...)
	empty.NodeAccessLandings[0].Paths = nil
	m.SetPolicy(empty)
	assertUnavailable(t, "no paths")

	// Invalid paths (wrong landing / duplicate landing hop) are ignored.
	invalid := policy
	invalid.NodeAccessLandings = append([]domain.NodeAccessLanding(nil), policy.NodeAccessLandings...)
	invalid.NodeAccessLandings[0].Paths = []domain.NodeAccessPath{
		testPath(landing, "nk_a", "nk_b"),
		testPath(landing, landing, landing),
	}
	m.SetPolicy(invalid)
	assertUnavailable(t, "invalid paths")

	// Active path whose dedicated outbound tags were never built. Tags derive
	// from path content, so this uses a hop sequence whose dedicated p: tags
	// are absent from the active generation.
	unbuilt := policy
	unbuilt.NodeAccessLandings = append([]domain.NodeAccessLanding(nil), policy.NodeAccessLandings...)
	unbuilt.NodeAccessLandings[0].Paths = []domain.NodeAccessPath{testPath(landing, "nk_c", landing)}
	m.SetPolicy(unbuilt)
	assertUnavailable(t, "unbuilt path")

	// Removing the landing row: no managed path, direct fallback. (The old
	// Enabled=false exclusion no longer exists; a landing row is always an
	// active managed landing, and omitting it is the equivalent exclusion.)
	removed := policy
	removed.NodeAccessLandings = nil
	m.SetPolicy(removed)
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.Tag != NodeTag(landing) || d.Managed {
		t.Fatalf("removed landing: decision %+v, error %v; want unmanaged direct", d, err)
	}

	// A relay hop inside its disabled_until window makes its transit path
	// unusable, so the other measured path wins.
	m.SetPolicy(policy)
	m.SetHealth(domain.HealthIndex{"nk_a": downHealth(time.Now())})
	testSetPathSamples(m, map[string]pathSample{c1.Tag: candidateHealth(80)})
	d, err := resolveNodeAccessForTest(m, landing)
	if err != nil || d.Tag != c1.Tag || d.Node != landing || !d.Managed {
		t.Fatalf("down-relay fallback decision = %+v, err=%v", d, err)
	}
	// The landing node itself inside its disabled_until window makes every
	// path (including transit) unusable.
	m.SetHealth(domain.HealthIndex{
		"nk_a":  downHealth(time.Now()),
		landing: downHealth(time.Now()),
	})
	assertUnavailable(t, "landing disabled window")
}

func TestRuntimeNodeAccessEvaluateTransitions(t *testing.T) {
	clock := &nodeAccessClock{now: time.Unix(1_700_000_000, 0).UTC()}
	landing := domain.NodeKey("nk_l")
	c0 := testPath(landing, "nk_a", landing)
	c1 := testPath(landing, "nk_b", landing)
	policy := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{c0, c1})
	limit := int64(80)
	policy.Entries = []domain.Entry{{ID: 3, Enabled: true, Filter: domain.Filter{MaxLatencyMS: &limit}}}
	policy.NodeAccessLandings[0].PathsUpdatedAt = &clock.now
	m, _ := setupNodeAccessManager(t, policy, nodeAccessNodeConfigs(), Options{Now: clock.Now})
	pk0, pk1 := c0.Tag, c1.Tag
	testSetPathSamples(m, map[string]pathSample{pk0: freshSampleAt(100, clock.now), pk1: freshSampleAt(40, clock.now)})

	// Initial selection.
	tr, ok := m.EvaluateNodeAccessSelection(landing)
	if !ok {
		t.Fatal("initial evaluation returned no transition")
	}
	if tr.LandingNodeKey != landing || tr.OldTag != "" ||
		tr.NewTag != pk1 || len(tr.NewHops) != 2 || tr.NewHops[0] != "nk_b" || tr.NewHops[1] != landing || tr.OldState != nodeAccessStateUnavailable ||
		tr.NewState != string(domain.HealthHealthy) || tr.Reason != nodeAccessReasonInitial {
		t.Fatalf("initial transition = %+v", tr)
	}
	if _, ok := m.EvaluateNodeAccessSelection(landing); ok {
		t.Fatal("unchanged selection returned a transition")
	}

	// A faster sample for the other path does not force a failback: the
	// current path is kept while it satisfies the matching port limit.
	clock.Advance(121 * time.Second)
	testSetPathSamples(m, map[string]pathSample{pk0: freshSampleAt(10, clock.now), pk1: freshSampleAt(40, clock.now)})
	if tr, ok := m.EvaluateNodeAccessSelection(landing); ok {
		t.Fatalf("faster backup forced a failback while the current path is within limits: %+v", tr)
	}

	// Once the current path exceeds the port limit, the fastest path wins and
	// the switch is reported as latency_limit.
	clock.Advance(121 * time.Second)
	testSetPathSamples(m, map[string]pathSample{pk0: freshSampleAt(10, clock.now), pk1: freshSampleAt(100, clock.now)})
	tr, ok = m.EvaluateNodeAccessSelection(landing)
	if !ok {
		t.Fatal("over-limit switch returned no transition")
	}
	if tr.OldTag != pk1 || tr.NewTag != pk0 ||
		len(tr.OldHops) != 2 || tr.OldHops[0] != "nk_b" || len(tr.NewHops) != 2 || tr.NewHops[0] != "nk_a" ||
		tr.Reason != nodeAccessReasonLatencyLimit {
		t.Fatalf("over-limit switch transition = %+v", tr)
	}
	if _, ok := m.EvaluateNodeAccessSelection(landing); ok {
		t.Fatal("unchanged selection after switch returned a transition")
	}

	// Landing goes down (disabled_until window): transition to unavailable,
	// reported once.
	m.SetHealth(domain.HealthIndex{landing: downHealth(clock.now)})
	tr, ok = m.EvaluateNodeAccessSelection(landing)
	if !ok {
		t.Fatal("unavailable transition missing")
	}
	if tr.OldTag != pk0 || tr.NewTag != "" || len(tr.NewHops) != 0 ||
		tr.NewState != nodeAccessStateUnavailable || tr.Reason != nodeAccessReasonCurrentUnavailable {
		t.Fatalf("unavailable transition = %+v", tr)
	}
	if _, ok := m.EvaluateNodeAccessSelection(landing); ok {
		t.Fatal("repeated unavailable returned a transition")
	}
	// Routing agrees with the evaluated state.
	if _, err := resolveNodeAccessForTest(m, landing); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("routing after landing down code = %q", codeOf(err))
	}

	// Landing recovers: transition back with reason recovered.
	m.SetHealth(domain.HealthIndex{})
	testSetPathSamples(m, map[string]pathSample{pk0: freshSampleAt(10, clock.now), pk1: freshSampleAt(100, clock.now)})
	tr, ok = m.EvaluateNodeAccessSelection(landing)
	if !ok {
		t.Fatal("recovery transition missing")
	}
	if tr.OldTag != "" || tr.NewTag != pk0 || tr.NewState == nodeAccessStateUnavailable ||
		tr.OldState != nodeAccessStateUnavailable || tr.Reason != nodeAccessReasonRecovered {
		t.Fatalf("recovery transition = %+v", tr)
	}

	// Removing the landing from the policy prunes its selection state
	// silently: no transition is emitted and routing falls back to direct.
	removed := policy
	removed.NodeAccessLandings = nil
	m.SetPolicy(removed)
	if tr, ok := m.EvaluateNodeAccessSelection(landing); ok {
		t.Fatalf("removed landing returned a transition: %+v", tr)
	}
	m.nodeSelMu.Lock()
	_, exists := m.nodeSel[landing]
	m.nodeSelMu.Unlock()
	if exists {
		t.Fatal("removed landing state was not pruned")
	}
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.Node != landing || d.Tag != NodeTag(landing) || d.Managed {
		t.Fatalf("removed landing decision = %+v, err=%v; want plain direct", d, err)
	}
}

func TestRuntimeNodeAccessSelectionStateCleanedOnPolicyUpdate(t *testing.T) {
	landing := domain.NodeKey("nk_l")
	c0 := testPath(landing, "nk_a", landing)
	policy := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{c0})
	m, _ := setupNodeAccessManager(t, policy, nodeAccessNodeConfigs(), Options{})
	testSetPathSamples(m, map[string]pathSample{c0.Tag: candidateHealth(50)})
	if _, err := resolveNodeAccessForTest(m, landing); err != nil {
		t.Fatal(err)
	}
	m.nodeSelMu.Lock()
	if _, ok := m.nodeSel[landing]; !ok {
		t.Fatal("node access state missing after selection")
	}
	m.nodeSelMu.Unlock()

	deleted := policy
	deleted.NodeAccessLandings = nil
	m.SetPolicy(deleted)
	m.nodeSelMu.Lock()
	if _, ok := m.nodeSel[landing]; ok {
		t.Fatal("deleted landing state was not pruned")
	}
	m.nodeSelMu.Unlock()
	if _, ok := m.EvaluateNodeAccessSelection(landing); ok {
		t.Fatal("deleted landing returned a transition")
	}
	// Without a landing row the ordinary landing still resolves directly.
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.Node != landing || d.Tag != NodeTag(landing) || d.Managed {
		t.Fatalf("deleted landing decision = %+v, err=%v; want direct", d, err)
	}
}

// TestRuntimeNodeAccessAccountTargetsUseManagedPath keeps the shared-selection
// assertions for node-bound accounts: two accounts targeting the same landing
// node both route through the landing's managed node-access path and share its
// path selection.
func TestRuntimeNodeAccessAccountTargetsUseManagedPath(t *testing.T) {
	landing := domain.NodeKey("nk_l")
	c0 := testPath(landing, "nk_a", landing)
	c1 := testPath(landing, "nk_b", landing)
	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: 7, Enabled: true}},
		Accounts: []domain.Account{
			{ID: 1, EntryID: 7, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: landing}},
			{ID: 2, EntryID: 7, Username: "bob", Enabled: true, Target: &domain.AccountTarget{NodeKey: landing}},
		},
		Nodes: nodeAccessNodeRoutes(),
		NodeAccessLandings: []domain.NodeAccessLanding{{
			LandingNodeKey: landing,
			Paths:          []domain.NodeAccessPath{c0, c1},
		}},
	}
	m, _ := setupNodeAccessManager(t, policy, nodeAccessNodeConfigs(), Options{})
	testSetPathSamples(m, map[string]pathSample{
		c0.Tag: candidateHealth(100),
		c1.Tag: candidateHealth(30),
	})
	for _, user := range []string{"alice", "bob"} {
		d, err := m.Decide(7, user)
		if err != nil {
			t.Fatalf("Decide(%s): %v", user, err)
		}
		if d.Node != landing || d.Tag != "p:nk_b/nk_l" || !d.Managed {
			t.Fatalf("specify decision(%s) = %+v", user, d)
		}
	}
}

func TestRuntimeNodeAccessEvaluateSkipsDuringEngineBuildAndRecomputesAfterSwap(t *testing.T) {
	landing := domain.NodeKey("nk_l")
	c0 := testPath(landing, "nk_a", landing)
	c1 := testPath(landing, "nk_b", landing)
	policy := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{c0, c1})
	m, b := setupNodeAccessManager(t, policy, nodeAccessNodeConfigs(), Options{})
	testSetPathSamples(m, map[string]pathSample{c0.Tag: candidateHealth(10), c1.Tag: candidateHealth(100)})
	if d, err := resolveNodeAccessForTest(m, landing); err != nil || d.Tag != c0.Tag {
		t.Fatalf("initial decision = %+v, err=%v", d, err)
	}
	if tr, ok := m.EvaluateNodeAccessSelection(landing); !ok || tr.NewTag != c0.Tag {
		t.Fatalf("initial evaluation = %+v (ok=%v)", tr, ok)
	}

	// Policy drops the selected path and adds a path through a node the old
	// generation never built (nk_c).
	c2 := testPath(landing, "nk_c", landing)
	newPolicy := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{c2})
	newPolicy.Nodes = append(newPolicy.Nodes, domain.NodeRoute{Key: "nk_c", Protocol: "socks"})
	newNodes := append(nodeAccessNodeConfigs(), testNode("nk_c", "socks", "127.0.0.4", 1083))
	m.SetPolicy(newPolicy)
	testSetPathSamples(m, map[string]pathSample{c2.Tag: candidateHealth(30)})
	spec, err := m.BuildSpec(buildInput(newPolicy, newNodes...))
	if err != nil {
		t.Fatal(err)
	}
	var evalDuringBuild bool
	b.mu.Lock()
	b.hook = func(ctx context.Context, spec domain.EngineSpec) error {
		_, changed := m.EvaluateNodeAccessSelection(landing)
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
	tr, ok := m.EvaluateNodeAccessSelection(landing)
	if !ok {
		t.Fatal("post-swap evaluation returned no transition")
	}
	if tr.OldTag != c0.Tag || tr.NewTag != c2.Tag ||
		tr.Reason != nodeAccessReasonCurrentUnavailable || tr.NewHops[len(tr.NewHops)-1] != landing {
		t.Fatalf("post-swap transition = %+v", tr)
	}
}

func TestRuntimeCurrentNodeAccessPathReadOnly(t *testing.T) {
	landing := domain.NodeKey("nk_l")
	c0 := testPath(landing, "nk_a", landing)
	c1 := testPath(landing, "nk_b", landing)
	policy := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{c0, c1})
	m, _ := setupNodeAccessManager(t, policy, nodeAccessNodeConfigs(), Options{})
	if _, ok := m.CurrentNodeAccessPath(landing); ok {
		t.Fatal("reader returned a path before any selection")
	}
	if _, ok := m.CurrentNodeAccessPath("nk_unknown"); ok {
		t.Fatal("reader returned a path for an unknown landing")
	}

	testSetPathSamples(m, map[string]pathSample{c0.Tag: candidateHealth(100), c1.Tag: candidateHealth(40)})
	decision, err := resolveNodeAccessForTest(m, landing)
	if err != nil {
		t.Fatalf("resolveNodeAccess: %v", err)
	}
	if decision.Tag != "p:nk_b/nk_l" {
		t.Fatalf("decision tag = %s, want p:nk_b/nk_l", decision.Tag)
	}
	m.nodeSelMu.Lock()
	st := m.nodeSel[landing]
	if st == nil {
		m.nodeSelMu.Unlock()
		t.Fatal("selection state missing after resolve")
	}
	before := *st
	m.nodeSelMu.Unlock()

	got, ok := m.CurrentNodeAccessPath(landing)
	if !ok || got != "p:nk_b/nk_l" {
		t.Fatalf("CurrentNodeAccessPath = %q ok=%v, want p:nk_b/nk_l", got, ok)
	}
	// The reader is read-only: selection state and reported snapshot are
	// unchanged across repeated calls.
	m.nodeSelMu.Lock()
	after := *m.nodeSel[landing]
	m.nodeSelMu.Unlock()
	if after.tag != before.tag || after.available != before.available ||
		!after.scanAt.Equal(before.scanAt) || after.stickyTag != before.stickyTag ||
		after.state != before.state || after.reported.tag != before.reported.tag ||
		after.reported.state != before.reported.state || after.reported.hadSelection != before.reported.hadSelection {
		t.Fatalf("reader mutated selection state: before=%+v after=%+v", before, after)
	}
	if got2, ok2 := m.CurrentNodeAccessPath(landing); !ok2 || got2 != got {
		t.Fatalf("second reader call = %q ok=%v, want stable %q", got2, ok2, got)
	}

	// Landing down without a fresh sample clears availability; the reader
	// reports no path.
	testSetPathSamples(m, nil)
	m.SetHealth(domain.HealthIndex{landing: downHealth(time.Now())})
	if _, err := resolveNodeAccessForTest(m, landing); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("resolve with landing down code = %q", codeOf(err))
	}
	if got, ok := m.CurrentNodeAccessPath(landing); ok || got != "" {
		t.Fatalf("reader with landing down = %q ok=%v, want none", got, ok)
	}

	// Recovery selects a path again; the reader reflects it.
	m.SetHealth(domain.HealthIndex{})
	testSetPathSamples(m, map[string]pathSample{c0.Tag: candidateHealth(100), c1.Tag: candidateHealth(40)})
	if _, err := resolveNodeAccessForTest(m, landing); err != nil {
		t.Fatalf("resolve after recovery: %v", err)
	}
	if got, ok := m.CurrentNodeAccessPath(landing); !ok || got == "" {
		t.Fatalf("reader after recovery = %q ok=%v, want path", got, ok)
	}
}
