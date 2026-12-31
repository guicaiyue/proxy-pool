package runtime

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessRoutes returns the three test nodes with a JP landing.
func nodeAccessRoutes() []domain.NodeRoute {
	return []domain.NodeRoute{
		{Key: "nk_a", Protocol: "socks", Country: "US"},
		{Key: "nk_b", Protocol: "socks", Country: "US"},
		{Key: "nk_l", Protocol: "socks", Country: "JP"},
	}
}

// nodeAccessPolicy builds a policy with the three ordinary routing paths:
// a node-bound account, an anonymous strategy entry, and an account without a
// target (sticky hash), plus an optional node-access landing row. An empty
// landing means no landing row exists (plain direct routing).
func nodeAccessPolicy(landing domain.NodeKey, paths []domain.NodeAccessPath) domain.PolicySnapshot {
	p := domain.PolicySnapshot{
		Nodes: nodeAccessRoutes(),
		Entries: []domain.Entry{
			{ID: 2, Enabled: true},
			{ID: 3, Enabled: true, Strategy: domain.StrategyRotate, Filter: domain.Filter{Countries: []string{"JP"}}},
			{ID: 4, Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}}},
		},
		Accounts: []domain.Account{
			// The node-bound account always targets the JP landing nk_l, even
			// when no landing row exists (plain direct fallback).
			{ID: 1, EntryID: 2, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}},
			{ID: 2, EntryID: 4, Username: "bob", Enabled: true},
		},
	}
	if landing != "" {
		p.NodeAccessLandings = append(p.NodeAccessLandings, domain.NodeAccessLanding{
			LandingNodeKey: landing,
			Paths:          paths,
		})
	}
	return p
}

// setupNodeAccessRuntime builds the engine from policy and publishes it. The
// spec is built first so the active generation carries the candidate outbounds
// the policy references.
func setupNodeAccessRuntime(t *testing.T, p domain.PolicySnapshot, opts Options) (*Manager, *fakeBuilder, *fakeEngine) {
	t.Helper()
	m, b := setupNodeAccessManager(t, p, nodeAccessNodeConfigs(), opts)
	return m, b, m.active.Load().engine.(*fakeEngine)
}

// TestNodeAccessOrdinaryModesUseManagedPath is the project copy of the review
// repro: with a faster transit candidate measured for the landing, a node-bound
// account, an anonymous strategy entry and an account without a target (sticky
// hash) all dial the transit path while the landing stays fixed. Managed
// candidate outbounds are built even though no entry/account references the
// landing's paths.
func TestNodeAccessOrdinaryModesUseManagedPath(t *testing.T) {
	l := domain.NodeKey("nk_l")
	managedVia := testPath(l, "nk_a", l)
	managedDirect := testPath(l, l)

	p := nodeAccessPolicy(l, []domain.NodeAccessPath{managedVia, managedDirect})
	pathHealth := domain.PathHealthIndex{
		managedVia.Tag:    candidateHealth(40),
		managedDirect.Tag: candidateHealth(280),
	}
	m, b, _ := setupNodeAccessRuntime(t, p, Options{})
	m.SetNodeAccessTolerance(50)
	m.SetPathHealth(pathHealth)
	if !b.lastEngine().HasTag("p:nk_a/nk_l") {
		t.Fatalf("managed candidate outbound not built without an explicit reference")
	}

	checkOrdinary := func(name string, entryID int64, username string) {
		t.Helper()
		conn, route, err := m.DialWithRoute(context.Background(), entryID, username, "tcp", "example.test", 443)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		_ = conn.Close()
		calls := b.lastEngine().callsCopy()
		dialed := calls[len(calls)-1].Tag
		if route.NodeKey != l {
			t.Fatalf("%s landing = %s, want %s", name, route.NodeKey, l)
		}
		if route.Tag != "p:nk_a/nk_l" {
			t.Fatalf("%s tag = %s, want managed transit literal p:nk_a/nk_l (dialed %s)", name, route.Tag, dialed)
		}
		if dialed != "p:nk_a/nk_l" {
			t.Fatalf("%s dialed tag = %s, want managed via outbound p:nk_a/nk_l", name, dialed)
		}
		if !route.Managed {
			t.Fatalf("%s route = %+v, want managed path", name, route)
		}
		if len(route.Hops) != 2 || route.Hops[0] != "nk_a" || route.Hops[1] != l {
			t.Fatalf("%s hops = %v, want [nk_a nk_l]", name, route.Hops)
		}
	}
	checkOrdinary("node-target account", 2, "alice")
	checkOrdinary("anonymous strategy", 3, "")
	checkOrdinary("account without target (sticky)", 4, "bob")

}

// TestNodeAccessDirectFallbackWithoutLandingRow keeps the ordinary routing
// behavior when no landing row exists: direct node outbound, landing fixed.
func TestNodeAccessDirectFallbackWithoutLandingRow(t *testing.T) {
	l := domain.NodeKey("nk_l")
	p := nodeAccessPolicy("", nil)
	m, b, _ := setupNodeAccessRuntime(t, p, Options{})
	for _, tc := range []struct {
		name     string
		entryID  int64
		username string
	}{
		{"node-target account", 2, "alice"},
		{"anonymous strategy", 3, ""},
		{"account without target (sticky)", 4, "bob"},
	} {
		conn, route, err := m.DialWithRoute(context.Background(), tc.entryID, tc.username, "tcp", "example.test", 443)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		_ = conn.Close()
		calls := b.lastEngine().callsCopy()
		if got := calls[len(calls)-1].Tag; got != NodeTag(l) {
			t.Fatalf("%s direct fallback dialed %s, want %s", tc.name, got, NodeTag(l))
		}
		if route.NodeKey != l || route.Managed || route.Tag != "n:nk_l" {
			t.Fatalf("%s route = %+v, want plain direct landing with tag n:nk_l", tc.name, route)
		}
		if len(route.Hops) != 1 || route.Hops[0] != l {
			t.Fatalf("%s hops = %v, want [nk_l]", tc.name, route.Hops)
		}
	}
}

// TestNodeAccessTransitRecoveryWhenDirectProbeFails: the direct node probe
// marks the landing down, but a fresh end-to-end transit path sample proves it
// reachable. Ordinary modes still select the landing and dial transit; without
// such a sample the landing is unavailable and an explicit error is returned.
func TestNodeAccessTransitRecoveryWhenDirectProbeFails(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	m, b, _ := setupNodeAccessRuntime(t, p, Options{})
	m.SetNodeAccessTolerance(50)
	down := domain.HealthIndex{l: {State: domain.HealthDown}}
	m.SetHealth(down)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(40), direct.Tag: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3}})

	for _, tc := range []struct {
		name     string
		entryID  int64
		username string
	}{
		{"node-target account", 2, "alice"},
		{"anonymous strategy", 3, ""},
		{"account without target (sticky)", 4, "bob"},
	} {
		conn, route, err := m.DialWithRoute(context.Background(), tc.entryID, tc.username, "tcp", "example.test", 443)
		if err != nil {
			t.Fatalf("%s recovery: %v", tc.name, err)
		}
		_ = conn.Close()
		if route.NodeKey != l || route.Tag != "p:nk_a/nk_l" || !route.Managed {
			t.Fatalf("%s recovery route = %+v, want managed transit p:nk_a/nk_l to landing %s", tc.name, route, l)
		}
		calls := b.lastEngine().callsCopy()
		if got := calls[len(calls)-1].Tag; got != "p:nk_a/nk_l" {
			t.Fatalf("%s recovery dialed %s, want %s", tc.name, got, "p:nk_a/nk_l")
		}
	}

	// Without any fresh path sample the landing has no usable path: an
	// explicit error, never a different landing.
	m2, _, _ := setupNodeAccessRuntime(t, p, Options{})
	m2.SetHealth(down)
	m2.SetPathHealth(domain.PathHealthIndex{})
	if _, _, err := m2.DialWithRoute(context.Background(), 2, "alice", "tcp", "example.test", 443); err == nil {
		t.Fatalf("specify survived with no usable path")
	} else if codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("specify error code = %q (%v), want target_unavailable", codeOf(err), err)
	}
	if _, _, err := m2.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443); err == nil {
		t.Fatalf("random survived with no usable path")
	} else if codeOf(err) != app.CodeNoAvailableNode {
		t.Fatalf("random error code = %q (%v), want no_available_node", codeOf(err), err)
	}
}

// TestNodeAccessDwellAndTolerance: the current path is kept during dwell and
// while the challenger stays within tolerance, and is switched only after both
// dwell elapsed and tolerance exceeded.
func TestNodeAccessDwellAndTolerance(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	now := time.Unix(1000, 0).UTC()
	m, b, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
	m.SetNodeAccessTolerance(50)

	// Direct measured faster: direct becomes the current path at t0.
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(180), direct.Tag: candidateHealth(100)})
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "n:nk_l" {
		t.Fatalf("initial path = %s, want direct literal n:nk_l", route.Tag)
	}

	// 10s later transit is much faster, but dwell (120s) keeps direct.
	now = now.Add(10 * time.Second)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(100)})
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "n:nk_l" {
		t.Fatalf("path switched during dwell: %s", route.Tag)
	}

	// Past dwell, challenger 80ms vs current 100ms is within tolerance 50.
	now = now.Add(130 * time.Second)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(80), direct.Tag: candidateHealth(100)})
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "n:nk_l" {
		t.Fatalf("path switched within tolerance: %s", route.Tag)
	}

	// 40ms beats 100ms by more than tolerance 50 (40+50 < 100): switch.
	now = now.Add(130 * time.Second)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(100)})
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" {
		t.Fatalf("path = %s after dwell+tolerance, want transit p:nk_a/nk_l", route.Tag)
	}
	calls := b.lastEngine().callsCopy()
	if got := calls[len(calls)-1].Tag; got != "p:nk_a/nk_l" {
		t.Fatalf("dialed %s, want transit terminal p:nk_a/nk_l", got)
	}
}

// TestNodeAccessPendingBuildFallsBackDirect: when a transit candidate's
// dedicated outbound is not in the active generation yet (engine rebuild
// pending), that transit candidate is not ready and must never be dialed. A
// direct candidate whose shared n:<landing> node outbound IS already in the old
// generation is ready and is selected as the managed direct path, which dials
// the exact same n:<landing> tag as a plain direct fallback.
func TestNodeAccessPendingBuildFallsBackDirect(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	// Engine generation with node outbounds only (no dedicated p: outbounds).
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_l")); err != nil {
		t.Fatal(err)
	}
	m.SetPolicy(p)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(280)})

	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("direct fallback during pending build: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != l || !route.Managed || route.Tag != "n:nk_l" || route.Tag != domain.PathTerminalTag(direct.Hops) {
		t.Fatalf("pending route = %+v, want managed direct candidate %s with landing fixed", route, direct.Tag)
	}
	if route.Tag == domain.PathTerminalTag(via.Hops) {
		t.Fatalf("pending route selected unbuilt transit candidate: %+v", route)
	}
	calls := b.lastEngine().callsCopy()
	if got := calls[len(calls)-1].Tag; got != NodeTag(l) {
		t.Fatalf("dialed %s, want shared direct node outbound %s", got, NodeTag(l))
	}
	for _, call := range calls {
		if strings.HasPrefix(call.Tag, "p:") {
			t.Fatalf("engine dialed dedicated candidate tag %q before it was built", call.Tag)
		}
	}
	view := m.NodeAccessRuntimeView(l)
	if view.CandidateReady[via.Tag] {
		t.Fatalf("transit candidate reported ready in old generation without its outbound: %v", view.CandidateReady)
	}
	if !view.CandidateReady[direct.Tag] {
		t.Fatalf("direct candidate not ready even though n:%s exists: %v", l, view.CandidateReady)
	}
}

// TestNodeAccessNodeOnlyGenerationDownLandingDoesNotUseDirectCandidate pins the
// boundary that readiness from n:<landing> alone never makes a direct candidate
// usable without a fresh direct path sample when the landing itself is down.
func TestNodeAccessNodeOnlyGenerationDownLandingDoesNotUseDirectCandidate(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_l")); err != nil {
		t.Fatal(err)
	}
	m.SetPolicy(p)
	m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
	m.SetPathHealth(domain.PathHealthIndex{
		via.Tag:    candidateHealth(40),
		direct.Tag: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3},
	})

	if _, _, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443); err == nil {
		t.Fatal("DialWithRoute succeeded with down landing and no fresh direct candidate sample")
	}
	view := m.NodeAccessRuntimeView(l)
	if view.CandidateReady[via.Tag] {
		t.Fatalf("transit candidate ready in node-only generation: %+v", view.CandidateReady)
	}
	for _, call := range b.lastEngine().callsCopy() {
		t.Fatalf("unexpected engine dial: %+v", call)
	}
}

// TestNodeAccessNodeOnlyGenerationMissingLandingTagNotReady pins that a direct
// candidate is not ready (and direct fallback cannot dial) when n:<landing> is
// absent from the active generation even if its path sample is fresh.
func TestNodeAccessNodeOnlyGenerationMissingLandingTagNotReady(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b")); err != nil {
		t.Fatal(err)
	}
	m.SetPolicy(p)
	m.SetPathHealth(domain.PathHealthIndex{
		via.Tag:    candidateHealth(40),
		direct.Tag: candidateHealth(100),
	})

	view := m.NodeAccessRuntimeView(l)
	if view.CandidateReady[direct.Tag] {
		t.Fatalf("direct candidate ready without n:%s in generation: %+v", l, view.CandidateReady)
	}
	if view.CandidateReady[via.Tag] {
		t.Fatalf("transit candidate ready in node-only generation: %+v", view.CandidateReady)
	}
	if _, _, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443); err == nil {
		t.Fatal("DialWithRoute succeeded without n:nk_l outbound in generation")
	}
	for _, call := range b.lastEngine().callsCopy() {
		t.Fatalf("unexpected engine dial: %+v", call)
	}
}

// TestNodeAccessLandingDemandAndRuntimeView verifies that ordinary decisions
// record landing demand and that the runtime view exposes the selected path
// tag and candidate tag readiness.
func TestNodeAccessLandingDemandAndRuntimeView(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	now := time.Unix(5000, 0).UTC()
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
	m.SetNodeAccessTolerance(50)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(280)})

	// A random decision records the landing and selects the managed path.
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" {
		t.Fatalf("random path = %s, want managed via p:nk_a/nk_l", route.Tag)
	}
	demand := m.LandingDemand()
	if len(demand) != 1 || demand[0].Key != l || !demand[0].LastUsed.Equal(now) {
		t.Fatalf("demand = %+v, want landing %s at %v", demand, l, now)
	}
	view := m.NodeAccessRuntimeView(l)
	if view.CurrentTag != "p:nk_a/nk_l" {
		t.Fatalf("runtime view current = %q, want %q", view.CurrentTag, "p:nk_a/nk_l")
	}
	if !view.CandidateReady[via.Tag] || !view.CandidateReady[direct.Tag] {
		t.Fatalf("runtime view candidate ready = %v, want both ready", view.CandidateReady)
	}
	if view.Pending {
		t.Fatalf("runtime view pending = true after ready apply")
	}

	// Demand expires after the TTL.
	now = now.Add(16 * time.Minute)
	if got := m.LandingDemand(); len(got) != 0 {
		t.Fatalf("demand after TTL = %+v, want empty", got)
	}
}

// TestNodeAccessDialNodeAccessUsesEffectivePath: the reachability dialer uses
// the managed selected path when one exists and the direct node outbound
// otherwise.
func TestNodeAccessDialNodeAccessUsesEffectivePath(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	m, b, _ := setupNodeAccessRuntime(t, p, Options{})
	m.SetNodeAccessTolerance(50)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(280)})
	conn, err := m.DialNodeAccess(context.Background(), l, "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	calls := b.lastEngine().callsCopy()
	if got := calls[len(calls)-1].Tag; got != "p:nk_a/nk_l" {
		t.Fatalf("DialNodeAccess dialed %s, want managed transit terminal p:nk_a/nk_l", got)
	}

	// No landing row: direct node outbound.
	pDirect := nodeAccessPolicy("", nil)
	m2, b2, _ := setupNodeAccessRuntime(t, pDirect, Options{})
	conn, err = m2.DialNodeAccess(context.Background(), l, "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	calls = b2.lastEngine().callsCopy()
	if got := calls[len(calls)-1].Tag; got != NodeTag(l) {
		t.Fatalf("DialNodeAccess without landing row dialed %s, want %s", got, NodeTag(l))
	}
}

// TestNodeAccessTransitRemovedFallsBackToDirect: when a candidate refresh
// removes the transit candidate, the same landing keeps routing — to the
// remaining direct candidate when it is measured healthy — with the landing
// unchanged. When the direct path is also down and no path remains, the
// connection fails explicitly instead of switching nodes.
func TestNodeAccessTransitRemovedFallsBackToDirect(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	withBoth := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	m, _, eng := setupNodeAccessRuntime(t, withBoth, Options{})
	m.SetNodeAccessTolerance(50)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(280)})
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" || route.NodeKey != l {
		t.Fatalf("initial route = %+v, want transit p:nk_a/nk_l to landing %s", route, l)
	}

	// A refresh leaves only the direct candidate (same landing, same path).
	onlyDirect := nodeAccessPolicy(l, []domain.NodeAccessPath{direct})
	m.SetPolicy(onlyDirect)
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("after transit removal: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != l || route.Tag != "n:nk_l" || !route.Managed {
		t.Fatalf("after transit removal route = %+v, want managed direct n:nk_l to %s", route, l)
	}
	calls := eng.callsCopy()
	if got := calls[len(calls)-1].Tag; got != "n:nk_l" {
		t.Fatalf("after transit removal dialed %s, want direct candidate terminal n:nk_l", got)
	}

	// Direct path measured down and node health down: no usable path remains.
	m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
	m.SetPathHealth(domain.PathHealthIndex{direct.Tag: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3}})
	if _, _, err := m.DialWithRoute(context.Background(), 2, "alice", "tcp", "example.test", 443); err == nil {
		t.Fatalf("specify routed with no usable path after transit removal")
	} else if codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("specify error code = %q (%v), want target_unavailable", codeOf(err), err)
	}
	if _, _, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443); err == nil {
		t.Fatalf("random routed with no usable path after transit removal")
	} else if codeOf(err) != app.CodeNoAvailableNode {
		t.Fatalf("random error code = %q (%v), want no_available_node", codeOf(err), err)
	}
}

// TestNodeAccessTagHealthIndexDrivesSelectionAndDialTag is the tag-keyed
// path-health gate: the path-health index is keyed by the content tag
// ("n:<L>" / "p:<R>/<L>"), selection reads it by Tag, and both the runtime
// view and the actual dial use that exact literal tag. Seeding the best fresh
// sample under a relay tag that is not the fastest-tagged path (p:nk_r2/nk_l
// with four paths) catches any hash-vs-tag mixed-key regression.
func TestNodeAccessTagHealthIndexDrivesSelectionAndDialTag(t *testing.T) {
	l := domain.NodeKey("nk_l")
	direct := testPath(l, l)
	via1 := testPath(l, "nk_r1", l)
	via2 := testPath(l, "nk_r2", l)
	via3 := testPath(l, "nk_r3", l)
	wantTag := "p:nk_r2/nk_l"
	if via2.Tag != wantTag {
		t.Fatalf("fixture tag = %q, want %q", via2.Tag, wantTag)
	}

	p := domain.PolicySnapshot{
		Nodes: []domain.NodeRoute{
			{Key: "nk_r1", Protocol: "socks", Country: "US"},
			{Key: "nk_r2", Protocol: "socks", Country: "US"},
			{Key: "nk_r3", Protocol: "socks", Country: "US"},
			{Key: l, Protocol: "socks", Country: "JP"},
		},
		Entries: []domain.Entry{
			{ID: 2, Enabled: true},
			{ID: 3, Enabled: true, Strategy: domain.StrategyRotate, Filter: domain.Filter{Countries: []string{"JP"}}},
		},
		Accounts: []domain.Account{
			{ID: 1, EntryID: 2, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: l}},
		},
		NodeAccessLandings: []domain.NodeAccessLanding{{
			LandingNodeKey: l,
			Paths:          []domain.NodeAccessPath{direct, via1, via2, via3},
		}},
	}
	nodes := []domain.NodeConfig{
		testNode("nk_r1", "socks", "127.0.0.1", 1080),
		testNode("nk_r2", "socks", "127.0.0.2", 1081),
		testNode("nk_r3", "socks", "127.0.0.3", 1082),
		testNode(l, "socks", "127.0.0.4", 1083),
	}
	m, b := setupNodeAccessManager(t, p, nodes, Options{})
	m.SetNodeAccessTolerance(50)
	// Health is keyed by content tag. via2 is the fastest fresh healthy path;
	// direct and via1 are slower and via3 is unknown/unmeasured.
	m.SetPathHealth(domain.PathHealthIndex{
		direct.Tag: candidateHealth(200),
		via1.Tag:   candidateHealth(150),
		via2.Tag:   candidateHealth(30),
		via3.Tag:   {State: domain.HealthUnknown},
	})

	view := m.NodeAccessRuntimeView(l)
	if view.CurrentTag != wantTag {
		t.Fatalf("runtime view current tag = %q, want literal %q", view.CurrentTag, wantTag)
	}
	if !view.CandidateReady[wantTag] {
		t.Fatalf("runtime view ready[%s] = false, want true (%v)", wantTag, view.CandidateReady)
	}

	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("DialWithRoute: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != l || !route.Managed || route.Tag != wantTag {
		t.Fatalf("route = %+v, want managed landing %s with tag %q", route, l, wantTag)
	}
	if len(route.Hops) != 2 || route.Hops[0] != "nk_r2" || route.Hops[1] != l {
		t.Fatalf("route hops = %v, want [nk_r2 %s]", route.Hops, l)
	}
	calls := b.lastEngine().callsCopy()
	if len(calls) == 0 || calls[len(calls)-1].Tag != wantTag {
		t.Fatalf("dial calls = %+v, want last dialed tag %q", calls, wantTag)
	}
	if cur, ok := m.CurrentNodeAccessPath(l); !ok || cur != wantTag {
		t.Fatalf("CurrentNodeAccessPath = %q ok=%v, want %q", cur, ok, wantTag)
	}

	// Node-bound account uses the same shared selection and dials the same tag.
	conn, route, err = m.DialWithRoute(context.Background(), 2, "alice", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("DialWithRoute(node-target): %v", err)
	}
	_ = conn.Close()
	if route.Tag != wantTag || !route.Managed {
		t.Fatalf("node-target route = %+v, want managed tag %q", route, wantTag)
	}
	calls = b.lastEngine().callsCopy()
	if calls[len(calls)-1].Tag != wantTag {
		t.Fatalf("node-target dial tag = %q, want %q", calls[len(calls)-1].Tag, wantTag)
	}
}

func TestRecordOrdinaryLandingDemandLandingLookup(t *testing.T) {
	m := NewManager(newFakeBuilder(), Options{Debounce: time.Hour})
	t.Cleanup(func() { _ = m.Close() })
	p := &domain.PolicySnapshot{NodeAccessLandings: []domain.NodeAccessLanding{
		{LandingNodeKey: "nk_a"},
	}}
	cases := []struct {
		name string
		p    *domain.PolicySnapshot
		d    RouteDecision
		want bool
	}{
		{"managed decision without landing row not recorded", p, RouteDecision{Node: "nk_l", Managed: true}, false},
		{"managed decision with landing row recorded", p, RouteDecision{Node: "nk_a", Managed: true}, true},
		{"plain direct decision recorded", p, RouteDecision{Node: "nk_l"}, true},
		{"empty node never recorded", p, RouteDecision{Node: "", Managed: true}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m.demandMu.Lock()
			m.demand = nil
			m.demandMu.Unlock()

			m.recordOrdinaryLandingDemand(tc.p, tc.d)
			m.demandMu.Lock()
			_, ok := m.demand[tc.d.Node]
			m.demandMu.Unlock()
			if ok != tc.want {
				t.Fatalf("demand[%q] present = %v, want %v", tc.d.Node, ok, tc.want)
			}
		})
	}
}
