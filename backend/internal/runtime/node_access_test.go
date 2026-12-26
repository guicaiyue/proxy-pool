package runtime

import (
	"context"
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

// nodeAccessPolicy builds a policy with an ordinary specify/random/sticky
// entry set, optionally a managed node-access chain and optionally a separate
// explicit node chain on the same landing.
func nodeAccessPolicy(managedID int64, landing domain.NodeKey, managedCandidates []domain.ChainCandidate, explicitID int64, explicitCandidates []domain.ChainCandidate, withChainEntry bool) domain.PolicySnapshot {
	p := domain.PolicySnapshot{
		Nodes: nodeAccessRoutes(),
		Entries: []domain.Entry{
			{ID: 2, Enabled: true, Mode: domain.EntryModeSpecify},
			{ID: 3, Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}}},
			{ID: 4, Enabled: true, Mode: domain.EntryModeSticky, Filter: domain.Filter{Countries: []string{"JP"}}},
		},
		Accounts: []domain.Account{
			{ID: 1, EntryID: 2, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: landing}},
		},
	}
	if managedID > 0 {
		p.Chains = append(p.Chains, domain.Chain{
			ID:             managedID,
			Name:           "node-access:" + string(landing),
			Enabled:        true,
			Mode:           domain.ChainModeNode,
			LandingNodeKey: landing,
			Managed:        true,
			MinHops:        1,
			MaxHops:        2,
			CandidateLimit: 4,
			Candidates:     managedCandidates,
		})
	}
	if explicitID > 0 {
		p.Chains = append(p.Chains, domain.Chain{
			ID:             explicitID,
			Name:           "explicit-node-chain",
			Enabled:        true,
			Mode:           domain.ChainModeNode,
			LandingNodeKey: landing,
			MinHops:        1,
			MaxHops:        2,
			CandidateLimit: 4,
			Candidates:     explicitCandidates,
		})
		if withChainEntry {
			id := explicitID
			p.Entries = append(p.Entries, domain.Entry{ID: 1, Enabled: true, Mode: domain.EntryModeChain, ChainID: &id})
		}
	}
	return p
}

// setupNodeAccessRuntime builds the engine from policy and publishes it. The
// spec is built first so the active generation carries the candidate outbounds
// the policy references.
func setupNodeAccessRuntime(t *testing.T, p domain.PolicySnapshot, opts Options) (*Manager, *fakeBuilder, *fakeEngine) {
	t.Helper()
	m, b := setupNodeChainRuntime(t, p, nodeChainNodeConfigs(), opts)
	return m, b, m.active.Load().engine.(*fakeEngine)
}

// TestNodeAccessOrdinaryModesUseManagedPath is the project copy of the review
// repro: with a faster transit candidate measured for the landing, specify,
// random and sticky all dial the transit path while the landing stays fixed,
// and the explicit chain on the same landing keeps its own referenced
// semantics. The second half proves the managed candidate outbounds are built
// with no explicit chain reference at all.
func TestNodeAccessOrdinaryModesUseManagedPath(t *testing.T) {
	l := domain.NodeKey("nk_l")
	managedVia := nodeChainCandidate(41, 0, l, "nk_a", l)
	managedDirect := nodeChainCandidate(41, 1, l, l)
	explicitVia := nodeChainCandidate(40, 0, l, "nk_a", l)
	explicitDirect := nodeChainCandidate(40, 1, l, l)

	for _, withExplicit := range []bool{true, false} {
		p := nodeAccessPolicy(41, l, []domain.ChainCandidate{managedVia, managedDirect}, 40, []domain.ChainCandidate{explicitVia, explicitDirect}, withExplicit)
		m, b, _ := setupNodeAccessRuntime(t, p, Options{})
		m.SetAutoChainTolerance(50)
		m.SetPathHealth(domain.PathHealthIndex{
			managedVia.PathKey:     candidateHealth(40),
			managedDirect.PathKey:  candidateHealth(280),
			explicitVia.PathKey:    candidateHealth(40),
			explicitDirect.PathKey: candidateHealth(280),
		})
		if withExplicit {
			if !b.lastEngine().HasTag(domain.AutoChainTag(41, 0, 1)) {
				t.Fatalf("managed candidate outbound not built (explicit reference=%t)", withExplicit)
			}
			if !b.lastEngine().HasTag(domain.AutoChainTag(40, 0, 1)) {
				t.Fatalf("explicit referenced chain outbound not built")
			}
		} else {
			if !b.lastEngine().HasTag(domain.AutoChainTag(41, 0, 1)) {
				t.Fatalf("managed candidate outbound not built without any explicit chain reference")
			}
			if b.lastEngine().HasTag(domain.AutoChainTag(40, 0, 1)) {
				t.Fatalf("unreferenced explicit node chain must not be built")
			}
		}

		checkOrdinary := func(mode domain.EntryMode, entryID int64, username string) {
			t.Helper()
			conn, route, err := m.DialWithRoute(context.Background(), entryID, username, "tcp", "example.test", 443)
			if err != nil {
				t.Fatalf("%s: %v", mode, err)
			}
			_ = conn.Close()
			calls := b.lastEngine().callsCopy()
			dialed := calls[len(calls)-1].Tag
			if route.NodeKey != l {
				t.Fatalf("%s landing = %s, want %s", mode, route.NodeKey, l)
			}
			if route.PathKey != managedVia.PathKey {
				t.Fatalf("%s path = %s, want managed via %s (dialed %s)", mode, route.PathKey, managedVia.PathKey, dialed)
			}
			if dialed != domain.AutoChainTerminalTag(41, 0, 2) {
				t.Fatalf("%s dialed tag = %s, want managed via outbound", mode, dialed)
			}
			if !route.Managed || route.ChainID != 41 {
				t.Fatalf("%s route = %+v, want managed chain 41", mode, route)
			}
			if len(route.Hops) != 2 || route.Hops[0] != "nk_a" || route.Hops[1] != l {
				t.Fatalf("%s hops = %v, want [nk_a nk_l]", mode, route.Hops)
			}
		}
		checkOrdinary(domain.EntryModeSpecify, 2, "alice")
		checkOrdinary(domain.EntryModeRandom, 3, "")
		checkOrdinary(domain.EntryModeSticky, 4, "bob")

		if withExplicit {
			conn, route, err := m.DialWithRoute(context.Background(), 1, "", "tcp", "example.test", 443)
			if err != nil {
				t.Fatalf("explicit chain: %v", err)
			}
			_ = conn.Close()
			if route.ChainID != 40 || route.PathKey != explicitVia.PathKey {
				t.Fatalf("explicit chain route = %+v, want chain 40 via path", route)
			}
			if route.Managed {
				t.Fatalf("explicit chain route must not be marked managed: %+v", route)
			}
			calls := b.lastEngine().callsCopy()
			if got := calls[len(calls)-1].Tag; got != domain.AutoChainTerminalTag(40, 0, 2) {
				t.Fatalf("explicit chain dialed %s", got)
			}
		}
	}
}

// TestNodeAccessDirectFallbackWithoutManagedChain keeps the ordinary routing
// behavior when no managed chain exists: direct node outbound, landing fixed.
func TestNodeAccessDirectFallbackWithoutManagedChain(t *testing.T) {
	l := domain.NodeKey("nk_l")
	p := nodeAccessPolicy(0, l, nil, 0, nil, false)
	m, b, _ := setupNodeAccessRuntime(t, p, Options{})
	for _, tc := range []struct {
		mode     domain.EntryMode
		entryID  int64
		username string
	}{
		{domain.EntryModeSpecify, 2, "alice"},
		{domain.EntryModeRandom, 3, ""},
		{domain.EntryModeSticky, 4, "bob"},
	} {
		conn, route, err := m.DialWithRoute(context.Background(), tc.entryID, tc.username, "tcp", "example.test", 443)
		if err != nil {
			t.Fatalf("%s: %v", tc.mode, err)
		}
		_ = conn.Close()
		calls := b.lastEngine().callsCopy()
		if got := calls[len(calls)-1].Tag; got != NodeTag(l) {
			t.Fatalf("%s direct fallback dialed %s, want %s", tc.mode, got, NodeTag(l))
		}
		if route.NodeKey != l || route.Managed || route.PathKey != "" {
			t.Fatalf("%s route = %+v, want plain direct landing", tc.mode, route)
		}
		if len(route.Hops) != 1 || route.Hops[0] != l {
			t.Fatalf("%s hops = %v, want [nk_l]", tc.mode, route.Hops)
		}
	}
}

// TestNodeAccessTransitRecoveryWhenDirectProbeFails: the direct node probe
// marks the landing down, but a fresh end-to-end transit path sample proves it
// reachable. Ordinary modes still select the landing and dial transit; without
// such a sample the landing is unavailable and an explicit error is returned.
func TestNodeAccessTransitRecoveryWhenDirectProbeFails(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := nodeChainCandidate(41, 0, l, "nk_a", l)
	direct := nodeChainCandidate(41, 1, l, l)
	p := nodeAccessPolicy(41, l, []domain.ChainCandidate{via, direct}, 0, nil, false)

	m, b, _ := setupNodeAccessRuntime(t, p, Options{})
	m.SetAutoChainTolerance(50)
	down := domain.HealthIndex{l: {State: domain.HealthDown}}
	m.SetHealth(down)
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(40), direct.PathKey: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3}})

	for _, tc := range []struct {
		mode     domain.EntryMode
		entryID  int64
		username string
	}{
		{domain.EntryModeSpecify, 2, "alice"},
		{domain.EntryModeRandom, 3, ""},
		{domain.EntryModeSticky, 4, "bob"},
	} {
		conn, route, err := m.DialWithRoute(context.Background(), tc.entryID, tc.username, "tcp", "example.test", 443)
		if err != nil {
			t.Fatalf("%s recovery: %v", tc.mode, err)
		}
		_ = conn.Close()
		if route.NodeKey != l || route.PathKey != via.PathKey {
			t.Fatalf("%s recovery route = %+v, want transit to landing %s", tc.mode, route, l)
		}
		calls := b.lastEngine().callsCopy()
		if got := calls[len(calls)-1].Tag; got != domain.AutoChainTerminalTag(41, 0, 2) {
			t.Fatalf("%s recovery dialed %s, want %s", tc.mode, got, domain.AutoChainTerminalTag(41, 0, 2))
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
	via := nodeChainCandidate(41, 0, l, "nk_a", l)
	direct := nodeChainCandidate(41, 1, l, l)
	p := nodeAccessPolicy(41, l, []domain.ChainCandidate{via, direct}, 0, nil, false)

	now := time.Unix(1000, 0).UTC()
	m, b, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
	m.SetAutoChainTolerance(50)

	// Direct measured faster: direct becomes the current path at t0.
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(180), direct.PathKey: candidateHealth(100)})
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.PathKey != direct.PathKey {
		t.Fatalf("initial path = %s, want direct", route.PathKey)
	}

	// 10s later transit is much faster, but dwell (120s) keeps direct.
	now = now.Add(10 * time.Second)
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(40), direct.PathKey: candidateHealth(100)})
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.PathKey != direct.PathKey {
		t.Fatalf("path switched during dwell: %s", route.PathKey)
	}

	// Past dwell, challenger 80ms vs current 100ms is within tolerance 50.
	now = now.Add(130 * time.Second)
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(80), direct.PathKey: candidateHealth(100)})
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.PathKey != direct.PathKey {
		t.Fatalf("path switched within tolerance: %s", route.PathKey)
	}

	// 40ms beats 100ms by more than tolerance 50 (40+50 < 100): switch.
	now = now.Add(130 * time.Second)
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(40), direct.PathKey: candidateHealth(100)})
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.PathKey != via.PathKey {
		t.Fatalf("path = %s after dwell+tolerance, want transit", route.PathKey)
	}
	calls := b.lastEngine().callsCopy()
	if got := calls[len(calls)-1].Tag; got != domain.AutoChainTerminalTag(41, 0, 2) {
		t.Fatalf("dialed %s, want transit terminal", got)
	}
}

// TestNodeAccessPendingBuildFallsBackDirect: when the managed candidate tags
// are not in the active generation yet (engine rebuild pending) but the node
// is healthy, ordinary connections fall back to the direct node outbound.
func TestNodeAccessPendingBuildFallsBackDirect(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := nodeChainCandidate(41, 0, l, "nk_a", l)
	direct := nodeChainCandidate(41, 1, l, l)
	p := nodeAccessPolicy(41, l, []domain.ChainCandidate{via, direct}, 0, nil, false)

	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	// Engine generation with node outbounds only (no managed candidate tags).
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_l")); err != nil {
		t.Fatal(err)
	}
	m.SetPolicy(p)
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(40), direct.PathKey: candidateHealth(280)})

	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("direct fallback during pending build: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != l || route.Managed || route.PathKey != "" {
		t.Fatalf("pending route = %+v, want direct fallback with landing fixed", route)
	}
	calls := b.lastEngine().callsCopy()
	if got := calls[len(calls)-1].Tag; got != NodeTag(l) {
		t.Fatalf("dialed %s, want direct node outbound %s", got, NodeTag(l))
	}
	view := m.NodeAccessRuntimeView(41)
	if view.CandidateReady[via.PathKey] || view.CandidateReady[direct.PathKey] {
		t.Fatalf("candidate ready map = %v, want none ready in old generation", view.CandidateReady)
	}
}

// TestNodeAccessLandingDemandAndRuntimeView verifies that ordinary decisions
// record landing demand while chain entries do not, and that the runtime view
// exposes the selected path and candidate tag readiness.
func TestNodeAccessLandingDemandAndRuntimeView(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := nodeChainCandidate(41, 0, l, "nk_a", l)
	direct := nodeChainCandidate(41, 1, l, l)
	explicitVia := nodeChainCandidate(40, 0, l, "nk_a", l)
	p := nodeAccessPolicy(41, l, []domain.ChainCandidate{via, direct}, 40, []domain.ChainCandidate{explicitVia}, true)

	now := time.Unix(5000, 0).UTC()
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
	m.SetAutoChainTolerance(50)
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(40), direct.PathKey: candidateHealth(280)})

	// The explicit chain entry must not create landing demand.
	conn, _, err := m.DialWithRoute(context.Background(), 1, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if got := m.LandingDemand(); len(got) != 0 {
		t.Fatalf("explicit chain entry created demand: %+v", got)
	}

	// A random decision records the landing and selects the managed path.
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.PathKey != via.PathKey {
		t.Fatalf("random path = %s, want managed via", route.PathKey)
	}
	demand := m.LandingDemand()
	if len(demand) != 1 || demand[0].Key != l || !demand[0].LastUsed.Equal(now) {
		t.Fatalf("demand = %+v, want landing %s at %v", demand, l, now)
	}
	view := m.NodeAccessRuntimeView(41)
	if view.CurrentPathKey != via.PathKey {
		t.Fatalf("runtime view current = %q, want %q", view.CurrentPathKey, via.PathKey)
	}
	if !view.CandidateReady[via.PathKey] || !view.CandidateReady[direct.PathKey] {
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
	via := nodeChainCandidate(41, 0, l, "nk_a", l)
	direct := nodeChainCandidate(41, 1, l, l)
	p := nodeAccessPolicy(41, l, []domain.ChainCandidate{via, direct}, 0, nil, false)

	m, b, _ := setupNodeAccessRuntime(t, p, Options{})
	m.SetAutoChainTolerance(50)
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(40), direct.PathKey: candidateHealth(280)})
	conn, err := m.DialNodeAccess(context.Background(), l, "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	calls := b.lastEngine().callsCopy()
	if got := calls[len(calls)-1].Tag; got != domain.AutoChainTerminalTag(41, 0, 2) {
		t.Fatalf("DialNodeAccess dialed %s, want managed transit terminal", got)
	}

	// No managed chain: direct node outbound.
	pDirect := nodeAccessPolicy(0, l, nil, 0, nil, false)
	m2, b2, _ := setupNodeAccessRuntime(t, pDirect, Options{})
	conn, err = m2.DialNodeAccess(context.Background(), l, "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	calls = b2.lastEngine().callsCopy()
	if got := calls[len(calls)-1].Tag; got != NodeTag(l) {
		t.Fatalf("DialNodeAccess without managed chain dialed %s, want %s", got, NodeTag(l))
	}
}

// TestNodeAccessTransitRemovedFallsBackToDirect: when a candidate refresh
// removes the transit candidate, the same landing keeps routing — to the
// remaining direct candidate when it is measured healthy — with the landing
// unchanged. When the direct path is also down and no path remains, the
// connection fails explicitly instead of switching nodes.
func TestNodeAccessTransitRemovedFallsBackToDirect(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := nodeChainCandidate(41, 0, l, "nk_a", l)
	direct := nodeChainCandidate(41, 1, l, l)
	withBoth := nodeAccessPolicy(41, l, []domain.ChainCandidate{via, direct}, 0, nil, false)

	m, _, eng := setupNodeAccessRuntime(t, withBoth, Options{})
	m.SetAutoChainTolerance(50)
	m.SetPathHealth(domain.PathHealthIndex{via.PathKey: candidateHealth(40), direct.PathKey: candidateHealth(280)})
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.PathKey != via.PathKey || route.NodeKey != l {
		t.Fatalf("initial route = %+v, want transit to landing %s", route, l)
	}

	// A refresh leaves only the direct candidate (same chain, same path).
	onlyDirect := nodeAccessPolicy(41, l, []domain.ChainCandidate{direct}, 0, nil, false)
	m.SetPolicy(onlyDirect)
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("after transit removal: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != l || route.PathKey != direct.PathKey || !route.Managed {
		t.Fatalf("after transit removal route = %+v, want managed direct to %s", route, l)
	}
	calls := eng.callsCopy()
	if got := calls[len(calls)-1].Tag; got != domain.AutoChainTerminalTag(41, direct.Slot, 1) {
		t.Fatalf("after transit removal dialed %s, want direct candidate terminal", got)
	}

	// Direct path measured down and node health down: no usable path remains.
	m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
	m.SetPathHealth(domain.PathHealthIndex{direct.PathKey: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3}})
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
