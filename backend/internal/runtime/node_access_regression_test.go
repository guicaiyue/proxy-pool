package runtime

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessPendingSlotSwapRequiresNewPathTag is the project regression for
// slot reuse while a rebuild is pending, under content-derived candidate tags.
// The old generation only built path [A, L] (p:A/L); a policy update then
// materializes path [B, L] into the same landing. While the rebuild is still
// pending, p:B/L is absent from the active generation, so [B, L] is not ready,
// neither p:B/L nor the removed path's p:A/L is dialed, and connections fall
// back to direct. Once the rebuilt generation carrying p:B/L is applied, [B, L]
// is ready and routing and candidate probing dial p:B/L.
func TestNodeAccessPendingSlotSwapRequiresNewPathTag(t *testing.T) {
	ctx := context.Background()
	l := domain.NodeKey("nk_l")
	viaA := testPath(l, "nk_a", l)
	viaB := testPath(l, "nk_b", l)
	direct := testPath(l, l)
	tagA := domain.PathTerminalTag(viaA.Hops)
	tagB := domain.PathTerminalTag(viaB.Hops)
	if tagA != "p:nk_a/nk_l" || tagB != "p:nk_b/nk_l" || tagA == tagB {
		t.Fatalf("terminal tags = %q, %q; want distinct content tags", tagA, tagB)
	}
	p1 := nodeAccessPolicy(l, []domain.NodeAccessPath{direct, viaA})
	m, b, eng := setupNodeAccessRuntime(t, p1, Options{Debounce: time.Hour})
	if !eng.HasTag(tagA) || eng.HasTag(tagB) {
		t.Fatalf("initial generation tags: want %s present and %s absent", tagA, tagB)
	}
	testSetPathSamples(m, map[string]pathSample{direct.Tag: candidateHealth(100), viaA.Tag: candidateHealth(40)})
	if d, err := m.Decide(2, "alice"); err != nil || d.Tag != tagA {
		t.Fatalf("initial decision = %+v, %v; want %s", d, err, tagA)
	}
	p2 := nodeAccessPolicy(l, []domain.NodeAccessPath{direct, viaB})
	stamp := time.Now().UTC()
	p2.NodeAccessLandings[0].PathsUpdatedAt = &stamp
	p2.Nodes[0].Disabled = true // transit A disabled in the new policy
	m.SetPolicy(p2)
	testSetPathSamples(m, map[string]pathSample{direct.Tag: candidateHealth(100), viaB.Tag: candidateHealth(40)})
	spec, err := m.BuildSpec(buildInput(p2, nodeAccessNodeConfigs()...))
	if err != nil {
		t.Fatal(err)
	}
	m.RequestReconcile(spec)

	callsBefore := len(eng.callsCopy())
	conn, r, err := m.DialWithRoute(ctx, 2, "alice", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("pending dial: %v", err)
	}
	_ = conn.Close()
	if !r.Managed || r.Tag != "n:nk_l" {
		t.Fatalf("pending route = %+v, want measured direct fallback n:nk_l while p:B/L is not in the active generation", r)
	}
	accessConn, aerr := m.DialNodeAccess(ctx, l, "tcp", "example.test", 443)
	if aerr != nil {
		t.Fatalf("pending DialNodeAccess: %v", aerr)
	}
	_ = accessConn.Close()
	pendingCalls := eng.callsCopy()
	if len(pendingCalls) == callsBefore {
		t.Fatal("pending dials produced no engine dial records")
	}
	for _, call := range pendingCalls[callsBefore:] {
		if call.Tag != NodeTag(l) {
			t.Fatalf("pending dial used tag %q, want direct n:nk_l (never %s or %s)", call.Tag, tagB, tagA)
		}
	}
	view := m.NodeAccessRuntimeView(l)
	if !view.Pending {
		t.Fatalf("view pending = false, want true during debounced rebuild: %+v", view)
	}
	if view.CandidateReady[viaB.Tag] {
		t.Fatalf("view reports viaB ready on the old generation: %+v", view)
	}
	if !view.CandidateReady[direct.Tag] {
		t.Fatalf("direct candidate should still be ready when n:nk_l is present: %+v", view)
	}
	// Candidate probing for the new path dials p:B/L, which is missing from the
	// old generation, so it is skipped as unavailable without dialing anything.
	callsBefore = len(eng.callsCopy())
	_, derr := m.DialTag(ctx, domain.PathTerminalTag(viaB.Hops), "tcp", "example.test", 443)
	if derr == nil || !strings.Contains(derr.Error(), "outbound not available") {
		t.Fatalf("candidate probe for unbuilt p:B/L err = %v, want outbound not available", derr)
	}
	if got := len(eng.callsCopy()); got != callsBefore {
		t.Fatalf("candidate probe dialed old generation for unbuilt tag: calls %d -> %d", callsBefore, got)
	}

	// Once the new generation builds p:B/L, [B, L] is ready and candidate
	// probing can dial p:B/L. Clear the queued debounce request (the test
	// applied the same spec synchronously) so Pending reflects the new generation.
	if _, err := m.Apply(ctx, spec); err != nil {
		t.Fatal(err)
	}
	m.wantMu.Lock()
	m.want = nil
	m.wantMu.Unlock()
	m.reconcilePending.Store(false)
	view = m.NodeAccessRuntimeView(l)
	if view.Pending || !view.CandidateReady[viaB.Tag] {
		t.Fatalf("rebuilt view = %+v, want not pending and viaB ready", view)
	}
	c, perr := m.DialTag(ctx, tagB, "tcp", "example.test", 443)
	if perr != nil {
		t.Fatalf("rebuilt candidate probe: %v", perr)
	}
	_ = c.Close()
	// The current direct path is still usable and stays selected: a rebuilt
	// candidate outbound does not force a switch while the current path is
	// usable (the simplified model keeps the current path).
	conn, r, err = m.DialWithRoute(ctx, 2, "alice", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("rebuilt dial: %v", err)
	}
	_ = conn.Close()
	if !r.Managed || r.Tag != direct.Tag {
		t.Fatalf("rebuilt route = %+v, want the kept current direct path %s", r, direct.Tag)
	}
	newCalls := b.lastEngine().callsCopy()
	if len(newCalls) == 0 || newCalls[len(newCalls)-1].Tag != direct.Tag {
		t.Fatalf("rebuilt dial calls = %+v, want last dialed tag %s", newCalls, direct.Tag)
	}
	// When the landing's published path set is the new transit path alone,
	// routing dials p:B/L.
	m.SetPolicy(nodeAccessPolicy(l, []domain.NodeAccessPath{viaB}))
	conn, r, err = m.DialWithRoute(ctx, 2, "alice", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("new-set dial: %v", err)
	}
	_ = conn.Close()
	if !r.Managed || r.Tag != tagB {
		t.Fatalf("new-set route = %+v, want managed viaB %s", r, tagB)
	}
}

// TestNodeAccessPathSamplesIgnoreAgeAndLandingWindow covers the simplified
// freshness rule: path samples never expire by age; a landing inside its
// disabled_until window gates every path (direct and transit alike), and once
// the window passes the stored samples still select the fastest path.
func TestNodeAccessPathSamplesIgnoreAgeAndLandingWindow(t *testing.T) {
	base := time.Unix(1000, 0).UTC()
	clock := &nodeAccessClock{now: base}
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: clock.Now})
	testSetPathSamples(m, map[string]pathSample{
		via.Tag:    freshSampleAt(40, base),
		direct.Tag: freshSampleAt(100, base),
	})
	m.SetHealth(domain.HealthIndex{l: downHealth(base)})
	for _, dc := range []struct {
		entry int64
		user  string
	}{{2, "alice"}, {3, ""}, {4, "bob"}} {
		conn, route, err := m.DialWithRoute(context.Background(), dc.entry, dc.user, "tcp", "example.test", 443)
		if err == nil {
			_ = conn.Close()
			t.Fatalf("entry %d routed %+v while the landing is in its disabled window", dc.entry, route)
		}
	}
	// A week later the stored base samples are still selectable (no TTL).
	clock.now = base.Add(7 * 24 * time.Hour)
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("dial after disabled window: %v", err)
	}
	_ = conn.Close()
	if route.Tag != via.Tag {
		t.Fatalf("route after disabled window = %+v, want fastest transit %s from the week-old sample", route, via.Tag)
	}
	ep := m.EffectivePaths()[l]
	if !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != 40 {
		t.Fatalf("effective path = %+v, want fresh 40ms from the path sample regardless of age", ep)
	}
}

// TestNodeAccessSelectionOrdersByLatencyNotSampleAge verifies that a faster
// path wins regardless of when its sample was taken: selection compares
// latency_ms only (a path sample never expires by age).
func TestNodeAccessSelectionOrdersByLatencyNotSampleAge(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	now := time.Now().UTC()
	old := now.Add(-24 * time.Hour)

	m, _, _ := setupNodeAccessRuntime(t, p, Options{})
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(120, now), direct.Tag: freshSampleAt(10, old)})
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "n:nk_l" {
		t.Fatalf("faster day-old direct lost to slower transit: route=%+v", route)
	}

	m2, _, _ := setupNodeAccessRuntime(t, p, Options{})
	testSetPathSamples(m2, map[string]pathSample{via.Tag: freshSampleAt(120, now), direct.Tag: freshSampleAt(200, old)})
	conn, route, err = m2.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" {
		t.Fatalf("slower direct won over faster transit: route=%+v", route)
	}
}

func TestColdStartRefusalDoesNotCreateTrafficDemand(t *testing.T) {
	l := domain.NodeKey("nk_l")
	p := nodeAccessPolicy("", nil)

	m, _, _ := setupNodeAccessRuntime(t, p, Options{Debounce: time.Hour})
	m.SetHealth(domain.HealthIndex{l: downHealth(time.Now())})
	for _, tc := range []struct {
		name  string
		entry int64
		user  string
	}{{"random", 3, ""}, {"sticky", 4, "bob"}} {
		conn, _, err := m.DialWithRoute(context.Background(), tc.entry, tc.user, "tcp", "example.test", 443)
		if conn != nil {
			_ = conn.Close()
		}
		if err == nil {
			t.Fatalf("%s cold dial succeeded without a usable path", tc.name)
		}
	}
	demand := m.LandingDemand()
	if len(demand) != 0 {
		t.Fatalf("failed cold dial counted as traffic: %+v", demand)
	}

	// A healthy matching candidate means the entry is not cold: no exploration
	// demand is recorded for the unrelated down node.
	m2, _, _ := setupNodeAccessRuntime(t, p, Options{Debounce: time.Hour})
	m2.SetHealth(domain.HealthIndex{"nk_a": {}, l: downHealth(time.Now())})
	// Entry 35 filters protocol socks (all nodes), so nk_a is a valid candidate.
	pAll := domain.PolicySnapshot{
		Nodes:   nodeAccessRoutes(),
		Entries: []domain.Entry{{ID: 35, Enabled: true, Filter: domain.Filter{Protocols: []string{"socks"}}}},
	}
	m2.SetPolicy(pAll)
	conn, route, err := m2.DialWithRoute(context.Background(), 35, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.NodeKey == l {
		t.Fatalf("healthy candidate selection picked down landing: %+v", route)
	}
	for _, d := range m2.LandingDemand() {
		if d.Key == l {
			t.Fatalf("healthy-candidate decision recorded exploration demand for the down landing: %+v", d)
		}
	}

}

// TestNodeAccessSampleNeverExpiresAndDisabledWindowGates verifies the
// simplified model for every tier: a path sample never expires by age, while a
// landing inside its disabled_until window is unusable for routing and views.
func TestNodeAccessSampleNeverExpiresAndDisabledWindowGates(t *testing.T) {
	base := time.Unix(10000, 0).UTC()
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})

	for _, tc := range []struct {
		name string
		tier domain.NodeTier
	}{
		{"T1", domain.NodeTierHigh},
		{"T2", domain.NodeTierNormal},
		{"managed T3 scheduled T2", domain.NodeTierBad},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := base
			m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
			m.SetQuality(domain.QualityIndex{l: tc.tier})
			testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(40, base), direct.Tag: freshSampleAt(120, base)})
			if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "p:nk_a/nk_l" {
				t.Fatalf("prediction = %q, want %q", view.CurrentTag, "p:nk_a/nk_l")
			}
			if cur, ok := m.CurrentNodeAccessPath(l); ok || cur != "" {
				t.Fatalf("read-only view mutated selection state: %q/%v", cur, ok)
			}
			// Seven days later the samples are still selectable.
			now = base.Add(7 * 24 * time.Hour)
			if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "p:nk_a/nk_l" {
				t.Fatalf("prediction after 7 days = %q, want transit (samples never expire)", view.CurrentTag)
			}
			conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
			if err != nil || route.Tag != "p:nk_a/nk_l" {
				t.Fatalf("dial after 7 days = %q, %v; want transit", route.Tag, err)
			}
			_ = conn.Close()

			// While the landing sits in its disabled_until window no path is
			// usable, even with stored samples.
			m.SetHealth(domain.HealthIndex{l: downHealth(now)})
			if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "" {
				t.Fatalf("disabled-window prediction = %q, want empty", view.CurrentTag)
			}
			if conn, _, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443); err == nil {
				_ = conn.Close()
				t.Fatal("down landing accepted inside its disabled_until window")
			}
		})
	}

	t.Run("window expiry restores the stored samples", func(t *testing.T) {
		clock := &nodeAccessClock{now: base}
		m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: clock.Now})
		m.SetQuality(domain.QualityIndex{l: domain.NodeTierNormal})
		testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(40, base), direct.Tag: freshSampleAt(120, base)})
		m.SetHealth(domain.HealthIndex{l: downHealth(base)})
		clock.Advance(time.Hour + time.Second)
		if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "p:nk_a/nk_l" {
			t.Fatalf("prediction after window = %q, want transit", view.CurrentTag)
		}
		conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
		if err != nil || route.Tag != "p:nk_a/nk_l" {
			t.Fatalf("dial after window = %q, %v", route.Tag, err)
		}
		_ = conn.Close()
	})
}

// TestDialNodeAccessRefusesDisabledNodeInPendingWindow keeps the old engine
// generation (with the node outbound still present) while the policy already
// marks the node disabled. DialNodeAccess must refuse locally before touching
// the old outbound; the reachability check relies on this per-dial guard.
func TestDialNodeAccessRefusesDisabledNodeInPendingWindow(t *testing.T) {
	ctx := context.Background()
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	m, _, eng := setupNodeAccessRuntime(t, p, Options{})
	testSetPathSamples(m, map[string]pathSample{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(100)})
	pDisabled := p
	pDisabled.Nodes = append([]domain.NodeRoute(nil), p.Nodes...)
	for i := range pDisabled.Nodes {
		if pDisabled.Nodes[i].Key == l {
			pDisabled.Nodes[i].Disabled = true
		}
	}
	m.SetPolicy(pDisabled)
	if conn, err := m.DialNodeAccess(ctx, l, "tcp", "example.test", 443); err == nil {
		_ = conn.Close()
		t.Fatal("DialNodeAccess dialed a disabled node while old outbound tag existed")
	} else if code, _ := app.CodeOf(err); code != app.CodeTargetUnavailable {
		t.Fatalf("disabled dial code = %q, want %q (err=%v)", code, app.CodeTargetUnavailable, err)
	}
	if got := len(eng.callsCopy()); got != 0 {
		t.Fatalf("disabled DialNodeAccess issued %d dial(s), want 0", got)
	}
	// Control: re-enabling in the current policy allows the effective path.
	m.SetPolicy(p)
	conn, err := m.DialNodeAccess(ctx, l, "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("enabled DialNodeAccess: %v", err)
	}
	_ = conn.Close()
	if got := len(eng.callsCopy()); got != 1 {
		t.Fatalf("enabled DialNodeAccess dials = %d, want 1", got)
	}
}

// TestNodeAccessRuntimeViewPredictsNextSelectionWithoutMutation: the view
// prediction uses the same scan order and matched port limits as the next
// dial, including when a faster backup is not selected. Calling the view must not change
// selection state, emit transitions, or record landing demand.
func TestNodeAccessRuntimeViewPredictsNextSelectionWithoutMutation(t *testing.T) {
	ctx := context.Background()
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	limit := int64(75)
	p.Entries[2].Filter.MaxLatencyMS = &limit
	base := time.Unix(12000, 0).UTC()
	now := base
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
	m.SetQuality(domain.QualityIndex{l: domain.NodeTierNormal})
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(40, base), direct.Tag: freshSampleAt(60, base)})

	// First dial establishes transit as current; the view prediction before
	// any dial already equals that choice and records no demand/state.
	if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "p:nk_a/nk_l" {
		t.Fatalf("initial prediction = %q, want %q", view.CurrentTag, "p:nk_a/nk_l")
	}
	if cur, ok := m.CurrentNodeAccessPath(l); ok || cur != "" {
		t.Fatalf("view created selection state: %q/%v", cur, ok)
	}
	if demand := m.LandingDemand(); len(demand) != 0 {
		t.Fatalf("view recorded landing demand: %+v", demand)
	}
	conn, route, err := m.DialWithRoute(ctx, 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" {
		t.Fatalf("first dial = %q, want %q", route.Tag, "p:nk_a/nk_l")
	}
	demandBefore := m.LandingDemand()
	if len(demandBefore) != 1 || !demandBefore[0].LastUsed.Equal(base) {
		t.Fatalf("demand before view = %+v, want one at %v", demandBefore, base)
	}

	// A much faster direct sample does not switch the
	// next connection; the view predicts the kept transit and mutates nothing.
	now = base.Add(10 * time.Second)
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(40, now), direct.Tag: freshSampleAt(10, now)})
	if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "p:nk_a/nk_l" {
		t.Fatalf("faster backup prediction = %q, want kept %q", view.CurrentTag, "p:nk_a/nk_l")
	}
	if cur, _ := m.CurrentNodeAccessPath(l); cur != "p:nk_a/nk_l" {
		t.Fatalf("faster backup view changed selection state to %q", cur)
	}

	// The transit sample now exceeds the matching port limit; use direct.
	// The view predicts direct immediately but leaves the stored selection on
	// transit; the next dial then follows the prediction exactly.
	now = base.Add(130 * time.Second)
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(100, now), direct.Tag: freshSampleAt(10, now)})
	view := m.NodeAccessRuntimeView(l)
	if view.CurrentTag != "n:nk_l" {
		t.Fatalf("post-faster backup prediction = %q, want %q", view.CurrentTag, "n:nk_l")
	}
	if cur, _ := m.CurrentNodeAccessPath(l); cur != "p:nk_a/nk_l" {
		t.Fatalf("view mutated stored selection to %q, want %q", cur, "p:nk_a/nk_l")
	}
	demandAfterView := m.LandingDemand()
	if len(demandAfterView) != 1 || !demandAfterView[0].LastUsed.Equal(demandBefore[0].LastUsed) {
		t.Fatalf("view changed demand: %+v -> %+v", demandBefore, demandAfterView)
	}
	conn, dialRoute, err := m.DialWithRoute(ctx, 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if dialRoute.Tag != "n:nk_l" {
		t.Fatalf("dialed tag %q != expected direct content tag n:nk_l (internal prediction %q)", dialRoute.Tag, view.CurrentTag)
	}
}

// TestNodeAccessRuntimeViewKeepsTransitSampleBeyondOldTTL pins that the view
// prediction follows latency and port limits only: an older transit sample
// (past the removed T2 sample TTL) still predicts transit when it is faster,
// and reading the view mutates neither selection state nor landing demand.
func TestNodeAccessRuntimeViewKeepsTransitSampleBeyondOldTTL(t *testing.T) {
	ctx := context.Background()
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	base := time.Unix(14000, 0).UTC()
	now := base
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
	m.SetQuality(domain.QualityIndex{l: domain.NodeTierNormal})
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(40, base), direct.Tag: freshSampleAt(280, base)})
	conn, route, err := m.DialWithRoute(ctx, 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" {
		t.Fatalf("initial dial = %q, want transit", route.Tag)
	}
	now = base.Add(910 * time.Second) // 10s past the removed 900s T2 TTL
	demandBeforeView := m.LandingDemand()
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(40, base), direct.Tag: freshSampleAt(280, now)})
	view := m.NodeAccessRuntimeView(l)
	if view.CurrentTag != "p:nk_a/nk_l" {
		t.Fatalf("prediction with an old transit sample = %q, want transit p:nk_a/nk_l", view.CurrentTag)
	}
	if cur, _ := m.CurrentNodeAccessPath(l); cur != "p:nk_a/nk_l" {
		t.Fatalf("view mutated stored selection to %q, want transit", cur)
	}
	demandAfter := m.LandingDemand()
	if len(demandAfter) != len(demandBeforeView) {
		t.Fatalf("view changed demand: %+v -> %+v", demandBeforeView, demandAfter)
	}
	conn, route, err = m.DialWithRoute(ctx, 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" {
		t.Fatalf("dialed tag %q != predicted transit %q", route.Tag, view.CurrentTag)
	}
}

func TestRuntimeNodeAccessStrictestMatchingPortAndNextScan(t *testing.T) {
	clock := &nodeAccessClock{now: time.Unix(16000, 0).UTC()}
	landing := domain.NodeKey("nk_l")
	primary := testPath(landing, "nk_a", landing)
	backup := testPath(landing, "nk_b", landing)
	direct := testPath(landing, landing)
	policy := nodeAccessPolicy(landing, []domain.NodeAccessPath{direct, backup, primary})
	firstScan := clock.now
	policy.NodeAccessLandings[0].PathsUpdatedAt = &firstScan
	strict, loose, unrelated := int64(80), int64(150), int64(10)
	policy.Entries[1].Filter.MaxLatencyMS = &loose
	policy.Entries[2].Filter.MaxLatencyMS = &strict
	policy.Entries = append(policy.Entries,
		domain.Entry{ID: 5, Enabled: true, Filter: domain.Filter{Countries: []string{"US"}, MaxLatencyMS: &unrelated}},
		domain.Entry{ID: 6, Enabled: false, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: &unrelated}},
	)
	m, _, _ := setupNodeAccessRuntime(t, policy, Options{Now: clock.Now})
	setHealth := func(a, b, d int64) {
		testSetPathSamples(m, map[string]pathSample{primary.Tag: freshSampleAt(a, clock.now), backup.Tag: freshSampleAt(b, clock.now), direct.Tag: freshSampleAt(d, clock.now)})
	}
	assertRoute := func(tag string, latency int64) {
		t.Helper()
		ep := m.EffectivePaths()[landing]
		if ep.Tag != tag || !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != latency {
			t.Fatalf("effective observation = %+v, want %q at %dms", ep, tag, latency)
		}
		for _, tc := range []struct {
			id   int64
			user string
		}{{2, "alice"}, {3, ""}, {4, "bob"}} {
			if d, err := m.Decide(tc.id, tc.user); err != nil || d.Tag != tag {
				t.Fatalf("port %d decision = %+v, %v; want %q", tc.id, d, err, tag)
			}
		}
	}
	setHealth(40, 60, 50)
	assertRoute(primary.Tag, 40)
	if tr, ok := m.EvaluateNodeAccessSelection(landing); !ok || tr.NewTag != primary.Tag {
		t.Fatalf("initial transition = %+v/%t", tr, ok)
	}
	clock.Advance(time.Second)
	setHealth(81, 45, 50)
	assertRoute(backup.Tag, 45)
	if tr, ok := m.EvaluateNodeAccessSelection(landing); !ok || tr.NewTag != backup.Tag || tr.Reason != nodeAccessReasonLatencyLimit {
		t.Fatalf("limit transition = %+v/%t", tr, ok)
	}
	clock.Advance(time.Second)
	setHealth(20, 80, 50)
	assertRoute(backup.Tag, 80) // Primary recovering does not force failback.
	// A newer paths_updated_at no longer forces re-election: the current path is
	// kept while it satisfies the strictest matching port limit (80ms).
	clock.Advance(time.Second)
	newScan := clock.now
	policy.NodeAccessLandings[0].PathsUpdatedAt = &newScan
	m.SetPolicy(policy)
	setHealth(20, 80, 50)
	assertRoute(backup.Tag, 80)
	if tr, ok := m.EvaluateNodeAccessSelection(landing); ok {
		t.Fatalf("unchanged selection after a new scan timestamp returned a transition: %+v", tr)
	}
	// Once the current path exceeds the limit, the fastest path within limits
	// wins and the switch is reported as latency_limit.
	clock.Advance(time.Second)
	setHealth(20, 81, 50)
	assertRoute(primary.Tag, 20)
	if tr, ok := m.EvaluateNodeAccessSelection(landing); !ok || tr.NewTag != primary.Tag || tr.Reason != nodeAccessReasonLatencyLimit {
		t.Fatalf("over-limit switch transition = %+v/%t", tr, ok)
	}
	// Capacity changes the published set, not the scan timestamp. A temporarily
	// published direct-only candidate set selects direct; restoring the full set
	// brings the fastest transit path back.
	clock.Advance(time.Second)
	policy.NodeAccessLandings[0].Paths = []domain.NodeAccessPath{direct}
	m.SetPolicy(policy)
	testSetPathSamples(m, map[string]pathSample{direct.Tag: freshSampleAt(50, clock.now)})
	assertRoute(direct.Tag, 50)
	policy.NodeAccessLandings[0].Paths = []domain.NodeAccessPath{direct, backup, primary}
	m.SetPolicy(policy)
	setHealth(20, 81, 50)
	// Restoring the transit candidates keeps the current direct path while it
	// stays within the strictest limit (no forced failback on a capacity change).
	assertRoute(direct.Tag, 50)
	// Once the direct path exceeds the limit, the fastest transit path wins.
	setHealth(20, 81, 100)
	assertRoute(primary.Tag, 20)
}

func TestRuntimeRelaySelectionUsesMeasuredSamplesAndLandingHealth(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via, direct := testPath(l, "nk_a", l), testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	m, _, _ := setupNodeAccessRuntime(t, p, Options{})
	// Measured faster relay wins over the slower measured direct path.
	testSetPathSamples(m, map[string]pathSample{via.Tag: candidateHealth(10), direct.Tag: candidateHealth(300)})
	if d, err := m.Decide(3, ""); err != nil || d.Tag != via.Tag {
		t.Fatalf("measured faster relay decision = %+v, %v; want relay", d, err)
	}
	// An unusable landing node gates every path, including the measured relay.
	m.SetHealth(domain.HealthIndex{l: downHealth(time.Now())})
	if d, err := m.Decide(3, ""); err == nil {
		t.Fatalf("down landing routed %+v", d)
	}
}

func TestRuntimePathSampleComesFromLatestPolicySnapshot(t *testing.T) {
	clock := &nodeAccessClock{now: time.Unix(17000, 0).UTC()}
	l := domain.NodeKey("nk_l")
	via, direct := testPath(l, "nk_a", l), testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: clock.Now})
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(40, clock.now), direct.Tag: freshSampleAt(100, clock.now)})
	if view := m.NodeAccessRuntimeView(l); view.CurrentTag != via.Tag {
		t.Fatalf("initial prediction = %+v, want the faster transit %s", view, via.Tag)
	}
	// A newer policy snapshot replaces the path samples; the slower sampled
	// transit then loses to the direct path.
	clock.Advance(time.Second)
	next := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	m.SetPolicy(next)
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(200, clock.now), direct.Tag: freshSampleAt(100, clock.now)})
	if view := m.NodeAccessRuntimeView(l); view.CurrentTag != direct.Tag {
		t.Fatalf("latest sample did not replace the older one: %+v, want direct %s", view, direct.Tag)
	}
}

func TestPolicyRepublishReplacesPathSamplesWholesale(t *testing.T) {
	clock := &nodeAccessClock{now: time.Unix(18000, 0).UTC()}
	key := domain.NodeKey("nk_l")
	via, direct := testPath(key, "nk_a", key), testPath(key, key)
	m, _, _ := setupNodeAccessRuntime(t, nodeAccessPolicy(key, []domain.NodeAccessPath{via, direct}), Options{Now: clock.Now})
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(35, clock.now), direct.Tag: freshSampleAt(200, clock.now)})
	if view := m.NodeAccessRuntimeView(key); view.CurrentTag != via.Tag {
		t.Fatalf("initial prediction = %q, want %q", view.CurrentTag, via.Tag)
	}
	// A newer snapshot with a faster direct path replaces both samples.
	clock.Advance(time.Second)
	m.SetPolicy(nodeAccessPolicy(key, []domain.NodeAccessPath{via, direct}))
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(120, clock.now), direct.Tag: freshSampleAt(50, clock.now), "retired": freshSampleAt(1, clock.now)})
	if view := m.NodeAccessRuntimeView(key); view.CurrentTag != direct.Tag {
		t.Fatalf("new snapshot prediction = %q, want direct %q", view.CurrentTag, direct.Tag)
	}
	if _, ok := findNodeAccessPath(m.Policy().NodeAccessLandings[0].Paths, "retired"); ok {
		t.Fatal("a sample for a removed tag resurrected a path")
	}
	// Republishing an older complete snapshot replaces the samples wholesale
	// (there is no per-key merge of the removed path-health index).
	m.SetPolicy(nodeAccessPolicy(key, []domain.NodeAccessPath{via, direct}))
	testSetPathSamples(m, map[string]pathSample{via.Tag: freshSampleAt(35, clock.now), direct.Tag: freshSampleAt(200, clock.now)})
	if view := m.NodeAccessRuntimeView(key); view.CurrentTag != via.Tag {
		t.Fatalf("republished snapshot prediction = %q, want %q", view.CurrentTag, via.Tag)
	}
}
