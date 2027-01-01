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
	m.SetPathHealth(domain.PathHealthIndex{direct.Tag: candidateHealth(100), viaA.Tag: candidateHealth(40)})
	if d, err := m.Decide(2, "alice"); err != nil || d.Tag != tagA {
		t.Fatalf("initial decision = %+v, %v; want %s", d, err, tagA)
	}
	p2 := nodeAccessPolicy(l, []domain.NodeAccessPath{direct, viaB})
	stamp := time.Now().UTC()
	p2.NodeAccessLandings[0].PathsUpdatedAt = &stamp
	p2.Nodes[0].Disabled = true // transit A disabled in the new policy
	m.SetPolicy(p2)
	m.SetPathHealth(domain.PathHealthIndex{direct.Tag: candidateHealth(100), viaB.Tag: candidateHealth(40)})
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

	// Once the new generation builds p:B/L, [B, L] is ready and both routing
	// and probing dial p:B/L. Clear the queued debounce request (the test
	// applied the same spec synchronously) so Pending reflects the new generation.
	if _, err := m.Apply(ctx, spec); err != nil {
		t.Fatal(err)
	}
	m.wantMu.Lock()
	m.want = nil
	m.wantMu.Unlock()
	m.reconcilePending.Store(false)
	conn, r, err = m.DialWithRoute(ctx, 2, "alice", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("rebuilt dial: %v", err)
	}
	_ = conn.Close()
	if !r.Managed || r.Tag != tagB {
		t.Fatalf("rebuilt route = %+v, want managed viaB %s", r, tagB)
	}
	newCalls := b.lastEngine().callsCopy()
	if len(newCalls) == 0 || newCalls[len(newCalls)-1].Tag != tagB {
		t.Fatalf("rebuilt dial calls = %+v, want last dialed tag %s", newCalls, tagB)
	}
	view = m.NodeAccessRuntimeView(l)
	if view.Pending || !view.CandidateReady[viaB.Tag] {
		t.Fatalf("rebuilt view = %+v, want not pending and viaB ready", view)
	}
	c, perr := m.DialTag(ctx, tagB, "tcp", "example.test", 443)
	if perr != nil {
		t.Fatalf("rebuilt candidate probe: %v", perr)
	}
	_ = c.Close()
}

// TestNodeAccessAgedSamplesRequireRecentSuccess covers the shared freshness
// rule across ordinary modes and the explicit stale control: a 7-day-old
// healthy sample (not flagged stale) cannot recover a down landing, a flagged
// stale sample is rejected, a failed probe after an old EWMA is rejected, and
// only a fresh successful sample works.
func TestNodeAccessAgedSamplesRequireRecentSuccess(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	p.NodeAccessSampleTTL = 3 * time.Minute
	modes := []struct {
		name string
		set  func(*domain.NodeAccessPathHealth, time.Time)
		ok   bool
	}{
		{"fresh", func(h *domain.NodeAccessPathHealth, now time.Time) { h.CheckedAt = &now; h.UpdatedAt = now }, true},
		{"week-old", func(h *domain.NodeAccessPathHealth, now time.Time) {
			old := now.Add(-7 * 24 * time.Hour)
			h.CheckedAt = &old
			h.UpdatedAt = old
		}, false},
		{"week-old-flagged", func(h *domain.NodeAccessPathHealth, now time.Time) {
			old := now.Add(-7 * 24 * time.Hour)
			h.CheckedAt = &old
			h.Stale = true
		}, false},
		{"failed-after-old-ewma", func(h *domain.NodeAccessPathHealth, now time.Time) {
			h.State = domain.HealthDegraded
			h.FailureCount = 1
			h.ConsecutiveFailures = 1
			h.CheckedAt = &now
		}, false},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			m, _, _ := setupNodeAccessRuntime(t, p, Options{})
			m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
			h := candidateHealth(40)
			tc.set(&h, time.Now().UTC())
			m.SetPathHealth(domain.PathHealthIndex{
				via.Tag:    h,
				direct.Tag: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3},
			})
			for _, dc := range []struct {
				entry int64
				user  string
			}{{2, "alice"}, {3, ""}, {4, "bob"}} {
				conn, route, err := m.DialWithRoute(context.Background(), dc.entry, dc.user, "tcp", "example.test", 443)
				if err == nil {
					_ = conn.Close()
				}
				if (err == nil) != tc.ok {
					t.Fatalf("entry %d route=%+v err=%v, fresh-success allowed=%v", dc.entry, route, err, tc.ok)
				}
			}
		})
	}
}

// TestNodeAccessAgedDirectDoesNotWinSelection verifies the same freshness rule
// with scan rankings: when direct is rank one, its expired sample prevents
// selection; a fresh rank-one direct sample takes precedence.
func TestNodeAccessAgedDirectDoesNotWinSelection(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	direct.ScanRank, via.ScanRank = 1, 2
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	p.NodeAccessSampleTTL = time.Hour
	now := time.Now().UTC()

	m, _, _ := setupNodeAccessRuntime(t, p, Options{})
	old := now.Add(-24 * time.Hour)
	aged := candidateHealth(10)
	aged.CheckedAt = &old
	aged.UpdatedAt = old
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(120), direct.Tag: aged})
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" {
		t.Fatalf("aged direct won over fresh transit: route=%+v", route)
	}

	m2, _, _ := setupNodeAccessRuntime(t, p, Options{})
	m2.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(120), direct.Tag: candidateHealth(10)})
	conn, route, err = m2.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "n:nk_l" {
		t.Fatalf("fresh faster direct lost: route=%+v", route)
	}
}

func TestColdStartRefusalDoesNotCreateTrafficDemand(t *testing.T) {
	l := domain.NodeKey("nk_l")
	p := nodeAccessPolicy("", nil)

	m, _, _ := setupNodeAccessRuntime(t, p, Options{Debounce: time.Hour})
	m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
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
	m2.SetHealth(domain.HealthIndex{"nk_a": {State: domain.HealthHealthy}, l: {State: domain.HealthDown}})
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

func freshSampleAt(lat int64, at time.Time) domain.NodeAccessPathHealth {
	return domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: float64(lat), P95ms: float64(lat),
		SampleCount: 2, SuccessCount: 2, Source: "active", CheckedAt: &at, UpdatedAt: at,
	}
}

// TestNodeAccessSampleTTLWindowAndZeroNoExpiry verifies both explicit positive
// TTL behavior and the production scan-only configuration (TTL <= 0), where
// samples never expire by age and stay selectable until the next measurement.
func TestNodeAccessSampleTTLWindowAndZeroNoExpiry(t *testing.T) {
	base := time.Unix(10000, 0).UTC()
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	down := domain.NodeAccessPathHealth{State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3, CheckedAt: &base}

	cases := []struct {
		name string
		tier domain.NodeTier
		ttl  time.Duration
	}{
		{"T1", domain.NodeTierHigh, 180 * time.Second},
		{"T2", domain.NodeTierNormal, 900 * time.Second},
		{"managed T3 scheduled T2", domain.NodeTierBad, 900 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pt := p
			pt.NodeAccessSampleTTL = tc.ttl
			now := base
			m, _, _ := setupNodeAccessRuntime(t, pt, Options{Now: func() time.Time { return now }})
			m.SetQuality(domain.QualityIndex{l: tc.tier})
			m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
			m.SetPathHealth(domain.PathHealthIndex{via.Tag: freshSampleAt(40, base), direct.Tag: down})
			if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "p:nk_a/nk_l" {
				t.Fatalf("fresh prediction = %q, want %q", view.CurrentTag, "p:nk_a/nk_l")
			}
			now = base.Add(tc.ttl - 10*time.Second)
			if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "p:nk_a/nk_l" {
				t.Fatalf("at %v (< TTL) prediction = %q, want %q", tc.ttl-10*time.Second, view.CurrentTag, "p:nk_a/nk_l")
			}
			now = base.Add(tc.ttl + 10*time.Second)
			if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "" {
				t.Fatalf("at %v (> TTL) prediction = %q, want empty (sample expired)", tc.ttl+10*time.Second, view.CurrentTag)
			}
			if conn, _, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443); err == nil {
				_ = conn.Close()
				t.Fatalf("down landing accepted after sample TTL %v expired", tc.ttl)
			}
			if cur, ok := m.CurrentNodeAccessPath(l); ok || cur != "" {
				t.Fatalf("read-only view mutated selection state: %q/%v", cur, ok)
			}
		})
	}

	t.Run("zero TTL never expires by age", func(t *testing.T) {
		now := base
		m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
		m.SetQuality(domain.QualityIndex{l: domain.NodeTierNormal})
		m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
		m.SetPathHealth(domain.PathHealthIndex{via.Tag: freshSampleAt(40, base), direct.Tag: down})
		now = base.Add(7 * 24 * time.Hour)
		if view := m.NodeAccessRuntimeView(l); view.CurrentTag != "p:nk_a/nk_l" {
			t.Fatalf("zero-TTL prediction after 7 days = %q, want transit", view.CurrentTag)
		}
		ep := m.EffectivePaths()[l]
		if !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != 40 {
			t.Fatalf("zero-TTL effective path latency must stay fresh: %+v", ep)
		}
		conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
		if err != nil || route.Tag != "p:nk_a/nk_l" {
			t.Fatalf("zero-TTL dial = %q, %v", route.Tag, err)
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
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(100)})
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
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: freshSampleAt(40, base), direct.Tag: freshSampleAt(60, base)})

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
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: freshSampleAt(40, now), direct.Tag: freshSampleAt(10, now)})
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
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: freshSampleAt(100, now), direct.Tag: freshSampleAt(10, now)})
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

// TestNodeAccessRuntimeViewPredictsExpiredTransitAsDirect is the exact
// expired-transit boundary: the landing stays healthy, a fresh direct sample
// exists and the transit sample has crossed its T2 900s validity. The view
// must report direct (not last transit), without switching state; the dial
// follows it.
func TestNodeAccessRuntimeViewPredictsExpiredTransitAsDirect(t *testing.T) {
	ctx := context.Background()
	l := domain.NodeKey("nk_l")
	via := testPath(l, "nk_a", l)
	direct := testPath(l, l)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	p.NodeAccessSampleTTL = 900 * time.Second
	base := time.Unix(14000, 0).UTC()
	now := base
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
	m.SetQuality(domain.QualityIndex{l: domain.NodeTierNormal})
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: freshSampleAt(40, base), direct.Tag: freshSampleAt(280, base)})
	conn, route, err := m.DialWithRoute(ctx, 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if route.Tag != "p:nk_a/nk_l" {
		t.Fatalf("initial dial = %q, want transit", route.Tag)
	}
	now = base.Add(910 * time.Second) // transit sample is 10s past its 900s T2 TTL
	// The old demand itself is past its 15m TTL at this clock; the view must
	// not record a fresh demand entry while predicting the next path.
	demandBeforeView := m.LandingDemand()
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: freshSampleAt(40, base), direct.Tag: freshSampleAt(280, now)})
	view := m.NodeAccessRuntimeView(l)
	if view.CurrentTag != "n:nk_l" {
		t.Fatalf("expired transit prediction = %q, want direct n:nk_l", view.CurrentTag)
	}
	if cur, _ := m.CurrentNodeAccessPath(l); cur != "p:nk_a/nk_l" {
		t.Fatalf("view mutated stored selection to %q, want transit %q", cur, "p:nk_a/nk_l")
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
	if route.Tag != "n:nk_l" {
		t.Fatalf("dialed tag %q != expected direct content tag n:nk_l (internal prediction %q)", route.Tag, view.CurrentTag)
	}
}

func TestRuntimeNodeAccessStrictestMatchingPortAndNextScan(t *testing.T) {
	clock := &nodeAccessClock{now: time.Unix(16000, 0).UTC()}
	landing := domain.NodeKey("nk_l")
	primary := testPath(landing, "nk_a", landing)
	backup := testPath(landing, "nk_b", landing)
	direct := testPath(landing, landing)
	primary.ScanRank, backup.ScanRank, direct.ScanRank = 1, 2, 3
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
		ha := freshSampleAt(a, clock.now)
		ha.EWMAms, ha.P95ms = 400, 400 // Never use historical telemetry as current latency.
		m.SetPathHealth(domain.PathHealthIndex{primary.Tag: ha, backup.Tag: freshSampleAt(b, clock.now), direct.Tag: freshSampleAt(d, clock.now)})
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
	setHealth(79, 40, 35)
	assertRoute(primary.Tag, 79)
	if tr, ok := m.EvaluateNodeAccessSelection(landing); !ok || tr.NewTag != primary.Tag {
		t.Fatalf("initial transition = %+v/%t", tr, ok)
	}
	clock.Advance(time.Second)
	setHealth(81, 80, 20)
	assertRoute(backup.Tag, 80)
	if tr, ok := m.EvaluateNodeAccessSelection(landing); !ok || tr.NewTag != backup.Tag || tr.Reason != nodeAccessReasonLatencyLimit {
		t.Fatalf("limit transition = %+v/%t", tr, ok)
	}
	clock.Advance(time.Second)
	setHealth(20, 80, 10)
	assertRoute(backup.Tag, 80) // Primary recovering does not force failback.
	clock.Advance(time.Second)
	newScan := clock.now
	policy.NodeAccessLandings[0].PathsUpdatedAt = &newScan
	m.SetPolicy(policy) // The next comparison can re-elect the same primary.
	assertRoute(primary.Tag, 20)
	if tr, ok := m.EvaluateNodeAccessSelection(landing); !ok || tr.Reason != nodeAccessReasonScanRank {
		t.Fatalf("new scan transition = %+v/%t", tr, ok)
	}
	// Capacity changes the published set, not the scan timestamp. Even a
	// healthy temporary direct route must yield to the restored ranking.
	policy.NodeAccessLandings[0].Paths = []domain.NodeAccessPath{direct}
	m.SetPolicy(policy)
	assertRoute(direct.Tag, 10)
	policy.NodeAccessLandings[0].Paths = []domain.NodeAccessPath{direct, backup, primary}
	m.SetPolicy(policy)
	assertRoute(primary.Tag, 20)
}

func TestRuntimeNeverDialsUnrankedRelay(t *testing.T) {
	l := domain.NodeKey("nk_l")
	via, direct := testPath(l, "nk_a", l), testPath(l, l)
	via.ScanRank, direct.ScanRank = 0, 0
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	m, _, _ := setupNodeAccessRuntime(t, p, Options{})
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(10), direct.Tag: candidateHealth(300)})
	if d, err := m.Decide(3, ""); err != nil || d.Tag != direct.Tag {
		t.Fatalf("before comparison decision = %+v, %v; want direct", d, err)
	}
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: candidateHealth(10), direct.Tag: {State: domain.HealthDown}})
	if d, err := m.Decide(3, ""); err == nil {
		t.Fatalf("unranked relay bypassed failed direct: %+v", d)
	}
}

func TestRuntimeUsesNewScanSampleOverOlderPathHealthIndex(t *testing.T) {
	clock := &nodeAccessClock{now: time.Unix(17000, 0).UTC()}
	l := domain.NodeKey("nk_l")
	via, direct := testPath(l, "nk_a", l), testPath(l, l)
	via.Health = freshSampleAt(40, clock.now)
	direct.Health = freshSampleAt(100, clock.now)
	p := nodeAccessPolicy(l, []domain.NodeAccessPath{via, direct})
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: clock.Now})
	old := clock.now.Add(-time.Second)
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: {State: domain.HealthDown, CheckedAt: &old}})
	if view := m.NodeAccessRuntimeView(l); view.CurrentTag != via.Tag {
		t.Fatalf("older retry evidence masked the newer persisted scan: %+v", view)
	}
	clock.Advance(time.Second)
	m.UpdatePathHealth(domain.PathHealthIndex{via.Tag: {State: domain.HealthDegraded, CheckedAt: &clock.now}})
	if view := m.NodeAccessRuntimeView(l); view.CurrentTag != direct.Tag {
		t.Fatalf("latest failure did not replace persisted scan evidence: %+v", view)
	}
}

func TestDelayedComparisonPublicationCannotUndoKeepalive(t *testing.T) {
	clock := &nodeAccessClock{now: time.Unix(18000, 0).UTC()}
	key := domain.NodeKey("nk_l")
	via, direct := testPath(key, "nk_a", key), testPath(key, key)
	m, _, _ := setupNodeAccessRuntime(t, nodeAccessPolicy(key, []domain.NodeAccessPath{via, direct}), Options{Now: clock.Now})
	scan := domain.PathHealthIndex{via.Tag: freshSampleAt(35, clock.now), direct.Tag: freshSampleAt(200, clock.now)}
	m.SetPathHealth(scan)
	clock.Advance(time.Second)
	m.UpdatePathHealth(domain.PathHealthIndex{via.Tag: freshSampleAt(120, clock.now), "retired": freshSampleAt(50, clock.now)})
	for _, publish := range []func(domain.PathHealthIndex){m.UpdatePathHealth, m.SetPathHealth} {
		publish(scan)
		if got := m.PathHealth()[via.Tag]; got.LatencyMS == nil || *got.LatencyMS != 120 {
			t.Fatalf("older batch replaced the new over-limit sample: %+v", got)
		}
	}
	if _, found := m.PathHealth()["retired"]; found {
		t.Fatal("full publication retained a removed path")
	}
}
