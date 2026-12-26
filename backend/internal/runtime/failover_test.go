package runtime

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// failoverNodeConfigs are the three test nodes with outbounds the failover
// tests can dial.
func failoverNodeConfigs() []domain.NodeConfig {
	return []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
		testNode("nk_c", "socks", "127.0.0.3", 1082),
	}
}

// candidateHealthAt is candidateHealth with a controllable sample timestamp.
func candidateHealthAt(ewma float64, at time.Time) domain.ChainCandidateHealth {
	lat := int64(ewma)
	return domain.ChainCandidateHealth{
		State:        domain.HealthHealthy,
		LatencyMS:    &lat,
		EWMAms:       ewma,
		P95ms:        ewma,
		SampleCount:  10,
		SuccessCount: 10,
		Source:       "active",
		CheckedAt:    &at,
		UpdatedAt:    at,
	}
}

// failoverSpecifyPolicy is one custom specify entry with an account bound to
// target. failover nil keeps the entry strictly fixed.
func failoverSpecifyPolicy(target domain.NodeKey, failover *domain.EntryFailover) domain.PolicySnapshot {
	nodes := []domain.NodeRoute{
		{Key: "nk_a", Protocol: "socks"},
		{Key: "nk_b", Protocol: "socks"},
	}
	return domain.PolicySnapshot{
		Nodes: nodes,
		Entries: []domain.Entry{{
			ID: 5, Enabled: true, Mode: domain.EntryModeSpecify, Failover: failover,
		}},
		Accounts: []domain.Account{{
			ID: 1, EntryID: 5, Username: "alice", Enabled: true,
			Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: target},
		}},
	}
}

// TestEffectivePathsDirectUsableAndFreshLatency pins the direct half of the
// effective-path observation: usable health + outbound gives Known/Usable, the
// latency gate input is the direct health latency only while the sample is not
// stale and is within the health sample TTL, and an unknown health state is
// still usable.
func TestEffectivePathsDirectUsableAndFreshLatency(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	clock := &nodeChainClock{now: base}
	p := domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: 1, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate}},
		Nodes: []domain.NodeRoute{
			{Key: "nk_a", Protocol: "socks"},
			{Key: "nk_b", Protocol: "socks"},
			{Key: "nk_c", Protocol: "socks"},
			{Key: "nk_off", Protocol: "socks", Disabled: true},
		},
	}
	nodes := append(failoverNodeConfigs(), testNode("nk_off", "socks", "127.0.0.4", 1083))
	m, _ := setupNodeChainRuntime(t, p, nodes, Options{Now: clock.Now})

	fast, slow := int64(120), int64(250)
	old := base.Add(-20 * time.Minute)
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, LatencyMS: &fast, CheckedAt: &base},
		"nk_b": {State: domain.HealthHealthy, LatencyMS: &slow, CheckedAt: &old},
		// nk_c has no health row: unknown health counts as usable.
	})
	eff := m.EffectivePaths()

	a, ok := eff["nk_a"]
	if !ok || !a.Known || !a.Usable || a.Managed {
		t.Fatalf("nk_a effective = %+v, want known usable direct", a)
	}
	if a.LatencyMS == nil || *a.LatencyMS != fast || !a.LatencyFresh || a.CheckedAt == nil || !a.CheckedAt.Equal(base) {
		t.Fatalf("nk_a latency = %+v, want fresh %d ms at %v", a, fast, base)
	}

	b := eff["nk_b"]
	if !b.Known || !b.Usable || b.LatencyFresh || b.LatencyMS != nil || b.CheckedAt != nil {
		t.Fatalf("nk_b effective = %+v, want usable with unknown latency (sample older than TTL)", b)
	}

	c := eff["nk_c"]
	if !c.Known || !c.Usable || c.LatencyFresh || c.LatencyMS != nil {
		t.Fatalf("nk_c effective = %+v, want usable unknown-health direct with unknown latency", c)
	}

	off := eff["nk_off"]
	if !off.Known || off.Usable {
		t.Fatalf("nk_off effective = %+v, want known unusable disabled node", off)
	}

	// The health sample TTL is configurable; widening it makes the older
	// sample fresh again.
	m.SetHealthSampleTTL(30 * time.Minute)
	b = m.EffectivePaths()["nk_b"]
	if !b.LatencyFresh || b.LatencyMS == nil || *b.LatencyMS != slow || b.CheckedAt == nil || !b.CheckedAt.Equal(old) {
		t.Fatalf("nk_b after TTL widening = %+v, want fresh %d ms", b, slow)
	}
	m.SetHealthSampleTTL(DefaultHealthSampleTTL)

	// A fresh timestamp flagged stale is not fresh latency evidence.
	stale := int64(90)
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, LatencyMS: &stale, CheckedAt: &base, Stale: true},
	})
	a = m.EffectivePaths()["nk_a"]
	if !a.Known || !a.Usable || a.LatencyFresh || a.LatencyMS != nil {
		t.Fatalf("stale nk_a effective = %+v, want usable without fresh latency", a)
	}

	// RoutingView publishes the same effective paths plus the generation.
	view := m.RoutingView()
	if view.Generation != m.ObservationGeneration() {
		t.Fatalf("view generation = %d, want %d", view.Generation, m.ObservationGeneration())
	}
	if view.Services == nil {
		t.Fatal("view services is nil, want the published (possibly empty) index")
	}
	if got := view.Effective["nk_a"]; !got.Known || !got.Usable {
		t.Fatalf("view effective nk_a = %+v, want the same usable observation", got)
	}
	if got := view.Effective["nk_off"]; !got.Known || got.Usable {
		t.Fatalf("view effective nk_off = %+v, want disabled known-unusable", got)
	}
}

// TestEffectivePathsDirectDownUsesManagedCandidate pins the managed half: a
// landing whose direct probe is down but whose managed node-access chain
// selects a fresh candidate reports Known/Usable/Managed with the path key and
// the candidate sample latency.
func TestEffectivePathsDirectDownUsesManagedCandidate(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	clock := &nodeChainClock{now: base}
	l := domain.NodeKey("nk_l")
	via := nodeChainCandidate(41, 0, l, "nk_a", l)
	direct := nodeChainCandidate(41, 1, l, l)
	p := nodeAccessPolicy(41, l, []domain.ChainCandidate{via, direct}, 0, nil, false)
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: clock.Now})

	m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
	m.SetPathHealth(domain.PathHealthIndex{
		via.PathKey:    candidateHealthAt(40, base),
		direct.PathKey: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3, CheckedAt: &base},
	})
	eff := m.EffectivePaths()

	ep := eff[l]
	if !ep.Known || !ep.Usable || !ep.Managed || ep.PathKey != via.PathKey {
		t.Fatalf("managed effective = %+v, want known usable managed %s", ep, via.PathKey)
	}
	if ep.LatencyMS == nil || *ep.LatencyMS != 40 || !ep.LatencyFresh || ep.CheckedAt == nil || !ep.CheckedAt.Equal(base) {
		t.Fatalf("managed latency = %+v, want fresh 40 ms at %v", ep, base)
	}

	// The other landings stay direct and unaffected.
	if got := eff["nk_a"]; !got.Known || !got.Usable || got.Managed {
		t.Fatalf("direct nk_a effective = %+v, want known usable direct", got)
	}
	// Computing the effective paths must not mutate node-access selection
	// state (the runtime view is read-only).
	if _, current := m.CurrentNodeChainPath(41); current {
		t.Fatal("effective-path computation mutated node-access selection state")
	}
}

// TestEffectivePathsWithoutActiveHandleAreUnknown pins missing evidence: with
// no active engine generation the outbound set is unavailable and no usable
// direct path can be confirmed; a disabled node stays a confirmed failure. With
// an active generation a node whose outbound tag is absent is a confirmed
// unusable direct path.
func TestEffectivePathsWithoutActiveHandleAreUnknown(t *testing.T) {
	p := domain.PolicySnapshot{Nodes: []domain.NodeRoute{
		{Key: "nk_a", Protocol: "socks"},
		{Key: "nk_off", Protocol: "socks", Disabled: true},
	}}
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	m.SetPolicy(p)
	m.SetHealth(domain.HealthIndex{"nk_a": {State: domain.HealthHealthy}})

	eff := m.EffectivePaths()
	if ep := eff["nk_a"]; ep.Known || ep.Usable {
		t.Fatalf("nk_a without active handle = %+v, want unknown/unusable", ep)
	}
	if ep := eff["nk_off"]; !ep.Known || ep.Usable {
		t.Fatalf("nk_off without active handle = %+v, want known unusable disabled", ep)
	}
	view := m.RoutingView()
	if view.Effective["nk_a"].Known || view.Effective["nk_off"].Usable {
		t.Fatalf("view effective without active handle = %+v", view.Effective)
	}

	p2 := domain.PolicySnapshot{Nodes: []domain.NodeRoute{{Key: "nk_a", Protocol: "socks"}, {Key: "nk_ghost", Protocol: "socks"}}}
	m.SetPolicy(p2)
	applyBase(t, m, "nk_a")
	eff = m.EffectivePaths()
	if ep := eff["nk_a"]; !ep.Known || !ep.Usable {
		t.Fatalf("nk_a with outbound = %+v, want known usable", ep)
	}
	if ep := eff["nk_ghost"]; !ep.Known || ep.Usable {
		t.Fatalf("nk_ghost without outbound = %+v, want known unusable", ep)
	}
}

// TestServiceIndexFiltersRandomAndStickyCandidates pins the required_services
// route gate: a fresh explicit pass is required, a stale or non-pass result
// excludes the node, and an entry without required services is unaffected.
func TestServiceIndexFiltersRandomAndStickyCandidates(t *testing.T) {
	p := domain.PolicySnapshot{
		Nodes: []domain.NodeRoute{
			{Key: "nk_a", Protocol: "socks", ExitIP: "203.0.113.1", ExitCountry: "jp"},
			{Key: "nk_b", Protocol: "socks", ExitIP: "203.0.113.2", ExitCountry: "jp"},
			{Key: "nk_stale", Protocol: "socks", ExitIP: "203.0.113.3", ExitCountry: "jp"},
		},
		Entries: []domain.Entry{
			{ID: 1, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate, Filter: domain.Filter{RequiredServices: []string{"anthropic"}}},
			{ID: 2, Enabled: true, Mode: domain.EntryModeSticky, Filter: domain.Filter{RequiredServices: []string{"anthropic"}}},
			{ID: 3, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate},
		},
	}
	nodes := []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
		testNode("nk_stale", "socks", "127.0.0.3", 1082),
	}
	m, _ := setupNodeChainRuntime(t, p, nodes, Options{})
	m.SetHealth(domain.HealthIndex{
		"nk_a":     {State: domain.HealthHealthy},
		"nk_b":     {State: domain.HealthHealthy},
		"nk_stale": {State: domain.HealthHealthy},
	})
	checkedAt := time.Now().UTC()
	services := domain.ServiceIndex{
		"nk_a":     {CheckedAt: checkedAt, ExitIP: "203.0.113.1", ExitCountry: "jp", Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass}},
		"nk_b":     {CheckedAt: checkedAt, ExitIP: "203.0.113.2", ExitCountry: "jp", Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityFail}},
		"nk_stale": {CheckedAt: checkedAt.Add(-domain.ReachabilityResultTTL - time.Second), ExitIP: "203.0.113.3", ExitCountry: "jp", Fresh: false, Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass}},
	}
	m.SetServices(services)

	// The caller mutates the map it published: the runtime copy is isolated.
	services["nk_a"] = domain.ServiceIndexEntry{Fresh: false}
	services["nk_b"] = domain.ServiceIndexEntry{Fresh: true, Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass}}

	for i := 0; i < 10; i++ {
		d, err := m.Decide(1, "")
		if err != nil {
			t.Fatalf("random service-gated decide %d: %v", i, err)
		}
		if d.Node != "nk_a" {
			t.Fatalf("random service-gated decide %d picked %q, want the only fresh pass nk_a", i, d.Node)
		}
	}
	for i := 0; i < 5; i++ {
		d, err := m.Decide(2, "bob")
		if err != nil {
			t.Fatalf("sticky service-gated decide %d: %v", i, err)
		}
		if d.Node != "nk_a" {
			t.Fatalf("sticky service-gated decide %d picked %q, want nk_a", i, d.Node)
		}
	}
	seen := map[domain.NodeKey]bool{}
	for i := 0; i < 12; i++ {
		d, err := m.Decide(3, "")
		if err != nil {
			t.Fatalf("unfiltered decide %d: %v", i, err)
		}
		seen[d.Node] = true
	}
	if !seen["nk_a"] || !seen["nk_b"] || !seen["nk_stale"] {
		t.Fatalf("entry without required_services was filtered by the service index: %v", seen)
	}
}

// TestSpecifyFailoverGateBlocksBeforeDialing pins the dial gate: wait/deny
// blocks a failover-managed specify target before any dial or forwarded data,
// the error carries the gate detail, and an allow gate dials the committed
// target. The notifier is consulted once per blocked decision and not at all
// when the gate allows.
func TestSpecifyFailoverGateBlocksBeforeDialing(t *testing.T) {
	p := failoverSpecifyPolicy("nk_a", &domain.EntryFailover{RankBy: domain.FailoverRankLatency})
	m, b := setupNodeChainRuntime(t, p, failoverNodeConfigs(), Options{})
	eng := b.lastEngine()
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy},
		"nk_b": {State: domain.HealthHealthy},
	})
	notified := 0
	m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
		notified++
		return false
	})

	for _, status := range []domain.AccountGateStatus{domain.AccountGateWait, domain.AccountGateDeny} {
		detail := "gate " + string(status)
		m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{
			{EntryID: 5, Username: "alice"}: {Status: status, Detail: detail},
		})
		conn, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443)
		if conn != nil {
			_ = conn.Close()
		}
		if codeOf(err) != app.CodeTargetUnavailable {
			t.Fatalf("%s gate code = %q, err = %v", status, codeOf(err), err)
		}
		if !strings.Contains(err.Error(), detail) {
			t.Fatalf("%s gate error = %v, want detail %q", status, err, detail)
		}
		if calls := eng.callsCopy(); len(calls) != 0 {
			t.Fatalf("%s gate dialed before the decision succeeded: %+v", status, calls)
		}
	}
	if notified != 2 {
		t.Fatalf("notifier calls = %d, want one per blocked decision", notified)
	}

	notified = 0
	m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{
		{EntryID: 5, Username: "alice"}: {Status: domain.AccountGateAllow},
	})
	conn, route, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("allow gate dial: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != "nk_a" || route.Tag != NodeTag("nk_a") {
		t.Fatalf("allow gate route = %+v, want committed nk_a", route)
	}
	calls := eng.callsCopy()
	if len(calls) != 1 || calls[0].Tag != NodeTag("nk_a") {
		t.Fatalf("allow gate dials = %+v, want exactly nk_a", calls)
	}
	if notified != 0 {
		t.Fatalf("notifier called %d times for an allowed gate", notified)
	}
}

// TestSpecifyWithoutFailoverIgnoresGate pins the strict-fixed paths: a specify
// entry without a failover policy, a system specify entry, and a chain target
// on a failover-enabled entry all ignore published gates, never consult the
// notifier, and dial their committed target.
func TestSpecifyWithoutFailoverIgnoresGate(t *testing.T) {
	chainID := int64(9)
	p := domain.PolicySnapshot{
		Nodes: []domain.NodeRoute{
			{Key: "nk_a", Protocol: "socks"},
			{Key: "nk_b", Protocol: "socks"},
		},
		Chains: []domain.Chain{{ID: chainID, Enabled: true, Hops: []domain.NodeKey{"nk_a", "nk_b"}}},
		Entries: []domain.Entry{
			{ID: 6, Enabled: true, Mode: domain.EntryModeSpecify},
			{ID: 7, Enabled: true, Mode: domain.EntryModeSpecify, Failover: &domain.EntryFailover{}},
			{ID: 8, Enabled: true, Mode: domain.EntryModeSpecify, SystemSlot: domain.SystemSlotLowLatency},
		},
		Accounts: []domain.Account{
			{ID: 1, EntryID: 6, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_a"}},
			{ID: 2, EntryID: 7, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &chainID}},
			{ID: 3, EntryID: 8, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_a"}},
		},
	}
	m, _ := setupNodeChainRuntime(t, p, failoverNodeConfigs(), Options{})
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy},
		"nk_b": {State: domain.HealthHealthy},
	})
	notified := 0
	m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
		notified++
		return true
	})
	m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{
		{EntryID: 6, Username: "alice"}: {Status: domain.AccountGateDeny, Detail: "denied"},
		{EntryID: 7, Username: "alice"}: {Status: domain.AccountGateDeny, Detail: "denied"},
		{EntryID: 8, Username: "alice"}: {Status: domain.AccountGateDeny, Detail: "denied"},
	})

	for _, tc := range []struct {
		name    string
		entryID int64
		wantTag string
		wantKey domain.NodeKey
	}{
		{"non-failover specify", 6, NodeTag("nk_a"), "nk_a"},
		{"failover specify chain target", 7, "c:9:1", "nk_b"},
		{"system specify", 8, NodeTag("nk_a"), "nk_a"},
	} {
		conn, route, err := m.DialWithRoute(context.Background(), tc.entryID, "alice", "tcp", "example.test", 443)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		_ = conn.Close()
		if route.Tag != tc.wantTag || route.NodeKey != tc.wantKey {
			t.Fatalf("%s route = %+v, want tag %s node %s (gate must be ignored)", tc.name, route, tc.wantTag, tc.wantKey)
		}
	}
	if notified != 0 {
		t.Fatalf("notifier called %d times for non-failover/chain/system targets", notified)
	}
}

// TestFailoverNotifierRetryRoutesCommittedTarget pins the one-retry contract:
// when the committed target is gated or unusable, the notifier runs once and
// a policy/gate update inside the callback is seen by the single re-decision,
// which routes the new committed target without any dial of the old one.
func TestFailoverNotifierRetryRoutesCommittedTarget(t *testing.T) {
	t.Run("gate update inside callback", func(t *testing.T) {
		p := failoverSpecifyPolicy("nk_a", &domain.EntryFailover{})
		m, b := setupNodeChainRuntime(t, p, failoverNodeConfigs(), Options{})
		eng := b.lastEngine()
		m.SetHealth(domain.HealthIndex{
			"nk_a": {State: domain.HealthHealthy},
			"nk_b": {State: domain.HealthHealthy},
		})
		m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{
			{EntryID: 5, Username: "alice"}: {Status: domain.AccountGateWait, Detail: "retesting"},
		})
		notified := 0
		m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
			notified++
			// The allocator commits a new binding and allows the gate from
			// inside the callback; no runtime lock is held here.
			m.SetPolicy(failoverSpecifyPolicy("nk_b", &domain.EntryFailover{}))
			m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{
				{EntryID: 5, Username: "alice"}: {Status: domain.AccountGateAllow},
			})
			return true
		})

		conn, route, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443)
		if err != nil {
			t.Fatalf("retried dial: %v", err)
		}
		_ = conn.Close()
		if route.NodeKey != "nk_b" || route.Tag != NodeTag("nk_b") {
			t.Fatalf("retried route = %+v, want the committed nk_b", route)
		}
		calls := eng.callsCopy()
		if len(calls) != 1 || calls[0].Tag != NodeTag("nk_b") {
			t.Fatalf("dials = %+v, want exactly the new target nk_b (old target never dialed)", calls)
		}
		if notified != 1 {
			t.Fatalf("notifier calls = %d, want exactly 1", notified)
		}
	})

	t.Run("unusable path update inside callback", func(t *testing.T) {
		p := failoverSpecifyPolicy("nk_a", &domain.EntryFailover{})
		m, b := setupNodeChainRuntime(t, p, failoverNodeConfigs(), Options{})
		eng := b.lastEngine()
		m.SetHealth(domain.HealthIndex{
			"nk_a": {State: domain.HealthDown},
			"nk_b": {State: domain.HealthHealthy},
		})
		notified := 0
		m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
			notified++
			m.SetPolicy(failoverSpecifyPolicy("nk_b", &domain.EntryFailover{}))
			return true
		})

		d, err := m.Decide(5, "alice")
		if err != nil {
			t.Fatalf("retried decide: %v", err)
		}
		if d.Node != "nk_b" || d.Tag != NodeTag("nk_b") {
			t.Fatalf("retried decision = %+v, want the committed nk_b", d)
		}
		if notified != 1 {
			t.Fatalf("notifier calls = %d, want exactly 1", notified)
		}
		if calls := eng.callsCopy(); len(calls) != 0 {
			t.Fatalf("Decide dialed: %+v", calls)
		}
	})

	t.Run("still blocked after retry", func(t *testing.T) {
		p := failoverSpecifyPolicy("nk_a", &domain.EntryFailover{})
		m, b := setupNodeChainRuntime(t, p, failoverNodeConfigs(), Options{})
		eng := b.lastEngine()
		m.SetHealth(domain.HealthIndex{
			"nk_a": {State: domain.HealthDown},
			"nk_b": {State: domain.HealthHealthy},
		})
		notified := 0
		m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
			notified++
			return true // claims it may retry, but leaves the state blocked
		})

		_, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443)
		if codeOf(err) != app.CodeTargetUnavailable {
			t.Fatalf("still-blocked code = %q, err = %v", codeOf(err), err)
		}
		if !strings.Contains(err.Error(), "target node unavailable") {
			t.Fatalf("still-blocked error = %v, want target node unavailable", err)
		}
		if notified != 1 {
			t.Fatalf("notifier calls = %d, want exactly 1 (never loop)", notified)
		}
		if calls := eng.callsCopy(); len(calls) != 0 {
			t.Fatalf("still-blocked dialed: %+v", calls)
		}
	})
}

// TestFailoverNotifierFalseReturnsTargetUnavailable pins the refusal: a
// notifier that reports no new binding leaves the decision unavailable with the
// gate detail (for a gate) or "target node unavailable" (for a bad path), and
// nothing is dialed.
func TestFailoverNotifierFalseReturnsTargetUnavailable(t *testing.T) {
	t.Run("gate blocked", func(t *testing.T) {
		p := failoverSpecifyPolicy("nk_a", &domain.EntryFailover{})
		m, b := setupNodeChainRuntime(t, p, failoverNodeConfigs(), Options{})
		eng := b.lastEngine()
		m.SetHealth(domain.HealthIndex{
			"nk_a": {State: domain.HealthHealthy},
			"nk_b": {State: domain.HealthHealthy},
		})
		m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{
			{EntryID: 5, Username: "alice"}: {Status: domain.AccountGateDeny, Detail: "no replacement ready"},
		})
		notified := 0
		m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
			notified++
			return false
		})
		_, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443)
		if codeOf(err) != app.CodeTargetUnavailable {
			t.Fatalf("gate code = %q, err = %v", codeOf(err), err)
		}
		if !strings.Contains(err.Error(), "no replacement ready") {
			t.Fatalf("gate error = %v, want the gate detail", err)
		}
		if notified != 1 {
			t.Fatalf("notifier calls = %d, want 1", notified)
		}
		if calls := eng.callsCopy(); len(calls) != 0 {
			t.Fatalf("gate-blocked dialed: %+v", calls)
		}
	})

	t.Run("target path unusable", func(t *testing.T) {
		p := failoverSpecifyPolicy("nk_a", &domain.EntryFailover{})
		m, b := setupNodeChainRuntime(t, p, failoverNodeConfigs(), Options{})
		eng := b.lastEngine()
		m.SetHealth(domain.HealthIndex{
			"nk_a": {State: domain.HealthDown},
			"nk_b": {State: domain.HealthHealthy},
		})
		notified := 0
		m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
			notified++
			return false
		})
		_, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443)
		if codeOf(err) != app.CodeTargetUnavailable {
			t.Fatalf("target code = %q, err = %v", codeOf(err), err)
		}
		if !strings.Contains(err.Error(), "target node unavailable") {
			t.Fatalf("target error = %v, want target node unavailable", err)
		}
		if notified != 1 {
			t.Fatalf("notifier calls = %d, want 1", notified)
		}
		if calls := eng.callsCopy(); len(calls) != 0 {
			t.Fatalf("unusable target dialed: %+v", calls)
		}
	})
}

// TestObservationGenerationIncrementsOnPublications pins the generation
// counter the failover allocator compares against its candidate snapshot: every
// publication kind and a successful active-engine switch advance it, and the
// routing view reports the current value.
func TestObservationGenerationIncrementsOnPublications(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	clock := &nodeChainClock{now: base}
	p := failoverSpecifyPolicy("nk_a", &domain.EntryFailover{})
	m, _ := setupNodeChainRuntime(t, p, failoverNodeConfigs(), Options{Now: clock.Now})

	gen := m.ObservationGeneration()
	bump := func(name string) {
		t.Helper()
		next := m.ObservationGeneration()
		if next <= gen {
			t.Fatalf("%s did not advance the observation generation: %d -> %d", name, gen, next)
		}
		gen = next
	}

	m.SetPolicy(p)
	bump("SetPolicy")
	m.SetHealth(domain.HealthIndex{"nk_a": {State: domain.HealthHealthy}})
	bump("SetHealth")
	m.SetQuality(domain.QualityIndex{"nk_a": domain.NodeTierHigh})
	bump("SetQuality")
	m.SetPathHealth(domain.PathHealthIndex{"pk": candidateHealthAt(40, base)})
	bump("SetPathHealth")
	m.UpdatePathHealth(domain.PathHealthIndex{"pk2": candidateHealthAt(60, base)})
	bump("UpdatePathHealth")
	m.SetServices(domain.ServiceIndex{})
	bump("SetServices")
	m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{})
	bump("SetAccountGates")

	// A successful active-engine switch (a different spec hash is required; a
	// same-hash Apply is a no-op).
	if _, err := m.Apply(context.Background(), testSpec("nk_a")); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	bump("Apply")

	if view := m.RoutingView(); view.Generation != m.ObservationGeneration() {
		t.Fatalf("view generation = %d, want current %d", view.Generation, m.ObservationGeneration())
	}
}

// TestObservationGenerationBumpsOnNodeAccessSelectionChange pins the
// selection-state publication: the first decision that establishes a managed
// path advances the generation, while a later decision that keeps the same
// selection does not.
func TestObservationGenerationBumpsOnNodeAccessSelectionChange(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	clock := &nodeChainClock{now: base}
	l := domain.NodeKey("nk_l")
	via := nodeChainCandidate(41, 0, l, "nk_a", l)
	direct := nodeChainCandidate(41, 1, l, l)
	p := nodeAccessPolicy(41, l, []domain.ChainCandidate{via, direct}, 0, nil, false)
	m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: clock.Now})
	m.SetHealth(domain.HealthIndex{l: {State: domain.HealthDown}})
	m.SetPathHealth(domain.PathHealthIndex{
		via.PathKey:    candidateHealthAt(40, base),
		direct.PathKey: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3, CheckedAt: &base},
	})

	before := m.ObservationGeneration()
	conn, route, err := m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("first decision: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != l || route.PathKey != via.PathKey {
		t.Fatalf("first decision route = %+v, want managed %s", route, via.PathKey)
	}
	if after := m.ObservationGeneration(); after <= before {
		t.Fatalf("selection change did not advance the generation: %d -> %d", before, after)
	}

	before = m.ObservationGeneration()
	conn, route, err = m.DialWithRoute(context.Background(), 3, "", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("second decision: %v", err)
	}
	_ = conn.Close()
	if route.PathKey != via.PathKey {
		t.Fatalf("second decision route = %+v, want kept %s", route, via.PathKey)
	}
	if after := m.ObservationGeneration(); after != before {
		t.Fatalf("unchanged selection advanced the generation: %d -> %d", before, after)
	}
}
