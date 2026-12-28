package runtime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func buildInput(policy domain.PolicySnapshot, nodes ...domain.NodeConfig) app.EngineInput {
	return app.EngineInput{Revision: "rev1", Policy: policy, Nodes: nodes}
}

func TestBuildSpecNodesChainsAndValidation(t *testing.T) {
	b := newFakeBuilder()
	b.validate = func(ob domain.OutboundSpec) error {
		if ob.Type == "skip" {
			return errors.New("bad outbound")
		}
		return nil
	}
	m := NewManager(b, Options{Debounce: time.Hour})
	defer func() { _ = m.Close() }()

	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{
			{ID: 1, Enabled: true},
			{ID: 2, Enabled: true},
		},
		Accounts: []domain.Account{
			{ID: 1, EntryID: 2, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_a"}},
		},
		Chains: []domain.Chain{
			// Enabled managed node-access chains are prebuilt; entries and
			// accounts cannot reference chains anymore.
			{ID: 7, Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_b", Managed: true, Candidates: []domain.ChainCandidate{
				{ChainID: 7, Slot: 0, Hops: []domain.NodeKey{"nk_a", "nk_b"}, PathKey: "p7", Active: true},
			}},
			// An unmanaged node chain is not built (only managed chains remain).
			{ID: 9, Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_b", Candidates: []domain.ChainCandidate{
				{ChainID: 9, Slot: 0, Hops: []domain.NodeKey{"nk_a", "nk_b"}, PathKey: "p9", Active: true},
			}},
		},
	}
	nodes := []domain.NodeConfig{
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
		testNode("nk_disabled", "socks", "127.0.0.3", 1082),
		testNode("nk_bad", "skip", "127.0.0.4", 1083),
	}
	nodes[2].Disabled = true

	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	if spec.BuilderVersion != "fake-builder/1" || spec.SingBoxVersion != "v1.14.9" {
		t.Fatalf("versions = %q %q", spec.BuilderVersion, spec.SingBoxVersion)
	}
	var tags []string
	byTag := map[string]domain.OutboundSpec{}
	for _, ob := range spec.Outbounds {
		tags = append(tags, ob.Tag)
		byTag[ob.Tag] = ob
	}
	want := []string{"ac:7:0:0", "ac:7:0:1", "n:nk_a", "n:nk_b"}
	if len(tags) != len(want) {
		t.Fatalf("tags = %v, want %v", tags, want)
	}
	for i := range want {
		if tags[i] != want[i] {
			t.Fatalf("tags = %v, want %v", tags, want)
		}
	}
	if _, ok := byTag["n:nk_disabled"]; ok {
		t.Fatal("disabled node included")
	}
	if _, ok := byTag["n:nk_bad"]; ok {
		t.Fatal("invalid node included")
	}
	if _, ok := byTag["ac:9:0:0"]; ok {
		t.Fatal("unmanaged node chain included")
	}

	a := byTag["n:nk_a"]
	if a.Type != "socks" || a.Server != "127.0.0.1" || a.ServerPort != 1080 {
		t.Fatalf("node outbound = %+v", a)
	}
	if _, has := a.Options["server"]; has {
		t.Fatal("server not stripped from options")
	}
	if _, has := a.Options["tag"]; has {
		t.Fatal("tag not stripped from options")
	}
	if a.Options["password"] != "secret" {
		t.Fatalf("options lost: %+v", a.Options)
	}
	hop0 := byTag["ac:7:0:0"]
	hop1 := byTag["ac:7:0:1"]
	if hop0.Detour != "" {
		t.Fatalf("hop0 detour = %q", hop0.Detour)
	}
	if hop1.Detour != "ac:7:0:0" || hop1.Server != "127.0.0.2" || hop1.ServerPort != 1081 {
		t.Fatalf("hop1 = %+v", hop1)
	}

	// Determinism: reversed input order must produce the same spec hash.
	revNodes := make([]domain.NodeConfig, len(nodes))
	for i := range nodes {
		revNodes[len(nodes)-1-i] = nodes[i]
	}
	spec2, err := m.BuildSpec(buildInput(policy, revNodes...))
	if err != nil {
		t.Fatal(err)
	}
	h1, _ := domain.EngineHash(spec)
	h2, _ := domain.EngineHash(spec2)
	if h1 != h2 {
		t.Fatalf("BuildSpec not deterministic: %s vs %s", h1, h2)
	}
}

func TestBuildSpecCanonicalVersionHash(t *testing.T) {
	policy := domain.PolicySnapshot{Nodes: []domain.NodeRoute{{Key: "nk_a", Protocol: "socks"}}}
	nodes := []domain.NodeConfig{testNode("nk_a", "socks", "127.0.0.1", 1080)}
	b1 := newFakeBuilder()
	m1 := NewManager(b1, Options{Debounce: time.Hour})
	defer func() { _ = m1.Close() }()
	s1, err := m1.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	h1, _ := domain.EngineHash(s1)

	b2 := newFakeBuilder()
	b2.singboxVersion = "v9.9.9"
	m2 := NewManager(b2, Options{Debounce: time.Hour})
	defer func() { _ = m2.Close() }()
	s2, err := m2.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatal(err)
	}
	h2, _ := domain.EngineHash(s2)
	if h1 == h2 {
		t.Fatal("hash does not include sing-box version")
	}
	if s2.SingBoxVersion != "v9.9.9" {
		t.Fatalf("singbox version = %q", s2.SingBoxVersion)
	}
}

func basePolicy() domain.PolicySnapshot {
	return domain.PolicySnapshot{
		Entries: []domain.Entry{
			{ID: 1, Enabled: true, Strategy: domain.StrategyRotate},
		},
		Nodes: []domain.NodeRoute{
			{Key: "nk_a", Protocol: "socks"},
			{Key: "nk_b", Protocol: "socks"},
			{Key: "nk_c", Protocol: "socks"},
		},
	}
}

func newTestManager(t *testing.T, b *fakeBuilder, opts Options) *Manager {
	t.Helper()
	if opts.Debounce == 0 {
		opts.Debounce = time.Hour
	}
	m := NewManager(b, opts)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func applyBase(t *testing.T, m *Manager, keys ...domain.NodeKey) {
	t.Helper()
	if len(keys) == 0 {
		keys = []domain.NodeKey{"nk_a", "nk_b", "nk_c"}
	}
	st, err := m.Apply(context.Background(), testSpec(keys...))
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if st.State != EngineStateReady {
		t.Fatalf("state = %q", st.State)
	}
}

func TestSetPolicyAndHealthNeverRebuild(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	m.SetPolicy(basePolicy())
	applyBase(t, m)
	if b.buildCount() != 1 {
		t.Fatalf("builds = %d", b.buildCount())
	}
	m.SetPolicy(basePolicy())
	m.SetHealth(domain.HealthIndex{"nk_a": {State: domain.HealthDown}})
	if b.buildCount() != 1 {
		t.Fatalf("policy/health change rebuilt engine: %d", b.buildCount())
	}
	// down node must be excluded from routing.
	var picks []domain.NodeKey
	for i := 0; i < 6; i++ {
		d, err := m.Decide(1, "")
		if err != nil {
			t.Fatal(err)
		}
		picks = append(picks, d.Node)
	}
	for _, k := range picks {
		if k == "nk_a" {
			t.Fatalf("down node selected: %v", picks)
		}
	}
	// HealthIndex is copied on Set: mutating the caller map later has no effect.
	h := domain.HealthIndex{"nk_a": {State: domain.HealthDown}}
	m.SetHealth(h)
	h["nk_a"] = domain.Health{State: domain.HealthHealthy}
	if m.Health()["nk_a"].State != domain.HealthDown {
		t.Fatal("health snapshot not isolated from caller mutation")
	}
}

func TestAuthLookups(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{Credentials: func(entryID int64, username string) (string, bool) {
		if entryID == 3 && username == "bob" {
			return "pw-bob", true
		}
		if entryID == 4 && username == "carol" {
			return "pw-carol", true
		}
		return "", false
	}})
	p := basePolicy()
	p.Entries = append(p.Entries,
		domain.Entry{ID: 2, Enabled: true},
		domain.Entry{ID: 3, Enabled: true},
		domain.Entry{ID: 4, Enabled: true},
		domain.Entry{ID: 5, Enabled: true},
		domain.Entry{ID: 6, Enabled: false},
	)
	p.Accounts = []domain.Account{
		{ID: 1, EntryID: 3, Username: "bob", Enabled: true},
		{ID: 2, EntryID: 3, Username: "disabled", Enabled: false},
		{ID: 3, EntryID: 4, Username: "carol", Enabled: true},
	}
	m.SetPolicy(p)

	for _, tc := range []struct {
		id          int64
		exists      bool
		hasAccounts bool
	}{
		{1, true, false},
		// An entry without accounts is anonymous: credentials are ignored and
		// auth is no longer required by entry mode.
		{2, true, false},
		{3, true, true},
		{4, true, true},
		{6, false, false},
		{99, false, false},
	} {
		exists, hasAccounts := m.EntryAuth(tc.id)
		if exists != tc.exists || hasAccounts != tc.hasAccounts {
			t.Errorf("EntryAuth(%d) = %v,%v want %v,%v", tc.id, exists, hasAccounts, tc.exists, tc.hasAccounts)
		}
	}
	if pw, ok := m.AccountPassword(3, "bob"); !ok || pw != "pw-bob" {
		t.Fatalf("bob password = %q,%v", pw, ok)
	}
	if _, ok := m.AccountPassword(3, "disabled"); ok {
		t.Fatal("disabled account accepted")
	}
	if _, ok := m.AccountPassword(3, "unknown"); ok {
		t.Fatal("unknown account accepted")
	}
	if _, ok := m.AccountPassword(2, "carol"); ok {
		t.Fatal("account allowed on wrong entry")
	}
	if pw, ok := m.AccountPassword(4, "carol"); !ok || pw != "pw-carol" {
		t.Fatalf("entry account lookup = %q,%v", pw, ok)
	}
	if _, ok := m.AccountPassword(1, "bob"); ok {
		t.Fatal("account allowed on wrong entry")
	}
}

func TestRoutingRandomStrategies(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{Rand: randForTest(1)})
	m.SetPolicy(basePolicy())
	applyBase(t, m)

	// rotate: sorted candidates, counter starts at 0 per entry.
	var got []domain.NodeKey
	for i := 0; i < 4; i++ {
		d, err := m.Decide(1, "")
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, d.Node)
		if d.Tag != NodeTag(d.Node) {
			t.Fatalf("tag = %q for node %q", d.Tag, d.Node)
		}
	}
	want := []domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_a"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("rotate picks = %v want %v", got, want)
		}
	}

	// Independent counter per entry.
	p := basePolicy()
	p.Entries = append(p.Entries, domain.Entry{ID: 2, Enabled: true, Strategy: domain.StrategyRotate})
	m.SetPolicy(p)
	d, _ := m.Decide(2, "")
	if d.Node != "nk_a" {
		t.Fatalf("second entry counter not independent: %q", d.Node)
	}

	// least_conn: exclude highest load, ties randomized deterministically.
	p.Entries[0].Strategy = domain.StrategyLeastConn
	m.SetPolicy(p)
	m.addLoad("nk_a", 5)
	m.addLoad("nk_b", 1)
	m.addLoad("nk_c", 1)
	seen := map[domain.NodeKey]int{}
	for i := 0; i < 20; i++ {
		d, err := m.Decide(1, "")
		if err != nil {
			t.Fatal(err)
		}
		if d.Node == "nk_a" {
			t.Fatalf("least_conn selected loaded node")
		}
		seen[d.Node]++
	}
	if seen["nk_b"] == 0 || seen["nk_c"] == 0 {
		t.Fatalf("least_conn ties not randomized: %v", seen)
	}

	// random strategy with a seeded source is reproducible.
	p.Entries[0].Strategy = domain.StrategyRandom
	r1 := newTestManager(t, newFakeBuilder(), Options{Rand: randForTest(7)})
	r1.SetPolicy(p)
	applyBase(t, r1)
	r2 := newTestManager(t, newFakeBuilder(), Options{Rand: randForTest(7)})
	r2.SetPolicy(p)
	applyBase(t, r2)
	distinct := map[domain.NodeKey]bool{}
	for i := 0; i < 8; i++ {
		d1, err := r1.Decide(1, "")
		if err != nil {
			t.Fatal(err)
		}
		d2, err := r2.Decide(1, "")
		if err != nil {
			t.Fatal(err)
		}
		if d1.Node != d2.Node {
			t.Fatalf("seeded random differs at %d: %q vs %q", i, d1.Node, d2.Node)
		}
		distinct[d1.Node] = true
	}
	if len(distinct) < 2 {
		t.Fatalf("random never spread over candidates: %v", distinct)
	}
}

func TestRoutingStickyHRW(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	p := basePolicy()
	p.Entries = []domain.Entry{{ID: 9, Enabled: true}}
	p.Accounts = []domain.Account{{ID: 1, EntryID: 9, Username: "alice", Enabled: true}}
	p.Nodes = []domain.NodeRoute{{Key: "nk_a", Protocol: "socks"}, {Key: "nk_b", Protocol: "socks"}, {Key: "nk_c", Protocol: "socks"}}
	m.SetPolicy(p)
	applyBase(t, m)

	cands := []domain.NodeKey{"nk_a", "nk_b", "nk_c"}
	wantNode, _ := domain.StickyPick(9, "alice", cands)
	d, err := m.Decide(9, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if d.Node != wantNode || d.Tag != NodeTag(wantNode) {
		t.Fatalf("sticky pick = %q want %q", d.Node, wantNode)
	}
	// Down top node falls to the next-best HRW candidate; recovery returns to
	// the original bucket without state. No rebuild happens.
	second := []domain.NodeKey{}
	for _, k := range cands {
		if k != wantNode {
			second = append(second, k)
		}
	}
	wantSecond, _ := domain.StickyPick(9, "alice", second)
	m.SetHealth(domain.HealthIndex{wantNode: {State: domain.HealthDown}})
	d2, err := m.Decide(9, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if d2.Node != wantSecond {
		t.Fatalf("sticky fallback = %q want %q", d2.Node, wantSecond)
	}
	m.SetHealth(domain.HealthIndex{})
	d3, _ := m.Decide(9, "alice")
	if d3.Node != wantNode {
		t.Fatalf("sticky did not return to original bucket: %q", d3.Node)
	}
	if b.buildCount() != 1 {
		t.Fatalf("health changes rebuilt engine: %d", b.buildCount())
	}

	// All candidates down -> no_available_node.
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthDown},
		"nk_b": {State: domain.HealthDown},
		"nk_c": {State: domain.HealthDown},
	})
	if _, err := m.Decide(9, "alice"); codeOf(err) != app.CodeNoAvailableNode {
		t.Fatalf("all down err code = %q (%v)", codeOf(err), err)
	}
	// unknown / stale / degraded remain usable.
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, Stale: true},
		"nk_b": {State: domain.HealthDegraded},
		"nk_c": {State: domain.HealthUnknown},
	})
	if _, err := m.Decide(9, "alice"); err != nil {
		t.Fatalf("usable health states rejected: %v", err)
	}
}

func TestRoutingSpecify(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	p := basePolicy()
	p.Entries = []domain.Entry{{ID: 3, Enabled: true}}
	p.Nodes = []domain.NodeRoute{{Key: "nk_a", Protocol: "socks"}, {Key: "nk_b", Protocol: "socks"}, {Key: "nk_c", Protocol: "socks"}}
	p.Accounts = []domain.Account{
		{ID: 1, EntryID: 3, Username: "tonode", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_b"}},
		{ID: 3, EntryID: 3, Username: "notarget", Enabled: true},
		{ID: 4, EntryID: 3, Username: "disabled", Enabled: false, Target: &domain.AccountTarget{NodeKey: "nk_a"}},
	}
	m.SetPolicy(p)
	input := buildInput(p,
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
		testNode("nk_c", "socks", "127.0.0.3", 1082),
	)
	spec, err := m.BuildSpec(input)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(context.Background(), spec); err != nil {
		t.Fatal(err)
	}

	d, err := m.Decide(3, "tonode")
	if err != nil {
		t.Fatal(err)
	}
	if d.Node != "nk_b" || d.Tag != NodeTag("nk_b") {
		t.Fatalf("specify node decision = %+v", d)
	}
	// An account without a target node uses the sticky hash over the entry's
	// candidates instead of failing.
	wantSticky, _ := domain.StickyPick(3, "notarget", []domain.NodeKey{"nk_a", "nk_b", "nk_c"})
	d, err = m.Decide(3, "notarget")
	if err != nil {
		t.Fatal(err)
	}
	if d.Node != wantSticky || d.Tag != NodeTag(wantSticky) {
		t.Fatalf("account without target decision = %+v, want sticky %s", d, wantSticky)
	}
	if _, err := m.Decide(3, "disabled"); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("disabled account code = %q", codeOf(err))
	}
	// Target down -> target_unavailable, no fallback.
	m.SetHealth(domain.HealthIndex{"nk_b": {State: domain.HealthDown}})
	if _, err := m.Decide(3, "tonode"); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("down target code = %q", codeOf(err))
	}
}

func TestDialRoutesAndTracksLoad(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	m.SetPolicy(basePolicy())
	applyBase(t, m)
	eng := b.lastEngine()

	conn, err := m.Dial(context.Background(), 1, "", "tcp", "fqdn.example", 443)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	calls := eng.callsCopy()
	if len(calls) != 1 {
		t.Fatalf("dial calls = %d", len(calls))
	}
	if calls[0].Tag != "n:nk_a" || calls[0].Dest.Host != "fqdn.example" || calls[0].Dest.Port != 443 || calls[0].Network != "tcp" {
		t.Fatalf("dial call = %+v", calls[0])
	}
	// load increments while connection is open and decrements on Close.
	if got := m.nodeLoad("nk_a").Load(); got != 1 {
		t.Fatalf("load after dial = %d", got)
	}
	h := m.ActiveHandle()
	if st := h.Stats(); st.Refs != 2 || st.Conns != 1 {
		t.Fatalf("handle stats = %+v", st)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if got := m.nodeLoad("nk_a").Load(); got != 0 {
		t.Fatalf("load after close = %d", got)
	}
	if st := h.Stats(); st.Refs != 1 || st.Conns != 0 {
		t.Fatalf("handle stats after close = %+v", st)
	}

	// Dial errors surface and do not leak refs.
	eng.setDialErr(errors.New("boom"))
	if _, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80); err == nil {
		t.Fatal("expected dial error")
	}
	if st := h.Stats(); st.Refs != 1 || st.Conns != 0 {
		t.Fatalf("handle stats after failed dial = %+v", st)
	}

	// DialNode bypasses routing and dials the tagged node even when down.
	m.SetHealth(domain.HealthIndex{"nk_b": {State: domain.HealthDown}})
	eng.setDialErr(nil)
	c2, err := m.DialNode(context.Background(), "nk_b", "tcp", "y.example", 80)
	if err != nil {
		t.Fatalf("DialNode down node: %v", err)
	}
	_ = c2.Close()
}

func TestDialWithRouteReportsDecisionAndCountry(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	p := basePolicy()
	p.Nodes[0].Country = "jp"
	p.Nodes[0].ExitCountry = "us"
	m.SetPolicy(p)
	applyBase(t, m)

	conn, route, err := m.DialWithRoute(context.Background(), 1, "", "tcp", "x.example", 443)
	if err != nil {
		t.Fatalf("DialWithRoute: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if route.NodeKey != "nk_a" || route.Tag != "n:nk_a" {
		t.Fatalf("route = %+v", route)
	}
	// Configured country wins over the measured exit country.
	if route.Country != "jp" {
		t.Fatalf("route country = %q", route.Country)
	}
	if route.ChainID != 0 || route.PathKey != "" {
		t.Fatalf("unexpected chain fields: %+v", route)
	}
}

func TestApplyFailureKeepsOldEngine(t *testing.T) {
	b := newFakeBuilder()
	var events []EngineEvent
	var evMu sync.Mutex
	m := newTestManager(t, b, Options{OnEvent: func(ev EngineEvent) {
		evMu.Lock()
		events = append(events, ev)
		evMu.Unlock()
	}})
	m.SetPolicy(basePolicy())
	applyBase(t, m)
	oldHash := m.Status().Hash
	oldEng := b.lastEngine()

	b.mu.Lock()
	b.failNext = true
	b.buildErr = errors.New("synthetic failure")
	b.mu.Unlock()

	_, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c", "nk_d"))
	if err == nil {
		t.Fatal("expected apply failure")
	}
	if codeOf(err) != app.CodeEngineBuildFailed {
		t.Fatalf("apply failure code = %q", codeOf(err))
	}
	st := m.Status()
	if st.State != EngineStateFailed || st.LastError == "" || st.Hash != oldHash {
		t.Fatalf("status after failure = %+v (old hash %s)", st, oldHash)
	}
	// Old engine still dials.
	d, err := m.Decide(1, "")
	if err != nil {
		t.Fatalf("decide after failed apply: %v", err)
	}
	conn, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80)
	if err != nil {
		t.Fatalf("dial after failed apply: %v", err)
	}
	_ = conn.Close()
	if d.Tag != "n:nk_a" {
		t.Fatalf("decision = %+v", d)
	}
	if oldEng.closeCnt.Load() != 0 {
		t.Fatal("old engine closed on failed apply")
	}
	if oldEng.closed.Load() {
		t.Fatal("old engine marked closed")
	}
	// Events: rebuilt then build_failed.
	evMu.Lock()
	defer evMu.Unlock()
	if len(events) != 2 || events[0].Type != EventEngineRebuilt || events[1].Type != EventEngineBuildFailed {
		t.Fatalf("events = %+v", events)
	}
	if events[1].Hash == "" || events[1].Error == "" {
		t.Fatalf("failure event = %+v", events[1])
	}
}

func TestApplyHashMatchesDomainEngineHash(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	policy := basePolicy()
	m.SetPolicy(policy)
	spec, err := m.BuildSpec(buildInput(policy,
		testNode("nk_a", "socks", "127.0.0.1", 1080),
		testNode("nk_b", "socks", "127.0.0.2", 1081),
		testNode("nk_c", "socks", "127.0.0.3", 1082),
	))
	if err != nil {
		t.Fatal(err)
	}
	wantHash, err := domain.EngineHash(spec)
	if err != nil {
		t.Fatal(err)
	}
	st, err := m.Apply(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if st.Hash != wantHash {
		t.Fatalf("Apply status hash = %s, domain.EngineHash = %s", st.Hash, wantHash)
	}
	if st.State != app.EngineStateReady {
		t.Fatalf("state = %q", st.State)
	}
	// Mimic EngineService.Reconcile: status.Hash == hash && ready -> no Apply.
	st2, err := m.Status(), error(nil)
	if st2.Hash != wantHash || st2.State != app.EngineStateReady {
		t.Fatalf("status = %+v err=%v", st2, err)
	}
	if b.buildCount() != 1 {
		t.Fatalf("builds = %d", b.buildCount())
	}
	// Apply a spec without versions: runtime fills them from the builder and
	// produces the same hash as an explicit BuildSpec.
	noVer := spec
	noVer.BuilderVersion = ""
	noVer.SingBoxVersion = ""
	_, err = m.Apply(context.Background(), noVer)
	if err != nil {
		t.Fatal(err)
	}
	if b.buildCount() != 1 {
		t.Fatalf("version-filled same spec rebuilt: %d", b.buildCount())
	}
}

func TestApplySameHashIsNoop(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	m.SetPolicy(basePolicy())
	spec := testSpec("nk_a", "nk_b", "nk_c")
	st1, err := m.Apply(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	st2, err := m.Apply(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if b.buildCount() != 1 {
		t.Fatalf("same hash rebuilt: %d", b.buildCount())
	}
	if st1.Generation != st2.Generation || st2.State != EngineStateReady {
		t.Fatalf("status = %+v %+v", st1, st2)
	}
}

func TestDrainWaitsForConnectionThenCloses(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{DrainTimeout: 2 * time.Second})
	m.SetPolicy(basePolicy())
	spec1 := testSpec("nk_a", "nk_b", "nk_c")
	if _, err := m.Apply(context.Background(), spec1); err != nil {
		t.Fatal(err)
	}
	oldHandle := m.ActiveHandle()
	oldEng := b.lastEngine()

	conn, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80)
	if err != nil {
		t.Fatal(err)
	}

	// Swap to a new generation while the old connection is open.
	spec2 := testSpec("nk_a", "nk_b", "nk_c", "nk_d")
	if _, err := m.Apply(context.Background(), spec2); err != nil {
		t.Fatal(err)
	}
	if oldHandle.Stats().Closed {
		t.Fatal("old handle closed while connection active")
	}
	if oldEng.closeCnt.Load() != 0 {
		t.Fatal("old engine closed while connection active")
	}
	if !oldHandle.Stats().Replaced {
		t.Fatal("old handle not marked replaced")
	}
	// New connections use the new generation.
	conn2, err := m.Dial(context.Background(), 1, "", "tcp", "y.example", 80)
	if err != nil {
		t.Fatal(err)
	}
	if newEng := m.ActiveHandle().Spec(); len(newEng.Outbounds) != 4 {
		t.Fatalf("active spec outbounds = %d", len(newEng.Outbounds))
	}
	// Old connection still alive: writing to net.Pipe with no reader would
	// block, so just verify it's not closed via Stats.
	_ = conn
	// Closing old conn releases the last ref and closes the old engine.
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, time.Second, func() bool { return oldEng.closed.Load() }) {
		t.Fatal("old engine not closed after connection closed")
	}
	if oldEng.closeCnt.Load() != 1 {
		t.Fatalf("old engine close count = %d", oldEng.closeCnt.Load())
	}
	// New generation unaffected.
	_ = conn2.Close()
	if m.ActiveHandle().Stats().Closed {
		t.Fatal("new handle closed")
	}
}

// A retired generation closes connections that stay idle for the full drain
// timeout. This is the safety valve: an idle tunnel cannot pin an old engine.
func TestDrainTimeoutClosesIdleConnection(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{DrainTimeout: 40 * time.Millisecond})
	m.SetPolicy(basePolicy())
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	oldHandle := m.ActiveHandle()
	oldEng := b.lastEngine()
	conn, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c", "nk_d")); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return oldEng.closed.Load() }) {
		t.Fatal("old engine not closed after the idle connection timed out")
	}
	if !oldHandle.Stats().Closed {
		t.Fatal("old handle not closed after the idle connection timed out")
	}
	if _, err := conn.Write([]byte("x")); err == nil {
		// net.Pipe write to a closed conn returns io.ErrClosedPipe
		t.Fatal("idle tracked connection survived the drain timeout")
	}
	if oldEng.closeCnt.Load() != 1 {
		t.Fatalf("close count = %d", oldEng.closeCnt.Load())
	}
}

// A connection that is still transferring data must survive any number of
// engine rebuilds: the drain timeout reclaims idle connections, not streams.
// This is the production regression (long LLM streams cut at rebuild + drain
// timeout) in miniature.
func TestDrainKeepsActiveConnectionAcrossRebuilds(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{DrainTimeout: 40 * time.Millisecond})
	m.SetPolicy(basePolicy())
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	oldHandle := m.ActiveHandle()
	oldEng := b.lastEngine()
	conn, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80)
	if err != nil {
		t.Fatal(err)
	}
	oldEng.mu.Lock()
	peer := oldEng.peers[len(oldEng.peers)-1]
	oldEng.mu.Unlock()
	// Drain the peer side so writes to the tracked connection keep moving data.
	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		buf := make([]byte, 8)
		for {
			if _, err := peer.Read(buf); err != nil {
				return
			}
		}
	}()
	stopStream := make(chan struct{})
	streamErr := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stopStream:
				streamErr <- nil
				return
			default:
			}
			// net.Pipe is synchronous: a successful write proves data moved and
			// the tracked connection recorded activity.
			if _, err := conn.Write([]byte("ping")); err != nil {
				streamErr <- err
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	// Rebuild several times while the stream keeps transferring data. Every
	// generation retires and its drain timeout expires while the stream on the
	// first generation is still active.
	for i := 0; i < 4; i++ {
		spec := testSpec("nk_a", "nk_b", "nk_c", domain.NodeKey(fmt.Sprintf("nk_x%d", i)))
		if _, err := m.Apply(context.Background(), spec); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Millisecond)
	}
	time.Sleep(120 * time.Millisecond)
	if oldEng.closed.Load() {
		t.Fatal("old engine closed while its connection was still transferring data")
	}
	if oldHandle.Stats().Closed {
		t.Fatal("old handle closed while its connection was still transferring data")
	}
	select {
	case err := <-streamErr:
		t.Fatalf("active stream ended early: %v", err)
	default:
	}
	// The stream stops: the connection goes idle and the drain timeout reclaims
	// it, closing the retired generation.
	close(stopStream)
	if err := <-streamErr; err != nil {
		t.Fatalf("active stream failed: %v", err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return oldEng.closed.Load() }) {
		t.Fatal("old engine not closed after its connection went idle")
	}
	_ = peer.Close()
	<-peerDone
}

// A dial that acquired a generation before it was replaced can still finish
// afterwards. Its connection is covered by the drain check and survives while
// active; when it is the only thing keeping the generation alive, the drain
// timeout aborts it so a stuck dial cannot pin the retired engine forever.
func TestDrainAbortsInFlightDialAfterTimeout(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{DrainTimeout: 40 * time.Millisecond})
	m.SetPolicy(basePolicy())
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	h := m.ActiveHandle()
	eng := b.lastEngine()
	if !h.Acquire() {
		t.Fatal("acquire active handle failed")
	}
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c", "nk_d")); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return eng.closed.Load() }) {
		t.Fatal("engine not force closed after drain timeout with only an in-flight dial")
	}
	if !h.Stats().Closed {
		t.Fatal("handle not closed after the in-flight dial drain timeout")
	}
	h.Release()
}

// An idle connection and a stuck in-flight dial on the same retired generation
// are both reclaimed: the idle connection goes at the drain timeout, and the
// remaining dial-only generation is force-closed on the next drain check.
func TestDrainReclaimsIdleConnectionWithInFlightDial(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{DrainTimeout: 40 * time.Millisecond})
	m.SetPolicy(basePolicy())
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	h := m.ActiveHandle()
	eng := b.lastEngine()
	conn, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80)
	if err != nil {
		t.Fatal(err)
	}
	if !h.Acquire() {
		t.Fatal("acquire active handle failed")
	}
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c", "nk_d")); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return eng.closed.Load() }) {
		t.Fatal("engine not closed while an idle connection and an in-flight dial kept it alive")
	}
	if !h.Stats().Closed {
		t.Fatal("handle not closed after idle connection and in-flight dial drain")
	}
	if _, err := conn.Write([]byte("x")); err == nil {
		t.Fatal("idle connection survived the drain timeout")
	}
	h.Release()
}

// A connection tracked after retirement (a dial that completed just after the
// swap) is covered by the drain timer even when the timer was armed before the
// connection existed.
func TestDrainCoversConnectionTrackedAfterRetire(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{DrainTimeout: 40 * time.Millisecond})
	m.SetPolicy(basePolicy())
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	h := m.ActiveHandle()
	eng := b.lastEngine()
	if !h.Acquire() {
		t.Fatal("acquire active handle failed")
	}
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c", "nk_d")); err != nil {
		t.Fatal(err)
	}
	// The in-flight dial finishes after retirement: tracking the connection
	// consumes the reference acquired above.
	c1, c2 := net.Pipe()
	defer func() { _ = c2.Close() }()
	conn := h.Track(c1)
	if !waitFor(t, 2*time.Second, func() bool { return eng.closed.Load() }) {
		t.Fatal("engine not closed after the post-retire connection went idle")
	}
	if _, err := conn.Write([]byte("x")); err == nil {
		t.Fatal("post-retire idle connection survived the drain timeout")
	}
}

func TestManualHandleRefCount(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{DrainTimeout: 2 * time.Second})
	m.SetPolicy(basePolicy())
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	h := m.ActiveHandle()
	eng := b.lastEngine()
	if !h.Acquire() {
		t.Fatal("acquire active handle failed")
	}
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c", "nk_d")); err != nil {
		t.Fatal(err)
	}
	if eng.closed.Load() {
		t.Fatal("engine closed while manual ref held")
	}
	h.Release()
	if !waitFor(t, time.Second, func() bool { return eng.closed.Load() }) {
		t.Fatal("engine not closed after last ref released")
	}
	if h.Acquire() {
		t.Fatal("acquire on closed handle succeeded")
	}
}

func TestRequestReconcileDebounceSingleFlightAndRetry(t *testing.T) {
	b := newFakeBuilder()
	evCh := make(chan EngineEvent, 16)
	m := NewManager(b, Options{
		Debounce:  40 * time.Millisecond,
		RetryBase: 20 * time.Millisecond,
		RetryMax:  80 * time.Millisecond,
		OnEvent: func(ev EngineEvent) {
			select {
			case evCh <- ev:
			default:
			}
		},
	})
	defer func() { _ = m.Close() }()

	// Coalesce multiple requests inside the debounce window into one build.
	m.RequestReconcile(testSpec("nk_a", "nk_b", "nk_c"))
	time.Sleep(10 * time.Millisecond)
	m.RequestReconcile(testSpec("nk_a", "nk_b", "nk_c", "nk_d"))
	select {
	case ev := <-evCh:
		if ev.Type != EventEngineRebuilt {
			t.Fatalf("event = %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("debounced reconcile did not complete")
	}
	if b.buildCount() != 1 {
		t.Fatalf("debounce did not coalesce: builds = %d", b.buildCount())
	}
	if got := len(m.ActiveHandle().Spec().Outbounds); got != 4 {
		t.Fatalf("active outbounds = %d, want 4 (latest request)", got)
	}

	// Build failure then automatic retry with backoff succeeds and keeps the
	// old engine until the retry succeeds.
	b.mu.Lock()
	b.failNext = true
	b.buildErr = errors.New("transient")
	b.mu.Unlock()
	m.RequestReconcile(testSpec("nk_a", "nk_b", "nk_c", "nk_d", "nk_e"))
	var seenFailed, seenRebuilt bool
	deadline := time.After(3 * time.Second)
	for !seenFailed || !seenRebuilt {
		select {
		case ev := <-evCh:
			if ev.Type == EventEngineBuildFailed {
				seenFailed = true
			}
			if ev.Type == EventEngineRebuilt {
				seenRebuilt = true
			}
		case <-deadline:
			t.Fatalf("retry did not complete: failed=%v rebuilt=%v", seenFailed, seenRebuilt)
		}
	}
	if b.buildCount() < 3 {
		t.Fatalf("builds = %d, want 3 (initial + failed + retry)", b.buildCount())
	}
	if got := len(m.ActiveHandle().Spec().Outbounds); got != 5 {
		t.Fatalf("active outbounds after retry = %d", got)
	}
	// Single-flight: never two concurrent builds.
	b.mu.Lock()
	maxInFlight := b.maxInFlight
	b.mu.Unlock()
	if maxInFlight > 1 {
		t.Fatalf("max concurrent builds = %d", maxInFlight)
	}
}

func TestReconcileSkipSameHashAndInvalidSpec(t *testing.T) {
	b := newFakeBuilder()
	evCh := make(chan EngineEvent, 8)
	m := NewManager(b, Options{Debounce: 10 * time.Millisecond, RetryBase: 10 * time.Millisecond, OnEvent: func(ev EngineEvent) {
		select {
		case evCh <- ev:
		default:
		}
	}})
	defer func() { _ = m.Close() }()
	m.SetPolicy(basePolicy())
	spec := testSpec("nk_a", "nk_b", "nk_c")
	m.RequestReconcile(spec)
	if ev := <-evCh; ev.Type != EventEngineRebuilt {
		t.Fatalf("event = %+v", ev)
	}
	m.RequestReconcile(spec)
	time.Sleep(80 * time.Millisecond)
	if b.buildCount() != 1 {
		t.Fatalf("same hash rebuilt: %d", b.buildCount())
	}
	// Invalid spec tag empty: recorded failure event, no retry loop.
	bad := spec
	bad.Outbounds = append([]domain.OutboundSpec{{Tag: "", Type: "socks"}}, spec.Outbounds...)
	m.RequestReconcile(bad)
	select {
	case ev := <-evCh:
		if ev.Type != EventEngineBuildFailed {
			t.Fatalf("event = %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("invalid spec did not emit failure")
	}
	time.Sleep(60 * time.Millisecond)
	if b.buildCount() != 1 {
		t.Fatalf("invalid spec reached builder: %d", b.buildCount())
	}
	// Old engine retained.
	if m.Status().State != EngineStateFailed {
		t.Fatalf("state = %q", m.Status().State)
	}
	if _, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80); err != nil {
		t.Fatalf("old engine not serving: %v", err)
	}
}

func TestCloseForceClosesActive(t *testing.T) {
	b := newFakeBuilder()
	m := NewManager(b, Options{Debounce: time.Hour})
	m.SetPolicy(basePolicy())
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	eng := b.lastEngine()
	conn, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if !eng.closed.Load() {
		t.Fatal("engine not closed by Manager.Close")
	}
	if _, err := conn.Write([]byte("x")); err == nil {
		t.Fatal("connection survived Manager.Close")
	}
	if m.Status().State != EngineStateEmpty {
		t.Fatalf("state after close = %q", m.Status().State)
	}
	if _, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80); err == nil {
		t.Fatal("dial after close succeeded")
	}
	// Idempotent close.
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
}

// Close must also force-close connections on retired generations that are
// still draining: a graceful drain waits for active streams, but process
// shutdown does not.
func TestCloseForceClosesRetiredConnections(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{DrainTimeout: time.Minute})
	m.SetPolicy(basePolicy())
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	oldEng := b.lastEngine()
	conn, err := m.Dial(context.Background(), 1, "", "tcp", "x.example", 80)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c", "nk_d")); err != nil {
		t.Fatal(err)
	}
	if oldEng.closed.Load() {
		t.Fatal("retired engine closed while its connection was still open")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if !oldEng.closed.Load() {
		t.Fatal("retired engine not closed by Manager.Close")
	}
	if _, err := conn.Write([]byte("x")); err == nil {
		t.Fatal("retired connection survived Manager.Close")
	}
}

func TestStatusBuildingState(t *testing.T) {
	b := newFakeBuilder()
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	b.hook = func(ctx context.Context, spec domain.EngineSpec) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-gate
		return nil
	}
	m := newTestManager(t, b, Options{Debounce: time.Hour})
	m.SetPolicy(basePolicy())
	done := make(chan error, 1)
	go func() {
		_, err := m.Apply(context.Background(), testSpec("nk_a", "nk_b", "nk_c"))
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("build did not start")
	}
	if st := m.Status(); st.State != EngineStateBuilding {
		t.Fatalf("building state = %q", st.State)
	}
	close(gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	st := m.Status()
	if st.State != EngineStateReady || st.Generation != 1 || st.Outbounds != 3 || st.Hash == "" {
		t.Fatalf("ready status = %+v", st)
	}
	if st.Since == nil {
		t.Fatal("Since is nil")
	}
}

func randForTest(seed uint64) *mtRand {
	return newMTRand(seed)
}

// small indirection to keep math/rand/v2 imports localized.
type mtRand = randSource

func TestErrorMappingUsesAppCodes(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	m.SetPolicy(basePolicy())
	// No engine applied yet: no_available_node for random.
	_, err := m.Decide(1, "")
	if codeOf(err) != app.CodeNoAvailableNode {
		t.Fatalf("code = %q err=%v", codeOf(err), err)
	}
	if !errors.Is(err, ErrNoAvailableNode) {
		t.Fatalf("sentinel not wrapped: %v", err)
	}
	// Unknown entry.
	if _, err := m.Decide(999, ""); codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("unknown entry code = %q", codeOf(err))
	}
}

func TestRouteCandidatesSortedAndEngineFiltered(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	p := basePolicy()
	p.Nodes = []domain.NodeRoute{{Key: "nk_c", Protocol: "socks"}, {Key: "nk_a", Protocol: "socks"}, {Key: "nk_b", Protocol: "socks"}}
	m.SetPolicy(p)
	// Engine only has nk_b and nk_c (nk_a missing from spec).
	if _, err := m.Apply(context.Background(), testSpec("nk_b", "nk_c")); err != nil {
		t.Fatal(err)
	}
	var picks []domain.NodeKey
	for i := 0; i < 4; i++ {
		d, err := m.Decide(1, "")
		if err != nil {
			t.Fatal(err)
		}
		picks = append(picks, d.Node)
	}
	sorted := append([]domain.NodeKey(nil), picks...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	want := []domain.NodeKey{"nk_b", "nk_c", "nk_b", "nk_c"}
	for i := range want {
		if picks[i] != want[i] {
			t.Fatalf("picks = %v, want %v", picks, want)
		}
	}
}
