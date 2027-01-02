package runtime

import (
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func outboundTagSet(spec domain.EngineSpec) []string {
	tags := make([]string, 0, len(spec.Outbounds))
	for _, ob := range spec.Outbounds {
		tags = append(tags, ob.Tag)
	}
	sort.Strings(tags)
	return tags
}

func outboundByTag(t *testing.T, spec domain.EngineSpec, tag string) domain.OutboundSpec {
	t.Helper()
	for _, ob := range spec.Outbounds {
		if ob.Tag == tag {
			return ob
		}
	}
	t.Fatalf("outbound %q not found in %v", tag, outboundTagSet(spec))
	return domain.OutboundSpec{}
}

func TestBuildSpecCandidateSharedHopLayout(t *testing.T) {
	m := newTestManager(t, newFakeBuilder(), Options{Debounce: time.Hour})
	direct := testPath("nk_l", "nk_l")
	via1 := testPath("nk_l", "nk_r1", "nk_l")
	via2 := testPath("nk_l", "nk_r2", "nk_l")
	// Hop 0 is a disabled node: the whole path must be omitted.
	badHop0 := testPath("nk_l", "nk_off", "nk_l")
	policy := nodeAccessLandingPolicy("nk_l", []domain.NodeAccessPath{direct, via1, via2, badHop0})
	nodes := []domain.NodeConfig{
		testNode("nk_l", "socks", "127.0.0.10", 1080),
		testNode("nk_r1", "socks", "127.0.0.11", 1081),
		testNode("nk_r2", "socks", "127.0.0.12", 1082),
		testNode("nk_off", "socks", "127.0.0.13", 1083),
	}
	nodes[3].Disabled = true

	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	wantTags := []string{"n:nk_l", "n:nk_r1", "n:nk_r2", "p:nk_r1/nk_l", "p:nk_r2/nk_l"}
	gotTags := outboundTagSet(spec)
	if len(gotTags) != len(wantTags) {
		t.Fatalf("outbound tags = %v, want %v", gotTags, wantTags)
	}
	for i := range wantTags {
		if gotTags[i] != wantTags[i] {
			t.Fatalf("outbound tags = %v, want %v", gotTags, wantTags)
		}
	}

	h1 := outboundByTag(t, spec, "p:nk_r1/nk_l")
	if h1.Detour != "n:nk_r1" || h1.Server != "127.0.0.10" {
		t.Fatalf("via1 hop1 = %+v, want server 127.0.0.10 detour n:nk_r1", h1)
	}
	h2 := outboundByTag(t, spec, "p:nk_r2/nk_l")
	if h2.Detour != "n:nk_r2" || h2.Server != "127.0.0.10" {
		t.Fatalf("via2 hop1 = %+v, want server 127.0.0.10 detour n:nk_r2", h2)
	}
	if got := domain.PathTerminalTag(direct.Hops); got != "n:nk_l" {
		t.Fatalf("direct terminal tag = %q, want n:nk_l", got)
	}
}

func TestBuildSpecCandidatesAcrossLandingsShareRelay(t *testing.T) {
	m := newTestManager(t, newFakeBuilder(), Options{Debounce: time.Hour})
	c1 := testPath("nk_l1", "nk_r", "nk_l1")
	c2 := testPath("nk_l2", "nk_r", "nk_l2")
	policy := domain.PolicySnapshot{
		NodeAccessLandings: []domain.NodeAccessLanding{
			{LandingNodeKey: "nk_l1", Paths: []domain.NodeAccessPath{c1}},
			{LandingNodeKey: "nk_l2", Paths: []domain.NodeAccessPath{c2}},
		},
	}
	nodes := []domain.NodeConfig{
		testNode("nk_r", "socks", "127.0.0.21", 1080),
		testNode("nk_l1", "socks", "127.0.0.22", 1081),
		testNode("nk_l2", "socks", "127.0.0.23", 1082),
	}
	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	relayCount := 0
	for _, ob := range spec.Outbounds {
		if ob.Tag == "n:nk_r" {
			relayCount++
		}
	}
	if relayCount != 1 {
		t.Fatalf("n:nk_r count = %d, want 1", relayCount)
	}
	for _, tag := range []string{"p:nk_r/nk_l1", "p:nk_r/nk_l2"} {
		ob := outboundByTag(t, spec, tag)
		if ob.Detour != "n:nk_r" {
			t.Fatalf("%s detour = %q, want n:nk_r", tag, ob.Detour)
		}
	}
	pCount := 0
	for _, ob := range spec.Outbounds {
		if strings.HasPrefix(ob.Tag, "p:") {
			pCount++
		}
	}
	if pCount != 2 {
		t.Fatalf("dedicated p: outbounds = %d, want exactly the two landings' path tags", pCount)
	}
}

func TestCandidateReadyPathTagPresence(t *testing.T) {
	cand := testPath("nk_l", "nk_r1", "nk_r2", "nk_l")
	hop0Tag := domain.PathHopTag(cand.Hops, 0)   // n:nk_r1
	midTag := domain.PathHopTag(cand.Hops, 1)    // p:nk_r1/nk_r2
	termTag := domain.PathTerminalTag(cand.Hops) // p:nk_r1/nk_r2/nk_l
	makeView := func(tags []string) outboundView {
		spec := domain.EngineSpec{}
		for _, tg := range tags {
			spec.Outbounds = append(spec.Outbounds, domain.OutboundSpec{Tag: tg})
		}
		h := &EngineHandle{
			engine: &fakeEngine{spec: spec},
			spec:   spec,
		}
		return newOutboundView(h)
	}

	cases := []struct {
		name string
		tags []string
		want bool
	}{
		{
			name: "all hop tags present",
			tags: []string{hop0Tag, midTag, termTag},
			want: true,
		},
		{
			name: "missing middle hop tag",
			tags: []string{hop0Tag, termTag},
			want: false,
		},
		{
			name: "missing terminal hop tag",
			tags: []string{hop0Tag, midTag},
			want: false,
		},
		{
			name: "missing hop0 n: outbound",
			tags: []string{midTag, termTag},
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			view := makeView(tc.tags)
			for _, cached := range [][]string{nil, {hop0Tag, midTag, termTag}} {
				if got := view.candidateReadyWithTags(cand, cached); got != tc.want {
					t.Fatalf("ready with cached tags %v = %v, want %v", cached, got, tc.want)
				}
			}
		})
	}

	// Presence of another path's tags never makes this candidate ready.
	otherPathTags := []string{"n:nk_other", "p:nk_other/nk_l"}
	if makeView(otherPathTags).candidateReadyWithTags(cand, nil) {
		t.Fatal("candidate reported ready when only another path's tags exist")
	}
	// Invalid hop keys (empty or containing "/") yield "" and are never ready.
	for _, badHops := range [][]domain.NodeKey{{"nk_r1", "a/b", "nk_l"}, {"nk_r1", "", "nk_l"}} {
		bad := cand
		bad.Hops = badHops
		if makeView([]string{"n:nk_r1", "n:a", "n:"}).candidateReadyWithTags(bad, nil) {
			t.Fatalf("candidate with invalid hop key %v reported ready", badHops)
		}
	}

	direct := testPath("nk_l", "nk_l")
	if !makeView([]string{"n:nk_l"}).candidateReadyWithTags(direct, nil) {
		t.Fatal("direct candidate with n:nk_l present should be ready")
	}
	if makeView([]string{"n:nk_r1"}).candidateReadyWithTags(direct, nil) {
		t.Fatal("direct candidate without n:nk_l should not be ready")
	}
}

// TestBuildSpecThreeHopCandidateTagChain keeps the content-derived tag chain
// coverage for double-relay paths. NodeAccessMaxHops is 3, so a three-hop path
// [nk_r1, nk_r2, nk_l] is valid and BuildSpec emits its chain (p:nk_r1/nk_r2
// detouring n:nk_r1, p:nk_r1/nk_r2/nk_l detouring p:nk_r1/nk_r2); a four-hop
// path would be omitted as invalid.
func TestBuildSpecThreeHopCandidateTagChain(t *testing.T) {
	m := newTestManager(t, newFakeBuilder(), Options{Debounce: time.Hour})
	cand := testPath("nk_l", "nk_r1", "nk_r2", "nk_l")
	policy := nodeAccessLandingPolicy("nk_l", []domain.NodeAccessPath{cand})
	nodes := []domain.NodeConfig{
		testNode("nk_r1", "socks", "127.0.0.31", 1080),
		testNode("nk_r2", "socks", "127.0.0.32", 1081),
		testNode("nk_l", "socks", "127.0.0.33", 1082),
	}
	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	// A three-hop path is within NodeAccessMaxHops (3): its tag chain is built.
	wantTags := []string{"n:nk_l", "n:nk_r1", "n:nk_r2", "p:nk_r1/nk_r2", "p:nk_r1/nk_r2/nk_l"}
	if got := outboundTagSet(spec); !reflect.DeepEqual(got, wantTags) {
		t.Fatalf("outbound tags = %v, want %v (three-hop path chain must be built)", got, wantTags)
	}

	// candidateOutbounds itself derives the hop tag chain from the hops.
	valid := make(map[domain.NodeKey]domain.NodeConfig, len(nodes))
	for _, n := range nodes {
		valid[n.Key] = n
	}
	hops, ok := candidateOutbounds(cand, valid, map[domain.NodeKey]string{}, "local", domain.EngineDNS{})
	if !ok {
		t.Fatal("candidateOutbounds rejected the multi-hop path")
	}
	if len(hops) != 2 {
		t.Fatalf("candidateOutbounds hops = %d, want 2", len(hops))
	}
	hop1, hop2 := hops[0], hops[1]
	if hop1.Tag != "p:nk_r1/nk_r2" || hop1.Detour != "n:nk_r1" || hop1.Server != "127.0.0.32" {
		t.Fatalf("hop1 = %+v, want tag p:nk_r1/nk_r2 detour n:nk_r1 server 127.0.0.32", hop1)
	}
	if hop2.Tag != "p:nk_r1/nk_r2/nk_l" || hop2.Detour != "p:nk_r1/nk_r2" || hop2.Server != "127.0.0.33" {
		t.Fatalf("hop2 = %+v, want tag p:nk_r1/nk_r2/nk_l detour p:nk_r1/nk_r2 server 127.0.0.33", hop2)
	}
	if got := domain.PathTerminalTag(cand.Hops); got != "p:nk_r1/nk_r2/nk_l" {
		t.Fatalf("terminal tag = %q, want p:nk_r1/nk_r2/nk_l", got)
	}
}

// TestBuildSpecDuplicatePathTagDeduplicated pins tag deduplication for paths
// sharing the same content tag: a landing with the same [R, L] path listed
// twice emits its dedicated p:R/L outbound once. (The former three-hop
// shared-prefix dedupe scenario no longer exists under NodeAccessMaxHops=3;
// shared relay n: outbounds are covered by
// TestBuildSpecCandidatesAcrossLandingsShareRelay.)
func TestBuildSpecDuplicatePathTagDeduplicated(t *testing.T) {
	m := newTestManager(t, newFakeBuilder(), Options{Debounce: time.Hour})
	c1 := testPath("nk_l1", "nk_r1", "nk_l1")
	c1dup := testPath("nk_l1", "nk_r1", "nk_l1")
	policy := domain.PolicySnapshot{
		NodeAccessLandings: []domain.NodeAccessLanding{
			{LandingNodeKey: "nk_l1", Paths: []domain.NodeAccessPath{c1, c1dup}},
		},
	}
	nodes := []domain.NodeConfig{
		testNode("nk_r1", "socks", "127.0.0.41", 1080),
		testNode("nk_l1", "socks", "127.0.0.43", 1082),
	}
	spec, err := m.BuildSpec(buildInput(policy, nodes...))
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	pathCount := 0
	for _, ob := range spec.Outbounds {
		if ob.Tag == "p:nk_r1/nk_l1" {
			pathCount++
		}
	}
	if pathCount != 1 {
		t.Fatalf("p:nk_r1/nk_l1 occurrences = %d, want 1 (spec tags %v)", pathCount, outboundTagSet(spec))
	}
	ob := outboundByTag(t, spec, "p:nk_r1/nk_l1")
	if ob.Detour != "n:nk_r1" || ob.Server != "127.0.0.43" {
		t.Fatalf("path outbound = %+v, want server 127.0.0.43 detour n:nk_r1", ob)
	}
}

// TestBuildSpecTwoRelayChainEmitted pins that a valid three-hop [R1, X, L]
// chain is materialized into the engine with chained detours and terminal tag.
func TestBuildSpecTwoRelayChainEmitted(t *testing.T) {
	m := newTestManager(t, newFakeBuilder(), Options{Debounce: time.Hour})
	hops := []domain.NodeKey{"nk_r1", "nk_r2", "nk_l"}
	cand := domain.NodeAccessPath{
		LandingNodeKey: "nk_l", RelayNodeKey: "nk_r1", Hops: hops,
		Tag: domain.PathTerminalTag(hops), Active: true,
	}
	if err := domain.ValidateNodeAccessPath(cand.LandingNodeKey, cand.RelayNodeKey, cand.Tag, cand.Hops); err != nil {
		t.Fatalf("three-hop [R1, X, L] rejected by ValidateNodeAccessPath: %v", err)
	}
	nodes := []domain.NodeConfig{
		testNode("nk_r1", "socks", "127.0.0.31", 1080),
		testNode("nk_r2", "socks", "127.0.0.32", 1081),
		testNode("nk_l", "socks", "127.0.0.33", 1082),
	}
	spec, err := m.BuildSpec(buildInput(nodeAccessLandingPolicy("nk_l", []domain.NodeAccessPath{cand}), nodes...))
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	byTag := map[string]domain.OutboundSpec{}
	for _, ob := range spec.Outbounds {
		byTag[ob.Tag] = ob
	}
	first, ok1 := byTag["p:nk_r1/nk_r2"]
	last, ok2 := byTag["p:nk_r1/nk_r2/nk_l"]
	if !ok1 || !ok2 {
		t.Fatalf("two-relay chain outbounds missing from spec: tags=%v", outboundTagSet(spec))
	}
	if first.Detour != "n:nk_r1" || last.Detour != "p:nk_r1/nk_r2" {
		t.Fatalf("detour chain wrong: first=%+v last=%+v", first, last)
	}
}

// TestBuildSpecCandidateTagsUnchangedAcrossPathReorder pins the core benefit of
// content-derived tags: reordering the paths of a landing (same path set, new
// slice order) leaves the outbound set and EngineHash unchanged.
func TestBuildSpecCandidateTagsUnchangedAcrossPathReorder(t *testing.T) {
	m := newTestManager(t, newFakeBuilder(), Options{Debounce: time.Hour})
	landing := domain.NodeKey("nk_l")
	c0 := testPath(landing, "nk_r1", landing)
	c1 := testPath(landing, "nk_r2", landing)
	c2 := testPath(landing, landing)
	policy1 := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{c0, c1, c2})

	// Reverse the path order: every path keeps its content tag.
	r0 := testPath(landing, "nk_r2", landing)
	r1 := testPath(landing, "nk_r1", landing)
	r2 := testPath(landing, landing)
	policy2 := nodeAccessLandingPolicy(landing, []domain.NodeAccessPath{r2, r0, r1})

	nodes := []domain.NodeConfig{
		testNode("nk_r1", "socks", "127.0.0.51", 1080),
		testNode("nk_r2", "socks", "127.0.0.52", 1081),
		testNode("nk_l", "socks", "127.0.0.53", 1082),
	}
	spec1, err := m.BuildSpec(buildInput(policy1, nodes...))
	if err != nil {
		t.Fatalf("BuildSpec gen1: %v", err)
	}
	spec2, err := m.BuildSpec(buildInput(policy2, nodes...))
	if err != nil {
		t.Fatalf("BuildSpec gen2: %v", err)
	}
	h1, err := domain.EngineHash(spec1)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := domain.EngineHash(spec2)
	if err != nil {
		t.Fatal(err)
	}
	if h1 != h2 {
		t.Fatalf("EngineHash changed after path reorder: %s -> %s", h1, h2)
	}
	if !reflect.DeepEqual(spec1.Outbounds, spec2.Outbounds) {
		t.Fatalf("outbound set changed after path reorder:\n%v\nvs\n%v", outboundTagSet(spec1), outboundTagSet(spec2))
	}
	for _, pair := range [][2]domain.NodeAccessPath{{c0, r1}, {c1, r0}, {c2, r2}} {
		tag := domain.PathTerminalTag(pair[0].Hops)
		if tag != domain.PathTerminalTag(pair[1].Hops) {
			t.Fatalf("terminal tag changed with path order: %q vs %q", tag, domain.PathTerminalTag(pair[1].Hops))
		}
		outboundByTag(t, spec2, tag)
	}
}
