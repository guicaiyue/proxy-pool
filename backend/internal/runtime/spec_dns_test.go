package runtime

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestBuildSpecDNSResolutionPerNode(t *testing.T) {
	m := NewManager(newFakeBuilder(), Options{Debounce: time.Hour})
	defer func() { _ = m.Close() }()

	global, err := domain.NormalizeDNSServers([]string{"https://dns.alidns.com/dns-query"})
	if err != nil {
		t.Fatal(err)
	}
	nodeDNS, err := domain.NormalizeDNSServers([]string{"udp://223.5.5.5"})
	if err != nil {
		t.Fatal(err)
	}
	settings := domain.DefaultSettings()
	settings.DNSServers = []string{"https://dns.alidns.com/dns-query"}
	settings.DNSStrategy = "prefer_ipv4"
	settings.DNSDisableCache = true
	settings.DNSTimeoutMS = 3000

	policy := domain.PolicySnapshot{
		Entries: []domain.Entry{{ID: 1, Enabled: true}},
		// A node-access landing path is built by BuildSpec.
		NodeAccessLandings: []domain.NodeAccessLanding{{
			LandingNodeKey: "nk_b",
			Paths:          []domain.NodeAccessPath{testPath("nk_b", "nk_a", "nk_b")},
		}},
	}
	nodes := []domain.NodeConfig{
		testNode("nk_a", "socks", "node-a.example.com", 1080),
		testNode("nk_b", "socks", "node-b.example.com", 1081),
	}
	nodes[0].DNSServers = []string{"udp://223.5.5.5"}
	input := app.EngineInput{Revision: "rev1", Policy: policy, Nodes: nodes, Settings: &settings}
	spec, err := m.BuildSpec(input)
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	if spec.DNS.Strategy != "prefer_ipv4" || !spec.DNS.DisableCache || spec.DNS.TimeoutMS != 3000 {
		t.Fatalf("spec.DNS = %+v", spec.DNS)
	}
	tags := map[string]string{}
	for _, s := range spec.DNS.Servers {
		tags[s.Tag] = s.Type
	}
	if tags["local"] != "local" {
		t.Fatalf("missing local dns server: %+v", spec.DNS.Servers)
	}
	if tags[global[0].Tag] != "https" || tags[nodeDNS[0].Tag] != "udp" {
		t.Fatalf("dns servers = %+v, want global %s and node %s", spec.DNS.Servers, global[0].Tag, nodeDNS[0].Tag)
	}
	byTag := map[string]domain.OutboundSpec{}
	for _, ob := range spec.Outbounds {
		byTag[ob.Tag] = ob
	}
	checkResolver := func(tag, wantServer string) {
		t.Helper()
		ob, ok := byTag[tag]
		if !ok {
			t.Fatalf("missing outbound %s", tag)
		}
		dr, ok := ob.Options["domain_resolver"].(map[string]any)
		if !ok {
			t.Fatalf("%s domain_resolver = %#v", tag, ob.Options["domain_resolver"])
		}
		if dr["server"] != wantServer {
			t.Errorf("%s resolver server = %v, want %s", tag, dr["server"], wantServer)
		}
		if dr["strategy"] != "prefer_ipv4" || dr["disable_cache"] != true || dr["timeout"] != "3000ms" {
			t.Errorf("%s resolver options = %#v", tag, dr)
		}
	}
	checkResolver("n:nk_a", nodeDNS[0].Tag)
	checkResolver("n:nk_b", global[0].Tag)
	checkResolver("p:nk_a/nk_b", global[0].Tag)
	if _, ok := byTag["p:nk_a"]; ok {
		t.Fatal("hop0 dedicated outbound emitted")
	}
	if byTag["p:nk_a/nk_b"].Detour != "n:nk_a" {
		t.Fatalf("hop1 detour = %q, want n:nk_a", byTag["p:nk_a/nk_b"].Detour)
	}

	// Changing DNS settings or a node override changes the engine hash.
	h1, err := domain.EngineHash(spec)
	if err != nil {
		t.Fatal(err)
	}
	settings.DNSServers = []string{"https://cloudflare-dns.com/dns-query"}
	input.Settings = &settings
	spec2, err := m.BuildSpec(input)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := domain.EngineHash(spec2)
	if err != nil {
		t.Fatal(err)
	}
	if h1 == h2 {
		t.Fatal("engine hash did not change with DNS settings")
	}
}

func TestBuildSpecRejectsInvalidNodeDNS(t *testing.T) {
	m := NewManager(newFakeBuilder(), Options{Debounce: time.Hour})
	defer func() { _ = m.Close() }()
	node := testNode("nk_a", "socks", "node-a.example.com", 1080)
	node.DNSServers = []string{"http://example.com"}
	_, err := m.BuildSpec(app.EngineInput{Revision: "rev1", Nodes: []domain.NodeConfig{node}})
	if err == nil {
		t.Fatal("BuildSpec accepted invalid node DNS config")
	}
}
