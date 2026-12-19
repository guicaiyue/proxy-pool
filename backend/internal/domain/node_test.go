package domain

import (
	"strings"
	"testing"
)

func TestComputeNodeKeyStableAndSensitive(t *testing.T) {
	pepper := []byte("pepper-a")
	base := NodeSpec{
		Protocol:  "VLESS",
		Server:    "Example.COM",
		Port:      443,
		Network:   "TCP",
		TLS:       true,
		SNI:       "example.com",
		Transport: Transport{Type: "WS", Path: "/ws", Host: "cdn.example.com"},
		Secrets:   CanonicalSecrets(map[string]string{"uuid": "u1", "flow": ""}),
	}
	k := ComputeNodeKey(base, pepper)
	if !strings.HasPrefix(string(k), NodeKeyPrefix) || len(k) != len(NodeKeyPrefix)+32 {
		t.Fatalf("unexpected key format: %q", k)
	}
	if got := ComputeNodeKey(base, pepper); got != k {
		t.Fatalf("key not stable: %q != %q", got, k)
	}

	// Case and whitespace in protocol/server/network/sni/transport type do not matter.
	same := base
	same.Protocol = " vless "
	same.Server = "example.com "
	same.Network = "tcp"
	same.SNI = "EXAMPLE.com"
	same.Transport = Transport{Type: " ws ", Path: " /ws ", Host: " CDN.example.com "}
	if got := ComputeNodeKey(same, pepper); got != k {
		t.Fatalf("normalization changed key: %q != %q", got, k)
	}

	cases := map[string]func(*NodeSpec){
		"protocol": func(s *NodeSpec) { s.Protocol = "vmess" },
		"server":   func(s *NodeSpec) { s.Server = "other.example.com" },
		"port":     func(s *NodeSpec) { s.Port = 8443 },
		"network":  func(s *NodeSpec) { s.Network = "udp" },
		"tls":      func(s *NodeSpec) { s.TLS = false },
		"sni":      func(s *NodeSpec) { s.SNI = "other.example.com" },
		"path":     func(s *NodeSpec) { s.Transport.Path = "/other" },
		"host":     func(s *NodeSpec) { s.Transport.Host = "other.example.com" },
		"grpc":     func(s *NodeSpec) { s.Transport.ServiceName = "svc" },
		"secrets":  func(s *NodeSpec) { s.Secrets = CanonicalSecrets(map[string]string{"uuid": "u2"}) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := base
			mutate(&s)
			if got := ComputeNodeKey(s, pepper); got == k {
				t.Fatalf("%s change did not change key", name)
			}
		})
	}
	if got := ComputeNodeKey(base, []byte("pepper-b")); got == k {
		t.Fatalf("pepper change did not change key")
	}
}

func TestCanonicalSecretsAndCredTag(t *testing.T) {
	a := CanonicalSecrets(map[string]string{"uuid": "u1", "password": "p1", "empty": ""})
	b := CanonicalSecrets(map[string]string{"password": "p1", "uuid": "u1"})
	if a != b {
		t.Fatalf("secret canonicalization is order dependent: %q vs %q", a, b)
	}
	if CanonicalSecrets(map[string]string{"uuid": "u2"}) == b {
		t.Fatalf("different secrets canonicalized equal")
	}
	if CredTag([]byte("p"), a) == CredTag([]byte("p"), CanonicalSecrets(map[string]string{"uuid": "u2"})) {
		t.Fatalf("credTag did not change with secrets")
	}
	if len(CredTag([]byte("p"), a)) != 16 {
		t.Fatalf("credTag must be 8 bytes hex")
	}
}

func TestDiffNodes(t *testing.T) {
	a := NodeRef{Key: "nk_a", Name: "A", Protocol: "vless", Server: "a.example", Port: 443}
	b := NodeRef{Key: "nk_b", Name: "B", Protocol: "vless", Server: "b.example", Port: 443}
	c := NodeRef{Key: "nk_c", Name: "C", Protocol: "trojan", Server: "c.example", Port: 443}
	b2 := b
	b2.Name = "B2"

	prev := []NodeRef{c, a, b}
	next := []NodeRef{b2, c, NodeRef{Key: "nk_d", Name: "D"}}
	d := DiffNodes(prev, next)
	if len(d.Added) != 1 || d.Added[0].Key != "nk_d" {
		t.Fatalf("added = %+v", d.Added)
	}
	if len(d.Removed) != 1 || d.Removed[0].Key != "nk_a" {
		t.Fatalf("removed = %+v", d.Removed)
	}
	if len(d.Changed) != 1 || d.Changed[0].After.Key != "nk_b" || d.Changed[0].Before.Name != "B" {
		t.Fatalf("changed = %+v", d.Changed)
	}
	if len(d.Unchanged) != 1 || d.Unchanged[0].Key != "nk_c" {
		t.Fatalf("unchanged = %+v", d.Unchanged)
	}
}
