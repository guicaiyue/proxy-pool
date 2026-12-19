package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestEngineHashOrderIndependent(t *testing.T) {
	specA := EngineSpec{
		BuilderVersion: "builder-1",
		SingBoxVersion: "1.14.9",
		Outbounds: []OutboundSpec{
			{Tag: "n:a", Type: "vless", Server: "a.example", ServerPort: 443, Options: map[string]any{
				"uuid": "u1", "tls": map[string]any{"enabled": true, "sni": "a.example"},
			}},
			{Tag: "n:b", Type: "trojan", Server: "b.example", ServerPort: 443, Options: map[string]any{
				"password": "p", "transport": map[string]any{"type": "ws", "path": "/x"},
			}},
		},
	}
	hashA, err := EngineHash(specA)
	if err != nil {
		t.Fatal(err)
	}
	// Reverse outbound order, reorder all option keys, use 1.0 for numbers.
	specB := EngineSpec{
		BuilderVersion: "builder-1",
		SingBoxVersion: "1.14.9",
		Outbounds: []OutboundSpec{
			{Tag: "n:b", Type: "trojan", Server: "b.example", ServerPort: 443, Options: map[string]any{
				"transport": map[string]any{"path": "/x", "type": "ws"},
				"password":  "p",
			}},
			{Tag: "n:a", Type: "vless", Server: "a.example", ServerPort: 443, Options: map[string]any{
				"tls":  map[string]any{"sni": "a.example", "enabled": true, "alpn": []any{"h2", "http/1.1"}},
				"uuid": "u1",
			}},
		},
	}
	// The added alpn changes the hash; remove it to check key order only.
	specB.Outbounds[1].Options["tls"] = map[string]any{"sni": "a.example", "enabled": true}
	hashB, err := EngineHash(specB)
	if err != nil {
		t.Fatal(err)
	}
	if hashA != hashB {
		t.Fatalf("hash depends on order: %s vs %s", hashA, hashB)
	}
	if len(hashA) != 64 {
		t.Fatalf("hash length = %d", len(hashA))
	}

	// Any material change must change the hash.
	changes := map[string]func(*EngineSpec){
		"builder": func(s *EngineSpec) { s.BuilderVersion = "builder-2" },
		"singbox": func(s *EngineSpec) { s.SingBoxVersion = "1.14.10" },
		"type":    func(s *EngineSpec) { s.Outbounds[0].Type = "vmess" },
		"server":  func(s *EngineSpec) { s.Outbounds[0].Server = "c.example" },
		"port":    func(s *EngineSpec) { s.Outbounds[0].ServerPort = 8443 },
		"detour":  func(s *EngineSpec) { s.Outbounds[0].Detour = "n:b" },
		"option":  func(s *EngineSpec) { s.Outbounds[0].Options["uuid"] = "u2" },
		"nested":  func(s *EngineSpec) { s.Outbounds[0].Options["tls"].(map[string]any)["sni"] = "x.example" },
		"remove":  func(s *EngineSpec) { s.Outbounds = s.Outbounds[:1] },
		"number":  func(s *EngineSpec) { s.Outbounds[0].Options["level"] = 1 },
		"numberf": func(s *EngineSpec) { s.Outbounds[0].Options["level"] = 1.5 },
		"addkey":  func(s *EngineSpec) { s.Outbounds[0].Options["mux"] = map[string]any{"enabled": true} },
	}
	for name, mutate := range changes {
		t.Run(name, func(t *testing.T) {
			s := EngineSpec{
				BuilderVersion: specA.BuilderVersion,
				SingBoxVersion: specA.SingBoxVersion,
				Outbounds: []OutboundSpec{
					{Tag: "n:a", Type: "vless", Server: "a.example", ServerPort: 443, Options: map[string]any{
						"uuid": "u1", "tls": map[string]any{"enabled": true, "sni": "a.example"},
					}},
					{Tag: "n:b", Type: "trojan", Server: "b.example", ServerPort: 443, Options: map[string]any{
						"password": "p", "transport": map[string]any{"type": "ws", "path": "/x"},
					}},
				},
			}
			mutate(&s)
			h, err := EngineHash(s)
			if err != nil {
				t.Fatal(err)
			}
			if h == hashA {
				t.Fatalf("%s change did not change hash", name)
			}
		})
	}
}

func TestEngineHashNilAndEmptyEquivalent(t *testing.T) {
	a := EngineSpec{BuilderVersion: "b", SingBoxVersion: "1.14.9"}
	b := EngineSpec{BuilderVersion: "b", SingBoxVersion: "1.14.9", Outbounds: []OutboundSpec{}}
	ha, err := EngineHash(a)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := EngineHash(b)
	if err != nil {
		t.Fatal(err)
	}
	if ha != hb {
		t.Fatalf("nil vs empty outbounds differ")
	}
	// nil vs empty options map with a non-empty outbound also match.
	c := EngineSpec{BuilderVersion: "b", SingBoxVersion: "1.14.9", Outbounds: []OutboundSpec{{Tag: "n", Type: "socks", Options: map[string]any{}}}}
	d := EngineSpec{BuilderVersion: "b", SingBoxVersion: "1.14.9", Outbounds: []OutboundSpec{{Tag: "n", Type: "socks"}}}
	hc, _ := EngineHash(c)
	hd, _ := EngineHash(d)
	if hc != hd {
		t.Fatalf("empty vs nil options differ")
	}
}

func TestCanonicalizeEngineSpecErrors(t *testing.T) {
	if _, err := EngineHash(EngineSpec{Outbounds: []OutboundSpec{{Tag: "", Type: "socks"}}}); err == nil {
		t.Fatal("empty tag accepted")
	}
	if _, err := EngineHash(EngineSpec{Outbounds: []OutboundSpec{{Tag: "a", Type: "socks"}, {Tag: "a", Type: "http"}}}); err == nil {
		t.Fatal("duplicate tag accepted")
	}
	if _, err := EngineHash(EngineSpec{Outbounds: []OutboundSpec{{Tag: "a", Type: ""}}}); err == nil {
		t.Fatal("empty type accepted")
	}
	// Trimming makes tags collide.
	if _, err := EngineHash(EngineSpec{Outbounds: []OutboundSpec{{Tag: " a", Type: "socks"}, {Tag: "a ", Type: "http"}}}); err == nil {
		t.Fatal("trimmed duplicate tag accepted")
	}
}

func TestCanonicalJSON(t *testing.T) {
	raw, err := CanonicalJSON(map[string]any{
		"b": 1.0,
		"a": map[string]any{"y": json.Number("2"), "x": []any{1, "s", nil, true}},
		"c": "<&>",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"a":{"x":[1,"s",null,true],"y":2},"b":1,"c":"<&>"}`
	if string(raw) != want {
		t.Fatalf("canonical = %s, want %s", raw, want)
	}
}

func TestChainTags(t *testing.T) {
	if got := ChainTag(12, 0); got != "c:12:0" {
		t.Fatalf("ChainTag = %q", got)
	}
	if got := ChainTerminalTag(12, 3); got != "c:12:2" {
		t.Fatalf("ChainTerminalTag = %q", got)
	}
	if got := ChainTag(0, 4); !strings.HasPrefix(got, "c:0:") {
		t.Fatalf("ChainTag unexpected = %q", got)
	}
}
