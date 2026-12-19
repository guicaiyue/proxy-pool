package domain

import (
	"errors"
	"testing"
)

func TestParseDNSServerForms(t *testing.T) {
	cases := []struct {
		in         string
		wantType   string
		wantServer string
		wantPort   uint16
		wantPath   string
		wantLocal  bool
	}{
		{in: "system", wantType: "local", wantLocal: true},
		{in: "local", wantType: "local", wantLocal: true},
		{in: "223.5.5.5", wantType: "udp", wantServer: "223.5.5.5", wantPort: 53},
		{in: "udp://223.5.5.5", wantType: "udp", wantServer: "223.5.5.5", wantPort: 53},
		{in: "udp://223.5.5.5:5353", wantType: "udp", wantServer: "223.5.5.5", wantPort: 5353},
		{in: "tcp://dns.example.com", wantType: "tcp", wantServer: "dns.example.com", wantPort: 53},
		{in: "tls://dns.example.com", wantType: "tls", wantServer: "dns.example.com", wantPort: 853},
		{in: "tls://dns.example.com:8853", wantType: "tls", wantServer: "dns.example.com", wantPort: 8853},
		{in: "https://dns.alidns.com/dns-query", wantType: "https", wantServer: "dns.alidns.com", wantPort: 443, wantPath: "/dns-query"},
		{in: "https://dns.example.com:8443/custom", wantType: "https", wantServer: "dns.example.com", wantPort: 8443, wantPath: "/custom"},
		{in: "https://dns.example.com", wantType: "https", wantServer: "dns.example.com", wantPort: 443, wantPath: "/dns-query"},
		{in: "HTTPS://DNS.Example.COM/dns-query", wantType: "https", wantServer: "dns.example.com", wantPort: 443, wantPath: "/dns-query"},
	}
	for _, tc := range cases {
		got, err := ParseDNSServer(tc.in)
		if err != nil {
			t.Errorf("ParseDNSServer(%q): %v", tc.in, err)
			continue
		}
		if got.Type != tc.wantType || got.Server != tc.wantServer || got.ServerPort != tc.wantPort || got.Path != tc.wantPath {
			t.Errorf("ParseDNSServer(%q) = %+v", tc.in, got)
		}
		if tc.wantLocal && got.Tag != LocalDNSTag {
			t.Errorf("ParseDNSServer(%q) tag = %q, want local", tc.in, got.Tag)
		}
		if !tc.wantLocal && got.Tag == "" {
			t.Errorf("ParseDNSServer(%q) empty tag", tc.in)
		}
		// Same canonical URI maps to the same tag.
		again, _ := ParseDNSServer(tc.in)
		if again.Tag != got.Tag {
			t.Errorf("tag not deterministic for %q", tc.in)
		}
	}
}

func TestParseDNSServerRejectsInvalid(t *testing.T) {
	bad := []string{
		"", "   ", "http://dns.example.com", "ftp://1.1.1.1", "udp://", "udp://1.1.1.1:0",
		"udp://1.1.1.1:70000", "udp://user:pass@1.1.1.1", "https://dns.example.com/dns-query?x=1",
		"https://dns.example.com/dns-query#frag", "tls://dns.example.com/path", "udp://bad host",
		"udp://-bad.example.com",
	}
	for _, in := range bad {
		if _, err := ParseDNSServer(in); err == nil {
			t.Errorf("ParseDNSServer(%q) accepted", in)
		} else if !errors.Is(err, ErrInvalid) {
			t.Errorf("ParseDNSServer(%q) err = %v, want ErrInvalid", in, err)
		}
	}
}

func TestNormalizeDNSServersDedupes(t *testing.T) {
	got, err := NormalizeDNSServers([]string{
		"https://dns.alidns.com/dns-query", "https://DNS.ALIDNS.COM:443/dns-query",
		"udp://223.5.5.5", "223.5.5.5:53", "system", "local",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("normalized = %+v, want 3 unique servers", got)
	}
	if got[0].Type != "https" || got[1].Type != "udp" || got[2].Tag != LocalDNSTag {
		t.Fatalf("normalized = %+v", got)
	}
}

func TestNormalizeDNSConfigDefaultsAndHash(t *testing.T) {
	cfg, err := NormalizeDNSConfig(nil, "", false, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Servers) != 1 || cfg.Servers[0].Tag != LocalDNSTag || cfg.Strategy != DefaultDNSStrategy || cfg.TimeoutMS != DefaultDNSTimeoutMS {
		t.Fatalf("default config = %+v", cfg)
	}
	withDoH, err := NormalizeDNSConfig([]string{"https://dns.alidns.com/dns-query"}, "ipv4_only", true, 2500)
	if err != nil {
		t.Fatal(err)
	}
	if len(withDoH.Servers) != 2 || withDoH.Strategy != "ipv4_only" || !withDoH.DisableCache || withDoH.TimeoutMS != 2500 {
		t.Fatalf("doh config = %+v", withDoH)
	}
	deferOpts := withDoH.DomainResolverOptions("pp-dns:test")
	if deferOpts["server"] != "pp-dns:test" || deferOpts["strategy"] != "ipv4_only" || deferOpts["disable_cache"] != true || deferOpts["timeout"] != "2500ms" {
		t.Fatalf("resolver options = %#v", deferOpts)
	}
	if _, err := NormalizeDNSConfig(nil, "bogus", false, 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad strategy err = %v", err)
	}
	if _, err := NormalizeDNSConfig([]string{"http://bad"}, "", false, 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad server err = %v", err)
	}
}
