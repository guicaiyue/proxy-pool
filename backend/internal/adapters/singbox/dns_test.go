package singbox

import (
	"testing"
	"time"

	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestBuildDNSOptions(t *testing.T) {
	cfg := domain.EngineDNS{
		Servers: []domain.DNSServerSpec{
			{Tag: "local", Type: "local"},
			{Tag: "pp-dns:udp", Type: "udp", Server: "223.5.5.5", ServerPort: 53},
			{Tag: "pp-dns:tls", Type: "tls", Server: "dns.example.com", ServerPort: 853},
			{Tag: "pp-dns:https", Type: "https", Server: "dns.example.com", ServerPort: 443, Path: "/custom"},
		},
		Strategy: domain.DNSStrategyPreferIPv4, DisableCache: true, TimeoutMS: 2500,
	}
	opts, err := buildDNSOptions(cfg)
	if err != nil {
		t.Fatalf("buildDNSOptions: %v", err)
	}
	if len(opts.Servers) != 4 {
		t.Fatalf("servers = %d, want 4", len(opts.Servers))
	}
	if opts.Strategy != option.DomainStrategy(C.DomainStrategyPreferIPv4) || !opts.DisableCache || time.Duration(opts.Timeout) != 2500*time.Millisecond {
		t.Fatalf("client options = strategy %v cache %v timeout %v", opts.Strategy, opts.DisableCache, time.Duration(opts.Timeout))
	}
	if opts.Servers[0].Type != "local" || opts.Servers[0].Tag != "local" {
		t.Fatalf("local server = %+v", opts.Servers[0])
	}
	udp, ok := opts.Servers[1].Options.(*option.RemoteDNSServerOptions)
	if !ok || udp.Server != "223.5.5.5" || udp.ServerPort != 53 || udp.DomainResolver == nil || udp.DomainResolver.Server != "local" {
		t.Fatalf("udp server = %#v", opts.Servers[1].Options)
	}
	tls, ok := opts.Servers[2].Options.(*option.RemoteTLSDNSServerOptions)
	if !ok || tls.Server != "dns.example.com" || tls.ServerPort != 853 || tls.TLS == nil || !tls.TLS.Enabled || tls.TLS.ServerName != "dns.example.com" {
		t.Fatalf("tls server = %#v", opts.Servers[2].Options)
	}
	https, ok := opts.Servers[3].Options.(*option.RemoteHTTPSDNSServerOptions)
	if !ok || https.Path != "/custom" || https.TLS == nil || https.ServerPort != 443 {
		t.Fatalf("https server = %#v", opts.Servers[3].Options)
	}
}

func TestBuildDNSOptionsDefaultsLocal(t *testing.T) {
	opts, err := buildDNSOptions(domain.EngineDNS{})
	if err != nil {
		t.Fatal(err)
	}
	if len(opts.Servers) != 1 || opts.Servers[0].Type != "local" {
		t.Fatalf("servers = %+v", opts.Servers)
	}
	if opts.Timeout != 3_000_000_000 { // 3s in nanoseconds
		t.Fatalf("timeout = %v", time.Duration(opts.Timeout))
	}
}
