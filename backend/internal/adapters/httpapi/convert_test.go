package httpapi

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestConvertDNSGeoFields(t *testing.T) {
	lat, lon := 25.053, 121.5259
	p := profileToGen(domain.NodeProfile{
		ExitIP: "118.167.211.143", Country: "TW", City: "Taipei", ASN: 3462,
		Latitude: &lat, Longitude: &lon, NetworkType: domain.NetworkTypeResidential,
		GeoSource: "ip-api", Hosting: false, Proxy: false,
		Purity:    domain.Purity{Score: 100, Label: "clean", RulesVersion: "purity-v1"},
		UpdatedAt: time.Now().UTC(),
	})
	if p.Latitude == nil || *p.Latitude != 25.053 || p.NetworkType == nil || *p.NetworkType != "residential" ||
		p.GeoSource == nil || *p.GeoSource != "ip-api" || p.Hosting == nil || *p.Hosting {
		t.Fatalf("profile = %+v", p)
	}

	dns := []string{"https://dns.alidns.com/dns-query"}
	base := nodeBaseToGen(domain.NodeBase{Key: "nk_a", Name: "A", DNSServers: dns, Tags: []string{}, Sources: []domain.SourceRef{}})
	if base.DnsServers == nil || len(*base.DnsServers) != 1 || (*base.DnsServers)[0] != dns[0] {
		t.Fatalf("node base dns = %+v", base.DnsServers)
	}
	n := nodeToGen(domain.Node{NodeBase: domain.NodeBase{Key: "nk_a", DNSServers: dns, Tags: []string{}, Sources: []domain.SourceRef{}}})
	if n.DnsServers == nil || len(*n.DnsServers) != 1 {
		t.Fatalf("node dns = %+v", n.DnsServers)
	}

	src := sourceToGen(domain.Source{Options: domain.SourceOptions{HeaderNames: []string{}, DNSServers: dns}})
	if src.Options.DnsServers == nil || len(*src.Options.DnsServers) != 1 {
		t.Fatalf("source dns = %+v", src.Options.DnsServers)
	}

	settings := settingsToGen(domain.Settings{
		Revision: "r1", DNSServers: dns, DNSStrategy: "ipv4_only", DNSDisableCache: true, DNSTimeoutMS: 2500,
		ProbeGeoURL: "http://ip-api.com/batch", ProbeGeoFallbackURL: "https://ipwho.is/{ip}", ProbeGeoTTLS: 600,
		LogLevel: "info",
	})
	if len(settings.DnsServers) != 1 || settings.DnsStrategy != "ipv4_only" || !settings.DnsDisableCache ||
		settings.DnsTimeoutMs != 2500 || settings.ProbeGeoUrl != "http://ip-api.com/batch" ||
		settings.ProbeGeoFallbackUrl != "https://ipwho.is/{ip}" || settings.ProbeGeoTtlS != 600 {
		t.Fatalf("settings = %+v", settings)
	}

	patchDNS := []string{"udp://223.5.5.5"}
	np := nodePatchFromGen(genNodePatch(patchDNS))
	if np.DNSServers == nil || len(*np.DNSServers) != 1 || (*np.DNSServers)[0] != "udp://223.5.5.5" {
		t.Fatalf("node patch = %+v", np)
	}
	m := settingsPatchToMap(genSettingsPatch(patchDNS))
	if got, ok := m["dns_servers"].([]string); !ok || len(got) != 1 || got[0] != "udp://223.5.5.5" {
		t.Fatalf("settings patch dns = %#v", m["dns_servers"])
	}
	if m["dns_strategy"] != "ipv4_only" || m["dns_disable_cache"] != true || m["dns_timeout_ms"] != 2500 {
		t.Fatalf("settings patch = %#v", m)
	}
}
