package probe

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type directProvider struct {
	calls atomic.Int32
}

func (p *directProvider) DialerFor(ctx context.Context, target app.ProbeTarget) (DialFunc, error) {
	p.calls.Add(1)
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, network, address)
	}, nil
}

type errorProvider struct{ err error }

func (p *errorProvider) DialerFor(ctx context.Context, target app.ProbeTarget) (DialFunc, error) {
	return nil, p.err
}

func TestProbeNodeSuccessAndExitProfile(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/generate_204", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ip":"203.0.113.9","city":"Ashburn","country":"US","org":"AS13335 Cloudflare, Inc.","privacy":{"hosting":true,"proxy":false,"vpn":false,"tor":false}}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	fixed := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	provider := &directProvider{}
	p := &Prober{Dialers: provider, Now: func() time.Time { return fixed }}
	out, err := p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/generate_204"}, IPURLs: []string{srv.URL + "/json"}, TimeoutMS: 3000, Source: "active",
	})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK || out.LatencyMS < 1 {
		t.Fatalf("outcome = %+v", out)
	}
	if !out.At.Equal(fixed) || out.Target.NodeKey != "nk_a" {
		t.Fatalf("outcome target/at = %+v", out)
	}
	if out.ExitProfile == nil {
		t.Fatalf("missing exit profile")
	}
	ep := out.ExitProfile
	if ep.ExitIP != "203.0.113.9" || ep.Country != "US" || ep.City != "Ashburn" || ep.ASN != 13335 ||
		ep.Org != "Cloudflare, Inc." || !ep.Hosting || ep.Proxy {
		t.Fatalf("exit profile = %+v", *ep)
	}
	if provider.calls.Load() != 1 {
		t.Fatalf("dialer provider calls = %d", provider.calls.Load())
	}

	// Latency only (no IPURLs) leaves ExitProfile nil.
	out, err = p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetChain, ChainID: 7}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/generate_204"}, TimeoutMS: 3000,
	})
	if err != nil || !out.OK || out.ExitProfile != nil {
		t.Fatalf("latency-only outcome = %+v, err=%v", out, err)
	}
}

func TestProbeFailureModes(t *testing.T) {
	var hits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/bad", func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	})
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(150 * time.Millisecond)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/ok204", func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/profile500", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	p := &Prober{Dialers: &directProvider{}}

	// Non-200/204 status: OK=false, nil error, profile not fetched.
	out, err := p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/bad"}, IPURLs: []string{srv.URL + "/profile500"}, TimeoutMS: 2000,
	})
	if err != nil {
		t.Fatalf("status failure returned err: %v", err)
	}
	if out.OK || !strings.Contains(out.Error, "unexpected status 502") || out.LatencyMS != 0 || out.ExitProfile != nil {
		t.Fatalf("status failure outcome = %+v", out)
	}
	if hits.Load() != 1 {
		t.Fatalf("profile endpoint was fetched after latency failure (hits=%d)", hits.Load())
	}

	// Timeout: OK=false, nil error.
	out, err = p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/slow"}, TimeoutMS: 30,
	})
	if err != nil {
		t.Fatalf("timeout returned err: %v", err)
	}
	if out.OK || out.Error == "" {
		t.Fatalf("timeout outcome = %+v", out)
	}

	// Profile failure after latency success keeps OK=true with nil profile.
	out, err = p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/ok204"}, IPURLs: []string{srv.URL + "/profile500"}, TimeoutMS: 2000,
	})
	if err != nil || !out.OK || out.ExitProfile != nil {
		t.Fatalf("profile-failure outcome = %+v, err=%v", out, err)
	}

	// Dialer provider failure: OK=false, nil error.
	pf := &Prober{Dialers: &errorProvider{err: errors.New("no outbound for node")}}
	out, err = pf.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/ok204"}, TimeoutMS: 1000,
	})
	if err != nil {
		t.Fatalf("dialer error returned err: %v", err)
	}
	if out.OK || !strings.Contains(out.Error, "dialer unavailable") {
		t.Fatalf("dialer-unavailable outcome = %+v", out)
	}

	// Unknown target kind and invalid URLs return errors.
	if _, err := p.Probe(context.Background(), app.ProbeTarget{Kind: "bogus"}, app.ProbeOptions{LatencyURLs: []string{srv.URL + "/ok204"}}); err == nil {
		t.Fatalf("unknown target kind accepted")
	}
	if _, err := p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode}, app.ProbeOptions{LatencyURLs: []string{"ftp://x.example/204"}}); err == nil {
		t.Fatalf("non-http latency URL accepted")
	}
	if _, err := p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode}, app.ProbeOptions{LatencyURLs: []string{srv.URL + "/ok204"}, IPURLs: []string{"not a url"}}); err == nil {
		t.Fatalf("invalid IP URL accepted")
	}
}

func TestProbeEntryTargetThroughSOCKS5(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/generate_204", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	addr, gotUser, gotPass := startTestSOCKS5(t, "entryuser", "entrypass")
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := net.LookupPort("tcp", portStr)
	_ = host

	p := &Prober{} // entry probes do not need a DialerProvider
	out, err := p.Probe(context.Background(), app.ProbeTarget{
		Kind: app.ProbeTargetEntry, EntryID: 3, ListenHost: "127.0.0.1", Port: port,
		Username: "entryuser", Password: "entrypass",
	}, app.ProbeOptions{LatencyURLs: []string{srv.URL + "/generate_204"}, TimeoutMS: 3000})
	if err != nil {
		t.Fatalf("entry probe: %v", err)
	}
	if !out.OK || out.LatencyMS < 1 {
		t.Fatalf("entry probe outcome = %+v", out)
	}
	if got := gotUser.Load(); got != "entryuser" {
		t.Fatalf("socks5 user = %v", got)
	}
	if got := gotPass.Load(); got != "entrypass" {
		t.Fatalf("socks5 pass = %v", got)
	}

	// Wrong credentials: authentication fails -> OK=false with nil error.
	bad := &Prober{}
	out, err = bad.Probe(context.Background(), app.ProbeTarget{
		Kind: app.ProbeTargetEntry, ListenHost: "127.0.0.1", Port: port,
		Username: "entryuser", Password: "wrong",
	}, app.ProbeOptions{LatencyURLs: []string{srv.URL + "/generate_204"}, TimeoutMS: 2000})
	if err != nil {
		t.Fatalf("bad-cred probe err: %v", err)
	}
	if out.OK || out.Error == "" {
		t.Fatalf("bad-cred outcome = %+v", out)
	}
}

func TestParseExitProfileProviders(t *testing.T) {
	cases := []struct {
		name string
		body string
		want domain.ExitProfile
	}{
		{
			name: "ipify",
			body: `{"ip":"198.51.100.7"}`,
			want: domain.ExitProfile{ExitIP: "198.51.100.7", NetworkType: domain.NetworkTypeUnknown},
		},
		{
			name: "ipinfo",
			body: `{"ip":"203.0.113.1","city":"Frankfurt","country":"DE","org":"AS24940 Hetzner Online GmbH","privacy":{"hosting":true,"proxy":false,"vpn":false}}`,
			want: domain.ExitProfile{ExitIP: "203.0.113.1", Country: "DE", City: "Frankfurt", ASN: 24940, Org: "Hetzner Online GmbH", Hosting: true, NetworkType: domain.NetworkTypeDatacenter, GeoSource: "ipinfo"},
		},
		{
			name: "ip-api",
			body: `{"query":"192.0.2.5","countryCode":"US","city":"Dallas","as":"AS13335 Cloudflare, Inc.","org":"Cloudflare, Inc.","hosting":true,"proxy":true}`,
			want: domain.ExitProfile{ExitIP: "192.0.2.5", Country: "US", City: "Dallas", ASN: 13335, Org: "Cloudflare, Inc.", Hosting: true, Proxy: true, NetworkType: domain.NetworkTypeDatacenter, GeoSource: "ip-api"},
		},
		{
			name: "ipwhois",
			body: `{"ip":"192.0.2.8","country_code":"NL","city":"Amsterdam","connection":{"asn":9009,"org":"M247 Europe SRL","isp":"M247"},"security":{"hosting":false,"proxy":false,"vpn":true}}`,
			want: domain.ExitProfile{ExitIP: "192.0.2.8", Country: "NL", City: "Amsterdam", ASN: 9009, Org: "M247 Europe SRL", Proxy: true, NetworkType: domain.NetworkTypeProxy, GeoSource: "ipwho"},
		},
		{
			name: "ipapi-co",
			body: `{"ip":"192.0.2.9","country_code":"JP","city":"Tokyo","org":"Example ISP","asn":"AS64500"}`,
			want: domain.ExitProfile{ExitIP: "192.0.2.9", Country: "JP", City: "Tokyo", ASN: 64500, Org: "Example ISP", NetworkType: domain.NetworkTypeUnknown, GeoSource: "ipapi.co"},
		},
	}
	for _, tc := range cases {
		got, err := ParseExitProfile([]byte(tc.body))
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s:\n got %+v\nwant %+v", tc.name, got, tc.want)
		}
	}
	for _, bad := range []string{"not json", `[1,2]`, `null`, `{"ip":`} {
		if _, err := ParseExitProfile([]byte(bad)); err == nil {
			t.Errorf("bad payload %q accepted", bad)
		}
	}
}

func TestParseASN(t *testing.T) {
	cases := []struct {
		in  string
		asn int
		org string
	}{
		{"AS13335 Cloudflare, Inc.", 13335, "Cloudflare, Inc."},
		{"as13335", 13335, ""},
		{"13335", 13335, ""},
		{"", 0, ""},
		{"AS", 0, ""},
		{"no digits", 0, ""},
	}
	for _, c := range cases {
		asn, org := domain.ParseASN(c.in)
		if asn != c.asn || org != c.org {
			t.Errorf("parseASN(%q) = %d, %q; want %d, %q", c.in, asn, org, c.asn, c.org)
		}
	}
}

// startTestSOCKS5 runs a minimal SOCKS5 server (no-auth or user/pass) that
// relays CONNECT requests to the requested destination. It records the
// credentials seen.
func startTestSOCKS5(t *testing.T, wantUser, wantPass string) (addr string, gotUser, gotPass *atomic.Value) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	gu := &atomic.Value{}
	gp := &atomic.Value{}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveTestSOCKS5(conn, wantUser, wantPass, gu, gp)
		}
	}()
	return ln.Addr().String(), gu, gp
}

func serveTestSOCKS5(conn net.Conn, wantUser, wantPass string, gotUser, gotPass *atomic.Value) {
	defer func() { _ = conn.Close() }()
	head := make([]byte, 2)
	if _, err := io.ReadFull(conn, head); err != nil || head[0] != 5 {
		return
	}
	methods := make([]byte, int(head[1]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return
	}
	hasUserPass := false
	for _, m := range methods {
		if m == 0x02 {
			hasUserPass = true
		}
	}
	if wantUser != "" {
		if !hasUserPass {
			_, _ = conn.Write([]byte{5, 0xff})
			return
		}
		if _, err := conn.Write([]byte{5, 0x02}); err != nil {
			return
		}
		ver := make([]byte, 2)
		if _, err := io.ReadFull(conn, ver); err != nil {
			return
		}
		u := make([]byte, int(ver[1]))
		if _, err := io.ReadFull(conn, u); err != nil {
			return
		}
		pl := make([]byte, 1)
		if _, err := io.ReadFull(conn, pl); err != nil {
			return
		}
		p := make([]byte, int(pl[0]))
		if _, err := io.ReadFull(conn, p); err != nil {
			return
		}
		gotUser.Store(string(u))
		gotPass.Store(string(p))
		if string(u) != wantUser || string(p) != wantPass {
			_, _ = conn.Write([]byte{1, 1})
			return
		}
		if _, err := conn.Write([]byte{1, 0}); err != nil {
			return
		}
	} else {
		if _, err := conn.Write([]byte{5, 0}); err != nil {
			return
		}
	}
	req := make([]byte, 4)
	if _, err := io.ReadFull(conn, req); err != nil || req[0] != 5 || req[1] != 1 {
		return
	}
	var host string
	switch req[3] {
	case 0x01:
		ip := make([]byte, 4)
		if _, err := io.ReadFull(conn, ip); err != nil {
			return
		}
		host = net.IP(ip).String()
	case 0x03:
		l := make([]byte, 1)
		if _, err := io.ReadFull(conn, l); err != nil {
			return
		}
		name := make([]byte, int(l[0]))
		if _, err := io.ReadFull(conn, name); err != nil {
			return
		}
		host = string(name)
	case 0x04:
		ip := make([]byte, 16)
		if _, err := io.ReadFull(conn, ip); err != nil {
			return
		}
		host = net.IP(ip).String()
	default:
		return
	}
	pb := make([]byte, 2)
	if _, err := io.ReadFull(conn, pb); err != nil {
		return
	}
	port := int(binary.BigEndian.Uint16(pb))
	target, err := net.DialTimeout("tcp", net.JoinHostPort(host, itoa(port)), 2*time.Second)
	if err != nil {
		_, _ = conn.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	defer func() { _ = target.Close() }()
	if _, err := conn.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0}); err != nil {
		return
	}
	done := make(chan struct{}, 1)
	go func() {
		_, _ = io.Copy(target, conn)
		done <- struct{}{}
	}()
	_, _ = io.Copy(conn, target)
	<-done
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

type fakeNodeDialer struct {
	gotKey  domain.NodeKey
	gotHost string
	gotPort uint16
	gotNet  string
}

func (f *fakeNodeDialer) DialNode(ctx context.Context, key domain.NodeKey, network, host string, port uint16) (net.Conn, error) {
	f.gotKey, f.gotNet, f.gotHost, f.gotPort = key, network, host, port
	var d net.Dialer
	return d.DialContext(ctx, network, net.JoinHostPort(host, itoa(int(port))))
}

func TestRuntimeDialersNodeAndChain(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	node := &fakeNodeDialer{}
	rd := &RuntimeDialers{Nodes: node}
	p := &Prober{Dialers: rd}
	out, err := p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_x"}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/generate_204"}, TimeoutMS: 2000,
	})
	if err != nil || !out.OK {
		t.Fatalf("node probe through RuntimeDialers = %+v, %v", out, err)
	}
	if node.gotKey != "nk_x" || node.gotNet != "tcp" || node.gotHost != "127.0.0.1" || node.gotPort == 0 {
		t.Fatalf("DialNode args = key=%q net=%q host=%q port=%d", node.gotKey, node.gotNet, node.gotHost, node.gotPort)
	}
	if _, err := rd.DialerFor(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetEntry}); err == nil {
		t.Fatalf("entry target accepted by RuntimeDialers")
	}
	if _, err := (&RuntimeDialers{}).DialerFor(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode}); err == nil {
		t.Fatalf("missing node dialer accepted")
	}
	if _, err := (&RuntimeDialers{}).DialerFor(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetChain}); err == nil {
		t.Fatalf("missing chain dialer accepted")
	}
}

func TestParseExitProfileGeoFieldsAndClassification(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		country     string
		city        string
		lat         float64
		lon         float64
		networkType string
		source      string
		hosting     bool
		proxy       bool
		mobile      bool
	}{
		{
			name:    "ip-api batch residential coordinates",
			body:    `{"status":"success","query":"118.167.211.143","countryCode":"TW","city":"Taipei","lat":25.053,"lon":121.5259,"as":"AS3462 Data Communication Business Group","org":"Chunghwa Telecom Co. Ltd.","mobile":false,"proxy":false,"hosting":false}`,
			country: "TW", city: "Taipei", lat: 25.053, lon: 121.5259,
			networkType: domain.NetworkTypeResidential, source: "ip-api",
		},
		{
			name:    "ip-api datacenter",
			body:    `{"status":"success","query":"203.0.113.5","countryCode":"US","city":"Ashburn","lat":39.0438,"lon":-77.4874,"org":"Amazon","mobile":false,"proxy":false,"hosting":true}`,
			country: "US", city: "Ashburn", lat: 39.0438, lon: -77.4874,
			networkType: domain.NetworkTypeDatacenter, source: "ip-api", hosting: true,
		},
		{
			name:    "ip-api mobile",
			body:    `{"query":"203.0.113.6","countryCode":"US","city":"Denver","lat":39.7,"lon":-105.0,"mobile":true,"proxy":false,"hosting":false}`,
			country: "US", city: "Denver", lat: 39.7, lon: -105.0,
			networkType: domain.NetworkTypeMobile, source: "ip-api", mobile: true,
		},
		{
			name:    "ipapi.is datacenter",
			body:    `{"ip":"203.0.113.7","country_code":"DE","city":"Berlin","location":{"latitude":52.52,"longitude":13.405},"asn":{"asn":24940,"org":"Hetzner"},"company":{"name":"Hetzner"},"is_datacenter":true,"is_vpn":false,"is_proxy":false,"is_tor":false}`,
			country: "DE", city: "Berlin", lat: 52.52, lon: 13.405,
			networkType: domain.NetworkTypeDatacenter, source: "ipapi.is", hosting: true,
		},
		{
			name:    "ipinfo loc string and privacy flags",
			body:    `{"ip":"203.0.113.8","country":"FR","city":"Paris","loc":"48.8566,2.3522","org":"AS1234 Example SAS","privacy":{"hosting":false,"proxy":false,"vpn":false}}`,
			country: "FR", city: "Paris", lat: 48.8566, lon: 2.3522,
			networkType: domain.NetworkTypeResidential, source: "ipinfo",
		},
		{
			name:    "ipwho proxy",
			body:    `{"ip":"203.0.113.9","country_code":"NL","city":"Amsterdam","latitude":52.3676,"longitude":4.9041,"connection":{"asn":9009,"org":"M247 Europe SRL"},"security":{"proxy":true,"vpn":false,"hosting":false}}`,
			country: "NL", city: "Amsterdam", lat: 52.3676, lon: 4.9041,
			networkType: domain.NetworkTypeProxy, source: "ipwho", proxy: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := ParseExitProfile([]byte(tc.body))
			if err != nil {
				t.Fatalf("ParseExitProfile: %v", err)
			}
			if p.Country != tc.country || p.City != tc.city {
				t.Errorf("country/city = %q/%q, want %q/%q", p.Country, p.City, tc.country, tc.city)
			}
			if p.Latitude == nil || p.Longitude == nil || *p.Latitude != tc.lat || *p.Longitude != tc.lon {
				t.Errorf("lat/lon = %v/%v, want %v/%v", p.Latitude, p.Longitude, tc.lat, tc.lon)
			}
			if p.NetworkType != tc.networkType || p.GeoSource != tc.source {
				t.Errorf("network_type/source = %q/%q, want %q/%q", p.NetworkType, p.GeoSource, tc.networkType, tc.source)
			}
			if p.Hosting != tc.hosting || p.Proxy != tc.proxy || p.Mobile != tc.mobile {
				t.Errorf("flags h/p/m = %v/%v/%v, want %v/%v/%v", p.Hosting, p.Proxy, p.Mobile, tc.hosting, tc.proxy, tc.mobile)
			}
		})
	}
}
