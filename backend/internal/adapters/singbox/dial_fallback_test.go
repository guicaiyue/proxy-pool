package singbox

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mDNS "github.com/miekg/dns"
	"github.com/sagernet/sing-box"
	sdns "github.com/sagernet/sing-box/dns"
	"github.com/sagernet/sing-box/option"
	singjson "github.com/sagernet/sing/common/json"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	rt "github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// The fallback lab reproduces "one A record accepts TCP but does not serve
// the port" without any external name: loopback addresses stand for the
// server addresses, a scripted UDP DNS server controls the answer order, and
// a real AnyTLS inbound is the working server.
const (
	labGoodA = "127.0.0.2"
	labGoodB = "127.0.0.3"
	labBad   = "127.0.0.4"
	labName  = "node.fallback.test"
	labDNS   = "pp-dns:lab"
)

// labDNSServer answers A queries for any name from a script and returns an
// empty NOERROR answer for AAAA.
type labDNSServer struct {
	port uint16

	mu      sync.Mutex
	answer  func(query int) []string
	queries int
}

func startLabDNS(t *testing.T, answer func(query int) []string) *labDNSServer {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	d := &labDNSServer{answer: answer, port: uint16(pc.LocalAddr().(*net.UDPAddr).Port)}
	srv := &mDNS.Server{PacketConn: pc, Handler: mDNS.HandlerFunc(func(w mDNS.ResponseWriter, r *mDNS.Msg) {
		q := r.Question[0]
		var addrs []netip.Addr
		if q.Qtype == mDNS.TypeA {
			d.mu.Lock()
			n := d.queries
			d.queries++
			list := d.answer(n)
			d.mu.Unlock()
			for _, s := range list {
				addrs = append(addrs, netip.MustParseAddr(s))
			}
		}
		_ = w.WriteMsg(sdns.FixedResponse(r.Id, q, addrs, 60))
	})}
	go func() { _ = srv.ActivateAndServe() }()
	t.Cleanup(func() { _ = srv.Shutdown() })
	return d
}

func (d *labDNSServer) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.queries
}

// labDropListener accepts TCP and closes the connection at once, so a client
// gets a successful connect followed by EOF in the handshake.
type labDropListener struct {
	accepts atomic.Int64
}

func startLabDrop(t *testing.T, ip string, port uint16) *labDropListener {
	t.Helper()
	ln, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(int(port))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	l := &labDropListener{}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			l.accepts.Add(1)
			_ = c.Close()
		}
	}()
	return l
}

func startLabEcho(t *testing.T) uint16 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(c, c)
			}()
		}
	}()
	return uint16(ln.Addr().(*net.TCPAddr).Port)
}

// labFreePort returns a TCP port that is free on every given loopback address.
func labFreePort(t *testing.T, ips ...string) uint16 {
	t.Helper()
	for range 50 {
		ln, err := net.Listen("tcp", net.JoinHostPort(ips[0], "0"))
		if err != nil {
			t.Skipf("loopback alias %s is not usable here: %v", ips[0], err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()
		free := true
		for _, ip := range ips[1:] {
			l2, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
			if err != nil {
				if !isAddrInUse(err) {
					t.Skipf("loopback alias %s is not usable here: %v", ip, err)
				}
				free = false
				break
			}
			_ = l2.Close()
		}
		if free {
			return uint16(port)
		}
	}
	t.Fatal("no port free on every lab address")
	return 0
}

func isAddrInUse(err error) bool {
	return strings.Contains(err.Error(), "address already in use")
}

func labCertificate(t *testing.T) (certLines, keyLines []string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: labName},
		DNSNames:     []string{labName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := strings.TrimSpace(string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})))
	keyPEM := strings.TrimSpace(string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})))
	return strings.Split(certPEM, "\n"), strings.Split(keyPEM, "\n")
}

// startLabServer runs one TLS proxy inbound of the given type (anytls or
// trojan) per listen address on port. It is a separate plain sing-box Box: the
// engine under test only has outbounds.
func startLabServer(t *testing.T, inboundType string, port uint16, listens ...string) {
	t.Helper()
	cert, key := labCertificate(t)
	inbounds := make([]any, 0, len(listens))
	for i, listen := range listens {
		inbounds = append(inbounds, map[string]any{
			"type": inboundType, "tag": fmt.Sprintf("in-%d", i), "listen": listen, "listen_port": port,
			"users": []any{map[string]any{"name": "lab", "password": "lab-password"}},
			"tls":   map[string]any{"enabled": true, "certificate": cert, "key": key},
		})
	}
	raw, err := json.Marshal(map[string]any{
		"log":       map[string]any{"disabled": true},
		"inbounds":  inbounds,
		"outbounds": []any{map[string]any{"type": "direct", "tag": "direct"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := newBoxContext()
	opts, err := singjson.UnmarshalExtendedContext[option.Options](ctx, raw)
	if err != nil {
		cancel()
		t.Fatalf("parse lab server options: %v", err)
	}
	bx, err := box.New(box.Options{Context: ctx, Options: opts})
	if err != nil {
		cancel()
		t.Fatalf("lab server box.New: %v", err)
	}
	if err := bx.Start(); err != nil {
		cancel()
		t.Fatalf("lab server start: %v", err)
	}
	t.Cleanup(func() {
		_ = bx.Close()
		cancel()
	})
}

func labAnyTLSOutbound(tag, server string, port uint16, detour string) domain.OutboundSpec {
	return domain.OutboundSpec{
		Tag:        tag,
		Type:       "anytls",
		Server:     server,
		ServerPort: port,
		Detour:     detour,
		Options: map[string]any{
			"password": "lab-password",
			"tls":      map[string]any{"enabled": true, "server_name": labName, "insecure": true},
		},
	}
}

// fallbackLab is one engine under test plus its scripted surroundings.
type fallbackLab struct {
	eng      *Engine
	dns      *labDNSServer
	port     uint16
	echoPort uint16

	mu        sync.Mutex
	fallbacks []DialFallback
}

type labOptions struct {
	// good lists the addresses served by the AnyTLS server; drop lists the
	// addresses that accept TCP and close; closed lists addresses the answer
	// may name on which nothing listens.
	good, drop, closed []string
	answer             func(query int) []string
	// cache enables the DNS cache (production default is disabled).
	cache bool
	// outbounds builds the engine outbounds for the lab port.
	outbounds func(port uint16) []domain.OutboundSpec
	// serverType is the inbound type on the good addresses (default anytls).
	serverType string
}

func newFallbackLab(t *testing.T, o labOptions) (*fallbackLab, map[string]*labDropListener) {
	t.Helper()
	all := append(append(append([]string(nil), o.good...), o.drop...), o.closed...)
	port := labFreePort(t, all...)
	if len(o.good) > 0 {
		serverType := o.serverType
		if serverType == "" {
			serverType = "anytls"
		}
		startLabServer(t, serverType, port, o.good...)
	}
	drops := make(map[string]*labDropListener, len(o.drop))
	for _, ip := range o.drop {
		drops[ip] = startLabDrop(t, ip, port)
	}
	lab := &fallbackLab{port: port, echoPort: startLabEcho(t), dns: startLabDNS(t, o.answer)}

	dns := domain.EngineDNS{
		Servers: []domain.DNSServerSpec{
			{Tag: domain.LocalDNSTag, Type: "local"},
			{Tag: labDNS, Type: "udp", Server: "127.0.0.1", ServerPort: lab.dns.port},
		},
		Strategy:     domain.DNSStrategyPreferIPv4,
		DisableCache: !o.cache,
		TimeoutMS:    3000,
	}
	outbounds := o.outbounds(port)
	for i := range outbounds {
		// Same shape runtime.BuildSpec gives every node and chain hop.
		outbounds[i].Options["domain_resolver"] = dns.DomainResolverOptions(labDNS)
	}
	b := NewBuilder()
	b.OnDialFallback = func(f DialFallback) {
		lab.mu.Lock()
		lab.fallbacks = append(lab.fallbacks, f)
		lab.mu.Unlock()
	}
	spec, err := domain.CanonicalizeEngineSpec(domain.EngineSpec{
		BuilderVersion: b.BuilderVersion(),
		SingBoxVersion: b.SingBoxVersion(),
		DNS:            dns,
		Outbounds:      outbounds,
	})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := b.Build(context.Background(), spec)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	lab.eng = eng.(*Engine)
	t.Cleanup(func() { _ = lab.eng.Close() })
	return lab, drops
}

func (l *fallbackLab) reported() []DialFallback {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]DialFallback(nil), l.fallbacks...)
}

// dialEcho dials the echo server through tag and checks one round trip, so a
// lazily established stream only counts when the tunnel really works.
func (l *fallbackLab) dialEcho(ctx context.Context, tag string) (net.Conn, error) {
	conn, err := l.eng.DialContext(ctx, tag, "tcp", rt.Dest{Host: "127.0.0.1", Port: l.echoPort})
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte("ping")); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("echo write: %w", err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("echo read: %w", err)
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

func (l *fallbackLab) mustDial(t *testing.T, tag string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := l.dialEcho(ctx, tag)
	if err != nil {
		t.Fatalf("dial %s: %v", tag, err)
	}
	_ = conn.Close()
}

func fixedAnswer(ips ...string) func(int) []string {
	return func(int) []string { return ips }
}

func singleNode(port uint16) []domain.OutboundSpec {
	return []domain.OutboundSpec{labAnyTLSOutbound("n:lab", labName, port, "")}
}

func switchedFrom(f DialFallback) string {
	out := make([]string, 0, len(f.Switched))
	for _, s := range f.Switched {
		out = append(out, s.Tag+"@"+s.Addr.String())
	}
	return strings.Join(out, ",")
}

// startLabSOCKS runs a relaying SOCKS5 server on ip:port.
func startLabSOCKS(t *testing.T, ip string, port uint16) {
	t.Helper()
	ln, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(int(port))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go (&testSOCKS5{ln: ln}).serve()
}

// TestSingBoxHandshakeFailureKeepsFirstAddress pins the sing-box behavior the
// fallback exists for: with the fallback switched off, a handshake failure on
// the first address fails the dial and the next address is never tried.
func TestSingBoxHandshakeFailureKeepsFirstAddress(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA, labGoodB}, drop: []string{labBad},
		answer:    fixedAnswer(labBad, labGoodA, labGoodB),
		outbounds: singleNode,
	})
	lab.eng.fallback = map[string]bool{}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := lab.dialEcho(ctx, "n:lab")
	if err == nil {
		t.Fatal("dial succeeded although the first address drops the handshake")
	}
	if !strings.Contains(err.Error(), "failed to create session") {
		t.Fatalf("error = %v, want an AnyTLS session failure", err)
	}
	if got := drops[labBad].accepts.Load(); got != 1 {
		t.Fatalf("bad address accepted %d connections, want 1", got)
	}
	if got := lab.dns.count(); got != 1 {
		t.Fatalf("A queries = %d, want 1", got)
	}
}

func TestDialFallbackUsesNextAddress(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA, labGoodB}, drop: []string{labBad},
		answer:    fixedAnswer(labBad, labGoodA, labGoodB),
		outbounds: singleNode,
	})
	lab.mustDial(t, "n:lab")

	if got := drops[labBad].accepts.Load(); got != 1 {
		t.Fatalf("bad address accepted %d connections, want 1", got)
	}
	if got := lab.dns.count(); got != 2 {
		t.Fatalf("A queries = %d, want 2 (one per attempt)", got)
	}
	rep := lab.reported()
	if len(rep) != 1 {
		t.Fatalf("fallback reports = %d, want 1", len(rep))
	}
	f := rep[0]
	if !f.Recovered || f.Attempts != 2 || f.Tag != "n:lab" || f.Err == nil {
		t.Fatalf("report = %+v, want recovered on attempt 2 with the first error", f)
	}
	if got, want := switchedFrom(f), "n:lab@"+labBad; got != want {
		t.Fatalf("switched from %s, want %s", got, want)
	}
	if f.Switched[0].Server != labName {
		t.Fatalf("switched server = %q, want %q", f.Switched[0].Server, labName)
	}
}

// With a constant answer order plain re-resolution would hit the same address
// again; the reordering has to hold when the DNS cache serves the answer too.
func TestDialFallbackWithDNSCache(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA, labGoodB}, drop: []string{labBad},
		answer:    fixedAnswer(labBad, labGoodA, labGoodB),
		cache:     true,
		outbounds: singleNode,
	})
	lab.mustDial(t, "n:lab")
	if got := drops[labBad].accepts.Load(); got != 1 {
		t.Fatalf("bad address accepted %d connections, want 1", got)
	}
	if got := lab.dns.count(); got != 1 {
		t.Fatalf("A queries = %d, want 1 (second attempt served from cache)", got)
	}
}

func TestDialFallbackTwoBadAddresses(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA}, drop: []string{labGoodB, labBad},
		answer:    fixedAnswer(labBad, labGoodB, labGoodA),
		outbounds: singleNode,
	})
	lab.mustDial(t, "n:lab")
	if a, b := drops[labBad].accepts.Load(), drops[labGoodB].accepts.Load(); a != 1 || b != 1 {
		t.Fatalf("bad addresses accepted %d and %d connections, want 1 and 1", a, b)
	}
	rep := lab.reported()
	if len(rep) != 1 || !rep[0].Recovered || rep[0].Attempts != 3 {
		t.Fatalf("reports = %+v, want one recovered on attempt 3", rep)
	}
	if got, want := switchedFrom(rep[0]), "n:lab@"+labBad+",n:lab@"+labGoodB; got != want {
		t.Fatalf("switched from %s, want %s", got, want)
	}
}

func TestDialFallbackGivesUpWhenEveryAddressFails(t *testing.T) {
	// Four addresses, all dropping the handshake: the attempt cap, not the
	// address count, ends the dial.
	const extra = "127.0.0.5"
	lab, drops := newFallbackLab(t, labOptions{
		drop:      []string{labGoodA, labGoodB, labBad, extra},
		answer:    fixedAnswer(labBad, labGoodA, labGoodB, extra),
		outbounds: singleNode,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := lab.dialEcho(ctx, "n:lab"); err == nil {
		t.Fatal("dial succeeded although no address serves the port")
	}
	var total int64
	for _, d := range drops {
		total += d.accepts.Load()
	}
	if total != maxDialAttempts {
		t.Fatalf("connections made = %d, want %d", total, maxDialAttempts)
	}
	if got := drops[extra].accepts.Load(); got != 0 {
		t.Fatalf("fourth address accepted %d connections, want 0", got)
	}
	rep := lab.reported()
	if len(rep) != 1 || rep[0].Recovered || rep[0].Attempts != maxDialAttempts || rep[0].Err == nil {
		t.Fatalf("reports = %+v, want one unrecovered report after %d attempts", rep, maxDialAttempts)
	}
}

func TestDialFallbackNotUsedWithoutAlternative(t *testing.T) {
	t.Run("single address answer", func(t *testing.T) {
		lab, drops := newFallbackLab(t, labOptions{
			drop:      []string{labBad},
			answer:    fixedAnswer(labBad),
			outbounds: singleNode,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := lab.dialEcho(ctx, "n:lab"); err == nil {
			t.Fatal("dial succeeded")
		}
		if got := drops[labBad].accepts.Load(); got != 1 {
			t.Fatalf("connections made = %d, want 1", got)
		}
		if rep := lab.reported(); len(rep) != 0 {
			t.Fatalf("reports = %+v, want none", rep)
		}
	})
	t.Run("ip literal server", func(t *testing.T) {
		lab, drops := newFallbackLab(t, labOptions{
			drop:   []string{labBad},
			answer: fixedAnswer(labGoodA),
			outbounds: func(port uint16) []domain.OutboundSpec {
				return []domain.OutboundSpec{labAnyTLSOutbound("n:lab", labBad, port, "")}
			},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := lab.dialEcho(ctx, "n:lab"); err == nil {
			t.Fatal("dial succeeded")
		}
		if got := drops[labBad].accepts.Load(); got != 1 {
			t.Fatalf("connections made = %d, want 1", got)
		}
		if got := lab.dns.count(); got != 0 {
			t.Fatalf("A queries = %d, want 0", got)
		}
	})
	t.Run("no address accepts tcp", func(t *testing.T) {
		// Nothing listens on the lab port: sing-box already walked both
		// addresses, so a second attempt has nothing new to try.
		lab, _ := newFallbackLab(t, labOptions{
			closed:    []string{labGoodA, labGoodB},
			answer:    fixedAnswer(labGoodA, labGoodB),
			outbounds: singleNode,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := lab.dialEcho(ctx, "n:lab"); err == nil {
			t.Fatal("dial succeeded")
		}
		if got := lab.dns.count(); got != 1 {
			t.Fatalf("A queries = %d, want 1 (no second attempt)", got)
		}
		if rep := lab.reported(); len(rep) != 0 {
			t.Fatalf("reports = %+v, want none", rep)
		}
	})
}

func TestDialFallbackStopsAfterRetryWindow(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA}, drop: []string{labBad},
		answer:    fixedAnswer(labBad, labGoodA),
		outbounds: singleNode,
	})
	lab.eng.retryWindow = -time.Nanosecond // every failed attempt is already past the window
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := lab.dialEcho(ctx, "n:lab"); err == nil {
		t.Fatal("dial succeeded although the retry window had passed")
	}
	if got := drops[labBad].accepts.Load(); got != 1 {
		t.Fatalf("connections made = %d, want 1", got)
	}
}

func TestDialFallbackStopsWhenContextDone(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA}, drop: []string{labBad},
		answer:    fixedAnswer(labBad, labGoodA),
		outbounds: singleNode,
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := lab.eng.DialContext(ctx, "n:lab", "tcp", rt.Dest{Host: "127.0.0.1", Port: lab.echoPort})
	if err == nil {
		t.Fatal("dial succeeded with a canceled context")
	}
	if got := drops[labBad].accepts.Load(); got > 1 {
		t.Fatalf("connections made = %d, want at most 1", got)
	}
	if rep := lab.reported(); len(rep) != 0 {
		t.Fatalf("reports = %+v, want none", rep)
	}
}

// A pooled AnyTLS session is reused without resolving, so a healthy session
// never rolls the address dice again.
func TestDialReusesIdleSessionWithoutLookup(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA, labGoodB}, drop: []string{labBad},
		answer: func(query int) []string {
			if query == 0 {
				return []string{labGoodA, labBad, labGoodB}
			}
			return []string{labBad, labGoodA, labGoodB}
		},
		outbounds: singleNode,
	})
	for i := 0; i < 4; i++ {
		lab.mustDial(t, "n:lab")
		// The closed stream hands its session back to the idle pool
		// asynchronously.
		time.Sleep(50 * time.Millisecond)
	}
	if got := lab.dns.count(); got != 1 {
		t.Fatalf("A queries = %d, want 1", got)
	}
	if got := drops[labBad].accepts.Load(); got != 0 {
		t.Fatalf("bad address accepted %d connections, want 0", got)
	}
}

// Chain tests relay through SOCKS5. An AnyTLS relay behaves the same for the
// fallback, but a landing handshake that fails on top of an AnyTLS relay
// stream trips a data race inside sing-anytls v0.0.11 (Stream.dieErr is read
// by Write and written by the session's receive loop without a lock), which
// the race detector reports with or without the fallback.
func chainOutbounds(relayServer string, relayPort uint16) func(port uint16) []domain.OutboundSpec {
	return func(port uint16) []domain.OutboundSpec {
		return []domain.OutboundSpec{
			{
				Tag: "ac:1:0:0", Type: "socks", Server: relayServer, ServerPort: relayPort,
				Options: map[string]any{"version": "5"},
			},
			labAnyTLSOutbound("ac:1:0:1", labName, port, "ac:1:0:0"),
		}
	}
}

// The landing hop of a managed chain resolves its server locally and connects
// through the relay. The relay connects to whatever address it is given, so
// the failure only shows in the landing handshake.
func TestDialFallbackOnChainLanding(t *testing.T) {
	relay := newTestSOCKS5(t, false)
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA, labGoodB}, drop: []string{labBad},
		answer:    fixedAnswer(labBad, labGoodA, labGoodB),
		outbounds: chainOutbounds("127.0.0.1", relay.port()),
	})
	lab.mustDial(t, "ac:1:0:1")
	if got := drops[labBad].accepts.Load(); got != 1 {
		t.Fatalf("bad address accepted %d connections, want 1", got)
	}
	rep := lab.reported()
	if len(rep) != 1 || !rep[0].Recovered || rep[0].Attempts != 2 || rep[0].Tag != "ac:1:0:1" {
		t.Fatalf("reports = %+v, want one recovered on attempt 2 for the landing tag", rep)
	}
	if got, want := switchedFrom(rep[0]), "ac:1:0:1@"+labBad; got != want {
		t.Fatalf("switched from %s, want %s", got, want)
	}
}

// The relay's own server name has an address that accepts TCP and drops the
// handshake. sing-box then moves the landing hop to its next address and dials
// the relay again inside the same attempt; that second relay lookup must not
// start with the address that just failed.
func TestDialFallbackOnChainRelay(t *testing.T) {
	relayPort := labFreePort(t, labGoodA, labGoodB, labBad)
	startLabSOCKS(t, labGoodA, relayPort)
	startLabSOCKS(t, labGoodB, relayPort)
	relayDrop := startLabDrop(t, labBad, relayPort)
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA, labGoodB}, drop: []string{labBad},
		answer:    fixedAnswer(labBad, labGoodA, labGoodB),
		outbounds: chainOutbounds(labName, relayPort), // relay and landing share the name
	})
	lab.mustDial(t, "ac:1:0:1")
	if got := relayDrop.accepts.Load(); got != 1 {
		t.Fatalf("bad relay address accepted %d connections, want 1", got)
	}
	if got := drops[labBad].accepts.Load(); got != 0 {
		t.Fatalf("bad landing address accepted %d connections, want 0 (its relay dial failed first)", got)
	}
	rep := lab.reported()
	if len(rep) != 1 || !rep[0].Recovered || rep[0].Attempts != 1 || rep[0].Err != nil {
		t.Fatalf("reports = %+v, want one report recovered inside the first attempt", rep)
	}
	if got, want := switchedFrom(rep[0]), "ac:1:0:0@"+labBad; got != want {
		t.Fatalf("switched from %s, want %s", got, want)
	}
}

// The fallback is not specific to AnyTLS: any listed type whose handshake with
// the server happens inside DialContext gets it. Trojan fails in the plain TLS
// handshake, with a different error text than AnyTLS.
func TestDialFallbackTrojan(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA, labGoodB}, drop: []string{labBad},
		answer:     fixedAnswer(labBad, labGoodA, labGoodB),
		serverType: "trojan",
		outbounds: func(port uint16) []domain.OutboundSpec {
			return []domain.OutboundSpec{{
				Tag: "n:trojan", Type: "trojan", Server: labName, ServerPort: port,
				Options: map[string]any{
					"password": "lab-password",
					"tls":      map[string]any{"enabled": true, "server_name": labName, "insecure": true},
				},
			}}
		},
	})
	lab.mustDial(t, "n:trojan")
	if got := drops[labBad].accepts.Load(); got != 1 {
		t.Fatalf("bad address accepted %d connections, want 1", got)
	}
	rep := lab.reported()
	if len(rep) != 1 || !rep[0].Recovered || rep[0].Attempts != 2 {
		t.Fatalf("reports = %+v, want one recovered on attempt 2", rep)
	}
	if strings.Contains(rep[0].Err.Error(), "failed to create session") {
		t.Fatalf("first error = %v, want a plain TLS handshake error", rep[0].Err)
	}
	t.Logf("trojan first-attempt error: %v", rep[0].Err)
}

// socks issues the destination request inside DialContext, so its error can be
// the destination's answer; the fallback must leave such outbounds alone.
func TestDialFallbackSkipsTypesThatContactTheDestination(t *testing.T) {
	lab, drops := newFallbackLab(t, labOptions{
		drop:   []string{labBad, labGoodA},
		answer: fixedAnswer(labBad, labGoodA),
		outbounds: func(port uint16) []domain.OutboundSpec {
			return []domain.OutboundSpec{{
				Tag: "n:socks", Type: "socks", Server: labName, ServerPort: port,
				Options: map[string]any{"version": "5"},
			}}
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := lab.eng.DialContext(ctx, "n:socks", "tcp", rt.Dest{Host: "127.0.0.1", Port: lab.echoPort}); err == nil {
		t.Fatal("dial succeeded")
	}
	if a, b := drops[labBad].accepts.Load(), drops[labGoodA].accepts.Load(); a != 1 || b != 0 {
		t.Fatalf("connections made = %d and %d, want 1 and 0", a, b)
	}
	if rep := lab.reported(); len(rep) != 0 {
		t.Fatalf("reports = %+v, want none", rep)
	}
}

func TestDialAttemptsOrder(t *testing.T) {
	addr := netip.MustParseAddr
	a, b, c := addr("192.0.2.1"), addr("192.0.2.2"), addr("192.0.2.3")
	join := func(list []netip.Addr) string {
		parts := make([]string, len(list))
		for i, x := range list {
			parts[i] = x.String()
		}
		return strings.Join(parts, " ")
	}
	at := &dialAttempts{}

	at.begin()
	if at.worthRetrying() {
		t.Fatal("worth retrying before any lookup")
	}
	if got := join(at.order("t", "s", []netip.Addr{a, b, c})); got != join([]netip.Addr{a, b, c}) {
		t.Fatalf("first attempt order = %s, want the answer unchanged", got)
	}
	if !at.worthRetrying() {
		t.Fatal("not worth retrying with two addresses left")
	}

	at.begin()
	// The answer rotated; the used address goes last and the rest keeps order.
	if got := join(at.order("t", "s", []netip.Addr{c, a, b})); got != join([]netip.Addr{c, b, a}) {
		t.Fatalf("second attempt order = %s, want %s", got, join([]netip.Addr{c, b, a}))
	}
	if !at.worthRetrying() {
		t.Fatal("not worth retrying with one address left")
	}

	at.begin()
	if got := join(at.order("t", "s", []netip.Addr{a, b, c})); got != join([]netip.Addr{b, a, c}) {
		t.Fatalf("third attempt order = %s, want %s", got, join([]netip.Addr{b, a, c}))
	}
	if at.worthRetrying() {
		t.Fatal("worth retrying although every address was started with")
	}

	at.begin()
	// Every address was used: the answer is passed through unchanged.
	if got := join(at.order("t", "s", []netip.Addr{c, b, a})); got != join([]netip.Addr{c, b, a}) {
		t.Fatalf("exhausted order = %s, want the answer unchanged", got)
	}
	// Another tag or server name has its own record.
	if got := join(at.order("other", "s", []netip.Addr{a, b})); got != join([]netip.Addr{a, b}) {
		t.Fatalf("other tag order = %s, want the answer unchanged", got)
	}
	sw := at.switched()
	if len(sw) != 2 || sw[0].Addr != a || sw[1].Addr != c {
		t.Fatalf("switched = %+v, want %s then %s", sw, a, c)
	}
	if (&dialAttempts{}).switched() != nil {
		t.Fatal("empty record reports switched addresses")
	}
}

func TestConnectFailed(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	if !connectFailed(fmt.Errorf("wrapped: %w", refused)) {
		t.Fatal("wrapped dial OpError not recognized")
	}
	if connectFailed(&net.OpError{Op: "read", Net: "tcp", Err: io.EOF}) {
		t.Fatal("read OpError treated as a connect failure")
	}
	if connectFailed(io.EOF) {
		t.Fatal("plain EOF treated as a connect failure")
	}
}
