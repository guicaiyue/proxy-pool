package entry

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ---------------------------------------------------------------------------
// test fixtures
// ---------------------------------------------------------------------------

type testPolicy struct {
	mu      sync.Mutex
	entries map[int64]bool // id -> has accounts
	creds   map[int64]map[string]string
}

func newTestPolicy() *testPolicy {
	return &testPolicy{entries: map[int64]bool{}, creds: map[int64]map[string]string{}}
}

func (p *testPolicy) setEntry(id int64, required bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.entries[id] = required
	if p.creds[id] == nil {
		p.creds[id] = map[string]string{}
	}
}

func (p *testPolicy) setPassword(entryID int64, username, password string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.creds[entryID] == nil {
		p.creds[entryID] = map[string]string{}
	}
	p.creds[entryID][username] = password
}

func (p *testPolicy) EntryAuth(entryID int64) (bool, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	hasAccounts, ok := p.entries[entryID]
	return ok, hasAccounts
}

func (p *testPolicy) AccountPassword(entryID int64, username string) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pw, ok := p.creds[entryID][username]
	return pw, ok
}

type dialRecord struct {
	EntryID  int64
	Username string
	Network  string
	Host     string
	Port     uint16
}

type testDialer struct {
	mu       sync.Mutex
	calls    []dialRecord
	echoAddr string
	err      error
	route    domain.DialRoute
}

func (d *testDialer) dial(ctx context.Context, entryID int64, username, network, host string, port uint16) (DialResult, error) {
	d.mu.Lock()
	d.calls = append(d.calls, dialRecord{EntryID: entryID, Username: username, Network: network, Host: host, Port: port})
	err := d.err
	addr := d.echoAddr
	route := d.route
	d.mu.Unlock()
	if err != nil {
		return DialResult{}, err
	}
	var nd net.Dialer
	conn, dialErr := nd.DialContext(ctx, "tcp", addr)
	if dialErr != nil {
		return DialResult{}, dialErr
	}
	return DialResult{Conn: conn, Route: route}, nil
}

func (d *testDialer) callsCopy() []dialRecord {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]dialRecord(nil), d.calls...)
}

func startEchoServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(c, c)
			}(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func testEntry(id int64, port int, enabled bool) domain.Entry {
	return domain.Entry{ID: id, ListenHost: "127.0.0.1", Port: port, Enabled: enabled}
}

func startEntryManager(t *testing.T, policy PolicyView, dial DialFunc, opts Options, entries ...domain.Entry) *Manager {
	t.Helper()
	m := NewManager(policy, dial, opts)
	t.Cleanup(func() { _ = m.Close(context.Background()) })
	if _, err := m.Sync(context.Background(), entries); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	return m
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return cond()
}

func (m *Manager) runningAddr(t *testing.T, id int64) string {
	t.Helper()
	var addr string
	if !waitUntil(t, 2*time.Second, func() bool {
		d, ok := m.DetailOf(id)
		if ok && d.State == domain.ListenerRunning && d.Addr != "" {
			addr = d.Addr
			return true
		}
		return false
	}) {
		d, _ := m.DetailOf(id)
		t.Fatalf("entry %d not running: %+v", id, d)
	}
	return addr
}

// socks5Dial performs a SOCKS5 handshake and CONNECT request. It returns the
// connection, the final reply code, and the selected auth method.
func socks5Dial(t *testing.T, proxyAddr string, methods []byte, username, password, host string, port uint16, cmd byte) (net.Conn, byte, byte, error) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
	if err != nil {
		return nil, 0, 0, err
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	greeting := append([]byte{5, byte(len(methods))}, methods...)
	if _, err := conn.Write(greeting); err != nil {
		_ = conn.Close()
		return nil, 0, 0, err
	}
	resp := make([]byte, 2)
	if _, err := io.ReadFull(conn, resp); err != nil {
		_ = conn.Close()
		return nil, 0, 0, err
	}
	selected := resp[1]
	if selected == 0xff {
		_ = conn.Close()
		return nil, 0, selected, errors.New("no acceptable methods")
	}
	if selected == 0x02 {
		auth := []byte{1, byte(len(username))}
		auth = append(auth, []byte(username)...)
		auth = append(auth, byte(len(password)))
		auth = append(auth, []byte(password)...)
		if _, err := conn.Write(auth); err != nil {
			_ = conn.Close()
			return nil, 0, selected, err
		}
		aresp := make([]byte, 2)
		if _, err := io.ReadFull(conn, aresp); err != nil {
			_ = conn.Close()
			return nil, 0, selected, err
		}
		if aresp[1] != 0 {
			_ = conn.Close()
			return nil, 0, selected, errors.New("auth rejected")
		}
	}
	req := []byte{5, cmd, 0, 3, byte(len(host))}
	req = append(req, []byte(host)...)
	req = append(req, byte(port>>8), byte(port))
	if _, err := conn.Write(req); err != nil {
		_ = conn.Close()
		return nil, 0, selected, err
	}
	rep := make([]byte, 10)
	if _, err := io.ReadFull(conn, rep); err != nil {
		_ = conn.Close()
		return nil, 0, selected, err
	}
	_ = conn.SetDeadline(time.Time{})
	if rep[0] != 5 {
		_ = conn.Close()
		return nil, 0, selected, fmt.Errorf("bad reply version %d", rep[0])
	}
	return conn, rep[1], selected, nil
}

func httpProxyRequest(t *testing.T, proxyAddr, method, authority, proxyAuth string) (net.Conn, *bufio.Reader, int, map[string]string, error) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
	if err != nil {
		return nil, nil, 0, nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	var req strings.Builder
	uri := authority
	if method != http.MethodConnect {
		uri = "http://" + authority + "/"
	}
	fmt.Fprintf(&req, "%s %s HTTP/1.1\r\nHost: %s\r\n", method, uri, authority)
	if proxyAuth != "" {
		fmt.Fprintf(&req, "Proxy-Authorization: %s\r\n", proxyAuth)
	}
	req.WriteString("\r\n")
	if _, err := io.WriteString(conn, req.String()); err != nil {
		_ = conn.Close()
		return nil, nil, 0, nil, err
	}
	br := bufio.NewReader(conn)
	statusLine, err := br.ReadString('\n')
	if err != nil {
		_ = conn.Close()
		return nil, nil, 0, nil, err
	}
	parts := strings.SplitN(strings.TrimSpace(statusLine), " ", 3)
	if len(parts) < 2 {
		_ = conn.Close()
		return nil, nil, 0, nil, fmt.Errorf("bad status line %q", statusLine)
	}
	var code int
	_, _ = fmt.Sscanf(parts[1], "%d", &code)
	headers := map[string]string{}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			_ = conn.Close()
			return nil, nil, 0, nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		if k, v, ok := strings.Cut(line, ":"); ok {
			headers[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
		}
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, br, code, headers, nil
}

func basicAuth(user, pass string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
}

func echoRoundTrip(t *testing.T, conn net.Conn, reader io.Reader, msg string) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(conn, msg); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(reader, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != msg {
		t.Fatalf("echo = %q, want %q", buf, msg)
	}
	_ = conn.SetDeadline(time.Time{})
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

func TestSOCKS5AuthenticatedConnectPreservesDomain(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, true)
	policy.setPassword(1, "alice", "secret")
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	conn, code, method, err := socks5Dial(t, addr, []byte{0x00, 0x02}, "alice", "secret", "fqdn.example", 8443, 0x01)
	if err != nil {
		t.Fatalf("socks5Dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if code != 0 || method != 0x02 {
		t.Fatalf("reply=%d method=%d", code, method)
	}
	echoRoundTrip(t, conn, conn, "hello-socks")
	calls := dialer.callsCopy()
	if len(calls) != 1 {
		t.Fatalf("dial calls = %d", len(calls))
	}
	c := calls[0]
	if c.EntryID != 1 || c.Username != "alice" || c.Host != "fqdn.example" || c.Port != 8443 || c.Network != "tcp" {
		t.Fatalf("dial call = %+v", c)
	}
}

func TestSOCKS5WrongPasswordRejected(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, true)
	policy.setPassword(1, "alice", "secret")
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	_, _, _, err := socks5Dial(t, addr, []byte{0x02}, "alice", "wrong", "fqdn.example", 80, 0x01)
	if err == nil {
		t.Fatal("wrong password accepted")
	}
	_, _, _, err = socks5Dial(t, addr, []byte{0x02}, "bob", "secret", "fqdn.example", 80, 0x01)
	if err == nil {
		t.Fatal("unknown user accepted")
	}
	// An entry with accounts still accepts a client that offers only no-auth:
	// it is treated as an anonymous connection.
	conn, code, selected, err := socks5Dial(t, addr, []byte{0x00}, "", "", "fqdn.example", 80, 0x01)
	if err != nil || code != 0 || selected != 0x00 {
		t.Fatalf("anonymous on account entry: code=%d selected=%d err=%v", code, selected, err)
	}
	_ = conn.Close()
	if got := len(dialer.callsCopy()); got != 1 {
		t.Fatalf("dial calls = %d, want 1 (anonymous after rejected credentials)", got)
	}
}

func TestSOCKS5UnsupportedCommandsRejected(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	for _, cmd := range []byte{0x02, 0x03, 0x09} { // BIND, UDP ASSOCIATE, unknown
		conn, code, _, err := socks5Dial(t, addr, []byte{0x00}, "", "", "fqdn.example", 5353, cmd)
		if err != nil {
			t.Fatalf("cmd %d handshake err: %v", cmd, err)
		}
		_ = conn.Close()
		if code != 0x07 {
			t.Fatalf("cmd %d reply = 0x%02x, want 0x07 (command not supported)", cmd, code)
		}
	}
	if got := len(dialer.callsCopy()); got != 0 {
		t.Fatalf("dial called for unsupported command: %d", got)
	}
}

func TestRandomEntryAcceptsAnonymous(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	// SOCKS5 no-auth.
	conn, code, method, err := socks5Dial(t, addr, []byte{0x00}, "", "", "anon.example", 80, 0x01)
	if err != nil || code != 0 || method != 0x00 {
		t.Fatalf("anonymous socks: code=%d method=%d err=%v", code, method, err)
	}
	echoRoundTrip(t, conn, conn, "anon")
	_ = conn.Close()

	// HTTP CONNECT without Proxy-Authorization.
	hconn, _, hcode, _, err := httpProxyRequest(t, addr, http.MethodConnect, "anon.example:443", "")
	if err != nil || hcode != 200 {
		t.Fatalf("anonymous http: code=%d err=%v", hcode, err)
	}
	echoRoundTrip(t, hconn, hconn, "anon-http")
	_ = hconn.Close()
}

func TestHTTPConnectBasicAuth(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, true)
	policy.setPassword(1, "bob", "pw-http")
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	// Correct credentials.
	conn, _, code, _, err := httpProxyRequest(t, addr, http.MethodConnect, "target.example:443", basicAuth("bob", "pw-http"))
	if err != nil || code != 200 {
		t.Fatalf("http connect: code=%d err=%v", code, err)
	}
	echoRoundTrip(t, conn, conn, "http-echo")
	_ = conn.Close()
	calls := dialer.callsCopy()
	if len(calls) != 1 || calls[0].Username != "bob" || calls[0].Host != "target.example" || calls[0].Port != 443 {
		t.Fatalf("dial calls = %+v", calls)
	}

	// Missing Proxy-Authorization is an anonymous request (no 407 challenge).
	c2, _, code, headers, err := httpProxyRequest(t, addr, http.MethodConnect, "target.example:443", "")
	if err != nil || code != 200 {
		t.Fatalf("anonymous http code = %d err=%v", code, err)
	}
	echoRoundTrip(t, c2, c2, "http-anon")
	if err == nil {
		_ = c2.Close()
	}
	if headers["proxy-authenticate"] != "" {
		t.Fatalf("anonymous response must not send Proxy-Authenticate: %q", headers["proxy-authenticate"])
	}
	// Wrong password -> 407.
	c3, _, code, _, err := httpProxyRequest(t, addr, http.MethodConnect, "target.example:443", basicAuth("bob", "wrong"))
	if err == nil {
		_ = c3.Close()
	}
	if code != http.StatusProxyAuthRequired {
		t.Fatalf("wrong auth code = %d", code)
	}
	// Non-CONNECT method -> 405 with Allow: CONNECT.
	c4, _, code, headers, err := httpProxyRequest(t, addr, http.MethodGet, "target.example:80", basicAuth("bob", "pw-http"))
	if err == nil {
		_ = c4.Close()
	}
	if code != http.StatusMethodNotAllowed || !strings.Contains(headers["allow"], "CONNECT") {
		t.Fatalf("GET code=%d allow=%q", code, headers["allow"])
	}
	if got := len(dialer.callsCopy()); got != 2 {
		t.Fatalf("dial calls = %d, want 2 (authenticated + anonymous)", got)
	}
}

func TestAccountEntryAcceptsAnonymousHTTPAndSOCKS(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, true)
	policy.setPassword(1, "u", "p")
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	conn, code, selected, err := socks5Dial(t, addr, []byte{0x00}, "", "", "x.example", 80, 0x01)
	if err != nil || code != 0 || selected != 0x00 {
		t.Fatalf("anonymous socks on account entry: code=%d selected=%d err=%v", code, selected, err)
	}
	_ = conn.Close()
	c, _, hcode, _, err := httpProxyRequest(t, addr, http.MethodConnect, "x.example:443", "")
	if err != nil || hcode != 200 {
		t.Fatalf("anonymous http on account entry: code=%d err=%v", hcode, err)
	}
	if err == nil {
		_ = c.Close()
	}
}

func TestLivePolicyReadWithoutListenerRestart(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, true)
	policy.setPassword(1, "alice", "pw1")
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	// Change password in live policy; no Sync call.
	policy.setPassword(1, "alice", "pw2")
	if _, _, _, err := socks5Dial(t, addr, []byte{0x02}, "alice", "pw1", "x.example", 80, 0x01); err == nil {
		t.Fatal("old password still accepted after rotation")
	}
	conn, code, _, err := socks5Dial(t, addr, []byte{0x02}, "alice", "pw2", "x.example", 80, 0x01)
	if err != nil || code != 0 {
		t.Fatalf("new password rejected: code=%d err=%v", code, err)
	}
	_ = conn.Close()

	// Flip entry to anonymous: listener stays up and accepts no-auth.
	policy.setEntry(1, false)
	conn2, code, _, err := socks5Dial(t, addr, []byte{0x00}, "", "", "x.example", 80, 0x01)
	if err != nil || code != 0 {
		t.Fatalf("anonymous after policy flip: code=%d err=%v", code, err)
	}
	_ = conn2.Close()
}

func TestSyncDiffOnlyRestartsChangedListeners(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	policy.setEntry(2, false)
	dialer := &testDialer{echoAddr: echo}
	p1 := freePort(t)
	p2 := freePort(t)
	m := NewManager(policy, dialer.dial, Options{})
	defer func() { _ = m.Close(context.Background()) }()
	e1 := testEntry(1, p1, true)
	e2 := testEntry(2, p2, true)
	if _, err := m.Sync(context.Background(), []domain.Entry{e1, e2}); err != nil {
		t.Fatal(err)
	}
	addr1 := m.runningAddr(t, 1)
	addr2 := m.runningAddr(t, 2)
	d1a, _ := m.DetailOf(1)
	d2a, _ := m.DetailOf(2)
	time.Sleep(5 * time.Millisecond)

	// Sync with identical listener specs but different non-listener fields
	// (name/mode/filter) must not restart listeners: Since stays identical.
	e1.Name = "renamed"
	e1.Filter = domain.Filter{Countries: []string{"US"}}
	e2.Filter = domain.Filter{Tags: []string{"fast"}}
	if _, err := m.Sync(context.Background(), []domain.Entry{e1, e2}); err != nil {
		t.Fatal(err)
	}
	d1b, _ := m.DetailOf(1)
	d2b, _ := m.DetailOf(2)
	if !d1a.Since.Equal(*d1b.Since) || !d2a.Since.Equal(*d2b.Since) {
		t.Fatalf("unchanged listeners restarted: %v -> %v, %v -> %v", d1a.Since, d1b.Since, d2a.Since, d2b.Since)
	}
	if d1b.Addr != addr1 || d2b.Addr != addr2 {
		t.Fatalf("addresses changed: %s/%s", d1b.Addr, addr2)
	}

	// Disable entry 2: listener stops and port is released.
	e2.Enabled = false
	if _, err := m.Sync(context.Background(), []domain.Entry{e1, e2}); err != nil {
		t.Fatal(err)
	}
	statuses := m.Status()
	if statuses[2].State != domain.ListenerStopped {
		t.Fatalf("entry 2 state = %q", statuses[2].State)
	}
	if !m.detailSameSince(1, &d1b) {
		t.Fatal("entry 1 restarted when only entry 2 changed")
	}
	ln, err := net.Listen("tcp", addr2)
	if err != nil {
		t.Fatalf("port 2 not released: %v", err)
	}
	_ = ln.Close()

	// Change entry 1's port: old port closes, new port listens.
	p3 := freePort(t)
	e1.Port = p3
	if _, err := m.Sync(context.Background(), []domain.Entry{e1, e2}); err != nil {
		t.Fatal(err)
	}
	newAddr := m.runningAddr(t, 1)
	if newAddr == addr1 {
		t.Fatal("entry 1 address did not change")
	}
	oldLn, err := net.Listen("tcp", addr1)
	if err != nil {
		t.Fatalf("old port not released: %v", err)
	}
	_ = oldLn.Close()
	// Removed entry disappears from Status.
	if _, err := m.Sync(context.Background(), []domain.Entry{e1}); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Status()[2]; ok {
		t.Fatal("removed entry still in status")
	}
}

func (m *Manager) detailSameSince(id int64, want *Detail) bool {
	got, ok := m.DetailOf(id)
	return ok && got.Since != nil && want.Since != nil && got.Since.Equal(*want.Since) && got.State == want.State
}

func TestPortInUseBackoffAndRecovery(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	dialer := &testDialer{echoAddr: echo}
	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := blocker.Addr().(*net.TCPAddr).Port
	changes := make(chan Detail, 16)
	m := NewManager(policy, dialer.dial, Options{
		BackoffBase: 20 * time.Millisecond,
		BackoffMax:  60 * time.Millisecond,
		OnChange: func(d Detail) {
			select {
			case changes <- d:
			default:
			}
		},
	})
	defer func() { _ = m.Close(context.Background()) }()
	if _, err := m.Sync(context.Background(), []domain.Entry{testEntry(1, port, true)}); err != nil {
		t.Fatal(err)
	}
	d, ok := m.DetailOf(1)
	if !ok || d.State != domain.ListenerError || d.Code != CodePortInUse || d.Error == "" {
		t.Fatalf("detail = %+v", d)
	}
	if statuses := m.Status(); statuses[1].State != domain.ListenerError || statuses[1].Error == "" {
		t.Fatalf("domain status = %+v", statuses[1])
	}
	// Release the port; the backoff retry must bind it.
	_ = blocker.Close()
	if !waitUntil(t, 2*time.Second, func() bool {
		d, ok := m.DetailOf(1)
		return ok && d.State == domain.ListenerRunning && d.Addr != ""
	}) {
		d, _ := m.DetailOf(1)
		t.Fatalf("listener did not recover after port release: %+v", d)
	}
	// Address reflects the recovered listener.
	addr := m.runningAddr(t, 1)
	conn, code, _, err := socks5Dial(t, addr, []byte{0x00}, "", "", "x.example", 80, 0x01)
	if err != nil || code != 0 {
		t.Fatalf("connect after recovery: code=%d err=%v", code, err)
	}
	_ = conn.Close()
	select {
	case d := <-changes:
		if d.State == domain.ListenerError && d.Code != CodePortInUse {
			t.Fatalf("change code = %q", d.Code)
		}
	default:
	}
}

func TestBackoffDelaySequence(t *testing.T) {
	want := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 60 * time.Second, 60 * time.Second, 60 * time.Second}
	for i, w := range want {
		if got := backoffDelay(i, DefaultBackoffBase, DefaultBackoffMax); got != w {
			t.Fatalf("attempt %d = %v, want %v", i, got, w)
		}
	}
	if got := backoffDelay(-1, 5*time.Second, 60*time.Second); got != 5*time.Second {
		t.Fatalf("negative attempt = %v", got)
	}
	if got := backoffDelay(0, 0, 0); got != 0 {
		t.Fatalf("zero bounds = %v", got)
	}
}

func TestCloseReleasesPortsAndStops(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := NewManager(policy, dialer.dial, Options{})
	if _, err := m.Sync(context.Background(), []domain.Entry{testEntry(1, port, true)}); err != nil {
		t.Fatal(err)
	}
	addr := m.runningAddr(t, 1)
	conn, code, _, err := socks5Dial(t, addr, []byte{0x00}, "", "", "x.example", 80, 0x01)
	if err != nil || code != 0 {
		t.Fatalf("connect: code=%d err=%v", code, err)
	}
	// Keep conn open; Close must close it and release the port.
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("active connection survived Close")
	}
	_ = conn.Close()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("port not released after Close: %v", err)
	}
	_ = ln.Close()
	if st := m.Status()[1]; st.State != domain.ListenerStopped {
		t.Fatalf("status after close = %+v", st)
	}
	// Sync after Close fails.
	if _, err := m.Sync(context.Background(), nil); err == nil {
		t.Fatal("Sync after Close succeeded")
	}
}

func TestMultipleEntriesIndependentFailure(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	policy.setEntry(2, false)
	dialer := &testDialer{echoAddr: echo}
	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Close() }()
	portB := blocker.Addr().(*net.TCPAddr).Port
	portA := freePort(t)
	m := NewManager(policy, dialer.dial, Options{BackoffBase: time.Hour})
	defer func() { _ = m.Close(context.Background()) }()
	if _, err := m.Sync(context.Background(), []domain.Entry{testEntry(1, portA, true), testEntry(2, portB, true)}); err != nil {
		t.Fatal(err)
	}
	// Entry 1 runs while entry 2 is in port_in_use error.
	addrA := m.runningAddr(t, 1)
	dB, _ := m.DetailOf(2)
	if dB.State != domain.ListenerError || dB.Code != CodePortInUse {
		t.Fatalf("entry 2 detail = %+v", dB)
	}
	conn, code, _, err := socks5Dial(t, addrA, []byte{0x00}, "", "", "x.example", 80, 0x01)
	if err != nil || code != 0 {
		t.Fatalf("entry 1 connect: code=%d err=%v", code, err)
	}
	echoRoundTrip(t, conn, conn, "independent")
	_ = conn.Close()
}

func TestDialErrorReturnsFailureReplies(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	dialer := &testDialer{echoAddr: echo, err: errors.New("no available node")}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	conn, code, _, err := socks5Dial(t, addr, []byte{0x00}, "", "", "x.example", 80, 0x01)
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	_ = conn.Close()
	if code == 0 {
		t.Fatal("socks5 reported success on dial failure")
	}
	c, _, hcode, _, err := httpProxyRequest(t, addr, http.MethodConnect, "x.example:443", "")
	if err == nil {
		_ = c.Close()
	}
	if hcode != http.StatusBadGateway {
		t.Fatalf("http dial failure code = %d", hcode)
	}
}

func TestHTTPConnectDefaultPort(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	dialer := &testDialer{echoAddr: echo}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)
	conn, _, code, _, err := httpProxyRequest(t, addr, http.MethodConnect, "no-port.example", "")
	if err != nil || code != 200 {
		t.Fatalf("code=%d err=%v", code, err)
	}
	_ = conn.Close()
	calls := dialer.callsCopy()
	if len(calls) != 1 || calls[0].Host != "no-port.example" || calls[0].Port != 443 {
		t.Fatalf("calls = %+v", calls)
	}
}

func TestConnectionsTrackRouteBytesAndClose(t *testing.T) {
	echo := startEchoServer(t)
	policy := newTestPolicy()
	policy.setEntry(1, false)
	dialer := &testDialer{
		echoAddr: echo,
		route:    domain.DialRoute{NodeKey: "nk_hk", Tag: "p:nk_r/nk_hk", Country: "hk", Managed: true, Hops: []domain.NodeKey{"nk_r", "nk_hk"}},
	}
	port := freePort(t)
	m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(1, port, true))
	addr := m.runningAddr(t, 1)

	conn, code, _, err := socks5Dial(t, addr, []byte{0x00}, "", "", "fqdn.example", 443, 0x01)
	if err != nil || code != 0 {
		t.Fatalf("socks5Dial: code=%d err=%v", code, err)
	}
	defer func() { _ = conn.Close() }()
	echoRoundTrip(t, conn, conn, "hello-conns")

	var tracked domain.Connection
	if !waitUntil(t, 2*time.Second, func() bool {
		list := m.ListConnections()
		if len(list) == 0 {
			return false
		}
		tracked = list[0]
		return tracked.State == domain.ConnectionActive
	}) {
		t.Fatal("connection was not tracked")
	}
	if tracked.EntryID != 1 || tracked.Protocol != "socks5" || tracked.Host != "fqdn.example" || tracked.Port != 443 {
		t.Fatalf("tracked connection = %+v", tracked)
	}
	if tracked.ListenAddr != addr || tracked.ClientAddr == "" {
		t.Fatalf("listen/client addr = %q/%q", tracked.ListenAddr, tracked.ClientAddr)
	}
	if tracked.Route.NodeKey != "nk_hk" || tracked.Route.Tag != "p:nk_r/nk_hk" || tracked.Route.Country != "hk" || !tracked.Route.Managed {
		t.Fatalf("route = %+v", tracked.Route)
	}
	if !waitUntil(t, 2*time.Second, func() bool {
		for _, c := range m.ListConnections() {
			if c.ID == tracked.ID {
				return c.BytesUp >= int64(len("hello-conns")) && c.BytesDown >= int64(len("hello-conns"))
			}
		}
		return false
	}) {
		t.Fatalf("byte counters did not advance: %+v", m.ListConnections())
	}

	if err := m.CloseConnection(tracked.ID); err != nil {
		t.Fatalf("CloseConnection: %v", err)
	}
	if !waitUntil(t, 2*time.Second, func() bool {
		for _, c := range m.ListConnections() {
			if c.ID == tracked.ID {
				return c.State == domain.ConnectionClosed && c.ClosedAt != nil
			}
		}
		return false
	}) {
		t.Fatal("connection did not become closed")
	}
	if err := m.CloseConnection(tracked.ID); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("second close err = %v, want conflict", err)
	}
	if err := m.CloseConnection(9999); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("unknown close err = %v, want not found", err)
	}
}

func TestAuthTableSOCKS5AndHTTP(t *testing.T) {
	echo := startEchoServer(t)

	cases := []struct {
		name           string
		hasAccounts    bool
		passwordSet    bool
		socksMethods   []byte
		socksUser      string
		socksPass      string
		httpAuth       string
		wantMethod     byte
		wantSocksErr   bool
		wantHTTPCode   int
		wantUsername   string
		wantDialCalled bool
	}{
		{
			name: "no accounts no credentials", hasAccounts: false,
			socksMethods: []byte{0x00}, wantMethod: 0x00, wantHTTPCode: 200,
			wantUsername: "", wantDialCalled: true,
		},
		{
			name: "no accounts ignores supplied credentials", hasAccounts: false,
			socksMethods: []byte{0x00, 0x02}, socksUser: "ghost", socksPass: "bad",
			httpAuth: basicAuth("ghost", "bad"), wantMethod: 0x00, wantHTTPCode: 200,
			wantUsername: "", wantDialCalled: true,
		},
		{
			name: "accounts no credentials anonymous", hasAccounts: true, passwordSet: true,
			socksMethods: []byte{0x00}, wantMethod: 0x00, wantHTTPCode: 200,
			wantUsername: "", wantDialCalled: true,
		},
		{
			name: "accounts correct credentials", hasAccounts: true, passwordSet: true,
			socksMethods: []byte{0x00, 0x02}, socksUser: "alice", socksPass: "secret",
			httpAuth: basicAuth("alice", "secret"), wantMethod: 0x02, wantHTTPCode: 200,
			wantUsername: "alice", wantDialCalled: true,
		},
		{
			name: "accounts unknown user rejected", hasAccounts: true, passwordSet: true,
			socksMethods: []byte{0x02}, socksUser: "bob", socksPass: "secret",
			httpAuth: basicAuth("bob", "secret"), wantMethod: 0x02, wantSocksErr: true,
			wantHTTPCode: http.StatusProxyAuthRequired, wantDialCalled: false,
		},
		{
			name: "accounts wrong password rejected", hasAccounts: true, passwordSet: true,
			socksMethods: []byte{0x02}, socksUser: "alice", socksPass: "wrong",
			httpAuth: basicAuth("alice", "wrong"), wantMethod: 0x02, wantSocksErr: true,
			wantHTTPCode: http.StatusProxyAuthRequired, wantDialCalled: false,
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy := newTestPolicy()
			policy.setEntry(int64(i+1), tc.hasAccounts)
			if tc.passwordSet {
				policy.setPassword(int64(i+1), "alice", "secret")
			}
			dialer := &testDialer{echoAddr: echo}
			port := freePort(t)
			entryID := int64(i + 1)
			m := startEntryManager(t, policy, dialer.dial, Options{}, testEntry(entryID, port, true))
			addr := m.runningAddr(t, entryID)

			conn, code, method, err := socks5Dial(t, addr, tc.socksMethods, tc.socksUser, tc.socksPass, "target.example", 80, 0x01)
			if tc.wantSocksErr {
				if err == nil {
					_ = conn.Close()
					t.Fatal("socks5 authentication unexpectedly succeeded")
				}
			} else {
				if err != nil || code != 0 || method != tc.wantMethod {
					t.Fatalf("socks5: code=%d method=%d err=%v", code, method, err)
				}
				echoRoundTrip(t, conn, conn, "socks")
				_ = conn.Close()
			}

			hconn, _, hcode, _, herr := httpProxyRequest(t, addr, http.MethodConnect, "target.example:443", tc.httpAuth)
			if herr != nil && hcode == 0 {
				t.Fatalf("http request: %v", herr)
			}
			if hcode != tc.wantHTTPCode {
				t.Fatalf("http code = %d, want %d", hcode, tc.wantHTTPCode)
			}
			if hcode == 200 {
				echoRoundTrip(t, hconn, hconn, "http")
				_ = hconn.Close()
			} else if hconn != nil {
				_ = hconn.Close()
			}

			calls := dialer.callsCopy()
			if tc.wantDialCalled {
				if len(calls) != 2 {
					t.Fatalf("dial calls = %d, want 2", len(calls))
				}
				if calls[0].Username != tc.wantUsername || calls[1].Username != tc.wantUsername {
					t.Fatalf("dial usernames = %q, %q, want %q", calls[0].Username, calls[1].Username, tc.wantUsername)
				}
			} else if len(calls) != 0 {
				t.Fatalf("dial called on rejected auth: %+v", calls)
			}
		})
	}
}
