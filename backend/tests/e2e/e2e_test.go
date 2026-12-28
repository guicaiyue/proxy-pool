//go:build e2e

// Package e2e holds end-to-end vertical slices exercised over real adapters.
// Run with: go test -tags e2e ./tests/e2e
package e2e

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/httpapi"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/probe"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/source"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/entry"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now().UTC() }

// fakeSOCKSServer is a minimal no-auth SOCKS5 CONNECT upstream for the
// fixture node. It dials the requested destination and pipes bytes.
type fakeSOCKSServer struct {
	ln   net.Listener
	addr string
	wg   sync.WaitGroup
}

func newFakeSOCKSServer(t *testing.T) *fakeSOCKSServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake socks: %v", err)
	}
	s := &fakeSOCKSServer{ln: ln, addr: ln.Addr().String()}
	s.wg.Add(1)
	go s.serve()
	t.Cleanup(func() {
		_ = ln.Close()
		s.wg.Wait()
	})
	return s
}

func (s *fakeSOCKSServer) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handle(conn)
		}()
	}
}

func (s *fakeSOCKSServer) handle(conn net.Conn) {
	defer conn.Close()
	br := bufio.NewReader(conn)
	var hdr [2]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil || hdr[0] != 0x05 {
		return
	}
	methods := make([]byte, int(hdr[1]))
	if _, err := io.ReadFull(br, methods); err != nil {
		return
	}
	if _, err := conn.Write([]byte{0x05, 0x00}); err != nil {
		return
	}
	var req [4]byte
	if _, err := io.ReadFull(br, req[:]); err != nil || req[0] != 0x05 || req[1] != 0x01 {
		return
	}
	var host string
	switch req[3] {
	case 0x01:
		var ip [4]byte
		if _, err := io.ReadFull(br, ip[:]); err != nil {
			return
		}
		host = net.IP(ip[:]).String()
	case 0x03:
		var l [1]byte
		if _, err := io.ReadFull(br, l[:]); err != nil {
			return
		}
		name := make([]byte, int(l[0]))
		if _, err := io.ReadFull(br, name); err != nil {
			return
		}
		host = string(name)
	case 0x04:
		var ip [16]byte
		if _, err := io.ReadFull(br, ip[:]); err != nil {
			return
		}
		host = net.IP(ip[:]).String()
	default:
		return
	}
	var portBuf [2]byte
	if _, err := io.ReadFull(br, portBuf[:]); err != nil {
		return
	}
	port := int(binary.BigEndian.Uint16(portBuf[:]))
	upstream, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(port)), 3*time.Second)
	if err != nil {
		_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	defer upstream.Close()
	if _, err := conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
		return
	}
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(upstream, br)
		if cw, ok := upstream.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(conn, upstream)
		if cw, ok := conn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
		done <- struct{}{}
	}()
	<-done
	<-done
}

type env struct {
	t       *testing.T
	baseURL string
	token   string
	http    *http.Client
}

func (e *env) do(method, path string, body any, headers map[string]string) (*http.Response, []byte) {
	e.t.Helper()
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			e.t.Fatalf("marshal: %v", err)
		}
		rdr = strings.NewReader(string(b))
	}
	req, err := http.NewRequest(method, e.baseURL+path, rdr)
	if err != nil {
		e.t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+e.token)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.http.Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, path, err)
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		e.t.Fatalf("read body: %v", err)
	}
	return resp, data
}

func (e *env) doOK(method, path string, body any, headers map[string]string, want int) map[string]any {
	e.t.Helper()
	resp, data := e.do(method, path, body, headers)
	if resp.StatusCode != want {
		e.t.Fatalf("%s %s = %d, want %d: %s", method, path, resp.StatusCode, want, data)
	}
	var m map[string]any
	if len(data) > 0 {
		if err := json.Unmarshal(data, &m); err != nil {
			e.t.Fatalf("decode %s: %v", path, err)
		}
	}
	return m
}

func (e *env) waitOperation(loc string) map[string]any {
	e.t.Helper()
	path := loc
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	deadline := time.Now().Add(15 * time.Second)
	var op map[string]any
	for time.Now().Before(deadline) {
		op = e.doOK(http.MethodGet, path, nil, nil, http.StatusOK)
		state, _ := op["state"].(string)
		if state == "succeeded" {
			return op
		}
		if state == "failed" || state == "canceled" {
			e.t.Fatalf("operation %s ended in state %s: %v", path, state, op)
		}
		time.Sleep(25 * time.Millisecond)
	}
	e.t.Fatalf("operation %s did not finish: %v", path, op)
	return nil
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// httpConnectGet opens an HTTP CONNECT tunnel through the entry's HTTP proxy
// and performs a GET on the target.
func httpConnectGet(t *testing.T, proxyAddr, targetHost string, targetPort int) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial entry http proxy: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	br := bufio.NewReader(conn)
	fmt.Fprintf(conn, "CONNECT %s:%d HTTP/1.1\r\nHost: %s:%d\r\n\r\n", targetHost, targetPort, targetHost, targetPort)
	statusLine, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read CONNECT status: %v", err)
	}
	if !strings.Contains(statusLine, " 200 ") {
		var rest strings.Builder
		rest.WriteString(statusLine)
		for {
			line, err := br.ReadString('\n')
			rest.WriteString(line)
			if err != nil || line == "\r\n" || line == "\n" {
				break
			}
		}
		t.Fatalf("CONNECT failed: %q", rest.String())
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read CONNECT headers: %v", err)
		}
		if line == "\r\n" || line == "\n" {
			break
		}
	}
	fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: %s:%d\r\nConnection: close\r\n\r\n", targetHost, targetPort)
	data, err := io.ReadAll(io.MultiReader(br, conn))
	if err != nil {
		t.Fatalf("read tunneled response: %v", err)
	}
	return string(data)
}

// socks5Get dials the entry's SOCKS5 listener (no auth, random mode) and
// performs a GET on the target through the CONNECT tunnel.
func socks5Get(t *testing.T, proxyAddr, targetHost string, targetPort int) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial entry socks5: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	br := bufio.NewReader(conn)
	if _, err := conn.Write([]byte{0x05, 0x01, 0x00}); err != nil {
		t.Fatalf("socks greeting: %v", err)
	}
	var greet [2]byte
	if _, err := io.ReadFull(br, greet[:]); err != nil {
		t.Fatalf("socks greeting reply: %v", err)
	}
	if greet[0] != 0x05 || greet[1] != 0x00 {
		t.Fatalf("socks greeting reply = %v", greet)
	}
	ip := net.ParseIP(targetHost).To4()
	if ip == nil {
		t.Fatalf("target host %q must be IPv4 in this test", targetHost)
	}
	req := []byte{0x05, 0x01, 0x00, 0x01, ip[0], ip[1], ip[2], ip[3], byte(targetPort >> 8), byte(targetPort)}
	if _, err := conn.Write(req); err != nil {
		t.Fatalf("socks connect req: %v", err)
	}
	var reply [10]byte
	if _, err := io.ReadFull(br, reply[:]); err != nil {
		t.Fatalf("socks connect reply: %v", err)
	}
	if reply[0] != 0x05 || reply[1] != 0x00 {
		t.Fatalf("socks connect failed: %v", reply)
	}
	fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: %s:%d\r\nConnection: close\r\n\r\n", targetHost, targetPort)
	data, err := io.ReadAll(io.MultiReader(br, conn))
	if err != nil {
		t.Fatalf("read socks response: %v", err)
	}
	return string(data)
}

func TestVerticalSliceSubscribeRefreshEntryProxy(t *testing.T) {
	// 1. Echo target and fake SOCKS5 upstream that the fixture node points at.
	echo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("echo-ok"))
	}))
	defer echo.Close()
	echoAddr := echo.Listener.Addr().(*net.TCPAddr)

	upstream := newFakeSOCKSServer(t)
	upHost, upPortStr, _ := net.SplitHostPort(upstream.addr)
	upPort, _ := strconv.Atoi(upPortStr)

	// 2. Subscription server hosting a Clash YAML fixture with one socks5 node.
	fixture := fmt.Sprintf("proxies:\n  - name: local-upstream\n    type: socks5\n    server: %s\n    port: %d\n", upHost, upPort)
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	// 3. Compose the real backend adapters (same wiring as cmd/poold).
	clock := wallClock{}
	dataDir := t.TempDir()
	st, err := store.Open(dataDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	bus := app.NewHub(clock, st)
	mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	entryMgr := entry.NewManager(mgr, entryDial(mgr), entry.Options{})
	prober := &probe.Prober{Dialers: &probe.RuntimeDialers{Nodes: mgr, Tags: mgr}}
	a, err := app.New(app.Deps{
		Clock:     clock,
		Store:     st,
		Fetcher:   &source.Fetcher{AllowFiles: true},
		Converter: &source.Converter{},
		Engine:    mgr,
		Listeners: entryMgr,
		Prober:    prober,
		Bus:       bus,
	})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	token := "e2e-admin-token"
	apiSrv, err := httpapi.New(httpapi.Deps{
		App:        a,
		Clock:      clock,
		AdminToken: token,
		Version:    "e2e",
	})
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	httpSrv := httptest.NewServer(apiSrv.Handler())
	t.Cleanup(func() {
		httpSrv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = a.Close(ctx)
		_ = st.Close()
	})
	e := &env{t: t, baseURL: httpSrv.URL, token: token, http: &http.Client{Timeout: 20 * time.Second}}

	// 4. Liveness over HTTP.
	e.doOK(http.MethodGet, "/healthz", nil, nil, http.StatusOK)

	// 5. Register the source, refresh asynchronously, and wait for the catalog.
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(src["id"].(float64))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil, map[string]string{"Idempotency-Key": "e2e-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("refresh = %d: %s", resp.StatusCode, data)
	}
	op := e.waitOperation(resp.Header.Get("Location"))
	if op["kind"] != "source.refresh" {
		t.Fatalf("unexpected operation kind: %v", op["kind"])
	}

	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	nodes := snap["nodes"].([]any)
	if len(nodes) != 1 {
		t.Fatalf("snapshot nodes = %d, want 1: %v", len(nodes), nodes)
	}
	node := nodes[0].(map[string]any)
	nodeKey := node["key"].(string)
	if node["name"] != "local-upstream" || node["protocol"] != "socks" {
		t.Fatalf("unexpected node: %v", node)
	}
	if _, hasHealth := node["health"]; hasHealth {
		t.Fatalf("snapshot must not include health: %v", node)
	}

	// 6. Engine should become ready after the source applied.
	deadline := time.Now().Add(15 * time.Second)
	engine := map[string]any{}
	for time.Now().Before(deadline) {
		engine = e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
		if engine["state"] == "ready" {
			break
		}
		if engine["state"] == "failed" {
			t.Fatalf("engine build failed: %v", engine)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if engine["state"] != "ready" {
		t.Fatalf("engine not ready: %v", engine)
	}

	// 7. Ordinary entry + account.
	port := freePort(t)
	entryResp := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e2e-entry", "port": port,
	}, nil, http.StatusCreated)
	entryID := int64(entryResp["id"].(float64))
	if entryResp["enabled"] != true {
		t.Fatalf("entry enabled default = %v", entryResp["enabled"])
	}
	acc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", entryID), map[string]any{
		"username": "alice",
	}, nil, http.StatusCreated)
	if _, leaked := acc["password"]; leaked {
		t.Fatalf("account create leaked password: %v", acc)
	}
	resp, data = e.do(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts/%d/reveal", entryID, int64(acc["id"].(float64))), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("reveal = %d: %s", resp.StatusCode, data)
	}
	if resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("reveal Cache-Control = %q", resp.Header.Get("Cache-Control"))
	}

	// Wait for the listener to be running.
	deadline = time.Now().Add(10 * time.Second)
	var entryState map[string]any
	for time.Now().Before(deadline) {
		entryState = e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d", entryID), nil, nil, http.StatusOK)
		ls := entryState["listener"].(map[string]any)
		if ls["state"] == "running" {
			break
		}
		if ls["state"] == "error" {
			t.Fatalf("listener error: %v", ls)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if entryState["listener"].(map[string]any)["state"] != "running" {
		t.Fatalf("listener not running: %v", entryState["listener"])
	}

	// 8. Traffic through the real entry listeners: HTTP CONNECT and SOCKS5.
	proxyAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	httpBody := httpConnectGet(t, proxyAddr, "127.0.0.1", echoAddr.Port)
	if !strings.Contains(httpBody, "echo-ok") {
		t.Fatalf("HTTP CONNECT path did not reach echo: %q", httpBody)
	}
	socksBody := socks5Get(t, proxyAddr, "127.0.0.1", echoAddr.Port)
	if !strings.Contains(socksBody, "echo-ok") {
		t.Fatalf("SOCKS5 path did not reach echo: %q", socksBody)
	}

	// 9. Probe endpoint on the node is accepted as an operation (environment
	// is local; result may be OK or a normal probe failure).
	probeResp, probeData := e.do(http.MethodPost, "/api/v1/nodes/"+nodeKey+"/probe", nil, nil)
	if probeResp.StatusCode != http.StatusAccepted {
		t.Fatalf("probe node = %d: %s", probeResp.StatusCode, probeData)
	}
	_ = e.doOK(http.MethodGet, "/api/v1/diagnostics", nil, nil, http.StatusOK)
}

func mustMap(t *testing.T, v any, what string) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s is not an object: %#v", what, v)
	}
	return m
}

func mustString(t *testing.T, v any, what string) string {
	t.Helper()
	s, ok := v.(string)
	if !ok || s == "" {
		t.Fatalf("%s is not a non-empty string: %#v", what, v)
	}
	return s
}

func mustNumber(t *testing.T, v any, what string) float64 {
	t.Helper()
	n, ok := v.(float64)
	if !ok {
		t.Fatalf("%s is not a number: %#v", what, v)
	}
	return n
}

func mustStringSlice(t *testing.T, v any, what string) []string {
	t.Helper()
	arr, ok := v.([]any)
	if !ok {
		t.Fatalf("%s is not an array: %#v", what, v)
	}
	out := make([]string, 0, len(arr))
	for i, raw := range arr {
		s, ok := raw.(string)
		if !ok || s == "" {
			t.Fatalf("%s[%d] is not a non-empty string: %#v", what, i, raw)
		}
		out = append(out, s)
	}
	return out
}

// waitEngineReady waits until the engine is ready. When differentHash is
// non-empty it also waits for the engine hash to move away from that value so
// callers can observe a pending policy change being built.
func (e *env) waitEngineReady(differentHash string) map[string]any {
	e.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var engine map[string]any
	for time.Now().Before(deadline) {
		engine = e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
		switch engine["state"] {
		case "failed":
			e.t.Fatalf("engine build failed: %v", engine)
		case "ready":
			if differentHash == "" || engine["hash"] != differentHash {
				return engine
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	e.t.Fatalf("engine not ready (want hash != %q): %v", differentHash, engine)
	return nil
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// entryDial adapts runtime routing to the entry listener's DialFunc so the
// listener can record which node/chain served each connection.
func entryDial(m *runtime.Manager) entry.DialFunc {
	return func(ctx context.Context, entryID int64, username, network, host string, port uint16) (entry.DialResult, error) {
		conn, route, err := m.DialWithRoute(ctx, entryID, username, network, host, port)
		if err != nil {
			return entry.DialResult{}, err
		}
		return entry.DialResult{Conn: conn, Route: route}, nil
	}
}
