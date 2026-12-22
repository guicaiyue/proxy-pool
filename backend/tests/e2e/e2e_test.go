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
	"sync/atomic"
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
	prober := &probe.Prober{Dialers: &probe.RuntimeDialers{Nodes: mgr, Chains: mgr, Tags: mgr}}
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

	// 7. Random entry + account.
	port := freePort(t)
	entryResp := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e2e-entry", "port": port, "mode": "random",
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

// probeChain starts POST /api/v1/chains/{id}/probe and waits for the
// chain.probe operation to succeed, returning the finished operation.
func (e *env) probeChain(id int64, idempotencyKey string) map[string]any {
	e.t.Helper()
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/chains/%d/probe", id), nil,
		map[string]string{"Idempotency-Key": idempotencyKey})
	if resp.StatusCode != http.StatusAccepted {
		e.t.Fatalf("probe chain %d = %d: %s", id, resp.StatusCode, data)
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		e.t.Fatalf("probe chain %d response missing Location: %s", id, data)
	}
	op := e.waitOperation(loc)
	if op["kind"] != "chain.probe" {
		e.t.Fatalf("probe chain %d operation kind = %v: %v", id, op["kind"], op)
	}
	return op
}

// candidateScore mirrors domain.autoChainScore for the fields exposed by
// GET /api/v1/chains/{id}/candidates.
func candidateScore(h map[string]any) (float64, bool) {
	num := func(key string) float64 {
		v, _ := h[key].(float64)
		return v
	}
	sampleCount := num("sample_count")
	ewma := num("ewma_ms")
	p95 := num("p95_ms")
	latency, hasLatency := h["latency_ms"].(float64)
	successCount := num("success_count")
	failureCount := num("failure_count")
	consecutiveFailures := num("consecutive_failures")
	stale, _ := h["stale"].(bool)
	state, _ := h["state"].(string)

	measured := sampleCount > 0 || state == "healthy" || state == "degraded" ||
		ewma > 0 || p95 > 0 || hasLatency
	base := ewma
	if sampleCount >= 5 && p95 > 0 {
		base = p95
	}
	if base <= 0 && hasLatency {
		base = latency
	}
	if base < 0 {
		base = 0
	}
	penalty := 0.0
	if total := successCount + failureCount; total > 0 {
		penalty += failureCount / total * 1000
	}
	if consecutiveFailures > 0 {
		penalty += consecutiveFailures * 250
	}
	if stale {
		penalty += 500
	}
	if !measured {
		return 1e9 + base + penalty, false
	}
	return base + penalty, true
}

// expectedAutoChainHops mirrors domain.PickAutoChainCandidate for an
// environment where every node is health-unknown (usable) and there is no
// stored selection key (the same inputs ChainService.Get uses for the hops
// view of an auto chain).
func expectedAutoChainHops(t *testing.T, candidates []any) []string {
	t.Helper()
	var (
		best         []string
		bestScore    float64
		bestMeasured bool
		haveBest     bool
	)
	for _, raw := range candidates {
		c := mustMap(t, raw, "candidate")
		active, _ := c["active"].(bool)
		if !active {
			continue
		}
		hops := mustStringSlice(t, c["hops"], "candidate.hops")
		if len(hops) == 0 {
			continue
		}
		health := mustMap(t, c["health"], "candidate.health")
		if state, _ := health["state"].(string); state == "down" {
			continue
		}
		score, measured := candidateScore(health)
		if !haveBest || score < bestScore || (score == bestScore && measured && !bestMeasured) {
			best = hops
			bestScore = score
			bestMeasured = measured
			haveBest = true
		}
	}
	if !haveBest {
		t.Fatal("no usable auto-chain candidate")
	}
	return best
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

// TestAutoChainVerticalSlice exercises mode=auto chains over the real
// store/source/probe/runtime/singbox/httpapi adapters:
//
//   - two local SOCKS5 upstreams imported from a Clash YAML subscription,
//   - global probe URL settings patched through If-Match,
//   - candidate generation, end-to-end candidate probing through real sing-box
//     outbounds (single-hop and detour two-hop paths),
//   - selection reflected by GET /api/v1/chains/{id} hops and candidate health,
//   - no engine rebuild when only candidate health changes,
//   - fixed-chain probe regression (with a disabled chain entry so the fixed
//     chain outbounds are built without starting a listener).
func TestAutoChainVerticalSlice(t *testing.T) {
	// 1. Local HTTP target used as latency probe URL; records every hit so we
	// can prove probes actually traversed the sing-box outbounds.
	var targetHits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()

	// 2. Two fake SOCKS5 upstreams the fixture nodes point at.
	upA := newFakeSOCKSServer(t)
	upB := newFakeSOCKSServer(t)
	hostA, portAStr, err := net.SplitHostPort(upA.addr)
	if err != nil {
		t.Fatalf("split upstream A: %v", err)
	}
	portA, err := strconv.Atoi(portAStr)
	if err != nil {
		t.Fatalf("upstream A port: %v", err)
	}
	hostB, portBStr, err := net.SplitHostPort(upB.addr)
	if err != nil {
		t.Fatalf("split upstream B: %v", err)
	}
	portB, err := strconv.Atoi(portBStr)
	if err != nil {
		t.Fatalf("upstream B port: %v", err)
	}

	// 3. Subscription server hosting a Clash YAML fixture with two socks5 nodes.
	fixture := fmt.Sprintf(`proxies:
  - name: e2e-socks-a
    type: socks5
    server: %s
    port: %d
  - name: e2e-socks-b
    type: socks5
    server: %s
    port: %d
`, hostA, portA, hostB, portB)
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	// 4. Compose the real backend adapters (same wiring as cmd/poold).
	clock := wallClock{}
	dataDir := t.TempDir()
	st, err := store.Open(dataDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	bus := app.NewHub(clock, st)
	mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	entryMgr := entry.NewManager(mgr, entryDial(mgr), entry.Options{})
	prober := &probe.Prober{Dialers: &probe.RuntimeDialers{Nodes: mgr, Chains: mgr, Tags: mgr}}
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

	// 5. Point the global latency probe at the local target via If-Match.
	settings := e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	settingsRev := mustString(t, settings["revision"], "settings.revision")
	probeURL := target.URL + "/generate_204"
	patched := e.doOK(http.MethodPatch, "/api/v1/settings", map[string]any{
		"probe_latency_url": probeURL,
		"probe_ip_url":      target.URL + "/ip",
		"probe_timeout_ms":  3000,
	}, map[string]string{"If-Match": `"` + settingsRev + `"`}, http.StatusOK)
	if patched["probe_latency_url"] != probeURL {
		t.Fatalf("patched probe_latency_url = %v, want %q", patched["probe_latency_url"], probeURL)
	}
	if patched["probe_timeout_ms"] != float64(3000) {
		t.Fatalf("patched probe_timeout_ms = %v, want 3000", patched["probe_timeout_ms"])
	}
	if patched["revision"] == settingsRev {
		t.Fatalf("settings revision did not advance after PATCH: %v", patched["revision"])
	}

	// 6. Register the source, refresh asynchronously, and wait for both nodes.
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-auto-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-auto-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("refresh = %d: %s", resp.StatusCode, data)
	}
	op := e.waitOperation(resp.Header.Get("Location"))
	if op["kind"] != "source.refresh" {
		t.Fatalf("unexpected operation kind: %v", op["kind"])
	}

	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	nodesRaw, _ := snap["nodes"].([]any)
	if len(nodesRaw) != 2 {
		t.Fatalf("snapshot nodes = %d, want 2: %v", len(nodesRaw), snap["nodes"])
	}
	nodeKeys := map[string]string{}
	for _, raw := range nodesRaw {
		n := mustMap(t, raw, "snapshot node")
		name := mustString(t, n["name"], "node.name")
		nodeKeys[name] = mustString(t, n["key"], "node.key")
		if n["protocol"] != "socks" {
			t.Fatalf("node %s protocol = %v, want socks", name, n["protocol"])
		}
	}
	keyA, okA := nodeKeys["e2e-socks-a"]
	keyB, okB := nodeKeys["e2e-socks-b"]
	if !okA || !okB {
		t.Fatalf("imported node names = %v, want e2e-socks-a and e2e-socks-b", nodeKeys)
	}
	knownNodes := map[string]bool{keyA: true, keyB: true}

	baseEngine := e.waitEngineReady("")
	baseHash := mustString(t, baseEngine["hash"], "engine.hash")

	// 7. Create the auto chain. With two nodes, 1..2 hops and limit 4 the
	// generator should produce two single-hop and two detour candidates.
	autoChain := e.doOK(http.MethodPost, "/api/v1/chains", map[string]any{
		"name": "e2e-auto-chain",
		"mode": "auto",
		"filter": map[string]any{
			"countries":  []string{},
			"protocols":  []string{},
			"source_ids": []int64{},
			"tags":       []string{},
		},
		"min_hops":        1,
		"max_hops":        2,
		"candidate_limit": 4,
	}, nil, http.StatusCreated)
	if autoChain["mode"] != "auto" {
		t.Fatalf("auto chain mode = %v, want auto: %v", autoChain["mode"], autoChain)
	}
	if autoChain["min_hops"] != float64(1) || autoChain["max_hops"] != float64(2) ||
		autoChain["candidate_limit"] != float64(4) {
		t.Fatalf("auto chain bounds = %v/%v/%v, want 1/2/4", autoChain["min_hops"], autoChain["max_hops"], autoChain["candidate_limit"])
	}
	autoID := int64(mustNumber(t, autoChain["id"], "auto chain id"))
	if rawHops, ok := autoChain["hops"].([]any); ok && len(rawHops) > 0 {
		initialHops := mustStringSlice(t, autoChain["hops"], "auto chain initial hops")
		if len(initialHops) > 2 {
			t.Fatalf("auto chain initial hops = %v, want <= 2 hops", initialHops)
		}
		for _, h := range initialHops {
			if !knownNodes[h] {
				t.Fatalf("auto chain initial hops include unknown node %q: %v", h, initialHops)
			}
		}
	}

	// Candidate outbounds participate in the engine hash: wait for the rebuild
	// that includes ac:<chainID>:<slot>:<hop> tags before probing.
	autoEngine := e.waitEngineReady(baseHash)
	if autoEngine["hash"] == baseHash {
		t.Fatalf("engine hash did not change after adding auto chain candidates")
	}

	// 8. Probe the auto chain through the HTTP API operation path.
	probeOp := e.probeChain(autoID, "e2e-auto-probe-1")
	result := mustMap(t, probeOp["result"], "probe operation result")
	if int64(mustNumber(t, result["chain_id"], "probe result chain_id")) != autoID {
		t.Fatalf("probe result chain_id = %v, want %d", result["chain_id"], autoID)
	}
	opHealth := mustMap(t, result["health"], "probe result health")
	if state, _ := opHealth["state"].(string); state == "" || state == "unknown" {
		t.Fatalf("probe result health state = %v, want measured state", opHealth["state"])
	}
	opCandidates, ok := result["candidates"].([]any)
	if !ok || len(opCandidates) < 2 {
		t.Fatalf("probe result candidates = %v, want >= 2", result["candidates"])
	}

	// 9. Inspect candidates: shape, per-candidate probe samples, and recorded
	// failures instead of crashes.
	candList := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d/candidates", autoID), nil, nil, http.StatusOK)
	candidates, ok := candList["items"].([]any)
	if !ok || len(candidates) < 2 || len(candidates) > 4 {
		t.Fatalf("auto candidates = %v, want 2..4", candList["items"])
	}
	seenSlots := map[int64]bool{}
	seenPathKeys := map[string]bool{}
	healthyCount := 0
	multiHopCount := 0
	multiHopHealthy := 0
	for _, raw := range candidates {
		c := mustMap(t, raw, "candidate")
		if int64(mustNumber(t, c["chain_id"], "candidate.chain_id")) != autoID {
			t.Fatalf("candidate chain_id = %v, want %d", c["chain_id"], autoID)
		}
		slot := int64(mustNumber(t, c["slot"], "candidate.slot"))
		if slot < 0 || seenSlots[slot] {
			t.Fatalf("candidate slot %d invalid or duplicated", slot)
		}
		seenSlots[slot] = true
		pathKey := mustString(t, c["path_key"], "candidate.path_key")
		if seenPathKeys[pathKey] {
			t.Fatalf("duplicate candidate path_key %s", pathKey)
		}
		seenPathKeys[pathKey] = true
		if active, _ := c["active"].(bool); !active {
			t.Fatalf("candidate slot %d not active: %v", slot, c)
		}
		hops := mustStringSlice(t, c["hops"], fmt.Sprintf("candidate[%d].hops", slot))
		if len(hops) < 1 || len(hops) > 2 {
			t.Fatalf("candidate slot %d hops = %v, want 1..2", slot, hops)
		}
		seenHops := map[string]bool{}
		for _, h := range hops {
			if !knownNodes[h] {
				t.Fatalf("candidate slot %d hops include unknown node %q: %v", slot, h, hops)
			}
			if seenHops[h] {
				t.Fatalf("candidate slot %d has duplicate hop %q: %v", slot, h, hops)
			}
			seenHops[h] = true
		}
		health := mustMap(t, c["health"], fmt.Sprintf("candidate[%d].health", slot))
		sampleCount := mustNumber(t, health["sample_count"], "candidate.health.sample_count")
		if sampleCount <= 0 {
			t.Fatalf("candidate slot %d sample_count = %v, want > 0", slot, sampleCount)
		}
		state, _ := health["state"].(string)
		lastError, _ := health["last_error"].(string)
		switch state {
		case "healthy":
			if lastError != "" {
				t.Fatalf("healthy candidate slot %d has last_error %q", slot, lastError)
			}
			if mustNumber(t, health["success_count"], "candidate.health.success_count") < 1 {
				t.Fatalf("healthy candidate slot %d success_count = %v", slot, health["success_count"])
			}
			healthyCount++
			if len(hops) > 1 {
				multiHopHealthy++
			}
		case "degraded", "down":
			if lastError == "" {
				t.Fatalf("failed candidate slot %d state %s without last_error: %v", slot, state, health)
			}
			if mustNumber(t, health["failure_count"], "candidate.health.failure_count") < 1 {
				t.Fatalf("failed candidate slot %d failure_count = %v", slot, health["failure_count"])
			}
		default:
			t.Fatalf("candidate slot %d health state = %q, want healthy/degraded/down: %v", slot, state, health)
		}
		if len(hops) > 1 {
			multiHopCount++
		}
		t.Logf("candidate slot=%d hops=%v state=%s sample_count=%.0f ewma_ms=%.2f last_error=%q",
			slot, hops, state, sampleCount, mustNumber(t, health["ewma_ms"], "candidate.health.ewma_ms"), lastError)
	}
	if healthyCount < 2 {
		t.Fatalf("healthy candidate count = %d, want >= 2: %v", healthyCount, candList["items"])
	}
	if multiHopCount == 0 {
		t.Fatalf("no multi-hop detour candidate was generated: %v", candList["items"])
	}
	if multiHopHealthy == 0 {
		t.Fatalf("no multi-hop detour candidate probed healthy: %v", candList["items"])
	}

	// 10. GET chain hops must equal the currently selected candidate path
	// (computed with the same scoring rule the service uses).
	expectedHops := expectedAutoChainHops(t, candidates)
	chainView := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", autoID), nil, nil, http.StatusOK)
	selectedHops := mustStringSlice(t, chainView["hops"], "auto chain hops")
	if len(selectedHops) == 0 {
		t.Fatalf("auto chain selected hops are empty after probing: %v", chainView)
	}
	if !sameStrings(selectedHops, expectedHops) {
		t.Fatalf("auto chain hops = %v, expected best candidate path %v", selectedHops, expectedHops)
	}
	t.Logf("auto chain selected hops=%v (candidates=%d healthy=%d multi_hop_healthy=%d)", selectedHops, len(candidates), healthyCount, multiHopHealthy)
	chainHealth := mustMap(t, chainView["health"], "auto chain health")
	if chainHealth["state"] != "healthy" {
		t.Fatalf("auto chain health state = %v, want healthy: %v", chainHealth["state"], chainHealth)
	}
	// Candidate health updates never change EngineHash.
	afterProbe := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	if afterProbe["state"] != "ready" || afterProbe["hash"] != autoEngine["hash"] {
		t.Fatalf("engine changed after candidate probe: before=%v after=%v", autoEngine, afterProbe)
	}
	autoHits := targetHits.Load()
	if autoHits < 2 {
		t.Fatalf("latency target hits = %d after auto probe, want >= 2 (candidate probes did not traverse sing-box)", autoHits)
	}

	// 11. Fixed-chain regression: explicit hops, no candidates, real probe.
	fixedChain := e.doOK(http.MethodPost, "/api/v1/chains", map[string]any{
		"name": "e2e-fixed-chain",
		"mode": "fixed",
		"hops": []string{keyA, keyB},
	}, nil, http.StatusCreated)
	if fixedChain["mode"] != "fixed" {
		t.Fatalf("fixed chain mode = %v, want fixed", fixedChain["mode"])
	}
	fixedHops := mustStringSlice(t, fixedChain["hops"], "fixed chain hops")
	if !sameStrings(fixedHops, []string{keyA, keyB}) {
		t.Fatalf("fixed chain hops = %v, want [%s %s]", fixedHops, keyA, keyB)
	}
	fixedID := int64(mustNumber(t, fixedChain["id"], "fixed chain id"))
	fixedCands := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d/candidates", fixedID), nil, nil, http.StatusOK)
	if items, _ := fixedCands["items"].([]any); len(items) != 0 {
		t.Fatalf("fixed chain candidates = %v, want empty", fixedCands["items"])
	}

	// A disabled chain-mode entry references the fixed chain so its c:<id>:<i>
	// outbounds are built, without starting an entry listener.
	entryResp := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":     "e2e-fixed-entry",
		"port":     freePort(t),
		"mode":     "chain",
		"chain_id": fixedID,
		"enabled":  false,
	}, nil, http.StatusCreated)
	if entryResp["enabled"] != false {
		t.Fatalf("fixed chain entry enabled = %v, want false", entryResp["enabled"])
	}
	fixedEngine := e.waitEngineReady(autoEngine["hash"].(string))
	if fixedEngine["hash"] == autoEngine["hash"] {
		t.Fatalf("engine hash did not change after referencing fixed chain")
	}

	probeOp = e.probeChain(fixedID, "e2e-fixed-probe-1")
	result = mustMap(t, probeOp["result"], "fixed probe result")
	if int64(mustNumber(t, result["chain_id"], "fixed probe result chain_id")) != fixedID {
		t.Fatalf("fixed probe result chain_id = %v, want %d", result["chain_id"], fixedID)
	}
	fixedView := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", fixedID), nil, nil, http.StatusOK)
	if fixedView["mode"] != "fixed" {
		t.Fatalf("fixed chain mode after probe = %v", fixedView["mode"])
	}
	if got := mustStringSlice(t, fixedView["hops"], "fixed chain hops after probe"); !sameStrings(got, fixedHops) {
		t.Fatalf("fixed chain hops changed after probe: %v, want %v", got, fixedHops)
	}
	fixedHealth := mustMap(t, fixedView["health"], "fixed chain health")
	if fixedHealth["state"] != "healthy" {
		t.Fatalf("fixed chain health state = %v, want healthy: %v", fixedHealth["state"], fixedHealth)
	}
	if lat, ok := fixedHealth["latency_ms"].(float64); !ok || lat <= 0 {
		t.Fatalf("fixed chain latency_ms = %v, want > 0", fixedHealth["latency_ms"])
	}
	if afterFixed := targetHits.Load(); afterFixed <= autoHits {
		t.Fatalf("fixed chain probe did not reach the local target (hits %d -> %d)", autoHits, afterFixed)
	}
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
