//go:build e2e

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
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/scheduler"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/source"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/entry"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// instrumentedSOCKSServer is a minimal no-auth SOCKS5 CONNECT upstream that
// counts CONNECT requests and can be switched into a failing mode. It is used
// by the node-chain e2e tests to prove which hop actually carried traffic and
// to simulate a down node without waiting on network timeouts.
type instrumentedSOCKSServer struct {
	ln       net.Listener
	addr     string
	wg       sync.WaitGroup
	connects atomic.Int64
	dials    atomic.Int64
	fail     atomic.Bool
}

func newInstrumentedSOCKSServer(t *testing.T) *instrumentedSOCKSServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen instrumented socks: %v", err)
	}
	s := &instrumentedSOCKSServer{ln: ln, addr: ln.Addr().String()}
	s.wg.Add(1)
	go s.serve()
	t.Cleanup(func() {
		_ = ln.Close()
		s.wg.Wait()
	})
	return s
}

func (s *instrumentedSOCKSServer) serve() {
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

func (s *instrumentedSOCKSServer) handle(conn net.Conn) {
	defer conn.Close()
	if s.fail.Load() {
		return
	}
	br := bufio.NewReader(conn)
	var hdr [2]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil || hdr[0] != 0x05 {
		return
	}
	methods := make([]byte, int(hdr[1]))
	if _, err := io.ReadFull(br, methods); err != nil {
		return
	}
	if s.fail.Load() {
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
	if s.fail.Load() {
		return
	}
	s.connects.Add(1)
	upstream, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(port)), 3*time.Second)
	if err != nil {
		_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	defer upstream.Close()
	s.dials.Add(1)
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

// manualClock is a concurrency-safe controllable clock for tier dwell tests.
type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func newManualClock(t time.Time) *manualClock {
	return &manualClock{now: t.UTC()}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// e2eAdvanceToNodeChainDue advances the manual clock in tick steps until the
// chain's deterministic slot matches and at least interval has elapsed since
// the given last probe start (zero time means never probed).
func e2eAdvanceToNodeChainDue(clock *manualClock, chainID int64, interval, tick time.Duration, since time.Time) {
	slots := int(interval / tick)
	if slots < 1 {
		slots = 1
	}
	for i := 0; i < 2*slots+4; i++ {
		clock.Advance(tick)
		now := clock.Now()
		if !now.Before(since.Add(interval)) && domain.NodeChainProbeSlotMatches(chainID, interval, tick, now) {
			return
		}
	}
	panic("e2e: no due node-chain slot found")
}

// countingProber wraps a real prober and counts candidate probe calls per
// chain tag prefix so tests can assert which chains a tier job touched.
type countingProber struct {
	inner     app.Prober
	mu        sync.Mutex
	chainTags map[string]int
}

func newCountingProber(inner app.Prober) *countingProber {
	return &countingProber{inner: inner, chainTags: map[string]int{}}
}

func (p *countingProber) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	if target.Kind == app.ProbeTargetChainCandidate {
		p.mu.Lock()
		p.chainTags[target.Tag]++
		p.mu.Unlock()
	}
	return p.inner.Probe(ctx, target, opts)
}

func (p *countingProber) chainCalls(chainID int64) int {
	prefix := fmt.Sprintf("ac:%d:", chainID)
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for tag, n := range p.chainTags {
		if strings.HasPrefix(tag, prefix) {
			total += n
		}
	}
	return total
}

func (p *countingProber) reset() {
	p.mu.Lock()
	p.chainTags = map[string]int{}
	p.mu.Unlock()
}

type e2eStack struct {
	env   *env
	app   *app.App
	mgr   *runtime.Manager
	store *store.Store
}

// newE2EStack composes the same real adapters as cmd/poold. wrap, when set,
// receives the real probe.Prober (already wired to the runtime manager) and
// returns the Prober the app uses. opts may adjust the app dependencies before
// wiring (for example to inject local reachability targets).
func newE2EStack(t *testing.T, clock app.Clock, wrap func(*probe.Prober) app.Prober, opts ...func(*app.Deps)) *e2eStack {
	t.Helper()
	dataDir := t.TempDir()
	st, err := store.Open(dataDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	bus := app.NewHub(clock, st)
	mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	entryMgr := entry.NewManager(mgr, entryDial(mgr), entry.Options{})
	baseProber := &probe.Prober{
		Dialers: &probe.RuntimeDialers{Nodes: mgr, Chains: mgr, Tags: mgr},
		Now:     clock.Now,
	}
	var prober app.Prober = baseProber
	if wrap != nil {
		prober = wrap(baseProber)
	}
	deps := app.Deps{
		Clock:     clock,
		Store:     st,
		Fetcher:   &source.Fetcher{AllowFiles: true},
		Converter: &source.Converter{},
		Engine:    mgr,
		Listeners: entryMgr,
		Prober:    prober,
		Bus:       bus,
	}
	for _, opt := range opts {
		opt(&deps)
	}
	a, err := app.New(deps)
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
	return &e2eStack{env: e, app: a, mgr: mgr, store: st}
}

func proxyYAML(name, addr string) string {
	host, portStr, _ := net.SplitHostPort(addr)
	port, _ := strconv.Atoi(portStr)
	return fmt.Sprintf("  - name: %s\n    type: socks5\n    server: %s\n    port: %d\n", name, host, port)
}

func (e *env) patchNode(key string, patch map[string]any) map[string]any {
	e.t.Helper()
	node := e.doOK(http.MethodGet, "/api/v1/nodes/"+key, nil, nil, http.StatusOK)
	rev := mustString(e.t, node["revision"], "node.revision")
	return e.doOK(http.MethodPatch, "/api/v1/nodes/"+key, patch,
		map[string]string{"If-Match": `"` + rev + `"`}, http.StatusOK)
}

func (e *env) probeNode(key, idempotencyKey string) map[string]any {
	e.t.Helper()
	resp, data := e.do(http.MethodPost, "/api/v1/nodes/"+key+"/probe", nil,
		map[string]string{"Idempotency-Key": idempotencyKey})
	if resp.StatusCode != http.StatusAccepted {
		e.t.Fatalf("probe node %s = %d: %s", key, resp.StatusCode, data)
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		e.t.Fatalf("probe node %s response missing Location: %s", key, data)
	}
	op := e.waitOperation(loc)
	if op["kind"] != "node.probe" {
		e.t.Fatalf("probe node %s operation kind = %v: %v", key, op["kind"], op)
	}
	return op
}

func (e *env) refreshChainCandidates(id int64, idempotencyKey string) map[string]any {
	e.t.Helper()
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/chains/%d/candidates/refresh", id), nil,
		map[string]string{"Idempotency-Key": idempotencyKey})
	if resp.StatusCode != http.StatusAccepted {
		e.t.Fatalf("refresh chain %d candidates = %d: %s", id, resp.StatusCode, data)
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		e.t.Fatalf("refresh chain %d response missing Location: %s", id, data)
	}
	op := e.waitOperation(loc)
	if op["kind"] != "chain.candidates_refresh" {
		e.t.Fatalf("refresh chain %d operation kind = %v: %v", id, op["kind"], op)
	}
	return mustMap(e.t, op["result"], "candidates refresh result")
}

// waitOperationFinal waits for an operation to reach any terminal state
// (succeeded, failed or canceled) without failing the test on a failed op.
func (e *env) waitOperationFinal(loc string) map[string]any {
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
		if state == "succeeded" || state == "failed" || state == "canceled" {
			return op
		}
		time.Sleep(25 * time.Millisecond)
	}
	e.t.Fatalf("operation %s did not finish: %v", path, op)
	return nil
}

func (e *env) listCandidates(chainID int64) []map[string]any {
	e.t.Helper()
	res := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d/candidates", chainID), nil, nil, http.StatusOK)
	rawItems, _ := res["items"].([]any)
	out := make([]map[string]any, 0, len(rawItems))
	for _, raw := range rawItems {
		out = append(out, mustMap(e.t, raw, "candidate"))
	}
	return out
}

func eventDataList(t *testing.T, e *env, eventType string) []map[string]any {
	t.Helper()
	res := e.doOK(http.MethodGet, "/api/v1/events?after_seq=0&limit=200", nil, nil, http.StatusOK)
	rawItems, _ := res["items"].([]any)
	out := make([]map[string]any, 0)
	for _, raw := range rawItems {
		item := mustMap(t, raw, "event")
		if typ, _ := item["type"].(string); typ != eventType {
			continue
		}
		data, ok := item["data"].(map[string]any)
		if !ok {
			continue
		}
		out = append(out, data)
	}
	return out
}

func chainSwitchEvents(t *testing.T, e *env, chainID int64) []map[string]any {
	t.Helper()
	out := make([]map[string]any, 0)
	for _, data := range eventDataList(t, e, "chain.node_switched") {
		id, ok := data["chain_id"].(float64)
		if ok && int64(id) == chainID {
			out = append(out, data)
		}
	}
	return out
}

func nodeTierEvents(t *testing.T, e *env, nodeKey string) []map[string]any {
	t.Helper()
	out := make([]map[string]any, 0)
	for _, data := range eventDataList(t, e, "node.tier_changed") {
		if key, _ := data["node_key"].(string); key == nodeKey {
			out = append(out, data)
		}
	}
	return out
}

func nodeTierState(t *testing.T, e *env, key string) (tier int, score float64, reason string, hasTier bool) {
	t.Helper()
	node := e.doOK(http.MethodGet, "/api/v1/nodes/"+key, nil, nil, http.StatusOK)
	if raw, ok := node["quality_tier"].(float64); ok {
		tier = int(raw)
		hasTier = true
	}
	if raw, ok := node["quality_score"].(float64); ok {
		score = raw
	}
	if raw, ok := node["quality_reason"].(string); ok {
		reason = raw
	}
	return tier, score, reason, hasTier
}

func nodeHealthState(t *testing.T, e *env, key string) string {
	t.Helper()
	node := e.doOK(http.MethodGet, "/api/v1/nodes/"+key, nil, nil, http.StatusOK)
	h := mustMap(t, node["health"], "node.health")
	state, _ := h["state"].(string)
	return state
}

func nodeHealthJSON(t *testing.T, e *env, key string) string {
	t.Helper()
	node := e.doOK(http.MethodGet, "/api/v1/nodes/"+key, nil, nil, http.StatusOK)
	raw, err := json.Marshal(node["health"])
	if err != nil {
		t.Fatalf("marshal node %s health: %v", key, err)
	}
	return string(raw)
}

// tryHTTPConnectGet performs a GET through the entry's HTTP proxy without
// fatally failing on a non-200 CONNECT response.
func tryHTTPConnectGet(t *testing.T, proxyAddr, targetHost string, targetPort int) (string, string, error) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		return "", "", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	br := bufio.NewReader(conn)
	fmt.Fprintf(conn, "CONNECT %s:%d HTTP/1.1\r\nHost: %s:%d\r\n\r\n", targetHost, targetPort, targetHost, targetPort)
	statusLine, err := br.ReadString('\n')
	if err != nil {
		return "", "", err
	}
	statusLine = strings.TrimSpace(statusLine)
	if !strings.Contains(statusLine, " 200 ") {
		return statusLine, "", nil
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return statusLine, "", err
		}
		if line == "\r\n" || line == "\n" {
			break
		}
	}
	fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: %s:%d\r\nConnection: close\r\n\r\n", targetHost, targetPort)
	data, err := io.ReadAll(io.MultiReader(br, conn))
	return statusLine, string(data), err
}

// TestNodeChainVerticalSlice exercises mode=node chains over the real
// store/source/probe/runtime/singbox/entry/httpapi adapters:
//
//   - A/B transit nodes, fixed landing E and an unrelated exit E2,
//   - candidates are exactly P++[E] (no E2), stable slots on refresh,
//   - real candidate probes through sing-box detours end at E only,
//   - path probing never writes node health and never changes EngineHash,
//   - entry traffic uses E (never E2), runtime route ends at E,
//   - disabling E yields target_unavailable on probe and route with no
//     fallback to E2/auto,
//   - fixed-chain creation regression.
func TestNodeChainVerticalSlice(t *testing.T) {
	var targetHits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		switch r.URL.Path {
		case "/generate_204":
			w.WriteHeader(http.StatusNoContent)
		case "/ip":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ip":"198.51.100.7","country":"US","city":"Test City","org":"Example Residential ISP","asn":"AS64500","proxy":false,"hosting":false,"mobile":false}`))
		default:
			_, _ = w.Write([]byte("echo-ok"))
		}
	}))
	defer target.Close()
	targetPort := target.Listener.Addr().(*net.TCPAddr).Port

	upA := newInstrumentedSOCKSServer(t)
	upB := newInstrumentedSOCKSServer(t)
	upE := newInstrumentedSOCKSServer(t)
	upE2 := newInstrumentedSOCKSServer(t)

	fixture := "proxies:\n" +
		proxyYAML("e2e-node-a", upA.addr) +
		proxyYAML("e2e-node-b", upB.addr) +
		proxyYAML("e2e-node-e", upE.addr) +
		proxyYAML("e2e-node-e2", upE2.addr)
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	stack := newE2EStack(t, wallClock{}, nil)
	e, mgr := stack.env, stack.mgr

	// Point the latency probe at the local target.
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

	// Import the four nodes from one source.
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-node-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-node-refresh-source-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, data)
	}
	op := e.waitOperation(resp.Header.Get("Location"))
	if op["kind"] != "source.refresh" {
		t.Fatalf("source refresh operation kind = %v", op["kind"])
	}

	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	rawNodes, _ := snap["nodes"].([]any)
	if len(rawNodes) != 4 {
		t.Fatalf("snapshot nodes = %d, want 4: %v", len(rawNodes), snap["nodes"])
	}
	keys := map[string]string{}
	for _, raw := range rawNodes {
		n := mustMap(t, raw, "snapshot node")
		keys[mustString(t, n["name"], "node.name")] = mustString(t, n["key"], "node.key")
	}
	keyA, keyB := keys["e2e-node-a"], keys["e2e-node-b"]
	keyE, keyE2 := keys["e2e-node-e"], keys["e2e-node-e2"]
	if keyA == "" || keyB == "" || keyE == "" || keyE2 == "" {
		t.Fatalf("imported node keys = %v, want a/b/e/e2", keys)
	}

	// Tag transit nodes so the node-chain filter only admits A and B; E2 is
	// another exit in the catalog and must never appear in candidates.
	e.patchNode(keyA, map[string]any{"tags": []string{"transit"}})
	e.patchNode(keyB, map[string]any{"tags": []string{"transit"}})
	e.patchNode(keyE2, map[string]any{"tags": []string{"other"}})
	baseEngine := e.waitEngineReady("")
	baseHash := mustString(t, baseEngine["hash"], "engine.hash")

	// Create the node chain with landing E. It is not referenced yet.
	nodeChain := e.doOK(http.MethodPost, "/api/v1/chains", map[string]any{
		"name":             "e2e-node-chain",
		"mode":             "node",
		"landing_node_key": keyE,
		"filter": map[string]any{
			"countries":  []string{},
			"protocols":  []string{},
			"source_ids": []int64{},
			"tags":       []string{"transit"},
		},
		"min_hops":        1,
		"max_hops":        2,
		"candidate_limit": 4,
	}, nil, http.StatusCreated)
	if nodeChain["mode"] != "node" {
		t.Fatalf("node chain mode = %v, want node: %v", nodeChain["mode"], nodeChain)
	}
	if nodeChain["landing_node_key"] != keyE {
		t.Fatalf("node chain landing = %v, want %s", nodeChain["landing_node_key"], keyE)
	}
	if nodeChain["enabled"] != true {
		t.Fatalf("node chain enabled = %v, want true", nodeChain["enabled"])
	}
	if nodeChain["min_hops"] != float64(1) || nodeChain["max_hops"] != float64(2) || nodeChain["candidate_limit"] != float64(4) {
		t.Fatalf("node chain bounds = %v/%v/%v", nodeChain["min_hops"], nodeChain["max_hops"], nodeChain["candidate_limit"])
	}
	nodeChainID := int64(mustNumber(t, nodeChain["id"], "node chain id"))
	if nodeChain["candidates_updated_at"] == nil {
		t.Fatalf("node chain missing candidates_updated_at: %v", nodeChain)
	}

	slotsByPath := map[string]int64{}
	hopsByPath := map[string][]string{}
	pathKeys := map[string]bool{}
	sawDirect := false
	for _, c := range e.listCandidates(nodeChainID) {
		if int64(mustNumber(t, c["chain_id"], "candidate.chain_id")) != nodeChainID {
			t.Fatalf("candidate chain_id = %v, want %d", c["chain_id"], nodeChainID)
		}
		if active, _ := c["active"].(bool); !active {
			t.Fatalf("candidate not active: %v", c)
		}
		slot := int64(mustNumber(t, c["slot"], "candidate.slot"))
		pathKey := mustString(t, c["path_key"], "candidate.path_key")
		if _, dup := slotsByPath[pathKey]; dup {
			t.Fatalf("duplicate candidate path_key %s", pathKey)
		}
		slotsByPath[pathKey] = slot
		pathKeys[pathKey] = true
		hops := mustStringSlice(t, c["hops"], "candidate.hops")
		if len(hops) < 1 || len(hops) > 2 {
			t.Fatalf("candidate hops = %v, want 1..2", hops)
		}
		if hops[len(hops)-1] != keyE {
			t.Fatalf("candidate hops = %v, last hop must be landing %s", hops, keyE)
		}
		seen := map[string]bool{}
		for _, h := range hops {
			if h == keyE2 {
				t.Fatalf("candidate contains unrelated exit E2: %v", hops)
			}
			if h != keyA && h != keyB && h != keyE {
				t.Fatalf("candidate contains unexpected node %q: %v", h, hops)
			}
			if seen[h] {
				t.Fatalf("candidate has duplicate hop %q: %v", h, hops)
			}
			seen[h] = true
		}
		for _, h := range hops[:len(hops)-1] {
			if h == keyE {
				t.Fatalf("candidate prefix contains landing: %v", hops)
			}
		}
		if len(hops) == 1 && hops[0] == keyE {
			sawDirect = true
		}
		hopsByPath[pathKey] = hops
	}
	if len(slotsByPath) != 3 {
		t.Fatalf("node-chain candidates = %d, want 3 (direct + A + B): %v", len(slotsByPath), hopsByPath)
	}
	if !sawDirect {
		t.Fatalf("node-chain candidates missing direct [landing]: %v", hopsByPath)
	}

	// An unreferenced node chain must not enter BuildSpec/EngineHash.
	unrefEngine := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	if unrefEngine["state"] != "ready" || unrefEngine["hash"] != baseHash {
		t.Fatalf("unreferenced node chain changed engine: before=%v after=%v", baseEngine, unrefEngine)
	}

	// Reference the chain through a chain-mode entry; this builds the
	// candidate outbounds and starts the entry listener.
	port := freePort(t)
	entryResp := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":     "e2e-node-entry",
		"port":     port,
		"mode":     "chain",
		"chain_id": nodeChainID,
	}, nil, http.StatusCreated)
	entryID := int64(mustNumber(t, entryResp["id"], "entry.id"))
	chainEngine := e.waitEngineReady(baseHash)
	if chainEngine["hash"] == baseHash {
		t.Fatalf("engine hash did not change after referencing node chain")
	}
	deadline := time.Now().Add(10 * time.Second)
	var entryState map[string]any
	for time.Now().Before(deadline) {
		entryState = e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d", entryID), nil, nil, http.StatusOK)
		ls := mustMap(t, entryState["listener"], "entry.listener")
		if ls["state"] == "running" {
			break
		}
		if ls["state"] == "error" {
			t.Fatalf("entry listener error: %v", ls)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if entryState["listener"].(map[string]any)["state"] != "running" {
		t.Fatalf("entry listener not running: %v", entryState["listener"])
	}

	// Refresh candidates: the active path_key set is unchanged so changed is
	// false, slots stay stable and the engine is not rebuilt.
	refresh := e.refreshChainCandidates(nodeChainID, "e2e-node-candidates-refresh-1")
	if changed, _ := refresh["changed"].(bool); changed {
		t.Fatalf("candidate refresh reported changed for identical candidate set: %v", refresh)
	}
	refreshCands, _ := refresh["candidates"].([]any)
	if len(refreshCands) != 3 {
		t.Fatalf("refresh candidates = %v, want 3", refresh["candidates"])
	}
	for _, raw := range refreshCands {
		c := mustMap(t, raw, "refresh candidate")
		pathKey := mustString(t, c["path_key"], "refresh candidate.path_key")
		if slot := int64(mustNumber(t, c["slot"], "refresh candidate.slot")); slotsByPath[pathKey] != slot {
			t.Fatalf("refresh changed slot for %s: %d -> %d", pathKey, slotsByPath[pathKey], slot)
		}
	}
	if eng := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); eng["hash"] != chainEngine["hash"] {
		t.Fatalf("candidate refresh with unchanged set changed engine: %v -> %v", chainEngine["hash"], eng["hash"])
	}

	chainBefore := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", nodeChainID), nil, nil, http.StatusOK)
	candUpdatedBefore := mustString(t, chainBefore["candidates_updated_at"], "chain.candidates_updated_at")
	healthBefore := map[string]string{}
	for _, key := range []string{keyA, keyB, keyE, keyE2} {
		healthBefore[key] = nodeHealthJSON(t, e, key)
	}
	hitsBefore := targetHits.Load()
	aConnBefore := upA.connects.Load()
	bConnBefore := upB.connects.Load()
	eConnBefore := upE.connects.Load()
	e2ConnBefore := upE2.connects.Load()

	// Probe all node-chain candidates end to end through sing-box.
	probeOp := e.probeChain(nodeChainID, "e2e-node-probe-1")
	result := mustMap(t, probeOp["result"], "probe operation result")
	if int64(mustNumber(t, result["chain_id"], "probe result chain_id")) != nodeChainID {
		t.Fatalf("probe result chain_id = %v, want %d", result["chain_id"], nodeChainID)
	}
	resHealth := mustMap(t, result["health"], "probe result health")
	if resHealth["state"] != "healthy" {
		t.Fatalf("probe result health state = %v, want healthy: %v", resHealth["state"], resHealth)
	}
	if _, exists := result["reused"]; exists {
		t.Fatalf("probe operation result must not expose reused: %v", result)
	}
	resCands, ok := result["candidates"].([]any)
	if !ok || len(resCands) != 3 {
		t.Fatalf("probe result candidates = %v, want 3", result["candidates"])
	}
	probedResultCandidates := 0
	for _, raw := range resCands {
		c := mustMap(t, raw, "probe result candidate")
		hops := mustStringSlice(t, c["hops"], "probe result candidate.hops")
		if len(hops) == 0 || hops[len(hops)-1] != keyE {
			t.Fatalf("probe candidate hops = %v, last hop must be landing %s", hops, keyE)
		}
		for _, h := range hops {
			if h == keyE2 {
				t.Fatalf("probe candidate contains E2: %v", hops)
			}
		}
		health := mustMap(t, c["health"], "probe candidate health")
		if mustNumber(t, health["sample_count"], "probe candidate sample_count") > 0 {
			probedResultCandidates++
			if health["state"] != "healthy" {
				t.Fatalf("probe candidate state = %v, want healthy: %v", health["state"], health)
			}
			if lastErr, _ := health["last_error"].(string); lastErr != "" {
				t.Fatalf("healthy probe candidate has last_error %q", lastErr)
			}
		}
	}
	// Budget 2: exactly two of the three candidates are probed this round.
	if probedResultCandidates != 2 {
		t.Fatalf("probed result candidates = %d, want 2 (budget 2)", probedResultCandidates)
	}

	// Candidate health/slots after probing: budget 2 means exactly two
	// candidates carry samples; the third was skipped by the round budget and
	// keeps its slot/path unchanged.
	postCands := e.listCandidates(nodeChainID)
	if len(postCands) != 3 {
		t.Fatalf("candidates after probe = %d, want 3", len(postCands))
	}
	probedPaths := map[string]bool{}
	probedTransit := map[string]bool{}
	unprobed := 0
	for _, c := range postCands {
		pathKey := mustString(t, c["path_key"], "candidate.path_key")
		if slot := int64(mustNumber(t, c["slot"], "candidate.slot")); slotsByPath[pathKey] != slot {
			t.Fatalf("probe changed slot for %s: %d -> %d", pathKey, slotsByPath[pathKey], slot)
		}
		health := mustMap(t, c["health"], "candidate.health")
		if mustNumber(t, health["sample_count"], "candidate sample_count") <= 0 {
			unprobed++
			continue
		}
		probedPaths[pathKey] = true
		hops := hopsByPath[pathKey]
		for _, h := range hops[:len(hops)-1] {
			probedTransit[h] = true
		}
		if health["state"] != "healthy" {
			t.Fatalf("candidate %s state = %v, want healthy", pathKey, health["state"])
		}
		if lat, ok := health["ewma_ms"].(float64); !ok || lat <= 0 {
			t.Fatalf("candidate %s ewma_ms = %v, want > 0", pathKey, health["ewma_ms"])
		}
	}
	if len(probedPaths) != 2 || unprobed != 1 {
		t.Fatalf("probed candidates = %d, unprobed = %d, want 2/1 (budget 2)", len(probedPaths), unprobed)
	}

	// GET chain hops must be one of the candidate paths and end at E.
	chainAfter := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", nodeChainID), nil, nil, http.StatusOK)
	if chainAfter["mode"] != "node" || chainAfter["landing_node_key"] != keyE {
		t.Fatalf("chain after probe mode/landing = %v/%v", chainAfter["mode"], chainAfter["landing_node_key"])
	}
	selectedHops := mustStringSlice(t, chainAfter["hops"], "node chain hops")
	if len(selectedHops) == 0 || selectedHops[len(selectedHops)-1] != keyE {
		t.Fatalf("node chain hops = %v, want non-empty path ending at landing %s", selectedHops, keyE)
	}
	matched := false
	for _, hops := range hopsByPath {
		if sameStrings(selectedHops, hops) {
			matched = true
			break
		}
	}
	if !matched {
		t.Fatalf("node chain hops = %v not in candidate paths %v", selectedHops, hopsByPath)
	}
	if got := mustString(t, chainAfter["candidates_updated_at"], "chain.candidates_updated_at"); got != candUpdatedBefore {
		t.Fatalf("probe changed candidates_updated_at: %s -> %s", candUpdatedBefore, got)
	}
	if h := mustMap(t, chainAfter["health"], "chain.health"); h["state"] != "healthy" {
		t.Fatalf("chain health state = %v, want healthy", h["state"])
	}

	// Path probing must never write node health.
	for _, key := range []string{keyA, keyB, keyE, keyE2} {
		if got := nodeHealthJSON(t, e, key); got != healthBefore[key] {
			t.Fatalf("node %s health changed by path probe: before=%s after=%s", key, healthBefore[key], got)
		}
	}
	// Candidate health updates must not change EngineHash.
	if eng := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); eng["hash"] != chainEngine["hash"] {
		t.Fatalf("candidate probe changed engine hash: %v -> %v", chainEngine["hash"], eng["hash"])
	}
	// Probes really traversed sing-box: E carried the two probed candidates,
	// only the probed candidates' transit prefix nodes were dialed, and E2
	// carried nothing.
	if after := targetHits.Load(); after < hitsBefore+2 {
		t.Fatalf("latency target hits %d -> %d, want >= +2 candidate probes", hitsBefore, after)
	}
	if upE.connects.Load() < eConnBefore+2 {
		t.Fatalf("landing E connects %d -> %d, want >= +2", eConnBefore, upE.connects.Load())
	}
	if probedTransit[keyA] != (upA.connects.Load() > aConnBefore) {
		t.Fatalf("transit A dialed=%v but probed prefix contains A=%v", upA.connects.Load() > aConnBefore, probedTransit[keyA])
	}
	if probedTransit[keyB] != (upB.connects.Load() > bConnBefore) {
		t.Fatalf("transit B dialed=%v but probed prefix contains B=%v", upB.connects.Load() > bConnBefore, probedTransit[keyB])
	}
	if upE2.connects.Load() != e2ConnBefore {
		t.Fatalf("unrelated exit E2 was dialed during node-chain probing: %d -> %d", e2ConnBefore, upE2.connects.Load())
	}

	// chain.node_switched events must reference landing E and full paths
	// ending at E.
	switches := chainSwitchEvents(t, e, nodeChainID)
	if len(switches) == 0 {
		t.Fatalf("no chain.node_switched event recorded for node chain %d", nodeChainID)
	}
	sawInitial := false
	for _, sw := range switches {
		if sw["landing_node_key"] != keyE {
			t.Fatalf("chain.node_switched landing = %v, want %s", sw["landing_node_key"], keyE)
		}
		if newHops := mustStringSlice(t, sw["new_hops"], "event.new_hops"); len(newHops) > 0 && newHops[len(newHops)-1] != keyE {
			t.Fatalf("chain.node_switched new_hops = %v, want last hop %s", newHops, keyE)
		}
		for _, prefix := range mustStringSlice(t, sw["new_prefix"], "event.new_prefix") {
			if prefix == keyE {
				t.Fatalf("chain.node_switched new_prefix contains landing: %v", sw["new_prefix"])
			}
		}
		if sw["reason"] == "initial" {
			sawInitial = true
		}
	}
	if !sawInitial {
		t.Fatalf("chain.node_switched events missing initial selection: %v", switches)
	}

	// Node health changes (via a node probe) must not move slots or rebuild
	// the engine, and a candidate refresh after the prior change reports no
	// candidate-set change.
	nodeProbeOp := e.probeNode(keyA, "e2e-node-a-probe-1")
	if r := mustMap(t, nodeProbeOp["result"], "node probe result"); mustMap(t, r["health"], "node probe health")["state"] != "healthy" {
		t.Fatalf("node A probe health = %v, want healthy", r["health"])
	}
	engineBeforeRefresh := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	refresh2 := e.refreshChainCandidates(nodeChainID, "e2e-node-candidates-refresh-2")
	if changed, _ := refresh2["changed"].(bool); changed {
		t.Fatalf("candidate refresh after node health change reported changed: %v", refresh2)
	}
	for _, raw := range refresh2["candidates"].([]any) {
		c := mustMap(t, raw, "refresh2 candidate")
		pathKey := mustString(t, c["path_key"], "refresh2 path_key")
		if slot := int64(mustNumber(t, c["slot"], "refresh2 slot")); slotsByPath[pathKey] != slot {
			t.Fatalf("refresh after prior change moved slot for %s: %d -> %d", pathKey, slotsByPath[pathKey], slot)
		}
	}
	if eng := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); eng["hash"] != engineBeforeRefresh["hash"] {
		t.Fatalf("refresh after node health change rebuilt engine: %v -> %v", engineBeforeRefresh["hash"], eng["hash"])
	}

	// Runtime routing through the entry listener must use landing E, never E2.
	proxyAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	beforeHits := targetHits.Load()
	beforeE := upE.connects.Load()
	beforeE2 := upE2.connects.Load()
	body := httpConnectGet(t, proxyAddr, "127.0.0.1", targetPort)
	if !strings.Contains(body, "echo-ok") {
		t.Fatalf("entry HTTP CONNECT did not reach echo target: %q", body)
	}
	if targetHits.Load() <= beforeHits {
		t.Fatalf("entry traffic did not hit target")
	}
	if upE.connects.Load() <= beforeE {
		t.Fatalf("entry traffic did not traverse landing E")
	}
	if upE2.connects.Load() != beforeE2 {
		t.Fatalf("entry traffic dialed E2: %d -> %d", beforeE2, upE2.connects.Load())
	}
	decision, derr := mgr.Decide(entryID, "")
	if derr != nil {
		t.Fatalf("runtime Decide: %v", derr)
	}
	if decision.Node != domain.NodeKey(keyE) {
		t.Fatalf("runtime decision node = %s, want landing %s", decision.Node, keyE)
	}
	if decision.PathKey == "" || decision.Tag == "" {
		t.Fatalf("runtime decision missing path/tag: %+v", decision)
	}
	if !strings.HasPrefix(decision.Tag, fmt.Sprintf("ac:%d:", nodeChainID)) {
		t.Fatalf("runtime decision tag = %q, want node-chain candidate tag", decision.Tag)
	}
	viewAfterTraffic := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", nodeChainID), nil, nil, http.StatusOK)
	trafficHops := mustStringSlice(t, viewAfterTraffic["hops"], "chain hops after traffic")
	if len(trafficHops) == 0 || trafficHops[len(trafficHops)-1] != keyE {
		t.Fatalf("chain hops after traffic = %v, want last hop %s", trafficHops, keyE)
	}

	// Fixed-chain creation regression (auto/fixed probing is covered by
	// TestAutoChainVerticalSlice).
	fixedChain := e.doOK(http.MethodPost, "/api/v1/chains", map[string]any{
		"name": "e2e-node-fixed-regression",
		"mode": "fixed",
		"hops": []string{keyA, keyB},
	}, nil, http.StatusCreated)
	if fixedChain["mode"] != "fixed" {
		t.Fatalf("fixed chain mode = %v", fixedChain["mode"])
	}
	if got := mustStringSlice(t, fixedChain["hops"], "fixed hops"); !sameStrings(got, []string{keyA, keyB}) {
		t.Fatalf("fixed chain hops = %v, want [%s %s]", got, keyA, keyB)
	}
	fixedID := int64(mustNumber(t, fixedChain["id"], "fixed chain id"))
	if cands := e.listCandidates(fixedID); len(cands) != 0 {
		t.Fatalf("fixed chain candidates = %v, want empty", cands)
	}

	// Disable the landing node: the chain must fail closed with
	// target_unavailable, never fall back to E2 or another exit.
	engineBeforeDisable := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	disabled := e.patchNode(keyE, map[string]any{"disabled": true})
	if disabled["disabled"] != true {
		t.Fatalf("landing node not disabled: %v", disabled)
	}
	disabledEngine := e.waitEngineReady(mustString(t, engineBeforeDisable["hash"], "engine hash"))
	if disabledEngine["hash"] == engineBeforeDisable["hash"] {
		t.Fatalf("engine hash did not change after disabling landing node")
	}

	chainDisabled := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", nodeChainID), nil, nil, http.StatusOK)
	if chainDisabled["mode"] != "node" || chainDisabled["landing_node_key"] != keyE {
		t.Fatalf("chain mode/landing changed after disabling landing: %v/%v", chainDisabled["mode"], chainDisabled["landing_node_key"])
	}
	if rawHops, ok := chainDisabled["hops"].([]any); ok && len(rawHops) > 0 {
		t.Fatalf("chain hops = %v, want empty while landing disabled", chainDisabled["hops"])
	}
	disabledCands := e.listCandidates(nodeChainID)
	disabledSamples := map[string]float64{}
	for _, c := range disabledCands {
		pathKey := mustString(t, c["path_key"], "disabled candidate.path_key")
		h := mustMap(t, c["health"], "disabled candidate.health")
		disabledSamples[pathKey] = mustNumber(t, h["sample_count"], "disabled candidate sample_count")
	}

	resp, data = e.do(http.MethodPost, fmt.Sprintf("/api/v1/chains/%d/probe", nodeChainID), nil,
		map[string]string{"Idempotency-Key": "e2e-node-probe-disabled-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("probe chain with disabled landing = %d: %s", resp.StatusCode, data)
	}
	failedOp := e.waitOperationFinal(resp.Header.Get("Location"))
	if failedOp["state"] != "failed" {
		t.Fatalf("probe chain with disabled landing state = %v, want failed: %v", failedOp["state"], failedOp)
	}
	opErr := mustMap(t, failedOp["error"], "probe error")
	if opErr["code"] != app.CodeTargetUnavailable {
		t.Fatalf("probe error code = %v, want %s: %v", opErr["code"], app.CodeTargetUnavailable, opErr)
	}
	if detail, _ := opErr["detail"].(string); !strings.Contains(strings.ToLower(detail), "landing") {
		t.Fatalf("probe error detail = %q, want landing mentioned", detail)
	}
	// The skipped round must not write candidate failure samples.
	for _, c := range e.listCandidates(nodeChainID) {
		pathKey := mustString(t, c["path_key"], "candidate.path_key after failed probe")
		h := mustMap(t, c["health"], "candidate.health after failed probe")
		if got := mustNumber(t, h["sample_count"], "sample_count after failed probe"); got != disabledSamples[pathKey] {
			t.Fatalf("disabled-landing probe changed sample_count for %s: %v -> %v", pathKey, disabledSamples[pathKey], got)
		}
	}

	_, derr = mgr.Decide(entryID, "")
	if derr == nil {
		t.Fatalf("runtime Decide succeeded with disabled landing")
	}
	code, detail := app.CodeOf(derr)
	if code != app.CodeTargetUnavailable {
		t.Fatalf("runtime Decide error code = %q, want %s (detail=%q)", code, app.CodeTargetUnavailable, detail)
	}
	if !strings.Contains(strings.ToLower(detail), "landing") {
		t.Fatalf("runtime Decide error detail = %q, want landing mentioned", detail)
	}

	beforeHits = targetHits.Load()
	beforeE = upE.connects.Load()
	beforeE2 = upE2.connects.Load()
	statusLine, _, cerr := tryHTTPConnectGet(t, proxyAddr, "127.0.0.1", targetPort)
	if cerr != nil {
		t.Fatalf("entry CONNECT attempt with disabled landing: %v", cerr)
	}
	if strings.Contains(statusLine, " 200 ") {
		t.Fatalf("entry CONNECT succeeded with disabled landing: %q", statusLine)
	}
	if !strings.Contains(statusLine, " 502 ") {
		t.Fatalf("entry CONNECT status = %q, want 502 Bad Gateway", statusLine)
	}
	if targetHits.Load() != beforeHits {
		t.Fatalf("traffic reached target with disabled landing: hits %d -> %d", beforeHits, targetHits.Load())
	}
	if upE.connects.Load() != beforeE {
		t.Fatalf("disabled landing E was dialed: connects %d -> %d", beforeE, upE.connects.Load())
	}
	if upE2.connects.Load() != beforeE2 {
		t.Fatalf("traffic fell back to E2 with disabled landing: connects %d -> %d", beforeE2, upE2.connects.Load())
	}
}

// TestNodeTierScheduling exercises node quality tiers and tier-filtered node
// chain probing over the real store/source/probe/runtime/httpapi adapters with
// a controllable clock:
//
//   - new nodes start at T2,
//   - a high-purity healthy node promotes to T1 after two high rounds and the
//     dwell,
//   - a single timeout does not demote T1, two low rounds demote to T2, the
//     down threshold demotes to T3, and a T3 recovery only returns to T2,
//   - node.tier_changed events record every transition with metrics,
//   - ProbeNodeChainsForTier probes only enabled referenced node chains whose
//     landing tier matches, and T3 chains are skipped,
//   - the scheduler binds the tier prober and triggers tier-filtered work.
func TestNodeTierScheduling(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/generate_204":
			w.WriteHeader(http.StatusNoContent)
		case "/ip":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ip":"203.0.113.20","country":"JP","city":"Tokyo","org":"Example Residential ISP","asn":"AS64500","proxy":false,"hosting":false,"mobile":false,"lat":35.6,"lon":139.7}`))
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer target.Close()

	upH := newInstrumentedSOCKSServer(t)
	upM := newInstrumentedSOCKSServer(t)
	upB := newInstrumentedSOCKSServer(t)
	fixture := "proxies:\n" +
		proxyYAML("e2e-tier-h", upH.addr) +
		proxyYAML("e2e-tier-m", upM.addr) +
		proxyYAML("e2e-tier-b", upB.addr)
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	clock := newManualClock(time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC))
	var counting *countingProber
	stack := newE2EStack(t, clock, func(base *probe.Prober) app.Prober {
		counting = newCountingProber(base)
		return counting
	})
	e := stack.env

	settings := e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	settingsRev := mustString(t, settings["revision"], "settings.revision")
	e.doOK(http.MethodPatch, "/api/v1/settings", map[string]any{
		"probe_latency_url": target.URL + "/generate_204",
		"probe_ip_url":      target.URL + "/ip",
		"probe_timeout_ms":  3000,
	}, map[string]string{"If-Match": `"` + settingsRev + `"`}, http.StatusOK)

	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-tier-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-tier-source-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, data)
	}
	if op := e.waitOperation(resp.Header.Get("Location")); op["kind"] != "source.refresh" {
		t.Fatalf("source refresh kind = %v", op["kind"])
	}

	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	rawNodes, _ := snap["nodes"].([]any)
	if len(rawNodes) != 3 {
		t.Fatalf("snapshot nodes = %d, want 3", len(rawNodes))
	}
	keys := map[string]string{}
	for _, raw := range rawNodes {
		n := mustMap(t, raw, "snapshot node")
		keys[mustString(t, n["name"], "node.name")] = mustString(t, n["key"], "node.key")
	}
	keyH, keyM, keyB := keys["e2e-tier-h"], keys["e2e-tier-m"], keys["e2e-tier-b"]
	if keyH == "" || keyM == "" || keyB == "" {
		t.Fatalf("imported tier node keys = %v", keys)
	}
	baseEngine := e.waitEngineReady("")
	_ = baseEngine

	// M: one successful high-purity probe -> new node is T2 (initial).
	e.probeNode(keyM, "e2e-tier-m-probe-1")
	if tier, score, reason, ok := nodeTierState(t, e, keyM); !ok || tier != 2 || reason != "initial" || score < 80 {
		t.Fatalf("M after first probe = tier %d score %.2f reason %q ok=%v, want T2 initial high score", tier, score, reason, ok)
	}
	if events := nodeTierEvents(t, e, keyM); len(events) != 0 {
		t.Fatalf("initial T2 emitted tier events: %v", events)
	}

	// H: first high round -> T2 initial; second before dwell -> still T2;
	// third after dwell -> T1 quality_high.
	e.probeNode(keyH, "e2e-tier-h-probe-1")
	if tier, _, reason, ok := nodeTierState(t, e, keyH); !ok || tier != 2 || reason != "initial" {
		t.Fatalf("H first probe = tier %d reason %q ok=%v, want T2 initial", tier, reason, ok)
	}
	clock.Advance(30 * time.Second)
	e.probeNode(keyH, "e2e-tier-h-probe-2")
	if tier, _, _, _ := nodeTierState(t, e, keyH); tier != 2 {
		t.Fatalf("H promoted before dwell: tier %d", tier)
	}
	clock.Advance(2 * time.Minute)
	e.probeNode(keyH, "e2e-tier-h-probe-3")
	if tier, score, reason, _ := nodeTierState(t, e, keyH); tier != 1 || reason != "quality_high" || score < 80 {
		t.Fatalf("H after dwell = tier %d score %.2f reason %q, want T1 quality_high", tier, score, reason)
	}
	hEvents := nodeTierEvents(t, e, keyH)
	if len(hEvents) != 1 || hEvents[0]["old_tier"] != float64(2) || hEvents[0]["new_tier"] != float64(1) || hEvents[0]["reason"] != "quality_high" {
		t.Fatalf("H promotion events = %v, want one 2->1 quality_high", hEvents)
	}
	if _, ok := hEvents[0]["quality_score"].(float64); !ok {
		t.Fatalf("H promotion event missing quality_score: %v", hEvents[0])
	}
	if metrics, ok := hEvents[0]["metrics"].(map[string]any); !ok || metrics["health_state"] != "healthy" {
		t.Fatalf("H promotion event missing healthy metrics snapshot: %v", hEvents[0])
	}

	// B: three failing probes -> down and T3.
	upB.fail.Store(true)
	e.probeNode(keyB, "e2e-tier-b-probe-1")
	if tier, _, reason, _ := nodeTierState(t, e, keyB); tier != 2 || reason != "initial" {
		t.Fatalf("B first failed probe = tier %d reason %q, want T2 initial", tier, reason)
	}
	e.probeNode(keyB, "e2e-tier-b-probe-2")
	if tier, _, _, _ := nodeTierState(t, e, keyB); tier != 2 {
		t.Fatalf("B second failed probe tier = %d, want T2", tier)
	}
	e.probeNode(keyB, "e2e-tier-b-probe-3")
	if tier, _, reason, _ := nodeTierState(t, e, keyB); tier != 3 || reason != "health_down" {
		t.Fatalf("B third failed probe = tier %d reason %q, want T3 health_down", tier, reason)
	}
	if state := nodeHealthState(t, e, keyB); state != "down" {
		t.Fatalf("B health state = %q, want down", state)
	}
	bEvents := nodeTierEvents(t, e, keyB)
	if len(bEvents) != 1 || bEvents[0]["old_tier"] != float64(2) || bEvents[0]["new_tier"] != float64(3) || bEvents[0]["reason"] != "health_down" {
		t.Fatalf("B tier events = %v, want one 2->3 health_down", bEvents)
	}

	// Create one node chain per landing node (H=T1, M=T2, B=T3) and reference
	// each through a disabled chain-mode entry so outbounds are built without
	// starting listeners.
	createChain := func(name, landing string) int64 {
		ch := e.doOK(http.MethodPost, "/api/v1/chains", map[string]any{
			"name":             name,
			"mode":             "node",
			"landing_node_key": landing,
			"filter": map[string]any{
				"countries":  []string{},
				"protocols":  []string{},
				"source_ids": []int64{},
				"tags":       []string{},
			},
			"min_hops":        1,
			"max_hops":        2,
			"candidate_limit": 2,
		}, nil, http.StatusCreated)
		return int64(mustNumber(t, ch["id"], "tier chain id"))
	}
	chainH := createChain("tier-chain-h", keyH)
	chainM := createChain("tier-chain-m", keyM)
	chainB := createChain("tier-chain-b", keyB)
	engineBeforeEntries := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	for _, cid := range []int64{chainH, chainM, chainB} {
		e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
			"name":     fmt.Sprintf("tier-entry-%d", cid),
			"port":     freePort(t),
			"mode":     "chain",
			"chain_id": cid,
			"enabled":  false,
		}, nil, http.StatusCreated)
	}
	// Referencing the node chains builds their candidate outbounds.
	deadline := time.Now().Add(15 * time.Second)
	engineNow := map[string]any{}
	for time.Now().Before(deadline) {
		engineNow = e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
		if engineNow["state"] == "ready" && engineNow["hash"] != engineBeforeEntries["hash"] {
			break
		}
		if engineNow["state"] == "failed" {
			t.Fatalf("engine build failed after tier chains: %v", engineNow)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if engineNow["state"] != "ready" || engineNow["hash"] == engineBeforeEntries["hash"] {
		t.Fatalf("engine did not rebuild with tier chain candidates: before=%v after=%v", engineBeforeEntries, engineNow)
	}
	for _, cid := range []int64{chainH, chainM, chainB} {
		cands := e.listCandidates(cid)
		if len(cands) == 0 {
			t.Fatalf("chain %d has no candidates", cid)
		}
	}
	candidateSamples := func(chainID int64) float64 {
		total := 0.0
		for _, c := range e.listCandidates(chainID) {
			h := mustMap(t, c["health"], "candidate.health")
			total += mustNumber(t, h["sample_count"], "candidate sample_count")
		}
		return total
	}

	// Tier-filtered probing through the app service. T1/T2 jobs tick every 10s
	// and a chain is due only on its deterministic slot after its semantic
	// period; advance the manual clock to the matching slot before each round.
	ctx := context.Background()
	t1Interval, t1Tick := domain.NodeChainTierInterval(domain.NodeTierT1), domain.NodeChainTierTick(domain.NodeTierT1)
	t2Interval, t2Tick := domain.NodeChainTierInterval(domain.NodeTierT2), domain.NodeChainTierTick(domain.NodeTierT2)
	counting.reset()
	e2eAdvanceToNodeChainDue(clock, chainH, t1Interval, t1Tick, time.Time{})
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT1); err != nil {
		t.Fatalf("ProbeNodeChainsForTier(T1): %v", err)
	}
	tH := clock.Now()
	if counting.chainCalls(chainH) == 0 {
		t.Fatalf("T1 job did not probe T1 landing chain H")
	}
	if counting.chainCalls(chainM) != 0 || counting.chainCalls(chainB) != 0 {
		t.Fatalf("T1 job probed non-T1 chains: M=%d B=%d", counting.chainCalls(chainM), counting.chainCalls(chainB))
	}
	if candidateSamples(chainH) <= 0 {
		t.Fatalf("T1 chain H candidate health not updated")
	}
	if candidateSamples(chainM) != 0 || candidateSamples(chainB) != 0 {
		t.Fatalf("T1 job wrote samples for M/B: M=%v B=%v", candidateSamples(chainM), candidateSamples(chainB))
	}

	counting.reset()
	e2eAdvanceToNodeChainDue(clock, chainM, t2Interval, t2Tick, time.Time{})
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("ProbeNodeChainsForTier(T2): %v", err)
	}
	if counting.chainCalls(chainM) == 0 {
		t.Fatalf("T2 job did not probe T2 landing chain M")
	}
	if counting.chainCalls(chainH) != 0 || counting.chainCalls(chainB) != 0 {
		t.Fatalf("T2 job probed non-T2 chains: H=%d B=%d", counting.chainCalls(chainH), counting.chainCalls(chainB))
	}
	if candidateSamples(chainM) <= 0 {
		t.Fatalf("T2 chain M candidate health not updated")
	}

	counting.reset()
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT3); err != nil {
		t.Fatalf("ProbeNodeChainsForTier(T3): %v", err)
	}
	if counting.chainCalls(chainH) != 0 || counting.chainCalls(chainM) != 0 || counting.chainCalls(chainB) != 0 {
		t.Fatalf("T3 job probed chains: H=%d M=%d B=%d", counting.chainCalls(chainH), counting.chainCalls(chainM), counting.chainCalls(chainB))
	}
	if candidateSamples(chainB) != 0 {
		t.Fatalf("T3 chain B received candidate samples: %v", candidateSamples(chainB))
	}

	// Scheduler binds the tier prober and triggers tier-filtered work without
	// waiting for the 60s/300s/900s semantic periods. T1/T2 job ticks are 10s
	// (the semantic periods stay 60s/300s) and T3 ticks at 900s.
	if got := scheduler.DefaultNodeChainTierInterval(domain.NodeTierT1); got != 60*time.Second {
		t.Fatalf("T1 interval = %v, want 60s", got)
	}
	if got := scheduler.DefaultNodeChainTierInterval(domain.NodeTierT2); got != 300*time.Second {
		t.Fatalf("T2 interval = %v, want 300s", got)
	}
	if got := scheduler.DefaultNodeChainTierInterval(domain.NodeTierT3); got != 900*time.Second {
		t.Fatalf("T3 interval = %v, want 900s", got)
	}
	if got := scheduler.DefaultNodeChainTierTick(domain.NodeTierT1); got != 10*time.Second {
		t.Fatalf("T1 tick = %v, want 10s", got)
	}
	if got := scheduler.DefaultNodeChainTierTick(domain.NodeTierT2); got != 10*time.Second {
		t.Fatalf("T2 tick = %v, want 10s", got)
	}
	if got := scheduler.DefaultNodeChainTierTick(domain.NodeTierT3); got != 900*time.Second {
		t.Fatalf("T3 tick = %v, want 900s", got)
	}
	sch, err := scheduler.New(scheduler.Options{Store: stack.store, Clock: clock})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	sch.BindNodeChainTierProber(stack.app.Probes)
	if err := sch.Start(ctx); err != nil {
		t.Fatalf("scheduler.Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = sch.Stop(stopCtx)
	}()
	counting.reset()
	e2eAdvanceToNodeChainDue(clock, chainH, t1Interval, t1Tick, tH)
	if !sch.Trigger("node_chain_tier1", 0) {
		t.Fatalf("scheduler trigger node_chain_tier1 rejected")
	}
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && counting.chainCalls(chainH) == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if counting.chainCalls(chainH) == 0 {
		t.Fatalf("scheduler tier1 trigger did not probe chain H")
	}
	if counting.chainCalls(chainM) != 0 || counting.chainCalls(chainB) != 0 {
		t.Fatalf("scheduler tier1 trigger probed M/B: M=%d B=%d", counting.chainCalls(chainM), counting.chainCalls(chainB))
	}

	// H: a single timeout must not demote T1; two low rounds demote to T2;
	// reaching the down threshold moves T2 -> T3; a T3 recovery only returns
	// to T2 (never straight back to T1).
	upH.fail.Store(true)
	hEventCount := len(nodeTierEvents(t, e, keyH))
	e.probeNode(keyH, "e2e-tier-h-fail-1")
	if tier, _, _, _ := nodeTierState(t, e, keyH); tier != 1 {
		t.Fatalf("single timeout demoted T1: tier %d", tier)
	}
	if state := nodeHealthState(t, e, keyH); state != "degraded" {
		t.Fatalf("H after single timeout health = %q, want degraded", state)
	}
	if got := len(nodeTierEvents(t, e, keyH)); got != hEventCount {
		t.Fatalf("single timeout emitted tier event: %d -> %d", hEventCount, got)
	}
	e.probeNode(keyH, "e2e-tier-h-fail-2")
	if tier, _, reason, _ := nodeTierState(t, e, keyH); tier != 2 || reason != "quality_low" {
		t.Fatalf("H after two low rounds = tier %d reason %q, want T2 quality_low", tier, reason)
	}
	e.probeNode(keyH, "e2e-tier-h-fail-3")
	if tier, _, reason, _ := nodeTierState(t, e, keyH); tier != 3 || reason != "health_down" {
		t.Fatalf("H after down threshold = tier %d reason %q, want T3 health_down", tier, reason)
	}
	if state := nodeHealthState(t, e, keyH); state != "down" {
		t.Fatalf("H health after three failures = %q, want down", state)
	}
	upH.fail.Store(false)
	e.probeNode(keyH, "e2e-tier-h-recover-1")
	if tier, score, reason, _ := nodeTierState(t, e, keyH); tier != 2 || reason != "recovered" || score < 80 {
		t.Fatalf("H after recovery = tier %d score %.2f reason %q, want T2 recovered with high score", tier, score, reason)
	}
	// Event sequence for H: 2->1 quality_high, 1->2 quality_low, 2->3
	// health_down, 3->2 recovered.
	hEvents = nodeTierEvents(t, e, keyH)
	wantTransitions := [][3]any{
		{float64(2), float64(1), "quality_high"},
		{float64(1), float64(2), "quality_low"},
		{float64(2), float64(3), "health_down"},
		{float64(3), float64(2), "recovered"},
	}
	if len(hEvents) != len(wantTransitions) {
		t.Fatalf("H tier events = %d, want %d: %v", len(hEvents), len(wantTransitions), hEvents)
	}
	for i, want := range wantTransitions {
		if hEvents[i]["old_tier"] != want[0] || hEvents[i]["new_tier"] != want[1] || hEvents[i]["reason"] != want[2] {
			t.Fatalf("H event[%d] = %v, want %v", i, hEvents[i], want)
		}
	}

	// After recovery H is T2 again, so the T2 tier job probes H and M on
	// their own deterministic slots while still skipping the T3 chain. Walk
	// the 10s ticks until both T2 slots have been visited.
	counting.reset()
	for i := 0; i < 60 && (counting.chainCalls(chainH) == 0 || counting.chainCalls(chainM) == 0); i++ {
		clock.Advance(t2Tick)
		if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
			t.Fatalf("ProbeNodeChainsForTier(T2) after recovery: %v", err)
		}
	}
	if counting.chainCalls(chainH) == 0 || counting.chainCalls(chainM) == 0 {
		t.Fatalf("T2 job after H recovery did not probe H and M: H=%d M=%d", counting.chainCalls(chainH), counting.chainCalls(chainM))
	}
	if counting.chainCalls(chainB) != 0 {
		t.Fatalf("T2 job after H recovery probed T3 chain B")
	}
}

// blockingCountingProber wraps a real prober, counts candidate probes per
// chain tag prefix, and can deterministically block candidate probes of one
// chain until released.
type blockingCountingProber struct {
	inner     app.Prober
	mu        sync.Mutex
	chainTags map[string]int
	gateChain int64
	gateStart chan struct{}
	gateRel   chan struct{}
	gateOnce  *sync.Once
}

func newBlockingCountingProber(inner app.Prober) *blockingCountingProber {
	return &blockingCountingProber{inner: inner, chainTags: map[string]int{}}
}

func (p *blockingCountingProber) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	p.mu.Lock()
	if target.Kind == app.ProbeTargetChainCandidate {
		p.chainTags[target.Tag]++
	}
	var start chan struct{}
	var rel chan struct{}
	var once *sync.Once
	if target.Kind == app.ProbeTargetChainCandidate && p.gateChain != 0 && target.ChainID == p.gateChain {
		start, rel, once = p.gateStart, p.gateRel, p.gateOnce
	}
	p.mu.Unlock()
	if once != nil {
		once.Do(func() { close(start) })
		<-rel
	}
	return p.inner.Probe(ctx, target, opts)
}

func (p *blockingCountingProber) chainCalls(chainID int64) int {
	prefix := fmt.Sprintf("ac:%d:", chainID)
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for tag, n := range p.chainTags {
		if strings.HasPrefix(tag, prefix) {
			total += n
		}
	}
	return total
}

func (p *blockingCountingProber) reset() {
	p.mu.Lock()
	p.chainTags = map[string]int{}
	p.mu.Unlock()
}

func (p *blockingCountingProber) startGate(chainID int64) (started <-chan struct{}, release func()) {
	p.mu.Lock()
	start := make(chan struct{})
	rel := make(chan struct{})
	p.gateChain = chainID
	p.gateStart = start
	p.gateRel = rel
	p.gateOnce = &sync.Once{}
	p.mu.Unlock()
	return start, func() {
		close(rel)
		p.mu.Lock()
		p.gateChain = 0
		p.mu.Unlock()
	}
}

// TestNodeChainTierDueSelectiveAndEvents exercises v2 tier due buckets,
// selective candidate budget, degraded/down landing handling, EngineHash and
// event invariants, and deterministic manual/tier overlap.
func TestNodeChainTierDueSelectiveAndEvents(t *testing.T) {
	var targetHits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		switch r.URL.Path {
		case "/generate_204":
			w.WriteHeader(http.StatusNoContent)
		case "/ip":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ip":"198.51.100.9","country":"US","city":"Test City","org":"Example Residential ISP","asn":"AS64500","proxy":false,"hosting":false,"mobile":false}`))
		default:
			_, _ = w.Write([]byte("ok"))
		}
	}))
	defer target.Close()

	upL1 := newInstrumentedSOCKSServer(t)
	upL2 := newInstrumentedSOCKSServer(t)
	upT1 := newInstrumentedSOCKSServer(t)
	upT2 := newInstrumentedSOCKSServer(t)
	upT3 := newInstrumentedSOCKSServer(t)
	fixture := "proxies:\n" +
		proxyYAML("e2e-sel-l1", upL1.addr) +
		proxyYAML("e2e-sel-l2", upL2.addr) +
		proxyYAML("e2e-sel-t1", upT1.addr) +
		proxyYAML("e2e-sel-t2", upT2.addr) +
		proxyYAML("e2e-sel-t3", upT3.addr)
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	clock := newManualClock(time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC))
	var counting *blockingCountingProber
	stack := newE2EStack(t, clock, func(base *probe.Prober) app.Prober {
		counting = newBlockingCountingProber(base)
		return counting
	})
	e := stack.env

	settings := e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	settingsRev := mustString(t, settings["revision"], "settings.revision")
	e.doOK(http.MethodPatch, "/api/v1/settings", map[string]any{
		"probe_latency_url": target.URL + "/generate_204",
		"probe_ip_url":      target.URL + "/ip",
		"probe_timeout_ms":  3000,
	}, map[string]string{"If-Match": `"` + settingsRev + `"`}, http.StatusOK)

	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-sel-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-sel-source-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, data)
	}
	if op := e.waitOperation(resp.Header.Get("Location")); op["kind"] != "source.refresh" {
		t.Fatalf("source refresh kind = %v", op["kind"])
	}
	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	keys := map[string]string{}
	for _, raw := range snap["nodes"].([]any) {
		n := mustMap(t, raw, "snapshot node")
		keys[mustString(t, n["name"], "node.name")] = mustString(t, n["key"], "node.key")
	}
	keyL1, keyL2 := keys["e2e-sel-l1"], keys["e2e-sel-l2"]
	keyT1, keyT2, keyT3 := keys["e2e-sel-t1"], keys["e2e-sel-t2"], keys["e2e-sel-t3"]
	if keyL1 == "" || keyL2 == "" || keyT1 == "" || keyT2 == "" || keyT3 == "" {
		t.Fatalf("imported node keys = %v", keys)
	}
	for _, key := range []string{keyT1, keyT2, keyT3} {
		e.patchNode(key, map[string]any{"tags": []string{"transit"}})
	}
	baseEngine := e.waitEngineReady("")

	createChain := func(name, landing string) int64 {
		ch := e.doOK(http.MethodPost, "/api/v1/chains", map[string]any{
			"name":             name,
			"mode":             "node",
			"landing_node_key": landing,
			"filter": map[string]any{
				"countries":  []string{},
				"protocols":  []string{},
				"source_ids": []int64{},
				"tags":       []string{"transit"},
			},
			"min_hops":        1,
			"max_hops":        2,
			"candidate_limit": 4,
		}, nil, http.StatusCreated)
		return int64(mustNumber(t, ch["id"], "chain id"))
	}
	t2Interval, t2Tick := domain.NodeChainTierInterval(domain.NodeTierT2), domain.NodeChainTierTick(domain.NodeTierT2)
	chainA := createChain("sel-chain-a", keyL1)
	var chainB int64
	for i := 0; i < 40; i++ {
		id := createChain(fmt.Sprintf("sel-chain-b-%d", i), keyL2)
		if domain.NodeChainProbeSlot(id, t2Interval, t2Tick) != domain.NodeChainProbeSlot(chainA, t2Interval, t2Tick) {
			chainB = id
			break
		}
	}
	if chainB == 0 {
		t.Fatal("could not create a second chain with a different T2 slot")
	}
	candsA := e.listCandidates(chainA)
	candsB := e.listCandidates(chainB)
	if len(candsA) != 4 || len(candsB) != 4 {
		t.Fatalf("candidates = %d/%d, want 4/4 (candidate_limit 4)", len(candsA), len(candsB))
	}
	pathsA := map[string]int64{}
	for _, c := range candsA {
		pathsA[mustString(t, c["path_key"], "path_key")] = int64(mustNumber(t, c["slot"], "slot"))
	}
	for _, cid := range []int64{chainA, chainB} {
		e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
			"name":     fmt.Sprintf("sel-entry-%d", cid),
			"port":     freePort(t),
			"mode":     "chain",
			"chain_id": cid,
			"enabled":  false,
		}, nil, http.StatusCreated)
	}
	deadline := time.Now().Add(15 * time.Second)
	engineNow := map[string]any{}
	for time.Now().Before(deadline) {
		engineNow = e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
		if engineNow["state"] == "ready" && engineNow["hash"] != baseEngine["hash"] {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if engineNow["state"] != "ready" {
		t.Fatalf("engine not ready: %v", engineNow)
	}
	engineHash := mustString(t, engineNow["hash"], "engine.hash")

	ctx := context.Background()
	// Due round for chain A only: budget 2 probes out of 4 candidates.
	counting.reset()
	e2eAdvanceToNodeChainDue(clock, chainA, t2Interval, t2Tick, time.Time{})
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier round 1: %v", err)
	}
	if got := counting.chainCalls(chainA); got != 2 {
		t.Fatalf("chain A tier calls = %d, want 2 (budget 2 of 4 candidates)", got)
	}
	if got := counting.chainCalls(chainB); got != 0 {
		t.Fatalf("chain B probed at chain A's slot: %d", got)
	}
	// The first probe round evaluates selection immediately and emits the
	// initial chain.node_switched event (not delayed to a later round).
	eventsA := len(chainSwitchEvents(t, e, chainA))
	if eventsA == 0 {
		t.Fatal("chain A initial switch event was not emitted with the probe round")
	}
	for _, sw := range chainSwitchEvents(t, e, chainA) {
		if hops := mustStringSlice(t, sw["new_hops"], "new_hops"); len(hops) > 0 && hops[len(hops)-1] != keyL1 {
			t.Fatalf("chain A switch event new_hops = %v, want landing %s", hops, keyL1)
		}
	}
	tA := clock.Now()
	// Same clock tick again: not due -> no new dials.
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier not-due round: %v", err)
	}
	if got := counting.chainCalls(chainA); got != 2 {
		t.Fatalf("not-due round dialed chain A: %d", got)
	}
	// Advance past the semantic interval to chain A's next slot: probes again.
	e2eAdvanceToNodeChainDue(clock, chainA, t2Interval, t2Tick, tA)
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier round 2: %v", err)
	}
	if got := counting.chainCalls(chainA); got != 4 {
		t.Fatalf("chain A second due round calls = %d, want 4", got)
	}
	if got := counting.chainCalls(chainB); got != 0 {
		t.Fatalf("chain B probed at chain A's second slot: %d", got)
	}
	tA = clock.Now()
	// Chain B's slot probes only chain B.
	e2eAdvanceToNodeChainDue(clock, chainB, t2Interval, t2Tick, time.Time{})
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier round chain B: %v", err)
	}
	if got := counting.chainCalls(chainB); got != 2 {
		t.Fatalf("chain B due round calls = %d, want 2", got)
	}
	eventsB := len(chainSwitchEvents(t, e, chainB))
	if eventsB == 0 {
		t.Fatal("chain B initial switch event was not emitted with the probe round")
	}
	tB := clock.Now()
	if got := counting.chainCalls(chainA); got != 4 {
		t.Fatalf("chain A probed at chain B's slot: %d", got)
	}
	// Candidate health updates never rebuild the engine or change slots/paths.
	if eng := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); mustString(t, eng["hash"], "engine.hash") != engineHash {
		t.Fatalf("candidate probes changed engine hash: %v -> %v", engineHash, eng["hash"])
	}
	for _, c := range e.listCandidates(chainA) {
		pathKey := mustString(t, c["path_key"], "path_key")
		if slot := int64(mustNumber(t, c["slot"], "slot")); pathsA[pathKey] != slot {
			t.Fatalf("candidate slots changed: %s %d -> %d", pathKey, pathsA[pathKey], slot)
		}
	}
	if got := len(chainSwitchEvents(t, e, chainA)); got != eventsA {
		t.Fatalf("chain A switch events after probe rounds = %d, want %d (no duplicate/delayed switch)", got, eventsA)
	}
	if got := len(chainSwitchEvents(t, e, chainB)); got != eventsB {
		t.Fatalf("chain B switch events after probe rounds = %d, want %d", got, eventsB)
	}
	for _, sw := range chainSwitchEvents(t, e, chainB) {
		if hops := mustStringSlice(t, sw["new_hops"], "new_hops"); len(hops) > 0 && hops[len(hops)-1] != keyL2 {
			t.Fatalf("chain B switch event new_hops = %v, want landing %s", hops, keyL2)
		}
	}

	// Degraded landing is still probed.
	upL1.fail.Store(true)
	e.probeNode(keyL1, "e2e-sel-l1-fail-1")
	if state := nodeHealthState(t, e, keyL1); state != "degraded" {
		t.Fatalf("landing L1 state after one failure = %q, want degraded", state)
	}
	before := counting.chainCalls(chainA)
	e2eAdvanceToNodeChainDue(clock, chainA, t2Interval, t2Tick, tA)
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier round degraded landing: %v", err)
	}
	if got := counting.chainCalls(chainA); got != before+2 {
		t.Fatalf("degraded landing chain A calls = %d, want %d (+2 budget)", got, before+2)
	}
	// Down landing skips the whole round without candidate writes.
	e.probeNode(keyL1, "e2e-sel-l1-fail-2")
	e.probeNode(keyL1, "e2e-sel-l1-fail-3")
	if state := nodeHealthState(t, e, keyL1); state != "down" {
		t.Fatalf("landing L1 state after three failures = %q, want down", state)
	}
	before = counting.chainCalls(chainA)
	samplesBefore := map[string]float64{}
	for _, c := range e.listCandidates(chainA) {
		samplesBefore[mustString(t, c["path_key"], "path_key")] = mustNumber(t, mustMap(t, c["health"], "health")["sample_count"], "sample_count")
	}
	clock.Advance(t2Interval + t2Tick)
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier round down landing: %v", err)
	}
	if got := counting.chainCalls(chainA); got != before {
		t.Fatalf("down landing chain A calls = %d, want unchanged %d", got, before)
	}
	for _, c := range e.listCandidates(chainA) {
		pathKey := mustString(t, c["path_key"], "path_key")
		if got := mustNumber(t, mustMap(t, c["health"], "health")["sample_count"], "sample_count"); got != samplesBefore[pathKey] {
			t.Fatalf("down landing changed candidate %s sample_count: %v -> %v", pathKey, samplesBefore[pathKey], got)
		}
	}

	// Deterministic manual/tier overlap: the tier round must skip the
	// in-flight chain without waiting or dialing; only the manual leader's
	// budget is dialed.
	e2eAdvanceToNodeChainDue(clock, chainB, t2Interval, t2Tick, tB)
	started, release := counting.startGate(chainB)
	manualDone := make(chan error, 1)
	go func() {
		_, err := stack.app.Probes.ProbeChain(ctx, chainB)
		manualDone <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("manual leader did not reach the prober")
	}
	callsWhileBlocked := counting.chainCalls(chainB)
	tierDone := make(chan error, 1)
	go func() { tierDone <- stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2) }()
	select {
	case err := <-tierDone:
		if err != nil {
			t.Fatalf("overlap tier round: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("tier round waited on the in-flight manual probe")
	}
	if got := counting.chainCalls(chainB); got != callsWhileBlocked {
		t.Fatalf("overlap tier round dialed while manual in flight: %d -> %d", callsWhileBlocked, got)
	}
	release()
	select {
	case err := <-manualDone:
		if err != nil {
			t.Fatalf("manual overlap probe: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("manual overlap probe did not finish")
	}
	// The manual leader's budget is 2; the skipped tier round added none.
	if got := counting.chainCalls(chainB); got != callsWhileBlocked+1 {
		t.Fatalf("overlap total chain B calls = %d, want %d (leader budget only)", got, callsWhileBlocked+1)
	}
	if eng := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); mustString(t, eng["hash"], "engine.hash") != engineHash {
		t.Fatalf("overlap probe changed engine hash: %v -> %v", engineHash, eng["hash"])
	}
	if got := len(chainSwitchEvents(t, e, chainB)); got != eventsB {
		t.Fatalf("chain B switch events after overlap = %d, want %d", got, eventsB)
	}
}
