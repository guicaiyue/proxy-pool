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

// e2eTickTierRoundsUntilProbed drives the manual clock one T2 tick at a time
// and runs one tier round on every tick — the scheduler job loop's real shape.
// It stops on the first tick that probed chainID and returns the per-chain
// probe calls made on that tick (chainID first, then watch). Running every tick
// matters because a tick that never ran leaves a chain due: the next tick
// catches it up instead of waiting another interval.
func e2eTickTierRoundsUntilProbed(t *testing.T, clock *manualClock, stack *e2eStack, counting *blockingCountingProber, chainID int64, watch ...int64) map[int64]int {
	t.Helper()
	ctx := context.Background()
	interval := domain.NodeChainTierInterval(domain.NodeTierT2)
	tick := domain.NodeChainTierTick(domain.NodeTierT2)
	ids := append([]int64{chainID}, watch...)
	// A chain with no schedule anchor yet (first probe after a restart or a
	// baseline health seed) is due on its slot only once a full interval has
	// elapsed, which can be the second slot within two intervals.
	for i := 0; i < 2*int(interval/tick)+4; i++ {
		clock.Advance(tick)
		before := make(map[int64]int, len(ids))
		for _, id := range ids {
			before[id] = counting.chainCalls(id)
		}
		if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
			t.Fatalf("tier round tick %d: %v", i, err)
		}
		delta := make(map[int64]int, len(ids))
		for _, id := range ids {
			delta[id] = counting.chainCalls(id) - before[id]
		}
		if delta[chainID] > 0 {
			return delta
		}
	}
	t.Fatalf("chain %d was not probed within one interval", chainID)
	return nil
}

// e2eAdvanceTicksToSlot advances the manual clock one T2 tick at a time and
// runs one tier round on every tick that is not chainID's own slot, then stops
// on chainID's slot tick without running a round there. The caller can start a
// manual probe on that tick and hand the tier round a chain that is due.
func e2eAdvanceTicksToSlot(t *testing.T, clock *manualClock, stack *e2eStack, chainID int64) {
	t.Helper()
	ctx := context.Background()
	interval := domain.NodeChainTierInterval(domain.NodeTierT2)
	tick := domain.NodeChainTierTick(domain.NodeTierT2)
	for i := 0; i < 2*int(interval/tick)+4; i++ {
		clock.Advance(tick)
		if domain.NodeChainProbeSlotMatches(chainID, interval, tick, clock.Now()) {
			return
		}
		if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
			t.Fatalf("tier round tick %d: %v", i, err)
		}
	}
	t.Fatalf("no due slot found for chain %d", chainID)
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
		Dialers: &probe.RuntimeDialers{Nodes: mgr, Tags: mgr},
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

// listCandidates reads the managed chain's candidates from the node access
// view for its landing node. The removed /chains/{id}/candidates API is gone;
// node access is the remaining read surface, so chain_id is added back for
// assertions that identify the owning chain.
func (e *env) listCandidates(chainID int64) []map[string]any {
	e.t.Helper()
	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	rawChains, _ := snap["chains"].([]any)
	landing := ""
	for _, raw := range rawChains {
		c := mustMap(e.t, raw, "snapshot chain")
		if int64(mustNumber(e.t, c["id"], "chain.id")) == chainID {
			landing, _ = c["landing_node_key"].(string)
			break
		}
	}
	if landing == "" {
		e.t.Fatalf("chain %d not found in snapshot chains", chainID)
	}
	view := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/nodes/%s/access", landing), nil, nil, http.StatusOK)
	rawItems, _ := view["candidates"].([]any)
	out := make([]map[string]any, 0, len(rawItems))
	for _, raw := range rawItems {
		c := mustMap(e.t, raw, "candidate")
		c["chain_id"] = float64(chainID)
		out = append(out, c)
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
//     landing tier matches; managed T3 landings keep the T2 cadence and the T3
//     job itself is skipped,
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

	// The chains the engine builds and the tier prober schedules are the managed
	// node-access chains NodeAccessService maintains (one per eligible landing).
	// Explicit chains have no reference source in the new model, so they are
	// neither built nor probed.
	engineBeforeDiscovery := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	beforeChains := len(nodeAccessListChains(t, e, true))
	if _, err := stack.app.NodeAccess.Reconcile(context.Background()); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	managedChains := nodeAccessListChains(t, e, true)
	if len(managedChains) != 3 {
		t.Fatalf("managed chains = %d, want 3 (H/M/B landings): %v", len(managedChains), managedChains)
	}
	chainIDFor := func(landing string) int64 {
		c := nodeAccessChainByLanding(t, managedChains, landing)
		if c["managed"] != true {
			t.Fatalf("chain for landing %s is not managed: %v", landing, c)
		}
		return int64(mustNumber(t, c["id"], "managed chain id"))
	}
	chainH, chainM, chainB := chainIDFor(keyH), chainIDFor(keyM), chainIDFor(keyB)
	engineNow := e.waitEngineReady("")
	if len(managedChains) > beforeChains && engineNow["hash"] == engineBeforeDiscovery["hash"] {
		t.Fatalf("engine did not rebuild with managed node-access chains: before=%v after=%v", engineBeforeDiscovery, engineNow)
	}
	for _, cid := range []int64{chainH, chainM, chainB} {
		cands := e.listCandidates(cid)
		if len(cands) == 0 {
			t.Fatalf("managed chain %d has no candidates", cid)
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
	if counting.chainCalls(chainH) != 0 {
		t.Fatalf("T2 job probed T1 chain H: %d", counting.chainCalls(chainH))
	}
	// Managed T3 landings run at the T2 cadence, so the T2 job probes B too.
	if counting.chainCalls(chainB) == 0 {
		t.Fatalf("T2 job did not probe the managed T3 landing chain B")
	}
	if candidateSamples(chainM) <= 0 || candidateSamples(chainB) <= 0 {
		t.Fatalf("T2 job candidate health not updated: M=%v B=%v", candidateSamples(chainM), candidateSamples(chainB))
	}

	counting.reset()
	bSamplesBeforeT3 := candidateSamples(chainB)
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT3); err != nil {
		t.Fatalf("ProbeNodeChainsForTier(T3): %v", err)
	}
	if counting.chainCalls(chainH) != 0 || counting.chainCalls(chainM) != 0 || counting.chainCalls(chainB) != 0 {
		t.Fatalf("T3 job probed chains: H=%d M=%d B=%d", counting.chainCalls(chainH), counting.chainCalls(chainM), counting.chainCalls(chainB))
	}
	if got := candidateSamples(chainB); got != bSamplesBeforeT3 {
		t.Fatalf("T3 job changed chain B samples: %v -> %v", bSamplesBeforeT3, got)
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
	deadline := time.Now().Add(10 * time.Second)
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
	for i := 0; i < 90 && (counting.chainCalls(chainH) == 0 || counting.chainCalls(chainM) == 0 || counting.chainCalls(chainB) == 0); i++ {
		clock.Advance(t2Tick)
		if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
			t.Fatalf("ProbeNodeChainsForTier(T2) after recovery: %v", err)
		}
	}
	if counting.chainCalls(chainH) == 0 || counting.chainCalls(chainM) == 0 {
		t.Fatalf("T2 job after H recovery did not probe H and M: H=%d M=%d", counting.chainCalls(chainH), counting.chainCalls(chainM))
	}
	// B is a managed chain for a T3 landing, so it keeps the T2 cadence.
	if counting.chainCalls(chainB) == 0 {
		t.Fatalf("T2 job after H recovery did not probe managed T3 chain B")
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
	e.waitEngineReady("")

	t2Interval, t2Tick := domain.NodeChainTierInterval(domain.NodeTierT2), domain.NodeChainTierTick(domain.NodeTierT2)
	// The chains the engine builds and the tier prober schedules are the managed
	// node-access chains NodeAccessService maintains (one per eligible landing).
	// Explicit chains have no reference source in the new model, so they are
	// neither built nor probed.
	ctx := context.Background()
	engineBeforeDiscovery := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	beforeChains := len(nodeAccessListChains(t, e, true))
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	managedChains := nodeAccessListChains(t, e, true)
	if len(managedChains) != 5 {
		t.Fatalf("managed chains = %d, want 5 (all eligible landings): %v", len(managedChains), managedChains)
	}
	byLanding := map[string]int64{}
	for _, c := range managedChains {
		if c["managed"] != true {
			t.Fatalf("chain in managed list is not managed: %v", c)
		}
		byLanding[mustString(t, c["landing_node_key"], "chain.landing_node_key")] = int64(mustNumber(t, c["id"], "managed chain id"))
	}
	chainA := byLanding[keyL1]
	if chainA == 0 {
		t.Fatalf("no managed chain for landing %s: %v", keyL1, managedChains)
	}
	chainB, landingB := int64(0), ""
	for _, key := range []string{keyL2, keyT1, keyT2, keyT3} {
		id := byLanding[key]
		if id != 0 && domain.NodeChainProbeSlot(id, t2Interval, t2Tick) != domain.NodeChainProbeSlot(chainA, t2Interval, t2Tick) {
			chainB, landingB = id, key
			break
		}
	}
	if chainB == 0 {
		t.Fatalf("no managed chain with a different T2 slot than chain A: %v", byLanding)
	}
	// A managed chain is force-due on its first probe (CheckedAt nil), which
	// would bypass the deterministic slot assertions below. Give every managed
	// chain a baseline check time so due-ness is driven by the slot only.
	baseline := clock.Now()
	for _, id := range byLanding {
		if err := stack.store.SetChainHealth(ctx, id, domain.Health{State: domain.HealthUnknown, CheckedAt: &baseline}); err != nil {
			t.Fatalf("set managed chain %d baseline health: %v", id, err)
		}
	}
	candsA := e.listCandidates(chainA)
	candsB := e.listCandidates(chainB)
	if len(candsA) != 4 || len(candsB) != 4 {
		t.Fatalf("candidates = %d/%d, want 4/4 (managed candidate_limit 4)", len(candsA), len(candsB))
	}
	pathsA := map[string]int64{}
	for _, c := range candsA {
		pathsA[mustString(t, c["path_key"], "path_key")] = int64(mustNumber(t, c["slot"], "slot"))
	}
	engineNow := e.waitEngineReady("")
	if len(managedChains) > beforeChains && engineNow["hash"] == engineBeforeDiscovery["hash"] {
		t.Fatalf("engine did not rebuild with managed node-access chains: before=%v after=%v", engineBeforeDiscovery, engineNow)
	}
	engineHash := mustString(t, engineNow["hash"], "engine.hash")

	// Due round for chain A only: budget 2 probes out of 4 candidates. Drive
	// every tick with a round, as the scheduler job loop does, so no slot tick
	// is skipped and no chain is left due from an unrun tick.
	counting.reset()
	delta := e2eTickTierRoundsUntilProbed(t, clock, stack, counting, chainA, chainB)
	if delta[chainA] != 2 {
		t.Fatalf("chain A tier calls = %d, want 2 (budget 2 of 4 candidates)", delta[chainA])
	}
	if delta[chainB] != 0 {
		t.Fatalf("chain B probed at chain A's slot: %d", delta[chainB])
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
	// Same clock tick again: not due -> no new dials.
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier not-due round: %v", err)
	}
	if got := counting.chainCalls(chainA); got != 2 {
		t.Fatalf("not-due round dialed chain A: %d", got)
	}
	// Advance past the semantic interval to chain A's next slot: probes again.
	delta = e2eTickTierRoundsUntilProbed(t, clock, stack, counting, chainA, chainB)
	if delta[chainA] != 2 || counting.chainCalls(chainA) != 4 {
		t.Fatalf("chain A second due round calls = %d (total %d), want 2/4", delta[chainA], counting.chainCalls(chainA))
	}
	if delta[chainB] != 0 {
		t.Fatalf("chain B probed at chain A's second slot: %d", delta[chainB])
	}
	// Chain B's slot probes only chain B.
	delta = e2eTickTierRoundsUntilProbed(t, clock, stack, counting, chainB, chainA)
	if delta[chainB] != 2 {
		t.Fatalf("chain B due round calls = %d, want 2", delta[chainB])
	}
	if delta[chainA] != 0 {
		t.Fatalf("chain A probed at chain B's slot: %d", delta[chainA])
	}
	eventsB := len(chainSwitchEvents(t, e, chainB))
	if eventsB == 0 {
		t.Fatal("chain B initial switch event was not emitted with the probe round")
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
		if hops := mustStringSlice(t, sw["new_hops"], "new_hops"); len(hops) > 0 && hops[len(hops)-1] != landingB {
			t.Fatalf("chain B switch event new_hops = %v, want landing %s", hops, landingB)
		}
	}

	// Degraded landing is still probed.
	upL1.fail.Store(true)
	e.probeNode(keyL1, "e2e-sel-l1-fail-1")
	if state := nodeHealthState(t, e, keyL1); state != "degraded" {
		t.Fatalf("landing L1 state after one failure = %q, want degraded", state)
	}
	before := counting.chainCalls(chainA)
	delta = e2eTickTierRoundsUntilProbed(t, clock, stack, counting, chainA, chainB)
	if delta[chainA] != 2 || counting.chainCalls(chainA) != before+2 {
		t.Fatalf("degraded landing chain A calls = %d (total %d), want +2 budget from %d", delta[chainA], counting.chainCalls(chainA), before)
	}
	// A managed chain keeps exploring transit when the landing's direct probe
	// goes down. A non-due tick dials nothing and writes no candidate health;
	// the chain's next slot still probes and records the failed samples.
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
	clock.Advance(t2Tick)
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier non-due round on down landing: %v", err)
	}
	if got := counting.chainCalls(chainA); got != before {
		t.Fatalf("non-due tick dialed down-landing chain A: %d, want unchanged %d", got, before)
	}
	delta = e2eTickTierRoundsUntilProbed(t, clock, stack, counting, chainA, chainB)
	if delta[chainA] != 2 {
		t.Fatalf("down landing chain A calls = %d, want 2 (managed chain keeps exploring transit)", delta[chainA])
	}
	samplesChanged := false
	for _, c := range e.listCandidates(chainA) {
		pathKey := mustString(t, c["path_key"], "path_key")
		if got := mustNumber(t, mustMap(t, c["health"], "health")["sample_count"], "sample_count"); got != samplesBefore[pathKey] {
			samplesChanged = true
		}
	}
	if !samplesChanged {
		t.Fatal("down landing probe wrote no candidate samples")
	}

	// Deterministic manual/tier overlap: the tier round must skip the
	// in-flight chain without waiting or dialing; only the manual leader's
	// budget is dialed. Advance to chain B's slot tick without running a round
	// there, so the overlap starts with chain B due.
	e2eAdvanceTicksToSlot(t, clock, stack, chainB)
	started, release := counting.startGate(chainB)
	manualDone := make(chan error, 1)
	go func() {
		_, err := stack.app.Probes.ProbeNodeChain(ctx, chainB)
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
