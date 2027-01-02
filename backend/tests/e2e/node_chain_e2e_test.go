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
	"slices"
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

// countingProber wraps a real prober and counts node-access path probe calls
// per landing plus the exact probed path tags, so tests can assert which
// landings a tier job touched and which path tags it dialed. Every path probe
// (direct n:<L> and transit p:<R>/<L>) carries the landing in target.NodeKey
// and the content tag in target.Tag.
type countingProber struct {
	inner       app.Prober
	mu          sync.Mutex
	landingTags map[domain.NodeKey]int
	tagsByLand  map[domain.NodeKey][]string
}

func newCountingProber(inner app.Prober) *countingProber {
	return &countingProber{inner: inner, landingTags: map[domain.NodeKey]int{}, tagsByLand: map[domain.NodeKey][]string{}}
}

func (p *countingProber) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	if target.Kind == app.ProbeTargetNodeAccessPath {
		p.mu.Lock()
		p.landingTags[target.NodeKey]++
		p.tagsByLand[target.NodeKey] = append(p.tagsByLand[target.NodeKey], target.Tag)
		p.mu.Unlock()
	}
	return p.inner.Probe(ctx, target, opts)
}

func (p *countingProber) landingCalls(landing string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.landingTags[domain.NodeKey(landing)]
}

// tagsFor returns the path tags probed for one landing, in probe order.
func (p *countingProber) tagsFor(landing string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.tagsByLand[domain.NodeKey(landing)]...)
}

func (p *countingProber) reset() {
	p.mu.Lock()
	p.landingTags = map[domain.NodeKey]int{}
	p.tagsByLand = map[domain.NodeKey][]string{}
	p.mu.Unlock()
}

type e2eStack struct {
	env      *env
	app      *app.App
	mgr      *runtime.Manager
	store    *store.Store
	relayNow func() time.Time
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
	return &e2eStack{env: e, app: a, mgr: mgr, store: st, relayNow: clock.Now}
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

// listAccessCandidates reads one landing's candidates directly from
// GET /nodes/{landing}/access and validates the candidate tag contract.
func (e *env) listAccessCandidates(landing string) []map[string]any {
	e.t.Helper()
	view := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/nodes/%s/access", landing), nil, nil, http.StatusOK)
	rawItems, _ := view["candidates"].([]any)
	out := make([]map[string]any, 0, len(rawItems))
	for _, raw := range rawItems {
		c := mustMap(e.t, raw, "candidate")
		for _, forbidden := range []string{"path_key", "chain_id", "slot"} {
			if _, has := c[forbidden]; has {
				e.t.Fatalf("candidate must not expose %q: %v", forbidden, c)
			}
		}
		tag := mustString(e.t, c["tag"], "candidate.tag")
		if !strings.HasPrefix(tag, "n:") && !strings.HasPrefix(tag, "p:") {
			e.t.Fatalf("candidate tag %q is not a content tag (n:/p:)", tag)
		}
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

func chainSwitchEvents(t *testing.T, e *env, landing string) []map[string]any {
	t.Helper()
	out := make([]map[string]any, 0)
	for _, data := range eventDataList(t, e, "node.access_path_switched") {
		for _, key := range []string{"old_slot", "new_slot", "chain_id", "managed", "path_key", "old_path_key", "new_path_key"} {
			if _, has := data[key]; has {
				t.Fatalf("node.access_path_switched event must not carry %q: %v", key, data)
			}
		}
		landingKey, ok := data["landing_node_key"].(string)
		if !ok || landingKey == "" {
			t.Fatalf("node.access_path_switched event missing non-empty string landing_node_key: %v", data)
		}
		if landingKey == landing {
			out = append(out, data)
		}
	}
	return out
}

// nodeAccessAssertSwitchEvent validates one node.access_path_switched payload
// against the landing it names: the event must name the landing, its new_hops
// must end at that landing, and new_tag must be the literal content tag of
// new_hops (n:<L> or p:<R>/<L>).
func nodeAccessAssertSwitchEvent(t *testing.T, sw map[string]any, landing string) {
	t.Helper()
	if sw["landing_node_key"] != landing {
		t.Fatalf("switch event landing_node_key = %v, want %s", sw["landing_node_key"], landing)
	}
	hops := nodeAccessStrings(t, sw["new_hops"], "event.new_hops")
	newTag, ok := sw["new_tag"].(string)
	if !ok {
		t.Fatalf("switch event new_tag must be a string: %v", sw)
	}
	if len(hops) == 0 {
		if newTag != "" {
			t.Fatalf("switch event with empty new_hops must have empty new_tag: %v", sw)
		}
		return
	}
	if hops[len(hops)-1] != landing {
		t.Fatalf("landing %s switch event new_hops = %v, want last hop %s", landing, hops, landing)
	}
	keys := make([]domain.NodeKey, len(hops))
	for i, h := range hops {
		keys[i] = domain.NodeKey(h)
	}
	want := domain.PathTerminalTag(keys)
	if newTag != want || (!strings.HasPrefix(newTag, "p:") && !strings.HasPrefix(newTag, "n:")) {
		t.Fatalf("landing %s switch event new_tag = %q, want content tag %q from new_hops %v", landing, newTag, want, hops)
	}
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

// nodeHealthState derives the documented health state at now from the raw
// simplified health snapshot (no stored state field): a disabled_until window
// still open is down, a positive fail_streak is degraded, and latency/checked
// evidence without failures is healthy.
func nodeHealthState(t *testing.T, e *env, key string, now time.Time) string {
	t.Helper()
	node := e.doOK(http.MethodGet, "/api/v1/nodes/"+key, nil, nil, http.StatusOK)
	h := mustMap(t, node["health"], "node.health")
	for _, field := range []string{"state", "stale", "source", "success_streak", "cooldown_until"} {
		if _, has := h[field]; has {
			t.Fatalf("node health exposes retired field %q: %v", field, h)
		}
	}
	if raw, ok := h["disabled_until"].(string); ok && raw != "" {
		if until, err := time.Parse(time.RFC3339Nano, raw); err == nil && until.After(now) {
			return "down"
		}
	}
	if fs, ok := h["fail_streak"].(float64); ok && fs > 0 {
		return "degraded"
	}
	if h["latency_ms"] != nil || h["checked_at"] != nil {
		return "healthy"
	}
	return "unknown"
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

// TestNodeTierScheduling exercises node quality tiers and manual published-path
// measurement over the real store/source/probe/runtime/httpapi adapters with a
// controllable clock:
//
//   - new nodes start at T2,
//   - a high-purity healthy node promotes to T1 after two high rounds and the
//     dwell,
//   - a single timeout does not demote T1, two low rounds demote to T2, the
//     down threshold demotes to T3, and a T3 recovery only returns to T2,
//   - node.tier_changed events record every transition with metrics,
//   - retired node_access_tier1/node_access_tier2 scheduler jobs are absent,
//   - manual measure only re-probes the target landing's published paths.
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

	// B: the second consecutive failure opens the landing's disabled_until
	// window (first ladder step) -> down and T3 health_down. A first failure is
	// only degraded (fail_streak=1, no disabled window) and keeps T2.
	upB.fail.Store(true)
	e.probeNode(keyB, "e2e-tier-b-probe-1")
	if tier, _, reason, _ := nodeTierState(t, e, keyB); tier != 2 || reason != "initial" {
		t.Fatalf("B first failed probe = tier %d reason %q, want T2 initial", tier, reason)
	}
	if state := nodeHealthState(t, e, keyB, clock.Now()); state != "degraded" {
		t.Fatalf("B after one failure health state = %q, want degraded", state)
	}
	e.probeNode(keyB, "e2e-tier-b-probe-2")
	if tier, _, reason, _ := nodeTierState(t, e, keyB); tier != 3 || reason != "health_down" {
		t.Fatalf("B second failed probe = tier %d reason %q, want T3 health_down", tier, reason)
	}
	if state := nodeHealthState(t, e, keyB, clock.Now()); state != "down" {
		t.Fatalf("B health state after two failures = %q, want down", state)
	}
	bEvents := nodeTierEvents(t, e, keyB)
	if len(bEvents) != 1 || bEvents[0]["old_tier"] != float64(2) || bEvents[0]["new_tier"] != float64(3) || bEvents[0]["reason"] != "health_down" {
		t.Fatalf("B tier events = %v, want one 2->3 health_down", bEvents)
	}

	// The paths the engine builds and the tier prober schedules belong to the
	// node-access landings NodeAccessService maintains (one row per eligible
	// landing). Nothing else builds or probes node-access paths.
	if _, err := stack.app.NodeAccess.Reconcile(context.Background()); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	managedChains := nodeAccessListLandings(t, e)
	if len(managedChains) != 3 {
		t.Fatalf("managed landings = %d, want 3 (H/M/B landings): %v", len(managedChains), managedChains)
	}
	storedLandings, err := stack.store.ListNodeAccessLandings(context.Background())
	if err != nil {
		t.Fatalf("ListNodeAccessLandings: %v", err)
	}
	requireStored := func(landing string) {
		if c := nodeAccessLandingByKey(t, managedChains, landing); c == nil {
			t.Fatalf("landing %s missing from snapshot node_access_landings", landing)
		}
		for _, sc := range storedLandings {
			if string(sc.LandingNodeKey) == landing {
				return
			}
		}
		t.Fatalf("stored node access landing %s missing", landing)
	}
	requireStored(keyH)
	requireStored(keyM)
	requireStored(keyB)
	e.waitEngineReady("")
	for _, landing := range []string{keyH, keyM, keyB} {
		cands := e.listAccessCandidates(landing)
		if len(cands) == 0 {
			t.Fatalf("managed landing %s has no candidates", landing)
		}
	}
	candidateSamples := func(landing string) float64 {
		total := 0.0
		for _, c := range e.listAccessCandidates(landing) {
			if _, has := c["health"]; has {
				t.Fatalf("candidate must not expose the removed aggregate health: %v", c)
			}
			if c["latency_ms"] != nil && c["checked_at"] != nil {
				total++
			}
		}
		return total
	}

	// Periodic node-access tier jobs were removed by scan-only mode: neither
	// node_access_tier1 nor node_access_tier2 exists on the scheduler, while
	// manual measurement of one landing's published paths still works and
	// leaves other landings untouched.
	ctx := context.Background()
	sch, err := scheduler.New(scheduler.Options{Store: stack.store, Clock: clock})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	if err := sch.Start(ctx); err != nil {
		t.Fatalf("scheduler.Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = sch.Stop(stopCtx)
	}()
	if sch.Trigger("node_access_tier1", 0) || sch.Trigger("node_access_tier2", 0) {
		t.Fatal("retired tier1/tier2 scheduler jobs must not be registered")
	}
	counting.reset()
	mResp, mBody := e.do(http.MethodPost, "/api/v1/nodes/"+keyH+"/access/measure", nil,
		map[string]string{"Idempotency-Key": "e2e-tier-manual-h"})
	if mResp.StatusCode != http.StatusAccepted {
		t.Fatalf("manual measure H: status=%d body=%s", mResp.StatusCode, mBody)
	}
	if op := e.waitOperation(mResp.Header.Get("Location")); op["state"] != "succeeded" {
		t.Fatalf("manual measure H operation = %v", op)
	}
	if counting.landingCalls(keyH) == 0 {
		t.Fatal("manual measure did not probe landing H published paths")
	}
	if counting.landingCalls(keyM) != 0 || counting.landingCalls(keyB) != 0 {
		t.Fatalf("manual measure probed non-target landings: M=%d B=%d", counting.landingCalls(keyM), counting.landingCalls(keyB))
	}
	if candidateSamples(keyH) <= 0 {
		t.Fatal("manual measure H did not write path health samples")
	}

	// H: a single timeout must not demote T1 (degraded, FailStreak=1, no
	// disabled window); the second consecutive failure opens the disabled_until
	// window and moves T1 -> T3 health_down; a T3 recovery only returns to T2
	// (never straight back to T1).
	upH.fail.Store(true)
	hEventCount := len(nodeTierEvents(t, e, keyH))
	e.probeNode(keyH, "e2e-tier-h-fail-1")
	if tier, _, _, _ := nodeTierState(t, e, keyH); tier != 1 {
		t.Fatalf("single timeout demoted T1: tier %d", tier)
	}
	if state := nodeHealthState(t, e, keyH, clock.Now()); state != "degraded" {
		t.Fatalf("H after single timeout health = %q, want degraded", state)
	}
	if got := len(nodeTierEvents(t, e, keyH)); got != hEventCount {
		t.Fatalf("single timeout emitted tier event: %d -> %d", hEventCount, got)
	}
	e.probeNode(keyH, "e2e-tier-h-fail-2")
	if tier, _, reason, _ := nodeTierState(t, e, keyH); tier != 3 || reason != "health_down" {
		t.Fatalf("H after second consecutive failure = tier %d reason %q, want T3 health_down", tier, reason)
	}
	if state := nodeHealthState(t, e, keyH, clock.Now()); state != "down" {
		t.Fatalf("H health after two failures = %q, want down", state)
	}
	upH.fail.Store(false)
	e.probeNode(keyH, "e2e-tier-h-recover-1")
	if tier, score, reason, _ := nodeTierState(t, e, keyH); tier != 2 || reason != "recovered" || score < 80 {
		t.Fatalf("H after recovery = tier %d score %.2f reason %q, want T2 recovered with high score", tier, score, reason)
	}
	// Event sequence for H: 2->1 quality_high, 1->3 health_down, 3->2 recovered.
	hEvents = nodeTierEvents(t, e, keyH)
	wantTransitions := [][3]any{
		{float64(2), float64(1), "quality_high"},
		{float64(1), float64(3), "health_down"},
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

	// Manual measure on M re-probes M's published paths only.
	counting.reset()
	mRespM, mBodyM := e.do(http.MethodPost, "/api/v1/nodes/"+keyM+"/access/measure", nil,
		map[string]string{"Idempotency-Key": "e2e-tier-manual-m"})
	if mRespM.StatusCode != http.StatusAccepted {
		t.Fatalf("manual measure M: status=%d body=%s", mRespM.StatusCode, mBodyM)
	}
	if op := e.waitOperation(mRespM.Header.Get("Location")); op["state"] != "succeeded" {
		t.Fatalf("manual measure M operation = %v", op)
	}
	if counting.landingCalls(keyM) == 0 || counting.landingCalls(keyH) != 0 {
		t.Fatalf("manual measure M selectivity wrong: M=%d H=%d", counting.landingCalls(keyM), counting.landingCalls(keyH))
	}
}

// TestNodeAccessPublishedPathsAndManualMeasure verifies published path content
// tags, retired setting rejection, and manual re-measure semantics: re-probing
// published paths refreshes samples without expiring them by age and without
// changing paths_updated_at or the engine outbound spec.
func TestNodeAccessPublishedPathsAndManualMeasure(t *testing.T) {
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
	var counting *countingProber
	stack := newNodeAccessStack(t, clock, func(base *probe.Prober) app.Prober {
		counting = newCountingProber(base)
		return counting
	})
	e := stack.env

	settings := e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	settingsRev := mustString(t, settings["revision"], "settings.revision")
	updatedSettings := e.doOK(http.MethodPatch, "/api/v1/settings", map[string]any{
		"probe_latency_url": target.URL + "/generate_204",
		"probe_ip_url":      target.URL + "/ip",
		"probe_timeout_ms":  3000,
	}, map[string]string{"If-Match": `"` + settingsRev + `"`}, http.StatusOK)
	updatedRev := mustString(t, updatedSettings["revision"], "settings.revision")
	for _, key := range []string{"probe_interval_s", "relay_landing_min_latency_ms"} {
		val := any(3600)
		if key == "relay_landing_min_latency_ms" {
			val = 0 // out of range (1..60000)
		}
		resp, body := e.do(http.MethodPatch, "/api/v1/settings", map[string]any{key: val},
			map[string]string{"If-Match": `"` + updatedRev + `"`})
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("PATCH invalid %s: status=%d body=%s, want 400", key, resp.StatusCode, body)
		}
	}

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
	keyL1 := keys["e2e-sel-l1"]
	landingB := keys["e2e-sel-l2"]
	if keyL1 == "" || landingB == "" {
		t.Fatalf("imported node keys = %v", keys)
	}
	for _, name := range []string{"e2e-sel-t1", "e2e-sel-t2", "e2e-sel-t3"} {
		e.patchNode(keys[name], map[string]any{"tags": []string{"transit"}})
	}
	e.waitEngineReady("")
	ctx := context.Background()
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	if got := len(nodeAccessListLandings(t, e)); got != 5 {
		t.Fatalf("managed landings = %d, want 5", got)
	}
	for _, name := range []string{"e2e-sel-l1", "e2e-sel-l2", "e2e-sel-t1", "e2e-sel-t2", "e2e-sel-t3"} {
		e.probeNode(keys[name], "e2e-sel-seed-"+name)
	}
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	stop := startE2ERelayScans(t, ctx, stack)
	waitE2ERelayScan(t, ctx, stack, keyL1, landingB)
	stop()

	viewBefore := e.doOK(http.MethodGet, "/api/v1/nodes/"+keyL1+"/access", nil, nil, http.StatusOK)
	candsBefore := viewBefore["candidates"].([]any)
	if len(candsBefore) < 1 {
		t.Fatalf("no candidates after scan for L1: %v", viewBefore)
	}
	tagSetBefore := map[string]bool{}
	for _, raw := range candsBefore {
		c := mustMap(t, raw, "candidate")
		tag := mustString(t, c["tag"], "candidate.tag")
		tagSetBefore[tag] = true
		if _, exists := c["chain_id"]; exists {
			t.Fatalf("candidate has obsolete chain_id: %v", c)
		}
	}
	engineHash := mustString(t, e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)["hash"], "engine.hash")
	stampBefore := viewBefore["paths_updated_at"]
	eventsBefore := len(chainSwitchEvents(t, e, keyL1))

	clock.Advance(10 * time.Minute)
	counting.reset()
	mResp, mBody := e.do(http.MethodPost, "/api/v1/nodes/"+keyL1+"/access/measure", nil,
		map[string]string{"Idempotency-Key": "e2e-sel-manual-l1"})
	if mResp.StatusCode != http.StatusAccepted {
		t.Fatalf("manual measure: status=%d body=%s", mResp.StatusCode, mBody)
	}
	op := e.waitOperation(mResp.Header.Get("Location"))
	if op["state"] != "succeeded" {
		t.Fatalf("manual measure operation = %v", op)
	}
	gotTags := map[string]bool{}
	for _, tag := range counting.tagsFor(keyL1) {
		gotTags[tag] = true
	}
	if !slices.Equal(sortedKeys(tagSetBefore), sortedKeys(gotTags)) {
		t.Fatalf("manual measure tags = %v, want all published %v", sortedKeys(gotTags), sortedKeys(tagSetBefore))
	}
	if counting.landingCalls(landingB) != 0 {
		t.Fatalf("manual measure touched unrelated landing B: %d calls", counting.landingCalls(landingB))
	}

	viewAfter := e.doOK(http.MethodGet, "/api/v1/nodes/"+keyL1+"/access", nil, nil, http.StatusOK)
	if viewAfter["paths_updated_at"] != stampBefore {
		t.Fatalf("manual measure changed paths_updated_at: %v -> %v", stampBefore, viewAfter["paths_updated_at"])
	}
	if viewAfter["stale"] != false {
		t.Fatalf("access view marked stale after refresh / by age: %v", viewAfter)
	}
	tagSetAfter := map[string]bool{}
	for _, raw := range viewAfter["candidates"].([]any) {
		c := mustMap(t, raw, "candidate")
		tagSetAfter[mustString(t, c["tag"], "candidate.tag")] = true
		if _, has := c["health"]; has {
			t.Fatalf("candidate must not expose the removed aggregate health: %v", c)
		}
		if c["latency_ms"] == nil || c["checked_at"] == nil {
			t.Fatalf("candidate %v missing its refreshed path sample: %v", c["tag"], c)
		}
	}
	if !slices.Equal(sortedKeys(tagSetBefore), sortedKeys(tagSetAfter)) {
		t.Fatalf("manual measure changed published tag set: %v -> %v", sortedKeys(tagSetBefore), sortedKeys(tagSetAfter))
	}
	if eng := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); mustString(t, eng["hash"], "engine.hash") != engineHash {
		t.Fatalf("manual measure changed engine hash: %v -> %v", engineHash, eng["hash"])
	}
	if got := len(chainSwitchEvents(t, e, keyL1)); got != eventsBefore {
		t.Fatalf("manual measure emitted unexpected path switch: %d -> %d", eventsBefore, got)
	}
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
