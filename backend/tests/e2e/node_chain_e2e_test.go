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

// e2eAdvanceToNodeAccessDue advances the manual clock in tick steps until the
// landing's deterministic slot matches and at least interval has elapsed since
// the given last probe start (zero time means never probed).
func e2eAdvanceToNodeAccessDue(clock *manualClock, landing string, interval, tick time.Duration, since time.Time) {
	slots := int(interval / tick)
	if slots < 1 {
		slots = 1
	}
	for i := 0; i < 2*slots+4; i++ {
		clock.Advance(tick)
		now := clock.Now()
		if !now.Before(since.Add(interval)) && domain.NodeAccessProbeSlotMatches(domain.NodeKey(landing), interval, tick, now) {
			return
		}
	}
	panic("e2e: no due node-access slot found")
}

// e2eTickTierRoundsUntilProbed drives the manual clock one T2 tick at a time
// and runs one tier round on every tick — the scheduler job loop's real shape.
// It stops on the first tick that probed the landing and returns the per-landing
// probe calls made on that tick (the landing first, then watch). Running every
// tick matters because a tick that never ran leaves a landing due: the next
// tick catches it up instead of waiting another interval.
func e2eTickTierRoundsUntilProbed(t *testing.T, clock *manualClock, stack *e2eStack, counting *blockingCountingProber, landing string, watch ...string) map[string]int {
	t.Helper()
	ctx := context.Background()
	interval := domain.NodeAccessTierInterval(domain.NodeTierT2)
	tick := domain.NodeAccessTierTick(domain.NodeTierT2)
	keys := append([]string{landing}, watch...)
	// A landing with no schedule anchor yet (first probe after a restart or a
	// baseline health seed) is due on its slot only once a full interval has
	// elapsed, which can be the second slot within two intervals.
	for i := 0; i < 2*int(interval/tick)+4; i++ {
		clock.Advance(tick)
		before := make(map[string]int, len(keys))
		for _, key := range keys {
			before[key] = counting.landingCalls(key)
		}
		if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
			t.Fatalf("tier round tick %d: %v", i, err)
		}
		delta := make(map[string]int, len(keys))
		for _, key := range keys {
			delta[key] = counting.landingCalls(key) - before[key]
		}
		if delta[landing] > 0 {
			return delta
		}
	}
	t.Fatalf("landing %s was not probed within one interval", landing)
	return nil
}

// e2eAdvanceTicksToSlot advances the manual clock one T2 tick at a time and
// runs one tier round on every tick that is not the landing's own slot, then
// stops on the landing's slot tick without running a round there. The caller
// can start a manual probe on that tick and hand the tier round a landing that
// is due.
func e2eAdvanceTicksToSlot(t *testing.T, clock *manualClock, stack *e2eStack, landing string) {
	t.Helper()
	ctx := context.Background()
	interval := domain.NodeAccessTierInterval(domain.NodeTierT2)
	tick := domain.NodeAccessTierTick(domain.NodeTierT2)
	for i := 0; i < 2*int(interval/tick)+4; i++ {
		clock.Advance(tick)
		if domain.NodeAccessProbeSlotMatches(domain.NodeKey(landing), interval, tick, clock.Now()) {
			return
		}
		if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
			t.Fatalf("tier round tick %d: %v", i, err)
		}
	}
	t.Fatalf("no due slot found for landing %s", landing)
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

	// The paths the engine builds and the tier prober schedules belong to the
	// node-access landings NodeAccessService maintains (one row per eligible
	// landing). Nothing else builds or probes node-access paths.
	engineBeforeDiscovery := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	beforeChains := len(nodeAccessListLandings(t, e))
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
	engineNow := e.waitEngineReady("")
	if len(managedChains) > beforeChains && engineNow["hash"] == engineBeforeDiscovery["hash"] {
		t.Fatalf("engine did not rebuild with node-access landings: before=%v after=%v", engineBeforeDiscovery, engineNow)
	}
	for _, landing := range []string{keyH, keyM, keyB} {
		cands := e.listAccessCandidates(landing)
		if len(cands) == 0 {
			t.Fatalf("managed landing %s has no candidates", landing)
		}
	}
	candidateSamples := func(landing string) float64 {
		total := 0.0
		for _, c := range e.listAccessCandidates(landing) {
			h := mustMap(t, c["health"], "candidate.health")
			total += mustNumber(t, h["sample_count"], "candidate sample_count")
		}
		return total
	}

	// Tier-filtered probing through the app service. T1/T2 jobs tick every 10s
	// and a landing is due only on its deterministic slot after its semantic
	// period; advance the manual clock to the matching slot before each round.
	ctx := context.Background()
	t1Interval, t1Tick := domain.NodeAccessTierInterval(domain.NodeTierT1), domain.NodeAccessTierTick(domain.NodeTierT1)
	t2Interval, t2Tick := domain.NodeAccessTierInterval(domain.NodeTierT2), domain.NodeAccessTierTick(domain.NodeTierT2)
	// ProbeNode above already recorded full-timeout heartbeat samples on the
	// direct candidates of M and B; the T1 tier assertion below checks that the
	// T1 job itself adds nothing to non-T1 landings relative to this baseline.
	mSamplesBeforeT1 := candidateSamples(keyM)
	bSamplesBeforeT1 := candidateSamples(keyB)
	counting.reset()
	e2eAdvanceToNodeAccessDue(clock, keyH, t1Interval, t1Tick, time.Time{})
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT1); err != nil {
		t.Fatalf("ProbeNodeChainsForTier(T1): %v", err)
	}
	tH := clock.Now()
	if counting.landingCalls(keyH) == 0 {
		t.Fatalf("T1 job did not probe T1 landing H")
	}
	if counting.landingCalls(keyM) != 0 || counting.landingCalls(keyB) != 0 {
		t.Fatalf("T1 job probed non-T1 landings: M=%d B=%d", counting.landingCalls(keyM), counting.landingCalls(keyB))
	}
	if candidateSamples(keyH) <= 0 {
		t.Fatalf("T1 landing H path health not updated")
	}
	if candidateSamples(keyM) != mSamplesBeforeT1 || candidateSamples(keyB) != bSamplesBeforeT1 {
		t.Fatalf("T1 job wrote samples for M/B: before M=%v B=%v, after M=%v B=%v", mSamplesBeforeT1, bSamplesBeforeT1, candidateSamples(keyM), candidateSamples(keyB))
	}

	counting.reset()
	e2eAdvanceToNodeAccessDue(clock, keyM, t2Interval, t2Tick, time.Time{})
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("ProbeNodeChainsForTier(T2): %v", err)
	}
	if counting.landingCalls(keyM) == 0 {
		t.Fatalf("T2 job did not probe T2 landing M")
	}
	if counting.landingCalls(keyH) != 0 {
		t.Fatalf("T2 job probed T1 landing H: %d", counting.landingCalls(keyH))
	}
	// Managed T3 landings run at the T2 cadence, so the T2 job probes B too.
	if counting.landingCalls(keyB) == 0 {
		t.Fatalf("T2 job did not probe the managed T3 landing B")
	}
	if candidateSamples(keyM) <= 0 || candidateSamples(keyB) <= 0 {
		t.Fatalf("T2 job candidate health not updated: M=%v B=%v", candidateSamples(keyM), candidateSamples(keyB))
	}

	counting.reset()
	bSamplesBeforeT3 := candidateSamples(keyB)
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT3); err != nil {
		t.Fatalf("ProbeNodeChainsForTier(T3): %v", err)
	}
	if counting.landingCalls(keyH) != 0 || counting.landingCalls(keyM) != 0 || counting.landingCalls(keyB) != 0 {
		t.Fatalf("T3 job probed landings: H=%d M=%d B=%d", counting.landingCalls(keyH), counting.landingCalls(keyM), counting.landingCalls(keyB))
	}
	if got := candidateSamples(keyB); got != bSamplesBeforeT3 {
		t.Fatalf("T3 job changed landing B samples: %v -> %v", bSamplesBeforeT3, got)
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
	e2eAdvanceToNodeAccessDue(clock, keyH, t1Interval, t1Tick, tH)
	if !sch.Trigger("node_chain_tier1", 0) {
		t.Fatalf("scheduler trigger node_chain_tier1 rejected")
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && counting.landingCalls(keyH) == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if counting.landingCalls(keyH) == 0 {
		t.Fatalf("scheduler tier1 trigger did not probe landing H")
	}
	if counting.landingCalls(keyM) != 0 || counting.landingCalls(keyB) != 0 {
		t.Fatalf("scheduler tier1 trigger probed M/B: M=%d B=%d", counting.landingCalls(keyM), counting.landingCalls(keyB))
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
	// their own deterministic slots while still skipping the T3 landing. Walk
	// the 10s ticks until both T2 slots have been visited.
	counting.reset()
	for i := 0; i < 90 && (counting.landingCalls(keyH) == 0 || counting.landingCalls(keyM) == 0 || counting.landingCalls(keyB) == 0); i++ {
		clock.Advance(t2Tick)
		if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
			t.Fatalf("ProbeNodeChainsForTier(T2) after recovery: %v", err)
		}
	}
	if counting.landingCalls(keyH) == 0 || counting.landingCalls(keyM) == 0 {
		t.Fatalf("T2 job after H recovery did not probe H and M: H=%d M=%d", counting.landingCalls(keyH), counting.landingCalls(keyM))
	}
	// B is a T3 landing, so it keeps the T2 cadence.
	if counting.landingCalls(keyB) == 0 {
		t.Fatalf("T2 job after H recovery did not probe managed T3 landing B")
	}
}

// blockingCountingProber wraps a real prober, counts node-access path probes
// per landing and can deterministically block path probes of one landing until
// released.
type blockingCountingProber struct {
	inner       app.Prober
	mu          sync.Mutex
	landingTags map[domain.NodeKey]int
	tagsByLand  map[domain.NodeKey][]string
	gateLanding domain.NodeKey
	gateStart   chan struct{}
	gateRel     chan struct{}
	gateOnce    *sync.Once
}

func newBlockingCountingProber(inner app.Prober) *blockingCountingProber {
	return &blockingCountingProber{inner: inner, landingTags: map[domain.NodeKey]int{}, tagsByLand: map[domain.NodeKey][]string{}}
}

func (p *blockingCountingProber) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	p.mu.Lock()
	if target.Kind == app.ProbeTargetNodeAccessPath {
		p.landingTags[target.NodeKey]++
		p.tagsByLand[target.NodeKey] = append(p.tagsByLand[target.NodeKey], target.Tag)
	}
	var start chan struct{}
	var rel chan struct{}
	var once *sync.Once
	if target.Kind == app.ProbeTargetNodeAccessPath && p.gateLanding != "" && target.NodeKey == p.gateLanding {
		start, rel, once = p.gateStart, p.gateRel, p.gateOnce
	}
	p.mu.Unlock()
	if once != nil {
		once.Do(func() { close(start) })
		<-rel
	}
	return p.inner.Probe(ctx, target, opts)
}

func (p *blockingCountingProber) landingCalls(landing string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.landingTags[domain.NodeKey(landing)]
}

// tagsFor returns the path tags probed for one landing, in probe order.
func (p *blockingCountingProber) tagsFor(landing string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.tagsByLand[domain.NodeKey(landing)]...)
}

func (p *blockingCountingProber) reset() {
	p.mu.Lock()
	p.landingTags = map[domain.NodeKey]int{}
	p.tagsByLand = map[domain.NodeKey][]string{}
	p.mu.Unlock()
}

func (p *blockingCountingProber) startGate(landing string) (started <-chan struct{}, release func()) {
	p.mu.Lock()
	start := make(chan struct{})
	rel := make(chan struct{})
	p.gateLanding = domain.NodeKey(landing)
	p.gateStart = start
	p.gateRel = rel
	p.gateOnce = &sync.Once{}
	p.mu.Unlock()
	return start, func() {
		close(rel)
		p.mu.Lock()
		p.gateLanding = ""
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

	t2Interval, t2Tick := domain.NodeAccessTierInterval(domain.NodeTierT2), domain.NodeAccessTierTick(domain.NodeTierT2)
	// The paths the engine builds and the tier prober schedules belong to the
	// node-access landings NodeAccessService maintains (one row per eligible
	// landing). Nothing else builds or probes node-access paths.
	ctx := context.Background()
	engineBeforeDiscovery := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	beforeChains := len(nodeAccessListLandings(t, e))
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	managedChains := nodeAccessListLandings(t, e)
	if len(managedChains) != 5 {
		t.Fatalf("managed landings = %d, want 5 (all eligible landings): %v", len(managedChains), managedChains)
	}
	byLanding := map[string]bool{}
	storedLandings, err := stack.store.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatalf("ListNodeAccessLandings: %v", err)
	}
	for _, sc := range storedLandings {
		byLanding[string(sc.LandingNodeKey)] = true
	}
	if len(byLanding) != len(managedChains) {
		t.Fatalf("snapshot landings %d != stored landings %d", len(managedChains), len(byLanding))
	}
	if !byLanding[keyL1] {
		t.Fatalf("no stored landing for landing %s: %v", keyL1, managedChains)
	}
	landingB := ""
	for _, key := range []string{keyL2, keyT1, keyT2, keyT3} {
		if byLanding[key] && domain.NodeAccessProbeSlot(domain.NodeKey(key), t2Interval, t2Tick) != domain.NodeAccessProbeSlot(domain.NodeKey(keyL1), t2Interval, t2Tick) {
			landingB = key
			break
		}
	}
	if landingB == "" {
		t.Fatalf("no landing with a different T2 slot than landing %s: %v", keyL1, byLanding)
	}
	// A landing is force-due on its first probe (CheckedAt nil), which would
	// bypass the deterministic slot assertions below. Give every landing a
	// baseline check time so due-ness is driven by the slot only.
	baseline := clock.Now()
	for key := range byLanding {
		if err := stack.store.SetNodeAccessLandingHealth(ctx, domain.NodeKey(key), domain.Health{State: domain.HealthUnknown, CheckedAt: &baseline}); err != nil {
			t.Fatalf("set landing %s baseline health: %v", key, err)
		}
	}
	candsA := e.listAccessCandidates(keyL1)
	candsB := e.listAccessCandidates(landingB)
	if len(candsA) != 4 || len(candsB) != 4 {
		t.Fatalf("candidates = %d/%d, want 4/4 (managed candidate_limit 4)", len(candsA), len(candsB))
	}
	// The managed path set of a landing is content-addressed: the direct tag is
	// literally n:<landing> and the three transit tags are literally
	// p:<relay>/<landing>. No path_key/chain_id/slot keys may appear.
	assertCandidateTags := func(landing string, cands []map[string]any) {
		t.Helper()
		directTag := domain.NodeOutboundTag(domain.NodeKey(landing))
		transit := 0
		seen := map[string]bool{}
		for _, c := range cands {
			for _, forbidden := range []string{"path_key", "chain_id", "slot"} {
				if _, has := c[forbidden]; has {
					t.Fatalf("landing %s candidate must not expose %q: %v", landing, forbidden, c)
				}
			}
			tag := mustString(t, c["tag"], "candidate.tag")
			if seen[tag] {
				t.Fatalf("landing %s duplicate candidate tag %s", landing, tag)
			}
			seen[tag] = true
			switch {
			case tag == directTag:
				if hops := nodeAccessStrings(t, c["hops"], "candidate.hops"); !sameStrings(hops, []string{landing}) {
					t.Fatalf("landing %s direct candidate hops = %v, want [%s]", landing, hops, landing)
				}
			case strings.HasPrefix(tag, "p:") && strings.HasSuffix(tag, "/"+landing):
				transit++
				if hops := nodeAccessStrings(t, c["hops"], "candidate.hops"); len(hops) != 2 || hops[1] != landing || tag != "p:"+hops[0]+"/"+landing {
					t.Fatalf("landing %s transit candidate tag %q does not match hops %v", landing, tag, hops)
				}
			default:
				t.Fatalf("landing %s candidate tag %q is neither %s nor p:<relay>/%s", landing, tag, directTag, landing)
			}
		}
		if !seen[directTag] {
			t.Fatalf("landing %s candidates missing literal direct tag %s: %v", landing, directTag, cands)
		}
		if transit != domain.NodeAccessCandidateLimit-1 {
			t.Fatalf("landing %s transit candidate tags = %d, want %d", landing, transit, domain.NodeAccessCandidateLimit-1)
		}
	}
	assertCandidateTags(keyL1, candsA)
	assertCandidateTags(landingB, candsB)
	pathsA := map[string]bool{}
	for _, c := range candsA {
		if _, has := c["slot"]; has {
			t.Fatalf("access candidate must not expose slot: %v", c)
		}
		pathsA[mustString(t, c["tag"], "tag")] = true
	}
	engineNow := e.waitEngineReady("")
	if len(managedChains) > beforeChains && engineNow["hash"] == engineBeforeDiscovery["hash"] {
		t.Fatalf("engine did not rebuild with node-access landings: before=%v after=%v", engineBeforeDiscovery, engineNow)
	}
	engineHash := mustString(t, engineNow["hash"], "engine.hash")

	// Due round for landing L1 only: budget 2 probes out of 4 paths. Drive
	// every tick with a round, as the scheduler job loop does, so no slot tick
	// is skipped and no landing is left due from an unrun tick.
	counting.reset()
	delta := e2eTickTierRoundsUntilProbed(t, clock, stack, counting, keyL1, landingB)
	if delta[keyL1] != 2 {
		t.Fatalf("landing %s tier calls = %d, want 2 (budget 2 of 4 paths)", keyL1, delta[keyL1])
	}
	if delta[landingB] != 0 {
		t.Fatalf("landing %s probed at landing %s's slot: %d", landingB, keyL1, delta[landingB])
	}
	// The first probe round evaluates selection immediately and emits the
	// initial node.access_path_switched event (not delayed to a later round).
	eventsA := len(chainSwitchEvents(t, e, keyL1))
	if eventsA == 0 {
		t.Fatalf("landing %s initial switch event was not emitted with the probe round", keyL1)
	}
	for _, sw := range chainSwitchEvents(t, e, keyL1) {
		nodeAccessAssertSwitchEvent(t, sw, keyL1)
	}
	// Same clock tick again: not due -> no new dials.
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier not-due round: %v", err)
	}
	if got := counting.landingCalls(keyL1); got != 2 {
		t.Fatalf("not-due round dialed landing %s: %d", keyL1, got)
	}
	// Advance past the semantic interval to landing L1's next slot: probes again.
	delta = e2eTickTierRoundsUntilProbed(t, clock, stack, counting, keyL1, landingB)
	if delta[keyL1] != 2 || counting.landingCalls(keyL1) != 4 {
		t.Fatalf("landing %s second due round calls = %d (total %d), want 2/4", keyL1, delta[keyL1], counting.landingCalls(keyL1))
	}
	if delta[landingB] != 0 {
		t.Fatalf("landing %s probed at landing %s's second slot: %d", landingB, keyL1, delta[landingB])
	}
	// Landing B's slot probes only landing B.
	delta = e2eTickTierRoundsUntilProbed(t, clock, stack, counting, landingB, keyL1)
	if delta[landingB] != 2 {
		t.Fatalf("landing %s due round calls = %d, want 2", landingB, delta[landingB])
	}
	if delta[keyL1] != 0 {
		t.Fatalf("landing %s probed at landing %s's slot: %d", keyL1, landingB, delta[keyL1])
	}
	eventsB := len(chainSwitchEvents(t, e, landingB))
	if eventsB == 0 {
		t.Fatalf("landing %s initial switch event was not emitted with the probe round", landingB)
	}
	// Candidate health updates never rebuild the engine or change slots/paths.
	if eng := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); mustString(t, eng["hash"], "engine.hash") != engineHash {
		t.Fatalf("candidate probes changed engine hash: %v -> %v", engineHash, eng["hash"])
	}
	afterPaths := e.listAccessCandidates(keyL1)
	if len(afterPaths) != len(pathsA) {
		t.Fatalf("candidate count changed: %d -> %d", len(pathsA), len(afterPaths))
	}
	for _, c := range afterPaths {
		pathKey := mustString(t, c["tag"], "tag")
		if _, has := c["slot"]; has {
			t.Fatalf("access candidate must not expose slot: %v", c)
		}
		if !pathsA[pathKey] {
			t.Fatalf("candidate path set changed after probe rounds: new path %s not in %v", pathKey, pathsA)
		}
	}
	// Positive control: eventsA > 0 and eventsB > 0 above already proved
	// chainSwitchEvents matches real events for these exact landing keys.
	if got := len(chainSwitchEvents(t, e, keyL1)); got != eventsA {
		t.Fatalf("landing %s switch events after probe rounds = %d, want %d (no duplicate/delayed switch)", keyL1, got, eventsA)
	}
	if got := len(chainSwitchEvents(t, e, landingB)); got != eventsB {
		t.Fatalf("landing %s switch events after probe rounds = %d, want %d", landingB, got, eventsB)
	}
	for _, sw := range chainSwitchEvents(t, e, landingB) {
		nodeAccessAssertSwitchEvent(t, sw, landingB)
	}

	// Degraded landing is still probed.
	upL1.fail.Store(true)
	e.probeNode(keyL1, "e2e-sel-l1-fail-1")
	if state := nodeHealthState(t, e, keyL1); state != "degraded" {
		t.Fatalf("landing L1 state after one failure = %q, want degraded", state)
	}
	before := counting.landingCalls(keyL1)
	delta = e2eTickTierRoundsUntilProbed(t, clock, stack, counting, keyL1, landingB)
	if delta[keyL1] != 2 || counting.landingCalls(keyL1) != before+2 {
		t.Fatalf("degraded landing %s calls = %d (total %d), want +2 budget from %d", keyL1, delta[keyL1], counting.landingCalls(keyL1), before)
	}
	// A node-access landing keeps exploring transit when the landing's direct
	// probe goes down. A non-due tick dials nothing and writes no path health;
	// the landing's next slot still probes and records the failed samples.
	e.probeNode(keyL1, "e2e-sel-l1-fail-2")
	e.probeNode(keyL1, "e2e-sel-l1-fail-3")
	if state := nodeHealthState(t, e, keyL1); state != "down" {
		t.Fatalf("landing L1 state after three failures = %q, want down", state)
	}
	before = counting.landingCalls(keyL1)
	samplesBefore := map[string]float64{}
	for _, c := range e.listAccessCandidates(keyL1) {
		samplesBefore[mustString(t, c["tag"], "tag")] = mustNumber(t, mustMap(t, c["health"], "health")["sample_count"], "sample_count")
	}
	clock.Advance(t2Tick)
	if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
		t.Fatalf("tier non-due round on down landing: %v", err)
	}
	if got := counting.landingCalls(keyL1); got != before {
		t.Fatalf("non-due tick dialed down landing %s: %d, want unchanged %d", keyL1, got, before)
	}
	counting.reset()
	delta = e2eTickTierRoundsUntilProbed(t, clock, stack, counting, keyL1, landingB)
	// The 3 ProbeNode failures just recorded fresh full-timeout samples on the
	// direct path [L1], so tier reuse skips [L1] and spends budget only on the
	// remaining non-cooldown probeable transit path (1 dial, was direct+transit=2).
	if delta[keyL1] != 1 {
		t.Fatalf("down landing %s calls = %d, want 1 transit probe (path keeps exploring transit; fresh direct sample reused)", keyL1, delta[keyL1])
	}
	probedTags := counting.tagsFor(keyL1)
	if len(probedTags) != 1 {
		t.Fatalf("down landing %s probed tags = %v, want exactly one transit path tag", keyL1, probedTags)
	}
	directTag := domain.NodeOutboundTag(domain.NodeKey(keyL1))
	if probedTags[0] == directTag {
		t.Fatalf("down landing %s re-probed the fresh direct sample %s instead of a transit path", keyL1, directTag)
	}
	if !strings.HasPrefix(probedTags[0], "p:") || !strings.HasSuffix(probedTags[0], "/"+keyL1) {
		t.Fatalf("down landing %s probed tag %q, want a transit p:<relay>/<landing> tag", keyL1, probedTags[0])
	}
	samplesChanged := false
	for _, c := range e.listAccessCandidates(keyL1) {
		pathKey := mustString(t, c["tag"], "tag")
		if got := mustNumber(t, mustMap(t, c["health"], "health")["sample_count"], "sample_count"); got != samplesBefore[pathKey] {
			samplesChanged = true
		}
	}
	if !samplesChanged {
		t.Fatal("down landing probe wrote no candidate samples")
	}

	// Deterministic manual/tier overlap: the tier round must skip the
	// in-flight landing without waiting or dialing; only the manual leader's
	// budget is dialed. Advance to landing B's slot tick without running a
	// round there, so the overlap starts with landing B due.
	e2eAdvanceTicksToSlot(t, clock, stack, landingB)
	started, release := counting.startGate(landingB)
	manualDone := make(chan error, 1)
	go func() {
		_, err := stack.app.Probes.ProbeNodeAccessLanding(ctx, domain.NodeKey(landingB))
		manualDone <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("manual leader did not reach the prober")
	}
	callsWhileBlocked := counting.landingCalls(landingB)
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
	if got := counting.landingCalls(landingB); got != callsWhileBlocked {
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
	if got := counting.landingCalls(landingB); got != callsWhileBlocked+1 {
		t.Fatalf("overlap total landing %s calls = %d, want %d (leader budget only)", landingB, got, callsWhileBlocked+1)
	}
	if eng := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); mustString(t, eng["hash"], "engine.hash") != engineHash {
		t.Fatalf("overlap probe changed engine hash: %v -> %v", engineHash, eng["hash"])
	}
	if got := len(chainSwitchEvents(t, e, landingB)); got != eventsB {
		t.Fatalf("landing %s switch events after overlap = %d, want %d", landingB, got, eventsB)
	}
}
