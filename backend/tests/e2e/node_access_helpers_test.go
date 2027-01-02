//go:build e2e

package e2e

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/binary"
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
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/entry"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// newNodeAccessStack composes the same real adapters as cmd/poold and
// newE2EStack, with two differences the node-access tests need:
//
//   - the runtime manager's clock is the injected (manual) clock, so managed
//     path evidence expiry and selection advance with the probe clock;
//   - the entry listener manager is wired as the ConnectionRegistry, so
//     GET /api/v1/connections exposes the routes of real forwarded traffic.
//
// opts may adjust the app dependencies before wiring (for example to lower
// the managed-landing cap so a 300-landing fixture exercises rotation).
func newNodeAccessStack(t *testing.T, clock app.Clock, wrap func(*probe.Prober) app.Prober, opts ...func(*app.Deps)) *e2eStack {
	t.Helper()
	dataDir := t.TempDir()
	st, err := store.Open(dataDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	bus := app.NewHub(clock, st)
	mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{
		Now:         clock.Now,
		Credentials: nodeAccessCredentialLookup(st),
	})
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
		Clock:       clock,
		Store:       st,
		Fetcher:     &source.Fetcher{AllowFiles: true},
		Converter:   &source.Converter{},
		Engine:      mgr,
		Listeners:   entryMgr,
		Connections: entryMgr,
		Prober:      prober,
		Bus:         bus,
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

// e2eRelayProbeFactoryAt uses a real isolated sing-box runtime, not the
// serving runtime and not a substitute path-selection algorithm.
func e2eRelayProbeFactoryAt(now func() time.Time) app.RelayProbeFactory {
	return func(ctx context.Context, input app.EngineInput) (app.Prober, func(), error) {
		mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
		cleanup := func() { _ = mgr.Close() }
		spec, err := mgr.BuildSpec(input)
		if err == nil {
			_, err = mgr.Apply(ctx, spec)
		}
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		return &probe.Prober{Dialers: &probe.RuntimeDialers{Nodes: mgr, Tags: mgr}, Now: now}, cleanup, nil
	}
}

func startE2ERelayScans(t *testing.T, ctx context.Context, stack *e2eStack, factories ...app.RelayProbeFactory) func() {
	t.Helper()
	factory := e2eRelayProbeFactoryAt(stack.relayNow)
	if len(factories) != 0 {
		factory = factories[0]
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		stack.app.NodeAccess.RunRelayScans(ctx, factory)
	}()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

// waitE2ERelayOptimized waits until relay optimization has committed paths
// (PathsUpdatedAt set) and all active candidates are engine-ready.
func waitE2ERelayOptimized(t *testing.T, ctx context.Context, stack *e2eStack, keys ...string) {
	t.Helper()
	for _, key := range keys {
		deadline := time.Now().Add(15 * time.Second)
		for {
			landing := domain.NodeKey(key)
			paths, err := stack.store.ListNodeAccessPaths(ctx, landing)
			row, lerr := stack.store.GetNodeAccessLanding(ctx, landing)
			view := stack.mgr.NodeAccessRuntimeView(landing)
			ready := !view.Pending
			for _, p := range paths {
				if p.Active && !view.CandidateReady[p.Tag] {
					ready = false
				}
			}
			if err == nil && lerr == nil && row.PathsUpdatedAt != nil && ready && len(paths) > 0 {
				break
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				t.Fatalf("relay optimization not published for %s: paths=%+v err=%v", key, paths, err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func waitE2ERelayScan(t *testing.T, ctx context.Context, stack *e2eStack, keys ...string) {
	t.Helper()
	for _, key := range keys {
		deadline := time.Now().Add(10 * time.Second)
		for {
			landing := domain.NodeKey(key)
			paths, err := stack.store.ListNodeAccessPaths(ctx, landing)
			view := stack.mgr.NodeAccessRuntimeView(landing)
			ready := !view.Pending
			for _, p := range paths {
				if p.Active && !view.CandidateReady[p.Tag] {
					ready = false
				}
			}
			// Fast landings whose current best path stays under threshold keep
			// their path and only refresh the current path sample (PathsUpdatedAt
			// unchanged); the landing row no longer stores aggregate health, so
			// the path sample's checked_at is the observation that the round ran.
			tested := len(paths) > 0 && paths[0].CheckedAt != nil
			if err == nil && ready && tested {
				break
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				t.Fatalf("relay scan not published for %s: paths=%+v err=%v", key, paths, err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// rewriteSOCKSServer is an instrumented no-auth SOCKS5 CONNECT upstream that
// can rewrite a requested target address to the address of another listener.
// The node-access e2e tests use it to make a landing node's configured address
// unreachable/slow on the direct path while the same address is reachable
// through a transit node:
//
//	landing L is configured with address X (dead or slow);
//	transit A receives CONNECT X from sing-box and dials the real exit of L.
//
// Every parsed CONNECT is counted, the requested (pre-rewrite) target is
// recorded, and a successful upstream dial is counted separately.
type rewriteSOCKSServer struct {
	ln       net.Listener
	addr     string
	wg       sync.WaitGroup
	connects atomic.Int64
	dials    atomic.Int64

	mu       sync.Mutex
	rewrites map[string]string
	targets  map[string]int
	delay    time.Duration
}

func newRewriteSOCKSServer(t *testing.T, rewrites map[string]string, delay time.Duration) *rewriteSOCKSServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen rewrite socks: %v", err)
	}
	s := &rewriteSOCKSServer{
		ln:       ln,
		addr:     ln.Addr().String(),
		rewrites: map[string]string{},
		targets:  map[string]int{},
		delay:    delay,
	}
	for from, to := range rewrites {
		s.rewrites[from] = to
	}
	s.wg.Add(1)
	go s.serve()
	t.Cleanup(func() {
		_ = ln.Close()
		s.wg.Wait()
	})
	return s
}

func (s *rewriteSOCKSServer) serve() {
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

func (s *rewriteSOCKSServer) targetCount(target string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.targets[target]
}

func (s *rewriteSOCKSServer) rewrite(from, to string) {
	s.mu.Lock()
	s.rewrites[from] = to
	s.mu.Unlock()
}

func (s *rewriteSOCKSServer) handle(conn net.Conn) {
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
	target := net.JoinHostPort(host, strconv.Itoa(port))

	s.connects.Add(1)
	s.mu.Lock()
	s.targets[target]++
	dialAddr := target
	if to, ok := s.rewrites[target]; ok {
		dialAddr = to
	}
	delay := s.delay
	s.mu.Unlock()

	if delay > 0 {
		time.Sleep(delay)
	}
	upstream, err := net.DialTimeout("tcp", dialAddr, 3*time.Second)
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

// rejectTCPServer holds a local address that accepts and immediately closes
// every connection. A node configured with this address can never complete a
// SOCKS5 handshake on the direct path, so its direct candidate fails fast while
// a transit node can rewrite the same CONNECT target to the real exit listener.
// Keeping the listener bound also guarantees the port is never reused.
type rejectTCPServer struct {
	ln   net.Listener
	addr string
}

func newRejectTCPServer(t *testing.T) *rejectTCPServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen reject tcp: %v", err)
	}
	s := &rejectTCPServer{ln: ln, addr: ln.Addr().String()}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

// tryHTTPConnectGetBasicAuth performs an HTTP CONNECT request (optionally with
// Proxy-Authorization: Basic) through the entry listener and then a GET on the
// target. It returns the CONNECT status line and the tunneled response body so
// callers can assert failure statuses without aborting the test.
func tryHTTPConnectGetBasicAuth(t *testing.T, proxyAddr, targetHost string, targetPort int, username, password string) (string, string, error) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		return "", "", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	br := bufio.NewReader(conn)
	fmt.Fprintf(conn, "CONNECT %s:%d HTTP/1.1\r\nHost: %s:%d\r\n", targetHost, targetPort, targetHost, targetPort)
	if username != "" || password != "" {
		cred := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
		fmt.Fprintf(conn, "Proxy-Authorization: Basic %s\r\n", cred)
	}
	fmt.Fprintf(conn, "\r\n")
	statusLine, err := br.ReadString('\n')
	if err != nil {
		return "", "", err
	}
	statusLine = strings.TrimSpace(statusLine)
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
		return rest.String(), "", nil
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

// httpConnectGetBasicAuth is the failing-test variant for tunnels that must
// succeed.
func httpConnectGetBasicAuth(t *testing.T, proxyAddr, targetHost string, targetPort int, username, password string) string {
	t.Helper()
	status, body, err := tryHTTPConnectGetBasicAuth(t, proxyAddr, targetHost, targetPort, username, password)
	if err != nil {
		t.Fatalf("HTTP CONNECT via %s: %v", proxyAddr, err)
	}
	if !strings.Contains(status, " 200 ") {
		t.Fatalf("HTTP CONNECT via %s failed: %q", proxyAddr, status)
	}
	return body
}

// nodeAccessWaitEntryRunning polls one entry until its listener is running.
func nodeAccessWaitEntryRunning(t *testing.T, e *env, entryID int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var state map[string]any
	for time.Now().Before(deadline) {
		state = e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d", entryID), nil, nil, http.StatusOK)
		ls := mustMap(t, state["listener"], "entry.listener")
		switch ls["state"] {
		case "running":
			return
		case "error":
			t.Fatalf("entry %d listener error: %v", entryID, ls)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("entry %d listener not running: %v", entryID, state)
}

// nodeAccessListLandings reads the lightweight node_access_landings published in
// /snapshot (the only batch read path for managed landings). It asserts the
// snapshot shape contract on every call.
func nodeAccessListLandings(t *testing.T, e *env) []map[string]any {
	t.Helper()
	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	if _, has := snap["chains"]; has {
		t.Fatalf("snapshot must not expose legacy chains key: %v", snap)
	}
	counts := mustMap(t, snap["counts"], "snapshot.counts")
	if _, has := counts["chains"]; has {
		t.Fatalf("snapshot counts must not expose chains key: %v", counts)
	}
	raw, ok := snap["node_access_landings"].([]any)
	if !ok {
		t.Fatalf("snapshot node_access_landings is not an array: %v", snap["node_access_landings"])
	}
	if int(mustNumber(t, counts["node_access_landings"], "counts.node_access_landings")) != len(raw) {
		t.Fatalf("snapshot counts.node_access_landings = %v, want %d", counts["node_access_landings"], len(raw))
	}
	out := make([]map[string]any, 0, len(raw))
	for i, item := range raw {
		m := mustMap(t, item, fmt.Sprintf("node_access_landings[%d]", i))
		for _, forbidden := range []string{"id", "name", "mode", "enabled", "managed", "candidates", "chain_id"} {
			if _, has := m[forbidden]; has {
				t.Fatalf("node_access_landings item must not expose %q: %v", forbidden, m)
			}
		}
		out = append(out, m)
	}
	return out
}

// nodeAccessLandingByKey finds the landing row of one landing node in a list.
func nodeAccessLandingByKey(t *testing.T, landings []map[string]any, landing string) map[string]any {
	t.Helper()
	for _, c := range landings {
		if key, _ := c["landing_node_key"].(string); key == landing {
			return c
		}
	}
	t.Fatalf("no landing with landing_node_key=%s in %v", landing, landings)
	return nil
}

// nodeAccessMapItems converts a JSON array of objects to []map[string]any.
func nodeAccessMapItems(t *testing.T, v any, what string) []map[string]any {
	t.Helper()
	raw, ok := v.([]any)
	if !ok {
		t.Fatalf("%s is not an array: %#v", what, v)
	}
	out := make([]map[string]any, 0, len(raw))
	for i, item := range raw {
		out = append(out, mustMap(t, item, fmt.Sprintf("%s[%d]", what, i)))
	}
	return out
}

// nodeAccessStrings reads a JSON string array field.
func nodeAccessStrings(t *testing.T, v any, what string) []string {
	t.Helper()
	raw, ok := v.([]any)
	if !ok {
		t.Fatalf("%s is not an array: %#v", what, v)
	}
	out := make([]string, 0, len(raw))
	for i, item := range raw {
		s, ok := item.(string)
		if !ok {
			t.Fatalf("%s[%d] is not a string: %#v", what, i, item)
		}
		out = append(out, s)
	}
	return out
}

// nodeAccessFindConnection returns the newest connection record matching the
// entry, username and managed flag of its route. It reads
// GET /api/v1/connections, so the serialized route fields are what is checked.
func nodeAccessFindConnection(t *testing.T, e *env, entryID int64, username string, managed bool) map[string]any {
	t.Helper()
	res := e.doOK(http.MethodGet, "/api/v1/connections", nil, nil, http.StatusOK)
	items := nodeAccessMapItems(t, res["items"], "connections.items")
	var match map[string]any
	var matchID int64
	for _, item := range items {
		if int64(mustNumber(t, item["entry_id"], "connection.entry_id")) != entryID {
			continue
		}
		user, _ := item["username"].(string)
		if user != username {
			continue
		}
		route := mustMap(t, item["route"], "connection.route")
		gotManaged, _ := route["managed"].(bool)
		if gotManaged != managed {
			continue
		}
		// Keep the newest by connection id; list ordering is grouped by state
		// and a later connection can land in an earlier group.
		id := int64(mustNumber(t, item["id"], "connection.id"))
		if match == nil || id > matchID {
			match = item
			matchID = id
		}
	}
	if match == nil {
		t.Fatalf("no connection for entry %d username %q managed=%v (items=%v)", entryID, username, managed, items)
	}
	return match
}

// nodeAccessCredentialLookup mirrors cmd/poold's live credential lookup so the
// entry listeners can verify sticky/specify account passwords without
// restarting: passwords are read from the store per auth attempt.
func nodeAccessCredentialLookup(st app.Store) runtime.CredentialLookup {
	return func(entryID int64, username string) (string, bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		accounts, err := st.ListAccounts(ctx, entryID)
		if err != nil {
			return "", false
		}
		for _, acc := range accounts {
			if !acc.Enabled || acc.Username != username {
				continue
			}
			pw, err := st.RevealAccountPassword(ctx, entryID, acc.ID)
			if err != nil {
				return "", false
			}
			return pw, true
		}
		return "", false
	}
}
