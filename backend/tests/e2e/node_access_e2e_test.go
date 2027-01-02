//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessDirectDelay makes the direct listener of landing E3 slow enough
// that the transit path through A wins by a wide, unambiguous margin. The
// landing E3 node stays directly reachable, which gives the access view a
// comparable direct baseline and a positive gain.
const nodeAccessDirectDelay = 120 * time.Millisecond

// TestNodeAccessAutoOptimizationE2E exercises transparent node-access
// optimization over the real store/source/probe/runtime/sing-box/entry/httpapi
// adapters, starting from zero chain records:
//
//   - Only ordinary ports (anonymous strategy, hashed account, node-bound
//     account) and four nodes are created; the test never creates a chain in
//     the "from zero" phase.
//   - Nodes: transit A, landings E1/E2 whose configured address is unreachable
//     on the direct path, and landing E3 whose configured address is reachable
//     but slow. Transit A rewrites the configured address of each landing to
//     the real exit listener, so a landing is reachable only through A.
//   - E1/E2 direct node probes fail three times (node health down, tier T3);
//     their managed chains must still be explored and must recover the landing
//     through an independent end-to-end transit sample.
//   - node-bound accounts alice→E1 and bob→E2 must never cross landings.
//   - the anonymous and hashed ports filter to E3: their first traffic goes
//     direct, the runtime records landing demand, Reconcile creates E3's
//     managed chain, probes select A→E3, and later traffic uses the managed
//     path.
//   - Real traffic is verified against the instrumented SOCKS upstreams, the
//     target HTTP server, GET /api/v1/connections route fields and
//     GET /api/v1/nodes/{key}/access.
//   - Explicit fixed and node chains can still be created and listed, but in
//     the new model nothing references them: they are never built into the
//     engine and never carry traffic.
func TestNodeAccessAutoOptimizationE2E(t *testing.T) {
	// --- local target + controllable SOCKS upstreams -----------------------
	var echoHits, latencyHits, ipHits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/generate_204":
			latencyHits.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case "/ip":
			ipHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ip":"198.51.100.7","country":"US","city":"Test City","org":"Example Residential ISP","asn":"AS64500","proxy":false,"hosting":false,"mobile":false}`))
		default:
			echoHits.Add(1)
			_, _ = w.Write([]byte("echo-ok"))
		}
	}))
	defer target.Close()
	targetPort := target.Listener.Addr().(*net.TCPAddr).Port

	// Direct-path listeners of E1/E2/E3 are slow but reachable: the direct path
	// is measured above the 50ms relay trigger while A's rewrite reaches the
	// fast exit listeners. (A dead direct landing would open the landing's
	// disabled_until window, which gates every path through it.)
	upE1Direct := newRewriteSOCKSServer(t, nil, nodeAccessDirectDelay)
	upE2Direct := newRewriteSOCKSServer(t, nil, nodeAccessDirectDelay)
	upE3Direct := newRewriteSOCKSServer(t, nil, nodeAccessDirectDelay)

	// Real fast exit listeners, reached only through A's rewrite.
	upE1 := newRewriteSOCKSServer(t, nil, 0)
	upE2 := newRewriteSOCKSServer(t, nil, 0)
	upE3Fast := newRewriteSOCKSServer(t, nil, 0)
	upA := newRewriteSOCKSServer(t, map[string]string{
		upE1Direct.addr: upE1.addr,
		upE2Direct.addr: upE2.addr,
		upE3Direct.addr: upE3Fast.addr,
	}, 0)

	fixture := "proxies:\n" +
		proxyYAML("e2e-na-transit-a", upA.addr) +
		proxyYAML("e2e-na-landing-e1", upE1Direct.addr) +
		proxyYAML("e2e-na-landing-e2", upE2Direct.addr) +
		proxyYAML("e2e-na-landing-e3", upE3Direct.addr)
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	// Manual clock drives sample freshness and the landing-demand TTL.
	clock := newManualClock(time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC))
	stack := newNodeAccessStack(t, clock, nil)
	e := stack.env
	ctx := context.Background()

	// --- point latency/IP probes at the local target -----------------------
	settings := e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	settingsRev := mustString(t, settings["revision"], "settings.revision")
	e.doOK(http.MethodPatch, "/api/v1/settings", map[string]any{
		"probe_latency_url": target.URL + "/generate_204",
		"probe_ip_url":      target.URL + "/ip",
		"probe_timeout_ms":  3000,
		// Pool holds only fast relay A; E3's slow direct (~120ms) exceeds the
		// 50ms trigger threshold and E1/E2 direct probes fail, so all three
		// non-pool landings optimize onto A's relay chain.
		"relay_pool_size":              1,
		"relay_landing_min_latency_ms": 50,
	}, map[string]string{"If-Match": `"` + settingsRev + `"`}, http.StatusOK)

	// --- import the four nodes from one source -----------------------------
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-node-access-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-na-source-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, data)
	}
	if op := e.waitOperation(resp.Header.Get("Location")); op["kind"] != "source.refresh" {
		t.Fatalf("source refresh kind = %v, want source.refresh", op["kind"])
	}
	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	rawNodes, _ := snap["nodes"].([]any)
	if len(rawNodes) != 4 {
		t.Fatalf("snapshot nodes = %d, want 4", len(rawNodes))
	}
	keys := map[string]string{}
	for _, raw := range rawNodes {
		n := mustMap(t, raw, "snapshot node")
		keys[mustString(t, n["name"], "node.name")] = mustString(t, n["key"], "node.key")
	}
	keyA := keys["e2e-na-transit-a"]
	keyE1 := keys["e2e-na-landing-e1"]
	keyE2 := keys["e2e-na-landing-e2"]
	keyE3 := keys["e2e-na-landing-e3"]
	if keyA == "" || keyE1 == "" || keyE2 == "" || keyE3 == "" {
		t.Fatalf("imported node keys = %v", keys)
	}

	// Tags only steer the entry filters and the explicit chain filter; the
	// managed chains use filter={} and consider every node as a transit prefix.
	e.patchNode(keyA, map[string]any{"tags": []string{"transit"}})
	e.patchNode(keyE1, map[string]any{"tags": []string{"landing-e1"}})
	e.patchNode(keyE2, map[string]any{"tags": []string{"landing-e2"}})
	e.patchNode(keyE3, map[string]any{"tags": []string{"landing-e3"}})

	// --- ordinary entries only: no chain is created by the test ------------
	randomPort := freePort(t)
	randomEntry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":     "e2e-na-random",
		"port":     randomPort,
		"strategy": "rotate",
		"filter":   map[string]any{"tags": []string{"landing-e3"}},
	}, nil, http.StatusCreated)
	randomID := int64(mustNumber(t, randomEntry["id"], "random entry id"))

	stickyPort := freePort(t)
	stickyEntry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":   "e2e-na-sticky",
		"port":   stickyPort,
		"filter": map[string]any{"tags": []string{"landing-e3"}},
	}, nil, http.StatusCreated)
	stickyID := int64(mustNumber(t, stickyEntry["id"], "sticky entry id"))
	stickyAcc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", stickyID), map[string]any{
		"username": "sticky-user",
	}, nil, http.StatusCreated)
	stickyAccID := int64(mustNumber(t, stickyAcc["id"], "sticky account id"))
	_, stickyPass := nodeAccessReveal(t, e, stickyID, stickyAccID)

	// Bind the node-target accounts while E1/E2 are still healthy; the direct
	// path fails only after the existing bindings are in place. New manual
	// bindings now go through the port's candidate admission gate.
	seededAt := clock.Now()
	for _, key := range []string{keyE1, keyE2} {
		if _, err := stack.store.UpdateNodeHealth(ctx, domain.NodeKey(key), func(h *domain.Health) error {
			latency := int64(180)
			h.LatencyMS = &latency
			h.CheckedAt = &seededAt
			h.FailStreak = 0
			h.DisabledUntil = nil
			return nil
		}); err != nil {
			t.Fatalf("seed %s health: %v", key, err)
		}
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh after seeding specify target health: %v", err)
	}
	e.waitEngineReady("")

	specifyPort := freePort(t)
	specifyEntry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e2e-na-specify",
		"port": specifyPort,
	}, nil, http.StatusCreated)
	specifyID := int64(mustNumber(t, specifyEntry["id"], "specify entry id"))
	aliceAcc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", specifyID), map[string]any{
		"username": "alice",
		"target":   map[string]any{"node_key": keyE1},
	}, nil, http.StatusCreated)
	aliceAccID := int64(mustNumber(t, aliceAcc["id"], "alice account id"))
	_, alicePass := nodeAccessReveal(t, e, specifyID, aliceAccID)
	bobAcc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", specifyID), map[string]any{
		"username": "bob",
		"target":   map[string]any{"node_key": keyE2},
	}, nil, http.StatusCreated)
	bobAccID := int64(mustNumber(t, bobAcc["id"], "bob account id"))
	_, bobPass := nodeAccessReveal(t, e, specifyID, bobAccID)

	nodeAccessWaitEntryRunning(t, e, randomID)
	nodeAccessWaitEntryRunning(t, e, stickyID)
	nodeAccessWaitEntryRunning(t, e, specifyID)

	randomProxy := net.JoinHostPort("127.0.0.1", strconv.Itoa(randomPort))
	stickyProxy := net.JoinHostPort("127.0.0.1", strconv.Itoa(stickyPort))
	specifyProxy := net.JoinHostPort("127.0.0.1", strconv.Itoa(specifyPort))

	e.waitEngineReady("")

	// --- all-eligible discovery: the program owns every managed chain ------
	// Discovery covers every enabled landing with a source, so all four nodes
	// (including transit A as its own landing and the never-demanded E3) get a
	// managed chain without waiting for traffic. Startup/wake may already have
	// created them; run one explicit pass to make the scope deterministic.
	discovery, err := stack.app.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("NodeAccess.Reconcile initial discovery: %v", err)
	}
	e.waitEngineReady("")
	if discovery.Managed != 4 {
		t.Fatalf("initial discovery managed %d, want 4", discovery.Managed)
	}
	managedChains := nodeAccessListLandings(t, e)
	if len(managedChains) != 4 {
		t.Fatalf("managed chains after all-eligible discovery = %d, want 4: %v", len(managedChains), managedChains)
	}
	for _, key := range []string{keyA, keyE1, keyE2, keyE3} {
		if chain := nodeAccessLandingByKey(t, managedChains, key); chain == nil {
			t.Fatalf("managed chain for eligible landing %s missing: %v", key, managedChains)
		}
	}
	managedE1 := nodeAccessLandingByKey(t, managedChains, keyE1)
	managedE2 := nodeAccessLandingByKey(t, managedChains, keyE2)
	managedE3 := nodeAccessLandingByKey(t, managedChains, keyE3)
	nodeAccessAssertManagedChain(t, managedE1, keyE1)
	nodeAccessAssertManagedChain(t, managedE2, keyE2)
	nodeAccessAssertManagedChain(t, managedE3, keyE3)
	for _, key := range []string{keyA, keyE1, keyE2, keyE3} {
		cands := e.listAccessCandidates(key)
		if len(cands) != 1 || cands[0]["tag"] != "n:"+key {
			t.Fatalf("landing %s initial candidates = %v, want direct only", key, cands)
		}
	}

	// --- slow direct paths: E1/E2/E3 direct listeners delay past the 50ms
	// relay trigger while transit through A reaches the fast exits ----------
	for _, key := range []string{keyE1, keyE2} {
		e.probeNode(key, "e2e-na-"+key+"-node-probe-1")
		if state := nodeHealthState(t, e, key, clock.Now()); state != "healthy" {
			t.Fatalf("%s node health after the slow direct probe = %q, want healthy (slow but reachable)", key, state)
		}
	}
	if state := nodeHealthState(t, e, keyE3, clock.Now()); state == "down" {
		t.Fatalf("E3 node health = down, want directly reachable (slow)")
	}

	// --- Reconcile #1: a second pass is idempotent -------------------------
	sync1, err := stack.app.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("NodeAccess.Reconcile #1: %v", err)
	}
	if len(sync1.Created) != 0 || len(sync1.Removed) != 0 || sync1.Managed != 4 {
		t.Fatalf("reconcile #1 = created %v removed %v managed %d, want idempotent 4 managed", sync1.Created, sync1.Removed, sync1.Managed)
	}

	// --- anonymous + hashed first traffic: direct fallback to E3 ------------
	// E3 has a discovered chain but no measured candidate yet, so the ordinary
	// landing decision falls back to direct and records runtime demand for it.
	accessE3Initial := nodeAccessGet(t, e, keyE3)
	e3InitTag, e3InitHops := nodeAccessExpectedRoute(t, accessE3Initial)
	echoBefore := echoHits.Load()
	aBefore := upA.connects.Load()
	e3DirectBefore := upE3Direct.connects.Load()
	e3FastBefore := upE3Fast.connects.Load()

	if body := httpConnectGet(t, randomProxy, "127.0.0.1", targetPort); !strings.Contains(body, "echo-ok") {
		t.Fatalf("random direct traffic did not reach the target: %q", body)
	}
	if body := httpConnectGetBasicAuth(t, stickyProxy, "127.0.0.1", targetPort, "sticky-user", stickyPass); !strings.Contains(body, "echo-ok") {
		t.Fatalf("sticky direct traffic did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+2 {
		t.Fatalf("target echo hits = %d, want %d (two direct requests)", got, echoBefore+2)
	}
	if got := upE3Direct.connects.Load(); got != e3DirectBefore+2 {
		t.Fatalf("E3 direct listener connects = %d, want %d", got, e3DirectBefore+2)
	}
	if got := upA.connects.Load(); got != aBefore {
		t.Fatalf("transit A was dialed before any managed path existed: %d -> %d", aBefore, got)
	}
	if got := upE3Fast.connects.Load(); got != e3FastBefore {
		t.Fatalf("E3 fast listener was dialed before any managed path existed: %d -> %d", e3FastBefore, got)
	}
	for _, want := range []struct {
		entryID  int64
		username string
	}{
		{randomID, ""},
		{stickyID, "sticky-user"},
	} {
		conn := nodeAccessFindConnection(t, e, want.entryID, want.username, true)
		route := mustMap(t, conn["route"], "connection.route")
		if route["node_key"] != keyE3 {
			t.Fatalf("direct fallback route node_key = %v, want %s", route["node_key"], keyE3)
		}
		// The discovered managed chain selects its unmeasured direct candidate
		// (one hop to E3); the actual listener is still E3's slow direct exit.
		if hops := nodeAccessStrings(t, route["hops"], "route.hops"); !sameStrings(hops, e3InitHops) {
			t.Fatalf("direct fallback route hops = %v, want %v", hops, e3InitHops)
		}
		if _, has := route["path_key"]; has {
			t.Fatalf("route must not expose path_key: %v", route)
		}
		if _, has := route["chain_id"]; has {
			t.Fatalf("route must not expose chain_id: %v", route)
		}
		if e3InitTag != "n:"+keyE3 {
			t.Fatalf("expected initial content tag literal n:%s, got %s", keyE3, e3InitTag)
		}
		if route["tag"] != e3InitTag {
			t.Fatalf("direct fallback route tag = %v, want %s", route["tag"], e3InitTag)
		}
		if conn["host"] != "127.0.0.1" || int64(mustNumber(t, conn["port"], "connection.port")) != int64(targetPort) {
			t.Fatalf("connection target = %v:%v, want 127.0.0.1:%d", conn["host"], conn["port"], targetPort)
		}
	}

	// --- Reconcile #2: runtime demand was recorded but E3 already had a chain
	sync2, err := stack.app.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("NodeAccess.Reconcile #2: %v", err)
	}
	if len(sync2.Created) != 0 || sync2.Managed != 4 {
		t.Fatalf("reconcile #2 = created %v managed %d, want no new chain (E3 discovered before traffic)", sync2.Created, sync2.Managed)
	}
	managedChains = nodeAccessListLandings(t, e)
	if len(managedChains) != 4 {
		t.Fatalf("managed chains after reconcile #2 = %d, want 4: %v", len(managedChains), managedChains)
	}
	managedE3 = nodeAccessLandingByKey(t, managedChains, keyE3)
	nodeAccessAssertManagedChain(t, managedE3, keyE3)

	// Isolated full comparisons discover the working detour even when the
	// landing's direct node health is down. No tier worker is needed.
	e.probeNode(keyA, "e2e-na-relay-seed-a")
	e.probeNode(keyE3, "e2e-na-relay-seed-e3")
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	stop := startE2ERelayScans(t, ctx, stack)
	waitE2ERelayOptimized(t, ctx, stack, keyE1, keyE2, keyE3)
	stop()
	// Evaluate the completed generation through the app's ordinary health
	// publication path. The initial push can precede a debounced engine swap.
	if err := stack.app.Catalog.PushHealth(ctx); err != nil {
		t.Fatal(err)
	}
	accessE1, accessE2, accessE3 := nodeAccessGet(t, e, keyE1), nodeAccessGet(t, e, keyE2), nodeAccessGet(t, e, keyE3)
	managedTransitTag := map[string]string{}
	for _, key := range []string{keyE1, keyE2, keyE3} {
		_, managedTransitTag[key] = nodeAccessAssertManagedCandidates(t, e.listAccessCandidates(key), key, keyA)
	}
	if latencyHits.Load() == 0 {
		t.Fatalf("managed candidate probes never reached the target /generate_204")
	}

	// Every managed selection transition is observable as a
	// node.access_path_switched event that names the fixed landing and the
	// full selected path.
	for _, landing := range []string{keyE1, keyE2, keyE3} {
		switches := chainSwitchEvents(t, e, landing)
		if len(switches) == 0 {
			t.Fatalf("no node.access_path_switched event for landing %s", landing)
		}
		for _, sw := range switches {
			for _, forbidden := range []string{"managed", "chain_id"} {
				if _, has := sw[forbidden]; has {
					t.Fatalf("switch event must not carry %s: %v", forbidden, sw)
				}
			}
			newTag, isStr := sw["new_tag"].(string)
			if !isStr {
				t.Fatalf("switch event new_tag must be a string: %v", sw)
			}
			newHopsList := nodeAccessStrings(t, sw["new_hops"], "event.new_hops")
			if len(newHopsList) == 0 {
				if newTag != "" {
					t.Fatalf("switch event with empty new_hops must have empty new_tag: %v", sw)
				}
			} else {
				nk := make([]domain.NodeKey, len(newHopsList))
				for i, h := range newHopsList {
					nk[i] = domain.NodeKey(h)
				}
				if newTag != domain.PathTerminalTag(nk) || (!strings.HasPrefix(newTag, "p:") && !strings.HasPrefix(newTag, "n:")) {
					t.Fatalf("switch event new_tag %q != content tag of new_hops %v", newTag, newHopsList)
				}
			}
			if sw["landing_node_key"] != landing {
				t.Fatalf("switch event landing = %v, want %s", sw["landing_node_key"], landing)
			}
			if hops := nodeAccessStrings(t, sw["new_hops"], "event.new_hops"); len(hops) > 0 && hops[len(hops)-1] != landing {
				t.Fatalf("landing %s switch event new_hops = %v, want last hop %s", landing, hops, landing)
			}
		}
		last := switches[len(switches)-1]
		if hops := nodeAccessStrings(t, last["new_hops"], "last switch new_hops"); !sameStrings(hops, []string{keyA, landing}) {
			t.Fatalf("landing %s last switch new_hops = %v, want [%s %s]", landing, hops, keyA, landing)
		}
		wantTag := managedTransitTag[landing]
		if wantTag != "p:"+keyA+"/"+landing {
			t.Fatalf("landing %s managed transit candidate tag = %q, want literal p:%s/%s", landing, wantTag, keyA, landing)
		}
		if last["new_tag"] != wantTag {
			t.Fatalf("landing %s last switch new_tag = %v, want managed candidate tag %s", landing, last["new_tag"], wantTag)
		}
	}

	// =======================================================================
	// Real forwarding through the managed paths, with route/access checks.
	// =======================================================================

	// --- node-bound alice → E1: direct unreachable, transit A→E1 works -----
	e1Tag, e1Hops := nodeAccessExpectedRoute(t, accessE1)
	if !sameStrings(e1Hops, []string{keyA, keyE1}) {
		t.Fatalf("E1 current hops = %v, want [%s %s]", e1Hops, keyA, keyE1)
	}
	echoBefore = echoHits.Load()
	aBefore = upA.connects.Load()
	e1Before := upE1.connects.Load()
	e2Before := upE2.connects.Load()
	aTargetE1Before := upA.targetCount(upE1Direct.addr)
	aTargetE2Before := upA.targetCount(upE2Direct.addr)

	if body := httpConnectGetBasicAuth(t, specifyProxy, "127.0.0.1", targetPort, "alice", alicePass); !strings.Contains(body, "echo-ok") {
		t.Fatalf("alice traffic via E1 did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+1 {
		t.Fatalf("target echo hits after alice = %d, want %d", got, echoBefore+1)
	}
	if got := upA.connects.Load(); got != aBefore+1 {
		t.Fatalf("transit A connects after alice = %d, want %d", got, aBefore+1)
	}
	if got := upA.targetCount(upE1Direct.addr); got != aTargetE1Before+1 {
		t.Fatalf("A CONNECT targets for E1 configured address = %d, want %d", got, aTargetE1Before+1)
	}
	if got := upA.targetCount(upE2Direct.addr); got != aTargetE2Before {
		t.Fatalf("alice traffic made A CONNECT to E2's address: %d -> %d", aTargetE2Before, got)
	}
	if got := upE1.connects.Load(); got != e1Before+1 {
		t.Fatalf("E1 real exit connects after alice = %d, want %d", got, e1Before+1)
	}
	if got := upE2.connects.Load(); got != e2Before {
		t.Fatalf("alice traffic reached E2: %d -> %d", e2Before, got)
	}
	aliceConn := nodeAccessFindConnection(t, e, specifyID, "alice", true)
	nodeAccessAssertRoute(t, aliceConn, nodeAccessRouteWant{
		entryID:  specifyID,
		username: "alice",
		managed:  true,
		nodeKey:  keyE1,
		hops:     []string{keyA, keyE1},
		tag:      e1Tag,
	})
	accessE1 = nodeAccessGet(t, e, keyE1)
	current, direct, _ := nodeAccessAssertCommonView(t, accessE1, keyE1, keyA)
	if current["tag"] != e1Tag || current["tag"] != "p:"+keyA+"/"+keyE1 {
		t.Fatalf("E1 access current.tag = %v, want literal p:%s/%s", current["tag"], keyA, keyE1)
	}
	if direct != nil {
		t.Fatalf("E1 direct = %v, want null", direct)
	}
	if detail := mustString(t, accessE1["detail"], "E1 detail"); !strings.Contains(detail, "中转") {
		t.Fatalf("E1 detail = %q, want transit explanation", detail)
	}

	// --- node-bound bob → E2: same landing-isolation check ------------------
	e2Tag, e2Hops := nodeAccessExpectedRoute(t, accessE2)
	if !sameStrings(e2Hops, []string{keyA, keyE2}) {
		t.Fatalf("E2 current hops = %v, want [%s %s]", e2Hops, keyA, keyE2)
	}
	echoBefore = echoHits.Load()
	aBefore = upA.connects.Load()
	e1Before = upE1.connects.Load()
	e2Before = upE2.connects.Load()
	aTargetE1Before = upA.targetCount(upE1Direct.addr)
	aTargetE2Before = upA.targetCount(upE2Direct.addr)

	if body := httpConnectGetBasicAuth(t, specifyProxy, "127.0.0.1", targetPort, "bob", bobPass); !strings.Contains(body, "echo-ok") {
		t.Fatalf("bob traffic via E2 did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+1 {
		t.Fatalf("target echo hits after bob = %d, want %d", got, echoBefore+1)
	}
	if got := upA.connects.Load(); got != aBefore+1 {
		t.Fatalf("transit A connects after bob = %d, want %d", got, aBefore+1)
	}
	if got := upA.targetCount(upE2Direct.addr); got != aTargetE2Before+1 {
		t.Fatalf("A CONNECT targets for E2 configured address = %d, want %d", got, aTargetE2Before+1)
	}
	if got := upA.targetCount(upE1Direct.addr); got != aTargetE1Before {
		t.Fatalf("bob traffic made A CONNECT to E1's address: %d -> %d", aTargetE1Before, got)
	}
	if got := upE2.connects.Load(); got != e2Before+1 {
		t.Fatalf("E2 real exit connects after bob = %d, want %d", got, e2Before+1)
	}
	if got := upE1.connects.Load(); got != e1Before {
		t.Fatalf("bob traffic reached E1: %d -> %d", e1Before, got)
	}
	bobConn := nodeAccessFindConnection(t, e, specifyID, "bob", true)
	nodeAccessAssertRoute(t, bobConn, nodeAccessRouteWant{
		entryID:  specifyID,
		username: "bob",
		managed:  true,
		nodeKey:  keyE2,
		hops:     []string{keyA, keyE2},
		tag:      e2Tag,
	})
	if aliceRoute, bobRoute := mustMap(t, aliceConn["route"], "alice route"), mustMap(t, bobConn["route"], "bob route"); aliceRoute["node_key"] == bobRoute["node_key"] {
		t.Fatalf("alice and bob routed to the same landing: %v / %v", aliceRoute, bobRoute)
	}
	accessE2 = nodeAccessGet(t, e, keyE2)
	current, direct, _ = nodeAccessAssertCommonView(t, accessE2, keyE2, keyA)
	if current["tag"] != e2Tag || current["tag"] != "p:"+keyA+"/"+keyE2 {
		t.Fatalf("E2 access current.tag = %v, want literal p:%s/%s", current["tag"], keyA, keyE2)
	}
	if direct != nil {
		t.Fatalf("E2 direct = %v, want null", direct)
	}

	// --- random → E3: managed path A→E3, direct slow but measurable --------
	e3Tag, e3Hops := nodeAccessExpectedRoute(t, accessE3)
	if !sameStrings(e3Hops, []string{keyA, keyE3}) {
		t.Fatalf("E3 current hops = %v, want [%s %s]", e3Hops, keyA, keyE3)
	}
	echoBefore = echoHits.Load()
	aBefore = upA.connects.Load()
	e3DirectBefore = upE3Direct.connects.Load()
	e3FastBefore = upE3Fast.connects.Load()
	aTargetE3Before := upA.targetCount(upE3Direct.addr)

	if body := httpConnectGet(t, randomProxy, "127.0.0.1", targetPort); !strings.Contains(body, "echo-ok") {
		t.Fatalf("random managed traffic via E3 did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+1 {
		t.Fatalf("target echo hits after random managed traffic = %d, want %d", got, echoBefore+1)
	}
	if got := upA.connects.Load(); got != aBefore+1 {
		t.Fatalf("transit A connects after random managed traffic = %d, want %d", got, aBefore+1)
	}
	if got := upA.targetCount(upE3Direct.addr); got != aTargetE3Before+1 {
		t.Fatalf("A CONNECT targets for E3 configured address = %d, want %d", got, aTargetE3Before+1)
	}
	if got := upE3Fast.connects.Load(); got != e3FastBefore+1 {
		t.Fatalf("E3 fast exit connects after random managed traffic = %d, want %d", got, e3FastBefore+1)
	}
	if got := upE3Direct.connects.Load(); got != e3DirectBefore {
		t.Fatalf("random managed traffic still used the slow direct E3 listener: %d -> %d", e3DirectBefore, got)
	}
	randomConn := nodeAccessFindConnection(t, e, randomID, "", true)
	nodeAccessAssertRoute(t, randomConn, nodeAccessRouteWant{
		entryID:  randomID,
		username: "",
		managed:  true,
		nodeKey:  keyE3,
		hops:     []string{keyA, keyE3},
		tag:      e3Tag,
	})
	accessE3 = nodeAccessGet(t, e, keyE3)
	current, direct, _ = nodeAccessAssertCommonView(t, accessE3, keyE3, keyA)
	if direct != nil {
		t.Fatalf("E3 direct = %v, want null", direct)
	}
	currentMS := mustNumber(t, current["latency_ms"], "E3 current.latency_ms")
	transitBest := mustNumber(t, accessE3["transit_best_ms"], "E3 transit_best_ms")
	if transitBest != currentMS {
		t.Fatalf("E3 transit_best_ms = %v, want current path latency %v", transitBest, currentMS)
	}
	if detail := mustString(t, accessE3["detail"], "E3 detail"); !strings.Contains(detail, "中转") {
		t.Fatalf("E3 detail = %q, want transit explanation", detail)
	}

	// --- sticky → E3: same landing, same managed path ----------------------
	echoBefore = echoHits.Load()
	aBefore = upA.connects.Load()
	e3DirectBefore = upE3Direct.connects.Load()
	e3FastBefore = upE3Fast.connects.Load()
	if body := httpConnectGetBasicAuth(t, stickyProxy, "127.0.0.1", targetPort, "sticky-user", stickyPass); !strings.Contains(body, "echo-ok") {
		t.Fatalf("sticky managed traffic via E3 did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+1 {
		t.Fatalf("target echo hits after sticky managed traffic = %d, want %d", got, echoBefore+1)
	}
	if got := upA.connects.Load(); got != aBefore+1 {
		t.Fatalf("transit A connects after sticky managed traffic = %d, want %d", got, aBefore+1)
	}
	if got := upE3Fast.connects.Load(); got != e3FastBefore+1 {
		t.Fatalf("E3 fast exit connects after sticky managed traffic = %d, want %d", got, e3FastBefore+1)
	}
	if got := upE3Direct.connects.Load(); got != e3DirectBefore {
		t.Fatalf("sticky managed traffic still used the slow direct E3 listener: %d -> %d", e3DirectBefore, got)
	}
	stickyConn := nodeAccessFindConnection(t, e, stickyID, "sticky-user", true)
	nodeAccessAssertRoute(t, stickyConn, nodeAccessRouteWant{
		entryID:  stickyID,
		username: "sticky-user",
		managed:  true,
		nodeKey:  keyE3,
		hops:     []string{keyA, keyE3},
		tag:      e3Tag,
	})

	// The chain management API is gone: every /chains route must be absent.
	if resp, body := e.do(http.MethodGet, "/api/v1/chains", nil, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /api/v1/chains = %d, want 404: %s", resp.StatusCode, body)
	}
	if resp, body := e.do(http.MethodPatch, "/api/v1/chains/1", map[string]any{"name": "x"}, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("PATCH /api/v1/chains/1 = %d, want 404: %s", resp.StatusCode, body)
	}

	// The winning transit sample is written to node health on success: after
	// relay optimization every landing is healthy with the transit latency.
	for _, key := range []string{keyE1, keyE2, keyE3} {
		if state := nodeHealthState(t, e, key, clock.Now()); state != "healthy" {
			t.Fatalf("%s node health after the winning transit probe = %q, want healthy", key, state)
		}
	}

	// The transit node is also an eligible landing: background discovery gives
	// it a chain and measures its own candidates, but no traffic demanded it and
	// its direct path stays selected (no fabricated transit win).
	accessA := nodeAccessGet(t, e, keyA)
	if accessA["demand"] != false || accessA["managed"] != true {
		t.Fatalf("transit node A access = demand %v managed %v, want false/true (background discovery only)",
			accessA["demand"], accessA["managed"])
	}
	curA := mustMap(t, accessA["current"], "transit A current")
	if hops := nodeAccessStrings(t, curA["hops"], "transit A current.hops"); !sameStrings(hops, []string{keyA}) {
		t.Fatalf("transit node A current hops = %v, want direct [%s]", hops, keyA)
	}
	if cands := nodeAccessMapItems(t, accessA["candidates"], "transit A candidates"); len(cands) != 1 {
		t.Fatalf("transit node A access candidates = %d, want the single materialized path", len(cands))
	}

	accessE3After := nodeAccessGet(t, e, keyE3)

	// Evidence summary for the acceptance record.
	logRoute := func(name string, conn map[string]any) {
		r := mustMap(t, conn["route"], "route "+name)
		t.Logf("%s route: node_key=%v managed=%v hops=%v tag=%v",
			name, r["node_key"], r["managed"], r["hops"], r["tag"])
	}
	logRoute("alice", aliceConn)
	logRoute("bob", bobConn)
	logRoute("random", randomConn)
	logRoute("sticky", stickyConn)
	t.Logf("upstream connects: A=%d E1=%d E2=%d E3-direct=%d E3-fast=%d target-echo-hits=%d",
		upA.connects.Load(), upE1.connects.Load(), upE2.connects.Load(), upE3Direct.connects.Load(), upE3Fast.connects.Load(), echoHits.Load())
	t.Logf("access: E1 state=%v reason=%v gain=%v | E2 state=%v reason=%v gain=%v | E3 state=%v reason=%v gain=%v",
		accessE1["state"], accessE1["reason_code"], accessE1["gain_ms"],
		accessE2["state"], accessE2["reason_code"], accessE2["gain_ms"],
		accessE3After["state"], accessE3After["reason_code"], accessE3After["gain_ms"])
}

// nodeAccessReveal reveals the generated password of one account.
func nodeAccessReveal(t *testing.T, e *env, entryID, accountID int64) (username, password string) {
	t.Helper()
	sec := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts/%d/reveal", entryID, accountID), nil, nil, http.StatusOK)
	return mustString(t, sec["username"], "revealed username"), mustString(t, sec["password"], "revealed password")
}

// nodeAccessGet reads GET /api/v1/nodes/{key}/access.
func nodeAccessGet(t *testing.T, e *env, key string) map[string]any {
	t.Helper()
	return e.doOK(http.MethodGet, "/api/v1/nodes/"+key+"/access", nil, nil, http.StatusOK)
}

// nodeAccessPathIs reports whether the current path is [transit, landing].
func nodeAccessPathIs(view map[string]any, transit, landing string) bool {
	cur, _ := view["current"].(map[string]any)
	if cur == nil {
		return false
	}
	hops, _ := cur["hops"].([]any)
	return len(hops) == 2 && hops[0] == transit && hops[1] == landing
}

// nodeAccessExpectedRoute derives the route a managed connection must carry
// from the access view: the content path tag and full hops of current. It
// cross-checks tag against PathTerminalTag(hops) and against candidate tags.
func nodeAccessExpectedRoute(t *testing.T, view map[string]any) (tag string, hops []string) {
	t.Helper()
	cur := mustMap(t, view["current"], "access.current")
	if _, has := cur["path_key"]; has {
		t.Fatalf("current must not expose path_key: %v", cur)
	}
	tag = mustString(t, cur["tag"], "current.tag")
	hops = nodeAccessStrings(t, cur["hops"], "current.hops")
	keys := make([]domain.NodeKey, len(hops))
	for i, h := range hops {
		keys[i] = domain.NodeKey(h)
	}
	wantTag := domain.PathTerminalTag(keys)
	if tag != wantTag || tag == "" {
		t.Fatalf("current.tag = %q, want content tag %q from hops %v", tag, wantTag, hops)
	}
	for _, c := range nodeAccessMapItems(t, view["candidates"], "access.candidates") {
		if _, has := c["slot"]; has {
			t.Fatalf("access candidate must not expose slot: %v", c)
		}
		if pk, _ := c["tag"].(string); pk == tag {
			return tag, hops
		}
	}
	t.Fatalf("selected tag %s missing from access candidates: %v", tag, view["candidates"])
	return "", nil
}

type nodeAccessRouteWant struct {
	entryID  int64
	username string
	managed  bool
	nodeKey  string
	hops     []string
	tag      string
}

// nodeAccessAssertRoute checks the connection record returned by
// GET /api/v1/connections against the expected route.
func nodeAccessAssertRoute(t *testing.T, conn map[string]any, want nodeAccessRouteWant) {
	t.Helper()
	if int64(mustNumber(t, conn["entry_id"], "connection.entry_id")) != want.entryID {
		t.Fatalf("connection entry_id = %v, want %d", conn["entry_id"], want.entryID)
	}
	if user, _ := conn["username"].(string); user != want.username {
		t.Fatalf("connection username = %q, want %q", user, want.username)
	}
	route := mustMap(t, conn["route"], "connection.route")
	if got, _ := route["managed"].(bool); got != want.managed {
		t.Fatalf("route.managed = %v, want %v (route=%v)", route["managed"], want.managed, route)
	}
	if route["node_key"] != want.nodeKey {
		t.Fatalf("route.node_key = %v, want %s", route["node_key"], want.nodeKey)
	}
	if _, has := route["chain_id"]; has {
		t.Fatalf("route must not expose chain_id: %v", route)
	}
	if _, has := route["path_key"]; has {
		t.Fatalf("route must not expose path_key: %v", route)
	}
	if got := nodeAccessStrings(t, route["hops"], "route.hops"); !sameStrings(got, want.hops) {
		t.Fatalf("route.hops = %v, want %v", got, want.hops)
	}
	if route["tag"] != want.tag {
		t.Fatalf("route.tag = %v, want %s", route["tag"], want.tag)
	}
}

// nodeAccessAssertManagedChain checks the fixed lightweight NodeAccessLanding
// shape: the aggregate health field is gone; path samples live on the paths.
func nodeAccessAssertManagedChain(t *testing.T, chain map[string]any, landing string) {
	t.Helper()
	wantKeys := map[string]bool{"landing_node_key": true, "hops": true, "paths_updated_at": true, "revision": true}
	if len(chain) != len(wantKeys) {
		t.Fatalf("landing object field count = %d (%v), want 4 fields", len(chain), chain)
	}
	for k := range chain {
		if !wantKeys[k] {
			t.Fatalf("landing object has unexpected key %q: %v", k, chain)
		}
	}
	for _, field := range []string{"id", "name", "mode", "enabled", "managed", "chain_id", "candidates_updated_at", "candidates", "filter", "min_hops", "max_hops", "candidate_limit", "probe_url"} {
		if _, has := chain[field]; has {
			t.Fatalf("landing object must not expose %q: %v", field, chain)
		}
	}
	if chain["landing_node_key"] != landing {
		t.Fatalf("landing node_key = %v, want %s", chain["landing_node_key"], landing)
	}
	if rev := mustString(t, chain["revision"], "landing revision"); rev == "" {
		t.Fatalf("landing revision must be non-empty: %v", chain)
	}
	if _, has := chain["health"]; has {
		t.Fatalf("landing object must not expose the removed aggregate health: %v", chain)
	}
}

// nodeAccessAssertManagedCandidates checks the post-scan candidate set in the
// single-path model: exactly the one winning transit path is materialized (the
// direct baseline is no longer retained as a second candidate).
func nodeAccessAssertManagedCandidates(t *testing.T, cands []map[string]any, landing, transit string) (directTag, transitTag string) {
	t.Helper()
	directTag = "n:" + landing
	if len(cands) != 1 {
		t.Fatalf("landing %s candidates = %d, want the single winning path: %v", landing, len(cands), cands)
	}
	c := cands[0]
	if c["active"] != true || c["selected"] != true {
		t.Fatalf("managed candidate active/selected = %v/%v, want true/true: %v", c["active"], c["selected"], c)
	}
	hops := nodeAccessStrings(t, c["hops"], "candidate.hops")
	if len(hops) < 2 || len(hops) > 3 || hops[len(hops)-1] != landing {
		t.Fatalf("managed candidate hops = %v, want 2..3 hops ending at %s", hops, landing)
	}
	for i, h := range hops[:len(hops)-1] {
		if h == landing {
			t.Fatalf("managed candidate prefix contains landing: %v", hops)
		}
		for _, other := range hops[:i] {
			if other == h {
				t.Fatalf("managed candidate repeats hop %s: %v", h, hops)
			}
		}
	}
	if prefix := nodeAccessStrings(t, c["prefix"], "candidate.prefix"); !sameStrings(prefix, hops[:len(hops)-1]) {
		t.Fatalf("managed candidate prefix = %v, want %v", prefix, hops[:len(hops)-1])
	}
	for _, forbidden := range []string{"path_key", "chain_id", "slot", "health", "state", "stale", "sample_count", "success_count", "ewma_ms"} {
		if _, has := c[forbidden]; has {
			t.Fatalf("candidate must not expose %q: %v", forbidden, c)
		}
	}
	pathTag := mustString(t, c["tag"], "candidate.tag")
	if pathTag != transitTagOf(hops) {
		t.Fatalf("candidate tag = %q, want PathTerminalTag(hops) %q", pathTag, transitTagOf(hops))
	}
	if _, ok := c["latency_ms"].(float64); !ok {
		t.Fatalf("candidate latency_ms = %v, want a measured number", c["latency_ms"])
	}
	if c["checked_at"] == nil {
		t.Fatalf("candidate checked_at missing: %v", c)
	}
	transitTag = pathTag
	if transitTag != "p:"+transit+"/"+landing {
		t.Fatalf("transit tag = %q, want literal p:%s/%s", transitTag, transit, landing)
	}
	return directTag, transitTag
}

// transitTagOf derives the content tag from a JSON hop list.
func transitTagOf(hops []string) string {
	keys := make([]domain.NodeKey, len(hops))
	for i, h := range hops {
		keys[i] = domain.NodeKey(h)
	}
	return domain.PathTerminalTag(keys)
}

// nodeAccessAssertCommonView validates the fields shared by every optimized
// node-access view in the single-path model: the current path is the single
// materialized transit path, the direct baseline is no longer retained (null),
// and the reason is primary_retained. It returns the current path, the (nil)
// direct baseline and the candidate list.
func nodeAccessAssertCommonView(t *testing.T, view map[string]any, landing string, transit string) (current, direct map[string]any, candidates []map[string]any) {
	t.Helper()
	if view["node_key"] != landing {
		t.Fatalf("access node_key = %v, want %s", view["node_key"], landing)
	}
	if view["state"] != "optimized" {
		t.Fatalf("access state = %v, want optimized: %v", view["state"], view)
	}
	if view["reason_code"] != "primary_retained" {
		t.Fatalf("access reason_code = %v, want primary_retained (the single path is kept)", view["reason_code"])
	}
	if view["demand"] != true {
		t.Fatalf("access demand = %v, want true", view["demand"])
	}
	if view["managed"] != true {
		t.Fatalf("access managed = %v, want true", view["managed"])
	}
	for _, forbidden := range []string{"chain_id", "chain_enabled", "candidates_updated_at"} {
		if _, has := view[forbidden]; has {
			t.Fatalf("access view must not expose %q: %v", forbidden, view)
		}
	}
	if view["paths_updated_at"] == nil {
		t.Fatalf("access missing paths_updated_at: %v", view)
	}
	if view["measured_at"] == nil {
		t.Fatalf("access missing measured_at: %v", view)
	}
	if detail := mustString(t, view["detail"], "access.detail"); detail == "" {
		t.Fatalf("access detail is empty")
	}
	if view["gain_ms"] != nil || view["gain_percent"] != nil {
		t.Fatalf("access gain = %v/%v, want null/null (no separate direct baseline is retained)", view["gain_ms"], view["gain_percent"])
	}
	if view["stale"] != false {
		t.Fatalf("access stale = %v, want false (samples never expire by age)", view["stale"])
	}
	if transitBest := mustNumber(t, view["transit_best_ms"], "access.transit_best_ms"); transitBest <= 0 {
		t.Fatalf("access transit_best_ms = %v, want > 0", transitBest)
	}
	if got := mustNumber(t, view["transit_measured"], "access.transit_measured"); got != 1 {
		t.Fatalf("access transit_measured = %v, want 1 (single measured transit path)", got)
	}

	// The single path is the chosen transit path; the direct baseline is the
	// removed comparison field and is null.
	if raw, has := view["direct"]; has && raw != nil {
		t.Fatalf("access direct = %v, want null (only the current path is materialized)", raw)
	}
	direct = nil
	current = mustMap(t, view["current"], "access.current")
	if current["selected"] != true || current["direct"] != false {
		t.Fatalf("current selected/direct = %v/%v, want true/false", current["selected"], current["direct"])
	}
	hops := nodeAccessStrings(t, current["hops"], "current.hops")
	if !sameStrings(hops, []string{transit, landing}) {
		t.Fatalf("current hops = %v, want [%s %s]", hops, transit, landing)
	}
	if prefix := nodeAccessStrings(t, current["prefix"], "current.prefix"); !sameStrings(prefix, []string{transit}) {
		t.Fatalf("current prefix = %v, want [%s]", prefix, transit)
	}
	if current["tag"] != "p:"+transit+"/"+landing {
		t.Fatalf("current.tag = %v, want literal p:%s/%s", current["tag"], transit, landing)
	}
	for _, forbidden := range []string{"state", "stale", "sample_count", "success_count", "ewma_ms", "path_key"} {
		if _, has := current[forbidden]; has {
			t.Fatalf("current must not expose %q: %v", forbidden, current)
		}
	}
	if ms, ok := current["latency_ms"].(float64); !ok || ms <= 0 {
		t.Fatalf("current.latency_ms = %v, want a measured positive number", current["latency_ms"])
	}
	if current["checked_at"] == nil {
		t.Fatalf("current missing checked_at: %v", current)
	}

	candidates = nodeAccessMapItems(t, view["candidates"], "access.candidates")
	if len(candidates) != 1 {
		t.Fatalf("access candidates = %d, want the single materialized path: %v", len(candidates), candidates)
	}
	selectedCount := 0
	selectedPath := ""
	for _, c := range candidates {
		if c["active"] != true || c["selected"] != true {
			t.Fatalf("access candidate active/selected = %v/%v, want true/true: %v", c["active"], c["selected"], c)
		}
		chops := nodeAccessStrings(t, c["hops"], "candidate.hops")
		if len(chops) < 2 || len(chops) > 3 || chops[len(chops)-1] != landing {
			t.Fatalf("access candidate hops = %v, want 2..3 hops ending at %s", chops, landing)
		}
		cprefix := nodeAccessStrings(t, c["prefix"], "candidate.prefix")
		if !sameStrings(cprefix, chops[:len(chops)-1]) {
			t.Fatalf("access candidate prefix = %v, want %v", cprefix, chops[:len(chops)-1])
		}
		for _, forbidden := range []string{"slot", "path_key", "chain_id", "health", "state", "stale", "sample_count", "success_count", "ewma_ms"} {
			if _, has := c[forbidden]; has {
				t.Fatalf("access candidate must not expose %s: %v", forbidden, c)
			}
		}
		if c["selected"] == true {
			selectedCount++
			selectedPath = mustString(t, c["tag"], "candidate.tag")
		}
	}
	if selectedCount != 1 || selectedPath != mustString(t, current["tag"], "current.tag") {
		t.Fatalf("selected candidates = %d (%q), want exactly current tag %v", selectedCount, selectedPath, current["tag"])
	}
	if mustString(t, current["tag"], "current.tag") != "p:"+transit+"/"+landing {
		t.Fatalf("current.tag = %v, want literal p:%s/%s", current["tag"], transit, landing)
	}
	return current, direct, candidates
}

func sameNodeKeySet(keys []domain.NodeKey, want ...string) bool {
	if len(keys) != len(want) {
		return false
	}
	set := make(map[string]bool, len(keys))
	for _, k := range keys {
		set[string(k)] = true
	}
	for _, k := range want {
		if !set[k] {
			return false
		}
	}
	return true
}
