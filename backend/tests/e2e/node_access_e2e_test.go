//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"math"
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
//   - Only ordinary ports (random, sticky, specify node target) and four nodes
//     are created; the test never creates a chain in the "from zero" phase.
//   - Nodes: transit A, landings E1/E2 whose configured address is unreachable
//     on the direct path, and landing E3 whose configured address is reachable
//     but slow. Transit A rewrites the configured address of each landing to
//     the real exit listener, so a landing is reachable only through A.
//   - E1/E2 direct node probes fail three times (node health down, tier T3);
//     their managed chains must still be explored and must recover the landing
//     through an independent end-to-end transit sample.
//   - specify accounts alice→E1 and bob→E2 must never cross landings.
//   - random/sticky ports filter to E3: their first traffic goes direct, the
//     runtime records landing demand, Reconcile creates E3's managed chain,
//     probes select A→E3, and later traffic uses the managed path.
//   - Real traffic is verified against the instrumented SOCKS upstreams, the
//     target HTTP server, GET /api/v1/connections route fields and
//     GET /api/v1/nodes/{key}/access.
//   - Explicit fixed and node chains keep their own semantics: they are never
//     replaced by the managed chain of the same landing.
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

	// Direct-path addresses of E1/E2 accept TCP but close immediately, so no
	// SOCKS5 handshake can complete: the direct [E] candidate always fails.
	rejectE1 := newRejectTCPServer(t)
	rejectE2 := newRejectTCPServer(t)

	// Real exit listeners. E1/E2 are only reachable through A's rewrite; E3's
	// configured direct listener is slow while the transit reaches the fast one.
	upE1 := newRewriteSOCKSServer(t, nil, 0)
	upE2 := newRewriteSOCKSServer(t, nil, 0)
	upE3Direct := newRewriteSOCKSServer(t, nil, nodeAccessDirectDelay)
	upE3Fast := newRewriteSOCKSServer(t, nil, 0)
	upA := newRewriteSOCKSServer(t, map[string]string{
		rejectE1.addr:   upE1.addr,
		rejectE2.addr:   upE2.addr,
		upE3Direct.addr: upE3Fast.addr,
	}, 0)

	fixture := "proxies:\n" +
		proxyYAML("e2e-na-transit-a", upA.addr) +
		proxyYAML("e2e-na-landing-e1", rejectE1.addr) +
		proxyYAML("e2e-na-landing-e2", rejectE2.addr) +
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

	// Manual clock drives probe due/slot scheduling, the runtime selection
	// dwell/cooldown and the landing-demand TTL. Nothing sleeps for real time.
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
		"mode":     "random",
		"strategy": "rotate",
		"filter":   map[string]any{"tags": []string{"landing-e3"}},
	}, nil, http.StatusCreated)
	randomID := int64(mustNumber(t, randomEntry["id"], "random entry id"))

	stickyPort := freePort(t)
	stickyEntry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":   "e2e-na-sticky",
		"port":   stickyPort,
		"mode":   "sticky",
		"filter": map[string]any{"tags": []string{"landing-e3"}},
	}, nil, http.StatusCreated)
	stickyID := int64(mustNumber(t, stickyEntry["id"], "sticky entry id"))
	stickyAcc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", stickyID), map[string]any{
		"username": "sticky-user",
	}, nil, http.StatusCreated)
	stickyAccID := int64(mustNumber(t, stickyAcc["id"], "sticky account id"))
	_, stickyPass := nodeAccessReveal(t, e, stickyID, stickyAccID)

	// Bind the specify accounts while E1/E2 are still healthy; the direct
	// path fails only after the existing bindings are in place. New manual
	// bindings now go through the port's candidate admission gate.
	seededAt := clock.Now()
	for _, key := range []string{keyE1, keyE2} {
		if _, err := stack.store.UpdateNodeHealth(ctx, domain.NodeKey(key), func(h *domain.Health) error {
			latency := int64(180)
			h.LatencyMS = &latency
			h.CheckedAt = &seededAt
			h.State = domain.HealthHealthy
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
		"mode": "specify",
	}, nil, http.StatusCreated)
	specifyID := int64(mustNumber(t, specifyEntry["id"], "specify entry id"))
	aliceAcc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", specifyID), map[string]any{
		"username": "alice",
		"target":   map[string]any{"kind": "node", "node_key": keyE1},
	}, nil, http.StatusCreated)
	aliceAccID := int64(mustNumber(t, aliceAcc["id"], "alice account id"))
	_, alicePass := nodeAccessReveal(t, e, specifyID, aliceAccID)
	bobAcc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", specifyID), map[string]any{
		"username": "bob",
		"target":   map[string]any{"kind": "node", "node_key": keyE2},
	}, nil, http.StatusCreated)
	bobAccID := int64(mustNumber(t, bobAcc["id"], "bob account id"))
	_, bobPass := nodeAccessReveal(t, e, specifyID, bobAccID)

	nodeAccessWaitEntryRunning(t, e, randomID)
	nodeAccessWaitEntryRunning(t, e, stickyID)
	nodeAccessWaitEntryRunning(t, e, specifyID)

	randomProxy := net.JoinHostPort("127.0.0.1", strconv.Itoa(randomPort))
	stickyProxy := net.JoinHostPort("127.0.0.1", strconv.Itoa(stickyPort))
	specifyProxy := net.JoinHostPort("127.0.0.1", strconv.Itoa(specifyPort))

	baseEngine := e.waitEngineReady("")
	baseHash := mustString(t, baseEngine["hash"], "engine.hash")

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
	if len(discovery.Created) > 0 || len(discovery.Removed) > 0 {
		// The explicit pass changed the policy after baseEngine was captured;
		// wait for that rebuild to load the new managed candidates.
		e.waitEngineReady(baseHash)
	}
	if got := nodeAccessListChains(t, e, false); len(got) != 0 {
		t.Fatalf("managed chains leaked into the default chain list: %v", got)
	}
	managedChains := nodeAccessListChains(t, e, true)
	if len(managedChains) != 4 {
		t.Fatalf("managed chains after all-eligible discovery = %d, want 4: %v", len(managedChains), managedChains)
	}
	for _, key := range []string{keyA, keyE1, keyE2, keyE3} {
		if chain := nodeAccessChainByLanding(t, managedChains, key); chain == nil {
			t.Fatalf("managed chain for eligible landing %s missing: %v", key, managedChains)
		}
	}
	managedE1 := nodeAccessChainByLanding(t, managedChains, keyE1)
	managedE2 := nodeAccessChainByLanding(t, managedChains, keyE2)
	managedE3 := nodeAccessChainByLanding(t, managedChains, keyE3)
	chainE1ID := int64(mustNumber(t, managedE1["id"], "managed E1 chain id"))
	chainE2ID := int64(mustNumber(t, managedE2["id"], "managed E2 chain id"))
	chainE3ID := int64(mustNumber(t, managedE3["id"], "managed E3 chain id"))
	nodeAccessAssertManagedChain(t, managedE1, keyE1)
	nodeAccessAssertManagedChain(t, managedE2, keyE2)
	nodeAccessAssertManagedChain(t, managedE3, keyE3)
	nodeAccessAssertManagedCandidates(t, e.listCandidates(chainE1ID), keyE1, keyA)
	nodeAccessAssertManagedCandidates(t, e.listCandidates(chainE2ID), keyE2, keyA)
	nodeAccessAssertManagedCandidates(t, e.listCandidates(chainE3ID), keyE3, keyA)

	// --- simulate a dead direct path: E1/E2 node health goes down ----------
	// A landing whose direct probe is down must still be optimized through
	// transit; this is the "direct timeout but transit succeeds" case.
	for i := 0; i < 3; i++ {
		e.probeNode(keyE1, fmt.Sprintf("e2e-na-e1-node-probe-%d", i))
		e.probeNode(keyE2, fmt.Sprintf("e2e-na-e2-node-probe-%d", i))
	}
	if state := nodeHealthState(t, e, keyE1); state != "down" {
		t.Fatalf("E1 node health after three failed direct probes = %q, want down", state)
	}
	if state := nodeHealthState(t, e, keyE2); state != "down" {
		t.Fatalf("E2 node health after three failed direct probes = %q, want down", state)
	}
	if state := nodeHealthState(t, e, keyE3); state == "down" {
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

	// --- random + sticky first traffic: direct fallback to E3 --------------
	// E3 has a discovered chain but no measured candidate yet, so the ordinary
	// landing decision falls back to direct and records runtime demand for it.
	accessE3Initial := nodeAccessGet(t, e, keyE3)
	e3InitPath, e3InitHops, _, e3InitTag := nodeAccessExpectedRoute(t, accessE3Initial, chainE3ID)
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
		if pk, _ := route["path_key"].(string); pk != e3InitPath {
			t.Fatalf("direct fallback route path_key = %q, want %q", pk, e3InitPath)
		}
		if route["chain_id"] == nil || int64(mustNumber(t, route["chain_id"], "route.chain_id")) != chainE3ID {
			t.Fatalf("direct fallback route chain_id = %v, want %d", route["chain_id"], chainE3ID)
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
	engineE3 := e.waitEngineReady("")

	managedChains = nodeAccessListChains(t, e, true)
	if len(managedChains) != 4 {
		t.Fatalf("managed chains after reconcile #2 = %d, want 4: %v", len(managedChains), managedChains)
	}
	managedE3 = nodeAccessChainByLanding(t, managedChains, keyE3)
	nodeAccessAssertManagedChain(t, managedE3, keyE3)
	nodeAccessAssertManagedCandidates(t, e.listCandidates(chainE3ID), keyE3, keyA)

	// --- probe rounds: managed chains select A→E1, A→E2 and A→E3 -----------
	// E1/E2 landings are node-health down, so the managed probe must still
	// explore transit candidates and recover the landing with a fresh
	// end-to-end sample. The loop also keeps the runtime E3 demand alive
	// (TTL 15min) across the simulated probe time.
	t2Tick := domain.NodeChainTierTick(domain.NodeTierT2)
	ticksPerRound := int(domain.NodeChainTierInterval(domain.NodeTierT2) / t2Tick)
	if ticksPerRound < 1 {
		ticksPerRound = 1
	}
	const maxRounds = 12
	lastDemandRefresh := clock.Now()
	var accessE1, accessE2, accessE3 map[string]any
	converged := false
	roundsUsed := 0
	for round := 0; round < maxRounds && !converged; round++ {
		for tick := 0; tick < ticksPerRound; tick++ {
			clock.Advance(t2Tick)
			if clock.Now().Sub(lastDemandRefresh) >= 5*time.Minute {
				if body := httpConnectGet(t, randomProxy, "127.0.0.1", targetPort); !strings.Contains(body, "echo-ok") {
					t.Fatalf("E3 demand-refresh traffic failed in probe round %d: %q", round, body)
				}
				lastDemandRefresh = clock.Now()
			}
			if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
				t.Fatalf("ProbeNodeChainsForTier(T2) round %d tick %d: %v", round, tick, err)
			}
		}
		accessE1 = nodeAccessGet(t, e, keyE1)
		accessE2 = nodeAccessGet(t, e, keyE2)
		accessE3 = nodeAccessGet(t, e, keyE3)
		directDown := func(view map[string]any) bool {
			direct, ok := view["direct"].(map[string]any)
			return ok && direct["state"] == "down"
		}
		converged = nodeAccessPathIs(accessE1, keyA, keyE1, "direct_unavailable") &&
			nodeAccessPathIs(accessE2, keyA, keyE2, "direct_unavailable") &&
			nodeAccessPathIs(accessE3, keyA, keyE3, "transit_faster") &&
			directDown(accessE1) && directDown(accessE2)
		roundsUsed = round + 1
	}
	if !converged {
		t.Fatalf("managed node-access paths did not converge after %d probe rounds:\nE1=%v\nE2=%v\nE3=%v",
			maxRounds, accessE1, accessE2, accessE3)
	}
	t.Logf("managed paths converged after %d T2 probe rounds (simulated clock %s): E1=%v→%s E2=%v→%s E3=%v→%s",
		roundsUsed, clock.Now().UTC().Format(time.RFC3339),
		accessE1["current"].(map[string]any)["hops"], accessE1["reason_code"],
		accessE2["current"].(map[string]any)["hops"], accessE2["reason_code"],
		accessE3["current"].(map[string]any)["hops"], accessE3["reason_code"])
	if latencyHits.Load() == 0 {
		t.Fatalf("managed candidate probes never reached the target /generate_204")
	}

	// Every managed selection transition is observable as a chain.node_switched
	// event that names the fixed landing and the full selected path.
	for _, tc := range []struct {
		chainID int64
		landing string
	}{
		{chainE1ID, keyE1},
		{chainE2ID, keyE2},
		{chainE3ID, keyE3},
	} {
		switches := chainSwitchEvents(t, e, tc.chainID)
		if len(switches) == 0 {
			t.Fatalf("no chain.node_switched event for managed chain %d (landing %s)", tc.chainID, tc.landing)
		}
		for _, sw := range switches {
			if sw["managed"] != true {
				t.Fatalf("managed chain %d switch event managed = %v, want true: %v", tc.chainID, sw["managed"], sw)
			}
			if sw["landing_node_key"] != tc.landing {
				t.Fatalf("managed chain %d switch event landing = %v, want %s", tc.chainID, sw["landing_node_key"], tc.landing)
			}
			if hops := nodeAccessStrings(t, sw["new_hops"], "event.new_hops"); len(hops) > 0 && hops[len(hops)-1] != tc.landing {
				t.Fatalf("managed chain %d switch event new_hops = %v, want last hop %s", tc.chainID, hops, tc.landing)
			}
		}
		last := switches[len(switches)-1]
		if hops := nodeAccessStrings(t, last["new_hops"], "last switch new_hops"); !sameStrings(hops, []string{keyA, tc.landing}) {
			t.Fatalf("managed chain %d last switch new_hops = %v, want [%s %s]", tc.chainID, hops, keyA, tc.landing)
		}
	}

	// =======================================================================
	// Real forwarding through the managed paths, with route/access checks.
	// =======================================================================

	// --- specify alice → E1: direct unreachable, transit A→E1 works --------
	e1CurrentPath, e1Hops, _, e1Tag := nodeAccessExpectedRoute(t, accessE1, chainE1ID)
	if !sameStrings(e1Hops, []string{keyA, keyE1}) {
		t.Fatalf("E1 current hops = %v, want [%s %s]", e1Hops, keyA, keyE1)
	}
	echoBefore = echoHits.Load()
	aBefore = upA.connects.Load()
	e1Before := upE1.connects.Load()
	e2Before := upE2.connects.Load()
	aTargetE1Before := upA.targetCount(rejectE1.addr)
	aTargetE2Before := upA.targetCount(rejectE2.addr)

	if body := httpConnectGetBasicAuth(t, specifyProxy, "127.0.0.1", targetPort, "alice", alicePass); !strings.Contains(body, "echo-ok") {
		t.Fatalf("alice traffic via E1 did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+1 {
		t.Fatalf("target echo hits after alice = %d, want %d", got, echoBefore+1)
	}
	if got := upA.connects.Load(); got != aBefore+1 {
		t.Fatalf("transit A connects after alice = %d, want %d", got, aBefore+1)
	}
	if got := upA.targetCount(rejectE1.addr); got != aTargetE1Before+1 {
		t.Fatalf("A CONNECT targets for E1 configured address = %d, want %d", got, aTargetE1Before+1)
	}
	if got := upA.targetCount(rejectE2.addr); got != aTargetE2Before {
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
		chainID:  chainE1ID,
		hops:     []string{keyA, keyE1},
		pathKey:  e1CurrentPath,
		tag:      e1Tag,
	})
	accessE1 = nodeAccessGet(t, e, keyE1)
	current, direct, _ := nodeAccessAssertCommonView(t, accessE1, keyE1, chainE1ID, keyA)
	if current["path_key"] != e1CurrentPath {
		t.Fatalf("E1 access current.path_key = %v, want %s (route path_key)", current["path_key"], e1CurrentPath)
	}
	if accessE1["reason_code"] != "direct_unavailable" {
		t.Fatalf("E1 reason_code = %v, want direct_unavailable", accessE1["reason_code"])
	}
	if direct["state"] != "down" {
		t.Fatalf("E1 direct candidate state = %v, want down", direct["state"])
	}
	if got := mustNumber(t, direct["failure_count"], "E1 direct.failure_count"); got < 1 {
		t.Fatalf("E1 direct failure_count = %v, want >= 1", got)
	}
	if got := mustNumber(t, direct["success_count"], "E1 direct.success_count"); got != 0 {
		t.Fatalf("E1 direct success_count = %v, want 0", got)
	}
	if accessE1["gain_ms"] != nil || accessE1["gain_percent"] != nil {
		t.Fatalf("E1 gain = %v/%v, want null/null (direct has no valid sample)", accessE1["gain_ms"], accessE1["gain_percent"])
	}
	if detail := mustString(t, accessE1["detail"], "E1 detail"); !strings.Contains(detail, "直连不可用") {
		t.Fatalf("E1 detail = %q, want direct-unavailable explanation", detail)
	}

	// --- specify bob → E2: same landing-isolation check --------------------
	e2CurrentPath, e2Hops, _, e2Tag := nodeAccessExpectedRoute(t, accessE2, chainE2ID)
	if !sameStrings(e2Hops, []string{keyA, keyE2}) {
		t.Fatalf("E2 current hops = %v, want [%s %s]", e2Hops, keyA, keyE2)
	}
	echoBefore = echoHits.Load()
	aBefore = upA.connects.Load()
	e1Before = upE1.connects.Load()
	e2Before = upE2.connects.Load()
	aTargetE1Before = upA.targetCount(rejectE1.addr)
	aTargetE2Before = upA.targetCount(rejectE2.addr)

	if body := httpConnectGetBasicAuth(t, specifyProxy, "127.0.0.1", targetPort, "bob", bobPass); !strings.Contains(body, "echo-ok") {
		t.Fatalf("bob traffic via E2 did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+1 {
		t.Fatalf("target echo hits after bob = %d, want %d", got, echoBefore+1)
	}
	if got := upA.connects.Load(); got != aBefore+1 {
		t.Fatalf("transit A connects after bob = %d, want %d", got, aBefore+1)
	}
	if got := upA.targetCount(rejectE2.addr); got != aTargetE2Before+1 {
		t.Fatalf("A CONNECT targets for E2 configured address = %d, want %d", got, aTargetE2Before+1)
	}
	if got := upA.targetCount(rejectE1.addr); got != aTargetE1Before {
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
		chainID:  chainE2ID,
		hops:     []string{keyA, keyE2},
		pathKey:  e2CurrentPath,
		tag:      e2Tag,
	})
	if aliceRoute, bobRoute := mustMap(t, aliceConn["route"], "alice route"), mustMap(t, bobConn["route"], "bob route"); aliceRoute["node_key"] == bobRoute["node_key"] {
		t.Fatalf("alice and bob routed to the same landing: %v / %v", aliceRoute, bobRoute)
	}
	accessE2 = nodeAccessGet(t, e, keyE2)
	current, direct, _ = nodeAccessAssertCommonView(t, accessE2, keyE2, chainE2ID, keyA)
	if current["path_key"] != e2CurrentPath {
		t.Fatalf("E2 access current.path_key = %v, want %s", current["path_key"], e2CurrentPath)
	}
	if accessE2["reason_code"] != "direct_unavailable" {
		t.Fatalf("E2 reason_code = %v, want direct_unavailable", accessE2["reason_code"])
	}
	if direct["state"] != "down" {
		t.Fatalf("E2 direct candidate state = %v, want down", direct["state"])
	}
	if accessE2["gain_ms"] != nil || accessE2["gain_percent"] != nil {
		t.Fatalf("E2 gain = %v/%v, want null/null", accessE2["gain_ms"], accessE2["gain_percent"])
	}

	// --- random → E3: managed path A→E3, direct slow but measurable --------
	e3CurrentPath, e3Hops, _, e3Tag := nodeAccessExpectedRoute(t, accessE3, chainE3ID)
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
		chainID:  chainE3ID,
		hops:     []string{keyA, keyE3},
		pathKey:  e3CurrentPath,
		tag:      e3Tag,
	})
	accessE3 = nodeAccessGet(t, e, keyE3)
	current, direct, _ = nodeAccessAssertCommonView(t, accessE3, keyE3, chainE3ID, keyA)
	if accessE3["reason_code"] != "transit_faster" {
		t.Fatalf("E3 reason_code = %v, want transit_faster", accessE3["reason_code"])
	}
	if direct["state"] != "healthy" {
		t.Fatalf("E3 direct candidate state = %v, want healthy", direct["state"])
	}
	directEWMA := mustNumber(t, direct["ewma_ms"], "E3 direct.ewma_ms")
	currentEWMA := mustNumber(t, current["ewma_ms"], "E3 current.ewma_ms")
	if directEWMA <= currentEWMA {
		t.Fatalf("E3 direct ewma %v not slower than current ewma %v", directEWMA, currentEWMA)
	}
	gain := mustNumber(t, accessE3["gain_ms"], "E3 gain_ms")
	if gain <= 0 {
		t.Fatalf("E3 gain_ms = %v, want > 0", gain)
	}
	if want := directEWMA - currentEWMA; math.Abs(gain-want) > 0.001 {
		t.Fatalf("E3 gain_ms = %v, want direct-current = %v", gain, want)
	}
	if pct := mustNumber(t, accessE3["gain_percent"], "E3 gain_percent"); pct <= 0 {
		t.Fatalf("E3 gain_percent = %v, want > 0", pct)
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
		chainID:  chainE3ID,
		hops:     []string{keyA, keyE3},
		pathKey:  e3CurrentPath,
		tag:      e3Tag,
	})

	// =======================================================================
	// Explicit chains keep their own semantics and are never re-optimized.
	// =======================================================================
	explicitNode := e.doOK(http.MethodPost, "/api/v1/chains", map[string]any{
		"name":             "e2e-na-explicit-node",
		"mode":             "node",
		"landing_node_key": keyE3,
		"filter": map[string]any{
			"countries":  []string{},
			"protocols":  []string{},
			"source_ids": []int64{},
			"tags":       []string{"transit"},
		},
		"min_hops":        2,
		"max_hops":        2,
		"candidate_limit": 2,
	}, nil, http.StatusCreated)
	explicitNodeID := int64(mustNumber(t, explicitNode["id"], "explicit node chain id"))
	if explicitNode["managed"] != false {
		t.Fatalf("explicit node chain managed = %v, want false", explicitNode["managed"])
	}
	if explicitNode["min_hops"] != float64(2) || explicitNode["max_hops"] != float64(2) {
		t.Fatalf("explicit node chain bounds = %v/%v, want 2/2", explicitNode["min_hops"], explicitNode["max_hops"])
	}
	explicitNodeCands := e.listCandidates(explicitNodeID)
	if len(explicitNodeCands) != 1 {
		t.Fatalf("explicit node chain candidates = %d, want 1 ([A E3] only): %v", len(explicitNodeCands), explicitNodeCands)
	}
	explicitCand := explicitNodeCands[0]
	if hops := mustStringSlice(t, explicitCand["hops"], "explicit candidate.hops"); !sameStrings(hops, []string{keyA, keyE3}) {
		t.Fatalf("explicit node chain candidate hops = %v, want [%s %s]", hops, keyA, keyE3)
	}
	explicitPathKey := mustString(t, explicitCand["path_key"], "explicit candidate.path_key")
	explicitSlot := int64(mustNumber(t, explicitCand["slot"], "explicit candidate.slot"))

	explicitFixed := e.doOK(http.MethodPost, "/api/v1/chains", map[string]any{
		"name": "e2e-na-explicit-fixed",
		"mode": "fixed",
		"hops": []string{keyA, keyE3},
	}, nil, http.StatusCreated)
	explicitFixedID := int64(mustNumber(t, explicitFixed["id"], "explicit fixed chain id"))
	if explicitFixed["managed"] != false {
		t.Fatalf("explicit fixed chain managed = %v, want false", explicitFixed["managed"])
	}
	if cands := e.listCandidates(explicitFixedID); len(cands) != 0 {
		t.Fatalf("explicit fixed chain candidates = %v, want empty", cands)
	}

	explicitNodePort := freePort(t)
	explicitNodeEntry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":     "e2e-na-explicit-node-entry",
		"port":     explicitNodePort,
		"mode":     "chain",
		"chain_id": explicitNodeID,
	}, nil, http.StatusCreated)
	explicitNodeEntryID := int64(mustNumber(t, explicitNodeEntry["id"], "explicit node entry id"))
	explicitFixedPort := freePort(t)
	explicitFixedEntry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":     "e2e-na-explicit-fixed-entry",
		"port":     explicitFixedPort,
		"mode":     "chain",
		"chain_id": explicitFixedID,
	}, nil, http.StatusCreated)
	explicitFixedEntryID := int64(mustNumber(t, explicitFixedEntry["id"], "explicit fixed entry id"))
	nodeAccessWaitEntryRunning(t, e, explicitNodeEntryID)
	nodeAccessWaitEntryRunning(t, e, explicitFixedEntryID)
	e.waitEngineReady(mustString(t, engineE3["hash"], "engine.hash"))

	explicitNodeProxy := net.JoinHostPort("127.0.0.1", strconv.Itoa(explicitNodePort))
	explicitFixedProxy := net.JoinHostPort("127.0.0.1", strconv.Itoa(explicitFixedPort))

	// Default list stays explicit-only; include_managed exposes both kinds.
	defaultChains := nodeAccessListChains(t, e, false)
	if len(defaultChains) != 2 {
		t.Fatalf("default chain list with explicit chains = %d, want 2: %v", len(defaultChains), defaultChains)
	}
	for _, c := range defaultChains {
		if c["managed"] == true {
			t.Fatalf("managed chain returned by the default list: %v", c)
		}
	}
	allChains := nodeAccessListChains(t, e, true)
	if len(allChains) != 6 {
		t.Fatalf("include_managed chain list = %d, want 6 (4 managed + 2 explicit): %v", len(allChains), allChains)
	}
	landingFiltered := e.doOK(http.MethodGet, "/api/v1/chains?landing_node_key="+keyE3, nil, nil, http.StatusOK)
	landingItems := nodeAccessMapItems(t, landingFiltered["items"], "chains.items")
	if len(landingItems) != 1 || landingItems[0]["id"] != float64(explicitNodeID) {
		t.Fatalf("landing filter without managed = %v, want only explicit node chain %d", landingItems, explicitNodeID)
	}
	landingFilteredManaged := e.doOK(http.MethodGet, "/api/v1/chains?landing_node_key="+keyE3+"&include_managed=true", nil, nil, http.StatusOK)
	landingItemsManaged := nodeAccessMapItems(t, landingFilteredManaged["items"], "chains.items")
	if len(landingItemsManaged) != 2 {
		t.Fatalf("landing filter with managed = %d, want 2 (explicit + managed): %v", len(landingItemsManaged), landingItemsManaged)
	}

	// --- explicit node chain traffic: uses the explicit chain only ---------
	echoBefore = echoHits.Load()
	aBefore = upA.connects.Load()
	e3DirectBefore = upE3Direct.connects.Load()
	e3FastBefore = upE3Fast.connects.Load()
	e1Before = upE1.connects.Load()
	e2Before = upE2.connects.Load()
	aTargetE3Before = upA.targetCount(upE3Direct.addr)
	if body := httpConnectGet(t, explicitNodeProxy, "127.0.0.1", targetPort); !strings.Contains(body, "echo-ok") {
		t.Fatalf("explicit node chain traffic did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+1 {
		t.Fatalf("target echo hits after explicit node chain = %d, want %d", got, echoBefore+1)
	}
	if got := upA.connects.Load(); got != aBefore+1 {
		t.Fatalf("transit A connects after explicit node chain = %d, want %d", got, aBefore+1)
	}
	if got := upA.targetCount(upE3Direct.addr); got != aTargetE3Before+1 {
		t.Fatalf("A CONNECT targets for E3 configured address after explicit node chain = %d, want %d", got, aTargetE3Before+1)
	}
	if got := upE3Fast.connects.Load(); got != e3FastBefore+1 {
		t.Fatalf("E3 fast exit connects after explicit node chain = %d, want %d", got, e3FastBefore+1)
	}
	if got := upE3Direct.connects.Load(); got != e3DirectBefore {
		t.Fatalf("explicit node chain used the slow direct E3 listener: %d -> %d", e3DirectBefore, got)
	}
	if upE1.connects.Load() != e1Before || upE2.connects.Load() != e2Before {
		t.Fatalf("explicit node chain traffic touched E1/E2: E1 %d->%d E2 %d->%d", e1Before, upE1.connects.Load(), e2Before, upE2.connects.Load())
	}
	explicitNodeConn := nodeAccessFindConnection(t, e, explicitNodeEntryID, "", false)
	explicitNodeRoute := mustMap(t, explicitNodeConn["route"], "explicit node route")
	if explicitNodeRoute["node_key"] != keyE3 {
		t.Fatalf("explicit node chain route node_key = %v, want %s", explicitNodeRoute["node_key"], keyE3)
	}
	if explicitNodeRoute["chain_id"] == nil || int64(mustNumber(t, explicitNodeRoute["chain_id"], "route.chain_id")) != explicitNodeID {
		t.Fatalf("explicit node chain route chain_id = %v, want %d (managed chain %d must not replace it)", explicitNodeRoute["chain_id"], explicitNodeID, chainE3ID)
	}
	if explicitNodeRoute["managed"] == true {
		t.Fatalf("explicit node chain route managed = true: %v", explicitNodeRoute)
	}
	if explicitNodeRoute["path_key"] != explicitPathKey {
		t.Fatalf("explicit node chain route path_key = %v, want explicit candidate %s", explicitNodeRoute["path_key"], explicitPathKey)
	}
	wantExplicitTag := fmt.Sprintf("ac:%d:%d:%d", explicitNodeID, explicitSlot, 1)
	if explicitNodeRoute["tag"] != wantExplicitTag {
		t.Fatalf("explicit node chain route tag = %v, want %s", explicitNodeRoute["tag"], wantExplicitTag)
	}
	if explicitNodeRoute["path_key"] == e3CurrentPath {
		t.Fatalf("explicit node chain route used the managed E3 path key %s", e3CurrentPath)
	}

	// --- explicit fixed chain traffic: fixed hops, no managed substitution --
	echoBefore = echoHits.Load()
	aBefore = upA.connects.Load()
	e3DirectBefore = upE3Direct.connects.Load()
	e3FastBefore = upE3Fast.connects.Load()
	aTargetE3Before = upA.targetCount(upE3Direct.addr)
	if body := httpConnectGet(t, explicitFixedProxy, "127.0.0.1", targetPort); !strings.Contains(body, "echo-ok") {
		t.Fatalf("explicit fixed chain traffic did not reach the target: %q", body)
	}
	if got := echoHits.Load(); got != echoBefore+1 {
		t.Fatalf("target echo hits after explicit fixed chain = %d, want %d", got, echoBefore+1)
	}
	if got := upA.connects.Load(); got != aBefore+1 {
		t.Fatalf("transit A connects after explicit fixed chain = %d, want %d", got, aBefore+1)
	}
	if got := upA.targetCount(upE3Direct.addr); got != aTargetE3Before+1 {
		t.Fatalf("A CONNECT targets for E3 configured address after explicit fixed chain = %d, want %d", got, aTargetE3Before+1)
	}
	if got := upE3Fast.connects.Load(); got != e3FastBefore+1 {
		t.Fatalf("E3 fast exit connects after explicit fixed chain = %d, want %d", got, e3FastBefore+1)
	}
	if got := upE3Direct.connects.Load(); got != e3DirectBefore {
		t.Fatalf("explicit fixed chain used the slow direct E3 listener: %d -> %d", e3DirectBefore, got)
	}
	explicitFixedConn := nodeAccessFindConnection(t, e, explicitFixedEntryID, "", false)
	explicitFixedRoute := mustMap(t, explicitFixedConn["route"], "explicit fixed route")
	if explicitFixedRoute["node_key"] != keyE3 {
		t.Fatalf("explicit fixed chain route node_key = %v, want %s", explicitFixedRoute["node_key"], keyE3)
	}
	if explicitFixedRoute["chain_id"] == nil || int64(mustNumber(t, explicitFixedRoute["chain_id"], "route.chain_id")) != explicitFixedID {
		t.Fatalf("explicit fixed chain route chain_id = %v, want %d", explicitFixedRoute["chain_id"], explicitFixedID)
	}
	if explicitFixedRoute["managed"] == true {
		t.Fatalf("explicit fixed chain route managed = true: %v", explicitFixedRoute)
	}
	if pk, _ := explicitFixedRoute["path_key"].(string); pk != "" {
		t.Fatalf("explicit fixed chain route path_key = %q, want empty", pk)
	}
	wantFixedTag := fmt.Sprintf("c:%d:1", explicitFixedID)
	if explicitFixedRoute["tag"] != wantFixedTag {
		t.Fatalf("explicit fixed chain route tag = %v, want %s", explicitFixedRoute["tag"], wantFixedTag)
	}

	// Explicit chains were not re-optimized: their shapes and candidates are
	// unchanged, and the managed E3 chain keeps its own candidate set.
	explicitNodeAfter := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", explicitNodeID), nil, nil, http.StatusOK)
	if explicitNodeAfter["managed"] != false || explicitNodeAfter["mode"] != "node" || explicitNodeAfter["landing_node_key"] != keyE3 {
		t.Fatalf("explicit node chain changed: %v", explicitNodeAfter)
	}
	if explicitNodeAfter["min_hops"] != float64(2) || explicitNodeAfter["max_hops"] != float64(2) {
		t.Fatalf("explicit node chain bounds changed: %v/%v", explicitNodeAfter["min_hops"], explicitNodeAfter["max_hops"])
	}
	if hops := mustStringSlice(t, explicitNodeAfter["hops"], "explicit node hops"); !sameStrings(hops, []string{keyA, keyE3}) {
		t.Fatalf("explicit node chain selected hops = %v, want [%s %s]", hops, keyA, keyE3)
	}
	explicitNodeCandsAfter := e.listCandidates(explicitNodeID)
	if len(explicitNodeCandsAfter) != 1 || mustString(t, explicitNodeCandsAfter[0]["path_key"], "explicit candidate after") != explicitPathKey {
		t.Fatalf("explicit node chain candidates changed: %v", explicitNodeCandsAfter)
	}
	explicitFixedAfter := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", explicitFixedID), nil, nil, http.StatusOK)
	if hops := mustStringSlice(t, explicitFixedAfter["hops"], "explicit fixed hops"); !sameStrings(hops, []string{keyA, keyE3}) {
		t.Fatalf("explicit fixed chain hops = %v, want [%s %s]", hops, keyA, keyE3)
	}
	if cands := e.listCandidates(chainE3ID); len(cands) != 4 {
		t.Fatalf("managed E3 candidates after explicit chain traffic = %d, want 4", len(cands))
	}
	accessE3After := nodeAccessGet(t, e, keyE3)
	current, _, _ = nodeAccessAssertCommonView(t, accessE3After, keyE3, chainE3ID, keyA)
	if current["path_key"] != e3CurrentPath {
		t.Fatalf("managed E3 current path changed after explicit chains: %v -> %v", e3CurrentPath, current["path_key"])
	}

	// Managed chains are not user-editable: PATCH and DELETE are conflicts.
	managedE3Current := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/chains/%d", chainE3ID), nil, nil, http.StatusOK)
	managedRev := mustString(t, managedE3Current["revision"], "managed chain revision")
	patchResp, patchData := e.do(http.MethodPatch, fmt.Sprintf("/api/v1/chains/%d", chainE3ID),
		map[string]any{"name": "should-not-apply"}, map[string]string{"If-Match": `"` + managedRev + `"`})
	if patchResp.StatusCode != http.StatusConflict {
		t.Fatalf("PATCH managed chain = %d, want 409: %s", patchResp.StatusCode, patchData)
	}
	deleteResp, deleteData := e.do(http.MethodDelete, fmt.Sprintf("/api/v1/chains/%d", chainE3ID), nil, nil)
	if deleteResp.StatusCode != http.StatusConflict {
		t.Fatalf("DELETE managed chain = %d, want 409: %s", deleteResp.StatusCode, deleteData)
	}
	if got := nodeAccessChainByLanding(t, nodeAccessListChains(t, e, true), keyE3); got["id"] != float64(chainE3ID) {
		t.Fatalf("managed E3 chain disappeared after rejected PATCH/DELETE: %v", got)
	}

	// Probe health writes never touched the node health (direct baseline).
	if state := nodeHealthState(t, e, keyE1); state != "down" {
		t.Fatalf("E1 node health changed by path probing: %q", state)
	}
	if state := nodeHealthState(t, e, keyE2); state != "down" {
		t.Fatalf("E2 node health changed by path probing: %q", state)
	}
	if state := nodeHealthState(t, e, keyE3); state == "down" {
		t.Fatalf("E3 node health changed by path probing: %q", state)
	}

	// The transit node is also an eligible landing: background discovery gives
	// it a chain and measures its own candidates, but no traffic demanded it and
	// its direct path stays selected (no fabricated transit win).
	accessA := nodeAccessGet(t, e, keyA)
	if accessA["demand"] != false || accessA["managed"] != true {
		t.Fatalf("transit node A access = demand %v managed %v, want false/true (background discovery only)",
			accessA["demand"], accessA["managed"])
	}
	if reason := accessA["reason_code"]; reason != "direct_faster" && reason != "within_tolerance_or_dwell" {
		t.Fatalf("transit node A reason = %v, want direct selected (direct_faster or dwell)", reason)
	}
	curA := mustMap(t, accessA["current"], "transit A current")
	if hops := nodeAccessStrings(t, curA["hops"], "transit A current.hops"); !sameStrings(hops, []string{keyA}) {
		t.Fatalf("transit node A current hops = %v, want direct [%s]", hops, keyA)
	}
	if cands := nodeAccessMapItems(t, accessA["candidates"], "transit A candidates"); len(cands) == 0 {
		t.Fatalf("transit node A access candidates = 0, want measured discovery candidates")
	}

	// Evidence summary for the acceptance record.
	logRoute := func(name string, conn map[string]any) {
		r := mustMap(t, conn["route"], "route "+name)
		t.Logf("%s route: node_key=%v chain_id=%v managed=%v hops=%v path_key=%v tag=%v",
			name, r["node_key"], r["chain_id"], r["managed"], r["hops"], r["path_key"], r["tag"])
	}
	logRoute("alice", aliceConn)
	logRoute("bob", bobConn)
	logRoute("random", randomConn)
	logRoute("sticky", stickyConn)
	logRoute("explicit-node", explicitNodeConn)
	logRoute("explicit-fixed", explicitFixedConn)
	t.Logf("upstream connects: A=%d E1=%d E2=%d E3-direct=%d E3-fast=%d target-echo-hits=%d",
		upA.connects.Load(), upE1.connects.Load(), upE2.connects.Load(), upE3Direct.connects.Load(), upE3Fast.connects.Load(), echoHits.Load())
	t.Logf("access: E1 reason=%v gain=%v direct.state=%v | E2 reason=%v gain=%v direct.state=%v | E3 reason=%v gain=%v direct.state=%v",
		accessE1["reason_code"], accessE1["gain_ms"], mustMap(t, accessE1["direct"], "E1 direct")["state"],
		accessE2["reason_code"], accessE2["gain_ms"], mustMap(t, accessE2["direct"], "E2 direct")["state"],
		accessE3After["reason_code"], accessE3After["gain_ms"], mustMap(t, accessE3After["direct"], "E3 direct")["state"])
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

// nodeAccessPathIs reports whether the view's current path is exactly
// [transit, landing] with the given reason code.
func nodeAccessPathIs(view map[string]any, transit, landing, reason string) bool {
	cur, _ := view["current"].(map[string]any)
	if cur == nil {
		return false
	}
	hops, _ := cur["hops"].([]any)
	if len(hops) != 2 || hops[0] != transit || hops[1] != landing {
		return false
	}
	code, _ := view["reason_code"].(string)
	return code == reason
}

// nodeAccessExpectedRoute derives the route a managed connection must carry
// from the access view: current path key/hops and the terminal ac: tag built
// from the selected candidate's slot.
func nodeAccessExpectedRoute(t *testing.T, view map[string]any, chainID int64) (pathKey string, hops []string, slot int, tag string) {
	t.Helper()
	cur := mustMap(t, view["current"], "access.current")
	pathKey = mustString(t, cur["path_key"], "current.path_key")
	hops = nodeAccessStrings(t, cur["hops"], "current.hops")
	for _, c := range nodeAccessMapItems(t, view["candidates"], "access.candidates") {
		if pk, _ := c["path_key"].(string); pk == pathKey {
			slot = int(mustNumber(t, c["slot"], "candidate.slot"))
			tag = fmt.Sprintf("ac:%d:%d:%d", chainID, slot, len(hops)-1)
			return pathKey, hops, slot, tag
		}
	}
	t.Fatalf("selected path %s missing from access candidates: %v", pathKey, view["candidates"])
	return "", nil, 0, ""
}

type nodeAccessRouteWant struct {
	entryID  int64
	username string
	managed  bool
	nodeKey  string
	chainID  int64
	hops     []string
	pathKey  string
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
	if want.chainID > 0 {
		if route["chain_id"] == nil || int64(mustNumber(t, route["chain_id"], "route.chain_id")) != want.chainID {
			t.Fatalf("route.chain_id = %v, want %d", route["chain_id"], want.chainID)
		}
	} else if route["chain_id"] != nil {
		t.Fatalf("route.chain_id = %v, want null", route["chain_id"])
	}
	if got := nodeAccessStrings(t, route["hops"], "route.hops"); !sameStrings(got, want.hops) {
		t.Fatalf("route.hops = %v, want %v", got, want.hops)
	}
	if got, _ := route["path_key"].(string); got != want.pathKey {
		t.Fatalf("route.path_key = %q, want %q", got, want.pathKey)
	}
	if route["tag"] != want.tag {
		t.Fatalf("route.tag = %v, want %s", route["tag"], want.tag)
	}
}

// nodeAccessAssertManagedChain checks the fixed shape of one managed chain.
func nodeAccessAssertManagedChain(t *testing.T, chain map[string]any, landing string) {
	t.Helper()
	if chain["managed"] != true {
		t.Fatalf("chain managed = %v, want true: %v", chain["managed"], chain)
	}
	if chain["mode"] != "node" || chain["enabled"] != true {
		t.Fatalf("managed chain mode/enabled = %v/%v, want node/true", chain["mode"], chain["enabled"])
	}
	if chain["landing_node_key"] != landing {
		t.Fatalf("managed chain landing = %v, want %s", chain["landing_node_key"], landing)
	}
	if name := mustString(t, chain["name"], "managed chain name"); name != "node-access:"+landing {
		t.Fatalf("managed chain name = %q, want node-access:%s", name, landing)
	}
	if chain["min_hops"] != float64(1) || chain["max_hops"] != float64(2) || chain["candidate_limit"] != float64(4) {
		t.Fatalf("managed chain bounds = %v/%v/%v, want 1/2/4", chain["min_hops"], chain["max_hops"], chain["candidate_limit"])
	}
	if chain["candidates_updated_at"] == nil {
		t.Fatalf("managed chain missing candidates_updated_at: %v", chain)
	}
	filter := mustMap(t, chain["filter"], "managed chain filter")
	for _, field := range []string{"countries", "protocols", "source_ids", "tags"} {
		if n := nodeAccessArrayLen(t, filter[field], "filter."+field); n != 0 {
			t.Fatalf("managed chain filter.%s = %v, want empty", field, filter[field])
		}
	}
}

// nodeAccessAssertManagedCandidates checks that a managed chain has its four
// candidates: the direct landing plus every other node as a one-hop prefix,
// including the working transit [A, landing].
func nodeAccessAssertManagedCandidates(t *testing.T, cands []map[string]any, landing, transit string) (directPathKey, transitPathKey string, transitSlot int) {
	t.Helper()
	if len(cands) != 4 {
		t.Fatalf("managed chain %s candidates = %d, want 4: %v", landing, len(cands), cands)
	}
	seenPath := map[string]bool{}
	seenSlot := map[int64]bool{}
	for _, c := range cands {
		if c["active"] != true {
			t.Fatalf("managed candidate not active: %v", c)
		}
		hops := nodeAccessStrings(t, c["hops"], "candidate.hops")
		if len(hops) < 1 || len(hops) > 2 || hops[len(hops)-1] != landing {
			t.Fatalf("managed candidate hops = %v, want 1..2 ending at %s", hops, landing)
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
		pathKey := mustString(t, c["path_key"], "candidate.path_key")
		slot := int64(mustNumber(t, c["slot"], "candidate.slot"))
		if seenPath[pathKey] {
			t.Fatalf("duplicate managed candidate path_key %s", pathKey)
		}
		if seenSlot[slot] {
			t.Fatalf("duplicate managed candidate slot %d", slot)
		}
		seenPath[pathKey] = true
		seenSlot[slot] = true
		if len(hops) == 1 {
			directPathKey = pathKey
			continue
		}
		if hops[0] == transit {
			transitPathKey = pathKey
			transitSlot = int(slot)
		}
	}
	if directPathKey == "" {
		t.Fatalf("managed chain %s has no direct candidate: %v", landing, cands)
	}
	if transitPathKey == "" {
		t.Fatalf("managed chain %s has no transit candidate [%s %s]: %v", landing, transit, landing, cands)
	}
	return directPathKey, transitPathKey, transitSlot
}

// nodeAccessAssertCommonView validates the fields shared by every optimized
// node-access view (state, current path, direct baseline, candidates) and
// returns the current path, direct path and candidate list.
func nodeAccessAssertCommonView(t *testing.T, view map[string]any, landing string, chainID int64, transit string) (current, direct map[string]any, candidates []map[string]any) {
	t.Helper()
	if view["node_key"] != landing {
		t.Fatalf("access node_key = %v, want %s", view["node_key"], landing)
	}
	if view["state"] != "optimized" {
		t.Fatalf("access state = %v, want optimized: %v", view["state"], view)
	}
	if view["demand"] != true {
		t.Fatalf("access demand = %v, want true", view["demand"])
	}
	if view["managed"] != true {
		t.Fatalf("access managed = %v, want true", view["managed"])
	}
	if view["chain_id"] == nil || int64(mustNumber(t, view["chain_id"], "access.chain_id")) != chainID {
		t.Fatalf("access chain_id = %v, want %d", view["chain_id"], chainID)
	}
	if view["chain_enabled"] != true {
		t.Fatalf("access chain_enabled = %v, want true", view["chain_enabled"])
	}
	if view["candidates_updated_at"] == nil {
		t.Fatalf("access missing candidates_updated_at: %v", view)
	}
	if view["measured_at"] == nil {
		t.Fatalf("access missing measured_at: %v", view)
	}
	if detail := mustString(t, view["detail"], "access.detail"); detail == "" {
		t.Fatalf("access detail is empty")
	}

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
	if current["state"] != "healthy" {
		t.Fatalf("current state = %v, want healthy", current["state"])
	}
	if current["stale"] != false {
		t.Fatalf("current stale = %v, want false", current["stale"])
	}
	if got := mustNumber(t, current["sample_count"], "current.sample_count"); got < 1 {
		t.Fatalf("current sample_count = %v, want >= 1", got)
	}
	if got := mustNumber(t, current["success_count"], "current.success_count"); got < 1 {
		t.Fatalf("current success_count = %v, want >= 1", got)
	}
	if current["checked_at"] == nil {
		t.Fatalf("current missing checked_at: %v", current)
	}
	if ewma, ok := current["ewma_ms"].(float64); !ok || ewma <= 0 {
		t.Fatalf("current ewma_ms = %v, want > 0", current["ewma_ms"])
	}

	direct = mustMap(t, view["direct"], "access.direct")
	if direct["direct"] != true || direct["selected"] != false {
		t.Fatalf("direct direct/selected = %v/%v, want true/false", direct["direct"], direct["selected"])
	}
	if dh := nodeAccessStrings(t, direct["hops"], "direct.hops"); !sameStrings(dh, []string{landing}) {
		t.Fatalf("direct hops = %v, want [%s]", dh, landing)
	}
	if dp := nodeAccessStrings(t, direct["prefix"], "direct.prefix"); len(dp) != 0 {
		t.Fatalf("direct prefix = %v, want empty", dp)
	}
	if direct["checked_at"] == nil {
		t.Fatalf("direct missing checked_at: %v", direct)
	}

	candidates = nodeAccessMapItems(t, view["candidates"], "access.candidates")
	if len(candidates) != 4 {
		t.Fatalf("access candidates = %d, want 4", len(candidates))
	}
	selectedCount := 0
	selectedPath := ""
	hasDirect, hasTransit := false, false
	for _, c := range candidates {
		if c["active"] != true {
			t.Fatalf("access candidate not active: %v", c)
		}
		chops := nodeAccessStrings(t, c["hops"], "candidate.hops")
		if len(chops) < 1 || len(chops) > 2 || chops[len(chops)-1] != landing {
			t.Fatalf("access candidate hops = %v, want 1..2 ending at %s", chops, landing)
		}
		cprefix := nodeAccessStrings(t, c["prefix"], "candidate.prefix")
		if !sameStrings(cprefix, chops[:len(chops)-1]) {
			t.Fatalf("access candidate prefix = %v, want %v", cprefix, chops[:len(chops)-1])
		}
		if _, ok := c["slot"].(float64); !ok {
			t.Fatalf("access candidate slot is not a number: %v", c["slot"])
		}
		if _, ok := c["health"].(map[string]any); !ok {
			t.Fatalf("access candidate health is not an object: %v", c["health"])
		}
		if c["selected"] == true {
			selectedCount++
			selectedPath = mustString(t, c["path_key"], "candidate.path_key")
		}
		if len(chops) == 1 {
			hasDirect = true
		} else {
			hasTransit = true
		}
	}
	if selectedCount != 1 || selectedPath != mustString(t, current["path_key"], "current.path_key") {
		t.Fatalf("selected candidates = %d (%q), want exactly current path %v", selectedCount, selectedPath, current["path_key"])
	}
	if !hasDirect || !hasTransit {
		t.Fatalf("access candidates missing direct or transit path: %v", candidates)
	}
	return current, direct, candidates
}

func nodeAccessArrayLen(t *testing.T, v any, what string) int {
	t.Helper()
	raw, ok := v.([]any)
	if !ok {
		t.Fatalf("%s is not an array: %#v", what, v)
	}
	return len(raw)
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
