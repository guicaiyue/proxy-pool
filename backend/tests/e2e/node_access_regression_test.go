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

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// sampleE2EPaths attaches path latency/checked_at samples to matching tags of
// a policy snapshot (the simplified model stores samples on the path rows).
func sampleE2EPaths(p domain.PolicySnapshot, samples map[string]int64, at time.Time) domain.PolicySnapshot {
	landings := make([]domain.NodeAccessLanding, len(p.NodeAccessLandings))
	for i, l := range p.NodeAccessLandings {
		paths := make([]domain.NodeAccessPath, len(l.Paths))
		for j, cand := range l.Paths {
			if ms, ok := samples[cand.Tag]; ok {
				v := ms
				t := at
				cand.LatencyMS = &v
				cand.CheckedAt = &t
			}
			paths[j] = cand
		}
		l.Paths = paths
		landings[i] = l
	}
	p.NodeAccessLandings = landings
	return p
}

// TestNodeAccessPendingPathSwapRealEngine is the project e2e regression for
// the pending-generation path reuse bug. Each landing carries exactly one
// current path, so swapping transit A -> transit B replaces the published path
// (and disables A). While the debounced rebuild is pending, the new path's
// dedicated outbound is not in the serving generation yet, so the landing has
// no usable path and the old generation must never dial disabled A. After the
// rebuild it uses B.
func TestNodeAccessPendingPathSwapRealEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	target := httptest.NewServer(http.NotFoundHandler())
	defer target.Close()
	a := newRewriteSOCKSServer(t, nil, 0)
	b := newRewriteSOCKSServer(t, nil, 0)
	l := newRewriteSOCKSServer(t, nil, 0)
	m := runtime.NewManager(singbox.NewBuilder(), runtime.Options{Debounce: time.Hour})
	defer m.Close()
	cand := func(hops ...domain.NodeKey) domain.NodeAccessPath {
		relay := domain.NodeKey("")
		if len(hops) > 1 {
			relay = hops[0]
		}
		return domain.NodeAccessPath{LandingNodeKey: "nk_l", RelayNodeKey: relay, Active: true, Hops: hops, Tag: domain.PathTerminalTag(hops)}
	}
	input := func(transit domain.NodeKey) app.EngineInput {
		via := cand(transit, "nk_l")
		at := time.Now().UTC()
		p := domain.PolicySnapshot{
			Entries:            []domain.Entry{{ID: 2, Enabled: true, Strategy: domain.StrategyRotate}},
			Accounts:           []domain.Account{{ID: 1, EntryID: 2, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}},
			NodeAccessLandings: []domain.NodeAccessLanding{{LandingNodeKey: "nk_l", PathsUpdatedAt: &at, Paths: []domain.NodeAccessPath{via}}},
		}
		var configs []domain.NodeConfig
		for i, s := range []*rewriteSOCKSServer{a, b, l} {
			k := []domain.NodeKey{"nk_a", "nk_b", "nk_l"}[i]
			disabled := k == "nk_a" && transit == "nk_b"
			p.Nodes = append(p.Nodes, domain.NodeRoute{Key: k, Protocol: "socks", Disabled: disabled})
			configs = append(configs, domain.NodeConfig{Key: k, Protocol: "socks", Disabled: disabled, Server: "127.0.0.1", Port: s.ln.Addr().(*net.TCPAddr).Port, Config: map[string]any{"version": "5"}})
		}
		return app.EngineInput{Policy: p, Nodes: configs}
	}
	build := func(in app.EngineInput) domain.EngineSpec {
		spec, err := m.BuildSpec(in)
		if err != nil {
			t.Fatal(err)
		}
		return spec
	}
	first, second := input("nk_a"), input("nk_b")
	if _, err := m.Apply(ctx, build(first)); err != nil {
		t.Fatal(err)
	}
	m.SetPolicy(first.Policy)
	m.SetPolicy(sampleE2EPaths(second.Policy, map[string]int64{"p:nk_b/nk_l": 20}, time.Now().UTC()))
	next := build(second)
	m.RequestReconcile(next)
	targetPort := uint16(target.Listener.Addr().(*net.TCPAddr).Port)

	// Pending: the new primary via B is not ready in the serving generation, and
	// the landing no longer retains a direct candidate, so no usable path exists.
	// The old generation must not reach disabled A through the removed path.
	if conn, route, err := m.DialWithRoute(ctx, 2, "alice", "tcp", "127.0.0.1", targetPort); err == nil {
		_ = conn.Close()
		t.Fatalf("pending dial succeeded with route %+v, want target_unavailable while p:nk_b/nk_l is unbuilt", route)
	} else if !strings.Contains(err.Error(), "no usable path") {
		t.Fatalf("pending dial error = %v, want no usable path", err)
	}
	if view := m.NodeAccessRuntimeView("nk_l"); view.CandidateReady["p:nk_b/nk_l"] {
		t.Fatalf("pending view reports unbuilt p:nk_b/nk_l ready: %+v", view)
	}
	if a.connects.Load() != 0 {
		t.Fatalf("pending connection used disabled A (%d connects)", a.connects.Load())
	}

	if _, err := m.Apply(ctx, next); err != nil {
		t.Fatal(err)
	}
	if view := m.NodeAccessRuntimeView("nk_l"); !view.CandidateReady["p:nk_b/nk_l"] {
		t.Fatalf("rebuilt view p:nk_b/nk_l not ready: %+v", view)
	}
	conn, rebuiltRoute, err := m.DialWithRoute(ctx, 2, "alice", "tcp", "127.0.0.1", targetPort)
	if err != nil {
		t.Fatalf("rebuilt dial: %v", err)
	}
	_ = conn.Close()
	if !rebuiltRoute.Managed || len(rebuiltRoute.Hops) != 2 || rebuiltRoute.Hops[0] != "nk_b" {
		t.Fatalf("rebuilt route = %+v, want managed via nk_b", rebuiltRoute)
	}
	if b.connects.Load() != 1 {
		t.Fatalf("rebuilt connection connects to B = %d, want 1", b.connects.Load())
	}
	if a.connects.Load() != 0 {
		t.Fatalf("rebuilt connection still used A (%d connects)", a.connects.Load())
	}
}

// A refused cold connection creates no demand. Independent scanning recovers the landing.
//
// The two subtests cover the two anonymous routing paths of the new model:
// "anonymous" has no accounts and routes by strategy; "hashed" has an account
// without a target node and routes by the (entry, username) hash. Both are
// ordinary entries whose landing still comes from the filter.
func TestNodeAccessColdStartTransitSuccess(t *testing.T) {
	for _, tc := range []struct {
		name        string
		withAccount bool
	}{
		{name: "anonymous"},
		{name: "hashed", withAccount: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			reject := newRejectTCPServer(t)
			upL := newRewriteSOCKSServer(t, nil, 0)
			upA := newRewriteSOCKSServer(t, map[string]string{reject.addr: upL.addr}, 0)
			fixture := "proxies:\n" + proxyYAML("transit-a", upA.addr) + proxyYAML("landing", reject.addr)
			sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/yaml")
				_, _ = w.Write([]byte(fixture))
			}))
			defer sub.Close()
			var echoHits atomic.Int64
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				echoHits.Add(1)
				_, _ = w.Write([]byte("echo-ok"))
			}))
			defer target.Close()
			targetPort := target.Listener.Addr().(*net.TCPAddr).Port

			clock := newManualClock(time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC))
			stack := newNodeAccessStack(t, clock, nil)
			e := stack.env
			src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{"name": "cold", "url": sub.URL + "/clash.yaml", "enabled": true, "schedule": map[string]any{"interval_seconds": 3600}}, nil, http.StatusCreated)
			resp, _ := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", int64(mustNumber(t, src["id"], "id"))), nil, map[string]string{"Idempotency-Key": "cold-project-refresh"})
			e.waitOperation(resp.Header.Get("Location"))
			snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
			var keyLanding, keyTransit string
			for _, raw := range snap["nodes"].([]any) {
				n := mustMap(t, raw, "node")
				switch n["name"] {
				case "landing":
					keyLanding = mustString(t, n["key"], "landing key")
				case "transit-a":
					keyTransit = mustString(t, n["key"], "transit key")
				}
			}
			if keyLanding == "" || keyTransit == "" {
				t.Fatalf("missing fixture nodes: landing=%q transit=%q", keyLanding, keyTransit)
			}
			e.patchNode(keyLanding, map[string]any{"tags": []string{"only"}})
			port := freePort(t)
			ent := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{"name": "cold-" + tc.name, "port": port, "filter": map[string]any{"tags": []string{"only"}}}, nil, http.StatusCreated)
			entryID := int64(mustNumber(t, ent["id"], "entry"))
			var pass string
			if tc.withAccount {
				acc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", entryID), map[string]any{"username": "alice"}, nil, http.StatusCreated)
				_, pass = nodeAccessReveal(t, e, entryID, int64(mustNumber(t, acc["id"], "account")))
			}
			nodeAccessWaitEntryRunning(t, e, entryID)
			for i := 0; i < 3; i++ {
				e.probeNode(keyLanding, fmt.Sprintf("cold-project-probe-landing-%d", i))
			}
			if state := nodeHealthState(t, e, keyLanding, clock.Now()); state != "down" {
				t.Fatalf("landing state after direct probes = %s, want down", state)
			}

			// Cold traffic: each dial is refused while the background discovery
			// covers both eligible landings (the filter-matched landing and the
			// transit node as its own landing); Reconcile creates the managed
			// chains without requiring traffic.
			managed := false
			for i := 0; i < 3 && !managed; i++ {
				c, route, dialErr := stack.mgr.DialWithRoute(ctx, entryID, "alice", "tcp", "127.0.0.1", uint16(targetPort))
				if c != nil {
					_ = c.Close()
				}
				if i == 0 && dialErr == nil {
					t.Fatalf("cold dial succeeded without a usable path: %+v", route)
				}
				sync, err := stack.app.NodeAccess.Reconcile(ctx)
				if err != nil {
					t.Fatalf("cold reconcile round %d: %v", i, err)
				}
				if len(stack.mgr.LandingDemand()) != 0 {
					t.Fatal("refused connection generated traffic demand")
				}
				if sync.Managed > 0 {
					managed = true
					if len(sync.Created) != 0 && !sameNodeKeySet(sync.Created, keyLanding, keyTransit) {
						t.Fatalf("cold reconcile created=%v, want both eligible landings or none", sync.Created)
					}
				}
				clock.Advance(time.Minute)
			}
			if !managed {
				t.Fatal("cold traffic never created the managed chain")
			}
			coldChains := nodeAccessListLandings(t, e)
			if nodeAccessLandingByKey(t, coldChains, keyLanding) == nil || nodeAccessLandingByKey(t, coldChains, keyTransit) == nil {
				t.Fatalf("cold discovery chains = %v, want both landing %s and transit %s", coldChains, keyLanding, keyTransit)
			}
			e.waitEngineReady("")

			// An isolated full comparison recovers the down landing through A.
			e.probeNode(keyTransit, "cold-project-seed-transit")
			if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
				t.Fatal(err)
			}
			stop := startE2ERelayScans(t, ctx, stack)
			waitE2ERelayOptimized(t, ctx, stack, keyLanding)
			stop()
			access := nodeAccessGet(t, e, keyLanding)
			if !nodeAccessPathIs(access, keyTransit, keyLanding) {
				t.Fatalf("cold managed path did not recover after scan: %v", access)
			}
			if access["gain_ms"] != nil || access["gain_percent"] != nil {
				t.Fatalf("cold view gain = %v/%v, want null (direct probe failed)", access["gain_ms"], access["gain_percent"])
			}

			// Real forwarding through the recovered managed path: the target
			// sees the request and A/L were the actual hops.
			proxyAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
			aBefore := upA.connects.Load()
			lBefore := upL.connects.Load()
			var body string
			if tc.withAccount {
				body = httpConnectGetBasicAuth(t, proxyAddr, "127.0.0.1", targetPort, "alice", pass)
			} else {
				body = httpConnectGet(t, proxyAddr, "127.0.0.1", targetPort)
			}
			if !strings.Contains(body, "echo-ok") {
				t.Fatalf("cold traffic via managed transit did not reach target: %q", body)
			}
			if echoHits.Load() == 0 {
				t.Fatal("target echo server was never reached")
			}
			if upA.connects.Load() != aBefore+1 {
				t.Fatalf("transit A connects = %d, want %d", upA.connects.Load(), aBefore+1)
			}
			if upL.connects.Load() <= lBefore {
				t.Fatalf("landing exit connects = %d, want > %d (transit path did not use A→landing)", upL.connects.Load(), lBefore)
			}
		})
	}
}
