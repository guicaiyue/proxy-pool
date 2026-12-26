//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestPortPoolActualCountryDetected covers the real reachability write path:
// the probe records the display-case country ("JP") while the route's
// effective country is lower-case ("jp"). A JP port requiring OpenAI must list
// the node as soon as the fresh pass is published.
func TestPortPoolActualCountryDetected(t *testing.T) {
	hits := &reachabilityTargetHits{}
	target := newReachabilityTargetServer(t, hits)
	up := newInstrumentedSOCKSServer(t)
	fixture := "proxies:\n" + proxyYAML("e2e-port-pool-reach-node", up.addr)
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	targets := localReachabilityTargets(target.URL)
	stack := newE2EStack(t, wallClock{}, nil, func(d *app.Deps) {
		d.ReachabilityTargets = targets
	})
	e := stack.env
	if stack.app.Reachability == nil {
		t.Fatal("App.Reachability is nil")
	}
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-port-pool-reach-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-port-pool-reach-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, data)
	}
	if op := e.waitOperation(resp.Header.Get("Location")); op["kind"] != "source.refresh" {
		t.Fatalf("source refresh operation kind = %v", op["kind"])
	}
	e.waitEngineReady("")
	key := reachNodeKey(t, e, "e2e-port-pool-reach-node")
	e.patchNode(key, map[string]any{"country": "JP"})

	resp, data = e.do(http.MethodPost, "/api/v1/nodes/"+key+"/reachability-check", nil,
		map[string]string{"Idempotency-Key": "e2e-port-pool-reach-check-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("reachability check = %d: %s", resp.StatusCode, data)
	}
	op := e.waitOperation(resp.Header.Get("Location"))
	if op["kind"] != "node.reachability" {
		t.Fatalf("operation kind = %v, want node.reachability", op["kind"])
	}
	result := mustMap(t, op["result"], "operation result")
	reach := mustMap(t, result["reachability"], "result.reachability")
	if reach["status"] != "pass" || reach["stale"] != false {
		t.Fatalf("reachability = %v, want fresh pass", reach)
	}

	stack.app.Failover.RefreshServices(context.Background())
	id := createFailoverEntry(t, e, "port-pool-jp-test", map[string]any{
		"countries": []string{"JP"}, "required_services": []string{"openai"},
	}, map[string]any{"rank_by": "latency"})
	res := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/candidates", id), nil, nil, http.StatusOK)
	route := stack.mgr.RoutingView()
	idx := route.Services[domain.NodeKey(key)]
	if idx.Fresh != true || idx.StaleReason != "" {
		t.Fatalf("published service index = %+v, want fresh with no stale reason", idx)
	}
	if route.Nodes[0].EffectiveCountry() != "jp" {
		t.Fatalf("route effective country = %q, want jp", route.Nodes[0].EffectiveCountry())
	}
	items := res["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("candidates = %d, want 1 (fresh JP OpenAI pass)", len(items))
	}
	if got := mustString(t, mustMap(t, items[0], "candidate")["node_key"], "candidate.node_key"); got != key {
		t.Fatalf("candidate node_key = %q, want %s", got, key)
	}
	t.Logf("probed country=%q effective=%q index.fresh=%v candidates=%d", idx.ExitCountry, route.Nodes[0].EffectiveCountry(), idx.Fresh, len(items))
}

// TestPortPoolManualAdmissionAndLegacyBinding covers the two sides of manual
// target admission:
//   - a new binding or an active target change must be in the port's admitted
//     candidate pool (no global-snapshot bypass);
//   - an existing binding that became over-limit after a rule/health change may
//     still be updated while its target stays the same.
func TestPortPoolManualAdmissionAndLegacyBinding(t *testing.T) {
	t.Run("new and changed target must be admitted", func(t *testing.T) {
		stack, closeFn := openFailoverStack(t, wallClock{}, "")
		defer closeFn()
		e := stack.env
		ctx := context.Background()
		keys := importFailoverNodes(t, e, []string{"tokyo", "osaka"})
		slow, fast := keys["osaka"], keys["tokyo"]
		seedFailoverNode(t, stack.store, slow, "203.0.113.1", "jp", 450)
		seedFailoverNode(t, stack.store, fast, "203.0.113.2", "jp", 120)
		if err := stack.app.Catalog.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		e.waitEngineReady("")
		id := createFailoverEntry(t, e, "port-pool-300", map[string]any{"max_latency_ms": 300}, map[string]any{"rank_by": "latency", "minimize_reuse": true})
		cands := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/candidates", id), nil, nil, http.StatusOK)
		items := cands["items"].([]any)
		if len(items) != 1 || mustMap(t, items[0], "candidate")["node_key"] != fast {
			t.Fatalf("candidates = %v, want only tokyo", items)
		}

		resp, body := e.do(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", id), map[string]any{
			"username": "alice", "enabled": true,
			"target": map[string]any{"kind": "node", "node_key": slow},
		}, nil)
		if resp.StatusCode != 400 && resp.StatusCode != 409 && resp.StatusCode != 422 {
			t.Fatalf("out-of-pool create status = %d, want 4xx: %s", resp.StatusCode, body)
		}
		createStatus := resp.StatusCode
		if got := listFailoverAccounts(t, e, id); len(got) != 0 {
			t.Fatalf("rejected create left accounts: %v", got)
		}

		bob := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", id), map[string]any{
			"username": "bob", "enabled": true,
			"target": map[string]any{"kind": "node", "node_key": fast},
		}, nil, http.StatusCreated)
		bobID := int64(mustNumber(t, bob["id"], "bob.id"))
		resp, body = e.do(http.MethodPatch, fmt.Sprintf("/api/v1/entries/%d/accounts/%d", id, bobID), map[string]any{
			"target": map[string]any{"kind": "node", "node_key": slow},
		}, nil)
		if resp.StatusCode != 400 && resp.StatusCode != 409 && resp.StatusCode != 422 {
			t.Fatalf("out-of-pool target change status = %d, want 4xx: %s", resp.StatusCode, body)
		}
		accounts := listFailoverAccounts(t, e, id)
		if len(accounts) != 1 || accountTargetNode(t, accounts[0]) != fast {
			t.Fatalf("after rejected target change accounts = %v, want bob on tokyo", accounts)
		}
		t.Logf("rejected out-of-pool create status=%d; rejected target change status=%d", createStatus, resp.StatusCode)
	})

	t.Run("existing binding may keep target while editing other fields", func(t *testing.T) {
		stack, closeFn := openFailoverStack(t, wallClock{}, "")
		defer closeFn()
		e := stack.env
		ctx := context.Background()
		keys := importFailoverNodes(t, e, []string{"tokyo", "osaka"})
		slow, fast := keys["osaka"], keys["tokyo"]
		seedFailoverNode(t, stack.store, slow, "203.0.113.1", "jp", 250)
		seedFailoverNode(t, stack.store, fast, "203.0.113.2", "jp", 120)
		if err := stack.app.Catalog.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		e.waitEngineReady("")
		// No failover policy: this subtest isolates manual admission/update and
		// the legacy-binding exception; the port still admits through the same
		// candidate pool (max_latency_ms=300).
		entry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
			"name": "port-pool-legacy", "port": freePort(t), "mode": "specify",
			"filter": map[string]any{"max_latency_ms": 300},
		}, nil, http.StatusCreated)
		id := int64(mustNumber(t, entry["id"], "entry.id"))
		nodeAccessWaitEntryRunning(t, e, id)
		acc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", id), map[string]any{
			"username": "alice", "enabled": true,
			"target": map[string]any{"kind": "node", "node_key": slow},
		}, nil, http.StatusCreated)
		accID := int64(mustNumber(t, acc["id"], "alice.id"))
		if got := accountTargetNode(t, acc); got != slow {
			t.Fatalf("initial target = %q, want osaka", got)
		}

		// The target becomes over-limit while the binding already exists.
		setFailoverNodeLatency(t, stack, slow, "203.0.113.1", "jp", 450)
		updated := e.doOK(http.MethodPatch, fmt.Sprintf("/api/v1/entries/%d/accounts/%d", id, accID), map[string]any{
			"enabled": true,
			"target":  map[string]any{"kind": "node", "node_key": slow},
		}, map[string]string{"If-Match": `"` + mustString(t, acc["revision"], "account.revision") + `"`}, http.StatusOK)
		if got := accountTargetNode(t, updated); got != slow {
			t.Fatalf("legacy target after edit = %q, want unchanged osaka", got)
		}
		switches, err := stack.store.ListAccountFailoverSwitches(ctx, accID, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(switches) != 0 {
			t.Fatalf("legacy edit produced switches: %+v", switches)
		}
		t.Logf("legacy binding on 450ms node kept target=%s after PATCH", accountTargetNode(t, updated))
	})
}
