//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/probe"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type sweepReuseRecordingProber struct {
	inner app.Prober
	mu    sync.Mutex
	tags  []string
}

func (p *sweepReuseRecordingProber) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	if target.Kind == app.ProbeTargetNodeAccessPath {
		p.mu.Lock()
		p.tags = append(p.tags, target.Tag)
		p.mu.Unlock()
	}
	return p.inner.Probe(ctx, target, opts)
}

func (p *sweepReuseRecordingProber) candidateTags() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.tags...)
}

func (p *sweepReuseRecordingProber) reset() {
	p.mu.Lock()
	p.tags = nil
	p.mu.Unlock()
}

// TestNodeSweepDirectCandidateReuseEndToEnd covers the full loop with real
// store, runtime, prober and HTTP API: a manual sweep writes direct-candidate
// samples (Source == "sweep") that never expire by age, and manual measure
// re-probes published paths without changing ranks.
func TestNodeSweepDirectCandidateReuseEndToEnd(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	upT1 := newRewriteSOCKSServer(t, nil, 20*time.Millisecond)
	upT2 := newRewriteSOCKSServer(t, nil, 40*time.Millisecond)
	upT3 := newRewriteSOCKSServer(t, nil, 60*time.Millisecond)
	fixture := "proxies:\n" +
		proxyYAML("e2e-sdr-l1", upL1.addr) +
		proxyYAML("e2e-sdr-l2", upL2.addr) +
		proxyYAML("e2e-sdr-t1", upT1.addr) +
		proxyYAML("e2e-sdr-t2", upT2.addr) +
		proxyYAML("e2e-sdr-t3", upT3.addr)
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
	var rec *sweepReuseRecordingProber
	stack := newE2EStack(t, clock, func(base *probe.Prober) app.Prober {
		rec = &sweepReuseRecordingProber{inner: base}
		return rec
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
		"name": "e2e-sdr-source", "url": sub.URL + "/clash.yaml", "enabled": true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-sdr-source-refresh-1"})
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
	landings := []string{keys["e2e-sdr-l1"], keys["e2e-sdr-l2"]}
	relays := []string{keys["e2e-sdr-t1"], keys["e2e-sdr-t2"], keys["e2e-sdr-t3"]}
	for _, key := range append(append([]string(nil), landings...), relays...) {
		if key == "" {
			t.Fatalf("missing imported node key: %v", keys)
		}
	}
	for _, key := range relays {
		e.patchNode(key, map[string]any{"tags": []string{"transit"}})
	}
	e.waitEngineReady("")
	ctx := context.Background()
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	e.waitEngineReady("")
	for _, key := range relays {
		e.probeNode(key, "e2e-sdr-seed-"+key)
	}
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	stop := startE2ERelayScans(t, ctx, stack)
	waitE2ERelayScan(t, ctx, stack, landings...)
	stop()
	// Samples do not expire by age: advancing past the retired tier horizon is fine.
	clock.Advance(10 * time.Minute)

	res, err := stack.app.Probes.Sweep(ctx)
	if err != nil || !res.Applied || res.Suspect {
		t.Fatalf("Sweep result=%+v err=%v", res, err)
	}
	st := stack.store
	if gotSettings, err := st.GetSettings(ctx); err != nil || len(gotSettings.ProbeLatencyURLs) == 0 || gotSettings.ProbeLatencyURLs[0] != target.URL+"/generate_204" {
		t.Fatalf("expected normalized first probe target %s, got %+v err=%v", target.URL+"/generate_204", gotSettings.ProbeLatencyURLs, err)
	}

	directSamplesAfterSweep := map[string]int{}
	for _, landing := range landings {
		view := e.doOK(http.MethodGet, "/api/v1/nodes/"+landing+"/access", nil, nil, http.StatusOK)
		direct := mustMap(t, view["direct"], "access.direct")
		if direct["source"] != "sweep" {
			t.Fatalf("landing %s direct source = %v, want sweep (direct=%v)", landing, direct["source"], direct)
		}
		if direct["latency_ms"] == nil {
			t.Fatalf("landing %s direct missing latency_ms: %v", landing, direct)
		}
		if direct["stale"] != false {
			t.Fatalf("landing %s direct marked stale right after sweep: %v", landing, direct)
		}
		samples := int(mustNumber(t, direct["sample_count"], "direct.sample_count"))
		if samples < 1 {
			t.Fatalf("landing %s direct sample_count = %d, want >= 1", landing, samples)
		}
		directSamplesAfterSweep[landing] = samples

		// Also verify the candidate row's health map carries Source == "sweep".
		foundDirectRow := false
		for _, raw := range view["candidates"].([]any) {
			c := mustMap(t, raw, "candidate")
			if hops := nodeAccessStrings(t, c["hops"], "candidate.hops"); len(hops) == 1 && hops[0] == landing {
				foundDirectRow = true
				h := mustMap(t, c["health"], "candidate.health")
				if h["source"] != "sweep" || h["stale"] != false || h["latency_ms"] == nil {
					t.Fatalf("landing %s candidate direct health mismatch: %v", landing, h)
				}
			}
		}
		if !foundDirectRow {
			t.Fatalf("landing %s access candidates missing direct candidate", landing)
		}
	}

	// Beyond the retired 180/300s tier TTL, sweep direct samples are still not
	// marked stale by age.
	clock.Advance(10 * time.Minute)
	for _, landing := range landings {
		view := e.doOK(http.MethodGet, "/api/v1/nodes/"+landing+"/access", nil, nil, http.StatusOK)
		direct := mustMap(t, view["direct"], "access.direct")
		if direct["stale"] != false || direct["source"] != "sweep" {
			t.Fatalf("landing %s sweep direct expired by age after 20m: %v", landing, direct)
		}
	}

	// Manual measure re-probes all published paths (including direct), sets
	// their sample source to active and leaves paths_updated_at unchanged.
	for _, landing := range landings {
		beforeView := e.doOK(http.MethodGet, "/api/v1/nodes/"+landing+"/access", nil, nil, http.StatusOK)
		stampBefore := beforeView["paths_updated_at"]
		rec.reset()
		mResp, mBody := e.do(http.MethodPost, "/api/v1/nodes/"+landing+"/access/measure", nil,
			map[string]string{"Idempotency-Key": "sdr-manual-" + landing})
		if mResp.StatusCode != http.StatusAccepted {
			t.Fatalf("manual measure %s: status=%d body=%s", landing, mResp.StatusCode, mBody)
		}
		if op := e.waitOperation(mResp.Header.Get("Location")); op["state"] != "succeeded" {
			t.Fatalf("manual measure operation = %v", op)
		}
		dialed := false
		allTags := rec.candidateTags()
		for _, tag := range allTags {
			if tag == domain.NodeOutboundTag(domain.NodeKey(landing)) {
				dialed = true
			}
			if !strings.HasSuffix(tag, "/"+landing) && tag != domain.NodeOutboundTag(domain.NodeKey(landing)) {
				t.Fatalf("manual measure for %s dialed foreign tag %q (all=%v)", landing, tag, allTags)
			}
		}
		if !dialed {
			t.Fatalf("manual measure did not dial direct tag of %s: %v", landing, allTags)
		}
		view := e.doOK(http.MethodGet, "/api/v1/nodes/"+landing+"/access", nil, nil, http.StatusOK)
		direct := mustMap(t, view["direct"], "access.direct")
		if direct["source"] != "active" || direct["stale"] != false || direct["latency_ms"] == nil {
			t.Fatalf("landing %s direct after manual measure = %v, want active fresh sample", landing, direct)
		}
		if view["paths_updated_at"] != stampBefore {
			t.Fatalf("manual measure changed paths_updated_at for %s: %v -> %v", landing, stampBefore, view["paths_updated_at"])
		}
	}
}
