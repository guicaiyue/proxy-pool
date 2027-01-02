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

	// The sweep consolidates onto the current (direct) path and refreshes its
	// path row sample; the retired sample-source/stale/sample_count evidence no
	// longer exists on the path DTO.
	retired := []string{"source", "stale", "sample_count", "success_count", "ewma_ms", "failure_count", "state", "health"}
	for _, landing := range landings {
		view := e.doOK(http.MethodGet, "/api/v1/nodes/"+landing+"/access", nil, nil, http.StatusOK)
		if view["stale"] != false {
			t.Fatalf("landing %s view marked stale right after sweep: %v", landing, view)
		}
		direct := mustMap(t, view["direct"], "access.direct")
		for _, field := range retired {
			if _, has := direct[field]; has {
				t.Fatalf("landing %s direct exposes retired field %q: %v", landing, field, direct)
			}
		}
		if direct["latency_ms"] == nil || direct["checked_at"] == nil {
			t.Fatalf("landing %s direct missing the sweep-measured sample: %v", landing, direct)
		}
		cands := nodeAccessMapItems(t, view["candidates"], "access.candidates")
		if len(cands) != 1 {
			t.Fatalf("landing %s candidates = %d, want the single current path", landing, len(cands))
		}
		c := cands[0]
		for _, field := range retired {
			if _, has := c[field]; has {
				t.Fatalf("landing %s candidate exposes retired field %q: %v", landing, field, c)
			}
		}
		if hops := nodeAccessStrings(t, c["hops"], "candidate.hops"); len(hops) != 1 || hops[0] != landing {
			t.Fatalf("landing %s candidate is not the direct path: %v", landing, c)
		}
		if c["latency_ms"] == nil || c["checked_at"] == nil {
			t.Fatalf("landing %s candidate missing the sweep-measured sample: %v", landing, c)
		}
	}

	// Path samples never expire by age: the sweep direct sample is still the
	// effective latency after another ten minutes.
	clock.Advance(10 * time.Minute)
	for _, landing := range landings {
		view := e.doOK(http.MethodGet, "/api/v1/nodes/"+landing+"/access", nil, nil, http.StatusOK)
		if view["stale"] != false {
			t.Fatalf("landing %s view marked stale by age after 20m: %v", landing, view)
		}
		direct := mustMap(t, view["direct"], "access.direct")
		if direct["latency_ms"] == nil || direct["checked_at"] == nil {
			t.Fatalf("landing %s sweep direct decayed by age after 20m: %v", landing, direct)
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
		if view["stale"] != false || direct["latency_ms"] == nil || direct["checked_at"] == nil {
			t.Fatalf("landing %s direct after manual measure = %v, want a refreshed path sample", landing, direct)
		}
		if view["paths_updated_at"] != stampBefore {
			t.Fatalf("manual measure changed paths_updated_at for %s: %v -> %v", landing, stampBefore, view["paths_updated_at"])
		}
	}
}
