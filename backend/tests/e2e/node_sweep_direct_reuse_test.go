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
// store, runtime, prober and HTTP API: a sweep writes direct-candidate samples
// (Source == "sweep"), a subsequent tier probe round does not dial n:<landing>
// and still leaves the direct candidate fresh with latency and not stale.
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
	// The scan's transit samples will need renewal at the tier horizon,
	// unlike the direct samples freshly collected by the following sweep.
	clock.Advance(2 * domain.NodeAccessTierInterval(domain.NodeTierNormal))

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

	// Run T2 ticks until every landing has hit its deterministic slot once.
	// Direct samples are fresh from the sweep and must be reused, not re-probed
	// via n:<landing>, so the round dials only the ranked standby.
	rec.reset()
	t2Interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	t2Tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	probedLandings := map[string]bool{}
	for i := 0; i < int(t2Interval/t2Tick)+2 && len(probedLandings) < len(landings); i++ {
		clock.Advance(t2Tick)
		if err := stack.app.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatalf("tier round tick %d: %v", i, err)
		}
		for _, tag := range rec.candidateTags() {
			for _, landing := range landings {
				if strings.HasSuffix(tag, "/"+landing) {
					probedLandings[landing] = true
				}
			}
		}
	}
	for _, landing := range landings {
		if !probedLandings[landing] {
			t.Fatalf("tier rounds never probed a transit path of landing %s; tags=%v", landing, rec.candidateTags())
		}
	}
	candTags := rec.candidateTags()
	if len(candTags) == 0 {
		t.Fatal("tier rounds probed no relay candidates at all")
	}
	// Assert the exact probed tag set for each landing: only the rank-2
	// standby, never the already fresh direct primary.
	expectedTransit := map[string]map[string]bool{}
	for _, landing := range landings {
		view := e.doOK(http.MethodGet, "/api/v1/nodes/"+landing+"/access", nil, nil, http.StatusOK)
		want := map[string]bool{}
		for _, raw := range view["candidates"].([]any) {
			c := mustMap(t, raw, "candidate")
			tag := mustString(t, c["tag"], "candidate.tag")
			if c["scan_rank"] == float64(2) && strings.HasPrefix(tag, "p:") && strings.HasSuffix(tag, "/"+landing) {
				want[tag] = true
			}
		}
		if len(want) != 1 {
			t.Fatalf("landing %s rank-2 standby candidates = %v, want one relay", landing, want)
		}
		expectedTransit[landing] = want
	}
	gotTransit := map[string]map[string]bool{}
	for _, tag := range candTags {
		if !strings.HasPrefix(tag, "p:") && !strings.HasPrefix(tag, "n:") {
			t.Fatalf("tier round probed tag %q with no content tag prefix", tag)
		}
		for _, landing := range landings {
			if tag == domain.NodeOutboundTag(domain.NodeKey(landing)) {
				t.Fatalf("tier round dialed direct outbound %s; all candidate tags=%v", tag, candTags)
			}
			if !strings.HasSuffix(tag, "/"+landing) {
				continue
			}
			if !strings.HasPrefix(tag, "p:") {
				t.Fatalf("landing %s probed tag %q, want a transit p: tag", landing, tag)
			}
			if !expectedTransit[landing][tag] {
				t.Fatalf("landing %s probed unexpected tag %q, want one of %v", landing, tag, expectedTransit[landing])
			}
			if gotTransit[landing] == nil {
				gotTransit[landing] = map[string]bool{}
			}
			gotTransit[landing][tag] = true
		}
	}
	for _, landing := range landings {
		if len(gotTransit[landing]) != 1 {
			t.Fatalf("landing %s probed transit tag set = %v, want %v (direct reused)", landing, gotTransit[landing], expectedTransit[landing])
		}
	}

	for _, landing := range landings {
		view := e.doOK(http.MethodGet, "/api/v1/nodes/"+landing+"/access", nil, nil, http.StatusOK)
		direct := mustMap(t, view["direct"], "access.direct")
		if got := int(mustNumber(t, direct["sample_count"], "direct.sample_count")); got != directSamplesAfterSweep[landing] {
			t.Fatalf("landing %s direct sample_count after tier rounds = %d, want unchanged %d", landing, got, directSamplesAfterSweep[landing])
		}
		if direct["latency_ms"] == nil || direct["stale"] != false {
			t.Fatalf("landing %s direct after tier rounds latency/stale wrong: %v", landing, direct)
		}
	}
}
