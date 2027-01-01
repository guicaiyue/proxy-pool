//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/probe"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type outcomeCaptureProber struct {
	app.Prober
	mu       sync.Mutex
	outcomes []app.ProbeOutcome
}

func (p *outcomeCaptureProber) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	out, err := p.Prober.Probe(ctx, target, opts)
	p.mu.Lock()
	p.outcomes = append(p.outcomes, out)
	p.mu.Unlock()
	return out, err
}

func (p *outcomeCaptureProber) snapshot() []app.ProbeOutcome {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]app.ProbeOutcome(nil), p.outcomes...)
}

// TestNodeAccessProbeMissingTagDialsTagAndSkipsWithoutFailure pins the probe
// behavior after removing candidate path-identity verification: candidate
// probes dial the content-derived tag through DialTag, and when that tag is not
// in the active engine generation DialTag reports "outbound not available",
// which isNodeAccessProbeInfraFailure treats as infrastructure — the candidate
// sample is skipped, no failure is recorded, and the round neither writes chain
// health nor enters the reuse window.
func TestNodeAccessProbeMissingTagDialsTagAndSkipsWithoutFailure(t *testing.T) {
	ctx := context.Background()
	clock := newManualClock(time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC))
	capture := &outcomeCaptureProber{}
	stack := newNodeAccessStack(t, clock, func(base *probe.Prober) app.Prober {
		capture.Prober = base
		return capture
	})

	var httpHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	st := stack.store
	src, err := st.CreateSource(ctx, domain.Source{
		Name: "missing-tag-src", URL: "https://example.test/sub", Kind: domain.SourceKindURL, Enabled: true,
		Schedule: domain.SourceSchedule{IntervalSeconds: 3600}, Priority: 1,
		Options: domain.DefaultSourceOptions(), Headers: map[string]string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	keys := []domain.NodeKey{"nk_miss_r", "nk_miss_l"}
	records := make([]domain.NodeRecord, 0, len(keys))
	for _, k := range keys {
		records = append(records, domain.NodeRecord{NodeConfig: domain.NodeConfig{
			Key: k, Name: string(k), Protocol: "socks", Server: "127.0.0.1", Port: 1,
			Transport: domain.Transport{}, Tags: []string{}, SourceIDs: []int64{}, Config: map[string]any{},
		}})
	}
	run, err := st.CreateSourceRun(ctx, domain.SourceRun{
		SourceID: src.ID, State: domain.SourceRunApplied, Trigger: "manual", StartedAt: clock.Now(),
		NodeCount: len(records), CandidateNodes: records,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ApplySourceRun(ctx, src.ID, run.ID); err != nil {
		t.Fatal(err)
	}

	landing := domain.NodeKey("nk_miss_l")
	hops := []domain.NodeKey{"nk_miss_r", landing}
	wantTag := "p:nk_miss_r/nk_miss_l"
	if got := domain.PathTerminalTag(hops); got != wantTag {
		t.Fatalf("terminal tag = %q, want %q", got, wantTag)
	}
	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatal(err)
	}
	at := clock.Now()
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{{
		LandingNodeKey: landing,
		RelayNodeKey:   hops[0],
		Hops:           hops,
		Tag:            wantTag,
		Active:         true,
		ScanRank:       1,
	}}, &at); err != nil {
		t.Fatal(err)
	}

	// Active engine generation has node outbounds (n:<relay>, n:<landing>) but
	// not the candidate's p:<relay>/<landing> outbound (built before the
	// candidate appeared).
	cfgs, err := st.ListNodeConfigs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := stack.mgr.BuildSpec(app.EngineInput{Policy: domain.PolicySnapshot{}, Nodes: cfgs})
	if err != nil {
		t.Fatalf("BuildSpec: %v", err)
	}
	if _, err := stack.mgr.Apply(ctx, spec); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	// DialTag's own missing-tag error message is recognized by
	// isNodeAccessProbeInfraFailure ("outbound not available").
	_, derr := stack.mgr.DialTag(ctx, wantTag, "tcp", "127.0.0.1", 80)
	if derr == nil || !strings.Contains(derr.Error(), "outbound not available") {
		t.Fatalf("DialTag missing tag error = %v, want message containing 'outbound not available'", derr)
	}

	// Probe the landing's path twice at the same clock instant: both rounds must
	// attempt a fresh probe (not reuse a cached result or advance due), skip the
	// missing tag via infrastructure failure handling, and write no health.
	for round := 1; round <= 2; round++ {
		if _, _, err := stack.app.Probes.ProbeNodeAccessLanding(ctx, landing); err != nil {
			t.Fatalf("ProbeNodeAccessLanding round %d: %v", round, err)
		}
		outcomes := capture.snapshot()
		if len(outcomes) != round {
			t.Fatalf("round %d: prober attempts = %d, want %d (infra skip must not enter reuse window)", round, len(outcomes), round)
		}
		last := outcomes[len(outcomes)-1]
		if last.Target.Kind != app.ProbeTargetNodeAccessPath || last.Target.NodeKey != landing || last.Target.Tag != wantTag {
			t.Fatalf("round %d: probe target = %+v, want node access path landing %s tag %s", round, last.Target, landing, wantTag)
		}
		if last.OK || !strings.Contains(last.Error, "outbound not available") {
			t.Fatalf("round %d: probe outcome = %+v, want OK=false with 'outbound not available'", round, last)
		}
		idx, err := st.GetNodeAccessPathHealth(ctx, landing)
		if err != nil {
			t.Fatal(err)
		}
		if h, ok := idx[wantTag]; ok && (h.FailureCount != 0 || h.ConsecutiveFailures != 0 || h.SampleCount != 0) {
			t.Fatalf("round %d: missing-tag probe recorded path failure/sample: %+v", round, h)
		}
		if len(idx) != 0 {
			t.Fatalf("round %d: missing-tag round wrote path health: %+v", round, idx)
		}
		stored, err := st.GetNodeAccessLanding(ctx, landing)
		if err != nil {
			t.Fatal(err)
		}
		if stored.Health.CheckedAt != nil {
			t.Fatalf("round %d: infra-only round stamped landing health: %+v", round, stored.Health)
		}
	}
	if got := httpHits.Load(); got != 0 {
		t.Fatalf("probe reached HTTP server %d times despite missing outbound tag", got)
	}
}
