package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestNodeAccessCandidateToGenCarriesLatestSample(t *testing.T) {
	at := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	lat := int64(90)
	out := nodeAccessToGen(app.NodeAccessView{
		Candidates: []app.NodeAccessCandidate{{
			Tag: "p:nk_a/nk_l", Hops: []domain.NodeKey{"nk_a", "nk_l"},
			Prefix: []domain.NodeKey{"nk_a"}, Active: true, Selected: true,
			LatencyMS: &lat, CheckedAt: &at,
		}},
		Current: &app.NodeAccessPath{
			Tag: "p:nk_a/nk_l", Hops: []domain.NodeKey{"nk_a", "nk_l"},
			Prefix: []domain.NodeKey{"nk_a"}, LatencyMS: &lat, CheckedAt: &at,
		},
	})
	if len(out.Candidates) != 1 {
		t.Fatalf("candidates = %+v", out.Candidates)
	}
	cand := out.Candidates[0]
	if cand.Tag != "p:nk_a/nk_l" || !cand.Active || !cand.Selected {
		t.Fatalf("candidate identity = %+v", cand)
	}
	if cand.LatencyMs == nil || *cand.LatencyMs != 90 || cand.CheckedAt == nil || !cand.CheckedAt.Equal(at) {
		t.Fatalf("candidate sample = %+v", cand)
	}
	raw, err := json.Marshal(cand)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"latency_ms"`, `"checked_at"`} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("candidate JSON %s missing %s", raw, want)
		}
	}
	// The retired path-health snapshot (state/ewma/p95/counts/stale/source/
	// recent_samples) and the scan rank are no longer part of the candidate.
	for _, retired := range []string{`"health"`, `"state"`, `"ewma_ms"`, `"p95_ms"`, `"sample_count"`, `"success_count"`, `"failure_count"`, `"stale"`, `"source"`, `"recent_samples"`, `"scan` + `_rank"`} {
		if strings.Contains(string(raw), retired) {
			t.Fatalf("candidate JSON %s still exposes retired field %s", raw, retired)
		}
	}
	if out.Current == nil || out.Current.LatencyMs == nil || *out.Current.LatencyMs != 90 || out.Current.CheckedAt == nil {
		t.Fatalf("current path sample = %+v", out.Current)
	}
}

func TestNodeAccessPathToGenOmitsStoredRank(t *testing.T) {
	out := nodeAccessToGen(app.NodeAccessView{
		ReasonCode: app.NodeAccessReasonPrimaryRetained,
		Current:    &app.NodeAccessPath{Tag: "p:nk_a/nk_l", Hops: []domain.NodeKey{"nk_a", "nk_l"}},
		Direct:     &app.NodeAccessPath{Tag: "n:nk_l", Hops: []domain.NodeKey{"nk_l"}, Direct: true},
		Candidates: []app.NodeAccessCandidate{{Tag: "p:nk_a/nk_l"}, {Tag: "n:nk_l"}},
	})
	if out.Current == nil || out.Current.Tag != "p:nk_a/nk_l" || out.Direct == nil || out.Direct.Tag != "n:nk_l" || len(out.Candidates) != 2 {
		t.Fatalf("path conversion: %+v", out)
	}
	if string(out.ReasonCode) != app.NodeAccessReasonPrimaryRetained {
		t.Fatalf("primary-retained reason lost in conversion: %q", out.ReasonCode)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "scan"+"_"+"rank") {
		t.Fatalf("response still exposes retired rank field: %s", raw)
	}
}

func TestSettingsRetiredNodeAccessKeysAbsentAndRejected(t *testing.T) {
	env := newTestEnv(t)
	resp, body := env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings: %d %s", resp.StatusCode, body)
	}
	settings := decodeMap(t, body)
	rev := settings["revision"].(string)
	for _, key := range []string{"node_access_tolerance_ms", "node_access_probe_interval_s", "auto_chain_tolerance_ms", "auto_chain_probe_interval_s"} {
		if _, exists := settings[key]; exists {
			t.Errorf("retired setting %q exposed", key)
		}
		resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{key: 1}, map[string]string{"If-Match": `"` + rev + `"`})
		requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	}
	resp, body = env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK || decodeMap(t, body)["revision"] != rev {
		t.Fatalf("settings changed after rejected PATCH: %d %s", resp.StatusCode, body)
	}
}
