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

func TestNodeAccessPathHealthRecentSamplesToGen(t *testing.T) {
	at := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	health := domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, EWMAms: 100, P95ms: 150,
		RecentSamples: []domain.NodeAccessPathSample{
			{At: at, LatencyMS: 90, OK: true},
			{At: at.Add(time.Second), LatencyMS: 0, OK: false},
		},
	}
	out := nodeAccessPathHealthToGen(health)
	if out.RecentSamples == nil || len(*out.RecentSamples) != 2 {
		t.Fatalf("recent_samples = %+v", out.RecentSamples)
	}
	first := (*out.RecentSamples)[0]
	second := (*out.RecentSamples)[1]
	if !first.At.Equal(at) || first.LatencyMs != 90 || !first.Ok {
		t.Fatalf("first sample = %+v", first)
	}
	if second.Ok || second.LatencyMs != 0 {
		t.Fatalf("second sample = %+v", second)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"recent_samples"`, `"latency_ms"`, `"ok"`} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("candidate JSON %s missing %s", raw, want)
		}
	}

	// Empty samples are omitted from the JSON view.
	health.RecentSamples = nil
	out = nodeAccessPathHealthToGen(health)
	if out.RecentSamples != nil {
		t.Fatalf("empty recent_samples = %+v, want nil", out.RecentSamples)
	}
	raw, err = json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "recent_samples") {
		t.Fatalf("candidate JSON with empty samples = %s", raw)
	}
}

func TestNodeAccessScanRankToGen(t *testing.T) {
	out := nodeAccessToGen(app.NodeAccessView{
		ReasonCode: app.NodeAccessReasonPrimaryRetained,
		Current:    &app.NodeAccessPath{ScanRank: 1},
		Direct:     &app.NodeAccessPath{ScanRank: 4},
		Candidates: []app.NodeAccessCandidate{{ScanRank: 1}, {ScanRank: 0}},
	})
	if out.Current.ScanRank != 1 || out.Direct.ScanRank != 4 || out.Candidates[0].ScanRank != 1 || out.Candidates[1].ScanRank != 0 {
		t.Fatalf("scan rank conversion: %+v", out)
	}
	if string(out.ReasonCode) != app.NodeAccessReasonPrimaryRetained {
		t.Fatalf("primary-retained reason lost in conversion: %q", out.ReasonCode)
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
