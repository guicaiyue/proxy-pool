package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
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

func TestSettingsNodeAccessProbeIntervalConversionAndAPI(t *testing.T) {
	v := 300
	gs := settingsToGen(domain.Settings{
		Revision: "r1", DNSStrategy: "prefer_ipv4", LogLevel: "info",
		NodeAccessProbeIntervalS: v,
	})
	if gs.NodeAccessProbeIntervalS == nil || *gs.NodeAccessProbeIntervalS != v {
		t.Fatalf("settingsToGen node_access_probe_interval_s = %v", gs.NodeAccessProbeIntervalS)
	}
	m := settingsPatchToMap(gen.SettingsPatch{NodeAccessProbeIntervalS: &v})
	if got, ok := m["node_access_probe_interval_s"].(int); !ok || got != v {
		t.Fatalf("settingsPatchToMap node_access_probe_interval_s = %#v", m)
	}
	if got := settingsPatchToMap(gen.SettingsPatch{}); got["node_access_probe_interval_s"] != nil {
		t.Fatalf("unset patch key present: %#v", got)
	}

	env := newTestEnv(t)
	resp, body := env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings: %d %s", resp.StatusCode, body)
	}
	settings := decodeMap(t, body)
	rawInterval, ok := settings["node_access_probe_interval_s"]
	if !ok || int(rawInterval.(float64)) != 0 {
		t.Fatalf("default node_access_probe_interval_s = %v, present=%v", rawInterval, ok)
	}
	rev := settings["revision"].(string)
	resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{"node_access_probe_interval_s": 600}, map[string]string{"If-Match": `"` + rev + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch node_access_probe_interval_s: %d %s", resp.StatusCode, body)
	}
	patched := decodeMap(t, body)
	if int(patched["node_access_probe_interval_s"].(float64)) != 600 {
		t.Fatalf("patched node_access_probe_interval_s = %v", patched["node_access_probe_interval_s"])
	}
	resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{"node_access_probe_interval_s": 86401}, map[string]string{"If-Match": `"` + patched["revision"].(string) + `"`})
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	resp, body = env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings after invalid patch: %d %s", resp.StatusCode, body)
	}
	gotMap := decodeMap(t, body)
	if int(gotMap["node_access_probe_interval_s"].(float64)) != 600 {
		t.Fatalf("node_access_probe_interval_s changed by invalid patch: %v", gotMap["node_access_probe_interval_s"])
	}
	if _, ok := gotMap["auto_chain_probe_interval_s"]; ok {
		t.Fatalf("settings response still exposes legacy auto_chain_probe_interval_s: %v", gotMap)
	}
	rev2 := gotMap["revision"].(string)
	for _, legacy := range []string{"auto_chain_probe_interval_s", "auto_chain_tolerance_ms"} {
		resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{legacy: 1}, map[string]string{"If-Match": `"` + rev2 + `"`})
		requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	}
}
