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

func TestChainCandidateRecentSamplesToGen(t *testing.T) {
	at := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	health := domain.ChainCandidateHealth{
		State: domain.HealthHealthy, EWMAms: 100, P95ms: 150,
		RecentSamples: []domain.ChainCandidateSample{
			{At: at, LatencyMS: 90, OK: true},
			{At: at.Add(time.Second), LatencyMS: 0, OK: false},
		},
	}
	out := chainCandidateHealthToGen(health)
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
	out = chainCandidateHealthToGen(health)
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

func TestSettingsAutoChainProbeIntervalConversionAndAPI(t *testing.T) {
	v := 300
	gs := settingsToGen(domain.Settings{
		Revision: "r1", DNSStrategy: "prefer_ipv4", LogLevel: "info",
		AutoChainProbeIntervalS: v,
	})
	if gs.AutoChainProbeIntervalS == nil || *gs.AutoChainProbeIntervalS != v {
		t.Fatalf("settingsToGen auto_chain_probe_interval_s = %v", gs.AutoChainProbeIntervalS)
	}
	m := settingsPatchToMap(gen.SettingsPatch{AutoChainProbeIntervalS: &v})
	if got, ok := m["auto_chain_probe_interval_s"].(int); !ok || got != v {
		t.Fatalf("settingsPatchToMap auto_chain_probe_interval_s = %#v", m)
	}
	if got := settingsPatchToMap(gen.SettingsPatch{}); got["auto_chain_probe_interval_s"] != nil {
		t.Fatalf("unset patch key present: %#v", got)
	}

	env := newTestEnv(t)
	resp, body := env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings: %d %s", resp.StatusCode, body)
	}
	settings := decodeMap(t, body)
	rawInterval, ok := settings["auto_chain_probe_interval_s"]
	if !ok || int(rawInterval.(float64)) != 0 {
		t.Fatalf("default auto_chain_probe_interval_s = %v, present=%v", rawInterval, ok)
	}
	rev := settings["revision"].(string)
	resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{"auto_chain_probe_interval_s": 600}, map[string]string{"If-Match": `"` + rev + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch auto_chain_probe_interval_s: %d %s", resp.StatusCode, body)
	}
	patched := decodeMap(t, body)
	if int(patched["auto_chain_probe_interval_s"].(float64)) != 600 {
		t.Fatalf("patched auto_chain_probe_interval_s = %v", patched["auto_chain_probe_interval_s"])
	}
	resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{"auto_chain_probe_interval_s": 86401}, map[string]string{"If-Match": `"` + patched["revision"].(string) + `"`})
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	resp, body = env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings after invalid patch: %d %s", resp.StatusCode, body)
	}
	if got := decodeMap(t, body); int(got["auto_chain_probe_interval_s"].(float64)) != 600 {
		t.Fatalf("auto_chain_probe_interval_s changed by invalid patch: %v", got["auto_chain_probe_interval_s"])
	}
}
