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

func TestAutoChainCreatePatchListCandidatesAndProbe(t *testing.T) {
	env := newTestEnv(t)
	latA := int64(80)
	latB := int64(120)
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_a", Name: "a", Protocol: "socks", Server: "1.1.1.1", Port: 1080, Country: "JP", Revision: "nd1"},
		Health:   domain.Health{State: domain.HealthHealthy, LatencyMS: &latA},
	})
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_b", Name: "b", Protocol: "socks", Server: "1.1.1.2", Port: 1080, Country: "JP", Revision: "nd1"},
		Health:   domain.Health{State: domain.HealthHealthy, LatencyMS: &latB},
	})

	resp, body := env.do(http.MethodPost, "/api/v1/chains", map[string]any{
		"name":            "auto-one",
		"mode":            "auto",
		"filter":          map[string]any{"countries": []string{"jp"}, "protocols": []string{}, "source_ids": []int{}, "tags": []string{}},
		"min_hops":        1,
		"max_hops":        1,
		"candidate_limit": 2,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create auto chain: %d %s", resp.StatusCode, body)
	}
	chain := decodeMap(t, body)
	if chain["mode"] != "auto" {
		t.Fatalf("mode = %v", chain["mode"])
	}
	hops, _ := chain["hops"].([]any)
	if len(hops) != 1 || hops[0] != "nk_a" {
		t.Fatalf("selected hops = %v, want [nk_a]", hops)
	}
	id := int64(chain["id"].(float64))
	rev := chain["revision"].(string)

	resp, body = env.do(http.MethodGet, "/api/v1/chains/1/candidates", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list candidates: %d %s", resp.StatusCode, body)
	}
	list := decodeMap(t, body)
	items, _ := list["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("candidates = %v", list)
	}
	first := items[0].(map[string]any)
	if first["path_key"] == "" || first["health"] == nil || first["slot"] != float64(0) {
		t.Fatalf("candidate shape = %v", first)
	}

	resp, body = env.do(http.MethodPatch, "/api/v1/chains/1", map[string]any{"max_hops": 1, "candidate_limit": 2}, map[string]string{"If-Match": `"` + rev + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch auto chain: %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodPost, "/api/v1/chains/1/probe", nil, map[string]string{"Idempotency-Key": "auto-chain-probe-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("probe auto chain: %d %s", resp.StatusCode, body)
	}
	if loc := resp.Header.Get("Location"); loc == "" {
		t.Fatal("probe response missing Location")
	}
	_ = id
}

func TestChainCandidateRecentSamplesToGen(t *testing.T) {
	at := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	cand := domain.ChainCandidate{
		ID: 1, ChainID: 2, Slot: 0, Hops: []domain.NodeKey{"nk_a"}, PathKey: "pk", Active: true,
		Health: domain.ChainCandidateHealth{
			State: domain.HealthHealthy, EWMAms: 100, P95ms: 150,
			RecentSamples: []domain.ChainCandidateSample{
				{At: at, LatencyMS: 90, OK: true},
				{At: at.Add(time.Second), LatencyMS: 0, OK: false},
			},
		},
	}
	out := chainCandidateToGen(cand)
	if out.Health.RecentSamples == nil || len(*out.Health.RecentSamples) != 2 {
		t.Fatalf("recent_samples = %+v", out.Health.RecentSamples)
	}
	first := (*out.Health.RecentSamples)[0]
	second := (*out.Health.RecentSamples)[1]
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
	cand.Health.RecentSamples = nil
	out = chainCandidateToGen(cand)
	if out.Health.RecentSamples != nil {
		t.Fatalf("empty recent_samples = %+v, want nil", out.Health.RecentSamples)
	}
	raw, err = json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "recent_samples") {
		t.Fatalf("candidate JSON with empty samples = %s", raw)
	}
}

func TestAutoChainCandidateRecentSamplesAPI(t *testing.T) {
	env := newTestEnv(t)
	lat := int64(80)
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_a", Name: "a", Protocol: "socks", Server: "1.1.1.1", Port: 1080, Country: "JP", Revision: "nd1"},
		Health:   domain.Health{State: domain.HealthHealthy, LatencyMS: &lat},
	})
	resp, body := env.do(http.MethodPost, "/api/v1/chains", map[string]any{
		"name":            "auto-samples",
		"mode":            "auto",
		"filter":          map[string]any{"countries": []string{"jp"}, "protocols": []string{}, "source_ids": []int{}, "tags": []string{}},
		"min_hops":        1,
		"max_hops":        1,
		"candidate_limit": 2,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create auto chain: %d %s", resp.StatusCode, body)
	}
	env.store.mu.Lock()
	cands := append([]domain.ChainCandidate(nil), env.store.candidates[1]...)
	if len(cands) == 0 {
		env.store.mu.Unlock()
		t.Fatal("no candidates persisted")
	}
	pk := cands[0].PathKey
	at := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	env.store.candidateHealth[1] = domain.PathHealthIndex{
		pk: {
			State: domain.HealthHealthy, EWMAms: 90, SampleCount: 2, SuccessCount: 2,
			RecentSamples: []domain.ChainCandidateSample{
				{At: at, LatencyMS: 80, OK: true},
				{At: at.Add(time.Second), LatencyMS: 0, OK: false},
			},
		},
	}
	env.store.mu.Unlock()

	resp, body = env.do(http.MethodGet, "/api/v1/chains/1/candidates", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list candidates: %d %s", resp.StatusCode, body)
	}
	list := decodeMap(t, body)
	items, _ := list["items"].([]any)
	var health map[string]any
	for _, item := range items {
		m := item.(map[string]any)
		if m["path_key"] == pk {
			health, _ = m["health"].(map[string]any)
		}
	}
	if health == nil {
		t.Fatalf("candidate %s not found in %v", pk, items)
	}
	samples, ok := health["recent_samples"].([]any)
	if !ok || len(samples) != 2 {
		t.Fatalf("recent_samples = %#v", health["recent_samples"])
	}
	first := samples[0].(map[string]any)
	second := samples[1].(map[string]any)
	if first["ok"] != true || int(first["latency_ms"].(float64)) != 80 {
		t.Fatalf("first sample = %v", first)
	}
	if second["ok"] != false || int(second["latency_ms"].(float64)) != 0 {
		t.Fatalf("second sample = %v", second)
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
