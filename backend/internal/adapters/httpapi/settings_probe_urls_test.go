package httpapi

import (
	"net/http"
	"reflect"
	"testing"
)

// settingsProbeURLs reads the ordered probe target groups of one settings view.
func settingsProbeURLs(t *testing.T, body []byte) ([]string, []string) {
	t.Helper()
	m := decodeMap(t, body)
	latency, ok := m["probe_latency_urls"].([]any)
	if !ok || len(latency) == 0 {
		t.Fatalf("probe_latency_urls = %#v, want a non-empty array", m["probe_latency_urls"])
	}
	ips, ok := m["probe_ip_urls"].([]any)
	if !ok || len(ips) == 0 {
		t.Fatalf("probe_ip_urls = %#v, want a non-empty array", m["probe_ip_urls"])
	}
	toStrings := func(in []any) []string {
		out := make([]string, len(in))
		for i, v := range in {
			s, ok := v.(string)
			if !ok {
				t.Fatalf("probe target = %#v, want a string", v)
			}
			out[i] = s
		}
		return out
	}
	return toStrings(latency), toStrings(ips)
}

func TestSettingsProbeURLRoundTrip(t *testing.T) {
	env := newTestEnv(t)

	// GET /settings exposes both the lists and their single-value mirrors, and
	// the mirrors always equal list[0].
	resp, body := env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings: %d %s", resp.StatusCode, body)
	}
	latency, ips := settingsProbeURLs(t, body)
	settings := decodeMap(t, body)
	if settings["probe_latency_url"] != latency[0] {
		t.Fatalf("probe_latency_url = %#v, want %q", settings["probe_latency_url"], latency[0])
	}
	if settings["probe_ip_url"] != ips[0] {
		t.Fatalf("probe_ip_url = %#v, want %q", settings["probe_ip_url"], ips[0])
	}
	rev := settings["revision"].(string)

	wantLatency := []string{"https://hb1.example/204", "https://hb2.example/204", "https://hb3.example/204"}
	wantIPs := []string{"https://ip1.example/json", "https://ip2.example/json"}
	resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{
		"probe_latency_urls": wantLatency,
		"probe_ip_urls":      wantIPs,
	}, map[string]string{"If-Match": `"` + rev + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch settings: %d %s", resp.StatusCode, body)
	}
	latency, ips = settingsProbeURLs(t, body)
	if !reflect.DeepEqual(latency, wantLatency) {
		t.Fatalf("patched latency urls = %#v, want %#v", latency, wantLatency)
	}
	if !reflect.DeepEqual(ips, wantIPs) {
		t.Fatalf("patched ip urls = %#v, want %#v", ips, wantIPs)
	}
	patched := decodeMap(t, body)
	if patched["probe_latency_url"] != wantLatency[0] || patched["probe_ip_url"] != wantIPs[0] {
		t.Fatalf("mirrors = %#v / %#v", patched["probe_latency_url"], patched["probe_ip_url"])
	}
	if patched["revision"] == rev {
		t.Fatalf("revision did not change")
	}

	// A fresh GET returns the same ordered groups and mirrors.
	resp, body = env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings after patch: %d %s", resp.StatusCode, body)
	}
	latency, ips = settingsProbeURLs(t, body)
	if !reflect.DeepEqual(latency, wantLatency) || !reflect.DeepEqual(ips, wantIPs) {
		t.Fatalf("reloaded groups = %#v / %#v", latency, ips)
	}

	// A legacy single-value PATCH still works and collapses the group.
	resp, body = env.do(http.MethodPatch, "/api/v1/settings",
		map[string]any{"probe_latency_url": "https://solo.example/204"},
		map[string]string{"If-Match": `"` + patched["revision"].(string) + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch single value: %d %s", resp.StatusCode, body)
	}
	latency, ips = settingsProbeURLs(t, body)
	if !reflect.DeepEqual(latency, []string{"https://solo.example/204"}) {
		t.Fatalf("legacy patch latency urls = %#v", latency)
	}
	if !reflect.DeepEqual(ips, wantIPs) {
		t.Fatalf("legacy patch touched the ip group: %#v", ips)
	}
}

func TestSettingsProbeURLValidationProblems(t *testing.T) {
	env := newTestEnv(t)
	resp, body := env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings: %d %s", resp.StatusCode, body)
	}
	rev := `"` + decodeMap(t, body)["revision"].(string) + `"`

	tooMany := make([]string, 0, 9)
	for i := 0; i < 9; i++ {
		tooMany = append(tooMany, "https://hb.example/"+string(rune('0'+i)))
	}
	cases := []struct {
		name  string
		patch map[string]any
		path  string
	}{
		{
			name: "list and mirror together",
			patch: map[string]any{
				"probe_ip_url":  "https://a.example/json",
				"probe_ip_urls": []string{"https://b.example/json"},
			},
			path: "probe_ip_urls",
		},
		{
			name:  "too many targets",
			patch: map[string]any{"probe_latency_urls": tooMany},
			path:  "probe_latency_urls",
		},
		{
			name:  "empty list",
			patch: map[string]any{"probe_ip_urls": []string{}},
			path:  "probe_ip_urls",
		},
		{
			name:  "invalid url",
			patch: map[string]any{"probe_latency_urls": []string{"ftp://hb.example/204"}},
			path:  "probe_latency_urls",
		},
		{
			name:  "invalid single value",
			patch: map[string]any{"probe_latency_url": "not-a-url"},
			path:  "probe_latency_url",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := env.do(http.MethodPatch, "/api/v1/settings", tc.patch, map[string]string{"If-Match": rev})
			p := requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
			if p.Errors == nil || len(*p.Errors) == 0 {
				t.Fatalf("problem has no field errors: %+v", p)
			}
			if got := (*p.Errors)[0].Path; got != tc.path {
				t.Fatalf("field path = %q, want %q", got, tc.path)
			}
		})
	}
}
