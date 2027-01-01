package httpapi

import (
	"net/http"
	"testing"
)

func TestGetRelaysEmptyPool(t *testing.T) {
	env := newTestEnv(t)
	resp, body := env.do(http.MethodGet, "/api/v1/relays", nil, map[string]string{"Authorization": ""})
	requireProblem(t, resp, body, http.StatusUnauthorized, "unauthenticated")
	resp, body = env.do(http.MethodGet, "/api/v1/relays", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get relays: %d %s", resp.StatusCode, body)
	}
	items, ok := decodeMap(t, body)["items"].([]any)
	if !ok || len(items) != 0 {
		t.Fatalf("expected empty items array: %s", body)
	}
}

func TestRelaySettingsAPI(t *testing.T) {
	env := newTestEnv(t)
	const path = "/api/v1/settings"
	resp, body := env.do(http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings: %d %s", resp.StatusCode, body)
	}
	settings := decodeMap(t, body)
	patch := make(map[string]any)
	fields := []struct {
		key               string
		initial, min, max int
	}{
		{"relay_pool_size", 10, 1, 16},
		{"relay_max_latency_ms", 400, 1, 60000},
		{"relay_landing_min_latency_ms", 700, 1, 60000},
		{"relay_scan_interval_s", 14400, 600, 86400},
	}
	for _, field := range fields {
		if got := settings[field.key]; got != float64(field.initial) {
			t.Fatalf("default %s = %v, want %d", field.key, got, field.initial)
		}
		patch[field.key] = field.max
	}
	headers := map[string]string{"If-Match": settings["revision"].(string)}
	resp, body = env.do(http.MethodPatch, path, patch, headers)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch settings: %d %s", resp.StatusCode, body)
	}
	updated := decodeMap(t, body)
	headers["If-Match"] = updated["revision"].(string)
	for _, field := range fields {
		if got := updated[field.key]; got != float64(field.max) {
			t.Fatalf("updated %s = %v, want %d", field.key, got, field.max)
		}
		for _, bad := range []any{field.min - 1, field.max + 1, 1.5, "10", nil} {
			resp, body = env.do(http.MethodPatch, path, map[string]any{field.key: bad}, headers)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("patch %s=%v: %d %s", field.key, bad, resp.StatusCode, body)
			}
		}
	}
	resp, body = env.do(http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings after patch: %d %s", resp.StatusCode, body)
	}
	settings = decodeMap(t, body)
	for _, field := range fields {
		if got := settings[field.key]; got != float64(field.max) {
			t.Fatalf("persisted %s = %v, want %d", field.key, got, field.max)
		}
	}
}
