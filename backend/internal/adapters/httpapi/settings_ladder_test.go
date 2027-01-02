package httpapi

import (
	"fmt"
	"net/http"
	"testing"
)

func TestSettingsLadderPatchValidationAndRoundTrip(t *testing.T) {
	env := newTestEnv(t)

	resp, body := env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings: %d %s", resp.StatusCode, body)
	}
	m := decodeMap(t, body)
	rev := m["revision"].(string)
	defLadder, ok := m["node_probe_ladder_s"].([]any)
	if !ok || fmt.Sprint(defLadder) != "[5 20 60 600 3600]" {
		t.Fatalf("default node_probe_ladder_s = %#v", m["node_probe_ladder_s"])
	}
	if _, exists := m["probe_down_after"]; exists {
		t.Fatalf("retired probe_down_after still exposed: %v", m)
	}

	patch := func(payload map[string]any, wantStatus int) (map[string]any, []byte) {
		t.Helper()
		p, b := env.do(http.MethodPatch, "/api/v1/settings", payload, map[string]string{"If-Match": `"` + rev + `"`})
		if p.StatusCode != wantStatus {
			t.Fatalf("PATCH %v status = %d, want %d: %s", payload, p.StatusCode, wantStatus, b)
		}
		return decodeMap(t, b), b
	}

	// Retired probe_down_after is rejected with 400.
	patch(map[string]any{"probe_down_after": 3}, http.StatusBadRequest)

	invalid := []any{
		[]any{},                          // length 0
		[]any{1, 2, 3, 4, 5, 6, 7, 8, 9}, // length 9 (>8)
		[]any{5, 5},                      // duplicate not strictly increasing
		[]any{20, 5},                     // decreasing
		[]any{0, 10},                     // < minimum 1
		[]any{-5, 10},                    // negative
		[]any{10, 86401},                 // > maximum 86400
		[]any{1.5, 5},                    // non-integer item (JSON unmarshal rejects)
		"5,20",                           // non-array
		nil,                              // explicit null must be 400
	}
	for _, v := range invalid {
		t.Run(fmt.Sprintf("invalid_%v", v), func(t *testing.T) {
			patch(map[string]any{"node_probe_ladder_s": v}, http.StatusBadRequest)
		})
	}

	// Failed PATCHes must not have changed settings revision.
	_, afterBody := env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if r := decodeMap(t, afterBody)["revision"].(string); r != rev {
		t.Fatalf("failed PATCH mutated settings revision: %s -> %s", rev, r)
	}

	for _, valid := range [][]any{
		{3, 15, 45},
		{10},
		{1, 86400},
	} {
		got, raw := patch(map[string]any{"node_probe_ladder_s": valid}, http.StatusOK)
		ladder, ok := got["node_probe_ladder_s"].([]any)
		if !ok || fmt.Sprint(ladder) != fmt.Sprint(valid) {
			t.Fatalf("PATCH valid %v returned %#v body=%s", valid, ladder, raw)
		}
		if got["revision"].(string) == rev {
			t.Fatalf("valid PATCH did not advance revision")
		}
		rev = got["revision"].(string)
	}
}
