package httpapi

import (
	"net/http"
	"strconv"
	"testing"
)

// TestChainFilterRejectsEntryOnlyAxes pins that the quality-tier and latency
// gates stay entry-only: a chain write carrying them is a validation error
// rather than a silently ignored (or silently applied) constraint. Chains draw
// candidates by their own rules, so accepting the fields would make the API
// claim a gate the chain runtime never enforces.
func TestChainFilterRejectsEntryOnlyAxes(t *testing.T) {
	env := newNodeChainEnv(t)
	seedHealthyNode(env.store, "nk_l", "US")
	seedHealthyNode(env.store, "nk_a", "JP")

	cases := []struct {
		name   string
		filter map[string]any
	}{
		{"quality_tiers", map[string]any{"quality_tiers": []int{1}}},
		{"max_latency_ms", map[string]any{"max_latency_ms": 500}},
	}
	for _, tc := range cases {
		resp, body := env.do(http.MethodPost, "/api/v1/chains", map[string]any{
			"name": "auto-" + tc.name, "mode": "auto", "filter": tc.filter,
		}, nil)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("chain create with %s: status = %d, want 400, body=%s", tc.name, resp.StatusCode, body)
		}
	}

	// A plain auto chain still creates, and patching its filter with an
	// entry-only axis is rejected the same way.
	resp, body := env.do(http.MethodPost, "/api/v1/chains", map[string]any{
		"name": "auto-plain", "mode": "auto",
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create plain chain: %d %s", resp.StatusCode, body)
	}
	chain := decodeMap(t, body)
	id := int64(chain["id"].(float64))
	rev := chain["revision"].(string)
	for _, tc := range cases {
		patched, pbody := env.do(http.MethodPatch, "/api/v1/chains/"+strconv.FormatInt(id, 10), map[string]any{
			"filter": tc.filter,
		}, map[string]string{"If-Match": `"` + rev + `"`})
		if patched.StatusCode != http.StatusBadRequest {
			t.Fatalf("chain patch with %s: status = %d, want 400, body=%s", tc.name, patched.StatusCode, pbody)
		}
	}
}
