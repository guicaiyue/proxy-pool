package httpapi

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestEntryCandidatesEndpoint pins the "which nodes does this port use right
// now" read model: only measured nodes inside the latency gate, with their
// latency, and an explicit flag that the engine was not consulted in this test
// environment (no runtime wired).
func TestEntryCandidatesEndpoint(t *testing.T) {
	env := newTestEnv(t)
	fast, slow := int64(120), int64(900)
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_fast", Name: "Fast 01", Protocol: "vless", Country: "JP"},
		Health:   domain.Health{State: domain.HealthHealthy, LatencyMS: &fast},
	})
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_slow", Name: "Slow 01", Protocol: "ss", Country: "HK"},
		Health:   domain.Health{State: domain.HealthHealthy, LatencyMS: &slow},
	})

	resp, body := env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":   "fast",
		"port":   21000,
		"mode":   "random",
		"filter": map[string]any{"max_latency_ms": 500},
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create entry status = %d, body=%s", resp.StatusCode, body)
	}
	entryID := int64(decodeMap(t, body)["id"].(float64))

	resp, body = env.do(http.MethodGet, pathEntryCandidates(entryID), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("candidates status = %d, body=%s", resp.StatusCode, body)
	}
	got := decodeMap(t, body)
	items, _ := got["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("items = %v, want only the fast node", items)
	}
	row, _ := items[0].(map[string]any)
	if row["node_key"] != "nk_fast" || row["name"] != "Fast 01" || row["country"] != "JP" {
		t.Fatalf("candidate row = %v", row)
	}
	if latency, _ := row["latency_ms"].(float64); int64(latency) != 120 {
		t.Fatalf("latency_ms = %v, want 120", row["latency_ms"])
	}
	if row["health_state"] != "healthy" {
		t.Fatalf("health_state = %v", row["health_state"])
	}
	if got["mode"] != "random" {
		t.Fatalf("mode = %v", got["mode"])
	}
	if checked, _ := got["engine_checked"].(bool); checked {
		t.Fatal("engine_checked = true although the test app has no runtime")
	}
	if missing, _ := got["missing_outbound"].([]any); len(missing) != 0 {
		t.Fatalf("missing_outbound = %v, want empty", missing)
	}

	resp, body = env.do(http.MethodGet, pathEntryCandidates(9999), nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")
}

func pathEntryCandidates(id int64) string {
	return fmt.Sprintf("/api/v1/entries/%d/candidates", id)
}
