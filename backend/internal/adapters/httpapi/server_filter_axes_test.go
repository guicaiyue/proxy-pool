package httpapi

import (
	"net/http"
	"testing"
)

// TestEntryFilterAxesRoundTrip pins the API side of the new filter axes: they
// survive create/read/patch, an ordinary entry reports an empty system_slot,
// and an unknown IP family is rejected instead of being silently dropped.
func TestEntryFilterAxesRoundTrip(t *testing.T) {
	env := newTestEnv(t)

	resp, body := env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":   "US v4",
		"port":   21010,
		"mode":   "random",
		"filter": map[string]any{"countries": []string{"us"}, "exclude_countries": []string{"hk"}, "ip_families": []string{"v4"}, "max_latency_ms": 500, "quality_tiers": []int{1}},
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create entry status = %d, body=%s", resp.StatusCode, body)
	}
	entry := decodeMap(t, body)
	entryID := int64(entry["id"].(float64))
	if slot, _ := entry["system_slot"].(string); slot != "" {
		t.Fatalf("ordinary entry system_slot = %q, want empty", slot)
	}
	filter, _ := entry["filter"].(map[string]any)
	if got := filter["exclude_countries"]; !equalStrings(got, "hk") {
		t.Fatalf("filter.exclude_countries = %v, want [hk]", got)
	}
	if got := filter["ip_families"]; !equalStrings(got, "v4") {
		t.Fatalf("filter.ip_families = %v, want [v4]", got)
	}
	if got := filter["quality_tiers"]; !equalInts(got, 1) {
		t.Fatalf("filter.quality_tiers = %v, want [1]", got)
	}
	rev := entry["revision"].(string)

	patched, body := env.patchEntry(entryID, rev, map[string]any{
		"filter": map[string]any{"countries": []string{"us"}, "ip_families": []string{"v4", "v6"}, "max_latency_ms": 500},
	})
	if patched.StatusCode != http.StatusOK {
		t.Fatalf("patch filter status = %d, body=%s", patched.StatusCode, body)
	}
	patchedEntry := decodeMap(t, body)
	filter, _ = patchedEntry["filter"].(map[string]any)
	if got := filter["ip_families"]; !equalStrings(got, "v4", "v6") {
		t.Fatalf("patched filter.ip_families = %v, want [v4 v6]", got)
	}
	if got := filter["exclude_countries"]; !equalStrings(got) {
		t.Fatalf("patched filter.exclude_countries = %v, want []", got)
	}

	// An unknown family is a validation error, not an ignored field.
	badResp, badBody := env.patchEntry(entryID, patchedEntry["revision"].(string), map[string]any{
		"filter": map[string]any{"ip_families": []string{"v5"}},
	})
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid ip family status = %d, body=%s", badResp.StatusCode, badBody)
	}

	// An unknown quality tier is rejected the same way.
	badTier, badTierBody := env.patchEntry(entryID, patchedEntry["revision"].(string), map[string]any{
		"filter": map[string]any{"quality_tiers": []int{4}},
	})
	if badTier.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid quality tier status = %d, body=%s", badTier.StatusCode, badTierBody)
	}
}

// equalStrings compares a decoded JSON array against the expected strings.
func equalStrings(v any, want ...string) bool {
	items, ok := v.([]any)
	if !ok {
		return false
	}
	if len(items) != len(want) {
		return false
	}
	for i := range want {
		s, _ := items[i].(string)
		if s != want[i] {
			return false
		}
	}
	return true
}

// equalInts compares a decoded JSON array against the expected integers.
func equalInts(v any, want ...int) bool {
	items, ok := v.([]any)
	if !ok || len(items) != len(want) {
		return false
	}
	for i := range want {
		n, ok := items[i].(float64)
		if !ok || int(n) != want[i] {
			return false
		}
	}
	return true
}
