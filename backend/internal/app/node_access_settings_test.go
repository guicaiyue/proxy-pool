package app

import (
	"context"
	"strings"
	"testing"
)

func int64Ptr(v int64) *int64 { return &v }

func TestSettingsRetiredNodeAccessKeysRejected(t *testing.T) {
	store := newMemStore()
	store.settings.Revision = "set_1"
	a := newTestApp(t, store, &fakeEngine{})
	ctx := context.Background()
	for _, legacy := range []string{"node_access_tolerance_ms", "node_access_probe_interval_s", "auto_chain_tolerance_ms", "auto_chain_probe_interval_s"} {
		_, err := a.Settings.Patch(ctx, "set_1", map[string]any{legacy: 10})
		if err == nil {
			t.Fatalf("legacy setting key %s must be rejected by API whitelist", legacy)
		}
		if code, detail := CodeOf(err); code != CodeValidationFailed || !strings.Contains(detail, "unknown or read-only setting") {
			t.Fatalf("legacy setting key %s error = code %q detail %q, want validation failure for an unknown setting", legacy, code, detail)
		}
	}
	// The rejected patches must not have mutated the stored settings.
	got, err := store.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != "set_1" {
		t.Fatalf("settings revision after rejected legacy patches = %q, want set_1", got.Revision)
	}
}
