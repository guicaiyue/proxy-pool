package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// writeRawSettingsDoc replaces the persisted control document, emulating a
// document written by an older binary.
func writeRawSettingsDoc(t *testing.T, st *Store, doc map[string]any) {
	t.Helper()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal legacy doc: %v", err)
	}
	if _, err := st.writeDB.ExecContext(context.Background(),
		`UPDATE settings SET value = ? WHERE key = ?`, string(raw), settingsKey); err != nil {
		t.Fatalf("write legacy settings doc: %v", err)
	}
}

func TestSettingsLegacyDocUpgradesProbeURLsToSingleElementList(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// A pre-upgrade document only knows the single-value mirrors. Its custom
	// addresses must survive: the new default lists must not override them.
	writeRawSettingsDoc(t, st, map[string]any{
		"pepper":            base64.StdEncoding.EncodeToString(cur.Pepper),
		"probe_latency_url": "https://custom-hb.example/204",
		"probe_ip_url":      "https://custom-ip.example/json",
	})

	got, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.ProbeLatencyURL != "https://custom-hb.example/204" {
		t.Fatalf("latency mirror = %q", got.ProbeLatencyURL)
	}
	if !reflect.DeepEqual(got.ProbeLatencyURLs, []string{"https://custom-hb.example/204"}) {
		t.Fatalf("latency urls = %#v, want the legacy value only", got.ProbeLatencyURLs)
	}
	if got.ProbeIPURL != "https://custom-ip.example/json" {
		t.Fatalf("ip mirror = %q", got.ProbeIPURL)
	}
	if !reflect.DeepEqual(got.ProbeIPURLs, []string{"https://custom-ip.example/json"}) {
		t.Fatalf("ip urls = %#v, want the legacy value only", got.ProbeIPURLs)
	}
	if !reflect.DeepEqual(got.Pepper, cur.Pepper) {
		t.Fatalf("pepper changed while upgrading the document")
	}
}

func TestSettingsProbeURLDocCodecRules(t *testing.T) {
	// A document that already carries a list wins over a stale mirror, while a
	// group without a list is expanded from its single value.
	doc, err := decodeSettings(`{
		"pepper": "",
		"probe_latency_url": "https://stale.example/204",
		"probe_latency_urls": ["https://hb1.example/204", "https://hb2.example/204"],
		"probe_ip_url": "https://ip.example/json"
	}`)
	if err != nil {
		t.Fatalf("decodeSettings: %v", err)
	}
	if !reflect.DeepEqual(doc.ProbeLatencyURLs, []string{"https://hb1.example/204", "https://hb2.example/204"}) {
		t.Fatalf("latency urls = %#v", doc.ProbeLatencyURLs)
	}
	if doc.ProbeLatencyURL != "https://hb1.example/204" {
		t.Fatalf("latency mirror = %q, want list[0]", doc.ProbeLatencyURL)
	}
	if !reflect.DeepEqual(doc.ProbeIPURLs, []string{"https://ip.example/json"}) {
		t.Fatalf("ip urls = %#v, want the single value expanded", doc.ProbeIPURLs)
	}

	// Saving always writes list[0] back into the mirror.
	s := domain.DefaultSettings()
	s.ProbeLatencyURL = "https://stale.example/204"
	s.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
	s.ProbeIPURL = "https://stale-ip.example/json"
	s.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
	saved := docFromSettings(s, nil)
	if saved.ProbeLatencyURL != "https://hb1.example/204" || saved.ProbeIPURL != "https://ip1.example/json" {
		t.Fatalf("saved mirrors = %q / %q", saved.ProbeLatencyURL, saved.ProbeIPURL)
	}
	if !reflect.DeepEqual(saved.ProbeLatencyURLs, s.ProbeLatencyURLs) || !reflect.DeepEqual(saved.ProbeIPURLs, s.ProbeIPURLs) {
		t.Fatalf("saved lists changed: %#v / %#v", saved.ProbeLatencyURLs, saved.ProbeIPURLs)
	}
}

func TestSettingsProbeURLListRoundTripPreservesOrderAndRevision(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	latency := []string{"https://hb1.example/204", "https://hb2.example/204", "https://hb3.example/204"}
	ips := []string{"https://ip1.example/json", "https://ip2.example/json"}
	updated, err := st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.ProbeLatencyURL = latency[0]
		s.ProbeLatencyURLs = latency
		s.ProbeIPURL = ips[0]
		s.ProbeIPURLs = ips
		return s.Validate()
	})
	if err != nil {
		t.Fatalf("UpdateSettings: %v", err)
	}
	if updated.Revision == cur.Revision {
		t.Fatalf("revision did not change after saving the lists")
	}
	if !reflect.DeepEqual(updated.ProbeLatencyURLs, latency) || updated.ProbeLatencyURL != latency[0] {
		t.Fatalf("updated latency group = %#v / %q", updated.ProbeLatencyURLs, updated.ProbeLatencyURL)
	}
	if !reflect.DeepEqual(updated.ProbeIPURLs, ips) || updated.ProbeIPURL != ips[0] {
		t.Fatalf("updated ip group = %#v / %q", updated.ProbeIPURLs, updated.ProbeIPURL)
	}

	reloaded, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Revision != updated.Revision {
		t.Fatalf("revision changed on reload: %q -> %q", updated.Revision, reloaded.Revision)
	}
	if !reflect.DeepEqual(reloaded.ProbeLatencyURLs, latency) || reloaded.ProbeLatencyURL != latency[0] {
		t.Fatalf("reloaded latency group = %#v / %q", reloaded.ProbeLatencyURLs, reloaded.ProbeLatencyURL)
	}
	if !reflect.DeepEqual(reloaded.ProbeIPURLs, ips) || reloaded.ProbeIPURL != ips[0] {
		t.Fatalf("reloaded ip group = %#v / %q", reloaded.ProbeIPURLs, reloaded.ProbeIPURL)
	}
}
