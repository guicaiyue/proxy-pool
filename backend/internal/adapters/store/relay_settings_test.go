package store

import (
	"context"
	"encoding/base64"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestRelaySettingsExistingControlDocumentAndRoundTrip(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	initial, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writeRawSettingsDoc(t, st, map[string]any{"pepper": base64.StdEncoding.EncodeToString(initial.Pepper), "probe_interval_s": 90})
	legacy, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if legacy.ProbeIntervalS != 90 || legacy.RelayPoolSize != 10 || legacy.RelayMaxLatencyMS != 400 || legacy.RelayScanIntervalS != 14400 || legacy.RelayLandingMinLatencyMS != 700 {
		t.Fatal("missing relay defaults or existing probe interval lost")
	}
	_, err = st.UpdateSettings(ctx, legacy.Revision, func(s *domain.Settings) error {
		s.RelayPoolSize, s.RelayMaxLatencyMS, s.RelayLandingMinLatencyMS, s.RelayScanIntervalS = 7, 64, 155, 7200
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	stored, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Revision == legacy.Revision || stored.RelayPoolSize != 7 || stored.RelayMaxLatencyMS != 64 || stored.RelayLandingMinLatencyMS != 155 || stored.RelayScanIntervalS != 7200 {
		t.Fatal("relay rule update did not persist")
	}
}
