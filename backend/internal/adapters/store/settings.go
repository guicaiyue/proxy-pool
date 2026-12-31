package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const settingsKey = "control"

// settingsDoc is the persisted form of domain.Settings. Pepper is stored
// base64-encoded; it is never part of any API view.
type settingsDoc struct {
	Pepper                    string   `json:"pepper"`
	ProbeLatencyURL           string   `json:"probe_latency_url"`
	ProbeLatencyURLs          []string `json:"probe_latency_urls"`
	ProbeIPURL                string   `json:"probe_ip_url"`
	ProbeIPURLs               []string `json:"probe_ip_urls"`
	ProbeTimeoutMS            int      `json:"probe_timeout_ms"`
	ProbeConcurrency          int      `json:"probe_concurrency"`
	ProbeIntervalS            int      `json:"probe_interval_s"`
	ProbeDownAfter            int      `json:"probe_down_after"`
	ProbeRoundSuspectRatio    float64  `json:"probe_round_suspect_ratio"`
	NodeAccessToleranceMS     int      `json:"node_access_tolerance_ms"`
	NodeAccessProbeIntervalS  int      `json:"node_access_probe_interval_s"`
	EngineDrainTimeoutS       int      `json:"engine_drain_timeout_s"`
	DefaultSourceUserAgent    string   `json:"default_source_user_agent"`
	DefaultSourceTimeoutMS    int      `json:"default_source_timeout_ms"`
	DefaultSourceMaxBytes     int64    `json:"default_source_max_bytes"`
	DefaultSourceSuspectRatio float64  `json:"default_source_suspect_ratio"`
	DNSServers                []string `json:"dns_servers"`
	DNSStrategy               string   `json:"dns_strategy"`
	DNSDisableCache           bool     `json:"dns_disable_cache"`
	DNSTimeoutMS              int      `json:"dns_timeout_ms"`
	ProbeGeoURL               string   `json:"probe_geo_url"`
	ProbeGeoFallbackURL       string   `json:"probe_geo_fallback_url"`
	ProbeGeoTTLS              int      `json:"probe_geo_ttl_s"`
	LogLevel                  string   `json:"log_level"`
}

// normalizeProbeDoc applies the "list is authoritative, single value mirrors
// list[0]" rule to a persisted document. It upgrades an older document that only
// carried the single value into a one-element list and keeps every read and the
// revision hash in agreement with the normalized form.
func normalizeProbeDoc(doc *settingsDoc) {
	doc.ProbeLatencyURLs = domain.NormalizeProbeURLs(doc.ProbeLatencyURLs, doc.ProbeLatencyURL)
	doc.ProbeIPURLs = domain.NormalizeProbeURLs(doc.ProbeIPURLs, doc.ProbeIPURL)
	if len(doc.ProbeLatencyURLs) > 0 {
		doc.ProbeLatencyURL = doc.ProbeLatencyURLs[0]
	}
	if len(doc.ProbeIPURLs) > 0 {
		doc.ProbeIPURL = doc.ProbeIPURLs[0]
	}
}

func docFromSettings(s domain.Settings, pepper []byte) settingsDoc {
	doc := settingsDoc{
		Pepper:                    base64.StdEncoding.EncodeToString(pepper),
		ProbeLatencyURL:           s.ProbeLatencyURL,
		ProbeLatencyURLs:          append([]string{}, s.ProbeLatencyURLs...),
		ProbeIPURL:                s.ProbeIPURL,
		ProbeIPURLs:               append([]string{}, s.ProbeIPURLs...),
		ProbeTimeoutMS:            s.ProbeTimeoutMS,
		ProbeConcurrency:          s.ProbeConcurrency,
		ProbeIntervalS:            s.ProbeIntervalS,
		ProbeDownAfter:            s.ProbeDownAfter,
		ProbeRoundSuspectRatio:    s.ProbeRoundSuspectRatio,
		NodeAccessToleranceMS:     s.NodeAccessToleranceMS,
		NodeAccessProbeIntervalS:  s.NodeAccessProbeIntervalS,
		EngineDrainTimeoutS:       s.EngineDrainTimeoutS,
		DefaultSourceUserAgent:    s.DefaultSourceUserAgent,
		DefaultSourceTimeoutMS:    s.DefaultSourceTimeoutMS,
		DefaultSourceMaxBytes:     s.DefaultSourceMaxBytes,
		DefaultSourceSuspectRatio: s.DefaultSourceSuspectRatio,
		DNSServers:                append([]string{}, s.DNSServers...),
		DNSStrategy:               s.DNSStrategy,
		DNSDisableCache:           s.DNSDisableCache,
		DNSTimeoutMS:              s.DNSTimeoutMS,
		ProbeGeoURL:               s.ProbeGeoURL,
		ProbeGeoFallbackURL:       s.ProbeGeoFallbackURL,
		ProbeGeoTTLS:              s.ProbeGeoTTLS,
		LogLevel:                  s.LogLevel,
	}
	// Persist list[0] back into the single-value mirror so old binaries and
	// older clients keep reading the highest-priority target.
	normalizeProbeDoc(&doc)
	return doc
}

func settingsFromDoc(d settingsDoc, rev string) (domain.Settings, error) {
	pepper, err := base64.StdEncoding.DecodeString(d.Pepper)
	if err != nil {
		return domain.Settings{}, err
	}
	normalizeProbeDoc(&d)
	return domain.Settings{
		Revision:                  rev,
		Pepper:                    pepper,
		ProbeLatencyURL:           d.ProbeLatencyURL,
		ProbeLatencyURLs:          append([]string{}, d.ProbeLatencyURLs...),
		ProbeIPURL:                d.ProbeIPURL,
		ProbeIPURLs:               append([]string{}, d.ProbeIPURLs...),
		ProbeTimeoutMS:            d.ProbeTimeoutMS,
		ProbeConcurrency:          d.ProbeConcurrency,
		ProbeIntervalS:            d.ProbeIntervalS,
		ProbeDownAfter:            d.ProbeDownAfter,
		ProbeRoundSuspectRatio:    d.ProbeRoundSuspectRatio,
		NodeAccessToleranceMS:     d.NodeAccessToleranceMS,
		NodeAccessProbeIntervalS:  d.NodeAccessProbeIntervalS,
		EngineDrainTimeoutS:       d.EngineDrainTimeoutS,
		DefaultSourceUserAgent:    d.DefaultSourceUserAgent,
		DefaultSourceTimeoutMS:    d.DefaultSourceTimeoutMS,
		DefaultSourceMaxBytes:     d.DefaultSourceMaxBytes,
		DefaultSourceSuspectRatio: d.DefaultSourceSuspectRatio,
		DNSServers:                append([]string{}, d.DNSServers...),
		DNSStrategy:               d.DNSStrategy,
		DNSDisableCache:           d.DNSDisableCache,
		DNSTimeoutMS:              d.DNSTimeoutMS,
		ProbeGeoURL:               d.ProbeGeoURL,
		ProbeGeoFallbackURL:       d.ProbeGeoFallbackURL,
		ProbeGeoTTLS:              d.ProbeGeoTTLS,
		LogLevel:                  d.LogLevel,
	}, nil
}

func settingsRevision(d settingsDoc) string {
	raw, err := jsonMarshal(d)
	if err != nil {
		raw = []byte(d.ProbeLatencyURL)
	}
	sum := sha256.Sum256(raw)
	return "set_" + hex.EncodeToString(sum[:16])
}

func defaultSettingsDoc() (settingsDoc, error) {
	pepper, err := domain.GeneratePepper()
	if err != nil {
		return settingsDoc{}, err
	}
	return docFromSettings(domain.DefaultSettings(), pepper), nil
}

func (s *Store) ensureSettings(ctx context.Context) error {
	var value string
	err := s.w.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, settingsKey).Scan(&value)
	if err == nil {
		doc, derr := decodeSettings(value)
		if derr != nil {
			return derr
		}
		if doc.Pepper == "" {
			pepper, perr := domain.GeneratePepper()
			if perr != nil {
				return perr
			}
			doc.Pepper = base64.StdEncoding.EncodeToString(pepper)
			return s.saveSettingsDoc(ctx, doc, nowUTC())
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return mapDBErr(err)
	}
	doc, err := defaultSettingsDoc()
	if err != nil {
		return err
	}
	return s.saveSettingsDoc(ctx, doc, nowUTC())
}

func decodeSettings(value string) (settingsDoc, error) {
	// Start from defaults (without a pepper) so newly added fields get
	// documented defaults and a missing pepper is still detectable.
	doc := docFromSettings(domain.DefaultSettings(), nil)
	// Older documents only stored the single-value mirrors. Clear the new
	// default lists first so decoding cannot let a default list override a
	// stored custom address; the single value below becomes the list.
	doc.ProbeLatencyURLs = nil
	doc.ProbeIPURLs = nil
	if err := decodeUseNumber([]byte(value), &doc); err != nil {
		return settingsDoc{}, err
	}
	// Legacy documents stored auto_chain_* keys. Fall back by key presence
	// (*int pointer, NOT value != 0) so an explicit legacy 0 is preserved and
	// a present new key always wins over the legacy key. Reads do not rewrite
	// disk; the next settings write persists only the new node_access_* keys.
	var keys struct {
		NewTolerance    *int `json:"node_access_tolerance_ms"`
		LegacyTolerance *int `json:"auto_chain_tolerance_ms"`
		NewInterval     *int `json:"node_access_probe_interval_s"`
		LegacyInterval  *int `json:"auto_chain_probe_interval_s"`
	}
	if err := decodeUseNumber([]byte(value), &keys); err != nil {
		return settingsDoc{}, err
	}
	if keys.NewTolerance == nil && keys.LegacyTolerance != nil {
		doc.NodeAccessToleranceMS = *keys.LegacyTolerance
	}
	if keys.NewInterval == nil && keys.LegacyInterval != nil {
		doc.NodeAccessProbeIntervalS = *keys.LegacyInterval
	}
	normalizeProbeDoc(&doc)
	return doc, nil
}

func (s *Store) saveSettingsDoc(ctx context.Context, doc settingsDoc, at time.Time) error {
	raw, err := jsonMarshal(doc)
	if err != nil {
		return err
	}
	_, err = s.w.ExecContext(ctx, `INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		settingsKey, string(raw), fmtTime(at))
	return mapDBErr(err)
}

func (s *Store) readSettings(ctx context.Context) (settingsDoc, string, error) {
	var value string
	err := s.r.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, settingsKey).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		// Settings are seeded at Open; seed on demand as a safety net.
		doc, derr := defaultSettingsDoc()
		if derr != nil {
			return settingsDoc{}, "", derr
		}
		if serr := s.saveSettingsDoc(ctx, doc, nowUTC()); serr != nil {
			return settingsDoc{}, "", serr
		}
		err = s.r.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, settingsKey).Scan(&value)
	}
	if err != nil {
		return settingsDoc{}, "", mapDBErr(err)
	}
	doc, err := decodeSettings(value)
	if err != nil {
		return settingsDoc{}, "", err
	}
	if doc.Pepper == "" {
		pepper, perr := domain.GeneratePepper()
		if perr != nil {
			return settingsDoc{}, "", perr
		}
		doc.Pepper = base64.StdEncoding.EncodeToString(pepper)
		if serr := s.saveSettingsDoc(ctx, doc, nowUTC()); serr != nil {
			return settingsDoc{}, "", serr
		}
	}
	return doc, settingsRevision(doc), nil
}

// GetSettings returns the control-plane settings including the hidden pepper.
func (s *Store) GetSettings(ctx context.Context) (domain.Settings, error) {
	doc, rev, err := s.readSettings(ctx)
	if err != nil {
		return domain.Settings{}, err
	}
	return settingsFromDoc(doc, rev)
}

// UpdateSettings applies mutate with If-Match semantics. A mismatched
// expectRevision returns *domain.PreconditionError carrying the current
// revision.
func (s *Store) UpdateSettings(ctx context.Context, expectRevision string, mutate func(*domain.Settings) error) (domain.Settings, error) {
	doc, rev, err := s.readSettings(ctx)
	if err != nil {
		return domain.Settings{}, err
	}
	if rev != expectRevision {
		return domain.Settings{}, precondition(rev)
	}
	cur, err := settingsFromDoc(doc, rev)
	if err != nil {
		return domain.Settings{}, err
	}
	if err := mutate(&cur); err != nil {
		return domain.Settings{}, err
	}
	newDoc := docFromSettings(cur, cur.Pepper)
	if err := s.saveSettingsDoc(ctx, newDoc, nowUTC()); err != nil {
		return domain.Settings{}, err
	}
	return settingsFromDoc(newDoc, settingsRevision(newDoc))
}
