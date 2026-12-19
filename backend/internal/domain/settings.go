package domain

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
)

// Probe geo lookup defaults.
const (
	DefaultProbeGeoURL         = "http://ip-api.com/batch?fields=status,message,query,countryCode,city,lat,lon,timezone,isp,org,as,asname,proxy,hosting,mobile"
	DefaultProbeGeoFallbackURL = "https://ipwho.is/{ip}"
	DefaultProbeGeoTTLS        = 21600
)

// Settings is the typed control-plane settings document. Secrets (Pepper,
// source headers, account passwords, admin token) are never part of the API
// view and never logged.
type Settings struct {
	Revision string `json:"revision"`
	// Pepper is the node_key credential HMAC key. json:"-" keeps it out of
	// every serialized view.
	Pepper []byte `json:"-"`

	ProbeLatencyURL           string   `json:"probe_latency_url"`
	ProbeIPURL                string   `json:"probe_ip_url"`
	ProbeTimeoutMS            int      `json:"probe_timeout_ms"`
	ProbeConcurrency          int      `json:"probe_concurrency"`
	ProbeIntervalS            int      `json:"probe_interval_s"`
	ProbeDownAfter            int      `json:"probe_down_after"`
	ProbeRoundSuspectRatio    float64  `json:"probe_round_suspect_ratio"`
	AutoChainToleranceMS      int      `json:"auto_chain_tolerance_ms"`
	AutoChainProbeIntervalS   int      `json:"auto_chain_probe_interval_s"`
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

// DefaultSettings returns the documented defaults.
func DefaultSettings() Settings {
	return Settings{
		ProbeLatencyURL:           "https://www.gstatic.com/generate_204",
		ProbeIPURL:                "https://api.ipify.org?format=json",
		ProbeTimeoutMS:            8000,
		ProbeConcurrency:          16,
		ProbeIntervalS:            300,
		ProbeDownAfter:            3,
		ProbeRoundSuspectRatio:    0.8,
		AutoChainToleranceMS:      50,
		EngineDrainTimeoutS:       30,
		DefaultSourceUserAgent:    "proxy-pool/1.0",
		DefaultSourceTimeoutMS:    20000,
		DefaultSourceMaxBytes:     4 << 20,
		DefaultSourceSuspectRatio: 0.6,
		DNSServers:                []string{},
		DNSStrategy:               DefaultDNSStrategy,
		DNSDisableCache:           DefaultDNSDisableCache,
		DNSTimeoutMS:              DefaultDNSTimeoutMS,
		ProbeGeoURL:               DefaultProbeGeoURL,
		ProbeGeoFallbackURL:       DefaultProbeGeoFallbackURL,
		ProbeGeoTTLS:              DefaultProbeGeoTTLS,
		LogLevel:                  "info",
	}
}

// Validate checks the settings bounds.
func (s Settings) Validate() error {
	if u, err := url.Parse(s.ProbeLatencyURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: probe_latency_url must be http or https", ErrInvalid)
	}
	if u, err := url.Parse(s.ProbeIPURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: probe_ip_url must be http or https", ErrInvalid)
	}
	if s.ProbeTimeoutMS < 500 || s.ProbeTimeoutMS > 60000 {
		return fmt.Errorf("%w: probe_timeout_ms must be 500..60000", ErrInvalid)
	}
	if s.ProbeConcurrency < 1 || s.ProbeConcurrency > 128 {
		return fmt.Errorf("%w: probe_concurrency must be 1..128", ErrInvalid)
	}
	if s.ProbeIntervalS < 10 || s.ProbeIntervalS > 86400 {
		return fmt.Errorf("%w: probe_interval_s must be 10..86400", ErrInvalid)
	}
	if s.ProbeDownAfter < 1 || s.ProbeDownAfter > 100 {
		return fmt.Errorf("%w: probe_down_after must be 1..100", ErrInvalid)
	}
	if s.ProbeRoundSuspectRatio <= 0 || s.ProbeRoundSuspectRatio >= 1 {
		return fmt.Errorf("%w: probe_round_suspect_ratio must be in (0,1)", ErrInvalid)
	}
	if s.AutoChainToleranceMS < 0 || s.AutoChainToleranceMS > 5000 {
		return fmt.Errorf("%w: auto_chain_tolerance_ms must be 0..5000", ErrInvalid)
	}
	if s.AutoChainProbeIntervalS < 0 || s.AutoChainProbeIntervalS > 86400 {
		return fmt.Errorf("%w: auto_chain_probe_interval_s must be 0..86400", ErrInvalid)
	}
	if s.EngineDrainTimeoutS < 1 || s.EngineDrainTimeoutS > 3600 {
		return fmt.Errorf("%w: engine_drain_timeout_s must be 1..3600", ErrInvalid)
	}
	if strings.TrimSpace(s.DefaultSourceUserAgent) == "" {
		return fmt.Errorf("%w: default_source_user_agent is required", ErrInvalid)
	}
	if s.DefaultSourceTimeoutMS < 1000 || s.DefaultSourceTimeoutMS > 120000 {
		return fmt.Errorf("%w: default_source_timeout_ms must be 1000..120000", ErrInvalid)
	}
	if s.DefaultSourceMaxBytes < 1024 || s.DefaultSourceMaxBytes > 64<<20 {
		return fmt.Errorf("%w: default_source_max_bytes must be 1024..67108864", ErrInvalid)
	}
	if s.DefaultSourceSuspectRatio <= 0 || s.DefaultSourceSuspectRatio > 1 {
		return fmt.Errorf("%w: default_source_suspect_ratio must be in (0,1]", ErrInvalid)
	}
	for _, srv := range s.DNSServers {
		if err := ValidateDNSServer(srv); err != nil {
			return fmt.Errorf("%w: dns_servers: %v", ErrInvalid, err)
		}
	}
	if !ValidDNSStrategy(s.DNSStrategy) {
		return fmt.Errorf("%w: dns_strategy must be as_is, prefer_ipv4, prefer_ipv6, ipv4_only or ipv6_only", ErrInvalid)
	}
	if s.DNSTimeoutMS < 100 || s.DNSTimeoutMS > 30000 {
		return fmt.Errorf("%w: dns_timeout_ms must be 100..30000", ErrInvalid)
	}
	if strings.TrimSpace(s.ProbeGeoURL) != "" {
		if u, err := url.Parse(s.ProbeGeoURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("%w: probe_geo_url must be http or https, or empty to disable", ErrInvalid)
		}
	}
	if strings.TrimSpace(s.ProbeGeoFallbackURL) != "" {
		if u, err := url.Parse(s.ProbeGeoFallbackURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("%w: probe_geo_fallback_url must be http or https, or empty to disable", ErrInvalid)
		}
	}
	if s.ProbeGeoTTLS < 0 || s.ProbeGeoTTLS > 2592000 {
		return fmt.Errorf("%w: probe_geo_ttl_s must be 0..2592000", ErrInvalid)
	}
	switch s.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("%w: log_level must be debug, info, warn or error", ErrInvalid)
	}
	return nil
}

// GeneratePepper returns a fresh 32-byte HMAC pepper as hex text.
func GeneratePepper() ([]byte, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	out := make([]byte, hex.EncodedLen(len(buf)))
	hex.Encode(out, buf)
	return out, nil
}
