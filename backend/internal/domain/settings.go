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

// MaxProbeURLs caps one ordered probe target group.
const MaxProbeURLs = 8

// Settings is the typed control-plane settings document. Secrets (Pepper,
// source headers, account passwords, admin token) are never part of the API
// view and never logged.
type Settings struct {
	Revision string `json:"revision"`
	// Pepper is the node_key credential HMAC key. json:"-" keeps it out of
	// every serialized view.
	Pepper []byte `json:"-"`

	// ProbeLatencyURLs is the authoritative ordered heartbeat target list;
	// ProbeLatencyURL mirrors its first item for older clients. The same rule
	// applies to ProbeIPURLs / ProbeIPURL for the exit-profile targets.
	ProbeLatencyURL           string   `json:"probe_latency_url"`
	ProbeLatencyURLs          []string `json:"probe_latency_urls"`
	ProbeIPURL                string   `json:"probe_ip_url"`
	ProbeIPURLs               []string `json:"probe_ip_urls"`
	ProbeTimeoutMS            int      `json:"probe_timeout_ms"`
	ProbeConcurrency          int      `json:"probe_concurrency"`
	NodeProbeLadderS          []int    `json:"node_probe_ladder_s"`
	ProbeRoundSuspectRatio    float64  `json:"probe_round_suspect_ratio"`
	RelayPoolSize             int      `json:"relay_pool_size"`
	RelayMaxLatencyMS         int      `json:"relay_max_latency_ms"`
	RelayLandingMinLatencyMS  int      `json:"relay_landing_min_latency_ms"`
	RelayScanIntervalS        int      `json:"relay_scan_interval_s"`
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
		ProbeLatencyURLs:          []string{"https://www.gstatic.com/generate_204"},
		ProbeIPURL:                "https://api.ipify.org?format=json",
		ProbeIPURLs:               []string{"https://api.ipify.org?format=json"},
		ProbeTimeoutMS:            8000,
		ProbeConcurrency:          16,
		NodeProbeLadderS:          []int{5, 20, 60, 600, 3600},
		ProbeRoundSuspectRatio:    0.8,
		RelayPoolSize:             10,
		RelayMaxLatencyMS:         400,
		RelayLandingMinLatencyMS:  700,
		RelayScanIntervalS:        14400,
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
	if err := ValidateProbeURLs("probe_latency_urls", NormalizeProbeURLs(s.ProbeLatencyURLs, s.ProbeLatencyURL)); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := ValidateProbeURLs("probe_ip_urls", NormalizeProbeURLs(s.ProbeIPURLs, s.ProbeIPURL)); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if s.ProbeTimeoutMS < 500 || s.ProbeTimeoutMS > 60000 {
		return fmt.Errorf("%w: probe_timeout_ms must be 500..60000", ErrInvalid)
	}
	if s.ProbeConcurrency < 1 || s.ProbeConcurrency > 128 {
		return fmt.Errorf("%w: probe_concurrency must be 1..128", ErrInvalid)
	}
	if err := ValidateNodeProbeLadder(s.NodeProbeLadderS); err != nil {
		return err
	}
	if s.ProbeRoundSuspectRatio <= 0 || s.ProbeRoundSuspectRatio >= 1 {
		return fmt.Errorf("%w: probe_round_suspect_ratio must be in (0,1)", ErrInvalid)
	}
	if s.RelayPoolSize < 1 || s.RelayPoolSize > 16 {
		return fmt.Errorf("%w: relay_pool_size must be 1..16", ErrInvalid)
	}
	if s.RelayMaxLatencyMS < 1 || s.RelayMaxLatencyMS > 60000 {
		return fmt.Errorf("%w: relay_max_latency_ms must be 1..60000", ErrInvalid)
	}
	if s.RelayLandingMinLatencyMS < 1 || s.RelayLandingMinLatencyMS > 60000 {
		return fmt.Errorf("%w: relay_landing_min_latency_ms must be 1..60000", ErrInvalid)
	}
	if s.RelayScanIntervalS < 600 || s.RelayScanIntervalS > 86400 {
		return fmt.Errorf("%w: relay_scan_interval_s must be 600..86400", ErrInvalid)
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

// ValidateNodeProbeLadder checks node_probe_ladder_s: 1..8 strictly increasing
// positive second values, each in 1..86400.
func ValidateNodeProbeLadder(ladder []int) error {
	if len(ladder) < 1 || len(ladder) > 8 {
		return fmt.Errorf("%w: node_probe_ladder_s must have 1..8 entries", ErrInvalid)
	}
	for i, v := range ladder {
		if v < 1 || v > 86400 {
			return fmt.Errorf("%w: node_probe_ladder_s entries must be 1..86400 seconds", ErrInvalid)
		}
		if i > 0 && v <= ladder[i-1] {
			return fmt.Errorf("%w: node_probe_ladder_s must be strictly increasing", ErrInvalid)
		}
	}
	return nil
}

// NormalizeProbeURLs returns the authoritative ordered candidate list of one
// probe target group. The list is authoritative and the single-value mirror is
// only consulted when the list yields no target, so a stored custom address is
// never replaced by a newly introduced default list.
//
// Entries are trimmed, blank entries are dropped and duplicates are removed
// keeping the first occurrence, which preserves the configured priority order.
// It never truncates: callers that accept user input validate the result with
// ValidateProbeURLs and reject too many targets instead of silently dropping
// them.
func NormalizeProbeURLs(list []string, mirror string) []string {
	var out []string
	seen := make(map[string]struct{}, len(list)+1)
	add := func(raw string) {
		v := strings.TrimSpace(raw)
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	for _, raw := range list {
		add(raw)
	}
	if len(out) == 0 {
		add(mirror)
	}
	return out
}

// ValidateProbeURLs validates one normalized probe target group: 1..MaxProbeURLs
// ordered http(s) URLs, each with a host. Error messages carry the field and
// the zero-based index but never the full URL, because a probe target may hold
// credentials or query parameters.
func ValidateProbeURLs(field string, urls []string) error {
	if len(urls) == 0 {
		return fmt.Errorf("%s must contain at least 1 target", field)
	}
	if len(urls) > MaxProbeURLs {
		return fmt.Errorf("%s must contain at most %d targets, got %d", field, MaxProbeURLs, len(urls))
	}
	for i, raw := range urls {
		if !validProbeURL(raw) {
			return fmt.Errorf("%s[%d] must be an http or https URL with a host", field, i)
		}
	}
	return nil
}

// validProbeURL reports whether raw is an absolute http(s) URL with a host.
func validProbeURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	return (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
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
