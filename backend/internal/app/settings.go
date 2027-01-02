package app

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// settingsKeys is the whitelist of PATCH /settings keys.
var settingsKeys = map[string]bool{
	"probe_latency_url":            true,
	"probe_latency_urls":           true,
	"probe_ip_url":                 true,
	"probe_ip_urls":                true,
	"probe_timeout_ms":             true,
	"node_probe_ladder_s":          true,
	"probe_concurrency":            true,
	"probe_round_suspect_ratio":    true,
	"engine_drain_timeout_s":       true,
	"default_source_user_agent":    true,
	"default_source_timeout_ms":    true,
	"default_source_max_bytes":     true,
	"default_source_suspect_ratio": true,
	"dns_servers":                  true,
	"dns_strategy":                 true,
	"dns_disable_cache":            true,
	"dns_timeout_ms":               true,
	"probe_geo_url":                true,
	"probe_geo_fallback_url":       true,
	"probe_geo_ttl_s":              true,
	"relay_pool_size":              true,
	"relay_max_latency_ms":         true,
	"relay_landing_min_latency_ms": true,
	"relay_scan_interval_s":        true,
	"log_level":                    true,
}

// probeURLGroups pairs each ordered probe target list with the single-value
// key that mirrors its first item.
var probeURLGroups = []struct {
	list   string
	mirror string
}{
	{list: "probe_latency_urls", mirror: "probe_latency_url"},
	{list: "probe_ip_urls", mirror: "probe_ip_url"},
}

// SettingsService implements /settings.
type SettingsService struct {
	clock     Clock
	store     Store
	bus       EventBus
	scheduler Scheduler
	catalog   *CatalogService
}

// Get returns the current settings.
func (s *SettingsService) Get(ctx context.Context) (domain.Settings, error) {
	v, err := s.store.GetSettings(ctx)
	if err != nil {
		return domain.Settings{}, mapStoreErr(err)
	}
	return v, nil
}

// Patch applies a whitelisted partial update with If-Match semantics.
func (s *SettingsService) Patch(ctx context.Context, expectRevision string, patch map[string]any) (domain.Settings, error) {
	cur, err := s.store.GetSettings(ctx)
	if err != nil {
		return domain.Settings{}, mapStoreErr(err)
	}
	if expectRevision == "" {
		return domain.Settings{}, PreconditionError("If-Match revision is required", cur.Revision)
	}
	if expectRevision != cur.Revision {
		return domain.Settings{}, PreconditionError("revision does not match", cur.Revision)
	}
	if len(patch) == 0 {
		return cur, nil
	}
	keys := make([]string, 0, len(patch))
	for k := range patch {
		if !settingsKeys[k] {
			return domain.Settings{}, ValidationErrorf(k, "unknown or read-only setting")
		}
		keys = append(keys, k)
	}
	// Reject a list together with its own mirror before applying anything:
	// applying them one by one would make the outcome depend on map iteration
	// order instead of the documented list-wins rule.
	if err := checkProbeURLGroupConflict(patch); err != nil {
		return domain.Settings{}, err
	}
	updated, err := s.store.UpdateSettings(ctx, expectRevision, func(st *domain.Settings) error {
		for k, v := range patch {
			if err := applySetting(st, k, v); err != nil {
				return err
			}
		}
		return st.Validate()
	})
	if err != nil {
		return domain.Settings{}, mapStoreErr(err)
	}
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
		if s.catalog.nodeAccess != nil &&
			(cur.RelayPoolSize != updated.RelayPoolSize || cur.RelayMaxLatencyMS != updated.RelayMaxLatencyMS ||
				cur.RelayLandingMinLatencyMS != updated.RelayLandingMinLatencyMS || cur.RelayScanIntervalS != updated.RelayScanIntervalS) {
			s.catalog.nodeAccess.wakeRelayDiscovery()
		}
	}
	publish(ctx, s.bus, s.clock, domain.EventSettingsChanged, map[string]any{"keys": keys})
	return updated, nil
}

// checkProbeURLGroupConflict rejects a PATCH that sends both the ordered list
// and the single-value mirror of the same probe target group.
func checkProbeURLGroupConflict(patch map[string]any) error {
	for _, g := range probeURLGroups {
		_, hasList := patch[g.list]
		_, hasMirror := patch[g.mirror]
		if hasList && hasMirror {
			return ValidationErrorf(g.list,
				"%s and %s cannot be sent together; send %s to replace the whole list or %s to replace it with a single target",
				g.list, g.mirror, g.list, g.mirror)
		}
	}
	return nil
}

// applyProbeURLGroup normalizes one submitted probe target group and writes the
// result into the settings, keeping the single-value mirror at list[0].
func applyProbeURLGroup(field string, urls []string, list *[]string, mirror *string) error {
	normalized := domain.NormalizeProbeURLs(urls, "")
	if err := domain.ValidateProbeURLs(field, normalized); err != nil {
		return ValidationErrorf(field, "%v", err)
	}
	*list = normalized
	*mirror = normalized[0]
	return nil
}

func applySetting(st *domain.Settings, key string, raw any) error {
	switch key {
	case "probe_latency_url":
		v, ok := asString(raw)
		if !ok {
			return ValidationErrorf(key, "must be a string")
		}
		// A legacy single-value update replaces the whole group with that one
		// target, so an old client that edits the address clears the backups.
		return applyProbeURLGroup(key, []string{v}, &st.ProbeLatencyURLs, &st.ProbeLatencyURL)
	case "probe_latency_urls":
		v, ok := asStringSlice(raw)
		if !ok {
			return ValidationErrorf(key, "must be an array of strings")
		}
		return applyProbeURLGroup(key, v, &st.ProbeLatencyURLs, &st.ProbeLatencyURL)
	case "probe_ip_url":
		v, ok := asString(raw)
		if !ok {
			return ValidationErrorf(key, "must be a string")
		}
		return applyProbeURLGroup(key, []string{v}, &st.ProbeIPURLs, &st.ProbeIPURL)
	case "probe_ip_urls":
		v, ok := asStringSlice(raw)
		if !ok {
			return ValidationErrorf(key, "must be an array of strings")
		}
		return applyProbeURLGroup(key, v, &st.ProbeIPURLs, &st.ProbeIPURL)
	case "probe_timeout_ms":
		v, ok := asInt(raw)
		if !ok {
			return ValidationErrorf(key, "must be an integer")
		}
		st.ProbeTimeoutMS = v
	case "probe_concurrency":
		v, ok := asInt(raw)
		if !ok {
			return ValidationErrorf(key, "must be an integer")
		}
		st.ProbeConcurrency = v
	case "node_probe_ladder_s":
		v, ok := asIntSlice(raw)
		if !ok {
			return ValidationErrorf(key, "must be an array of integers")
		}
		if err := domain.ValidateNodeProbeLadder(v); err != nil {
			return ValidationErrorf(key, "must contain 1..8 strictly increasing integers in 1..86400")
		}
		st.NodeProbeLadderS = v
	case "probe_round_suspect_ratio":
		v, ok := asFloat(raw)
		if !ok {
			return ValidationErrorf(key, "must be a number")
		}
		st.ProbeRoundSuspectRatio = v
	case "engine_drain_timeout_s":
		v, ok := asInt(raw)
		if !ok {
			return ValidationErrorf(key, "must be an integer")
		}
		st.EngineDrainTimeoutS = v
	case "default_source_user_agent":
		v, ok := asString(raw)
		if !ok {
			return ValidationErrorf(key, "must be a string")
		}
		st.DefaultSourceUserAgent = v
	case "default_source_timeout_ms":
		v, ok := asInt(raw)
		if !ok {
			return ValidationErrorf(key, "must be an integer")
		}
		st.DefaultSourceTimeoutMS = v
	case "default_source_max_bytes":
		v, ok := asInt64(raw)
		if !ok {
			return ValidationErrorf(key, "must be an integer")
		}
		st.DefaultSourceMaxBytes = v
	case "default_source_suspect_ratio":
		v, ok := asFloat(raw)
		if !ok {
			return ValidationErrorf(key, "must be a number")
		}
		st.DefaultSourceSuspectRatio = v
	case "dns_servers":
		v, ok := asStringSlice(raw)
		if !ok {
			return ValidationErrorf(key, "must be an array of strings")
		}
		for _, srv := range v {
			if err := domain.ValidateDNSServer(srv); err != nil {
				return ValidationErrorf(key, "%v", err)
			}
		}
		if v == nil {
			v = []string{}
		}
		st.DNSServers = v
	case "dns_strategy":
		v, ok := asString(raw)
		if !ok {
			return ValidationErrorf(key, "must be a string")
		}
		v = strings.ToLower(strings.TrimSpace(v))
		if !domain.ValidDNSStrategy(v) {
			return ValidationErrorf(key, "must be as_is, prefer_ipv4, prefer_ipv6, ipv4_only or ipv6_only")
		}
		st.DNSStrategy = v
	case "dns_disable_cache":
		v, ok := raw.(bool)
		if !ok {
			return ValidationErrorf(key, "must be a boolean")
		}
		st.DNSDisableCache = v
	case "dns_timeout_ms":
		v, ok := asInt(raw)
		if !ok {
			return ValidationErrorf(key, "must be an integer")
		}
		st.DNSTimeoutMS = v
	case "probe_geo_url":
		v, ok := asString(raw)
		if !ok {
			return ValidationErrorf(key, "must be a string")
		}
		st.ProbeGeoURL = strings.TrimSpace(v)
	case "probe_geo_fallback_url":
		v, ok := asString(raw)
		if !ok {
			return ValidationErrorf(key, "must be a string")
		}
		st.ProbeGeoFallbackURL = strings.TrimSpace(v)
	case "probe_geo_ttl_s":
		v, ok := asInt(raw)
		if !ok {
			return ValidationErrorf(key, "must be an integer")
		}
		st.ProbeGeoTTLS = v
	case "relay_pool_size", "relay_max_latency_ms", "relay_landing_min_latency_ms", "relay_scan_interval_s":
		v, ok := asInt(raw)
		if !ok {
			return ValidationErrorf(key, "must be an integer")
		}
		switch key {
		case "relay_pool_size":
			st.RelayPoolSize = v
		case "relay_max_latency_ms":
			st.RelayMaxLatencyMS = v
		case "relay_landing_min_latency_ms":
			st.RelayLandingMinLatencyMS = v
		case "relay_scan_interval_s":
			st.RelayScanIntervalS = v
		}
	case "log_level":
		v, ok := asString(raw)
		if !ok {
			return ValidationErrorf(key, "must be a string")
		}
		st.LogLevel = strings.ToLower(strings.TrimSpace(v))
	default:
		return ValidationErrorf(key, "unknown setting")
	}
	return nil
}

func asStringSlice(v any) ([]string, bool) {
	switch x := v.(type) {
	case []string:
		return append([]string{}, x...), true
	case []any:
		out := make([]string, 0, len(x))
		for _, item := range x {
			s, ok := item.(string)
			if !ok {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	default:
		return nil, false
	}
}

func asIntSlice(v any) ([]int, bool) {
	switch x := v.(type) {
	case []int:
		return append([]int{}, x...), true
	case []any:
		out := make([]int, 0, len(x))
		for _, item := range x {
			n, ok := asInt(item)
			if !ok {
				return nil, false
			}
			out = append(out, n)
		}
		return out, true
	default:
		return nil, false
	}
}

func asString(v any) (string, bool) {
	s, ok := v.(string)
	return s, ok
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, !math.IsNaN(n) && !math.IsInf(n, 0)
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		if math.Trunc(n) != n || n > math.MaxInt64 || n < math.MinInt64 {
			return 0, false
		}
		return int64(n), true
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i, true
		}
		return 0, false
	default:
		return 0, false
	}
}

func asInt(v any) (int, bool) {
	i, ok := asInt64(v)
	if !ok || i > math.MaxInt || i < math.MinInt {
		return 0, false
	}
	return int(i), true
}

// FormatSettingValue is a small helper for diagnostics/tests.
func FormatSettingValue(v any) string { return fmt.Sprintf("%v", v) }
