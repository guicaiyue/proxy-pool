package app

import (
	"context"
	"log/slog"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// SweepResult summarizes one probe sweep.
type SweepResult struct {
	Total      int       `json:"total"`
	Succeeded  int       `json:"succeeded"`
	Failed     int       `json:"failed"`
	Suspect    bool      `json:"suspect"`
	Applied    bool      `json:"applied"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
}

// ProbeService runs node/chain/entry probes and applies health state.
type ProbeService struct {
	clock       Clock
	store       Store
	bus         EventBus
	prober      Prober
	geo         GeoResolver
	catalog     *CatalogService
	nodeFlights *nodeChainProbeCoordinator
	logger      *slog.Logger

	autoMu sync.Mutex

	tierMu      sync.Mutex
	tierStreaks map[domain.NodeKey]nodeTierStreak

	// limiter caps concurrent Prober.Probe calls across every probe entry
	// point. It is acquired only at the leaf around Prober.Probe.
	limiter probeLimiter

	// recoveryMu guards per-node recovery sweep attempt counters used to give
	// down/T3 nodes a periodic full-timeout probe instead of always using the
	// short recovery timeout.
	recoveryMu       sync.Mutex
	recoveryAttempts map[domain.NodeKey]uint64
}

// nodeSweepProfileMaxAge caps how long a complete node profile may be reused
// by the node health sweep even when probe_geo_ttl_s is configured larger.
// probe_geo_ttl_s is a geo cache TTL, not an exit-IP refresh period; this cap
// bounds how long an exit IP/purity change can go unnoticed.
const nodeSweepProfileMaxAge = time.Hour

const (
	// nodeSweepRecoveryTimeoutMS bounds the fast recovery probe for down/T3
	// nodes. It is always paired with a periodic full-timeout probe so a slow
	// node can still recover.
	nodeSweepRecoveryTimeoutMS = 2000
	// nodeSweepRecoveryFullEvery gives each down/T3 node a full configured
	// timeout probe every N recovery sweeps.
	nodeSweepRecoveryFullEvery = 4
)

const (
	nodeSweepProfileFresh       = "fresh"
	nodeSweepProfileIncomplete  = "incomplete"
	nodeSweepProfileExpired     = "expired"
	nodeSweepProfileInvalidTime = "invalid_time"
	nodeSweepProfileRecovery    = "recovery"
)

func (s *ProbeService) nextRecoveryAttempt(key domain.NodeKey) uint64 {
	s.recoveryMu.Lock()
	defer s.recoveryMu.Unlock()
	if s.recoveryAttempts == nil {
		s.recoveryAttempts = make(map[domain.NodeKey]uint64)
	}
	s.recoveryAttempts[key]++
	return s.recoveryAttempts[key]
}

func (s *ProbeService) clearRecoveryAttempt(key domain.NodeKey) {
	s.recoveryMu.Lock()
	defer s.recoveryMu.Unlock()
	delete(s.recoveryAttempts, key)
}

// nodeSweepProfileReason classifies an existing node profile for a sweep.
// Only a fresh, complete profile may skip the exit-IP/profile/geo request.
func nodeSweepProfileReason(profile *domain.NodeProfile, settings domain.Settings, now time.Time) string {
	if profile == nil || strings.TrimSpace(profile.ExitIP) == "" {
		return nodeSweepProfileIncomplete
	}
	if profile.NetworkType == "" || profile.NetworkType == domain.NetworkTypeUnknown {
		return nodeSweepProfileIncomplete
	}
	if profile.Country == "" && profile.ASN == 0 && profile.Latitude == nil {
		return nodeSweepProfileIncomplete
	}
	if profile.UpdatedAt.IsZero() || profile.UpdatedAt.After(now) {
		return nodeSweepProfileInvalidTime
	}
	if settings.ProbeGeoTTLS <= 0 {
		return nodeSweepProfileExpired
	}
	maxAge := time.Duration(settings.ProbeGeoTTLS) * time.Second
	if maxAge > nodeSweepProfileMaxAge {
		maxAge = nodeSweepProfileMaxAge
	}
	if now.Sub(profile.UpdatedAt) >= maxAge {
		return nodeSweepProfileExpired
	}
	return nodeSweepProfileFresh
}

// nodeSweepProfileMaxAgeMS is the effective profile reuse cap for logs.
func nodeSweepProfileMaxAgeMS(settings domain.Settings) int64 {
	if settings.ProbeGeoTTLS <= 0 {
		return 0
	}
	maxAge := time.Duration(settings.ProbeGeoTTLS) * time.Second
	if maxAge > nodeSweepProfileMaxAge {
		maxAge = nodeSweepProfileMaxAge
	}
	return maxAge.Milliseconds()
}

// logDebug writes to the process debug logger only; it never publishes to the
// durable log bus (which persists every level and fans out over SSE).
func (s *ProbeService) logDebug(message string, attrs map[string]any) {
	if s.logger == nil {
		return
	}
	args := make([]any, 0, len(attrs)*2)
	for k, v := range attrs {
		args = append(args, k, v)
	}
	s.logger.Debug(message, args...)
}

// applyProbeConcurrency updates the global probe limiter capacity from the
// latest settings.
func (s *ProbeService) applyProbeConcurrency(settings domain.Settings) {
	s.limiter.SetCapacity(settings.ProbeConcurrency)
}

// probeLimited runs one Prober.Probe call under the global probe limiter.
// The slot is acquired immediately around the leaf call only, never while
// holding another slot or waiting for another probe slot.
func (s *ProbeService) probeLimited(ctx context.Context, priority probePriority, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	if err := s.limiter.Acquire(ctx, priority); err != nil {
		return ProbeOutcome{}, err
	}
	defer s.limiter.Release()
	return s.prober.Probe(ctx, target, opts)
}

// probeOptions builds probe options from settings. The ordered target lists are
// authoritative and the single-value settings mirror list[0]; both are filled so
// the adapter never falls back to a stale default.
func (s *ProbeService) probeOptions(settings domain.Settings) ProbeOptions {
	latencyURLs := domain.NormalizeProbeURLs(settings.ProbeLatencyURLs, settings.ProbeLatencyURL)
	ipURLs := domain.NormalizeProbeURLs(settings.ProbeIPURLs, settings.ProbeIPURL)
	latencyURL := strings.TrimSpace(settings.ProbeLatencyURL)
	if len(latencyURLs) > 0 {
		latencyURL = latencyURLs[0]
	}
	ipURL := strings.TrimSpace(settings.ProbeIPURL)
	if len(ipURLs) > 0 {
		ipURL = ipURLs[0]
	}
	return ProbeOptions{
		LatencyURL:  latencyURL,
		LatencyURLs: latencyURLs,
		IPURL:       ipURL,
		IPURLs:      ipURLs,
		TimeoutMS:   settings.ProbeTimeoutMS,
		Source:      "active",
	}
}

// withoutProfile disables the exit-profile lookup for one probe. Clearing only
// IPURL would leave IPURLs authoritative and the profile would still be fetched.
func withoutProfile(opts ProbeOptions) ProbeOptions {
	opts.IPURL = ""
	opts.IPURLs = nil
	return opts
}

// singleTargetOptions keeps only the highest-priority target of each probe group:
// the heartbeat and the exit-profile groups each collapse to their first item
// (list[0], or the single-value mirror when the list is empty), so fixed chains
// and entry probes keep their existing single-target behavior — one heartbeat
// target and one profile target. An empty group stays empty: no default target is
// invented. The ordered fallback lists are reserved for node heartbeats (sweep),
// recovery probes and auto/node chain candidate measurements.
func singleTargetOptions(opts ProbeOptions) ProbeOptions {
	heartbeat := strings.TrimSpace(opts.LatencyURL)
	if len(opts.LatencyURLs) > 0 {
		heartbeat = opts.LatencyURLs[0]
	}
	opts.LatencyURL = heartbeat
	opts.LatencyURLs = nil
	profile := strings.TrimSpace(opts.IPURL)
	if len(opts.IPURLs) > 0 {
		profile = opts.IPURLs[0]
	}
	opts.IPURL = profile
	opts.IPURLs = nil
	return opts
}

// chainCandidateProbeOptions builds probe options for auto/node chain candidate
// measurements. Every candidate in a round is measured against the same
// heartbeat target: the chain's probe_url when set, otherwise only the first
// global target (never the whole global fallback list), so candidates are never
// compared against different sites within one round. Candidate measurements are
// end-to-end latency only and skip the exit-profile lookup.
func (s *ProbeService) chainCandidateProbeOptions(settings domain.Settings, chain domain.Chain) ProbeOptions {
	opts := s.probeOptions(settings)
	target := strings.TrimSpace(chain.ProbeURL)
	if target == "" && len(opts.LatencyURLs) > 0 {
		target = opts.LatencyURLs[0]
	}
	if target == "" {
		target = strings.TrimSpace(opts.LatencyURL)
	}
	opts.LatencyURL = target
	if target == "" {
		opts.LatencyURLs = nil
	} else {
		opts.LatencyURLs = []string{target}
	}
	return withoutProfile(opts)
}

// probeTargetLabel returns a log-safe label for a probe target: scheme, host
// and path without query string, fragment or credentials. Probe URLs may carry
// tokens in the query, so the full URL must never be logged.
func probeTargetLabel(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host + u.Path
}

// probeOutcomeLogAttrs renders the log-only fallback diagnostics of one probe
// outcome: hit target index, attempts, fallback success, exhaustion, elapsed
// time and the failed stage.
func probeOutcomeLogAttrs(out ProbeOutcome) map[string]any {
	attrs := map[string]any{
		"ok":                    out.OK,
		"latency_ms":            out.LatencyMS,
		"latency_target_index":  out.LatencyTargetIndex,
		"latency_attempts":      out.LatencyAttempts,
		"latency_fallback_used": out.LatencyTargetIndex > 1,
		"latency_fallbacks":     out.LatencyFallbacks,
		"latency_exhausted":     out.LatencyExhausted,
		"latency_elapsed_ms":    out.LatencyElapsedMS,
		"profile_target_index":  out.ProfileTargetIndex,
		"profile_attempts":      out.ProfileAttempts,
		"profile_fallback_used": out.ProfileTargetIndex > 1,
		"profile_fallbacks":     out.ProfileFallbacks,
		"profile_exhausted":     out.ProfileExhausted,
		"profile_elapsed_ms":    out.ProfileElapsedMS,
		"failed_stage":          out.FailedStage,
	}
	if label := probeTargetLabel(out.LatencyURL); label != "" {
		attrs["latency_target"] = label
	}
	if label := probeTargetLabel(out.ProfileURL); label != "" {
		attrs["profile_target"] = label
	}
	if out.Error != "" {
		attrs["error"] = out.Error
	}
	return attrs
}

// probeFallbackStats aggregates fallback diagnostics over one sweep.
type probeFallbackStats struct {
	latencyFallbackSucceeded int
	latencyExhausted         int
	profileFallbackSucceeded int
	profileExhausted         int
}

func (st *probeFallbackStats) observe(out ProbeOutcome, probeErr error) {
	if probeErr != nil || out.LatencyExhausted > 0 || !out.OK {
		st.latencyExhausted++
	}
	if out.LatencyTargetIndex > 1 {
		st.latencyFallbackSucceeded++
	}
	if out.ProfileExhausted > 0 {
		st.profileExhausted++
	}
	if out.ProfileTargetIndex > 1 {
		st.profileFallbackSucceeded++
	}
}

// logProbeOutcome publishes one probe log line with the log-only fallback
// diagnostics. It never includes a full probe URL, credentials or a response
// body.
func (s *ProbeService) logProbeOutcome(ctx context.Context, message string, base map[string]any, out ProbeOutcome, probeErr error) {
	attrs := make(map[string]any, len(base)+20)
	for k, v := range base {
		attrs[k] = v
	}
	for k, v := range probeOutcomeLogAttrs(out) {
		attrs[k] = v
	}
	if probeErr != nil {
		attrs["error"] = probeErr.Error()
	}
	level := "info"
	if !out.OK || probeErr != nil {
		level = "warn"
	}
	s.logNodeChainProbe(ctx, level, message, attrs)
}

// geoOptions builds control-plane geo lookup options from settings.
func (s *ProbeService) geoOptions(settings domain.Settings) GeoOptions {
	timeout := settings.ProbeTimeoutMS
	if timeout <= 0 || timeout > 5000 {
		timeout = 5000
	}
	return GeoOptions{
		BatchURL:    settings.ProbeGeoURL,
		FallbackURL: settings.ProbeGeoFallbackURL,
		TimeoutMS:   timeout,
		Concurrency: settings.ProbeConcurrency,
	}
}

type geoTTSetter interface {
	SetTTL(time.Duration)
}

// enrichOutcomes merges control-plane geo data into successful probe outcomes.
// It never fails the probe: missing geo data only leaves the profile fields
// empty/unknown. outcomes and keys are parallel slices.
func (s *ProbeService) enrichOutcomes(ctx context.Context, keys []domain.NodeKey, outcomes []ProbeOutcome, settings domain.Settings) {
	if s.geo == nil || len(outcomes) == 0 {
		return
	}
	ttl := time.Duration(settings.ProbeGeoTTLS) * time.Second
	if ttl < 0 {
		ttl = 0
	}
	if setter, ok := s.geo.(geoTTSetter); ok {
		setter.SetTTL(ttl)
	}
	now := s.clock.Now()
	reuse := make(map[domain.NodeKey]domain.NodeProfile)
	needed := make(map[string]struct{})
	for i := range outcomes {
		out := &outcomes[i]
		if !out.OK || out.ExitProfile == nil {
			continue
		}
		ip := strings.TrimSpace(out.ExitProfile.ExitIP)
		if ip == "" {
			continue
		}
		// A profile URL that already returns geo fields (e.g. ip-api) is
		// authoritative and needs no second lookup.
		if out.ExitProfile.NetworkType != "" && out.ExitProfile.NetworkType != domain.NetworkTypeUnknown {
			continue
		}
		if i < len(keys) {
			if old, ok, err := s.store.GetNodeProfile(ctx, keys[i]); err == nil && ok {
				hasGeo := old.NetworkType != "" || old.Latitude != nil || old.Longitude != nil
				if hasGeo && old.ExitIP == ip && ttl > 0 && !old.UpdatedAt.IsZero() && now.Sub(old.UpdatedAt) <= ttl {
					reuse[keys[i]] = old
					continue
				}
			}
		}
		needed[ip] = struct{}{}
	}
	resolved := map[string]domain.ExitProfile{}
	if len(needed) > 0 {
		ips := make([]string, 0, len(needed))
		for ip := range needed {
			ips = append(ips, ip)
		}
		sort.Strings(ips)
		resolved = s.geo.Resolve(ctx, ips, s.geoOptions(settings))
	}
	for i := range outcomes {
		out := &outcomes[i]
		if !out.OK || out.ExitProfile == nil {
			continue
		}
		ip := strings.TrimSpace(out.ExitProfile.ExitIP)
		if p, ok := resolved[ip]; ok {
			mergeExitProfile(out.ExitProfile, p)
		}
		if i < len(keys) {
			if old, ok := reuse[keys[i]]; ok {
				mergeProfileGeo(out.ExitProfile, old)
			}
		}
		if out.ExitProfile.NetworkType == "" {
			out.ExitProfile.NetworkType = domain.NetworkTypeUnknown
		}
	}
}

// mergeProfileGeo copies persisted geo fields into a fresh exit profile when
// the exit IP is unchanged and the cached profile is still within TTL.
func mergeProfileGeo(dst *domain.ExitProfile, src domain.NodeProfile) {
	if dst == nil {
		return
	}
	if dst.Country == "" {
		dst.Country = src.Country
	}
	if dst.City == "" {
		dst.City = src.City
	}
	if dst.ASN == 0 {
		dst.ASN = src.ASN
	}
	if dst.Org == "" {
		dst.Org = src.Org
	}
	if dst.Latitude == nil && src.Latitude != nil {
		v := *src.Latitude
		dst.Latitude = &v
	}
	if dst.Longitude == nil && src.Longitude != nil {
		v := *src.Longitude
		dst.Longitude = &v
	}
	if dst.NetworkType == "" || dst.NetworkType == domain.NetworkTypeUnknown {
		if src.NetworkType != "" {
			dst.NetworkType = src.NetworkType
		}
	}
	if dst.GeoSource == "" {
		dst.GeoSource = src.GeoSource
	}
	dst.Hosting = dst.Hosting || src.Hosting
	dst.Proxy = dst.Proxy || src.Proxy
}

// mergeExitProfile fills missing geo fields on dst from src. It never
// overwrites a non-empty value already present on dst.
func mergeExitProfile(dst *domain.ExitProfile, src domain.ExitProfile) {
	if dst == nil {
		return
	}
	if dst.ExitIP == "" {
		dst.ExitIP = src.ExitIP
	}
	if dst.Country == "" {
		dst.Country = src.Country
	}
	if dst.City == "" {
		dst.City = src.City
	}
	if dst.ASN == 0 {
		dst.ASN = src.ASN
	}
	if dst.Org == "" {
		dst.Org = src.Org
	}
	if dst.Latitude == nil && src.Latitude != nil {
		v := *src.Latitude
		dst.Latitude = &v
	}
	if dst.Longitude == nil && src.Longitude != nil {
		v := *src.Longitude
		dst.Longitude = &v
	}
	if dst.NetworkType == "" || dst.NetworkType == domain.NetworkTypeUnknown {
		if src.NetworkType != "" {
			dst.NetworkType = src.NetworkType
		}
	}
	if dst.GeoSource == "" {
		dst.GeoSource = src.GeoSource
	}
	dst.Hosting = dst.Hosting || src.Hosting
	dst.Proxy = dst.Proxy || src.Proxy
	dst.Mobile = dst.Mobile || src.Mobile
}

func probePolicy(settings domain.Settings) domain.ProbePolicy {
	p := domain.DefaultProbePolicy()
	if settings.ProbeDownAfter > 0 {
		p.DownAfter = settings.ProbeDownAfter
	}
	return p
}

// ProbeNode actively probes one node and applies its health/profile.
func (s *ProbeService) ProbeNode(ctx context.Context, key domain.NodeKey) (domain.Health, error) {
	if s.prober == nil {
		return domain.Health{}, InternalError("prober is not configured", nil)
	}
	if _, err := s.store.GetNodeConfig(ctx, key); err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	s.applyProbeConcurrency(settings)
	outcome, err := s.probeLimited(ctx, probePriorityHigh, ProbeTarget{Kind: ProbeTargetNode, NodeKey: key}, s.probeOptions(settings))
	if err != nil {
		return domain.Health{}, InternalError("probe failed", err)
	}
	outcomes := []ProbeOutcome{outcome}
	s.enrichOutcomes(ctx, []domain.NodeKey{key}, outcomes, settings)
	outcome = outcomes[0]
	s.logProbeOutcome(ctx, "node probe finished", map[string]any{"node_key": string(key)}, outcome, nil)
	health, err := s.applyOutcome(ctx, key, outcome, settings)
	if err != nil {
		return domain.Health{}, err
	}
	// Node health changes invalidate reusable node-chain probe results once
	// per single-node probe (the sweep invalidates once after its whole loop).
	s.nodeFlights.forgetAll()
	if s.catalog != nil {
		_ = s.catalog.PushHealth(ctx)
		// A fresh exit profile must reach routing without waiting for the next
		// sweep: the catalog compares (exit IP, route country) against the last
		// published policy and republishes only when routing can see a change.
		// PublishPolicy never reconciles, so the engine hash and generation stay
		// put. A failed publish stays pending for the next round.
		_ = s.catalog.PublishPolicyForExitChange(ctx, key)
	}
	return health, nil
}

func (s *ProbeService) applyOutcome(ctx context.Context, key domain.NodeKey, outcome ProbeOutcome, settings domain.Settings) (domain.Health, error) {
	idx, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	return s.applyOutcomeWithIndex(ctx, key, outcome, settings, idx)
}

// applyOutcomeWithIndex applies one probe outcome using an in-memory health
// index maintained by the caller (used by Sweep to avoid one full health read
// per node). The index is updated in place after the store write.
func (s *ProbeService) applyOutcomeWithIndex(ctx context.Context, key domain.NodeKey, outcome ProbeOutcome, settings domain.Settings, idx domain.HealthIndex) (domain.Health, error) {
	at := outcome.At
	if at.IsZero() {
		at = s.clock.Now()
	}
	cur := idx[key]
	next := domain.ApplyProbe(cur, domain.ProbeResult{
		OK:        outcome.OK,
		LatencyMS: outcome.LatencyMS,
		Error:     outcome.Error,
		At:        at,
		Source:    "probe",
	}, probePolicy(settings))
	stored, err := s.store.UpdateNodeHealth(ctx, key, func(h *domain.Health) error {
		*h = next
		return nil
	})
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if idx != nil {
		idx[key] = stored
	}
	if outcome.ExitProfile != nil && strings.TrimSpace(outcome.ExitProfile.ExitIP) != "" {
		profile := domain.NodeProfile{
			ExitIP:      outcome.ExitProfile.ExitIP,
			Country:     outcome.ExitProfile.Country,
			City:        outcome.ExitProfile.City,
			ASN:         outcome.ExitProfile.ASN,
			Org:         outcome.ExitProfile.Org,
			Latitude:    outcome.ExitProfile.Latitude,
			Longitude:   outcome.ExitProfile.Longitude,
			NetworkType: outcome.ExitProfile.NetworkType,
			GeoSource:   outcome.ExitProfile.GeoSource,
			Hosting:     outcome.ExitProfile.Hosting,
			Proxy:       outcome.ExitProfile.Proxy,
			Purity:      domain.ScorePurity(*outcome.ExitProfile, domain.DefaultPurityRules()),
			UpdatedAt:   at,
		}
		if profile.NetworkType == "" {
			profile.NetworkType = domain.NetworkTypeUnknown
		}
		if err := s.store.PutNodeProfile(ctx, key, profile); err != nil {
			return stored, mapStoreErr(err)
		}
		publish(ctx, s.bus, s.clock, domain.EventNodeProfileUpdated, map[string]any{
			"node_key": string(key), "purity_score": profile.Purity.Score, "purity_label": profile.Purity.Label,
			"network_type": profile.NetworkType,
		})
	}
	publish(ctx, s.bus, s.clock, domain.EventNodeHealthChanged, map[string]any{
		"node_key": string(key), "state": stored.State, "latency_ms": stored.LatencyMS,
	})
	if err := s.evaluateNodeTier(ctx, key, stored, at, settings); err != nil {
		return stored, mapStoreErr(err)
	}
	return stored, nil
}

// Sweep probes all enabled nodes that have at least one present source. If the
// failure ratio is suspicious (by default >80% of >=5 samples), no health state
// is applied. Nodes with a fresh, complete exit profile skip the profile/geo
// request and only measure latency; the existing profile is kept.
func (s *ProbeService) Sweep(ctx context.Context, keys ...domain.NodeKey) (result SweepResult, err error) {
	started := s.clock.Now()
	const (
		phaseSetup = iota
		phaseProbe
		phaseGeo
		phaseApply
		phaseHealth
		phaseAuto
		phaseDone
	)
	var (
		settings                                           domain.Settings
		setupMS, probeMS, geoMS, applyMS, healthMS, autoMS int64
		phase                                              = phaseSetup
		phaseStart                                         = started
		profileFetched, profileFetchedSucceeded            int
		profileSkipped                                     int
		skippedFresh, skippedIncomplete                    int
		skippedExpired, skippedInvalidTime                 int
		skippedRecovery                                    int
		recoveryProbes, recoveryFullTimeout                int
		recoveryShortTimeout                               int
		fallbackStats                                      probeFallbackStats
	)
	advance := func(next int) time.Time {
		now := s.clock.Now()
		d := now.Sub(phaseStart).Milliseconds()
		if d < 0 {
			d = 0
		}
		switch phase {
		case phaseSetup:
			setupMS += d
		case phaseProbe:
			probeMS += d
		case phaseGeo:
			geoMS += d
		case phaseApply:
			applyMS += d
		case phaseHealth:
			healthMS += d
		case phaseAuto:
			autoMS += d
		}
		phase = next
		phaseStart = now
		return now
	}
	defer func() {
		finished := advance(phaseDone)
		totalMS := finished.Sub(started).Milliseconds()
		if totalMS < 0 {
			totalMS = 0
		}
		attrs := map[string]any{
			"total":                        result.Total,
			"succeeded":                    result.Succeeded,
			"failed":                       result.Failed,
			"suspect":                      result.Suspect,
			"applied":                      result.Applied,
			"profile_fetched":              profileFetched,
			"profile_fetched_succeeded":    profileFetchedSucceeded,
			"profile_fetched_failed":       profileFetched - profileFetchedSucceeded,
			"profile_skipped":              profileSkipped,
			"profile_skipped_fresh":        skippedFresh,
			"profile_skipped_incomplete":   skippedIncomplete,
			"profile_skipped_expired":      skippedExpired,
			"profile_skipped_invalid_time": skippedInvalidTime,
			"profile_skipped_recovery":     skippedRecovery,
			"recovery_probes":              recoveryProbes,
			"recovery_full_timeout":        recoveryFullTimeout,
			"recovery_short_timeout":       recoveryShortTimeout,
			"setup_ms":                     setupMS,
			"probe_ms":                     probeMS,
			"geo_ms":                       geoMS,
			"apply_ms":                     applyMS,
			"health_ms":                    healthMS,
			"auto_ms":                      autoMS,
			"total_ms":                     totalMS,
			"probe_timeout_ms":             settings.ProbeTimeoutMS,
			"probe_concurrency":            settings.ProbeConcurrency,
			"profile_max_age_ms":           nodeSweepProfileMaxAgeMS(settings),
			"latency_fallback_succeeded":   fallbackStats.latencyFallbackSucceeded,
			"latency_exhausted":            fallbackStats.latencyExhausted,
			"profile_fallback_succeeded":   fallbackStats.profileFallbackSucceeded,
			"profile_exhausted":            fallbackStats.profileExhausted,
		}
		level := "info"
		if err != nil {
			level = "warn"
			attrs["error"] = err.Error()
		}
		s.logNodeChainProbe(ctx, level, "node probe sweep finished", attrs)
	}()
	if s.prober == nil {
		return SweepResult{}, InternalError("prober is not configured", nil)
	}
	settings, err = s.store.GetSettings(ctx)
	if err != nil {
		return SweepResult{}, mapStoreErr(err)
	}
	s.applyProbeConcurrency(settings)
	nodes, err := listAllNodes(ctx, s.store)
	if err != nil {
		return SweepResult{}, err
	}
	if err := s.cleanupNodeTierStates(ctx, nodes); err != nil {
		return SweepResult{}, mapStoreErr(err)
	}
	targets := make([]domain.NodeKey, 0, len(nodes))
	if len(keys) > 0 {
		known := make(map[domain.NodeKey]bool, len(nodes))
		for _, n := range nodes {
			known[n.Key] = true
		}
		seen := make(map[domain.NodeKey]bool, len(keys))
		for _, k := range keys {
			if k == "" || !known[k] || seen[k] {
				continue
			}
			seen[k] = true
			targets = append(targets, k)
		}
	} else {
		for _, n := range nodes {
			if n.Disabled {
				continue
			}
			present := false
			for _, ref := range n.Sources {
				if ref.Present {
					present = true
					break
				}
			}
			if present {
				targets = append(targets, n.Key)
			}
		}
	}
	result = SweepResult{Total: len(targets), StartedAt: started}
	if len(targets) == 0 {
		result.FinishedAt = s.clock.Now()
		result.Applied = true
		advance(phaseAuto)
		if err := s.probeAutoChainsOnSweep(ctx, settings); err != nil {
			return result, err
		}
		publish(ctx, s.bus, s.clock, domain.EventProbeSweepFinished, map[string]any{
			"total": 0, "failed": 0, "suspect": false, "applied": true,
		})
		return result, nil
	}
	concurrency := settings.ProbeConcurrency
	if concurrency <= 0 {
		concurrency = 8
	}
	if concurrency > len(targets) {
		concurrency = len(targets)
	}
	outcomes := make([]ProbeOutcome, len(targets))
	errs := make([]error, len(targets))
	jobs := make(chan int)
	var wg sync.WaitGroup
	nodeByKey := make(map[domain.NodeKey]domain.Node, len(nodes))
	for _, n := range nodes {
		nodeByKey[n.Key] = n
	}
	probeNow := s.clock.Now()
	fullOpts := s.probeOptions(settings)
	skipOpts := withoutProfile(fullOpts)
	qualityByKey := make(map[domain.NodeKey]domain.NodeTier)
	if states, qerr := s.store.ListNodeQualityStates(ctx); qerr == nil {
		for _, st := range states {
			qualityByKey[st.NodeKey] = st.Tier
		}
	}
	optsByTarget := make([]ProbeOptions, len(targets))
	skipProfile := make([]bool, len(targets))
	for i, key := range targets {
		var node domain.Node
		var profile *domain.NodeProfile
		if n, ok := nodeByKey[key]; ok {
			node = n
			profile = n.Profile
		}
		recovery := node.Health.State == domain.HealthDown || qualityByKey[key] == domain.NodeTierBad
		if recovery {
			// Down/T3 nodes get a fast latency-only recovery probe. Every
			// nodeSweepRecoveryFullEvery attempt (or when its historical
			// latency exceeds the short timeout) uses the full configured
			// timeout so slow nodes can still recover.
			attempt := s.nextRecoveryAttempt(key)
			opts := withoutProfile(fullOpts)
			shortMS := nodeSweepRecoveryTimeoutMS
			if settings.ProbeTimeoutMS > 0 && settings.ProbeTimeoutMS < shortMS {
				shortMS = settings.ProbeTimeoutMS
			}
			opts.TimeoutMS = shortMS
			full := attempt%nodeSweepRecoveryFullEvery == 0
			if node.Health.LatencyMS != nil && *node.Health.LatencyMS > int64(shortMS) {
				full = true
			}
			if full {
				opts.TimeoutMS = fullOpts.TimeoutMS
				recoveryFullTimeout++
			} else {
				recoveryShortTimeout++
			}
			recoveryProbes++
			profileSkipped++
			skippedRecovery++
			optsByTarget[i] = opts
			skipProfile[i] = true
			continue
		}
		s.clearRecoveryAttempt(key)
		switch nodeSweepProfileReason(profile, settings, probeNow) {
		case nodeSweepProfileFresh:
			profileSkipped++
			skippedFresh++
			optsByTarget[i] = skipOpts
			skipProfile[i] = true
		case nodeSweepProfileIncomplete:
			profileFetched++
			skippedIncomplete++
			optsByTarget[i] = fullOpts
		case nodeSweepProfileExpired:
			profileFetched++
			skippedExpired++
			optsByTarget[i] = fullOpts
		default:
			profileFetched++
			skippedInvalidTime++
			optsByTarget[i] = fullOpts
		}
	}
	advance(phaseProbe)
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				key := targets[i]
				outcome, perr := s.probeLimited(ctx, probePriorityHigh, ProbeTarget{Kind: ProbeTargetNode, NodeKey: key}, optsByTarget[i])
				outcomes[i] = outcome
				errs[i] = perr
			}
		}()
	}
	for i := range targets {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	for i := range targets {
		fallbackStats.observe(outcomes[i], errs[i])
		// Per-node detail (hit target index, attempts, failed stage) goes to the
		// process debug logger, not the durable log bus: a sweep over hundreds of
		// nodes must not persist one line per node.
		if errs[i] == nil && outcomes[i].OK && outcomes[i].LatencyTargetIndex <= 1 && outcomes[i].FailedStage == "" {
			continue
		}
		attrs := probeOutcomeLogAttrs(outcomes[i])
		attrs["node_key"] = string(targets[i])
		if errs[i] != nil {
			attrs["error"] = errs[i].Error()
		}
		s.logDebug("node probe fallback detail", attrs)
	}
	for i := range targets {
		if skipProfile[i] {
			// Profile-skipped nodes keep their existing profile: drop any
			// profile a prober might return anyway so nothing is written and
			// no node.profile_updated event is emitted.
			outcomes[i].ExitProfile = nil
			continue
		}
		if errs[i] == nil && outcomes[i].OK && outcomes[i].ExitProfile != nil &&
			strings.TrimSpace(outcomes[i].ExitProfile.ExitIP) != "" {
			profileFetchedSucceeded++
		}
	}

	failed := 0
	for i := range targets {
		ok := errs[i] == nil && outcomes[i].OK
		if !ok {
			failed++
		}
	}
	result.Failed = failed
	result.Succeeded = len(targets) - failed
	result.Suspect = domain.ProbeRoundSuspect(failed, len(targets), settings.ProbeRoundSuspectRatio, domain.DefaultProbeRoundMinSample)
	if result.Suspect {
		result.Applied = false
		result.FinishedAt = s.clock.Now()
		advance(phaseAuto)
		if err := s.probeAutoChainsOnSweep(ctx, settings); err != nil {
			return result, err
		}
		publish(ctx, s.bus, s.clock, domain.EventProbeSweepFinished, map[string]any{
			"total": result.Total, "failed": result.Failed, "suspect": true, "applied": false,
		})
		return result, nil
	}
	// Finalize failed outcomes first, then enrich the successful ones with
	// control-plane geo data in one batch before persisting.
	for i, key := range targets {
		outcome := outcomes[i]
		if errs[i] != nil {
			outcome = ProbeOutcome{Target: ProbeTarget{Kind: ProbeTargetNode, NodeKey: key}, At: s.clock.Now(), OK: false, Error: errs[i].Error()}
		}
		outcomes[i] = outcome
	}
	advance(phaseGeo)
	s.enrichOutcomes(ctx, targets, outcomes, settings)
	advance(phaseHealth)
	healthIdx, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	advance(phaseApply)
	// Nodes whose exit profile was written this round are the only candidates
	// for a policy republish: the exit IP and the country routing uses are the
	// parts of a profile the filter reads. The catalog does the exact
	// comparison against the last published snapshot, so a rewritten-but-
	// identical profile publishes nothing.
	profileRefreshed := make([]domain.NodeKey, 0, profileFetched)
	for i, key := range targets {
		if _, err := s.applyOutcomeWithIndex(ctx, key, outcomes[i], settings, healthIdx); err != nil {
			return result, err
		}
		if outcome := outcomes[i]; outcome.ExitProfile != nil && strings.TrimSpace(outcome.ExitProfile.ExitIP) != "" {
			profileRefreshed = append(profileRefreshed, key)
		}
	}
	advance(phaseHealth)
	// Invalidate reusable node-chain probe results once after the whole sweep
	// instead of once per node.
	s.nodeFlights.forgetAll()
	result.Applied = true
	result.FinishedAt = s.clock.Now()
	if s.catalog != nil {
		_ = s.catalog.PushHealth(ctx)
		if len(profileRefreshed) > 0 {
			// One publish at most per round, for every node whose profile
			// changed: a per-node publish would rebuild the policy snapshot
			// once per node for the same round.
			_ = s.catalog.PublishPolicyForExitChange(ctx, profileRefreshed...)
		}
	}
	advance(phaseAuto)
	if err := s.probeAutoChainsOnSweep(ctx, settings); err != nil {
		return result, err
	}
	publish(ctx, s.bus, s.clock, domain.EventProbeSweepFinished, map[string]any{
		"total": result.Total, "failed": result.Failed, "suspect": false, "applied": true,
	})
	return result, nil
}

// probeAutoChainsOnSweep runs the auto-chain phase as part of a node sweep
// only when no independent auto-chain probe interval is configured. When
// auto_chain_probe_interval_s is positive the dedicated scheduler job owns
// auto-chain probing, so the sweep leaves auto chains untouched to avoid
// double probing.
func (s *ProbeService) probeAutoChainsOnSweep(ctx context.Context, settings domain.Settings) error {
	if settings.AutoChainProbeIntervalS > 0 {
		return nil
	}
	return s.probeAutoChains(ctx, settings)
}

// ProbeChain probes a chain as a whole and stores the chain health.
func (s *ProbeService) ProbeChain(ctx context.Context, chainID int64) (domain.Health, error) {
	if s.prober == nil {
		return domain.Health{}, InternalError("prober is not configured", nil)
	}
	chain, err := s.store.GetChain(ctx, chainID)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	if chain.Mode == domain.ChainModeAuto {
		return s.probeAutoChain(ctx, chain)
	}
	if chain.Mode == domain.ChainModeNode {
		return s.probeNodeChain(ctx, chain)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	s.applyProbeConcurrency(settings)
	// A fixed chain keeps the existing single-target probe: no fallback list.
	opts := singleTargetOptions(s.probeOptions(settings))
	outcome, err := s.probeLimited(ctx, probePriorityHigh, ProbeTarget{Kind: ProbeTargetChain, ChainID: chainID}, opts)
	if err != nil {
		return domain.Health{}, InternalError("probe failed", err)
	}
	at := outcome.At
	if at.IsZero() {
		at = s.clock.Now()
	}
	next := domain.ApplyProbe(chain.Health, domain.ProbeResult{
		OK: outcome.OK, LatencyMS: outcome.LatencyMS, Error: outcome.Error, At: at, Source: "probe",
	}, probePolicy(settings))
	if err := s.store.SetChainHealth(ctx, chainID, next); err != nil {
		return domain.Health{}, mapStoreErr(err)
	}
	return next, nil
}

// ProbeEntry dials through an entry listener to verify connectivity. It does
// not alter persisted state. Credentials are selected from the first enabled
// account, if any.
func (s *ProbeService) ProbeEntry(ctx context.Context, entryID int64) (ProbeOutcome, error) {
	if s.prober == nil {
		return ProbeOutcome{}, InternalError("prober is not configured", nil)
	}
	entry, err := s.store.GetEntry(ctx, entryID)
	if err != nil {
		return ProbeOutcome{}, mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return ProbeOutcome{}, mapStoreErr(err)
	}
	s.applyProbeConcurrency(settings)
	target := ProbeTarget{
		Kind:       ProbeTargetEntry,
		EntryID:    entry.ID,
		ListenHost: entry.ListenHost,
		Port:       entry.Port,
	}
	accounts, err := s.store.ListAccounts(ctx, entryID)
	if err != nil {
		return ProbeOutcome{}, mapStoreErr(err)
	}
	for _, acc := range accounts {
		if !acc.Enabled {
			continue
		}
		pw, err := s.store.RevealAccountPassword(ctx, entryID, acc.ID)
		if err != nil {
			return ProbeOutcome{}, mapStoreErr(err)
		}
		target.Username = acc.Username
		target.Password = pw
		break
	}
	// An entry probe keeps the existing single-target probe: no fallback list.
	opts := singleTargetOptions(s.probeOptions(settings))
	outcome, err := s.probeLimited(ctx, probePriorityHigh, target, opts)
	if err != nil {
		return ProbeOutcome{}, InternalError("probe failed", err)
	}
	return outcome, nil
}
