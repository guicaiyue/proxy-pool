package domain

import (
	"fmt"
	"net/netip"
	"sort"
	"strings"
	"time"
)

// EntryMode selects how an entry maps connections to nodes.
type EntryMode string

const (
	EntryModeRandom  EntryMode = "random"
	EntryModeSticky  EntryMode = "sticky"
	EntryModeSpecify EntryMode = "specify"
	EntryModeChain   EntryMode = "chain"
)

// Valid reports whether m is a known entry mode.
func (m EntryMode) Valid() bool {
	switch m {
	case EntryModeRandom, EntryModeSticky, EntryModeSpecify, EntryModeChain:
		return true
	}
	return false
}

// Strategy selects the node within the random mode.
type Strategy string

const (
	StrategyRotate    Strategy = "rotate"
	StrategyRandom    Strategy = "random"
	StrategyLeastConn Strategy = "least_conn"
)

// Valid reports whether s is a known strategy.
func (s Strategy) Valid() bool {
	switch s {
	case StrategyRotate, StrategyRandom, StrategyLeastConn:
		return true
	}
	return false
}

// Filter restricts the candidate nodes of an entry.
type Filter struct {
	Countries []string
	// ExcludeCountries removes nodes whose effective country (configured
	// country, else the measured exit country) is in the list. A node with an
	// unknown country is not excluded: only a positive match removes it.
	ExcludeCountries []string
	Protocols        []string
	SourceIDs        []int64
	Tags             []string
	// IPFamilies restricts candidates to the listed families of the measured
	// exit IP ("v4", "v6"). Empty means no family constraint; a set value also
	// excludes nodes whose exit IP is unknown, for the same reason the latency
	// gate does: "only IPv4 exits" cannot be answered without a measurement.
	IPFamilies []string
	// MaxLatencyMS gates candidates by their last measured latency. Nil means
	// no latency constraint. A set value also excludes nodes whose latency is
	// unknown: "below 500ms" cannot be answered without a measurement.
	MaxLatencyMS *int64
	// QualityTiers gates candidates by their persisted quality tier (1 = T1
	// high value, 2 = T2 normal, 3 = T3 bad). Empty means no tier constraint. A
	// set value also excludes nodes that were never evaluated, for the same
	// reason the latency gate does: "only T1" cannot be answered without an
	// evaluation. Unlike the country/latency axes this one is entry-only; the
	// chain filter schema does not expose it.
	QualityTiers []NodeTier
	// RequiredServices gates candidates by fresh AI-entry reachability results
	// (openai/anthropic/gemini/grok): every listed service must have a fresh,
	// explicit pass. Empty means no service constraint. Entry-only; chains do
	// not expose it.
	RequiredServices []string
}

// MaxLatencyLimitMS is the largest accepted MaxLatencyMS value (10 minutes).
const MaxLatencyLimitMS int64 = 600000

// IP family values used by Filter.IPFamilies and node exit profiles.
const (
	IPFamilyV4 = "v4"
	IPFamilyV6 = "v6"
)

// ValidIPFamily reports whether s is an accepted IP family value.
func ValidIPFamily(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case IPFamilyV4, IPFamilyV6:
		return true
	}
	return false
}

// IPFamilyOf returns the family ("v4" or "v6") of a literal IP address, or ""
// when the input is not an IP. IPv4-mapped IPv6 addresses count as v4: a
// program that cannot speak IPv6 can still use them.
func IPFamilyOf(ip string) string {
	addr, err := netip.ParseAddr(strings.TrimSpace(ip))
	if err != nil {
		return ""
	}
	if addr.Is4() || addr.Is4In6() {
		return IPFamilyV4
	}
	return IPFamilyV6
}

// Normalize returns a canonical copy of the filter: countries and protocols
// are trimmed and lowercased, IP families lowercased, tags trimmed, duplicates
// removed, source ids sorted, and every slice non-nil.
func (f Filter) Normalize() Filter {
	out := Filter{
		Countries:        normalizeStringSet(f.Countries, true),
		ExcludeCountries: normalizeStringSet(f.ExcludeCountries, true),
		Protocols:        normalizeStringSet(f.Protocols, true),
		SourceIDs:        normalizeInt64Set(f.SourceIDs),
		Tags:             normalizeStringSet(f.Tags, false),
		IPFamilies:       normalizeStringSet(f.IPFamilies, true),
		QualityTiers:     normalizeTierSet(f.QualityTiers),
		RequiredServices: normalizeStringSet(f.RequiredServices, true),
	}
	if f.MaxLatencyMS != nil {
		v := *f.MaxLatencyMS
		out.MaxLatencyMS = &v
	}
	return out
}

// LatencyBounded reports whether the filter carries a latency constraint.
func (f Filter) LatencyBounded() bool { return f.MaxLatencyMS != nil }

// QualityBounded reports whether the filter carries a quality-tier constraint.
func (f Filter) QualityBounded() bool { return len(f.QualityTiers) > 0 }

// ServicesBounded reports whether the filter carries a required-service
// constraint.
func (f Filter) ServicesBounded() bool { return len(f.RequiredServices) > 0 }

// normalizeTierSet dedupes and sorts the tier list. Invalid values are kept so
// Validate can reject them: dropping them here would turn a bad request into a
// silently unbounded filter.
func normalizeTierSet(in []NodeTier) []NodeTier {
	out := make([]NodeTier, 0, len(in))
	seen := make(map[NodeTier]struct{}, len(in))
	for _, t := range in {
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func normalizeStringSet(in []string, lower bool) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if lower {
			s = strings.ToLower(s)
		}
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func normalizeInt64Set(in []int64) []int64 {
	out := make([]int64, 0, len(in))
	seen := make(map[int64]struct{}, len(in))
	for _, v := range in {
		if v <= 0 {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ListenerState is the lifecycle state of an entry listener.
type ListenerState string

const (
	ListenerStarting ListenerState = "starting"
	ListenerRunning  ListenerState = "running"
	ListenerStopped  ListenerState = "stopped"
	ListenerError    ListenerState = "error"
)

// ListenerStatus describes the current listener of an entry.
type ListenerStatus struct {
	State ListenerState `json:"state"`
	Error string        `json:"error"`
	Since *time.Time    `json:"since"`
	// Code is the stable listener failure code (port_in_use,
	// listener_failed) when known; empty otherwise.
	Code string `json:"code,omitempty"`
	// Addr is the bound address when the listener is running; empty otherwise.
	Addr string `json:"addr,omitempty"`
}

// Entry is one listening port entry.
type Entry struct {
	ID         int64     `json:"id"`
	Name       string    `json:"name"`
	ListenHost string    `json:"listen_host"`
	Port       int       `json:"port"`
	Enabled    bool      `json:"enabled"`
	Mode       EntryMode `json:"mode"`
	Strategy   Strategy  `json:"strategy"`
	Filter     Filter    `json:"filter"`
	// Failover is the optional custom-port auto-failover policy. Nil keeps the
	// entry strictly fixed (existing specify entries keep their old behavior).
	Failover *EntryFailover `json:"failover,omitempty"`
	// SystemSlot is the stable key of a permanent system port entry. Empty for
	// ordinary entries; the store keeps it immutable and unique.
	SystemSlot string         `json:"system_slot,omitempty"`
	CategoryID *int64         `json:"category_id"`
	ChainID    *int64         `json:"chain_id"`
	Listener   ListenerStatus `json:"listener"`
	Revision   string         `json:"revision"`
	CreatedAt  time.Time      `json:"created_at"`
	UpdatedAt  time.Time      `json:"updated_at"`
}

// Validate checks entry invariants that do not depend on stored state.
func (e Entry) Validate() error {
	if strings.TrimSpace(e.Name) == "" {
		return fmt.Errorf("%w: entry name is required", ErrInvalid)
	}
	if strings.TrimSpace(e.ListenHost) == "" {
		return fmt.Errorf("%w: listen_host is required", ErrInvalid)
	}
	if e.Port < 1 || e.Port > 65535 {
		return fmt.Errorf("%w: port must be 1..65535", ErrInvalid)
	}
	if !e.Mode.Valid() {
		return fmt.Errorf("%w: unknown mode %q", ErrInvalid, e.Mode)
	}
	switch e.Mode {
	case EntryModeRandom:
		if !e.Strategy.Valid() {
			return fmt.Errorf("%w: unknown strategy %q", ErrInvalid, e.Strategy)
		}
		if e.ChainID != nil {
			return fmt.Errorf("%w: chain_id is only valid for chain mode", ErrInvalid)
		}
	case EntryModeChain:
		if e.ChainID == nil || *e.ChainID <= 0 {
			return fmt.Errorf("%w: chain mode requires chain_id", ErrInvalid)
		}
	case EntryModeSticky, EntryModeSpecify:
		if e.ChainID != nil {
			return fmt.Errorf("%w: chain_id is only valid for chain mode", ErrInvalid)
		}
	}
	if e.Mode != EntryModeRandom && e.Strategy != "" && !e.Strategy.Valid() {
		return fmt.Errorf("%w: unknown strategy %q", ErrInvalid, e.Strategy)
	}
	for _, c := range e.Filter.Countries {
		if len(c) != 2 {
			return fmt.Errorf("%w: country filter must use ISO 3166 alpha-2 codes", ErrInvalid)
		}
	}
	for _, c := range e.Filter.ExcludeCountries {
		if len(c) != 2 {
			return fmt.Errorf("%w: excluded country must use ISO 3166 alpha-2 codes", ErrInvalid)
		}
		if blockedCountry(e.Filter.Countries, c) {
			return fmt.Errorf("%w: excluded country %q is also an allowed country", ErrInvalid, c)
		}
	}
	for _, f := range e.Filter.IPFamilies {
		if !ValidIPFamily(f) {
			return fmt.Errorf("%w: ip family must be v4 or v6", ErrInvalid)
		}
	}
	if e.Filter.MaxLatencyMS != nil {
		if *e.Filter.MaxLatencyMS < 1 || *e.Filter.MaxLatencyMS > MaxLatencyLimitMS {
			return fmt.Errorf("%w: max_latency_ms must be 1..%d", ErrInvalid, MaxLatencyLimitMS)
		}
	}
	for _, tier := range e.Filter.QualityTiers {
		if !tier.Valid() {
			return fmt.Errorf("%w: quality tier must be 1 (T1), 2 (T2) or 3 (T3)", ErrInvalid)
		}
	}
	for _, service := range e.Filter.RequiredServices {
		if !ValidRequiredService(service) {
			return fmt.Errorf("%w: unknown required service %q", ErrInvalid, service)
		}
	}
	if e.CategoryID != nil && *e.CategoryID <= 0 {
		return fmt.Errorf("%w: category_id must be positive", ErrInvalid)
	}
	if !ValidSystemSlotKey(e.SystemSlot) {
		return fmt.Errorf("%w: unknown system_slot %q", ErrInvalid, e.SystemSlot)
	}
	// Auto-failover is only meaningful for a custom specify port: system ports
	// keep their legacy fixed/random behavior and other modes select nodes per
	// request, so a policy there would be silently ignored.
	if e.Failover != nil {
		if e.Mode != EntryModeSpecify {
			return fmt.Errorf("%w: failover is only valid for specify entries", ErrInvalid)
		}
		if e.SystemSlot != "" {
			return fmt.Errorf("%w: system entries cannot enable failover", ErrInvalid)
		}
		if e.Failover.RankBy != "" && !e.Failover.RankBy.Valid() {
			return fmt.Errorf("%w: unknown failover rank_by %q", ErrInvalid, e.Failover.RankBy)
		}
	}
	return nil
}

func blockedCountry(allowed []string, country string) bool {
	for _, c := range allowed {
		if strings.EqualFold(strings.TrimSpace(c), strings.TrimSpace(country)) {
			return true
		}
	}
	return false
}

// NodeRoute is the routing-relevant description of a node. Health is kept out
// of this record so health updates never invalidate the policy snapshot.
type NodeRoute struct {
	Key      NodeKey
	Protocol string
	Country  string
	// ExitCountry is the country measured from the node's exit IP. It fills in
	// for Country when no configured country exists, so a country filter can
	// match nodes that were never manually labeled.
	ExitCountry string
	// ExitIP is the last measured exit IP literal; IPFamilyOf derives the
	// family used by Filter.IPFamilies.
	ExitIP    string
	SourceIDs []int64
	Tags      []string
	Disabled  bool
}

// EffectiveCountry returns the configured country when present, else the
// measured exit country. Both are returned lowercased for comparisons.
func (r NodeRoute) EffectiveCountry() string {
	if c := strings.ToLower(strings.TrimSpace(r.Country)); c != "" {
		return c
	}
	return strings.ToLower(strings.TrimSpace(r.ExitCountry))
}

// Matches reports whether a route satisfies the filter and is usable. tier is
// the node's persisted quality tier; pass 0 (NodeTier's zero value) when the
// caller has no quality index, which only matters for a filter with a
// QualityTiers gate.
func (f Filter) Matches(r NodeRoute, h Health, tier NodeTier) bool {
	return f.MatchesWithReachability(r, h, tier, false)
}

// MatchesWithReachability is Matches with an end-to-end reachability override:
// a node whose direct health is down still passes the health gate when
// reachable is true, because a measured transit path to the same landing node
// proved the landing reachable. Every other filter axis (latency, quality
// tiers, IP family, countries, protocols, sources, tags) is unchanged: an
// unreachable direct baseline cannot satisfy a latency gate.
func (f Filter) MatchesWithReachability(r NodeRoute, h Health, tier NodeTier, reachable bool) bool {
	if r.Disabled {
		return false
	}
	if !h.State.Usable() && !reachable {
		return false
	}
	return f.matchesAxes(r, h, tier)
}

// MatchesIgnoringHealth applies every filter axis except the node-health gate
// (disabled nodes are still excluded). It is used to find nodes that match an
// entry's filter and were excluded only because their direct probe failed, so
// bounded exploration demand can be recorded without loosening routing.
func (f Filter) MatchesIgnoringHealth(r NodeRoute, h Health, tier NodeTier) bool {
	if r.Disabled {
		return false
	}
	return f.matchesAxes(r, h, tier)
}

func (f Filter) matchesAxes(r NodeRoute, h Health, tier NodeTier) bool {
	if f.MaxLatencyMS != nil {
		if h.LatencyMS == nil || *h.LatencyMS > *f.MaxLatencyMS {
			return false
		}
	}
	return f.MatchesDurable(r, tier)
}

// MatchesDurable reports whether a node's durable route properties and
// persisted quality tier satisfy the filter axes that do not depend on runtime
// observations (protocol, IP family, country, sources, tags and quality tier).
// It deliberately ignores health, latency, required services and the disabled
// flag is still enforced by MatchesRoute. Node-access exploration uses it to
// decide which landings a port could use once a path is measured, without
// requiring the direct route to already meet the port's latency limit.
func (f Filter) MatchesDurable(r NodeRoute, tier NodeTier) bool {
	if !f.MatchesRoute(r) {
		return false
	}
	if len(f.QualityTiers) > 0 {
		for _, want := range f.QualityTiers {
			if tier.Valid() && tier == want {
				return true
			}
		}
		return false
	}
	return true
}

// MatchesRoute reports whether a node's durable route properties satisfy the
// filter axes that do not depend on runtime observations: protocol, exit IP
// family, configured/measured country, sources and tags. A disabled node never
// matches. It is shared by the health-aware Matches path and by write-time
// admission checks, so the durable part of the filter has one implementation.
func (f Filter) MatchesRoute(r NodeRoute) bool {
	if r.Disabled {
		return false
	}
	fail, missing, _ := routeAxisIssues(f, r)
	if len(fail) > 0 {
		return false
	}
	for _, m := range missing {
		// An exclude-only filter keeps unprofiled nodes: only a positive match
		// removes a country. A positive country allow-list still needs data.
		if m == "country" && len(f.Countries) == 0 {
			continue
		}
		return false
	}
	return true
}

// routeAxisIssues reports the filter axes carried by the node route itself.
// Missing means the node lacks the evidence needed to answer the axis (unknown
// country or IP family); fail means the route is positively outside the filter.
func routeAxisIssues(f Filter, r NodeRoute) (fail, missing []string, reasons []FailoverReason) {
	if len(f.IPFamilies) > 0 {
		family := IPFamilyOf(r.ExitIP)
		found := false
		for _, want := range f.IPFamilies {
			if strings.EqualFold(strings.TrimSpace(want), family) && family != "" {
				found = true
				break
			}
		}
		if !found {
			if family == "" {
				missing = append(missing, "ip_family")
				reasons = append(reasons, FailoverReasonIPFamilyUnknown)
			} else {
				fail = append(fail, "ip_family")
				reasons = append(reasons, FailoverReasonIPFamily)
			}
		}
	}
	if len(f.Countries) > 0 {
		country := r.EffectiveCountry()
		found := false
		for _, c := range f.Countries {
			if strings.ToLower(strings.TrimSpace(c)) == country && country != "" {
				found = true
				break
			}
		}
		if !found {
			if country == "" {
				missing = append(missing, "country")
				reasons = append(reasons, FailoverReasonCountryUnknown)
			} else {
				fail = append(fail, "country")
				reasons = append(reasons, FailoverReasonCountry)
			}
		}
	}
	if len(f.ExcludeCountries) > 0 {
		country := r.EffectiveCountry()
		if country == "" {
			missing = append(missing, "country")
			reasons = append(reasons, FailoverReasonCountryUnknown)
		} else {
			for _, c := range f.ExcludeCountries {
				if strings.ToLower(strings.TrimSpace(c)) == country {
					fail = append(fail, "country")
					reasons = append(reasons, FailoverReasonCountry)
					break
				}
			}
		}
	}
	if len(f.Protocols) > 0 {
		proto := strings.ToLower(strings.TrimSpace(r.Protocol))
		found := false
		for _, p := range f.Protocols {
			if proto != "" && strings.ToLower(strings.TrimSpace(p)) == proto {
				found = true
				break
			}
		}
		if !found {
			fail = append(fail, "protocol")
			reasons = append(reasons, FailoverReasonProtocol)
		}
	}
	if len(f.SourceIDs) > 0 {
		found := false
		for _, sid := range r.SourceIDs {
			for _, want := range f.SourceIDs {
				if sid == want {
					found = true
					break
				}
			}
			if found {
				break
			}
		}
		if !found {
			fail = append(fail, "source")
			reasons = append(reasons, FailoverReasonSource)
		}
	}
	if len(f.Tags) > 0 {
		found := false
		for _, tag := range r.Tags {
			for _, want := range f.Tags {
				if strings.TrimSpace(tag) == strings.TrimSpace(want) {
					found = true
					break
				}
			}
			if found {
				break
			}
		}
		if !found {
			fail = append(fail, "tag")
			reasons = append(reasons, FailoverReasonTag)
		}
	}
	return fail, missing, reasons
}

// SelectCandidates returns the usable node keys matching the filter, sorted by
// node_key. Routing functions expect this order. quality supplies the persisted
// tier per node; nil means no node has been evaluated yet (a quality-gated
// filter then selects nothing).
func SelectCandidates(routes []NodeRoute, health HealthIndex, quality QualityIndex, f Filter) []NodeKey {
	return SelectCandidatesWithReachability(routes, health, quality, f, nil)
}

// SelectCandidatesWithReachability is SelectCandidates plus the transit-path
// reachability override: a health-down landing node listed in reachable is
// still a candidate. A nil or empty map behaves exactly like SelectCandidates.
func SelectCandidatesWithReachability(routes []NodeRoute, health HealthIndex, quality QualityIndex, f Filter, reachable map[NodeKey]bool) []NodeKey {
	out := make([]NodeKey, 0, len(routes))
	for _, r := range routes {
		h := Health{}
		if health != nil {
			if v, ok := health[r.Key]; ok {
				h = v
			}
		}
		if f.MatchesWithReachability(r, h, quality.Tier(r.Key), reachable[r.Key]) {
			out = append(out, r.Key)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
