package domain

import (
	"fmt"
	"math"
	"net/netip"
	"slices"
	"strings"
	"time"
)

// This file is the single pure-logic home of custom-port pools and account
// failover. The app layer gathers immutable observations (effective path,
// quality, services, exit, occupancy), calls these functions, and then commits
// the resulting decision in a short transaction. Runtime routing consumes the
// same published observations, so a candidate preview and an actual dial agree.

// FailoverRank selects the primary ordering of replacement candidates.
type FailoverRank string

const (
	FailoverRankLatency FailoverRank = "latency"
	FailoverRankCountry FailoverRank = "country"
	FailoverRankQuality FailoverRank = "quality"
)

// Valid reports whether r is a known ranking.
func (r FailoverRank) Valid() bool {
	switch r {
	case FailoverRankLatency, FailoverRankCountry, FailoverRankQuality:
		return true
	}
	return false
}

// Effective returns r when valid, else the default latency-first ordering.
func (r FailoverRank) Effective() FailoverRank {
	if r.Valid() {
		return r
	}
	return FailoverRankLatency
}

// EntryFailover is the optional per-entry auto-failover configuration. A nil
// pointer on the entry keeps failover disabled; accounts with a node target
// stay strictly fixed.
type EntryFailover struct {
	RankBy        FailoverRank `json:"rank_by"`
	MinimizeReuse bool         `json:"minimize_reuse"`
	CountryOrder  []string     `json:"country_order,omitempty"`
}

// NormalizeEntryFailover returns a canonical copy: the rank defaults to
// latency, country_order is trimmed, lowercased, deduplicated and keeps its
// first-seen preference order. Every country_order code must be allowed by the
// filter: when allowed countries are configured it must be a member; excluded
// countries are always rejected. Empty allowed countries means every
// non-excluded country is allowed.
func NormalizeEntryFailover(f EntryFailover, allowed, excluded []string) (EntryFailover, error) {
	out := EntryFailover{
		RankBy:        f.RankBy.Effective(),
		MinimizeReuse: f.MinimizeReuse,
	}
	if f.RankBy != "" && !f.RankBy.Valid() {
		return EntryFailover{}, fmt.Errorf("%w: unknown failover rank_by %q", ErrInvalid, f.RankBy)
	}
	allowedSet := make(map[string]bool, len(allowed))
	for _, c := range allowed {
		allowedSet[strings.ToLower(strings.TrimSpace(c))] = true
	}
	excludedSet := make(map[string]bool, len(excluded))
	for _, c := range excluded {
		excludedSet[strings.ToLower(strings.TrimSpace(c))] = true
	}
	seen := map[string]bool{}
	for _, raw := range f.CountryOrder {
		c := strings.ToLower(strings.TrimSpace(raw))
		if c == "" {
			continue
		}
		if len(c) != 2 {
			return EntryFailover{}, fmt.Errorf("%w: country_order must use ISO 3166 alpha-2 codes", ErrInvalid)
		}
		if excludedSet[c] {
			return EntryFailover{}, fmt.Errorf("%w: country_order country %q is excluded", ErrInvalid, c)
		}
		if len(allowedSet) > 0 && !allowedSet[c] {
			return EntryFailover{}, fmt.Errorf("%w: country_order country %q is not in the allowed countries", ErrInvalid, c)
		}
		if seen[c] {
			continue
		}
		seen[c] = true
		out.CountryOrder = append(out.CountryOrder, c)
	}
	return out, nil
}

// BuiltinServiceKeys is the display order of the built-in AI entries. Every
// key has a matching reachability target of the same name, so a fresh pass of
// that target is the service evidence; grok stays API-only (the entry form
// does not offer it).
var BuiltinServiceKeys = []string{"openai", "anthropic", "gemini", "grok", "workbuddy"}

// ValidRequiredService reports whether name is one of the built-in AI entry
// points usable as a required service. The entry form offers every entry but
// grok; the API accepts all of them.
func ValidRequiredService(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "openai", "anthropic", "gemini", "grok", "workbuddy":
		return true
	}
	return false
}

// ---------------------------------------------------------------------------
// Observations
// ---------------------------------------------------------------------------

// EffectivePathObservation is what a new connection to a landing node would
// actually use right now: the selected managed-path candidate when one is
// usable, otherwise the direct node route. Known=false means usability cannot
// be confirmed (engine rebuilding, outbound set unavailable), which is missing
// evidence rather than a confirmed failure.
type EffectivePathObservation struct {
	Known   bool
	Usable  bool
	Managed bool
	// Transit is true when the selected managed path has more than one hop
	// (a prefix node before the landing). A managed direct path (hops=[landing])
	// and the direct fallback both report false.
	Transit bool
	// Tag is the content tag of the managed path ("n:<L>" or "p:<R>/<L>"),
	// or "" for a plain direct fallback.
	Tag          string
	LatencyMS    *int64
	LatencyFresh bool
	CheckedAt    *time.Time
}

// ServiceObservation is one AI-entry result for one node. Fresh is false when
// the result expired or the node's exit moved; status is still carried so the
// UI can show the expired answer without treating it as current evidence.
type ServiceObservation struct {
	Known     bool
	Fresh     bool
	Status    ReachabilityStatus
	CheckedAt *time.Time
}

// ServiceIndexEntry is one node's published AI-entry statuses. The app computes
// it from the persisted reachability rows; every consumer revalidates it at the
// current clock and current route with EvidenceAt/PassesAt instead of trusting
// the Fresh/StaleReason snapshot alone.
type ServiceIndexEntry struct {
	CheckedAt   time.Time
	ExitIP      string
	ExitCountry string
	Fresh       bool
	// StaleReason is "exit_changed" or "expired" when Fresh is false because
	// the stored answer no longer describes the node's current exit.
	StaleReason string
	Statuses    map[string]ReachabilityStatus
}

// ServiceIndex maps node keys to their published AI-entry index.
type ServiceIndex map[NodeKey]ServiceIndexEntry

// EvidenceAt reports whether e still describes route's current exit at now.
// Time freshness and exit-signature matching are checked together here, so
// previews, allocation and new connections share one rule. The returned reason
// is "exit_changed" or "expired" when the evidence is not current.
func (e ServiceIndexEntry) EvidenceAt(route NodeRoute, now time.Time, ttl time.Duration) (bool, string) {
	if !ExitSignatureMatches(e.ExitIP, e.ExitCountry, route.ExitIP, route.EffectiveCountry()) {
		return false, ReachabilityStaleExitChanged
	}
	if !ReachabilityResultFresh(e.CheckedAt, now, ttl) {
		return false, "expired"
	}
	return true, ""
}

// PassesAt reports whether one service has a current, explicit pass for the
// route at now. Missing, stale, exit-changed and non-pass statuses all fail.
func (s ServiceIndex) PassesAt(key NodeKey, route NodeRoute, service string, now time.Time, ttl time.Duration) bool {
	e, ok := s[key]
	if !ok {
		return false
	}
	if fresh, _ := e.EvidenceAt(route, now, ttl); !fresh {
		return false
	}
	service = strings.ToLower(strings.TrimSpace(service))
	status, ok := e.Statuses[service]
	return ok && status == ReachabilityPass
}

// RequiredPassAt reports whether every required service has current evidence
// at now against route. Empty required means no constraint.
func (s ServiceIndex) RequiredPassAt(key NodeKey, route NodeRoute, required []string, now time.Time, ttl time.Duration) bool {
	for _, raw := range required {
		service := strings.ToLower(strings.TrimSpace(raw))
		if service == "" {
			continue
		}
		if !s.PassesAt(key, route, service, now, ttl) {
			return false
		}
	}
	return true
}

// LandingObservation is the immutable state of one landing node used by pool
// admission, binding evaluation and replacement ranking.
type LandingObservation struct {
	Key   NodeKey
	Name  string
	Route NodeRoute
	// Health is the direct node health (used for display and fallback when the
	// effective path is direct). Latency gates always use Path, never Health.
	Health Health
	// Tier is the persisted quality tier; QualityKnown is false when quality
	// data is unavailable/stale or the node was never evaluated.
	Tier          NodeTier
	QualityKnown  bool
	QualityScore  *float64
	Path          EffectivePathObservation
	Services      map[string]ServiceObservation
	SourceMissing bool
	OutboundKnown bool
	Outbound      bool
	Observed      bool
}

// ExitGroup normalizes a candidate's measured exit IP into the occupancy
// identity: IPv4-mapped IPv6 collapses to IPv4 and literals are canonicalized.
// Nodes without a known exit IP fall back to their node key and report
// known=false so callers can mark IP spread as unverifiable.
func ExitGroup(ip string, key NodeKey) (group string, known bool) {
	addr, err := netip.ParseAddr(strings.TrimSpace(ip))
	if err != nil {
		return "node:" + string(key), false
	}
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	return addr.String(), true
}

// PoolOptions carries the entry configuration and the per-account occupancy
// view used to rank candidates. Others maps an exit group to the number of
// *other* enabled accounts currently occupying it (the account being evaluated
// is excluded by the caller); for new assignments it is the current occupancy.
type PoolOptions struct {
	Filter   Filter
	Failover EntryFailover
	Others   map[string]int
}

// PoolCandidate is one admitted node with its computed exit identity and
// occupancy. Basis is the human-readable selection evidence persisted with a
// switch.
type PoolCandidate struct {
	Obs       LandingObservation
	ExitIP    string
	ExitGroup string
	ExitKnown bool
	UnknownIP bool
	Occupancy int
	Basis     string
	LatencyMS *int64
	Score     *float64
	Country   string
}

// FailoverReason is the stable machine reason for a binding decision.
type FailoverReason string

const (
	FailoverReasonNone            FailoverReason = ""
	FailoverReasonLatencyExceeded FailoverReason = "latency_exceeded"
	FailoverReasonLatencyUnknown  FailoverReason = "latency_unknown"
	FailoverReasonPathUnavailable FailoverReason = "path_unavailable"
	FailoverReasonNodeUnavailable FailoverReason = "node_unavailable"
	FailoverReasonCountry         FailoverReason = "country_mismatch"
	FailoverReasonCountryUnknown  FailoverReason = "country_unknown"
	FailoverReasonService         FailoverReason = "service_failed"
	FailoverReasonServiceEvidence FailoverReason = "service_evidence_missing"
	FailoverReasonQuality         FailoverReason = "quality_tier"
	FailoverReasonQualityEvidence FailoverReason = "quality_evidence_missing"
	FailoverReasonIPFamily        FailoverReason = "ip_family"
	FailoverReasonIPFamilyUnknown FailoverReason = "ip_family_unknown"
	FailoverReasonProtocol        FailoverReason = "protocol"
	FailoverReasonSource          FailoverReason = "source"
	FailoverReasonTag             FailoverReason = "tag"
	FailoverReasonSourceMissing   FailoverReason = "source_missing"
	FailoverReasonEvidenceMissing FailoverReason = "evidence_missing"
	FailoverReasonNoCandidate     FailoverReason = "no_candidate"
	FailoverReasonReplacement     FailoverReason = "replacement_selected"
)

// AccountFailoverStatus is the visible state of one account's binding.
type AccountFailoverStatus string

const (
	// FailoverStatusFixed is a node-target account whose entry has failover
	// disabled; the binding is strictly fixed.
	FailoverStatusFixed       AccountFailoverStatus = "fixed"
	FailoverStatusKeep        AccountFailoverStatus = "keep"
	FailoverStatusDegraded    AccountFailoverStatus = "degraded"
	FailoverStatusWaiting     AccountFailoverStatus = "waiting_data"
	FailoverStatusUnavailable AccountFailoverStatus = "unavailable"
	// FailoverStatusSwitch is an internal evaluation result meaning a
	// replacement is ready to commit. It is never persisted as a binding state.
	FailoverStatusSwitch AccountFailoverStatus = "switch"
)

// AccountGateStatus is what runtime routing must do for the next connection of
// a failover-managed account.
type AccountGateStatus string

const (
	AccountGateAllow AccountGateStatus = "allow"
	AccountGateWait  AccountGateStatus = "wait"
	AccountGateDeny  AccountGateStatus = "deny"
)

// AccountGateKey identifies one account for runtime routing gates.
type AccountGateKey struct {
	EntryID  int64
	Username string
}

// AccountGate is the published dial gate of one failover-managed account.
type AccountGate struct {
	Status AccountGateStatus
	Reason FailoverReason
	Detail string
}

// PoolEvaluation is the decision for one account's current binding plus the
// ranked replacement list. Status is one of keep/degraded/waiting_data/
// unavailable/switch; Switch=true means Replacement is ready to commit.
type PoolEvaluation struct {
	Status          AccountFailoverStatus
	Switch          bool
	Reason          FailoverReason
	Detail          string
	Replacement     *PoolCandidate
	Ranked          []PoolCandidate
	Current         *PoolCandidate
	NeedsRetest     bool
	MissingEvidence []string
	AdmissionMS     *int64
	TriggerMS       *int64
	Basis           string
}

// assessBinding classifies one landing against the filter's hard conditions.
// fail holds confirmed violations (the binding is not allowed); missing holds
// axes whose evidence is unavailable right now (do not treat as a violation).
// pathKnown/pathUsable are reported separately so callers can distinguish a
// confirmed unreachable path from an engine rebuild.
func assessBinding(obs LandingObservation, f Filter) (fail, missing []string, reasons []FailoverReason, pathKnown, pathUsable bool) {
	if !obs.Observed {
		return []string{"node"}, nil, []FailoverReason{FailoverReasonNodeUnavailable}, true, false
	}
	if obs.Route.Disabled {
		return []string{"node"}, nil, []FailoverReason{FailoverReasonNodeUnavailable}, true, false
	}
	pathKnown = obs.OutboundKnown && obs.Path.Known
	pathUsable = pathKnown && obs.Outbound && obs.Path.Usable
	if !pathKnown {
		missing = append(missing, "path")
		reasons = append(reasons, FailoverReasonEvidenceMissing)
	} else if !pathUsable {
		fail = append(fail, "path")
		reasons = append(reasons, FailoverReasonPathUnavailable)
	}

	if f.QualityBounded() {
		if !obs.QualityKnown || !obs.Tier.Valid() {
			missing = append(missing, "quality")
			reasons = append(reasons, FailoverReasonQualityEvidence)
		} else if !tierInSet(obs.Tier, f.QualityTiers) {
			fail = append(fail, "quality")
			reasons = append(reasons, FailoverReasonQuality)
		}
	}
	routeFail, routeMissing, routeReasons := routeAxisIssues(f, obs.Route)
	fail = append(fail, routeFail...)
	missing = append(missing, routeMissing...)
	reasons = append(reasons, routeReasons...)
	for _, raw := range f.RequiredServices {
		service := strings.ToLower(strings.TrimSpace(raw))
		if service == "" {
			continue
		}
		so, ok := obs.Services[service]
		if !ok || !so.Known || !so.Fresh {
			missing = append(missing, "service:"+service)
			reasons = append(reasons, FailoverReasonServiceEvidence)
			continue
		}
		switch so.Status {
		case ReachabilityPass:
			// Satisfied.
		case ReachabilityFail:
			// Explicit refusal or transport/server failure: a confirmed
			// violation that may move the binding to a fresh replacement.
			fail = append(fail, "service:"+service)
			reasons = append(reasons, FailoverReasonService)
		default:
			// unknown/warn/challenge say nothing conclusive about the exit IP:
			// keep the binding, restrict new connections and retest instead
			// of treating the binding as failed.
			missing = append(missing, "service:"+service)
			reasons = append(reasons, FailoverReasonServiceEvidence)
		}
	}
	return fail, missing, reasons, pathKnown, pathUsable
}

// admitLanding reports whether obs may be assigned to a new account or used as
// a replacement: all hard conditions must be proven fresh, the effective path
// must be usable, and the node must still come from at least one source. An
// unknown or stale latency fails admission when a latency limit is configured;
// with no limit it is allowed and only ranks last.
func admitLanding(obs LandingObservation, f Filter, allowMissingLatency bool) (bool, FailoverReason) {
	if obs.SourceMissing {
		return false, FailoverReasonSourceMissing
	}
	if !obs.Observed || obs.Route.Disabled {
		return false, FailoverReasonNodeUnavailable
	}
	if !obs.OutboundKnown || !obs.Path.Known {
		return false, FailoverReasonEvidenceMissing
	}
	if !obs.Outbound || !obs.Path.Usable {
		return false, FailoverReasonPathUnavailable
	}
	fail, missing, reasons, _, _ := assessBinding(obs, f)
	if len(fail) > 0 {
		return false, reasons[0]
	}
	if len(missing) > 0 {
		return false, FailoverReasonEvidenceMissing
	}
	if f.MaxLatencyMS != nil {
		if !obs.Path.LatencyFresh || obs.Path.LatencyMS == nil {
			if !allowMissingLatency {
				return false, FailoverReasonLatencyUnknown
			}
		} else if *obs.Path.LatencyMS > *f.MaxLatencyMS {
			return false, FailoverReasonLatencyExceeded
		}
	}
	return true, FailoverReasonNone
}

// Admits reports whether obs is admitted as a new binding/replacement under f.
func Admits(obs LandingObservation, f Filter) bool {
	ok, _ := admitLanding(obs, f, false)
	return ok
}

func tierInSet(tier NodeTier, set []NodeTier) bool {
	for _, want := range set {
		if tier.Valid() && tier == want {
			return true
		}
	}
	return false
}

func effectiveLatency(obs LandingObservation) (int64, bool) {
	if !obs.Path.LatencyFresh || obs.Path.LatencyMS == nil || *obs.Path.LatencyMS < 0 {
		return 0, false
	}
	return *obs.Path.LatencyMS, true
}

func countryGroup(currentCountry, candidateCountry string, order []string) int {
	candidateCountry = strings.ToLower(strings.TrimSpace(candidateCountry))
	currentCountry = strings.ToLower(strings.TrimSpace(currentCountry))
	if candidateCountry == "" {
		return len(order) + 2
	}
	if currentCountry != "" && candidateCountry == currentCountry {
		return 0
	}
	for i, c := range order {
		if strings.ToLower(strings.TrimSpace(c)) == candidateCountry {
			return 1 + i
		}
	}
	return 1 + len(order)
}

func candidateBasis(c PoolCandidate, opts PoolOptions, main string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "rank_by=%s", opts.Failover.RankBy.Effective())
	if opts.Failover.MinimizeReuse {
		if c.ExitKnown {
			fmt.Fprintf(&b, "; occupancy=%d", c.Occupancy)
		} else {
			fmt.Fprintf(&b, "; occupancy=unknown")
		}
	} else {
		fmt.Fprintf(&b, "; occupancy=ignored")
	}
	switch main {
	case "latency":
		if c.LatencyMS != nil {
			fmt.Fprintf(&b, "; latency_ms=%d", *c.LatencyMS)
		} else {
			b.WriteString("; latency_ms=unknown")
		}
	case "quality":
		if c.Score != nil {
			fmt.Fprintf(&b, "; quality_score=%.2f", *c.Score)
		} else {
			b.WriteString("; quality_score=unknown")
		}
	case "country":
		if c.Country != "" {
			fmt.Fprintf(&b, "; country=%s", c.Country)
		} else {
			b.WriteString("; country=unknown")
		}
	}
	if c.ExitKnown && c.ExitIP != "" {
		fmt.Fprintf(&b, "; exit_ip=%s", c.ExitIP)
	} else {
		b.WriteString("; exit_ip=unknown")
	}
	return b.String()
}

// rankCandidates returns the admitted candidates (excluding current when
// non-nil) in failover order. minimize_reuse puts known exits before unknown
// ones and then lower occupancy before the primary ranking; without it the
// primary ranking alone decides.
func rankCandidates(pool []LandingObservation, current *LandingObservation, opts PoolOptions, allowMissingLatency bool) []PoolCandidate {
	f := opts.Filter
	rank := opts.Failover.RankBy.Effective()
	currentCountry := ""
	if current != nil {
		currentCountry = current.Route.EffectiveCountry()
	}
	out := make([]PoolCandidate, 0, len(pool))
	for _, obs := range pool {
		if current != nil && obs.Key == current.Key {
			continue
		}
		if ok, _ := admitLanding(obs, f, allowMissingLatency); !ok {
			continue
		}
		group, known := ExitGroup(obs.Route.ExitIP, obs.Key)
		c := PoolCandidate{
			Obs:       obs,
			ExitIP:    strings.TrimSpace(obs.Route.ExitIP),
			ExitGroup: group,
			ExitKnown: known,
			UnknownIP: !known,
			Occupancy: opts.Others[group],
			Country:   obs.Route.EffectiveCountry(),
		}
		if c.Occupancy < 0 {
			c.Occupancy = 0
		}
		if lat, ok := effectiveLatency(obs); ok {
			v := lat
			c.LatencyMS = &v
		}
		if obs.QualityKnown && obs.QualityScore != nil {
			v := *obs.QualityScore
			c.Score = &v
		}
		c.Basis = candidateBasis(c, opts, string(rank))
		out = append(out, c)
	}
	scoreKey := func(c PoolCandidate) float64 {
		if c.Score == nil {
			return math.Inf(1)
		}
		return *c.Score
	}
	// qualityKey ranks known quality scores descending while keeping an
	// unknown score last (examples.py: main = -x.score).
	qualityKey := func(c PoolCandidate) float64 {
		if c.Score == nil {
			return math.Inf(1)
		}
		return -*c.Score
	}
	latKey := func(c PoolCandidate) float64 {
		if c.LatencyMS == nil {
			return math.Inf(1)
		}
		return float64(*c.LatencyMS)
	}
	slices.SortStableFunc(out, func(a, b PoolCandidate) int {
		if opts.Failover.MinimizeReuse {
			if a.UnknownIP != b.UnknownIP {
				if a.UnknownIP {
					return 1
				}
				return -1
			}
			if a.Occupancy != b.Occupancy {
				if a.Occupancy < b.Occupancy {
					return -1
				}
				return 1
			}
		}
		var am, bm float64
		switch rank {
		case FailoverRankQuality:
			am, bm = qualityKey(a), qualityKey(b)
		case FailoverRankCountry:
			am = float64(countryGroup(currentCountry, a.Country, opts.Failover.CountryOrder))
			bm = float64(countryGroup(currentCountry, b.Country, opts.Failover.CountryOrder))
		default:
			am, bm = latKey(a), latKey(b)
		}
		if am != bm {
			if am < bm {
				return -1
			}
			return 1
		}
		// Ties: latency, quality (desc), stable node_key; missing last.
		if a.LatencyMS != nil || b.LatencyMS != nil {
			al, bl := latKey(a), latKey(b)
			if al != bl {
				if al < bl {
					return -1
				}
				return 1
			}
		}
		if a.Score != nil || b.Score != nil {
			as, bs := scoreKey(a), scoreKey(b)
			if as != bs {
				if as > bs {
					return -1
				}
				return 1
			}
		}
		switch {
		case a.Obs.Key < b.Obs.Key:
			return -1
		case a.Obs.Key > b.Obs.Key:
			return 1
		}
		return 0
	})
	return out
}

// RankCandidates returns every admissible candidate for a new assignment
// (current=nil) or replacement (current non-nil) in the entry's failover order.
func RankCandidates(pool []LandingObservation, current *LandingObservation, opts PoolOptions) []PoolCandidate {
	return rankCandidates(pool, current, opts, false)
}

// RankRetestCandidates ranks nodes that qualify for a retest request rather
// than for a new binding. It applies every filter gate except a missing or
// stale latency sample, which is exactly the evidence the retest will collect;
// a known latency above the limit still excludes the node. Priority and budget
// are left to the caller.
func RankRetestCandidates(pool []LandingObservation, current *LandingObservation, opts PoolOptions) []PoolCandidate {
	return rankCandidates(pool, current, opts, true)
}

// EvaluateBinding decides what to do with one account's current binding and
// ranks its replacements from the same observation set. The decision follows
// the executable policy examples:
//
//   - A binding that satisfies every hard condition and whose current latency
//     is below 2x max_latency_ms (or when no limit is configured) is kept. A
//     binding between 1x and 2x the limit is kept, not migrated for being
//     faster elsewhere.
//   - Latency at or above 2x the limit triggers a switch. With no admissible
//     replacement the binding is degraded and kept ("超限，等待替补").
//   - A confirmed hard violation or unusable path triggers a switch; with no
//     admissible replacement the binding is explicitly unavailable.
//   - Missing evidence for a hard condition (stale service result, quality
//     data read error, engine rebuild) pauses new connections (waiting_data)
//     instead of switching or treating the binding as failed.
//   - Unknown/stale latency never triggers a switch and never counts as zero.
func EvaluateBinding(currentKey NodeKey, pool []LandingObservation, opts PoolOptions) PoolEvaluation {
	f := opts.Filter
	limit := f.MaxLatencyMS
	ev := PoolEvaluation{AdmissionMS: cloneInt64Ptr(limit)}
	if limit != nil {
		t := *limit * 2
		ev.TriggerMS = &t
	}
	var current *LandingObservation
	for i := range pool {
		if pool[i].Key == currentKey {
			obs := pool[i]
			current = &obs
			break
		}
	}
	if current == nil {
		// A deleted node still has an identity in the account binding.
		missing := LandingObservation{Key: currentKey}
		current = &missing
	}
	ev.Ranked = rankCandidates(pool, current, opts, false)
	if obs := *current; obs.Observed {
		if lat, ok := effectiveLatency(obs); ok {
			v := lat
			ev.Current = &PoolCandidate{
				Obs:       obs,
				ExitIP:    strings.TrimSpace(obs.Route.ExitIP),
				Country:   obs.Route.EffectiveCountry(),
				LatencyMS: &v,
			}
			ev.Current.ExitGroup, ev.Current.ExitKnown = ExitGroup(obs.Route.ExitIP, obs.Key)
			ev.Current.UnknownIP = !ev.Current.ExitKnown
			if obs.QualityKnown && obs.QualityScore != nil {
				s := *obs.QualityScore
				ev.Current.Score = &s
			}
			ev.Current.Occupancy = opts.Others[ev.Current.ExitGroup]
		}
	}

	fail, missing, reasons, _, pathUsable := assessBinding(*current, f)
	ev.MissingEvidence = missing
	latKnown := false
	if _, ok := effectiveLatency(*current); ok {
		latKnown = true
	}
	if current.SourceMissing {
		// Source-missing old bindings stay usable; their availability is
		// retested with priority instead of being moved off directly.
		ev.NeedsRetest = true
	}

	// A fresh measured latency at or above 2x the admission limit is an
	// independent switch trigger even when another hard condition currently
	// lacks evidence: the overrun itself is already proven by the path sample.
	// ev.Ranked only contains replacements that satisfy every admission rule,
	// including fresh hard-condition evidence. When no such replacement
	// qualifies, the missing-evidence branch below keeps the binding and
	// restricts new connections instead of switching on suspicion.
	if len(fail) == 0 && limit != nil && latKnown && current.Path.Known && *current.Path.LatencyMS >= 2*(*limit) && len(ev.Ranked) > 0 {
		lat := *current.Path.LatencyMS
		twoLimit := 2 * (*limit)
		ev.Status = FailoverStatusSwitch
		ev.Switch = true
		ev.Reason = FailoverReasonLatencyExceeded
		c := ev.Ranked[0]
		ev.Replacement = &c
		ev.Basis = c.Basis
		ev.Detail = fmt.Sprintf("当前路径延迟 %d ms 达到触发阈值 %d ms（2 × %d ms）", lat, twoLimit, *limit)
		return ev
	}

	// Missing evidence without any confirmed violation: pause new connections
	// and retest; never persist a switch on something that was not proven.
	if len(fail) == 0 && len(missing) > 0 {
		ev.Status = FailoverStatusWaiting
		ev.Reason = reasons[0]
		ev.Detail = "无法证明硬条件（" + strings.Join(missing, ", ") + "），等待数据恢复后重新决策"
		ev.NeedsRetest = true
		return ev
	}
	allowed := len(fail) == 0 && len(missing) == 0 && pathUsable
	if !allowed {
		ev.Reason = reasons[0]
		if len(missing) > 0 {
			ev.NeedsRetest = true
		}
		ev.Detail = "当前绑定不满足硬条件：" + strings.Join(fail, ", ")
		if len(ev.Ranked) > 0 {
			ev.Status = FailoverStatusSwitch
			ev.Switch = true
			c := ev.Ranked[0]
			ev.Replacement = &c
			ev.Reason = reasons[0]
			ev.Basis = c.Basis
			return ev
		}
		ev.Status = FailoverStatusUnavailable
		ev.Reason = FailoverReasonNoCandidate
		if len(reasons) > 0 {
			ev.Reason = reasons[0]
		}
		ev.Detail = "当前绑定不可用且暂无合格替补，保留原绑定等待补测或池变化"
		ev.NeedsRetest = true
		return ev
	}

	// The current binding satisfies every hard condition and its path is
	// usable. Latency only triggers a switch at 2x the admission limit.
	if limit != nil {
		if !latKnown {
			ev.Status = FailoverStatusKeep
			ev.Reason = FailoverReasonLatencyUnknown
			ev.Detail = "当前路径延迟未知或样本过期，保持绑定并请求复测"
			ev.NeedsRetest = true
			return ev
		}
		lat := *current.Path.LatencyMS
		twoLimit := 2 * (*limit)
		if lat >= twoLimit {
			if len(ev.Ranked) > 0 {
				ev.Status = FailoverStatusSwitch
				ev.Switch = true
				ev.Reason = FailoverReasonLatencyExceeded
				c := ev.Ranked[0]
				ev.Replacement = &c
				ev.Basis = c.Basis
				ev.Detail = fmt.Sprintf("当前路径延迟 %d ms 达到触发阈值 %d ms（2 × %d ms）", lat, twoLimit, *limit)
				return ev
			}
			ev.Status = FailoverStatusDegraded
			ev.Reason = FailoverReasonLatencyExceeded
			ev.Detail = "当前路径延迟超限，暂无合格替补，保持绑定等待替补"
			ev.NeedsRetest = true
			return ev
		}
	}
	ev.Status = FailoverStatusKeep
	if ev.NeedsRetest {
		ev.Detail = "当前绑定可用，来源缺失，优先安排复测"
	}
	return ev
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// GateForEvaluation maps a decision to the runtime dial gate. Keep and degraded
// bindings are still dialed; waiting_data pauses affected new connections;
// unavailable refuses them until a retest or pool change produces a usable
// target (or a replacement is committed).
func GateForEvaluation(ev PoolEvaluation, reason FailoverReason, detail string) AccountGate {
	switch ev.Status {
	case FailoverStatusKeep, FailoverStatusDegraded:
		return AccountGate{Status: AccountGateAllow}
	case FailoverStatusWaiting:
		d := ev.Detail
		if d == "" {
			d = "等待服务/路径证据恢复"
		}
		return AccountGate{Status: AccountGateWait, Reason: ev.Reason, Detail: d}
	case FailoverStatusUnavailable:
		d := ev.Detail
		if d == "" {
			d = "当前绑定不可用，暂无合格替补"
		}
		return AccountGate{Status: AccountGateDeny, Reason: ev.Reason, Detail: d}
	}
	if detail != "" {
		return AccountGate{Status: AccountGateDeny, Reason: reason, Detail: detail}
	}
	return AccountGate{Status: AccountGateAllow}
}

// ---------------------------------------------------------------------------
// Account failover view and switch records
// ---------------------------------------------------------------------------

// AccountFailoverSwitch is one committed automatic rebinding record.
type AccountFailoverSwitch struct {
	ID         int64
	EntryID    int64
	AccountID  int64
	OldNodeKey NodeKey
	NewNodeKey NodeKey
	Reason     FailoverReason
	Basis      string
	CreatedAt  time.Time
}

// FailoverSwitchRequest asks the store to move one account to a new node in a
// single batch transaction. ExpectRevision and OldNodeKey guard against a
// concurrent manual edit or a second allocator.
type FailoverSwitchRequest struct {
	AccountID      int64
	ExpectRevision string
	OldNodeKey     NodeKey
	NewNodeKey     NodeKey
	Reason         FailoverReason
	Basis          string
}

// FailoverBatch is one transaction's worth of account switches for an entry.
// ExpectEntryRevision guards against a concurrent entry configuration change.
type FailoverBatch struct {
	EntryID             int64
	ExpectEntryRevision string
	Switches            []FailoverSwitchRequest
	At                  time.Time
}

// FailoverBatchResult reports the switches that were actually committed (with
// their generated ids and revisions).
type FailoverBatchResult struct {
	EntryRevision string
	Applied       []AccountFailoverSwitch
	Accounts      []Account
}

// AccountFailoverServiceStatus is one service's evidence on an account view.
type AccountFailoverServiceStatus struct {
	Service     string
	Status      ReachabilityStatus
	CheckedAt   *time.Time
	Fresh       bool
	Stale       bool
	StaleReason string
}

// AccountFailoverView is the server-computed failover state of one account's
// binding, returned on account detail/list responses so the UI only renders
// what the server decided.
type AccountFailoverView struct {
	Enabled            bool
	Status             AccountFailoverStatus
	Reason             FailoverReason
	Detail             string
	NeedsRetest        bool
	MissingEvidence    []string
	RankBy             FailoverRank
	MinimizeReuse      bool
	AdmissionLatencyMS *int64
	TriggerLatencyMS   *int64
	EffectiveLatencyMS *int64
	ExitIP             string
	ExitCountry        string
	Occupancy          int
	SourceMissing      bool
	Services           []AccountFailoverServiceStatus
	LastSwitch         *AccountFailoverSwitch
}

// SelectEntryCandidates is the single candidate selector for strategy routing,
// failover previews and pool decisions. It differs from the legacy
// SelectCandidatesWithReachability in exactly the ways the new port model
// requires: reachability comes from the effective path (managed path selected
// or direct), latency is the effective-path latency (never a stale direct
// health value), and every required service must have a fresh explicit pass.
func SelectEntryCandidates(routes []NodeRoute, health HealthIndex, quality QualityIndex, services ServiceIndex, effective map[NodeKey]EffectivePathObservation, f Filter, now time.Time) []NodeKey {
	out := make([]NodeKey, 0, len(routes))
	for _, r := range routes {
		if r.Disabled {
			continue
		}
		ep, ok := effective[r.Key]
		if !ok || !ep.Known || !ep.Usable {
			continue
		}
		h := Health{}
		if health != nil {
			if v, ok := health[r.Key]; ok {
				h = v
			}
		}
		if !h.UsableAt(now) {
			continue
		}
		// The effective path's own sample is the latency gate input. A missing
		// or stale sample is unknown, never the old direct health latency.
		if ep.LatencyFresh && ep.LatencyMS != nil {
			v := *ep.LatencyMS
			h.LatencyMS = &v
		} else {
			h.LatencyMS = nil
		}
		if !f.MatchesWithReachability(r, h, quality.Tier(r.Key), now, true) {
			continue
		}
		if !services.RequiredPassAt(r.Key, r, f.RequiredServices, now, ReachabilityResultTTL) {
			continue
		}
		out = append(out, r.Key)
	}
	slices.Sort(out)
	return out
}
