package httpapi

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const maxBodyBytes = 1 << 20

// ---- domain -> API models ----

func healthToGen(h domain.Health) gen.Health {
	state := gen.HealthState(h.State)
	if state == "" || !state.Valid() {
		state = gen.HealthStateUnknown
	}
	return gen.Health{
		State:         state,
		LatencyMs:     h.LatencyMS,
		CheckedAt:     h.CheckedAt,
		SuccessStreak: h.SuccessStreak,
		FailStreak:    h.FailStreak,
		LastError:     h.LastError,
		Stale:         h.Stale,
		Source:        h.Source,
		CooldownUntil: h.CooldownUntil,
	}
}

func healthCountsToGen(c domain.HealthCounts) gen.HealthCounts {
	return gen.HealthCounts{
		Total:    c.Total,
		Healthy:  c.Healthy,
		Degraded: c.Degraded,
		Down:     c.Down,
		Unknown:  c.Unknown,
		Stale:    c.Stale,
	}
}

func engineStatusToGen(s app.EngineStatus) gen.EngineStatus {
	state := gen.EngineState(s.State)
	if state == "" || !state.Valid() {
		state = gen.EngineStateEmpty
	}
	var lastErr *string
	if s.LastError != "" {
		v := s.LastError
		lastErr = &v
	}
	return gen.EngineStatus{
		Hash:       s.Hash,
		State:      state,
		Generation: s.Generation,
		Outbounds:  s.Outbounds,
		Since:      s.Since,
		LastError:  lastErr,
	}
}

func purityToGen(p domain.Purity) gen.Purity {
	factors := make([]gen.PurityFactor, 0, len(p.Factors))
	for _, f := range p.Factors {
		var detail *string
		if f.Detail != "" {
			d := f.Detail
			detail = &d
		}
		factors = append(factors, gen.PurityFactor{
			Rule:   f.Rule,
			Label:  f.Label,
			Delta:  f.Delta,
			Detail: detail,
		})
	}
	label := gen.PurityLabel(p.Label)
	if !label.Valid() {
		label = gen.PurityLabel(domain.PurityLabel(p.Score))
	}
	return gen.Purity{
		Score:        p.Score,
		Label:        label,
		Factors:      factors,
		RulesVersion: p.RulesVersion,
	}
}

func profileToGen(p domain.NodeProfile) *gen.NodeProfile {
	out := &gen.NodeProfile{
		ExitIp:    p.ExitIP,
		Country:   p.Country,
		City:      p.City,
		Asn:       p.ASN,
		Org:       p.Org,
		Latitude:  p.Latitude,
		Longitude: p.Longitude,
		Purity:    purityToGen(p.Purity),
		UpdatedAt: p.UpdatedAt,
	}
	if p.GeoSource != "" {
		v := p.GeoSource
		out.GeoSource = &v
	}
	if p.NetworkType != "" {
		nt := gen.NetworkType(p.NetworkType)
		if nt.Valid() {
			out.NetworkType = &nt
		}
	}
	if p.NetworkType != "" || p.Hosting || p.Proxy {
		hosting := p.Hosting
		proxy := p.Proxy
		out.Hosting = &hosting
		out.Proxy = &proxy
	}
	return out
}

func nodeBaseToGen(n domain.NodeBase) gen.NodeBase {
	sources := make([]gen.SourceRef, 0, len(n.Sources))
	for _, s := range n.Sources {
		sources = append(sources, gen.SourceRef{SourceId: s.SourceID, Present: s.Present})
	}
	tags := append([]string(nil), n.Tags...)
	if tags == nil {
		tags = []string{}
	}
	dnsServers := append([]string(nil), n.DNSServers...)
	if dnsServers == nil {
		dnsServers = []string{}
	}
	return gen.NodeBase{
		Key:           string(n.Key),
		Name:          n.Name,
		Protocol:      n.Protocol,
		Server:        n.Server,
		Port:          n.Port,
		Transport:     gen.Transport{Type: n.Transport.Type, Path: n.Transport.Path, Host: n.Transport.Host, ServiceName: n.Transport.ServiceName},
		Security:      gen.Security{Type: n.Security.Type, Sni: n.Security.SNI},
		Sources:       sources,
		Country:       n.Country,
		CountrySource: n.CountrySource,
		Disabled:      n.Disabled,
		Tags:          tags,
		Note:          n.Note,
		DnsServers:    &dnsServers,
		FirstSeenAt:   n.FirstSeenAt,
		LastSeenAt:    n.LastSeenAt,
		Revision:      n.Revision,
	}
}

func nodeToGen(n domain.Node) gen.Node {
	base := nodeBaseToGen(n.NodeBase)
	out := gen.Node{
		Country:       base.Country,
		CountrySource: base.CountrySource,
		Disabled:      base.Disabled,
		FirstSeenAt:   base.FirstSeenAt,
		Health:        healthToGen(n.Health),
		Key:           base.Key,
		LastSeenAt:    base.LastSeenAt,
		Name:          base.Name,
		Note:          base.Note,
		DnsServers:    base.DnsServers,
		Port:          base.Port,
		Profile:       profileToGenPtr(n.Profile),
		Protocol:      base.Protocol,
		Revision:      base.Revision,
		Security:      base.Security,
		Server:        base.Server,
		Sources:       base.Sources,
		Tags:          base.Tags,
		Transport:     base.Transport,
	}
	if n.QualityTier != nil {
		v := int(*n.QualityTier)
		out.QualityTier = &v
	}
	if n.QualityScore != nil {
		v := *n.QualityScore
		out.QualityScore = &v
	}
	if n.QualityReason != "" {
		v := n.QualityReason
		out.QualityReason = &v
	}
	out.QualityUpdatedAt = n.QualityUpdatedAt
	out.NextProbeAt = n.NextProbeAt
	return out
}

func profileToGenPtr(p *domain.NodeProfile) *gen.NodeProfile {
	if p == nil {
		return nil
	}
	return profileToGen(*p)
}

func filterToGen(f domain.Filter) gen.Filter {
	countries := append([]string(nil), f.Countries...)
	if countries == nil {
		countries = []string{}
	}
	protocols := append([]string(nil), f.Protocols...)
	if protocols == nil {
		protocols = []string{}
	}
	sourceIDs := append([]int64(nil), f.SourceIDs...)
	if sourceIDs == nil {
		sourceIDs = []int64{}
	}
	tags := append([]string(nil), f.Tags...)
	if tags == nil {
		tags = []string{}
	}
	return gen.Filter{
		Countries: countries,
		Protocols: protocols,
		SourceIds: sourceIDs,
		Tags:      tags,
	}
}

func listenerToGen(l domain.ListenerStatus) gen.ListenerStatus {
	state := gen.ListenerState(l.State)
	if !state.Valid() {
		state = gen.ListenerStateStopped
	}
	out := gen.ListenerStatus{State: state, Error: l.Error, Since: l.Since}
	if l.Code != "" {
		code := gen.ListenerStatusCode(l.Code)
		out.Code = &code
	}
	if l.Addr != "" {
		addr := l.Addr
		out.Addr = &addr
	}
	return out
}

// entryFilterToGen renders the entry filter, including the entry-only latency
// gate that the shared chain filter does not carry.
func entryFilterToGen(f domain.Filter) gen.EntryFilter {
	base := filterToGen(f)
	out := gen.EntryFilter{
		Countries: base.Countries,
		Protocols: base.Protocols,
		SourceIds: base.SourceIds,
		Tags:      base.Tags,
	}
	exclude := append([]string{}, f.ExcludeCountries...)
	out.ExcludeCountries = &exclude
	families := make([]gen.EntryFilterIpFamilies, 0, len(f.IPFamilies))
	for _, family := range f.IPFamilies {
		families = append(families, gen.EntryFilterIpFamilies(family))
	}
	out.IpFamilies = &families
	if f.MaxLatencyMS != nil {
		latency := *f.MaxLatencyMS
		out.MaxLatencyMs = &latency
	}
	tiers := make([]gen.EntryFilterQualityTiers, 0, len(f.QualityTiers))
	for _, tier := range f.QualityTiers {
		tiers = append(tiers, gen.EntryFilterQualityTiers(tier))
	}
	out.QualityTiers = &tiers
	services := make([]gen.EntryFilterRequiredServices, 0, len(f.RequiredServices))
	for _, service := range f.RequiredServices {
		services = append(services, gen.EntryFilterRequiredServices(service))
	}
	out.RequiredServices = &services
	return out
}

func entryFilterFromGen(f *gen.EntryFilter) *domain.Filter {
	if f == nil {
		return nil
	}
	out := domain.Filter{
		Countries: append([]string(nil), f.Countries...),
		Protocols: append([]string(nil), f.Protocols...),
		SourceIDs: append([]int64(nil), f.SourceIds...),
		Tags:      append([]string(nil), f.Tags...),
	}
	if f.ExcludeCountries != nil {
		out.ExcludeCountries = append([]string(nil), (*f.ExcludeCountries)...)
	}
	if f.IpFamilies != nil {
		for _, family := range *f.IpFamilies {
			out.IPFamilies = append(out.IPFamilies, string(family))
		}
	}
	if f.MaxLatencyMs != nil {
		latency := *f.MaxLatencyMs
		out.MaxLatencyMS = &latency
	}
	if f.QualityTiers != nil {
		for _, tier := range *f.QualityTiers {
			out.QualityTiers = append(out.QualityTiers, domain.NodeTier(tier))
		}
	}
	if f.RequiredServices != nil {
		for _, service := range *f.RequiredServices {
			out.RequiredServices = append(out.RequiredServices, string(service))
		}
	}
	return &out
}

// entryFailoverToGen renders an entry's optional failover policy. A nil policy
// stays nil (failover disabled). country_order is only emitted when set and
// keeps its declared preference order.
func entryFailoverToGen(f *domain.EntryFailover) *gen.EntryFailover {
	if f == nil {
		return nil
	}
	out := &gen.EntryFailover{
		RankBy:        gen.FailoverRank(f.RankBy.Effective()),
		MinimizeReuse: f.MinimizeReuse,
	}
	if len(f.CountryOrder) > 0 {
		order := append([]string(nil), f.CountryOrder...)
		out.CountryOrder = &order
	}
	return out
}

func entryFailoverFromGen(f *gen.EntryFailover) *domain.EntryFailover {
	if f == nil {
		return nil
	}
	out := &domain.EntryFailover{
		RankBy:        domain.FailoverRank(f.RankBy),
		MinimizeReuse: f.MinimizeReuse,
	}
	if f.CountryOrder != nil {
		out.CountryOrder = append([]string(nil), (*f.CountryOrder)...)
	}
	return out
}

func entryToGen(e domain.Entry) gen.Entry {
	mode := gen.EntryMode(e.Mode)
	strategy := gen.Strategy(e.Strategy)
	return gen.Entry{
		Id:         e.ID,
		Name:       e.Name,
		ListenHost: e.ListenHost,
		Port:       e.Port,
		Enabled:    e.Enabled,
		Mode:       mode,
		Strategy:   strategy,
		Filter:     entryFilterToGen(e.Filter),
		Failover:   entryFailoverToGen(e.Failover),
		SystemSlot: e.SystemSlot,
		CategoryId: e.CategoryID,
		ChainId:    e.ChainID,
		Listener:   listenerToGen(e.Listener),
		Revision:   e.Revision,
		CreatedAt:  e.CreatedAt,
		UpdatedAt:  e.UpdatedAt,
	}
}

// entryCandidateServiceToGen renders one AI-entry evidence row for a candidate
// node. Stale is optional (only sent when true); the status and stale reason
// always land on a contract enum value.
func entryCandidateServiceToGen(s app.EntryCandidateService) gen.EntryCandidateService {
	status := gen.EntryCandidateServiceStatus(s.Status)
	if !status.Valid() {
		status = gen.EntryCandidateServiceStatusUnknown
	}
	reason := gen.EntryCandidateServiceStaleReason(s.StaleReason)
	if !reason.Valid() {
		reason = gen.EntryCandidateServiceStaleReasonEmpty
	}
	out := gen.EntryCandidateService{
		Service:     s.Service,
		Status:      status,
		CheckedAt:   s.CheckedAt,
		Fresh:       s.Fresh,
		StaleReason: reason,
	}
	if s.Stale {
		stale := true
		out.Stale = &stale
	}
	return out
}

func entryCandidatesToGen(c app.EntryCandidates) gen.EntryCandidates {
	items := make([]gen.EntryCandidate, 0, len(c.Items))
	for _, row := range c.Items {
		state := gen.HealthState(row.HealthState)
		if !state.Valid() {
			state = gen.HealthStateUnknown
		}
		item := gen.EntryCandidate{
			NodeKey:     string(row.NodeKey),
			Name:        row.Name,
			Protocol:    row.Protocol,
			Country:     row.Country,
			IpFamily:    row.IPFamily,
			LatencyMs:   row.LatencyMS,
			PathType:    entryPathTypeToGen(row.PathType),
			HealthState: state,
			CheckedAt:   row.CheckedAt,
		}
		if row.QualityTier != nil && row.QualityTier.Valid() {
			tier := int(*row.QualityTier)
			item.QualityTier = &tier
		}
		if row.ExitIP != "" {
			exitIP := row.ExitIP
			item.ExitIp = &exitIP
		}
		if row.ExitCountry != "" {
			exitCountry := row.ExitCountry
			item.ExitCountry = &exitCountry
		}
		if row.Occupancy > 0 {
			occupancy := row.Occupancy
			item.Occupancy = &occupancy
		}
		if len(row.Services) > 0 {
			services := make([]gen.EntryCandidateService, 0, len(row.Services))
			for _, svc := range row.Services {
				services = append(services, entryCandidateServiceToGen(svc))
			}
			item.Services = &services
		}
		if row.SourceMissing {
			missing := true
			item.SourceMissing = &missing
		}
		items = append(items, item)
	}
	missing := make([]string, 0, len(c.MissingOutbound))
	for _, key := range c.MissingOutbound {
		missing = append(missing, string(key))
	}
	mode := gen.EntryMode(c.Mode)
	if !mode.Valid() {
		mode = gen.EntryModeRandom
	}
	// The four provenance fields are required by the contract: fall back to the
	// conservative reading (view from the store, no quality data) when the app
	// left one empty, so an unknown value can never claim the runtime's state.
	viewSource := gen.EntryCandidatesViewSource(c.ViewSource)
	if !viewSource.Valid() {
		viewSource = gen.EntryCandidatesViewSourceStore
	}
	qualityState := gen.EntryCandidatesQualityState(c.QualityState)
	if !qualityState.Valid() {
		qualityState = gen.EntryCandidatesQualityStateNotApplicable
	}
	qualitySource := gen.EntryCandidatesQualitySource(c.QualitySource)
	if !qualitySource.Valid() {
		qualitySource = gen.EntryCandidatesQualitySourceNone
	}
	return gen.EntryCandidates{
		EntryId:          c.EntryID,
		Mode:             mode,
		Items:            items,
		MissingOutbound:  missing,
		EngineChecked:    c.EngineChecked,
		ViewSource:       viewSource,
		QualityState:     qualityState,
		QualitySource:    qualitySource,
		QualityUpdatedAt: c.QualityUpdatedAt,
		GeneratedAt:      c.GeneratedAt,
		CandidateCount:   c.CandidateCount,
		KnownExitCount:   c.KnownExitCount,
		UnknownExitCount: c.UnknownExitCount,
		EligibleCount:    c.EligibleCount,
		ToExploreCount:   c.ToExploreCount,
		OverLimitCount:   c.OverLimitCount,
		FailoverPreview:  entryFailoverPreviewToGen(c.FailoverPreview),
	}
}

// entryPathTypeToGen maps the app's path type to the contract enum, falling
// back to unknown so an absent value can never claim direct or transit.
func entryPathTypeToGen(v string) gen.EntryCandidatePathType {
	switch v {
	case app.PathTypeDirect:
		return gen.EntryCandidatePathTypeDirect
	case app.PathTypeTransit:
		return gen.EntryCandidatePathTypeTransit
	default:
		return gen.EntryCandidatePathTypeUnknown
	}
}

// entryFailoverPreviewToGen renders the account-impact preview of a specify
// entry. Accounts is always an array (empty, never null).
func entryFailoverPreviewToGen(p *app.EntryFailoverPreview) *gen.EntryFailoverPreview {
	if p == nil {
		return nil
	}
	rank := gen.FailoverRank(p.RankBy)
	if !rank.Valid() {
		rank = gen.FailoverRank(domain.FailoverRankLatency)
	}
	accounts := make([]gen.EntryFailoverPreviewAccount, 0, len(p.Accounts))
	for _, a := range p.Accounts {
		status := gen.EntryFailoverPreviewAccountStatus(a.Status)
		if !status.Valid() {
			// The preview has no "fixed" member; a disabled policy means no
			// account moves, which reads as keep.
			status = gen.EntryFailoverPreviewAccountStatusKeep
		}
		item := gen.EntryFailoverPreviewAccount{
			AccountId:      a.AccountID,
			Username:       a.Username,
			CurrentNodeKey: string(a.CurrentNodeKey),
			Status:         status,
			Reason:         string(a.Reason),
			Detail:         a.Detail,
		}
		if a.ReplacementNodeKey != "" {
			key := string(a.ReplacementNodeKey)
			item.ReplacementNodeKey = &key
		}
		accounts = append(accounts, item)
	}
	return &gen.EntryFailoverPreview{
		Enabled:             p.Enabled,
		RankBy:              rank,
		MinimizeReuse:       p.MinimizeReuse,
		TotalAccounts:       p.TotalAccounts,
		KeepAccounts:        p.KeepAccounts,
		DegradedAccounts:    p.DegradedAccounts,
		SwitchAccounts:      p.SwitchAccounts,
		WaitingAccounts:     p.WaitingAccounts,
		UnavailableAccounts: p.UnavailableAccounts,
		Accounts:            accounts,
	}
}

func accountToGen(a domain.Account) gen.Account {
	return gen.Account{
		Id:       a.ID,
		EntryId:  a.EntryID,
		Username: a.Username,
		Enabled:  a.Enabled,
		Target:   accountTargetToGen(a.Target),
		Failover: accountFailoverToGen(a.Failover),
		Revision: a.Revision,
	}
}

// accountFailoverSwitchToGen renders the last committed switch of an account.
func accountFailoverSwitchToGen(sw *domain.AccountFailoverSwitch) *gen.AccountFailoverSwitch {
	if sw == nil {
		return nil
	}
	out := &gen.AccountFailoverSwitch{
		OldNodeKey: string(sw.OldNodeKey),
		NewNodeKey: string(sw.NewNodeKey),
		Reason:     string(sw.Reason),
		CreatedAt:  sw.CreatedAt,
	}
	if sw.Basis != "" {
		basis := sw.Basis
		out.Basis = &basis
	}
	return out
}

// accountFailoverServiceToGen renders one per-service evidence row of an
// account's failover view.
func accountFailoverServiceToGen(s domain.AccountFailoverServiceStatus) gen.EntryCandidateService {
	status := gen.EntryCandidateServiceStatus(s.Status)
	if !status.Valid() {
		status = gen.EntryCandidateServiceStatusUnknown
	}
	reason := gen.EntryCandidateServiceStaleReason(s.StaleReason)
	if !reason.Valid() {
		reason = gen.EntryCandidateServiceStaleReasonEmpty
	}
	out := gen.EntryCandidateService{
		Service:     s.Service,
		Status:      status,
		CheckedAt:   s.CheckedAt,
		Fresh:       s.Fresh,
		StaleReason: reason,
	}
	if s.Stale {
		stale := true
		out.Stale = &stale
	}
	return out
}

// accountFailoverToGen renders the server-computed failover view of an account.
// A nil view stays nil (failover does not apply to this account). Optional
// fields are only emitted when set so an absent value never implies a
// measurement; the three nullable latency fields and last_switch are always
// present (JSON null when unknown).
func accountFailoverToGen(v *domain.AccountFailoverView) *gen.AccountFailover {
	if v == nil {
		return nil
	}
	rank := gen.FailoverRank(v.RankBy)
	if !rank.Valid() {
		rank = gen.FailoverRank(domain.FailoverRankLatency)
	}
	status := gen.AccountFailoverStatus(v.Status)
	if !status.Valid() {
		// An empty or unknown state must not claim keep or switch. With
		// failover disabled the binding is fixed; otherwise the honest reading
		// is that evidence is still missing.
		if v.Enabled {
			status = gen.AccountFailoverStatusWaitingData
		} else {
			status = gen.AccountFailoverStatusFixed
		}
	}
	out := &gen.AccountFailover{
		Enabled:            v.Enabled,
		Status:             status,
		RankBy:             rank,
		MinimizeReuse:      v.MinimizeReuse,
		AdmissionLatencyMs: v.AdmissionLatencyMS,
		TriggerLatencyMs:   v.TriggerLatencyMS,
		EffectiveLatencyMs: v.EffectiveLatencyMS,
		LastSwitch:         accountFailoverSwitchToGen(v.LastSwitch),
	}
	if v.Reason != "" {
		reason := string(v.Reason)
		out.Reason = &reason
	}
	if v.Detail != "" {
		detail := v.Detail
		out.Detail = &detail
	}
	if v.NeedsRetest {
		needs := true
		out.NeedsRetest = &needs
	}
	if len(v.MissingEvidence) > 0 {
		evidence := append([]string(nil), v.MissingEvidence...)
		out.MissingEvidence = &evidence
	}
	if v.ExitIP != "" {
		exitIP := v.ExitIP
		out.ExitIp = &exitIP
	}
	if v.ExitCountry != "" {
		exitCountry := v.ExitCountry
		out.ExitCountry = &exitCountry
	}
	if v.Occupancy > 0 {
		occupancy := v.Occupancy
		out.Occupancy = &occupancy
	}
	if v.SourceMissing {
		missing := true
		out.SourceMissing = &missing
	}
	if len(v.Services) > 0 {
		services := make([]gen.EntryCandidateService, 0, len(v.Services))
		for _, svc := range v.Services {
			services = append(services, accountFailoverServiceToGen(svc))
		}
		out.Services = &services
	}
	return out
}

func accountTargetToGen(t *domain.AccountTarget) *gen.AccountTarget {
	if t == nil {
		return nil
	}
	out := &gen.AccountTarget{Kind: gen.TargetKind(t.Kind), ChainId: t.ChainID}
	if t.NodeKey != "" {
		k := string(t.NodeKey)
		out.NodeKey = &k
	}
	return out
}

func chainToGen(c domain.Chain) gen.Chain {
	hops := make([]string, 0, len(c.Hops))
	for _, h := range c.Hops {
		hops = append(hops, string(h))
	}
	mode := gen.ChainMode(c.Mode)
	if mode == "" || !mode.Valid() {
		mode = gen.ChainModeFixed
	}
	filter := filterToGen(c.Filter)
	out := gen.Chain{
		Id:       c.ID,
		Name:     app.ChainDisplayName(c),
		Enabled:  c.Enabled,
		Hops:     hops,
		Revision: c.Revision,
		Health:   healthToGen(c.Health),
		Mode:     &mode,
		Filter:   &filter,
		Managed:  c.Managed,
	}
	if c.MinHops > 0 {
		v := c.MinHops
		out.MinHops = &v
	}
	if c.MaxHops > 0 {
		v := c.MaxHops
		out.MaxHops = &v
	}
	if c.CandidateLimit > 0 {
		v := c.CandidateLimit
		out.CandidateLimit = &v
	}
	if c.ProbeURL != "" {
		v := c.ProbeURL
		out.ProbeUrl = &v
	}
	if c.LandingNodeKey != "" {
		v := string(c.LandingNodeKey)
		out.LandingNodeKey = &v
	}
	out.CandidatesUpdatedAt = c.CandidatesUpdatedAt
	return out
}

func chainCandidateHealthToGen(h domain.ChainCandidateHealth) gen.ChainCandidateHealth {
	state := gen.HealthState(h.State)
	if state == "" || !state.Valid() {
		state = gen.HealthStateUnknown
	}
	var recentSamples *[]gen.ChainCandidateSample
	if len(h.RecentSamples) > 0 {
		samples := make([]gen.ChainCandidateSample, 0, len(h.RecentSamples))
		for _, s := range h.RecentSamples {
			samples = append(samples, gen.ChainCandidateSample{
				At:        s.At,
				LatencyMs: s.LatencyMS,
				Ok:        s.OK,
			})
		}
		recentSamples = &samples
	}
	return gen.ChainCandidateHealth{
		State:               state,
		LatencyMs:           h.LatencyMS,
		EwmaMs:              float32(h.EWMAms),
		P95Ms:               float32(h.P95ms),
		JitterMs:            float32(h.JitterMS),
		SuccessCount:        h.SuccessCount,
		FailureCount:        h.FailureCount,
		ConsecutiveFailures: h.ConsecutiveFailures,
		SampleCount:         h.SampleCount,
		LastError:           h.LastError,
		CheckedAt:           h.CheckedAt,
		Stale:               h.Stale,
		Source:              h.Source,
		CooldownUntil:       h.CooldownUntil,
		UpdatedAt:           h.UpdatedAt,
		RecentSamples:       recentSamples,
	}
}

func chainCandidateToGen(c domain.ChainCandidate) gen.ChainCandidate {
	hops := make([]string, 0, len(c.Hops))
	for _, h := range c.Hops {
		hops = append(hops, string(h))
	}
	return gen.ChainCandidate{
		Id:      c.ID,
		ChainId: c.ChainID,
		Slot:    c.Slot,
		Hops:    hops,
		PathKey: c.PathKey,
		Active:  c.Active,
		Health:  chainCandidateHealthToGen(c.Health),
	}
}

// nodeKeySlice converts a node-key slice to its API representation without
// ever emitting null (the contract requires arrays).
func nodeKeySlice(keys []domain.NodeKey) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, string(k))
	}
	return out
}

func nodeAccessPathToGen(p app.NodeAccessPath) gen.NodeAccessPath {
	out := gen.NodeAccessPath{
		PathKey: p.PathKey,
		Hops:    nodeKeySlice(p.Hops),
		Prefix:  nodeKeySlice(p.Prefix),
		Direct:  p.Direct,
	}
	selected := p.Selected
	out.Selected = &selected
	out.LatencyMs = p.LatencyMS
	if p.EWMAms != nil {
		v := float32(*p.EWMAms)
		out.EwmaMs = &v
	}
	if p.P95ms != nil {
		v := float32(*p.P95ms)
		out.P95Ms = &v
	}
	state := p.State
	out.State = &state
	sampleCount := p.SampleCount
	out.SampleCount = &sampleCount
	successCount := p.SuccessCount
	out.SuccessCount = &successCount
	failureCount := p.FailureCount
	out.FailureCount = &failureCount
	stale := p.Stale
	out.Stale = &stale
	out.CheckedAt = p.CheckedAt
	source := p.Source
	out.Source = &source
	return out
}

func nodeAccessToGen(v app.NodeAccessView) gen.NodeAccessView {
	out := gen.NodeAccessView{
		NodeKey:             string(v.NodeKey),
		State:               gen.NodeAccessViewState(v.State),
		ReasonCode:          gen.NodeAccessViewReasonCode(v.ReasonCode),
		Demand:              v.Demand,
		ChainId:             v.ChainID,
		CandidatesUpdatedAt: v.CandidatesUpdatedAt,
		GainMs:              float32Ptr(v.GainMS),
		GainPercent:         float32Ptr(v.GainPercent),
		MeasuredAt:          v.MeasuredAt,
		Stale:               v.Stale,
		LastAttemptAt:       v.LastAttemptAt,
		QueuedCount:         v.QueuedCount,
		UntestedCount:       v.UntestedCount,
		TransitBestMs:       v.TransitBestMS,
		TransitMeasured:     v.TransitMeasured,
		Candidates:          make([]gen.NodeAccessCandidate, 0, len(v.Candidates)),
	}
	if !out.State.Valid() {
		out.State = gen.NodeAccessViewStateUnmeasured
	}
	if !out.ReasonCode.Valid() {
		out.ReasonCode = gen.NodeAccessViewReasonCodeNoCandidates
	}
	if v.Detail != "" {
		detail := v.Detail
		out.Detail = &detail
	}
	if v.WaitingDetail != "" {
		detail := v.WaitingDetail
		out.WaitingDetail = &detail
	}
	if reason := gen.NodeAccessViewWaitingReason(v.WaitingReason); reason.Valid() {
		out.WaitingReason = &reason
	}
	managed := v.Managed
	out.Managed = &managed
	enabled := v.ChainEnabled
	out.ChainEnabled = &enabled
	if v.Current != nil {
		p := nodeAccessPathToGen(*v.Current)
		out.Current = &p
	}
	if v.Direct != nil {
		p := nodeAccessPathToGen(*v.Direct)
		out.Direct = &p
	}
	for _, c := range v.Candidates {
		out.Candidates = append(out.Candidates, gen.NodeAccessCandidate{
			PathKey:  c.PathKey,
			Hops:     nodeKeySlice(c.Hops),
			Prefix:   nodeKeySlice(c.Prefix),
			Slot:     c.Slot,
			Active:   c.Active,
			Selected: c.Selected,
			Health:   chainCandidateHealthToGen(c.Health),
		})
	}
	return out
}

// nodeAccessSummaryToGen maps the /node-status effective-path summary.
func nodeAccessSummaryToGen(s *app.NodeAccessSummary) *gen.NodeAccessSummary {
	if s == nil {
		return nil
	}
	pathType := gen.NodeAccessSummaryPathTypeUnknown
	switch s.PathType {
	case app.PathTypeDirect:
		pathType = gen.NodeAccessSummaryPathTypeDirect
	case app.PathTypeTransit:
		pathType = gen.NodeAccessSummaryPathTypeTransit
	}
	return &gen.NodeAccessSummary{
		PathType:           pathType,
		EffectiveLatencyMs: s.EffectiveLatencyMS,
		LatencyFresh:       s.LatencyFresh,
		Usable:             s.Usable,
		Managed:            s.Managed,
		CheckedAt:          s.CheckedAt,
	}
}

func float32Ptr(v *float64) *float32 {
	if v == nil {
		return nil
	}
	f := float32(*v)
	return &f
}

func zoneToGen(z domain.Zone) gen.Zone {
	return gen.Zone{Country: z.Country, Zone: z.Zone, UpdatedAt: z.UpdatedAt}
}

func sourceToGen(s domain.Source) gen.Source {
	kind := gen.SourceKind(s.Kind)
	headerNames := append([]string(nil), s.Options.HeaderNames...)
	if headerNames == nil {
		headerNames = []string{}
	}
	userAgent := s.Options.UserAgent
	timeoutMS := s.Options.TimeoutMS
	maxBytes := s.Options.MaxBytes
	ratio := float32(s.Options.SuspectMinRatio)
	dnsServers := append([]string(nil), s.Options.DNSServers...)
	if dnsServers == nil {
		dnsServers = []string{}
	}
	return gen.Source{
		Id:       s.ID,
		Name:     s.Name,
		Url:      s.URL,
		Kind:     kind,
		Enabled:  s.Enabled,
		Schedule: gen.SourceSchedule{IntervalSeconds: s.Schedule.IntervalSeconds},
		Priority: s.Priority,
		Options: gen.SourceOptions{
			UserAgent:       userAgent,
			TimeoutMs:       timeoutMS,
			MaxBytes:        maxBytes,
			HeaderNames:     headerNames,
			SuspectMinRatio: ratio,
			DnsServers:      &dnsServers,
		},
		State: gen.SourceState{
			Etag:          s.State.ETag,
			LastModified:  s.State.LastModified,
			LastRunId:     s.State.LastRunID,
			LastSha256:    s.State.LastSHA256,
			LastOkAt:      s.State.LastOKAt,
			NodeCount:     s.State.NodeCount,
			NextAttemptAt: s.State.NextAttemptAt,
		},
		Revision: s.Revision,
	}
}

func nodeRefToGen(n domain.NodeRef) gen.NodeRef {
	return gen.NodeRef{Key: string(n.Key), Name: n.Name, Protocol: n.Protocol, Server: n.Server, Port: n.Port}
}

func nodeDiffToGen(d domain.NodeDiff) gen.NodeDiff {
	add := make([]gen.NodeRef, 0, len(d.Added))
	for _, n := range d.Added {
		add = append(add, nodeRefToGen(n))
	}
	rem := make([]gen.NodeRef, 0, len(d.Removed))
	for _, n := range d.Removed {
		rem = append(rem, nodeRefToGen(n))
	}
	unch := make([]gen.NodeRef, 0, len(d.Unchanged))
	for _, n := range d.Unchanged {
		unch = append(unch, nodeRefToGen(n))
	}
	changed := make([]gen.NodeChange, 0, len(d.Changed))
	for _, c := range d.Changed {
		changed = append(changed, gen.NodeChange{Before: nodeRefToGen(c.Before), After: nodeRefToGen(c.After)})
	}
	return gen.NodeDiff{Added: add, Removed: rem, Changed: changed, Unchanged: unch}
}

func sourceRunToGen(r domain.SourceRun) gen.SourceRun {
	skipped := make([]gen.SkippedNode, 0, len(r.Skipped))
	for _, s := range r.Skipped {
		skipped = append(skipped, gen.SkippedNode{Index: s.Index, Name: s.Name, Reason: s.Reason})
	}
	return gen.SourceRun{
		Id:            r.ID,
		SourceId:      r.SourceID,
		State:         gen.SourceRunState(r.State),
		Trigger:       r.Trigger,
		StartedAt:     r.StartedAt,
		FinishedAt:    r.FinishedAt,
		FetchedBytes:  r.FetchedBytes,
		Sha256:        r.SHA256,
		NodeCount:     r.NodeCount,
		PrevNodeCount: r.PrevNodeCount,
		Diff:          nodeDiffToGen(r.Diff),
		Skipped:       skipped,
		Error:         r.Error,
		NotModified:   r.NotModified,
	}
}

func settingsToGen(s domain.Settings) gen.Settings {
	level := gen.SettingsLogLevel(s.LogLevel)
	if !level.Valid() {
		level = gen.SettingsLogLevelInfo
	}
	strategy := gen.SettingsDnsStrategy(s.DNSStrategy)
	if !strategy.Valid() {
		strategy = gen.SettingsDnsStrategyPreferIpv4
	}
	dnsServers := append([]string(nil), s.DNSServers...)
	if dnsServers == nil {
		dnsServers = []string{}
	}
	latencyURLs := probeURLsToGen(s.ProbeLatencyURLs, s.ProbeLatencyURL, domain.DefaultSettings().ProbeLatencyURL)
	ipURLs := probeURLsToGen(s.ProbeIPURLs, s.ProbeIPURL, domain.DefaultSettings().ProbeIPURL)
	autoChainProbeIntervalS := s.AutoChainProbeIntervalS
	return gen.Settings{
		Revision:                  s.Revision,
		ProbeLatencyUrl:           latencyURLs[0],
		ProbeLatencyUrls:          latencyURLs,
		ProbeIpUrl:                ipURLs[0],
		ProbeIpUrls:               ipURLs,
		ProbeTimeoutMs:            s.ProbeTimeoutMS,
		ProbeConcurrency:          s.ProbeConcurrency,
		ProbeIntervalS:            s.ProbeIntervalS,
		ProbeDownAfter:            s.ProbeDownAfter,
		ProbeRoundSuspectRatio:    float32(s.ProbeRoundSuspectRatio),
		EngineDrainTimeoutS:       s.EngineDrainTimeoutS,
		DefaultSourceUserAgent:    s.DefaultSourceUserAgent,
		DefaultSourceTimeoutMs:    s.DefaultSourceTimeoutMS,
		DefaultSourceMaxBytes:     s.DefaultSourceMaxBytes,
		DefaultSourceSuspectRatio: float32(s.DefaultSourceSuspectRatio),
		DnsServers:                dnsServers,
		DnsStrategy:               strategy,
		DnsDisableCache:           s.DNSDisableCache,
		DnsTimeoutMs:              s.DNSTimeoutMS,
		ProbeGeoUrl:               s.ProbeGeoURL,
		ProbeGeoFallbackUrl:       s.ProbeGeoFallbackURL,
		ProbeGeoTtlS:              s.ProbeGeoTTLS,
		AutoChainToleranceMs:      s.AutoChainToleranceMS,
		AutoChainProbeIntervalS:   &autoChainProbeIntervalS,
		LogLevel:                  level,
	}
}

// probeURLsToGen renders one ordered probe target group for the API view. The
// list is authoritative and the single-value field mirrors its first item; the
// contract requires minItems 1, so an unconfigured group falls back to the
// documented default instead of serializing an empty list.
func probeURLsToGen(list []string, mirror, fallback string) []string {
	urls := domain.NormalizeProbeURLs(list, mirror)
	if len(urls) == 0 {
		urls = []string{fallback}
	}
	return urls
}

func eventToGen(e domain.Event) gen.Event {
	var data *map[string]any
	if len(e.Data) > 0 {
		d := e.Data
		data = &d
	}
	return gen.Event{Seq: e.Seq, Type: e.Type, At: e.At, Data: data}
}

func logEntryToGen(l domain.LogEntry) gen.LogEntry {
	level := gen.LogEntryLevel(l.Level)
	if !level.Valid() {
		level = gen.LogEntryLevelInfo
	}
	var attrs *map[string]any
	if len(l.Attrs) > 0 {
		a := l.Attrs
		attrs = &a
	}
	return gen.LogEntry{Seq: l.Seq, At: l.At, Level: level, Message: l.Message, Attrs: attrs}
}

// toMap converts any JSON-marshalable value into the object shape used by
// Operation.result. Non-object values are wrapped so the schema stays valid.
func toMap(v any) *map[string]any {
	if v == nil {
		return nil
	}
	if m, ok := v.(map[string]any); ok {
		return &m
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		var anyVal any
		if err2 := json.Unmarshal(raw, &anyVal); err2 == nil {
			return &map[string]any{"value": anyVal}
		}
		return nil
	}
	return &m
}

func operationToGen(op domain.Operation) gen.Operation {
	var opErr *gen.OperationError
	if op.Error != nil {
		opErr = &gen.OperationError{Code: op.Error.Code, Detail: op.Error.Detail}
	}
	state := gen.OperationState(op.State)
	if !state.Valid() {
		state = gen.OperationStateQueued
	}
	return gen.Operation{
		Id:         op.ID,
		Kind:       op.Kind,
		State:      state,
		Progress:   gen.OperationProgress{Done: op.Progress.Done, Total: op.Progress.Total},
		Result:     toMap(op.Result),
		Error:      opErr,
		CreatedAt:  op.CreatedAt,
		StartedAt:  op.StartedAt,
		FinishedAt: op.FinishedAt,
	}
}

// ---- request models -> app inputs ----

func filterFromGen(f *gen.Filter) *domain.Filter {
	if f == nil {
		return nil
	}
	out := domain.Filter{
		Countries: append([]string(nil), f.Countries...),
		Protocols: append([]string(nil), f.Protocols...),
		SourceIDs: append([]int64(nil), f.SourceIds...),
		Tags:      append([]string(nil), f.Tags...),
	}
	return &out
}

func entryInputFromCreate(in gen.EntryCreate) app.EntryInput {
	input := app.EntryInput{
		Name:       in.Name,
		ListenHost: "127.0.0.1",
		Port:       in.Port,
		Enabled:    true,
		Mode:       domain.EntryMode(in.Mode),
		Filter:     domain.Filter{},
		CategoryID: in.CategoryId,
		ChainID:    in.ChainId,
	}
	if in.ListenHost != nil {
		input.ListenHost = *in.ListenHost
	}
	if in.Enabled != nil {
		input.Enabled = *in.Enabled
	}
	if in.Strategy != nil {
		input.Strategy = domain.Strategy(*in.Strategy)
	}
	if f := entryFilterFromGen(in.Filter); f != nil {
		input.Filter = *f
	}
	input.Failover = entryFailoverFromGen(in.Failover)
	return input
}

// entryPatchFromGen converts a PATCH body. keys are the raw top-level JSON
// keys of the body: category_id and failover are applied only when the caller
// actually sent them, because an explicit null means "uncategorize"/"disable
// failover" while an omitted field means "leave unchanged".
func entryPatchFromGen(in gen.EntryPatch, keys map[string]json.RawMessage) app.EntryPatch {
	patch := app.EntryPatch{
		Name:       in.Name,
		ListenHost: in.ListenHost,
		Port:       in.Port,
		Enabled:    in.Enabled,
		CategoryID: in.CategoryId,
		ChainID:    in.ChainId,
	}
	if _, ok := keys["category_id"]; ok {
		patch.CategorySet = true
	}
	if _, ok := keys["failover"]; ok {
		patch.FailoverSet = true
		patch.Failover = entryFailoverFromGen(in.Failover)
	}
	if in.Mode != nil {
		m := domain.EntryMode(*in.Mode)
		patch.Mode = &m
	}
	if in.Strategy != nil {
		s := domain.Strategy(*in.Strategy)
		patch.Strategy = &s
	}
	patch.Filter = entryFilterFromGen(in.Filter)
	return patch
}

func categoryToGen(c domain.EntryCategory) gen.EntryCategory {
	return gen.EntryCategory{
		Id:        c.ID,
		Name:      c.Name,
		System:    c.System,
		SortOrder: c.SortOrder,
		Revision:  c.Revision,
		CreatedAt: c.CreatedAt,
		UpdatedAt: c.UpdatedAt,
	}
}

func categoryInputFromCreate(in gen.EntryCategoryCreate) app.CategoryInput {
	return app.CategoryInput{Name: in.Name}
}

func categoryPatchFromGen(in gen.EntryCategoryPatch) app.CategoryPatch {
	return app.CategoryPatch{Name: in.Name}
}

func accountTargetFromGen(t *gen.AccountTarget) *domain.AccountTarget {
	if t == nil {
		return nil
	}
	out := &domain.AccountTarget{Kind: domain.TargetKind(t.Kind), ChainID: t.ChainId}
	if t.NodeKey != nil {
		out.NodeKey = domain.NodeKey(*t.NodeKey)
	}
	return out
}

func accountInputFromCreate(in gen.AccountCreate) app.AccountInput {
	input := app.AccountInput{Username: in.Username, Enabled: true, Target: accountTargetFromGen(in.Target)}
	if in.Enabled != nil {
		input.Enabled = *in.Enabled
	}
	if in.AutoAssign != nil {
		input.AutoAssign = *in.AutoAssign
	}
	return input
}

func accountPatchFromGen(in gen.AccountPatch) app.AccountPatch {
	patch := app.AccountPatch{
		Username: in.Username,
		Enabled:  in.Enabled,
		Target:   accountTargetFromGen(in.Target),
	}
	if in.ClearTarget != nil {
		patch.ClearTarget = *in.ClearTarget
	}
	if in.AutoAssign != nil {
		patch.AutoAssign = *in.AutoAssign
	}
	return patch
}

func chainInputFromCreate(in gen.ChainCreate) app.ChainInput {
	hops := []domain.NodeKey{}
	if in.Hops != nil {
		hops = hopsFromStrings(*in.Hops)
	}
	input := app.ChainInput{Name: in.Name, Enabled: true, Hops: hops}
	if in.Enabled != nil {
		input.Enabled = *in.Enabled
	}
	if in.Mode != nil {
		input.Mode = domain.ChainMode(*in.Mode)
	}
	if f := filterFromGen(in.Filter); f != nil {
		input.Filter = *f
	}
	if in.MinHops != nil {
		input.MinHops = *in.MinHops
	}
	if in.MaxHops != nil {
		input.MaxHops = *in.MaxHops
	}
	if in.CandidateLimit != nil {
		input.CandidateLimit = *in.CandidateLimit
	}
	if in.ProbeUrl != nil {
		input.ProbeURL = *in.ProbeUrl
	}
	if in.LandingNodeKey != nil {
		input.LandingNodeKey = domain.NodeKey(*in.LandingNodeKey)
	}
	return input
}

func chainPatchFromGen(in gen.ChainPatch) app.ChainPatch {
	patch := app.ChainPatch{Name: in.Name, Enabled: in.Enabled}
	if in.Hops != nil {
		hops := hopsFromStrings(*in.Hops)
		patch.Hops = &hops
	}
	if in.Mode != nil {
		m := domain.ChainMode(*in.Mode)
		patch.Mode = &m
	}
	if f := filterFromGen(in.Filter); f != nil {
		patch.Filter = f
	}
	if in.MinHops != nil {
		v := *in.MinHops
		patch.MinHops = &v
	}
	if in.MaxHops != nil {
		v := *in.MaxHops
		patch.MaxHops = &v
	}
	if in.CandidateLimit != nil {
		v := *in.CandidateLimit
		patch.CandidateLimit = &v
	}
	if in.ProbeUrl != nil {
		v := *in.ProbeUrl
		patch.ProbeURL = &v
	}
	return patch
}

func hopsFromStrings(in []string) []domain.NodeKey {
	out := make([]domain.NodeKey, len(in))
	for i, h := range in {
		out[i] = domain.NodeKey(h)
	}
	return out
}

func nodePatchFromGen(in gen.NodePatch) app.NodePatch {
	return app.NodePatch{Disabled: in.Disabled, Tags: in.Tags, Note: in.Note, Country: in.Country, DNSServers: in.DnsServers}
}

func sourceOptionsFromInput(in *gen.SourceOptionsInput) domain.SourceOptions {
	opts := domain.SourceOptions{}
	if in == nil {
		return opts
	}
	if in.UserAgent != nil {
		opts.UserAgent = *in.UserAgent
	}
	if in.TimeoutMs != nil {
		opts.TimeoutMS = *in.TimeoutMs
	}
	if in.MaxBytes != nil {
		opts.MaxBytes = *in.MaxBytes
	}
	if in.HeaderNames != nil {
		opts.HeaderNames = append([]string{}, (*in.HeaderNames)...)
	}
	if in.SuspectMinRatio != nil {
		opts.SuspectMinRatio = float64(*in.SuspectMinRatio)
	}
	if in.DnsServers != nil {
		opts.DNSServers = append([]string{}, (*in.DnsServers)...)
	}
	return opts
}

func sourceInputFromCreate(in gen.SourceCreate) app.SourceInput {
	input := app.SourceInput{
		Name:     in.Name,
		URL:      in.Url,
		Enabled:  true,
		Priority: 0,
		Options:  sourceOptionsFromInput(in.Options),
	}
	if in.Enabled != nil {
		input.Enabled = *in.Enabled
	}
	if in.Kind != nil {
		input.Kind = domain.SourceKind(*in.Kind)
	}
	if in.Schedule != nil {
		input.Schedule = domain.SourceSchedule{IntervalSeconds: in.Schedule.IntervalSeconds}
	}
	if in.Priority != nil {
		input.Priority = *in.Priority
	}
	if in.Headers != nil {
		h := make(map[string]string, len(*in.Headers))
		for k, v := range *in.Headers {
			h[k] = v
		}
		input.Headers = h
	}
	return input
}

func sourcePatchFromGen(in gen.SourcePatch) app.SourcePatch {
	patch := app.SourcePatch{
		Name:     in.Name,
		URL:      in.Url,
		Enabled:  in.Enabled,
		Priority: in.Priority,
	}
	if in.Kind != nil {
		k := domain.SourceKind(*in.Kind)
		patch.Kind = &k
	}
	if in.Schedule != nil {
		s := domain.SourceSchedule{IntervalSeconds: in.Schedule.IntervalSeconds}
		patch.Schedule = &s
	}
	if in.Options != nil {
		opts := sourceOptionsFromInput(in.Options)
		patch.Options = &opts
	}
	if in.Headers != nil {
		h := make(map[string]string, len(*in.Headers))
		for k, v := range *in.Headers {
			h[k] = v
		}
		patch.Headers = &h
	}
	return patch
}

func settingsPatchToMap(in gen.SettingsPatch) map[string]any {
	m := make(map[string]any)
	if in.ProbeLatencyUrl != nil {
		m["probe_latency_url"] = *in.ProbeLatencyUrl
	}
	if in.ProbeIpUrl != nil {
		m["probe_ip_url"] = *in.ProbeIpUrl
	}
	if in.ProbeLatencyUrls != nil {
		m["probe_latency_urls"] = append([]string{}, (*in.ProbeLatencyUrls)...)
	}
	if in.ProbeIpUrls != nil {
		m["probe_ip_urls"] = append([]string{}, (*in.ProbeIpUrls)...)
	}
	if in.ProbeTimeoutMs != nil {
		m["probe_timeout_ms"] = *in.ProbeTimeoutMs
	}
	if in.ProbeConcurrency != nil {
		m["probe_concurrency"] = *in.ProbeConcurrency
	}
	if in.ProbeIntervalS != nil {
		m["probe_interval_s"] = *in.ProbeIntervalS
	}
	if in.ProbeDownAfter != nil {
		m["probe_down_after"] = *in.ProbeDownAfter
	}
	if in.ProbeRoundSuspectRatio != nil {
		m["probe_round_suspect_ratio"] = float64(*in.ProbeRoundSuspectRatio)
	}
	if in.EngineDrainTimeoutS != nil {
		m["engine_drain_timeout_s"] = *in.EngineDrainTimeoutS
	}
	if in.DefaultSourceUserAgent != nil {
		m["default_source_user_agent"] = *in.DefaultSourceUserAgent
	}
	if in.DefaultSourceTimeoutMs != nil {
		m["default_source_timeout_ms"] = *in.DefaultSourceTimeoutMs
	}
	if in.DefaultSourceMaxBytes != nil {
		m["default_source_max_bytes"] = *in.DefaultSourceMaxBytes
	}
	if in.DefaultSourceSuspectRatio != nil {
		m["default_source_suspect_ratio"] = float64(*in.DefaultSourceSuspectRatio)
	}
	if in.DnsServers != nil {
		m["dns_servers"] = append([]string{}, (*in.DnsServers)...)
	}
	if in.DnsStrategy != nil {
		m["dns_strategy"] = string(*in.DnsStrategy)
	}
	if in.DnsDisableCache != nil {
		m["dns_disable_cache"] = *in.DnsDisableCache
	}
	if in.DnsTimeoutMs != nil {
		m["dns_timeout_ms"] = *in.DnsTimeoutMs
	}
	if in.ProbeGeoUrl != nil {
		m["probe_geo_url"] = *in.ProbeGeoUrl
	}
	if in.ProbeGeoFallbackUrl != nil {
		m["probe_geo_fallback_url"] = *in.ProbeGeoFallbackUrl
	}
	if in.ProbeGeoTtlS != nil {
		m["probe_geo_ttl_s"] = *in.ProbeGeoTtlS
	}
	if in.AutoChainToleranceMs != nil {
		m["auto_chain_tolerance_ms"] = *in.AutoChainToleranceMs
	}
	if in.AutoChainProbeIntervalS != nil {
		m["auto_chain_probe_interval_s"] = *in.AutoChainProbeIntervalS
	}
	if in.LogLevel != nil {
		m["log_level"] = string(*in.LogLevel)
	}
	return m
}

// ---- HTTP helpers ----

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func derefInt(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

func derefInt64(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

// decodeJSON decodes a single JSON value from the request body. When optional
// is true an empty body is accepted and yields the zero value.
func decodeJSON[T any](w http.ResponseWriter, r *http.Request, optional bool) (T, error) {
	var out T
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&out); err != nil {
		if optional && errors.Is(err, io.EOF) {
			return out, nil
		}
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return out, app.ValidationErrorf("body", "request body is too large")
		}
		return out, app.InvalidError("invalid JSON request body: " + err.Error())
	}
	// Reject trailing data after the first JSON value.
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return out, app.InvalidError("invalid JSON request body: multiple values")
		}
		return out, app.InvalidError("invalid JSON request body: " + err.Error())
	}
	return out, nil
}

// decodeJSONWithKeys decodes the body into T like decodeJSON and also returns
// the raw top-level object keys, so a handler can tell an omitted field from an
// explicit null.
func decodeJSONWithKeys[T any](w http.ResponseWriter, r *http.Request) (T, map[string]json.RawMessage, error) {
	var zero T
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return zero, nil, app.ValidationErrorf("body", "request body is too large")
		}
		return zero, nil, app.InvalidError("read request body: " + err.Error())
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	out, err := decodeJSON[T](w, r, false)
	if err != nil {
		return zero, nil, err
	}
	keys := map[string]json.RawMessage{}
	if err := json.Unmarshal(raw, &keys); err != nil {
		return zero, nil, app.InvalidError("invalid JSON request body: " + err.Error())
	}
	return out, keys, nil
}

// parseIfMatch strips optional weak prefix and surrounding quotes from an
// If-Match header value and returns the opaque revision.
func parseIfMatch(raw string) string {
	v := strings.TrimSpace(raw)
	if v == "" {
		return ""
	}
	if strings.HasPrefix(v, "W/") || strings.HasPrefix(v, "w/") {
		v = strings.TrimSpace(v[2:])
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		v = v[1 : len(v)-1]
	}
	return strings.TrimSpace(v)
}

// parseIfMatchPtr normalizes an optional If-Match pointer.
func parseIfMatchPtr(p *string) string {
	if p == nil {
		return ""
	}
	return parseIfMatch(*p)
}

const cursorVersion = "v1"

func encodeCursor(id int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(cursorVersion + ":" + strconv.FormatInt(id, 10)))
}

func decodeCursor(cursor string) (int64, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, err
	}
	s := string(raw)
	prefix := cursorVersion + ":"
	if !strings.HasPrefix(s, prefix) {
		return 0, fmt.Errorf("unsupported cursor version")
	}
	id, err := strconv.ParseInt(strings.TrimPrefix(s, prefix), 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("invalid cursor id")
	}
	return id, nil
}

// paginateSlice applies limit/cursor pagination to an in-memory list sorted by
// ascending id. It returns a non-nil page slice and a nil next cursor on the
// last page.
func paginateSlice[T any](items []T, limit *int, cursor *string, idOf func(T) int64) ([]T, *string, error) {
	lim := 50
	if limit != nil {
		lim = *limit
	}
	if lim < 1 || lim > 200 {
		return nil, nil, app.ValidationErrorf("limit", "limit must be 1..200")
	}
	after := int64(0)
	if cursor != nil && *cursor != "" {
		v, err := decodeCursor(*cursor)
		if err != nil {
			return nil, nil, app.ValidationErrorf("cursor", "cursor is invalid")
		}
		after = v
	}
	sorted := append([]T(nil), items...)
	sort.SliceStable(sorted, func(i, j int) bool { return idOf(sorted[i]) < idOf(sorted[j]) })
	page := make([]T, 0, lim)
	var next *string
	for _, it := range sorted {
		id := idOf(it)
		if id <= after {
			continue
		}
		if len(page) == lim {
			c := encodeCursor(idOf(page[len(page)-1]))
			next = &c
			break
		}
		page = append(page, it)
	}
	return page, next, nil
}

// paginateSliceDesc is paginateSlice for newest-first lists (source runs).
func paginateSliceDesc[T any](items []T, limit *int, cursor *string, idOf func(T) int64) ([]T, *string, error) {
	lim := 50
	if limit != nil {
		lim = *limit
	}
	if lim < 1 || lim > 200 {
		return nil, nil, app.ValidationErrorf("limit", "limit must be 1..200")
	}
	before := int64(-1)
	hasCursor := false
	if cursor != nil && *cursor != "" {
		v, err := decodeCursor(*cursor)
		if err != nil {
			return nil, nil, app.ValidationErrorf("cursor", "cursor is invalid")
		}
		before = v
		hasCursor = true
	}
	sorted := append([]T(nil), items...)
	sort.SliceStable(sorted, func(i, j int) bool { return idOf(sorted[i]) > idOf(sorted[j]) })
	page := make([]T, 0, lim)
	var next *string
	for _, it := range sorted {
		id := idOf(it)
		if hasCursor && id >= before {
			continue
		}
		if len(page) == lim {
			c := encodeCursor(idOf(page[len(page)-1]))
			next = &c
			break
		}
		page = append(page, it)
	}
	return page, next, nil
}
