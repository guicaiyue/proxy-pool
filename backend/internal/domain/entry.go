package domain

import (
	"fmt"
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
	Protocols []string
	SourceIDs []int64
	Tags      []string
	// MaxLatencyMS gates candidates by their last measured latency. Nil means
	// no latency constraint. A set value also excludes nodes whose latency is
	// unknown: "below 500ms" cannot be answered without a measurement.
	MaxLatencyMS *int64
}

// MaxLatencyLimitMS is the largest accepted MaxLatencyMS value (10 minutes).
const MaxLatencyLimitMS int64 = 600000

// Normalize returns a canonical copy of the filter: countries and protocols
// are trimmed and lowercased, tags trimmed, duplicates removed, source ids
// sorted, and every slice non-nil.
func (f Filter) Normalize() Filter {
	out := Filter{
		Countries: normalizeStringSet(f.Countries, true),
		Protocols: normalizeStringSet(f.Protocols, true),
		SourceIDs: normalizeInt64Set(f.SourceIDs),
		Tags:      normalizeStringSet(f.Tags, false),
	}
	if f.MaxLatencyMS != nil {
		v := *f.MaxLatencyMS
		out.MaxLatencyMS = &v
	}
	return out
}

// LatencyBounded reports whether the filter carries a latency constraint.
func (f Filter) LatencyBounded() bool { return f.MaxLatencyMS != nil }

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
	ID         int64          `json:"id"`
	Name       string         `json:"name"`
	ListenHost string         `json:"listen_host"`
	Port       int            `json:"port"`
	Enabled    bool           `json:"enabled"`
	Mode       EntryMode      `json:"mode"`
	Strategy   Strategy       `json:"strategy"`
	Filter     Filter         `json:"filter"`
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
	if e.Filter.MaxLatencyMS != nil {
		if *e.Filter.MaxLatencyMS < 1 || *e.Filter.MaxLatencyMS > MaxLatencyLimitMS {
			return fmt.Errorf("%w: max_latency_ms must be 1..%d", ErrInvalid, MaxLatencyLimitMS)
		}
	}
	if e.CategoryID != nil && *e.CategoryID <= 0 {
		return fmt.Errorf("%w: category_id must be positive", ErrInvalid)
	}
	return nil
}

// NodeRoute is the routing-relevant description of a node. Health is kept out
// of this record so health updates never invalidate the policy snapshot.
type NodeRoute struct {
	Key       NodeKey
	Protocol  string
	Country   string
	SourceIDs []int64
	Tags      []string
	Disabled  bool
}

// Matches reports whether a route satisfies the filter and is usable.
func (f Filter) Matches(r NodeRoute, h Health) bool {
	if r.Disabled {
		return false
	}
	if !h.State.Usable() {
		return false
	}
	if f.MaxLatencyMS != nil {
		if h.LatencyMS == nil || *h.LatencyMS > *f.MaxLatencyMS {
			return false
		}
	}
	if len(f.Countries) > 0 {
		country := strings.ToLower(strings.TrimSpace(r.Country))
		found := false
		for _, c := range f.Countries {
			if strings.ToLower(strings.TrimSpace(c)) == country && country != "" {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if len(f.Protocols) > 0 {
		proto := strings.ToLower(strings.TrimSpace(r.Protocol))
		found := false
		for _, p := range f.Protocols {
			if strings.ToLower(strings.TrimSpace(p)) == proto {
				found = true
				break
			}
		}
		if !found {
			return false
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
			return false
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
			return false
		}
	}
	return true
}

// SelectCandidates returns the usable node keys matching the filter, sorted by
// node_key. Routing functions expect this order.
func SelectCandidates(routes []NodeRoute, health HealthIndex, f Filter) []NodeKey {
	out := make([]NodeKey, 0, len(routes))
	for _, r := range routes {
		h := Health{}
		if health != nil {
			if v, ok := health[r.Key]; ok {
				h = v
			}
		}
		if f.Matches(r, h) {
			out = append(out, r.Key)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
