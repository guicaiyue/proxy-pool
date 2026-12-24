package app

import (
	"context"
	"fmt"
	"net"
	"strconv"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// System entry port window: the seeded low-latency port is allocated from here
// so a fresh installation gets a usable port without the operator picking a
// number. Hosts may have other listeners in the window, so allocation also
// verifies the port is actually bindable.
const (
	SystemEntryPortStart = 20000
	SystemEntryPortEnd   = 20999
)

// SystemEntryListenHost is where the seeded system entry listens. It stays on
// loopback because the entry has no accounts: an auto-created open proxy must
// not appear on a network interface without an explicit operator decision.
const SystemEntryListenHost = "127.0.0.1"

// EnsureSystemEntries guarantees that the system category owns one port entry
// per permanent system slot: the low-latency entry, the six region buckets
// (Hong Kong, Singapore, Taiwan, United States, Japan, other) and the
// high-quality entry (T1 nodes at or below 1000ms). Each slot carries its own
// latency ceiling and optional quality-tier gate. Seeding is idempotent per
// slot: an existing slot is never duplicated, a disabled slot stays disabled,
// and a renamed slot keeps its identity because the slot key, not the name, is
// matched.
//
// It returns the slot keys created by this call (empty when nothing changed).
func (s *EntryService) EnsureSystemEntries(ctx context.Context) ([]string, error) {
	categories, err := s.store.ListEntryCategories(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	var system *domain.EntryCategory
	for i := range categories {
		if categories[i].System {
			system = &categories[i]
			break
		}
	}
	if system == nil {
		return nil, nil
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	used := make(map[int]struct{}, len(entries))
	seeded := make(map[string]struct{}, len(domain.SystemEntrySlots))
	for _, e := range entries {
		used[e.Port] = struct{}{}
		if e.SystemSlot != "" {
			seeded[e.SystemSlot] = struct{}{}
		}
	}
	created := make([]string, 0, len(domain.SystemEntrySlots))
	for _, slot := range domain.SystemSlots() {
		if _, ok := seeded[slot.Key]; ok {
			continue
		}
		port, err := s.pickSystemEntryPort(used)
		if err != nil {
			return created, err
		}
		maxLatency := slot.LatencyMS
		entry, err := s.Create(ctx, EntryInput{
			Name:       fmt.Sprintf("系统 · %s ≤%dms", slot.Name, maxLatency),
			ListenHost: SystemEntryListenHost,
			Port:       port,
			Enabled:    true,
			Mode:       domain.EntryModeRandom,
			Strategy:   domain.StrategyLeastConn,
			Filter: domain.Filter{
				Countries:        append([]string(nil), slot.Countries...),
				ExcludeCountries: append([]string(nil), slot.ExcludeCountries...),
				MaxLatencyMS:     &maxLatency,
				QualityTiers:     append([]domain.NodeTier(nil), slot.QualityTiers...),
			},
			CategoryID: &system.ID,
			SystemSlot: slot.Key,
		})
		if err != nil {
			return created, err
		}
		used[entry.Port] = struct{}{}
		created = append(created, slot.Key)
	}
	return created, nil
}

// pickSystemEntryPort returns the first port in the system window that is not
// claimed by an existing or already-seeded entry and that can actually be
// bound.
func (s *EntryService) pickSystemEntryPort(used map[int]struct{}) (int, error) {
	probe := s.bindProbe
	if probe == nil {
		probe = defaultBindProbe
	}
	for port := SystemEntryPortStart; port <= SystemEntryPortEnd; port++ {
		if _, taken := used[port]; taken {
			continue
		}
		if probe(SystemEntryListenHost, port) {
			return port, nil
		}
	}
	return 0, &Error{
		Code:   CodeListenerFailed,
		Detail: fmt.Sprintf("no free port in %d-%d for the system low-latency entry", SystemEntryPortStart, SystemEntryPortEnd),
	}
}

// defaultBindProbe reports whether host:port can be bound right now.
func defaultBindProbe(host string, port int) bool {
	ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return false
	}
	_ = ln.Close()
	return true
}
