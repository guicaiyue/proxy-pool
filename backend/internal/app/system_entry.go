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

// EnsureSystemEntry guarantees that the system category owns exactly one port
// entry: the low-latency entry, whose filter only admits nodes measured at or
// below domain.SystemCategoryLowLatencyMS. It is idempotent (safe on every
// start) and does nothing once any entry belongs to the system category.
func (s *EntryService) EnsureSystemEntry(ctx context.Context) (bool, error) {
	categories, err := s.store.ListEntryCategories(ctx)
	if err != nil {
		return false, mapStoreErr(err)
	}
	var system *domain.EntryCategory
	for i := range categories {
		if categories[i].System {
			system = &categories[i]
			break
		}
	}
	if system == nil {
		return false, nil
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return false, mapStoreErr(err)
	}
	for _, e := range entries {
		if e.CategoryID != nil && *e.CategoryID == system.ID {
			return false, nil
		}
	}
	port, err := s.pickSystemEntryPort(entries)
	if err != nil {
		return false, err
	}
	maxLatency := domain.SystemCategoryLowLatencyMS
	if _, err := s.Create(ctx, EntryInput{
		Name:       fmt.Sprintf("系统 · 低延迟 ≤%dms", maxLatency),
		ListenHost: SystemEntryListenHost,
		Port:       port,
		Enabled:    true,
		Mode:       domain.EntryModeRandom,
		Strategy:   domain.StrategyLeastConn,
		Filter:     domain.Filter{MaxLatencyMS: &maxLatency},
		CategoryID: &system.ID,
	}); err != nil {
		return false, err
	}
	return true, nil
}

// pickSystemEntryPort returns the first port in the system window that is not
// claimed by an existing entry and that can actually be bound.
func (s *EntryService) pickSystemEntryPort(entries []domain.Entry) (int, error) {
	used := make(map[int]struct{}, len(entries))
	for _, e := range entries {
		used[e.Port] = struct{}{}
	}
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
