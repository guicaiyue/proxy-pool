package app

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type fixedClock struct{ now time.Time }

func (c *fixedClock) Now() time.Time { return c.now }

// measuredTestPaths seeds persistent scan ranks from an explicit fixture order.
func measuredTestPaths(landing domain.NodeKey, relays ...domain.NodeKey) []domain.NodeAccessPath {
	paths := relayPaths(landing, relays)
	for i := range paths {
		paths[i].ScanRank = i + 1
	}
	return paths
}

// memStore embeds Store so tests only implement the methods they exercise.
type memStore struct {
	Store
	mu         sync.Mutex
	chainMu    sync.RWMutex
	settings   domain.Settings
	entries    []domain.Entry
	accounts   map[int64][]domain.Account
	landings   []domain.NodeAccessLanding
	paths      map[domain.NodeKey][]domain.NodeAccessPath
	pathHealth map[domain.NodeKey]domain.PathHealthIndex
	zones      []domain.Zone
	configs    []domain.NodeConfig
	health     domain.HealthIndex
	quality    map[domain.NodeKey]domain.NodeQualityState
	events     []domain.Event
	logs       []domain.LogEntry
}

func newMemStore() *memStore {
	return &memStore{
		settings:   domain.DefaultSettings(),
		accounts:   map[int64][]domain.Account{},
		health:     domain.HealthIndex{},
		quality:    map[domain.NodeKey]domain.NodeQualityState{},
		paths:      map[domain.NodeKey][]domain.NodeAccessPath{},
		pathHealth: map[domain.NodeKey]domain.PathHealthIndex{},
	}
}

func (s *memStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.Entry(nil), s.entries...), nil
}
func (s *memStore) GetEntry(ctx context.Context, id int64) (domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.entries {
		if e.ID == id {
			return e, nil
		}
	}
	return domain.Entry{}, domain.ErrNotFound
}
func (s *memStore) ListAccounts(ctx context.Context, entryID int64) ([]domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.Account(nil), s.accounts[entryID]...), nil
}
func (s *memStore) ListNodes(ctx context.Context, filter NodeFilter, page Page) ([]domain.Node, string, error) {
	return []domain.Node{}, "", nil
}
func (s *memStore) ListSources(ctx context.Context) ([]domain.Source, error) {
	return []domain.Source{}, nil
}

func (s *memStore) landingIndexLocked(landing domain.NodeKey) int {
	for i := range s.landings {
		if s.landings[i].LandingNodeKey == landing {
			return i
		}
	}
	return -1
}

func cloneMemPath(p domain.NodeAccessPath) domain.NodeAccessPath {
	p.Hops = append([]domain.NodeKey(nil), p.Hops...)
	return p
}

func (s *memStore) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	s.chainMu.RLock()
	defer s.chainMu.RUnlock()
	out := make([]domain.NodeAccessLanding, len(s.landings))
	for i, l := range s.landings {
		l.Paths = nil
		l.Hops = append([]domain.NodeKey(nil), l.Hops...)
		out[i] = l
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LandingNodeKey < out[j].LandingNodeKey })
	return out, nil
}

func (s *memStore) GetNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.NodeAccessLanding, error) {
	s.chainMu.RLock()
	defer s.chainMu.RUnlock()
	idx := s.landingIndexLocked(landing)
	if idx < 0 {
		return domain.NodeAccessLanding{}, domain.ErrNotFound
	}
	l := s.landings[idx]
	l.Paths = nil
	l.Hops = append([]domain.NodeKey(nil), l.Hops...)
	return l, nil
}

func (s *memStore) CreateNodeAccessLanding(ctx context.Context, landing domain.NodeAccessLanding) (domain.NodeAccessLanding, error) {
	landing = landing.Normalize()
	if err := landing.Validate(); err != nil {
		return domain.NodeAccessLanding{}, err
	}
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	if s.landingIndexLocked(landing.LandingNodeKey) >= 0 {
		return domain.NodeAccessLanding{}, domain.ErrConflict
	}
	landing.Revision = "1"
	landing.Paths = nil
	landing.Hops = []domain.NodeKey{}
	s.landings = append(s.landings, landing)
	out := landing
	return out, nil
}

func (s *memStore) CreateRelayLanding(_ context.Context, key domain.NodeKey, direct domain.NodeAccessPath) (domain.NodeAccessLanding, error) {
	if direct.RelayNodeKey != "" {
		return domain.NodeAccessLanding{}, domain.ErrInvalid
	}
	paths, err := normalizeMemPaths(key, []domain.NodeAccessPath{direct})
	if err != nil {
		return domain.NodeAccessLanding{}, err
	}
	landing := domain.NodeAccessLanding{LandingNodeKey: key, Revision: "1", Hops: []domain.NodeKey{}, CreatedAt: time.Now().UTC()}
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	if s.landingIndexLocked(key) >= 0 {
		return domain.NodeAccessLanding{}, domain.ErrConflict
	}
	s.landings = append(s.landings, landing)
	_, err = s.replaceMemPathsLocked(key, paths, nil)
	return landing, err
}

func (s *memStore) CommitRelayScan(_ context.Context, landing domain.NodeAccessLanding, health domain.PathHealthIndex, aggregate domain.Health, at time.Time) (bool, error) {
	key := landing.LandingNodeKey
	paths, err := normalizeMemPaths(key, landing.Paths)
	if err != nil || len(paths) > domain.NodeAccessCandidateLimit {
		return false, domain.ErrInvalid
	}
	normalized := make(domain.PathHealthIndex, len(paths))
	for _, p := range paths {
		h, ok := health[p.Tag]
		if !ok {
			return false, domain.ErrInvalid
		}
		normalized[p.Tag], err = normalizeMemHealth(h)
		if err != nil {
			return false, err
		}
	}
	if _, ok := normalized[domain.PathTerminalTag([]domain.NodeKey{key})]; !ok {
		return false, domain.ErrInvalid
	}
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	i := s.landingIndexLocked(key)
	if i < 0 {
		return false, domain.ErrNotFound
	}
	current := &s.landings[i]
	left, right := current.PathsUpdatedAt, landing.PathsUpdatedAt
	sameRefresh := (left == nil && right == nil) || (left != nil && right != nil && left.Equal(*right))
	if current.Revision != landing.Revision || !current.CreatedAt.Equal(landing.CreatedAt) || !sameRefresh {
		return false, &domain.PreconditionError{Revision: current.Revision}
	}
	changed, err := s.replaceMemPathsLocked(key, paths, &at)
	if err != nil {
		return false, err
	}
	if s.pathHealth[key] == nil {
		s.pathHealth[key] = make(domain.PathHealthIndex)
	}
	for tag, h := range normalized {
		s.pathHealth[key][tag] = h
	}
	current.Health = aggregate
	return changed, nil
}

func normalizeMemPaths(landing domain.NodeKey, paths []domain.NodeAccessPath) ([]domain.NodeAccessPath, error) {
	out := make([]domain.NodeAccessPath, len(paths))
	seen := map[string]bool{}
	for i, p := range paths {
		if p.LandingNodeKey != "" && p.LandingNodeKey != landing {
			return nil, domain.ErrInvalid
		}
		if err := domain.ValidateNodeAccessPath(landing, p.RelayNodeKey, p.Tag, p.Hops); err != nil {
			return nil, err
		}
		if seen[p.Tag] {
			return nil, domain.ErrInvalid
		}
		seen[p.Tag] = true
		p.LandingNodeKey = landing
		p.Active = true
		out[i] = cloneMemPath(p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Tag < out[j].Tag })
	return out, nil
}

// replaceMemPathsLocked reconciles active paths keeping inactive rows' health.
func (s *memStore) replaceMemPathsLocked(landing domain.NodeKey, normalized []domain.NodeAccessPath, refreshedAt *time.Time) (bool, error) {
	existing := s.paths[landing]
	oldActive := map[string]bool{}
	posByTag := map[string]int{}
	for i, p := range existing {
		posByTag[p.Tag] = i
		if p.Active {
			oldActive[p.Tag] = true
		}
	}
	newActive := map[string]bool{}
	for _, p := range normalized {
		newActive[p.Tag] = true
	}
	changed := len(oldActive) != len(newActive)
	if !changed {
		for _, p := range normalized {
			if !oldActive[p.Tag] || existing[posByTag[p.Tag]].ScanRank != p.ScanRank {
				changed = true
				break
			}
		}
	}
	now := time.Now().UTC()
	for tag, i := range posByTag {
		if !newActive[tag] && existing[i].Active {
			existing[i].Active = false
			existing[i].UpdatedAt = now
		}
	}
	for _, p := range normalized {
		if i, ok := posByTag[p.Tag]; ok {
			createdAt := existing[i].CreatedAt
			existing[i] = p
			existing[i].CreatedAt = createdAt
			existing[i].UpdatedAt = now
		} else {
			p.CreatedAt = now
			p.UpdatedAt = now
			existing = append(existing, p)
		}
	}
	sort.Slice(existing, func(i, j int) bool { return existing[i].Tag < existing[j].Tag })
	s.paths[landing] = existing
	if refreshedAt != nil {
		idx := s.landingIndexLocked(landing)
		v := *refreshedAt
		s.landings[idx].PathsUpdatedAt = &v
		s.landings[idx].UpdatedAt = now
	}
	return changed, nil
}

func (s *memStore) CreateNodeAccessLandingWithPaths(ctx context.Context, landing domain.NodeAccessLanding, now time.Time, build func(domain.NodeAccessLanding) []domain.NodeAccessPath) (domain.NodeAccessLanding, error) {
	if now.IsZero() {
		return domain.NodeAccessLanding{}, domain.ErrInvalid
	}
	landing = landing.Normalize()
	if err := landing.Validate(); err != nil {
		return domain.NodeAccessLanding{}, err
	}
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	if s.landingIndexLocked(landing.LandingNodeKey) >= 0 {
		return domain.NodeAccessLanding{}, domain.ErrConflict
	}
	landing.Revision = "1"
	landing.Paths = nil
	landing.Hops = []domain.NodeKey{}
	s.landings = append(s.landings, landing)
	var paths []domain.NodeAccessPath
	if build != nil {
		paths = build(landing)
	}
	norm, err := normalizeMemPaths(landing.LandingNodeKey, paths)
	if err != nil {
		s.landings = s.landings[:len(s.landings)-1]
		return domain.NodeAccessLanding{}, err
	}
	if _, err := s.replaceMemPathsLocked(landing.LandingNodeKey, norm, &now); err != nil {
		s.landings = s.landings[:len(s.landings)-1]
		delete(s.paths, landing.LandingNodeKey)
		return domain.NodeAccessLanding{}, err
	}
	out := s.landings[len(s.landings)-1]
	out.Paths = nil
	return out, nil
}

func (s *memStore) ReplaceNodeAccessPaths(ctx context.Context, landing domain.NodeKey, expectRevision string, paths []domain.NodeAccessPath, refreshedAt *time.Time) (bool, error) {
	if refreshedAt != nil && refreshedAt.IsZero() {
		return false, domain.ErrInvalid
	}
	norm, err := normalizeMemPaths(landing, paths)
	if err != nil {
		return false, err
	}
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	idx := s.landingIndexLocked(landing)
	if idx < 0 {
		return false, domain.ErrNotFound
	}
	if s.landings[idx].Revision != expectRevision {
		return false, &domain.PreconditionError{Revision: s.landings[idx].Revision}
	}
	return s.replaceMemPathsLocked(landing, norm, refreshedAt)
}

func (s *memStore) DeleteNodeAccessLanding(ctx context.Context, landing domain.NodeKey, expectRevision string) error {
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	idx := s.landingIndexLocked(landing)
	if idx < 0 {
		return domain.ErrNotFound
	}
	if s.landings[idx].Revision != expectRevision {
		return &domain.PreconditionError{Revision: s.landings[idx].Revision}
	}
	s.landings = append(s.landings[:idx], s.landings[idx+1:]...)
	delete(s.paths, landing)
	delete(s.pathHealth, landing)
	return nil
}

func (s *memStore) SetNodeAccessLandingHealth(ctx context.Context, landing domain.NodeKey, health domain.Health) error {
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	idx := s.landingIndexLocked(landing)
	if idx < 0 {
		return domain.ErrNotFound
	}
	s.landings[idx].Health = health
	return nil
}

// setPathsUpdatedAt is a test fixture setter for paths_updated_at (production
// writes it inside ReplaceNodeAccessPaths).
func (s *memStore) setPathsUpdatedAt(ctx context.Context, landing domain.NodeKey, at time.Time) error {
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	idx := s.landingIndexLocked(landing)
	if idx < 0 {
		return domain.ErrNotFound
	}
	v := at
	s.landings[idx].PathsUpdatedAt = &v
	return nil
}

func (s *memStore) listActivePathsLocked(landing domain.NodeKey) []domain.NodeAccessPath {
	out := []domain.NodeAccessPath{}
	for _, p := range s.paths[landing] {
		if !p.Active {
			continue
		}
		p = cloneMemPath(p)
		p.Health = domain.NodeAccessPathHealth{State: domain.HealthUnknown}
		if h, ok := s.pathHealth[landing][p.Tag]; ok {
			p.Health = h
		}
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Tag < out[j].Tag })
	return out
}

func (s *memStore) ListNodeAccessPaths(ctx context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	s.chainMu.RLock()
	defer s.chainMu.RUnlock()
	if s.landingIndexLocked(landing) < 0 {
		return nil, domain.ErrNotFound
	}
	return s.listActivePathsLocked(landing), nil
}

func (s *memStore) ListAllNodeAccessPaths(ctx context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	s.chainMu.RLock()
	defer s.chainMu.RUnlock()
	out := map[domain.NodeKey][]domain.NodeAccessPath{}
	for _, l := range s.landings {
		if cands := s.listActivePathsLocked(l.LandingNodeKey); len(cands) > 0 {
			out[l.LandingNodeKey] = cands
		}
	}
	return out, nil
}

func (s *memStore) GetNodeAccessPathHealth(ctx context.Context, landing domain.NodeKey) (domain.PathHealthIndex, error) {
	s.chainMu.RLock()
	defer s.chainMu.RUnlock()
	if s.landingIndexLocked(landing) < 0 {
		return nil, domain.ErrNotFound
	}
	out := domain.PathHealthIndex{}
	for _, p := range s.paths[landing] {
		if !p.Active {
			continue
		}
		if h, ok := s.pathHealth[landing][p.Tag]; ok {
			out[p.Tag] = h
		}
	}
	return out, nil
}

func normalizeMemHealth(h domain.NodeAccessPathHealth) (domain.NodeAccessPathHealth, error) {
	if h.State == "" {
		h.State = domain.HealthUnknown
	}
	if !h.State.Valid() {
		return domain.NodeAccessPathHealth{}, domain.ErrInvalid
	}
	return h, nil
}

func (s *memStore) activeTagLocked(landing domain.NodeKey, tag string) (domain.NodeAccessPath, bool) {
	for _, p := range s.paths[landing] {
		if p.Active && p.Tag == tag {
			return p, true
		}
	}
	return domain.NodeAccessPath{}, false
}

func (s *memStore) SetNodeAccessPathHealth(ctx context.Context, landing domain.NodeKey, tag string, health domain.NodeAccessPathHealth) error {
	if tag == "" {
		return domain.ErrInvalid
	}
	nh, err := normalizeMemHealth(health)
	if err != nil {
		return err
	}
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	if s.landingIndexLocked(landing) < 0 {
		return domain.ErrNotFound
	}
	p, ok := s.activeTagLocked(landing, tag)
	if !ok {
		return domain.ErrNotFound
	}
	if domain.PathTerminalTag(p.Hops) != tag {
		return domain.ErrInvalid
	}
	if s.pathHealth[landing] == nil {
		s.pathHealth[landing] = domain.PathHealthIndex{}
	}
	s.pathHealth[landing][tag] = nh
	return nil
}

func (s *memStore) SetNodeAccessPathHealthBatch(ctx context.Context, landing domain.NodeKey, health map[string]domain.NodeAccessPathHealth) error {
	if landing == "" {
		return domain.ErrInvalid
	}
	normalized := make(map[string]domain.NodeAccessPathHealth, len(health))
	for tag, h := range health {
		nh, err := normalizeMemHealth(h)
		if err != nil {
			return err
		}
		normalized[tag] = nh
	}
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	if s.landingIndexLocked(landing) < 0 {
		return domain.ErrNotFound
	}
	tags := make([]string, 0, len(normalized))
	for tag := range normalized {
		tags = append(tags, tag)
	}
	sort.Strings(tags)
	for _, tag := range tags {
		p, ok := s.activeTagLocked(landing, tag)
		if !ok {
			return domain.ErrNotFound
		}
		if domain.PathTerminalTag(p.Hops) != tag {
			return domain.ErrInvalid
		}
	}
	if s.pathHealth[landing] == nil {
		s.pathHealth[landing] = domain.PathHealthIndex{}
	}
	for _, tag := range tags {
		s.pathHealth[landing][tag] = normalized[tag]
	}
	return nil
}

func (s *memStore) ListZones(ctx context.Context) ([]domain.Zone, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.Zone(nil), s.zones...), nil
}
func (s *memStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.NodeConfig(nil), s.configs...), nil
}
func (s *memStore) GetNodeConfig(ctx context.Context, key domain.NodeKey) (domain.NodeConfig, error) {
	for _, cfg := range s.configs {
		if cfg.Key == key {
			return cfg, nil
		}
	}
	return domain.NodeConfig{}, domain.ErrNotFound
}
func (s *memStore) GetNode(ctx context.Context, key domain.NodeKey) (domain.Node, error) {
	cfg, err := s.GetNodeConfig(ctx, key)
	if err != nil {
		return domain.Node{}, err
	}
	return domain.Node{NodeBase: domain.NodeBase{
		Key: cfg.Key, Name: cfg.Name, Protocol: cfg.Protocol, Server: cfg.Server,
		Port: cfg.Port, Country: cfg.Country, Disabled: cfg.Disabled,
	}}, nil
}
func (s *memStore) GetNodeQualityState(ctx context.Context, key domain.NodeKey) (domain.NodeQualityState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.quality[key]
	return q, ok, nil
}
func (s *memStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.NodeQualityState, 0, len(s.quality))
	for _, q := range s.quality {
		out = append(out, q)
	}
	return out, nil
}
func (s *memStore) SetNodeQualityState(ctx context.Context, state domain.NodeQualityState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.quality == nil {
		s.quality = map[domain.NodeKey]domain.NodeQualityState{}
	}
	s.quality[state.NodeKey] = state
	return nil
}
func (s *memStore) DeleteNodeQualityState(ctx context.Context, key domain.NodeKey) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.quality, key)
	return nil
}
func (s *memStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := domain.HealthIndex{}
	for k, v := range s.health {
		out[k] = v
	}
	return out, nil
}
func (s *memStore) UpdateNodeHealth(ctx context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := s.health[key]
	if err := mutate(&h); err != nil {
		return domain.Health{}, err
	}
	if s.health == nil {
		s.health = domain.HealthIndex{}
	}
	s.health[key] = h
	return h, nil
}
func (s *memStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settings, nil
}
func (s *memStore) UpdateSettings(ctx context.Context, expectRevision string, mutate func(*domain.Settings) error) (domain.Settings, error) {
	cur := s.settings
	if expectRevision != "" && expectRevision != cur.Revision {
		return domain.Settings{}, &domain.PreconditionError{Revision: cur.Revision}
	}
	if err := mutate(&cur); err != nil {
		return domain.Settings{}, err
	}
	s.settings = cur
	return cur, nil
}
func (s *memStore) AppendEvent(ctx context.Context, evt domain.Event) (domain.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	evt.Seq = int64(len(s.events) + 1)
	s.events = append(s.events, evt)
	return evt, nil
}
func (s *memStore) ListEvents(ctx context.Context, afterSeq int64, limit int) ([]domain.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.Event, 0, limit)
	for _, e := range s.events {
		if e.Seq > afterSeq {
			out = append(out, e)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}
func (s *memStore) LatestEventSeq(ctx context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(len(s.events)), nil
}
func (s *memStore) AppendLog(ctx context.Context, entry domain.LogEntry) (domain.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.Seq = int64(len(s.logs) + 1)
	s.logs = append(s.logs, entry)
	return entry, nil
}

func recvMsg(t *testing.T, ch <-chan StreamMessage, timeout time.Duration) StreamMessage {
	t.Helper()
	select {
	case m, ok := <-ch:
		if !ok {
			t.Fatal("stream channel closed")
		}
		return m
	case <-time.After(timeout):
		t.Fatal("timed out waiting for stream message")
	}
	return StreamMessage{}
}

func TestHubPublishSubscribeChannels(t *testing.T) {
	clk := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	store := newMemStore()
	hub := NewHub(clk, store)

	all, unsubAll := hub.Subscribe([]string{"events", "operations"}, 0)
	defer unsubAll()
	opsOnly, unsubOps := hub.Subscribe([]string{"operations"}, 0)
	defer unsubOps()
	logsOnly, unsubLogs := hub.Subscribe([]string{"logs"}, 0)
	defer unsubLogs()

	if err := hub.Publish(context.Background(), domain.Event{Type: domain.EventEngineRebuilt, Data: map[string]any{"hash": "abc"}}); err != nil {
		t.Fatal(err)
	}
	msg := recvMsg(t, all, time.Second)
	if msg.Event != domain.EventEngineRebuilt || msg.ID != 1 || msg.Log {
		t.Fatalf("unexpected message: %+v", msg)
	}
	var evt domain.Event
	if err := json.Unmarshal(msg.Data, &evt); err != nil || evt.Seq != 1 || evt.Data["hash"] != "abc" {
		t.Fatalf("bad event data %s: %v", msg.Data, err)
	}

	// Operation events only reach the operations channel.
	if err := hub.Publish(context.Background(), domain.Event{Type: domain.EventOperationUpdated, Data: map[string]any{"id": "op_1"}}); err != nil {
		t.Fatal(err)
	}
	if m := recvMsg(t, opsOnly, time.Second); m.Event != domain.EventOperationUpdated || m.ID != 2 {
		t.Fatalf("ops message: %+v", m)
	}
	if m := recvMsg(t, all, time.Second); m.ID != 2 {
		t.Fatalf("all message: %+v", m)
	}

	// Logs are persisted, streamed without id, and only to the logs channel.
	hub.PublishLog(context.Background(), domain.LogEntry{Level: "info", Message: "hello"})
	logMsg := recvMsg(t, logsOnly, time.Second)
	if !logMsg.Log || logMsg.ID != 0 || logMsg.Event != domain.EventLog {
		t.Fatalf("log message: %+v", logMsg)
	}
	var logged domain.LogEntry
	if err := json.Unmarshal(logMsg.Data, &logged); err != nil || logged.Message != "hello" || logged.Seq != 1 {
		t.Fatalf("log data: %s err=%v", logMsg.Data, err)
	}
	_ = logged
}

func TestHubReplayAndGap(t *testing.T) {
	clk := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	store := newMemStore()
	hub := NewHub(clk, store)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := hub.Publish(ctx, domain.Event{Type: domain.EventSettingsChanged}); err != nil {
			t.Fatal(err)
		}
	}
	sub, unsub := hub.Subscribe([]string{"events"}, 1)
	defer unsub()
	m := recvMsg(t, sub, time.Second)
	if m.ID != 2 {
		t.Fatalf("replay first id = %d, want 2", m.ID)
	}
	m = recvMsg(t, sub, time.Second)
	if m.ID != 3 {
		t.Fatalf("replay second id = %d, want 3", m.ID)
	}

	// Push past the replay window and verify stream.gap precedes replay.
	store.mu.Lock()
	base := len(store.events)
	store.mu.Unlock()
	for i := 0; i < StreamReplayWindow+10; i++ {
		if err := hub.Publish(ctx, domain.Event{Type: domain.EventSettingsChanged}); err != nil {
			t.Fatal(err)
		}
	}
	latest := hub.LatestSeq()
	gapSub, unsubGap := hub.Subscribe([]string{"events"}, 1)
	defer unsubGap()
	first := recvMsg(t, gapSub, 2*time.Second)
	if first.Event != domain.EventStreamGap {
		t.Fatalf("first message = %q, want stream.gap", first.Event)
	}
	var gap struct {
		LatestSeq int64 `json:"latest_seq"`
		Window    int   `json:"window"`
	}
	if err := json.Unmarshal(first.Data, &gap); err != nil || gap.LatestSeq != latest || gap.Window != StreamReplayWindow {
		t.Fatalf("gap payload = %s err=%v latest=%d", first.Data, err, latest)
	}
	_ = base
}

func TestHubSlowConsumerDisconnected(t *testing.T) {
	clk := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	store := newMemStore()
	hub := NewHub(clk, store)
	sub, unsub := hub.Subscribe([]string{"events"}, 0)
	defer unsub()
	ctx := context.Background()
	for i := 0; i < StreamSubscriberBuffer+20; i++ {
		if err := hub.Publish(ctx, domain.Event{Type: domain.EventSettingsChanged, At: clk.now}); err != nil {
			t.Fatal(err)
		}
	}
	// Drain: the channel was closed after overflowing.
	count := 0
	for {
		select {
		case _, ok := <-sub:
			if !ok {
				if count != StreamSubscriberBuffer {
					t.Fatalf("received %d then closed, want %d", count, StreamSubscriberBuffer)
				}
				return
			}
			count++
		case <-time.After(time.Second):
			t.Fatalf("slow consumer channel not closed after %d messages", count)
		}
	}
}

type fakeEngine struct {
	mu         sync.Mutex
	status     EngineStatus
	applyCalls int
	buildErr   error
	lastPolicy domain.PolicySnapshot
	lastHealth domain.HealthIndex
	setPolicy  int
	setHealth  int
}

func (e *fakeEngine) BuildSpec(in EngineInput) (domain.EngineSpec, error) {
	if e.buildErr != nil {
		return domain.EngineSpec{}, e.buildErr
	}
	spec := domain.EngineSpec{BuilderVersion: "builder-test", SingBoxVersion: "1.14.9", Outbounds: []domain.OutboundSpec{}}
	for _, n := range in.Nodes {
		if n.Disabled {
			continue
		}
		spec.Outbounds = append(spec.Outbounds, domain.OutboundSpec{
			Tag: "n:" + string(n.Key), Type: n.Protocol, Server: n.Server, ServerPort: uint16(n.Port),
			Options: map[string]any{"country": n.Country},
		})
	}
	return spec, nil
}

func (e *fakeEngine) Apply(ctx context.Context, spec domain.EngineSpec) (EngineStatus, error) {
	if e.buildErr != nil {
		return e.status, e.buildErr
	}
	hash, err := domain.EngineHash(spec)
	if err != nil {
		return EngineStatus{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.applyCalls++
	e.status = EngineStatus{Hash: hash, State: EngineStateReady, Generation: int64(e.applyCalls), Outbounds: len(spec.Outbounds)}
	return e.status, nil
}

func (e *fakeEngine) SetPolicy(snapshot domain.PolicySnapshot) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.setPolicy++
	e.lastPolicy = snapshot
}

func (e *fakeEngine) SetHealth(index domain.HealthIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.setHealth++
	e.lastHealth = index
}

func (e *fakeEngine) Status() EngineStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.status
}

func (e *fakeEngine) Close() error { return nil }

func newTestApp(t *testing.T, store *memStore, engine EngineRuntime) *App {
	t.Helper()
	clock := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseFailoverWake(a)
	return a
}

// pauseFailoverWake detaches the asynchronous failover allocation/retest wake
// so fixtures that mutate the store between synchronous steps do not race it.
// Failover now applies to every port, so any failover entry would otherwise
// wake a background pass after each policy publication. Tests that need the
// pass call Reconcile/RetestOnce explicitly.
func pauseFailoverWake(a *App) {
	if a == nil {
		return
	}
	if a.Catalog != nil {
		a.Catalog.failover = nil
	}
	if a.Reachability != nil {
		a.Reachability.afterExecute = nil
	}
}

func TestCatalogRevisionStableAndPolicyOnly(t *testing.T) {
	store := newMemStore()
	store.entries = []domain.Entry{{ID: 1, Name: "p", ListenHost: "127.0.0.1", Port: 18080, Strategy: domain.StrategyRotate}}
	store.configs = []domain.NodeConfig{
		{Key: "nk_a", Protocol: "vless", Server: "a.example", Port: 443, Country: "JP", SourceIDs: []int64{1}},
		{Key: "nk_b", Protocol: "trojan", Server: "b.example", Port: 443, Country: "US", SourceIDs: []int64{2}, Disabled: true},
	}
	engine := &fakeEngine{}
	a := newTestApp(t, store, engine)
	ctx := context.Background()
	s1, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if s1.Revision == "" {
		t.Fatalf("empty revision")
	}
	if len(s1.Nodes) != 2 || s1.Nodes[0].Key != "nk_a" {
		t.Fatalf("routes = %+v", s1.Nodes)
	}
	// Health changes never affect the policy revision.
	store.health["nk_a"] = domain.Health{State: domain.HealthDown}
	s2, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if s2.Revision != s1.Revision {
		t.Fatalf("health changed policy revision: %s vs %s", s1.Revision, s2.Revision)
	}
	if s2.GeneratedAt.IsZero() {
		t.Fatal("generated_at not set")
	}
	// Policy change changes the revision.
	store.entries[0].Strategy = domain.StrategyLeastConn
	s3, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if s3.Revision == s1.Revision {
		t.Fatalf("policy change did not change revision")
	}
	// Entry order must not matter for the revision.
	store.entries = append(store.entries, domain.Entry{ID: 2, Name: "q", ListenHost: "127.0.0.1", Port: 18081, Strategy: domain.StrategyRotate})
	s4, _ := a.Catalog.BuildPolicy(ctx)
	store.entries[0], store.entries[1] = store.entries[1], store.entries[0]
	s5, _ := a.Catalog.BuildPolicy(ctx)
	if s4.Revision != s5.Revision {
		t.Fatalf("entry order changed revision")
	}
}

func TestEngineReconcileSkipsUnchangedHash(t *testing.T) {
	store := newMemStore()
	store.entries = []domain.Entry{{ID: 1, Name: "p", ListenHost: "127.0.0.1", Port: 18080, Strategy: domain.StrategyRotate}}
	store.configs = []domain.NodeConfig{
		{Key: "nk_a", Protocol: "vless", Server: "a.example", Port: 443, Country: "JP", SourceIDs: []int64{1}},
	}
	engine := &fakeEngine{}
	a := newTestApp(t, store, engine)
	ctx := context.Background()
	st, err := a.EngineService.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if engine.applyCalls != 1 || st.State != EngineStateReady || st.Hash == "" {
		t.Fatalf("first reconcile: calls=%d status=%+v", engine.applyCalls, st)
	}
	if engine.setPolicy == 0 || engine.setHealth == 0 {
		t.Fatalf("runtime did not receive policy/health: %d/%d", engine.setPolicy, engine.setHealth)
	}
	// Same configs but different policy -> hash unchanged, no rebuild.
	store.entries[0].Name = "renamed"
	st2, err := a.EngineService.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("policy-only change rebuilt engine: applyCalls=%d", engine.applyCalls)
	}
	if st2.Hash != st.Hash {
		t.Fatalf("hash changed on policy-only edit")
	}
	// Health changes never reach Apply.
	store.health["nk_a"] = domain.Health{State: domain.HealthDown}
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("health change rebuilt engine")
	}
	// Node config change -> hash changes -> Apply.
	store.configs[0].Server = "changed.example"
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if engine.applyCalls != 2 {
		t.Fatalf("config change did not rebuild: applyCalls=%d", engine.applyCalls)
	}
}

func TestEngineBuildFailureRetainsOldStatus(t *testing.T) {
	store := newMemStore()
	store.configs = []domain.NodeConfig{{Key: "nk_a", Protocol: "vless", Server: "a.example", Port: 443}}
	engine := &fakeEngine{}
	a := newTestApp(t, store, engine)
	ctx := context.Background()
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	old := engine.Status()
	engine.buildErr = errors.New("boom")
	_, err := a.EngineService.Reconcile(ctx)
	if err == nil {
		t.Fatal("expected error")
	}
	code, _ := CodeOf(err)
	if code != CodeEngineBuildFailed {
		t.Fatalf("code = %q, want engine_build_failed", code)
	}
	if engine.Status().Hash != old.Hash || engine.Status().State != old.State {
		t.Fatalf("old engine status not retained")
	}
	// The failure event was persisted.
	found := false
	for _, e := range store.events {
		if e.Type == domain.EventEngineBuildFailed {
			found = true
		}
	}
	if !found {
		t.Fatal("engine.build_failed event not published")
	}
}

func TestSettingsPatchValidation(t *testing.T) {
	store := newMemStore()
	store.settings.Revision = "rev_1"
	engine := &fakeEngine{}
	a := newTestApp(t, store, engine)
	ctx := context.Background()
	if _, err := a.Settings.Patch(ctx, "", map[string]any{"log_level": "debug"}); err == nil {
		t.Fatal("missing If-Match accepted")
	}
	if _, err := a.Settings.Patch(ctx, "rev_1", map[string]any{"unknown": 1}); err == nil {
		t.Fatal("unknown key accepted")
	}
	if _, err := a.Settings.Patch(ctx, "rev_1", map[string]any{"probe_concurrency": 0}); err == nil {
		t.Fatal("invalid value accepted")
	}
	got, err := a.Settings.Patch(ctx, "rev_1", map[string]any{"log_level": "debug", "probe_down_after": 5})
	if err != nil {
		t.Fatal(err)
	}
	if got.LogLevel != "debug" || got.ProbeDownAfter != 5 {
		t.Fatalf("patch not applied: %+v", got)
	}
}

type fakeAsyncEngine struct {
	*fakeEngine
	requested []domain.EngineSpec
}

func (e *fakeAsyncEngine) RequestReconcile(spec domain.EngineSpec) {
	e.requested = append(e.requested, spec)
}

func TestEngineReconcileUsesRequestReconcile(t *testing.T) {
	store := newMemStore()
	store.configs = []domain.NodeConfig{{Key: "nk_a", Protocol: "vless", Server: "a.example", Port: 443}}
	async := &fakeAsyncEngine{fakeEngine: &fakeEngine{}}
	a := newTestApp(t, store, async)
	ctx := context.Background()
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if len(async.requested) != 1 {
		t.Fatalf("RequestReconcile calls = %d, want 1", len(async.requested))
	}
	if async.applyCalls != 0 {
		t.Fatalf("synchronous Apply must not be called when RequestReconcile is available")
	}
	// The queued spec is the desired spec; simulate the worker finishing, then
	// reconcile again: same hash ready must be a no-op.
	if _, err := async.Apply(ctx, async.requested[0]); err != nil {
		t.Fatal(err)
	}
	st, err := a.EngineService.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(async.requested) != 1 {
		t.Fatalf("unchanged ready engine was re-queued: %d", len(async.requested))
	}
	if st.Hash == "" || st.State != EngineStateReady {
		t.Fatalf("status = %+v, want ready with hash", st)
	}
}

type fakeListeners struct {
	status map[int64]domain.ListenerStatus
}

func (f *fakeListeners) Sync(ctx context.Context, entries []domain.Entry) (map[int64]domain.ListenerStatus, error) {
	return f.status, nil
}
func (f *fakeListeners) Status() map[int64]domain.ListenerStatus { return f.status }
func (f *fakeListeners) Close(ctx context.Context) error         { return nil }

type fakeDetailSource struct {
	details map[int64]ListenerDetail
}

func (f fakeDetailSource) ListenerDetail(id int64) (ListenerDetail, bool) {
	d, ok := f.details[id]
	return d, ok
}

func TestListenerDetailCodeSurfaced(t *testing.T) {
	store := newMemStore()
	store.entries = []domain.Entry{{ID: 3, Name: "p3", ListenHost: "127.0.0.1", Port: 18083, Strategy: domain.StrategyRotate}}
	listeners := &fakeListeners{status: map[int64]domain.ListenerStatus{
		3: {State: domain.ListenerError, Error: "address already in use"},
	}}
	clock := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	a, err := New(Deps{
		Clock:     clock,
		Store:     store,
		Listeners: listeners,
		ListenerDetails: fakeDetailSource{details: map[int64]ListenerDetail{
			3: {Code: "port_in_use", Addr: "127.0.0.1:18083"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	statuses := a.ListenerStatuses()
	if statuses[3].Code != "port_in_use" || statuses[3].Addr != "127.0.0.1:18083" {
		t.Fatalf("ListenerStatuses lost detail: %+v", statuses[3])
	}
	if listeners.status[3].Code != "" {
		t.Fatalf("manager map mutated: %+v", listeners.status[3])
	}
	entries, err := a.Entries.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if entries[0].Listener.Code != "port_in_use" || entries[0].Listener.Addr != "127.0.0.1:18083" {
		t.Fatalf("entry listener detail not overlaid: %+v", entries[0].Listener)
	}
}
