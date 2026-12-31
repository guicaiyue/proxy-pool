package httpapi

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// fakeStore is an in-memory app.Store used by httpapi unit tests. It embeds
// app.Store so methods a test does not exercise stay unimplemented (the embed
// is nil and would panic if called).
type fakeStore struct {
	app.Store

	mu sync.Mutex

	settings    domain.Settings
	settingsRev int

	sources   map[int64]*fakeSource
	sourceSeq int64
	runs      map[int64][]domain.SourceRun
	runSeq    int64

	nodes    map[domain.NodeKey]*fakeNode
	health   map[domain.NodeKey]domain.Health
	profiles map[domain.NodeKey]domain.NodeProfile

	entries    map[int64]*fakeEntry
	entrySeq   int64
	categories map[int64]*fakeCategory
	catSeq     int64

	accounts   map[int64]map[int64]*fakeAccount
	accountSeq int64

	nodeAccessLandings map[domain.NodeKey]*fakeNodeAccessLanding
	nodeAccessPaths    map[domain.NodeKey][]domain.NodeAccessPath
	nodeAccessHealth   map[domain.NodeKey]domain.PathHealthIndex

	zones []domain.Zone

	ops   map[string]*domain.Operation
	opSeq int64

	events   []domain.Event
	eventSeq int64

	logs   []domain.LogEntry
	logSeq int64
}

type fakeSource struct {
	src domain.Source
	rev int
}

type fakeNode struct {
	node domain.Node
	cfg  domain.NodeConfig
	rev  int
}

type fakeEntry struct {
	entry domain.Entry
	rev   int
}

type fakeCategory struct {
	category domain.EntryCategory
	rev      int
}

type fakeAccount struct {
	account  domain.Account
	password string
	rev      int
}

type fakeNodeAccessLanding struct {
	landing domain.NodeAccessLanding
	health  domain.Health
	rev     int
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		settings:           domain.DefaultSettings(),
		sources:            make(map[int64]*fakeSource),
		runs:               make(map[int64][]domain.SourceRun),
		nodes:              make(map[domain.NodeKey]*fakeNode),
		health:             make(map[domain.NodeKey]domain.Health),
		profiles:           make(map[domain.NodeKey]domain.NodeProfile),
		entries:            make(map[int64]*fakeEntry),
		categories:         map[int64]*fakeCategory{1: {category: domain.EntryCategory{ID: 1, Name: domain.SystemCategoryLowLatencyName, System: true}, rev: 1}},
		catSeq:             1,
		accounts:           make(map[int64]map[int64]*fakeAccount),
		nodeAccessLandings: make(map[domain.NodeKey]*fakeNodeAccessLanding),
		nodeAccessPaths:    make(map[domain.NodeKey][]domain.NodeAccessPath),
		nodeAccessHealth:   make(map[domain.NodeKey]domain.PathHealthIndex),
		ops:                make(map[string]*domain.Operation),
	}
}

func (f *fakeStore) revString(prefix string, n int) string { return fmt.Sprintf("%s%d", prefix, n) }

// ---- settings ----

func (f *fakeStore) GetSettings(context.Context) (domain.Settings, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := f.settings
	st.Revision = f.revString("set_", f.settingsRev+1)
	return st, nil
}

func (f *fakeStore) UpdateSettings(_ context.Context, expectRevision string, mutate func(*domain.Settings) error) (domain.Settings, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur := f.revString("set_", f.settingsRev+1)
	if expectRevision != cur {
		return domain.Settings{}, &domain.PreconditionError{Revision: cur}
	}
	next := f.settings
	if err := mutate(&next); err != nil {
		return domain.Settings{}, err
	}
	f.settings = next
	f.settingsRev++
	next.Revision = f.revString("set_", f.settingsRev+1)
	return next, nil
}

// ---- sources ----

func (f *fakeStore) ListSources(context.Context) ([]domain.Source, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.Source, 0, len(f.sources))
	for _, s := range f.sources {
		src := s.src
		src.Revision = f.revString("src", s.rev)
		out = append(out, src)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (f *fakeStore) GetSource(_ context.Context, id int64) (domain.Source, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sources[id]
	if !ok {
		return domain.Source{}, domain.ErrNotFound
	}
	src := s.src
	src.Revision = f.revString("src", s.rev)
	return src, nil
}

func (f *fakeStore) CreateSource(_ context.Context, src domain.Source) (domain.Source, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.sources {
		if s.src.Name == src.Name {
			return domain.Source{}, fmt.Errorf("%w: duplicate source", domain.ErrConflict)
		}
	}
	f.sourceSeq++
	src.ID = f.sourceSeq
	rec := &fakeSource{src: src, rev: 1}
	f.sources[src.ID] = rec
	src.Revision = f.revString("src", rec.rev)
	return src, nil
}

func (f *fakeStore) UpdateSource(_ context.Context, id int64, expectRevision string, mutate func(*domain.Source) error) (domain.Source, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.sources[id]
	if !ok {
		return domain.Source{}, domain.ErrNotFound
	}
	cur := f.revString("src", rec.rev)
	if expectRevision != cur {
		return domain.Source{}, &domain.PreconditionError{Revision: cur}
	}
	next := rec.src
	if err := mutate(&next); err != nil {
		return domain.Source{}, err
	}
	rec.src = next
	rec.rev++
	next.Revision = f.revString("src", rec.rev)
	return next, nil
}

func (f *fakeStore) DeleteSource(_ context.Context, id int64, expectRevision string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.sources[id]
	if !ok {
		return domain.ErrNotFound
	}
	cur := f.revString("src", rec.rev)
	if expectRevision != "" && expectRevision != cur {
		return &domain.PreconditionError{Revision: cur}
	}
	delete(f.sources, id)
	return nil
}

func (f *fakeStore) GetSourceHeaders(context.Context, int64) (map[string]string, error) {
	return map[string]string{}, nil
}

func (f *fakeStore) ListSourceRuns(_ context.Context, sourceID int64, limit int) ([]domain.SourceRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.sources[sourceID]; !ok {
		return nil, domain.ErrNotFound
	}
	runs := append([]domain.SourceRun(nil), f.runs[sourceID]...)
	sort.Slice(runs, func(i, j int) bool { return runs[i].ID > runs[j].ID })
	if limit > 0 && len(runs) > limit {
		runs = runs[:limit]
	}
	return runs, nil
}

func (f *fakeStore) GetSourceRun(_ context.Context, sourceID, runID int64) (domain.SourceRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, run := range f.runs[sourceID] {
		if run.ID == runID {
			return run, nil
		}
	}
	return domain.SourceRun{}, domain.ErrNotFound
}

func (f *fakeStore) CreateSourceRun(_ context.Context, run domain.SourceRun) (domain.SourceRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runSeq++
	run.ID = f.runSeq
	f.runs[run.SourceID] = append(f.runs[run.SourceID], run)
	return run, nil
}

func (f *fakeStore) UpdateSourceRun(_ context.Context, sourceID, runID int64, mutate func(*domain.SourceRun) error) (domain.SourceRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.runs[sourceID] {
		if f.runs[sourceID][i].ID == runID {
			run := f.runs[sourceID][i]
			if err := mutate(&run); err != nil {
				return domain.SourceRun{}, err
			}
			f.runs[sourceID][i] = run
			return run, nil
		}
	}
	return domain.SourceRun{}, domain.ErrNotFound
}

func (f *fakeStore) ApplySourceRun(_ context.Context, sourceID, runID int64) (app.SourceApplyResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, run := range f.runs[sourceID] {
		if run.ID == runID {
			return app.SourceApplyResult{NodeCount: run.NodeCount}, nil
		}
	}
	return app.SourceApplyResult{}, domain.ErrNotFound
}

func (f *fakeStore) SourceNodeRecords(context.Context, int64) ([]domain.NodeRecord, error) {
	return nil, nil
}

// ---- nodes ----

func (f *fakeStore) ListNodes(_ context.Context, filter app.NodeFilter, page app.Page) ([]domain.Node, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	all := make([]domain.Node, 0, len(f.nodes))
	for k, rec := range f.nodes {
		n := rec.node
		n.Health = f.health[k]
		if p, ok := f.profiles[k]; ok {
			pp := p
			n.Profile = &pp
		}
		if filter.Disabled != nil && n.Disabled != *filter.Disabled {
			continue
		}
		all = append(all, n)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Key < all[j].Key })
	start := 0
	if page.Cursor != "" {
		for i, n := range all {
			if string(n.Key) > page.Cursor {
				start = i
				break
			}
			start = i + 1
		}
	}
	limit := page.Limit
	if limit <= 0 {
		limit = 50
	}
	end := start + limit
	var next string
	if end < len(all) {
		next = string(all[end-1].Key)
	} else {
		end = len(all)
	}
	return all[start:end], next, nil
}

func (f *fakeStore) GetNode(_ context.Context, key domain.NodeKey) (domain.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.nodes[key]
	if !ok {
		return domain.Node{}, domain.ErrNotFound
	}
	n := rec.node
	n.Health = f.health[key]
	return n, nil
}

func (f *fakeStore) UpdateNode(_ context.Context, key domain.NodeKey, mutate func(*domain.Node) error) (domain.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.nodes[key]
	if !ok {
		return domain.Node{}, domain.ErrNotFound
	}
	n := rec.node
	if err := mutate(&n); err != nil {
		return domain.Node{}, err
	}
	rec.rev++
	n.Revision = f.revString("nd", rec.rev)
	rec.node = n
	return n, nil
}

func (f *fakeStore) UpdateNodesBulk(_ context.Context, keys []domain.NodeKey, mutate func(*domain.Node)) ([]domain.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.Node, 0, len(keys))
	for _, k := range keys {
		rec, ok := f.nodes[k]
		if !ok {
			return nil, domain.ErrNotFound
		}
		n := rec.node
		mutate(&n)
		rec.rev++
		n.Revision = f.revString("nd", rec.rev)
		rec.node = n
		out = append(out, n)
	}
	return out, nil
}

func (f *fakeStore) ListNodeConfigs(context.Context) ([]domain.NodeConfig, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.NodeConfig, 0, len(f.nodes))
	for _, rec := range f.nodes {
		out = append(out, rec.cfg)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (f *fakeStore) GetNodeConfig(_ context.Context, key domain.NodeKey) (domain.NodeConfig, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.nodes[key]
	if !ok {
		return domain.NodeConfig{}, domain.ErrNotFound
	}
	return rec.cfg, nil
}

func (f *fakeStore) GetHealthIndex(context.Context) (domain.HealthIndex, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(domain.HealthIndex, len(f.health))
	for k, v := range f.health {
		out[k] = v
	}
	return out, nil
}

func (f *fakeStore) UpdateNodeHealth(_ context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.nodes[key]; !ok {
		return domain.Health{}, domain.ErrNotFound
	}
	h := f.health[key]
	if err := mutate(&h); err != nil {
		return domain.Health{}, err
	}
	f.health[key] = h
	return h, nil
}

func (f *fakeStore) GetNodeProfile(_ context.Context, key domain.NodeKey) (domain.NodeProfile, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.nodes[key]; !ok {
		return domain.NodeProfile{}, false, domain.ErrNotFound
	}
	p, ok := f.profiles[key]
	return p, ok, nil
}

func (f *fakeStore) PutNodeProfile(_ context.Context, key domain.NodeKey, profile domain.NodeProfile) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.nodes[key]; !ok {
		return domain.ErrNotFound
	}
	f.profiles[key] = profile
	return nil
}

// ---- entries ----

func (f *fakeStore) ListEntries(context.Context) ([]domain.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.Entry, 0, len(f.entries))
	for _, rec := range f.entries {
		e := rec.entry
		e.Revision = f.revString("ent", rec.rev)
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (f *fakeStore) GetEntry(_ context.Context, id int64) (domain.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.entries[id]
	if !ok {
		return domain.Entry{}, domain.ErrNotFound
	}
	e := rec.entry
	e.Revision = f.revString("ent", rec.rev)
	return e, nil
}

func (f *fakeStore) CreateEntry(_ context.Context, entry domain.Entry) (domain.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entrySeq++
	entry.ID = f.entrySeq
	rec := &fakeEntry{entry: entry, rev: 1}
	f.entries[entry.ID] = rec
	entry.Revision = f.revString("ent", rec.rev)
	return entry, nil
}

func (f *fakeStore) UpdateEntry(_ context.Context, id int64, expectRevision string, mutate func(*domain.Entry) error) (domain.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.entries[id]
	if !ok {
		return domain.Entry{}, domain.ErrNotFound
	}
	cur := f.revString("ent", rec.rev)
	if expectRevision != cur {
		return domain.Entry{}, &domain.PreconditionError{Revision: cur}
	}
	e := rec.entry
	if err := mutate(&e); err != nil {
		return domain.Entry{}, err
	}
	rec.entry = e
	rec.rev++
	e.Revision = f.revString("ent", rec.rev)
	return e, nil
}

func (f *fakeStore) DeleteEntry(_ context.Context, id int64, expectRevision string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.entries[id]
	if !ok {
		return domain.ErrNotFound
	}
	cur := f.revString("ent", rec.rev)
	if expectRevision != "" && expectRevision != cur {
		return &domain.PreconditionError{Revision: cur}
	}
	delete(f.entries, id)
	delete(f.accounts, id)
	return nil
}

func (f *fakeStore) SetEntryListenerStatus(_ context.Context, entryID int64, status domain.ListenerStatus) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rec, ok := f.entries[entryID]; ok {
		rec.entry.Listener = status
	}
	return nil
}

// ---- entry categories ----

func (f *fakeStore) ListEntryCategories(context.Context) ([]domain.EntryCategory, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.EntryCategory, 0, len(f.categories))
	for _, rec := range f.categories {
		c := rec.category
		c.Revision = f.revString("cat", rec.rev)
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].System != out[j].System {
			return out[i].System
		}
		if out[i].SortOrder != out[j].SortOrder {
			return out[i].SortOrder < out[j].SortOrder
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (f *fakeStore) GetEntryCategory(_ context.Context, id int64) (domain.EntryCategory, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.categories[id]
	if !ok {
		return domain.EntryCategory{}, domain.ErrNotFound
	}
	c := rec.category
	c.Revision = f.revString("cat", rec.rev)
	return c, nil
}

func (f *fakeStore) CreateEntryCategory(_ context.Context, category domain.EntryCategory) (domain.EntryCategory, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rec := range f.categories {
		if rec.category.Name == category.Name {
			return domain.EntryCategory{}, domain.ErrConflict
		}
	}
	f.catSeq++
	category.ID = f.catSeq
	rec := &fakeCategory{category: category, rev: 1}
	f.categories[category.ID] = rec
	category.Revision = f.revString("cat", rec.rev)
	return category, nil
}

func (f *fakeStore) UpdateEntryCategory(_ context.Context, id int64, expectRevision string, mutate func(*domain.EntryCategory) error) (domain.EntryCategory, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.categories[id]
	if !ok {
		return domain.EntryCategory{}, domain.ErrNotFound
	}
	cur := f.revString("cat", rec.rev)
	if expectRevision != cur {
		return domain.EntryCategory{}, &domain.PreconditionError{Revision: cur}
	}
	c := rec.category
	if err := mutate(&c); err != nil {
		return domain.EntryCategory{}, err
	}
	rec.category = c
	rec.rev++
	c.Revision = f.revString("cat", rec.rev)
	return c, nil
}

func (f *fakeStore) DeleteEntryCategory(_ context.Context, id int64, expectRevision string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.categories[id]
	if !ok {
		return domain.ErrNotFound
	}
	if rec.category.System {
		return domain.ErrSystemCategory
	}
	cur := f.revString("cat", rec.rev)
	if expectRevision != "" && expectRevision != cur {
		return &domain.PreconditionError{Revision: cur}
	}
	delete(f.categories, id)
	for _, entryRec := range f.entries {
		if entryRec.entry.CategoryID != nil && *entryRec.entry.CategoryID == id {
			entryRec.entry.CategoryID = nil
		}
	}
	return nil
}

// ---- accounts ----

func (f *fakeStore) ListAccounts(_ context.Context, entryID int64) ([]domain.Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.entries[entryID]; !ok {
		return nil, domain.ErrNotFound
	}
	out := make([]domain.Account, 0, len(f.accounts[entryID]))
	for _, rec := range f.accounts[entryID] {
		a := rec.account
		a.Revision = f.revString("acc", rec.rev)
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (f *fakeStore) GetAccount(_ context.Context, entryID, id int64) (domain.Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.accounts[entryID][id]
	if !ok {
		return domain.Account{}, domain.ErrNotFound
	}
	a := rec.account
	a.Revision = f.revString("acc", rec.rev)
	return a, nil
}

func (f *fakeStore) CreateAccount(_ context.Context, account domain.Account, password string) (domain.Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.entries[account.EntryID]; !ok {
		return domain.Account{}, domain.ErrNotFound
	}
	for _, rec := range f.accounts[account.EntryID] {
		if rec.account.Username == account.Username {
			return domain.Account{}, fmt.Errorf("%w: duplicate username", domain.ErrConflict)
		}
	}
	f.accountSeq++
	account.ID = f.accountSeq
	if f.accounts[account.EntryID] == nil {
		f.accounts[account.EntryID] = make(map[int64]*fakeAccount)
	}
	rec := &fakeAccount{account: account, password: password, rev: 1}
	f.accounts[account.EntryID][account.ID] = rec
	account.Revision = f.revString("acc", rec.rev)
	return account, nil
}

func (f *fakeStore) UpdateAccount(_ context.Context, entryID, id int64, expectRevision string, mutate func(*domain.Account) error) (domain.Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.accounts[entryID][id]
	if !ok {
		return domain.Account{}, domain.ErrNotFound
	}
	cur := f.revString("acc", rec.rev)
	if expectRevision != cur {
		return domain.Account{}, &domain.PreconditionError{Revision: cur}
	}
	a := rec.account
	if err := mutate(&a); err != nil {
		return domain.Account{}, err
	}
	rec.account = a
	rec.rev++
	a.Revision = f.revString("acc", rec.rev)
	return a, nil
}

func (f *fakeStore) DeleteAccount(_ context.Context, entryID, id int64, expectRevision string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.accounts[entryID][id]
	if !ok {
		return domain.ErrNotFound
	}
	cur := f.revString("acc", rec.rev)
	if expectRevision != "" && expectRevision != cur {
		return &domain.PreconditionError{Revision: cur}
	}
	delete(f.accounts[entryID], id)
	return nil
}

func (f *fakeStore) SetAccountPassword(_ context.Context, entryID, id int64, password string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.accounts[entryID][id]
	if !ok {
		return domain.ErrNotFound
	}
	rec.password = password
	return nil
}

func (f *fakeStore) RevealAccountPassword(_ context.Context, entryID, id int64) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.accounts[entryID][id]
	if !ok {
		return "", domain.ErrNotFound
	}
	return rec.password, nil
}

// ---- node access landings and paths ----

func nodeAccessLandingView(rec *fakeNodeAccessLanding) domain.NodeAccessLanding {
	l := rec.landing
	l.Revision = strconv.FormatInt(int64(rec.rev), 10)
	l.Hops = append([]domain.NodeKey(nil), l.Hops...)
	if l.Hops == nil {
		l.Hops = []domain.NodeKey{}
	}
	l.Health = rec.health
	if l.Health.State == "" {
		l.Health = domain.Health{State: domain.HealthUnknown}
	}
	l.Paths = nil
	return l
}

func normalizeFakeNodeAccessPaths(landing domain.NodeKey, paths []domain.NodeAccessPath) ([]domain.NodeAccessPath, error) {
	normalized := make([]domain.NodeAccessPath, len(paths))
	seenTag := make(map[string]struct{}, len(paths))
	for i, p := range paths {
		if p.LandingNodeKey != "" && p.LandingNodeKey != landing {
			return nil, fmt.Errorf("%w: path landing_node_key %q does not match landing %q", domain.ErrInvalid, p.LandingNodeKey, landing)
		}
		if err := domain.ValidateNodeAccessPath(landing, p.RelayNodeKey, p.Tag, p.Hops); err != nil {
			return nil, err
		}
		if _, dup := seenTag[p.Tag]; dup {
			return nil, fmt.Errorf("%w: duplicate path tag %q", domain.ErrInvalid, p.Tag)
		}
		seenTag[p.Tag] = struct{}{}
		p.LandingNodeKey = landing
		p.Active = true
		p.Hops = append([]domain.NodeKey(nil), p.Hops...)
		p.Health = domain.NodeAccessPathHealth{}
		normalized[i] = p
	}
	return normalized, nil
}

func normalizeFakeNodeAccessPathHealth(health domain.NodeAccessPathHealth) (domain.NodeAccessPathHealth, error) {
	if health.State == "" {
		health.State = domain.HealthUnknown
	}
	if !health.State.Valid() {
		return domain.NodeAccessPathHealth{}, fmt.Errorf("%w: invalid path health state %q", domain.ErrInvalid, health.State)
	}
	return health, nil
}

func nodeAccessPathHealthOrUnknown(health domain.PathHealthIndex, tag string) domain.NodeAccessPathHealth {
	if h, ok := health[tag]; ok {
		return h
	}
	return domain.NodeAccessPathHealth{State: domain.HealthUnknown}
}

// checkActiveNodeAccessPathLocked mirrors the production guard: the tag must
// belong to an active path of the landing whose hops terminal tag matches.
func (f *fakeStore) checkActiveNodeAccessPathLocked(landing domain.NodeKey, tag string) error {
	for _, p := range f.nodeAccessPaths[landing] {
		if !p.Active || p.Tag != tag {
			continue
		}
		if domain.PathTerminalTag(p.Hops) != tag {
			return fmt.Errorf("%w: path tag %q does not match hops", domain.ErrInvalid, tag)
		}
		return nil
	}
	return fmt.Errorf("%w: path %q is not active for landing %q", domain.ErrNotFound, tag, landing)
}

func (f *fakeStore) putNodeAccessPathHealthLocked(landing domain.NodeKey, tag string, health domain.NodeAccessPathHealth) {
	if f.nodeAccessHealth[landing] == nil {
		f.nodeAccessHealth[landing] = domain.PathHealthIndex{}
	}
	f.nodeAccessHealth[landing][tag] = health
}

func (f *fakeStore) ListNodeAccessLandings(context.Context) ([]domain.NodeAccessLanding, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.NodeAccessLanding, 0, len(f.nodeAccessLandings))
	for _, rec := range f.nodeAccessLandings {
		out = append(out, nodeAccessLandingView(rec))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LandingNodeKey < out[j].LandingNodeKey })
	return out, nil
}

func (f *fakeStore) GetNodeAccessLanding(_ context.Context, landing domain.NodeKey) (domain.NodeAccessLanding, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.nodeAccessLandings[landing]
	if !ok {
		return domain.NodeAccessLanding{}, domain.ErrNotFound
	}
	return nodeAccessLandingView(rec), nil
}

func (f *fakeStore) CreateNodeAccessLandingWithPaths(_ context.Context, landing domain.NodeAccessLanding, now time.Time, build func(domain.NodeAccessLanding) []domain.NodeAccessPath) (domain.NodeAccessLanding, error) {
	if now.IsZero() {
		return domain.NodeAccessLanding{}, fmt.Errorf("%w: paths refresh time must not be zero", domain.ErrInvalid)
	}
	landing = landing.Normalize()
	if err := landing.Validate(); err != nil {
		return domain.NodeAccessLanding{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.nodeAccessLandings[landing.LandingNodeKey]; exists {
		return domain.NodeAccessLanding{}, domain.ErrConflict
	}
	landing.Revision = "1"
	landing.CreatedAt = now
	landing.UpdatedAt = now
	landing.Health = domain.Health{State: domain.HealthUnknown}
	rec := &fakeNodeAccessLanding{landing: landing, health: domain.Health{State: domain.HealthUnknown}, rev: 1}
	paths := []domain.NodeAccessPath{}
	if build != nil {
		paths = build(nodeAccessLandingView(rec))
	}
	normalized, err := normalizeFakeNodeAccessPaths(landing.LandingNodeKey, paths)
	if err != nil {
		return domain.NodeAccessLanding{}, err
	}
	f.nodeAccessLandings[landing.LandingNodeKey] = rec
	refreshedAt := now
	if _, err := f.replaceNodeAccessPathsLocked(landing.LandingNodeKey, normalized, &refreshedAt, now); err != nil {
		delete(f.nodeAccessLandings, landing.LandingNodeKey)
		delete(f.nodeAccessPaths, landing.LandingNodeKey)
		delete(f.nodeAccessHealth, landing.LandingNodeKey)
		return domain.NodeAccessLanding{}, err
	}
	return nodeAccessLandingView(rec), nil
}

func (f *fakeStore) ReplaceNodeAccessPaths(_ context.Context, landing domain.NodeKey, expectRevision string, paths []domain.NodeAccessPath, refreshedAt *time.Time) (bool, error) {
	normalized, err := normalizeFakeNodeAccessPaths(landing, paths)
	if err != nil {
		return false, err
	}
	if refreshedAt != nil && refreshedAt.IsZero() {
		return false, fmt.Errorf("%w: paths refresh time must not be zero", domain.ErrInvalid)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.nodeAccessLandings[landing]
	if !ok {
		return false, domain.ErrNotFound
	}
	cur := strconv.FormatInt(int64(rec.rev), 10)
	if cur != expectRevision {
		return false, &domain.PreconditionError{Revision: cur}
	}
	return f.replaceNodeAccessPathsLocked(landing, normalized, refreshedAt, time.Now().UTC())
}

// replaceNodeAccessPathsLocked reconciles the active path set of one landing:
// incoming paths are upserted with active=true, previously active tags absent
// from paths are soft-disabled keeping their health rows, and revision is never
// bumped. It returns whether the active tag set changed.
func (f *fakeStore) replaceNodeAccessPathsLocked(landing domain.NodeKey, paths []domain.NodeAccessPath, refreshedAt *time.Time, now time.Time) (bool, error) {
	rec, ok := f.nodeAccessLandings[landing]
	if !ok {
		return false, domain.ErrNotFound
	}
	old := f.nodeAccessPaths[landing]
	oldTags := make([]string, 0, len(old))
	oldByTag := make(map[string]domain.NodeAccessPath, len(old))
	for _, p := range old {
		oldByTag[p.Tag] = p
		if p.Active {
			oldTags = append(oldTags, p.Tag)
		}
	}
	newTags := make(map[string]bool, len(paths))
	for _, p := range paths {
		newTags[p.Tag] = true
	}
	changed := len(oldTags) != len(newTags)
	if !changed {
		for _, tag := range oldTags {
			if !newTags[tag] {
				changed = true
				break
			}
		}
	}

	byTag := make(map[string]domain.NodeAccessPath, len(old)+len(paths))
	for _, p := range old {
		if newTags[p.Tag] {
			continue
		}
		if p.Active {
			p.Active = false
			p.UpdatedAt = now
		}
		byTag[p.Tag] = p
	}
	for _, p := range paths {
		p.Active = true
		if prev, ok := oldByTag[p.Tag]; ok {
			p.CreatedAt = prev.CreatedAt
		} else {
			p.CreatedAt = now
		}
		p.UpdatedAt = now
		p.Health = domain.NodeAccessPathHealth{}
		byTag[p.Tag] = p
	}
	next := make([]domain.NodeAccessPath, 0, len(byTag))
	for _, p := range byTag {
		next = append(next, p)
	}
	sort.Slice(next, func(i, j int) bool { return next[i].Tag < next[j].Tag })
	f.nodeAccessPaths[landing] = next
	if refreshedAt != nil {
		v := *refreshedAt
		rec.landing.PathsUpdatedAt = &v
		rec.landing.UpdatedAt = now
	}
	return changed, nil
}

func (f *fakeStore) DeleteNodeAccessLanding(_ context.Context, landing domain.NodeKey, expectRevision string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.nodeAccessLandings[landing]
	if !ok {
		return domain.ErrNotFound
	}
	cur := strconv.FormatInt(int64(rec.rev), 10)
	if cur != expectRevision {
		return &domain.PreconditionError{Revision: cur}
	}
	delete(f.nodeAccessLandings, landing)
	delete(f.nodeAccessPaths, landing)
	delete(f.nodeAccessHealth, landing)
	return nil
}

func (f *fakeStore) SetNodeAccessLandingHealth(_ context.Context, landing domain.NodeKey, health domain.Health) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.nodeAccessLandings[landing]
	if !ok {
		return domain.ErrNotFound
	}
	if health.State == "" {
		health.State = domain.HealthUnknown
	}
	rec.health = health
	return nil
}

func (f *fakeStore) ListNodeAccessPaths(_ context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.nodeAccessLandings[landing]; !ok {
		return nil, domain.ErrNotFound
	}
	health := f.nodeAccessHealth[landing]
	out := make([]domain.NodeAccessPath, 0, len(f.nodeAccessPaths[landing]))
	for _, p := range f.nodeAccessPaths[landing] {
		if !p.Active {
			continue
		}
		cp := p
		cp.Hops = append([]domain.NodeKey(nil), p.Hops...)
		cp.Health = nodeAccessPathHealthOrUnknown(health, p.Tag)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Tag < out[j].Tag })
	return out, nil
}

func (f *fakeStore) ListAllNodeAccessPaths(context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[domain.NodeKey][]domain.NodeAccessPath)
	for landing := range f.nodeAccessPaths {
		health := f.nodeAccessHealth[landing]
		paths := make([]domain.NodeAccessPath, 0)
		for _, p := range f.nodeAccessPaths[landing] {
			if !p.Active {
				continue
			}
			cp := p
			cp.Hops = append([]domain.NodeKey(nil), p.Hops...)
			cp.Health = nodeAccessPathHealthOrUnknown(health, p.Tag)
			paths = append(paths, cp)
		}
		if len(paths) == 0 {
			continue
		}
		sort.Slice(paths, func(i, j int) bool { return paths[i].Tag < paths[j].Tag })
		out[landing] = paths
	}
	return out, nil
}

func (f *fakeStore) GetNodeAccessPathHealth(_ context.Context, landing domain.NodeKey) (domain.PathHealthIndex, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.nodeAccessLandings[landing]; !ok {
		return nil, domain.ErrNotFound
	}
	health := f.nodeAccessHealth[landing]
	out := domain.PathHealthIndex{}
	for _, p := range f.nodeAccessPaths[landing] {
		if !p.Active {
			continue
		}
		if h, ok := health[p.Tag]; ok {
			out[p.Tag] = h
		}
	}
	return out, nil
}

func (f *fakeStore) SetNodeAccessPathHealth(_ context.Context, landing domain.NodeKey, tag string, health domain.NodeAccessPathHealth) error {
	if strings.TrimSpace(tag) == "" {
		return fmt.Errorf("%w: path tag is required", domain.ErrInvalid)
	}
	normalized, err := normalizeFakeNodeAccessPathHealth(health)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.nodeAccessLandings[landing]; !ok {
		return domain.ErrNotFound
	}
	if err := f.checkActiveNodeAccessPathLocked(landing, tag); err != nil {
		return err
	}
	f.putNodeAccessPathHealthLocked(landing, tag, normalized)
	return nil
}

func (f *fakeStore) SetNodeAccessPathHealthBatch(_ context.Context, landing domain.NodeKey, health map[string]domain.NodeAccessPathHealth) error {
	if strings.TrimSpace(string(landing)) == "" {
		return fmt.Errorf("%w: landing_node_key is required", domain.ErrInvalid)
	}
	normalized := make(map[string]domain.NodeAccessPathHealth, len(health))
	for tag, h := range health {
		if strings.TrimSpace(tag) == "" {
			return fmt.Errorf("%w: path tag is required", domain.ErrInvalid)
		}
		nh, err := normalizeFakeNodeAccessPathHealth(h)
		if err != nil {
			return err
		}
		normalized[tag] = nh
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.nodeAccessLandings[landing]; !ok {
		return domain.ErrNotFound
	}
	tags := make([]string, 0, len(normalized))
	for tag := range normalized {
		tags = append(tags, tag)
	}
	sort.Strings(tags)
	for _, tag := range tags {
		if err := f.checkActiveNodeAccessPathLocked(landing, tag); err != nil {
			return err
		}
	}
	for tag, h := range normalized {
		f.putNodeAccessPathHealthLocked(landing, tag, h)
	}
	return nil
}

// ---- zones ----

func (f *fakeStore) ListZones(context.Context) ([]domain.Zone, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := append([]domain.Zone(nil), f.zones...)
	sort.Slice(out, func(i, j int) bool { return out[i].Country < out[j].Country })
	return out, nil
}

func (f *fakeStore) PutZones(_ context.Context, zones []domain.Zone) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.zones = append([]domain.Zone(nil), zones...)
	return nil
}

// ---- operations ----

func (f *fakeStore) CreateOperation(_ context.Context, op domain.Operation) (domain.Operation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if op.ID == "" {
		f.opSeq++
		op.ID = fmt.Sprintf("op_%04d", f.opSeq)
	}
	cp := cloneOperation(op)
	f.ops[op.ID] = &cp
	return op, nil
}

func cloneOperation(op domain.Operation) domain.Operation {
	cp := op
	if op.StartedAt != nil {
		t := *op.StartedAt
		cp.StartedAt = &t
	}
	if op.FinishedAt != nil {
		t := *op.FinishedAt
		cp.FinishedAt = &t
	}
	if op.Error != nil {
		e := *op.Error
		cp.Error = &e
	}
	return cp
}

func (f *fakeStore) GetOperation(_ context.Context, id string) (domain.Operation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	op, ok := f.ops[id]
	if !ok {
		return domain.Operation{}, domain.ErrNotFound
	}
	return cloneOperation(*op), nil
}

func (f *fakeStore) UpdateOperation(_ context.Context, id string, mutate func(*domain.Operation) error) (domain.Operation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	op, ok := f.ops[id]
	if !ok {
		return domain.Operation{}, domain.ErrNotFound
	}
	cp := cloneOperation(*op)
	if err := mutate(&cp); err != nil {
		return domain.Operation{}, err
	}
	*op = cp
	return cloneOperation(cp), nil
}

func (f *fakeStore) ListOperations(_ context.Context, filter app.OperationFilter, page app.Page) ([]domain.Operation, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	all := make([]domain.Operation, 0, len(f.ops))
	for _, op := range f.ops {
		if filter.State != "" && op.State != filter.State {
			continue
		}
		if filter.Kind != "" && op.Kind != filter.Kind {
			continue
		}
		all = append(all, cloneOperation(*op))
	}
	sort.Slice(all, func(i, j int) bool {
		if !all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].CreatedAt.After(all[j].CreatedAt)
		}
		return all[i].ID > all[j].ID
	})
	offset := 0
	if page.Cursor != "" {
		n, err := strconv.Atoi(page.Cursor)
		if err != nil || n < 0 {
			return nil, "", fmt.Errorf("%w: invalid cursor", domain.ErrInvalid)
		}
		offset = n
	}
	limit := page.Limit
	if limit <= 0 {
		limit = 50
	}
	if offset > len(all) {
		offset = len(all)
	}
	end := offset + limit
	next := ""
	if end < len(all) {
		next = strconv.Itoa(end)
	} else {
		end = len(all)
	}
	return all[offset:end], next, nil
}

func (f *fakeStore) FindOperationByIdempotencyKey(_ context.Context, key string) (domain.Operation, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if key == "" {
		return domain.Operation{}, false, nil
	}
	for _, op := range f.ops {
		if op.IdempotencyKey == key {
			return cloneOperation(*op), true, nil
		}
	}
	return domain.Operation{}, false, nil
}

// ---- events and logs ----

func (f *fakeStore) AppendEvent(_ context.Context, evt domain.Event) (domain.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.eventSeq++
	evt.Seq = f.eventSeq
	if evt.Data == nil {
		evt.Data = map[string]any{}
	}
	if evt.At.IsZero() {
		evt.At = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	f.events = append(f.events, evt)
	return evt, nil
}

func (f *fakeStore) ListEvents(_ context.Context, afterSeq int64, limit int) ([]domain.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if limit <= 0 {
		limit = 50
	}
	out := make([]domain.Event, 0)
	for _, e := range f.events {
		if e.Seq <= afterSeq {
			continue
		}
		out = append(out, e)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

func (f *fakeStore) LatestEventSeq(context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.eventSeq, nil
}

func (f *fakeStore) AppendLog(_ context.Context, entry domain.LogEntry) (domain.LogEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logSeq++
	entry.Seq = f.logSeq
	if entry.At.IsZero() {
		entry.At = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	f.logs = append(f.logs, entry)
	return entry, nil
}

func (f *fakeStore) ListLogs(_ context.Context, after int64, limit int, level string) ([]domain.LogEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if limit <= 0 {
		limit = 50
	}
	out := make([]domain.LogEntry, 0)
	for _, l := range f.logs {
		if l.Seq <= after {
			continue
		}
		if level != "" && l.Level != level {
			continue
		}
		out = append(out, l)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// seedNode inserts a node into the fake store (test helper).
func (f *fakeStore) seedNode(n domain.Node) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n.Revision = "nd1"
	f.nodes[n.Key] = &fakeNode{
		node: n,
		cfg: domain.NodeConfig{
			Key: n.Key, Name: n.Name, Protocol: n.Protocol, Server: n.Server, Port: n.Port,
			Transport: n.Transport, Security: n.Security, Country: n.Country, Disabled: n.Disabled, Tags: n.Tags,
		},
		rev: 1,
	}
	f.health[n.Key] = n.Health
}

// ListNodeQualityStates is not persisted by the HTTP fake; node quality
// display fields are seeded directly on the domain.Node by tests.
func (f *fakeStore) ListNodeQualityStates(context.Context) ([]domain.NodeQualityState, error) {
	return nil, nil
}
