package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// catStore is a minimal in-memory Store for entry/category tests: it implements
// only the methods the entry and category services touch.
type catStore struct {
	Store
	mu         sync.Mutex
	categories []domain.EntryCategory
	entries    []domain.Entry
	entrySeq   int64
	catSeq     int64
}

func newCatStore() *catStore {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	return &catStore{
		categories: []domain.EntryCategory{{
			ID:        1,
			Name:      domain.SystemCategoryLowLatencyName,
			System:    true,
			SortOrder: 0,
			Revision:  "1",
			CreatedAt: now,
			UpdatedAt: now,
		}},
		catSeq: 1,
	}
}

func (s *catStore) ListEntries(context.Context) ([]domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.Entry(nil), s.entries...), nil
}

func (s *catStore) GetEntry(_ context.Context, id int64) (domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.entries {
		if e.ID == id {
			return e, nil
		}
	}
	return domain.Entry{}, domain.ErrNotFound
}

func (s *catStore) CreateEntry(_ context.Context, entry domain.Entry) (domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entrySeq++
	entry.ID = s.entrySeq
	entry.Revision = "1"
	s.entries = append(s.entries, entry)
	return entry, nil
}

func (s *catStore) UpdateEntry(_ context.Context, id int64, expectRevision string, mutate func(*domain.Entry) error) (domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		if s.entries[i].ID != id {
			continue
		}
		if expectRevision != s.entries[i].Revision {
			return domain.Entry{}, &domain.PreconditionError{Revision: s.entries[i].Revision}
		}
		cur := s.entries[i]
		if err := mutate(&cur); err != nil {
			return domain.Entry{}, err
		}
		cur.Revision = "2"
		s.entries[i] = cur
		return cur, nil
	}
	return domain.Entry{}, domain.ErrNotFound
}

func (s *catStore) DeleteEntry(_ context.Context, id int64, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, e := range s.entries {
		if e.ID == id {
			s.entries = append(s.entries[:i], s.entries[i+1:]...)
			return nil
		}
	}
	return domain.ErrNotFound
}

func (s *catStore) ListEntryCategories(context.Context) ([]domain.EntryCategory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.EntryCategory(nil), s.categories...), nil
}

func (s *catStore) GetEntryCategory(_ context.Context, id int64) (domain.EntryCategory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.categories {
		if c.ID == id {
			return c, nil
		}
	}
	return domain.EntryCategory{}, domain.ErrNotFound
}

func (s *catStore) CreateEntryCategory(_ context.Context, category domain.EntryCategory) (domain.EntryCategory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.categories {
		if c.Name == category.Name {
			return domain.EntryCategory{}, domain.ErrConflict
		}
	}
	s.catSeq++
	category.ID = s.catSeq
	category.Revision = "1"
	s.categories = append(s.categories, category)
	return category, nil
}

func (s *catStore) UpdateEntryCategory(_ context.Context, id int64, expectRevision string, mutate func(*domain.EntryCategory) error) (domain.EntryCategory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.categories {
		if s.categories[i].ID != id {
			continue
		}
		if expectRevision != s.categories[i].Revision {
			return domain.EntryCategory{}, &domain.PreconditionError{Revision: s.categories[i].Revision}
		}
		cur := s.categories[i]
		if err := mutate(&cur); err != nil {
			return domain.EntryCategory{}, err
		}
		cur.Revision = "2"
		s.categories[i] = cur
		return cur, nil
	}
	return domain.EntryCategory{}, domain.ErrNotFound
}

func (s *catStore) DeleteEntryCategory(_ context.Context, id int64, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, c := range s.categories {
		if c.ID != id {
			continue
		}
		if c.System {
			return domain.ErrSystemCategory
		}
		s.categories = append(s.categories[:i], s.categories[i+1:]...)
		for j := range s.entries {
			if s.entries[j].CategoryID != nil && *s.entries[j].CategoryID == id {
				s.entries[j].CategoryID = nil
			}
		}
		return nil
	}
	return domain.ErrNotFound
}

func newEntryService(t *testing.T, st Store, bindable func(host string, port int) bool) *EntryService {
	t.Helper()
	return &EntryService{
		clock:     &fixedClock{now: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)},
		store:     st,
		bindProbe: bindable,
	}
}

func TestEnsureSystemEntryCreatesOneLowLatencyPort(t *testing.T) {
	st := newCatStore()
	svc := newEntryService(t, st, func(string, int) bool { return true })
	ctx := context.Background()

	created, err := svc.EnsureSystemEntry(ctx)
	if err != nil {
		t.Fatalf("EnsureSystemEntry: %v", err)
	}
	if !created {
		t.Fatal("first EnsureSystemEntry did not create the system port")
	}
	entries, _ := st.ListEntries(ctx)
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry.CategoryID == nil || *entry.CategoryID != 1 {
		t.Fatalf("system entry category = %v, want 1", entry.CategoryID)
	}
	if entry.Port != SystemEntryPortStart {
		t.Fatalf("system entry port = %d, want %d", entry.Port, SystemEntryPortStart)
	}
	if entry.Filter.MaxLatencyMS == nil || *entry.Filter.MaxLatencyMS != domain.SystemCategoryLowLatencyMS {
		t.Fatalf("system entry latency filter = %v", entry.Filter.MaxLatencyMS)
	}
	if entry.Mode != domain.EntryModeRandom || !entry.Enabled {
		t.Fatalf("system entry = %+v", entry)
	}
	if entry.ListenHost != SystemEntryListenHost {
		t.Fatalf("system entry listen host = %q, want loopback", entry.ListenHost)
	}

	again, err := svc.EnsureSystemEntry(ctx)
	if err != nil {
		t.Fatalf("second EnsureSystemEntry: %v", err)
	}
	if again {
		t.Fatal("second EnsureSystemEntry created a duplicate port")
	}
	if entries, _ := st.ListEntries(ctx); len(entries) != 1 {
		t.Fatalf("entries after second ensure = %d, want 1", len(entries))
	}
}

func TestEnsureSystemEntrySkipsUsedAndUnbindablePorts(t *testing.T) {
	st := newCatStore()
	latency := domain.SystemCategoryLowLatencyMS
	other := int64(0)
	st.entries = []domain.Entry{{
		ID:         9,
		Name:       "manual",
		ListenHost: "127.0.0.1",
		Port:       SystemEntryPortStart,
		Mode:       domain.EntryModeRandom,
		Strategy:   domain.StrategyRotate,
		Filter:     domain.Filter{MaxLatencyMS: &latency},
		CategoryID: &other,
		Revision:   "1",
	}}
	svc := newEntryService(t, st, func(_ string, port int) bool {
		return port != SystemEntryPortStart+1
	})
	if _, err := svc.EnsureSystemEntry(context.Background()); err != nil {
		t.Fatalf("EnsureSystemEntry: %v", err)
	}
	entries, _ := st.ListEntries(context.Background())
	if len(entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(entries))
	}
	want := SystemEntryPortStart + 2
	if entries[1].Port != want {
		t.Fatalf("system entry port = %d, want %d (used and unbindable ports skipped)", entries[1].Port, want)
	}
}

func TestSystemEntryCannotBeDeletedOrMovedOut(t *testing.T) {
	st := newCatStore()
	svc := newEntryService(t, st, func(string, int) bool { return true })
	ctx := context.Background()
	if _, err := svc.EnsureSystemEntry(ctx); err != nil {
		t.Fatalf("EnsureSystemEntry: %v", err)
	}
	entries, _ := st.ListEntries(ctx)
	entry := entries[0]

	if err := svc.Delete(ctx, entry.ID, entry.Revision); err == nil {
		t.Fatal("system entry was deleted")
	} else {
		var coded *Error
		if !errors.As(err, &coded) || coded.Code != CodeConflict {
			t.Fatalf("delete error = %v, want conflict", err)
		}
	}

	other := EntryPatch{CategorySet: true}
	if _, err := svc.Update(ctx, entry.ID, entry.Revision, other); err == nil {
		t.Fatal("system entry was moved out of the system category")
	}
}

func TestEntryCanBeCategorizedAndSystemCategoryKeepsItsPort(t *testing.T) {
	st := newCatStore()
	svc := newEntryService(t, st, func(string, int) bool { return true })
	ctx := context.Background()
	categories := &CategoryService{clock: &fixedClock{now: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)}, store: st}
	hk, err := categories.Create(ctx, CategoryInput{Name: "香港"})
	if err != nil {
		t.Fatalf("Create category: %v", err)
	}
	if hk.SortOrder == 0 {
		t.Fatalf("new category sort_order = %d, want appended after the system category", hk.SortOrder)
	}

	created, err := svc.Create(ctx, EntryInput{
		Name:       "香港入口",
		ListenHost: "127.0.0.1",
		Port:       21000,
		Enabled:    true,
		Mode:       domain.EntryModeRandom,
		Strategy:   domain.StrategyRotate,
		CategoryID: &hk.ID,
	})
	if err != nil {
		t.Fatalf("Create entry: %v", err)
	}
	if created.CategoryID == nil || *created.CategoryID != hk.ID {
		t.Fatalf("entry category = %v, want %d", created.CategoryID, hk.ID)
	}

	// Deleting the category leaves the port alive and uncategorized.
	if err := categories.Delete(ctx, hk.ID, hk.Revision); err != nil {
		t.Fatalf("Delete category: %v", err)
	}
	got, _ := st.GetEntry(ctx, created.ID)
	if got.CategoryID != nil {
		t.Fatalf("entry still categorized after category delete: %v", *got.CategoryID)
	}

	// The system category cannot be deleted, but its port stays usable.
	if err := categories.Delete(ctx, 1, "1"); err == nil {
		t.Fatal("system category deleted")
	} else {
		var coded *Error
		if !errors.As(err, &coded) || coded.Code != CodeConflict {
			t.Fatalf("system category delete error = %v, want conflict", err)
		}
	}
}

func TestEntryCreateRejectsUnknownCategory(t *testing.T) {
	st := newCatStore()
	svc := newEntryService(t, st, func(string, int) bool { return true })
	missing := int64(99)
	if _, err := svc.Create(context.Background(), EntryInput{
		Name:       "x",
		ListenHost: "127.0.0.1",
		Port:       21001,
		Enabled:    true,
		Mode:       domain.EntryModeRandom,
		Strategy:   domain.StrategyRotate,
		CategoryID: &missing,
	}); err == nil {
		t.Fatal("entry accepted a non-existent category")
	}
}
