package app

import (
	"context"
	"errors"
	"fmt"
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

func TestEnsureSystemEntriesCreatesOnePortPerSlot(t *testing.T) {
	st := newCatStore()
	svc := newEntryService(t, st, func(string, int) bool { return true })
	ctx := context.Background()

	created, err := svc.EnsureSystemEntries(ctx)
	if err != nil {
		t.Fatalf("EnsureSystemEntries: %v", err)
	}
	wantSlots := domain.SystemSlots()
	if len(created) != len(wantSlots) {
		t.Fatalf("created slots = %v, want %d", created, len(wantSlots))
	}
	entries, _ := st.ListEntries(ctx)
	if len(entries) != len(wantSlots) {
		t.Fatalf("entries = %d, want %d", len(entries), len(wantSlots))
	}
	bySlot := make(map[string]domain.Entry, len(entries))
	for _, entry := range entries {
		bySlot[entry.SystemSlot] = entry
		if entry.CategoryID == nil || *entry.CategoryID != 1 {
			t.Fatalf("system entry %q category = %v, want 1", entry.SystemSlot, entry.CategoryID)
		}
		if entry.Mode != domain.EntryModeRandom || !entry.Enabled {
			t.Fatalf("system entry %q = %+v", entry.SystemSlot, entry)
		}
		if entry.ListenHost != SystemEntryListenHost {
			t.Fatalf("system entry %q listen host = %q, want loopback", entry.SystemSlot, entry.ListenHost)
		}
	}
	for i, slot := range wantSlots {
		entry, ok := bySlot[slot.Key]
		if !ok {
			t.Fatalf("slot %q was not seeded (have %v)", slot.Key, created)
		}
		if entry.Port != SystemEntryPortStart+i {
			t.Fatalf("slot %q port = %d, want %d", slot.Key, entry.Port, SystemEntryPortStart+i)
		}
		if len(slot.Countries) > 0 && len(entry.Filter.Countries) != len(slot.Countries) {
			t.Fatalf("slot %q countries = %v, want %v", slot.Key, entry.Filter.Countries, slot.Countries)
		}
		if len(slot.ExcludeCountries) > 0 && len(entry.Filter.ExcludeCountries) != len(slot.ExcludeCountries) {
			t.Fatalf("slot %q exclude countries = %v, want %v", slot.Key, entry.Filter.ExcludeCountries, slot.ExcludeCountries)
		}
		if entry.Filter.MaxLatencyMS == nil || *entry.Filter.MaxLatencyMS != slot.LatencyMS {
			t.Fatalf("slot %q latency filter = %v, want %d", slot.Key, entry.Filter.MaxLatencyMS, slot.LatencyMS)
		}
		if len(entry.Filter.QualityTiers) != len(slot.QualityTiers) {
			t.Fatalf("slot %q quality tiers = %v, want %v", slot.Key, entry.Filter.QualityTiers, slot.QualityTiers)
		}
		for i := range slot.QualityTiers {
			if entry.Filter.QualityTiers[i] != slot.QualityTiers[i] {
				t.Fatalf("slot %q quality tiers = %v, want %v", slot.Key, entry.Filter.QualityTiers, slot.QualityTiers)
			}
		}
		if want := fmt.Sprintf("系统 · %s ≤%dms", slot.Name, slot.LatencyMS); entry.Name != want {
			t.Fatalf("slot %q name = %q, want %q", slot.Key, entry.Name, want)
		}
	}
	// The high-quality slot is T1-only with the 1000ms ceiling; every other
	// slot keeps the 500ms low-latency ceiling and no tier gate.
	high := bySlot[domain.SystemSlotHighQuality]
	if len(high.Filter.QualityTiers) != 1 || high.Filter.QualityTiers[0] != domain.NodeTierHigh {
		t.Fatalf("high_quality quality tiers = %v, want [T1]", high.Filter.QualityTiers)
	}
	if high.Filter.MaxLatencyMS == nil || *high.Filter.MaxLatencyMS != domain.SystemCategoryHighQualityMS {
		t.Fatalf("high_quality latency filter = %v, want %d", high.Filter.MaxLatencyMS, domain.SystemCategoryHighQualityMS)
	}
	if len(high.Filter.Countries) != 0 || len(high.Filter.ExcludeCountries) != 0 {
		t.Fatalf("high_quality carries a country gate: %+v", high.Filter)
	}
	for _, slot := range wantSlots {
		if slot.Key == domain.SystemSlotHighQuality {
			continue
		}
		entry := bySlot[slot.Key]
		if entry.Filter.MaxLatencyMS == nil || *entry.Filter.MaxLatencyMS != domain.SystemCategoryLowLatencyMS {
			t.Fatalf("slot %q latency filter = %v, want %d", slot.Key, entry.Filter.MaxLatencyMS, domain.SystemCategoryLowLatencyMS)
		}
		if len(entry.Filter.QualityTiers) != 0 {
			t.Fatalf("slot %q carries an unexpected quality gate: %v", slot.Key, entry.Filter.QualityTiers)
		}
	}
	// The region buckets must partition the low-latency candidates: allow the
	// five named regions, and route everything else to the catch-all.
	regions := map[string]bool{}
	for i := 0; i < 5; i++ {
		for _, c := range wantSlots[i+1].Countries {
			regions[c] = true
		}
	}
	other := bySlot[domain.SystemSlotOther]
	for code := range regions {
		isExcluded := false
		for _, banned := range other.Filter.ExcludeCountries {
			if banned == code {
				isExcluded = true
				break
			}
		}
		if !isExcluded {
			t.Fatalf("catch-all slot does not exclude %q", code)
		}
	}

	again, err := svc.EnsureSystemEntries(ctx)
	if err != nil {
		t.Fatalf("second EnsureSystemEntries: %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("second EnsureSystemEntries created %v, want none", again)
	}
	if entries, _ := st.ListEntries(ctx); len(entries) != len(wantSlots) {
		t.Fatalf("entries after second ensure = %d, want %d", len(entries), len(wantSlots))
	}
}

func TestEnsureSystemEntriesSkipsUsedAndUnbindablePorts(t *testing.T) {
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
	if _, err := svc.EnsureSystemEntries(context.Background()); err != nil {
		t.Fatalf("EnsureSystemEntries: %v", err)
	}
	entries, _ := st.ListEntries(context.Background())
	wantCount := 1 + len(domain.SystemSlots())
	if len(entries) != wantCount {
		t.Fatalf("entries = %d, want %d", len(entries), wantCount)
	}
	// The manual entry holds 20000 and 20001 cannot be bound, so the first
	// seeded slot starts at 20002 and the rest follow in slot order.
	first := SystemEntryPortStart + 2
	for _, entry := range entries {
		if entry.SystemSlot == domain.SystemSlotLowLatency && entry.Port != first {
			t.Fatalf("low-latency slot port = %d, want %d (used and unbindable ports skipped)", entry.Port, first)
		}
	}
}

func TestSystemEntryCannotBeDeletedOrMovedOut(t *testing.T) {
	st := newCatStore()
	svc := newEntryService(t, st, func(string, int) bool { return true })
	ctx := context.Background()
	if _, err := svc.EnsureSystemEntries(ctx); err != nil {
		t.Fatalf("EnsureSystemEntries: %v", err)
	}
	entries, _ := st.ListEntries(ctx)
	entry := entries[0]
	if entry.SystemSlot != domain.SystemSlotLowLatency {
		t.Fatalf("first seeded entry slot = %q, want %q", entry.SystemSlot, domain.SystemSlotLowLatency)
	}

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
