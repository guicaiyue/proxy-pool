package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func tcategory(name string) domain.EntryCategory {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	return domain.EntryCategory{Name: name, SortOrder: 10, CreatedAt: now, UpdatedAt: now}
}

func tentry(name string, port int) domain.Entry {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	return domain.Entry{
		Name:       name,
		ListenHost: "127.0.0.1",
		Port:       port,
		Enabled:    true,
		Mode:       domain.EntryModeRandom,
		Strategy:   domain.StrategyRotate,
		Listener:   domain.ListenerStatus{State: domain.ListenerStopped},
		CreatedAt:  now,
		UpdatedAt:  now,
	}
}

func TestSystemCategorySeededOnce(t *testing.T) {
	st, dir := openTestStore(t)
	ctx := context.Background()
	categories, err := st.ListEntryCategories(ctx)
	if err != nil {
		t.Fatalf("ListEntryCategories: %v", err)
	}
	if len(categories) != 1 || !categories[0].System {
		t.Fatalf("fresh store categories = %+v, want the single system category", categories)
	}
	if categories[0].Name != domain.SystemCategoryLowLatencyName {
		t.Fatalf("system category name = %q", categories[0].Name)
	}
	// Renaming the system category and reopening must not seed a second one.
	if _, err := st.UpdateEntryCategory(ctx, categories[0].ID, categories[0].Revision, func(c *domain.EntryCategory) error {
		c.Name = "快线"
		return nil
	}); err != nil {
		t.Fatalf("rename system category: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	categories, err = reopened.ListEntryCategories(ctx)
	if err != nil {
		t.Fatalf("ListEntryCategories after reopen: %v", err)
	}
	systems := 0
	for _, c := range categories {
		if c.System {
			systems++
		}
	}
	if systems != 1 || len(categories) != 1 {
		t.Fatalf("after reopen categories = %+v, want exactly one system category", categories)
	}
}

func TestEntryCategoryCRUD(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	created, err := st.CreateEntryCategory(ctx, tcategory("香港"))
	if err != nil {
		t.Fatalf("CreateEntryCategory: %v", err)
	}
	if created.ID == 0 || created.System || created.Revision != "1" {
		t.Fatalf("created category = %+v", created)
	}
	if _, err := st.CreateEntryCategory(ctx, tcategory("香港")); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate name err = %v, want ErrConflict", err)
	}
	if _, err := st.CreateEntryCategory(ctx, tcategory("  ")); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("blank name err = %v, want ErrInvalid", err)
	}

	list, err := st.ListEntryCategories(ctx)
	if err != nil {
		t.Fatalf("ListEntryCategories: %v", err)
	}
	if len(list) != 2 || !list[0].System || list[1].Name != "香港" {
		t.Fatalf("list order = %+v, want system first", list)
	}

	renamed, err := st.UpdateEntryCategory(ctx, created.ID, created.Revision, func(c *domain.EntryCategory) error {
		c.Name = "香港节点"
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateEntryCategory: %v", err)
	}
	if renamed.Name != "香港节点" || renamed.Revision != "2" {
		t.Fatalf("renamed = %+v", renamed)
	}
	if _, err := st.UpdateEntryCategory(ctx, created.ID, created.Revision, func(*domain.EntryCategory) error { return nil }); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("stale revision err = %v, want ErrPrecondition", err)
	}

	if err := st.DeleteEntryCategory(ctx, created.ID, renamed.Revision); err != nil {
		t.Fatalf("DeleteEntryCategory: %v", err)
	}
	if _, err := st.GetEntryCategory(ctx, created.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("deleted category err = %v, want ErrNotFound", err)
	}
}

func TestDeleteSystemCategoryRefused(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	categories, err := st.ListEntryCategories(ctx)
	if err != nil {
		t.Fatalf("ListEntryCategories: %v", err)
	}
	if err := st.DeleteEntryCategory(ctx, categories[0].ID, categories[0].Revision); !errors.Is(err, domain.ErrSystemCategory) {
		t.Fatalf("delete system category err = %v, want ErrSystemCategory", err)
	}
	if _, err := st.GetEntryCategory(ctx, categories[0].ID); err != nil {
		t.Fatalf("system category gone after refused delete: %v", err)
	}
}

func TestEntryCategoryRoundTripAndUncategorizeOnDelete(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	category, err := st.CreateEntryCategory(ctx, tcategory("低延迟备用"))
	if err != nil {
		t.Fatalf("CreateEntryCategory: %v", err)
	}
	latency := domain.SystemCategoryLowLatencyMS
	entry := tentry("fast", 20321)
	entry.CategoryID = &category.ID
	entry.Filter = domain.Filter{MaxLatencyMS: &latency}
	created, err := st.CreateEntry(ctx, entry)
	if err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if created.CategoryID == nil || *created.CategoryID != category.ID {
		t.Fatalf("entry category_id = %v, want %d", created.CategoryID, category.ID)
	}
	if created.Filter.MaxLatencyMS == nil || *created.Filter.MaxLatencyMS != latency {
		t.Fatalf("entry latency filter = %v, want %d", created.Filter.MaxLatencyMS, latency)
	}

	fetched, err := st.GetEntry(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetEntry: %v", err)
	}
	if fetched.CategoryID == nil || *fetched.CategoryID != category.ID {
		t.Fatalf("stored category_id = %v", fetched.CategoryID)
	}

	if err := st.DeleteEntryCategory(ctx, category.ID, category.Revision); err != nil {
		t.Fatalf("DeleteEntryCategory: %v", err)
	}
	fetched, err = st.GetEntry(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetEntry after category delete: %v", err)
	}
	if fetched.CategoryID != nil {
		t.Fatalf("entry still categorized as %d after the category was deleted", *fetched.CategoryID)
	}
}
