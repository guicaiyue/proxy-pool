package app

import (
	"context"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// CategoryInput creates an entry category.
type CategoryInput struct {
	Name string
}

// CategoryPatch partially updates an entry category. Nil fields are unchanged.
type CategoryPatch struct {
	Name *string
}

// CategoryService implements entry-category CRUD. Categories are panel labels:
// they never change which nodes an entry routes to.
type CategoryService struct {
	clock Clock
	store Store
}

// List returns all categories with the system category first.
func (s *CategoryService) List(ctx context.Context) ([]domain.EntryCategory, error) {
	categories, err := s.store.ListEntryCategories(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return categories, nil
}

// Create appends a category after the existing ones.
func (s *CategoryService) Create(ctx context.Context, in CategoryInput) (domain.EntryCategory, error) {
	name := strings.TrimSpace(in.Name)
	category := domain.EntryCategory{Name: name}
	if err := category.Validate(); err != nil {
		return domain.EntryCategory{}, WrapInvalid("name", err)
	}
	existing, err := s.store.ListEntryCategories(ctx)
	if err != nil {
		return domain.EntryCategory{}, mapStoreErr(err)
	}
	category.SortOrder = nextCategorySortOrder(existing)
	now := s.clock.Now()
	category.CreatedAt = now
	category.UpdatedAt = now
	created, err := s.store.CreateEntryCategory(ctx, category)
	if err != nil {
		return domain.EntryCategory{}, mapStoreErr(err)
	}
	return created, nil
}

// Update renames a category. The system flag is never mutable.
func (s *CategoryService) Update(ctx context.Context, id int64, expectRevision string, patch CategoryPatch) (domain.EntryCategory, error) {
	cur, err := s.store.GetEntryCategory(ctx, id)
	if err != nil {
		return domain.EntryCategory{}, mapStoreErr(err)
	}
	if expectRevision == "" {
		return domain.EntryCategory{}, PreconditionError("If-Match revision is required", cur.Revision)
	}
	updated, err := s.store.UpdateEntryCategory(ctx, id, expectRevision, func(c *domain.EntryCategory) error {
		if patch.Name != nil {
			c.Name = strings.TrimSpace(*patch.Name)
		}
		c.UpdatedAt = s.clock.Now()
		if err := c.Validate(); err != nil {
			return WrapInvalid("name", err)
		}
		return nil
	})
	if err != nil {
		return domain.EntryCategory{}, mapStoreErr(err)
	}
	return updated, nil
}

// Delete removes a category. Its entries become uncategorized (they are never
// deleted with it). The system category cannot be deleted.
func (s *CategoryService) Delete(ctx context.Context, id int64, expectRevision string) error {
	cur, err := s.store.GetEntryCategory(ctx, id)
	if err != nil {
		return mapStoreErr(err)
	}
	if cur.System {
		return ConflictError("system category cannot be deleted; disable its ports instead")
	}
	if expectRevision == "" {
		expectRevision = cur.Revision
	}
	if err := s.store.DeleteEntryCategory(ctx, id, expectRevision); err != nil {
		return mapStoreErr(err)
	}
	return nil
}

func nextCategorySortOrder(existing []domain.EntryCategory) int {
	next := 0
	for _, c := range existing {
		if c.SortOrder >= next {
			next = c.SortOrder + 1
		}
	}
	return next
}
