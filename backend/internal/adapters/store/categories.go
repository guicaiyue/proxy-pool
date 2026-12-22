package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Entry categories -----------------------------------------------------------

const categoryCols = `id, name, system, sort_order, created_at, updated_at, revision`

func scanEntryCategory(sc interface{ Scan(...any) error }) (domain.EntryCategory, int64, error) {
	var c domain.EntryCategory
	var system int
	var created, updated string
	var rev int64
	if err := sc.Scan(&c.ID, &c.Name, &system, &c.SortOrder, &created, &updated, &rev); err != nil {
		return domain.EntryCategory{}, 0, err
	}
	c.System = system == 1
	c.CreatedAt = parseTime(created)
	c.UpdatedAt = parseTime(updated)
	c.Revision = revisionString(rev)
	return c, rev, nil
}

// ListEntryCategories returns every category with the system category first,
// then by sort_order and id.
func (s *Store) ListEntryCategories(ctx context.Context) ([]domain.EntryCategory, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+categoryCols+` FROM entry_categories ORDER BY system DESC, sort_order, id`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.EntryCategory, 0)
	for rows.Next() {
		c, _, err := scanEntryCategory(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, c)
	}
	return out, mapDBErr(rows.Err())
}

func (s *Store) categoryRow(ctx context.Context, id int64) (domain.EntryCategory, int64, error) {
	c, rev, err := scanEntryCategory(s.r.QueryRowContext(ctx, `SELECT `+categoryCols+` FROM entry_categories WHERE id = ?`, id))
	if err != nil {
		return domain.EntryCategory{}, 0, mapDBErr(err)
	}
	return c, rev, nil
}

// GetEntryCategory returns one category or domain.ErrNotFound.
func (s *Store) GetEntryCategory(ctx context.Context, id int64) (domain.EntryCategory, error) {
	c, _, err := s.categoryRow(ctx, id)
	return c, err
}

// CreateEntryCategory inserts a validated category. The caller owns sort_order.
func (s *Store) CreateEntryCategory(ctx context.Context, c domain.EntryCategory) (domain.EntryCategory, error) {
	if err := c.Validate(); err != nil {
		return domain.EntryCategory{}, err
	}
	created := c.CreatedAt
	if created.IsZero() {
		created = nowUTC()
	}
	updated := c.UpdatedAt
	if updated.IsZero() {
		updated = created
	}
	res, err := s.w.ExecContext(ctx,
		`INSERT INTO entry_categories (name, system, sort_order, created_at, updated_at, revision) VALUES (?, ?, ?, ?, ?, 1)`,
		strings.TrimSpace(c.Name), boolInt(c.System), c.SortOrder, fmtTime(created), fmtTime(updated))
	if err != nil {
		return domain.EntryCategory{}, mapDBErr(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return domain.EntryCategory{}, err
	}
	return s.GetEntryCategory(ctx, id)
}

// UpdateEntryCategory applies mutate with If-Match semantics. The system flag
// itself is not mutable: mutate may rename the system category but cannot clear
// the flag.
func (s *Store) UpdateEntryCategory(ctx context.Context, id int64, expectRevision string, mutate func(*domain.EntryCategory) error) (domain.EntryCategory, error) {
	var out domain.EntryCategory
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, rev, err := tx.categoryRow(ctx, id)
		if err != nil {
			return err
		}
		if err := checkRevision(cur.Revision, expectRevision); err != nil {
			return err
		}
		wasSystem := cur.System
		if err := mutate(&cur); err != nil {
			return err
		}
		cur.ID = id
		cur.System = wasSystem
		cur.Revision = revisionString(rev)
		if err := cur.Validate(); err != nil {
			return err
		}
		updated := cur.UpdatedAt
		if updated.IsZero() {
			updated = nowUTC()
		}
		if _, err := tx.w.ExecContext(ctx,
			`UPDATE entry_categories SET name=?, sort_order=?, updated_at=?, revision=? WHERE id=?`,
			cur.Name, cur.SortOrder, fmtTime(updated), rev+1, id); err != nil {
			return mapDBErr(err)
		}
		loaded, err := tx.GetEntryCategory(ctx, id)
		if err != nil {
			return err
		}
		out = loaded
		return nil
	})
	return out, err
}

// DeleteEntryCategory removes a category; its entries fall back to
// uncategorized (FK ON DELETE SET NULL). The system category is refused.
func (s *Store) DeleteEntryCategory(ctx context.Context, id int64, expectRevision string) error {
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, _, err := tx.categoryRow(ctx, id)
		if err != nil {
			return err
		}
		// The system refusal comes first: it holds at every revision, so a
		// stale If-Match must not turn it into a precondition failure.
		if cur.System {
			return domain.ErrSystemCategory
		}
		if err := checkRevision(cur.Revision, expectRevision); err != nil {
			return err
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM entry_categories WHERE id = ?`, id); err != nil {
			return mapDBErr(err)
		}
		return nil
	})
}

// ensureSystemCategory seeds the permanent system category. It is identified by
// system = 1 (not by name), so renaming it never creates a second one.
func (s *Store) ensureSystemCategory(ctx context.Context) error {
	var id int64
	err := s.w.QueryRowContext(ctx, `SELECT id FROM entry_categories WHERE system = 1`).Scan(&id)
	if err == nil {
		// Databases seeded before permanent system slots existed keep one
		// unlabelled low-latency entry in the system category; adopt it as the
		// low_latency slot so the first start does not add a second one.
		return s.adoptLegacyLowLatencySlot(ctx, id)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("store: read system category: %w", mapDBErr(err))
	}
	now := nowUTC()
	insert := func(name string) error {
		_, err := s.w.ExecContext(ctx,
			`INSERT INTO entry_categories (name, system, sort_order, created_at, updated_at, revision) VALUES (?, 1, 0, ?, ?, 1)`,
			name, fmtTime(now), fmtTime(now))
		return mapDBErr(err)
	}
	seedErr := insert(domain.SystemCategoryLowLatencyName)
	if seedErr == nil {
		return nil
	}
	// A user-created category may already hold the default name; the system
	// category must still exist, so fall back to a suffixed name instead of
	// failing to open the database.
	if errors.Is(seedErr, domain.ErrConflict) {
		seedErr = insert(domain.SystemCategoryLowLatencyName + "（系统）")
		if seedErr == nil {
			return nil
		}
	}
	return fmt.Errorf("store: seed system category: %w", seedErr)
}

// adoptLegacyLowLatencySlot labels the oldest unlabelled entry of the system
// category as the low_latency slot. It is idempotent and does nothing once a
// low_latency entry exists or the system category has no entries yet.
func (s *Store) adoptLegacyLowLatencySlot(ctx context.Context, systemID int64) error {
	_, err := s.w.ExecContext(ctx, `UPDATE entries SET system_slot = 'low_latency'
		WHERE id = (
			SELECT MIN(e.id) FROM entries e
			WHERE e.category_id = ? AND e.system_slot = ''
		)
		AND NOT EXISTS (SELECT 1 FROM entries e2 WHERE e2.system_slot = 'low_latency')`, systemID)
	if err != nil {
		return fmt.Errorf("store: adopt legacy system entry: %w", mapDBErr(err))
	}
	return nil
}
