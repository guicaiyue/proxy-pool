package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const nodeAccessLandingCols = `landing_node_key, hops, paths_updated_at, revision, created_at, updated_at`
const nodeAccessPathCols = `landing_node_key, relay_node_key, hops, tag, active, latency_ms, checked_at, created_at, updated_at`

// ListNodeAccessLandings returns all landings ordered by landing_node_key.
// Paths are not attached (callers use ListAllNodeAccessPaths / ListNodeAccessPaths).
func (s *Store) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+nodeAccessLandingCols+` FROM node_access_landings ORDER BY landing_node_key`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.NodeAccessLanding, 0)
	for rows.Next() {
		l, err := scanNodeAccessLandingRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, mapDBErr(rows.Err())
}

// GetNodeAccessLanding returns one landing or domain.ErrNotFound.
func (s *Store) GetNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.NodeAccessLanding, error) {
	l, err := scanNodeAccessLandingRow(s.r.QueryRowContext(ctx,
		`SELECT `+nodeAccessLandingCols+` FROM node_access_landings WHERE landing_node_key = ?`, string(landing)))
	if err != nil {
		return domain.NodeAccessLanding{}, mapDBErr(err)
	}
	return l, nil
}

// CreateNodeAccessLanding inserts one validated landing with revision=1. It is
// a concrete *Store method only (not part of app.Store).
func (s *Store) CreateNodeAccessLanding(ctx context.Context, landing domain.NodeAccessLanding) (domain.NodeAccessLanding, error) {
	landing = landing.Normalize()
	if err := landing.Validate(); err != nil {
		return domain.NodeAccessLanding{}, err
	}
	hopsRaw, err := jsonMarshal(landing.Hops)
	if err != nil {
		return domain.NodeAccessLanding{}, fmt.Errorf("%w: encode landing hops: %v", domain.ErrInvalid, err)
	}
	ts := fmtTime(nowUTC())
	_, err = s.w.ExecContext(ctx, `INSERT INTO node_access_landings
		(landing_node_key, hops, paths_updated_at, revision, created_at, updated_at)
		VALUES (?, ?, ?, 1, ?, ?)`,
		string(landing.LandingNodeKey), string(hopsRaw), fmtTimePtr(landing.PathsUpdatedAt), ts, ts)
	if err != nil {
		return domain.NodeAccessLanding{}, mapDBErr(err)
	}
	return s.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
}

// ReplaceNodeAccessPaths atomically reconciles the single active path of a
// landing if its revision matches expectRevision. At most one path is allowed.
// Incoming path is upserted with active=1; any other active tag is soft-disabled
// (active=0). revision is never bumped. When refreshedAt is non-nil,
// paths_updated_at (and updated_at) is written in the same transaction.
// Returns whether the active tag set changed.
func (s *Store) ReplaceNodeAccessPaths(ctx context.Context, landing domain.NodeKey, expectRevision string, paths []domain.NodeAccessPath, refreshedAt *time.Time) (bool, error) {
	if _, err := normalizeNodeAccessPaths(landing, paths); err != nil {
		return false, err
	}
	if refreshedAt != nil && refreshedAt.IsZero() {
		return false, fmt.Errorf("%w: paths refresh time must not be zero", domain.ErrInvalid)
	}
	var changed bool
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		var rev int64
		err := tx.r.QueryRowContext(ctx, `SELECT revision FROM node_access_landings WHERE landing_node_key = ?`, string(landing)).Scan(&rev)
		if err != nil {
			return mapDBErr(err)
		}
		if err := checkRevision(revisionString(rev), expectRevision); err != nil {
			return err
		}
		var err2 error
		changed, err2 = tx.replaceNodeAccessPathsTx(ctx, landing, paths, refreshedAt)
		return err2
	})
	if err != nil {
		return false, err
	}
	return changed, nil
}

func (s *Store) replaceNodeAccessPathsTx(ctx context.Context, landing domain.NodeKey, paths []domain.NodeAccessPath, refreshedAt *time.Time) (bool, error) {
	normalized, err := normalizeNodeAccessPaths(landing, paths)
	if err != nil {
		return false, err
	}
	if refreshedAt != nil && refreshedAt.IsZero() {
		return false, fmt.Errorf("%w: paths refresh time must not be zero", domain.ErrInvalid)
	}

	rows, err := s.r.QueryContext(ctx, `SELECT tag FROM node_access_paths WHERE landing_node_key = ? AND active = 1`, string(landing))
	if err != nil {
		return false, mapDBErr(err)
	}
	oldTags := make([]string, 0)
	oldTagSet := make(map[string]bool)
	for rows.Next() {
		var tag string
		if err := rows.Scan(&tag); err != nil {
			_ = rows.Close()
			return false, mapDBErr(err)
		}
		oldTags = append(oldTags, tag)
		oldTagSet[tag] = true
	}
	if err := mapDBErr(rows.Err()); err != nil {
		_ = rows.Close()
		return false, err
	}
	_ = rows.Close()

	newTags := make(map[string]bool, len(normalized))
	changed := len(oldTags) != len(normalized)
	for _, p := range normalized {
		newTags[p.Tag] = true
		if !oldTagSet[p.Tag] {
			changed = true
		}
	}

	now := fmtTime(nowUTC())
	// Soft-disable superseded tags before activating the new tag so the partial
	// unique index on one active path per landing is never transiently violated.
	for _, tag := range oldTags {
		if newTags[tag] {
			continue
		}
		if _, err := s.w.ExecContext(ctx, `UPDATE node_access_paths SET active = 0, updated_at = ? WHERE landing_node_key = ? AND tag = ? AND active = 1`,
			now, string(landing), tag); err != nil {
			return false, mapDBErr(err)
		}
	}
	for _, p := range normalized {
		hopsRaw, err := jsonMarshal(p.Hops)
		if err != nil {
			return false, fmt.Errorf("%w: encode path hops: %v", domain.ErrInvalid, err)
		}
		if _, err := s.w.ExecContext(ctx, `INSERT INTO node_access_paths
			(landing_node_key, relay_node_key, hops, tag, active, latency_ms, checked_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?)
			ON CONFLICT(landing_node_key, tag) DO UPDATE SET
				relay_node_key = excluded.relay_node_key,
				hops = excluded.hops,
				active = 1,
				latency_ms = excluded.latency_ms,
				checked_at = excluded.checked_at,
				updated_at = excluded.updated_at`,
			string(landing), string(p.RelayNodeKey), string(hopsRaw), p.Tag, p.LatencyMS, fmtTimePtr(p.CheckedAt), now, now); err != nil {
			return false, mapDBErr(err)
		}
	}
	if refreshedAt != nil {
		res, err := s.w.ExecContext(ctx, `UPDATE node_access_landings SET paths_updated_at = ?, updated_at = ? WHERE landing_node_key = ?`,
			fmtTime(*refreshedAt), now, string(landing))
		if err != nil {
			return false, mapDBErr(err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return false, mapDBErr(err)
		}
		if n == 0 {
			return false, domain.ErrNotFound
		}
	}
	return changed, nil
}

// DeleteNodeAccessLanding removes one landing (guarded by expectRevision) and
// its cascade-deleted paths. Node target_health rows are untouched.
func (s *Store) DeleteNodeAccessLanding(ctx context.Context, landing domain.NodeKey, expectRevision string) error {
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		var rev int64
		err := tx.r.QueryRowContext(ctx, `SELECT revision FROM node_access_landings WHERE landing_node_key = ?`, string(landing)).Scan(&rev)
		if err != nil {
			return mapDBErr(err)
		}
		if err := checkRevision(revisionString(rev), expectRevision); err != nil {
			return err
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM node_access_landings WHERE landing_node_key = ?`, string(landing)); err != nil {
			return mapDBErr(err)
		}
		return nil
	})
}

// ListNodeAccessPaths returns the active paths of a landing (at most one),
// ordered by tag.
func (s *Store) ListNodeAccessPaths(ctx context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_landings WHERE landing_node_key = ?`, string(landing)).Scan(&exists); err != nil {
		return nil, mapDBErr(err)
	}
	if exists == 0 {
		return nil, domain.ErrNotFound
	}
	rows, err := s.r.QueryContext(ctx, `SELECT `+nodeAccessPathCols+`
		FROM node_access_paths WHERE landing_node_key = ? AND active = 1 ORDER BY tag`, string(landing))
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.NodeAccessPath, 0, 1)
	for rows.Next() {
		p, err := scanNodeAccessPathRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, mapDBErr(rows.Err())
}

// ListAllNodeAccessPaths returns active paths grouped by landing_node_key in a
// single query. Landings with no active paths are omitted from the map.
func (s *Store) ListAllNodeAccessPaths(ctx context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+nodeAccessPathCols+`
		FROM node_access_paths WHERE active = 1 ORDER BY landing_node_key, tag`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[domain.NodeKey][]domain.NodeAccessPath)
	for rows.Next() {
		p, err := scanNodeAccessPathRow(rows)
		if err != nil {
			return nil, err
		}
		out[p.LandingNodeKey] = append(out[p.LandingNodeKey], p)
	}
	return out, mapDBErr(rows.Err())
}

// SetNodeAccessPathSample refreshes latency_ms and checked_at on an active path
// without changing its active tag set or paths_updated_at. Returns true when an
// active row matched and was updated. latencyMS nil clears the latency column.
func (s *Store) SetNodeAccessPathSample(ctx context.Context, landing domain.NodeKey, tag string, latencyMS *int64, checkedAt time.Time) (bool, error) {
	if strings.TrimSpace(string(landing)) == "" || strings.TrimSpace(tag) == "" || checkedAt.IsZero() {
		return false, fmt.Errorf("%w: landing, tag and non-zero checkedAt are required", domain.ErrInvalid)
	}
	res, err := s.w.ExecContext(ctx, `UPDATE node_access_paths
		SET latency_ms = ?, checked_at = ?, updated_at = ?
		WHERE landing_node_key = ? AND tag = ? AND active = 1`,
		latencyMS, fmtTime(checkedAt), fmtTime(nowUTC()), string(landing), tag)
	if err != nil {
		return false, mapDBErr(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, mapDBErr(err)
	}
	return n > 0, nil
}

func scanNodeAccessLandingRow(sc interface{ Scan(...any) error }) (domain.NodeAccessLanding, error) {
	var l domain.NodeAccessLanding
	var landingKey, hopsRaw, createdAt, updatedAt string
	var pathsUpdated sql.NullString
	var rev int64
	if err := sc.Scan(&landingKey, &hopsRaw, &pathsUpdated, &rev, &createdAt, &updatedAt); err != nil {
		return domain.NodeAccessLanding{}, mapDBErr(err)
	}
	l.LandingNodeKey = domain.NodeKey(landingKey)
	l.Hops = []domain.NodeKey{}
	if strings.TrimSpace(hopsRaw) != "" {
		if err := decodeUseNumber([]byte(hopsRaw), &l.Hops); err != nil {
			return domain.NodeAccessLanding{}, fmt.Errorf("store: decode landing %s hops: %w", landingKey, err)
		}
	}
	if l.Hops == nil {
		l.Hops = []domain.NodeKey{}
	}
	l.PathsUpdatedAt = parseTimePtr(pathsUpdated)
	l.Revision = revisionString(rev)
	l.CreatedAt = parseTime(createdAt)
	l.UpdatedAt = parseTime(updatedAt)
	return l, nil
}

func scanNodeAccessPathRow(sc interface{ Scan(...any) error }) (domain.NodeAccessPath, error) {
	var p domain.NodeAccessPath
	var landingKey, relayKey, hopsRaw, createdAt, updatedAt string
	var latency sql.NullInt64
	var checked sql.NullString
	var active int
	if err := sc.Scan(&landingKey, &relayKey, &hopsRaw, &p.Tag, &active, &latency, &checked, &createdAt, &updatedAt); err != nil {
		return domain.NodeAccessPath{}, mapDBErr(err)
	}
	p.LandingNodeKey = domain.NodeKey(landingKey)
	p.RelayNodeKey = domain.NodeKey(relayKey)
	p.Active = active == 1
	if latency.Valid {
		v := latency.Int64
		p.LatencyMS = &v
	}
	p.CheckedAt = parseTimePtr(checked)
	p.CreatedAt = parseTime(createdAt)
	p.UpdatedAt = parseTime(updatedAt)
	p.Hops = []domain.NodeKey{}
	if strings.TrimSpace(hopsRaw) != "" {
		if err := decodeUseNumber([]byte(hopsRaw), &p.Hops); err != nil {
			return domain.NodeAccessPath{}, fmt.Errorf("store: decode path %s hops: %w", p.Tag, err)
		}
	}
	if p.Hops == nil {
		p.Hops = []domain.NodeKey{}
	}
	return p, nil
}

func normalizeNodeAccessPaths(landing domain.NodeKey, paths []domain.NodeAccessPath) ([]domain.NodeAccessPath, error) {
	if len(paths) > 1 {
		return nil, fmt.Errorf("%w: a landing holds at most one active path", domain.ErrInvalid)
	}
	normalized := make([]domain.NodeAccessPath, len(paths))
	for i, p := range paths {
		if p.LandingNodeKey != "" && p.LandingNodeKey != landing {
			return nil, fmt.Errorf("%w: path landing_node_key %q does not match landing %q", domain.ErrInvalid, p.LandingNodeKey, landing)
		}
		if err := domain.ValidateNodeAccessPath(landing, p.RelayNodeKey, p.Tag, p.Hops); err != nil {
			return nil, err
		}
		p.LandingNodeKey = landing
		p.Active = true
		normalized[i] = p
	}
	return normalized, nil
}
