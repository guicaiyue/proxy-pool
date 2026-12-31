package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const nodeAccessLandingCols = `landing_node_key, hops, paths_updated_at, revision, created_at, updated_at`

const nodeAccessPathHealthSelectCols = `h.state, h.latency_ms, h.ewma_ms, h.p95_ms, h.jitter_ms,
	h.success_count, h.failure_count, h.consecutive_failures, h.sample_count, h.last_error,
	h.checked_at, h.stale, h.source, h.cooldown_until, h.updated_at, h.recent_samples`

// ListNodeAccessLandings returns all landings with aggregate landing health,
// ordered by landing_node_key. Paths are not attached (callers use
// ListAllNodeAccessPaths / ListNodeAccessPaths).
func (s *Store) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+nodeAccessLandingCols+` FROM node_access_landings ORDER BY landing_node_key`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	out := make([]domain.NodeAccessLanding, 0)
	for rows.Next() {
		l, err := scanNodeAccessLandingRow(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, l)
	}
	if err := mapDBErr(rows.Err()); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	ids := make([]string, len(out))
	for i := range out {
		ids[i] = string(out[i].LandingNodeKey)
	}
	health, err := s.healthRows(ctx, "landing", ids)
	if err != nil {
		return nil, err
	}
	for i := range out {
		if h, ok := health[string(out[i].LandingNodeKey)]; ok {
			out[i].Health = normalizeHealth(h)
		}
	}
	return out, nil
}

// GetNodeAccessLanding returns one landing with aggregate landing health, or
// domain.ErrNotFound. Paths are not attached.
func (s *Store) GetNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.NodeAccessLanding, error) {
	l, err := scanNodeAccessLandingRow(s.r.QueryRowContext(ctx,
		`SELECT `+nodeAccessLandingCols+` FROM node_access_landings WHERE landing_node_key = ?`, string(landing)))
	if err != nil {
		return domain.NodeAccessLanding{}, mapDBErr(err)
	}
	h, err := s.landingHealth(ctx, landing)
	if err != nil {
		return domain.NodeAccessLanding{}, err
	}
	l.Health = h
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

// CreateNodeAccessLandingWithPaths creates a landing and writes its initial
// active paths plus paths_updated_at in one transaction. Any failure rolls
// back the landing row as well, so no half-created landing remains.
func (s *Store) CreateNodeAccessLandingWithPaths(ctx context.Context, landing domain.NodeAccessLanding, now time.Time, build func(domain.NodeAccessLanding) []domain.NodeAccessPath) (domain.NodeAccessLanding, error) {
	if now.IsZero() {
		return domain.NodeAccessLanding{}, fmt.Errorf("%w: paths refresh time must not be zero", domain.ErrInvalid)
	}
	var created domain.NodeAccessLanding
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		c, err := tx.CreateNodeAccessLanding(ctx, landing)
		if err != nil {
			return err
		}
		paths := []domain.NodeAccessPath{}
		if build != nil {
			paths = build(c)
		}
		rt := now
		if _, err := tx.replaceNodeAccessPathsTx(ctx, c.LandingNodeKey, paths, &rt); err != nil {
			return err
		}
		loaded, err := tx.GetNodeAccessLanding(ctx, c.LandingNodeKey)
		if err != nil {
			return err
		}
		created = loaded
		return nil
	})
	if err != nil {
		return domain.NodeAccessLanding{}, err
	}
	return created, nil
}

// ReplaceNodeAccessPaths atomically reconciles the active path set of a
// landing if its revision matches expectRevision. Incoming paths are upserted
// with active=1; previously active tags absent from paths are soft-disabled
// (active=0) with their health rows retained for a later re-add. revision is
// never bumped. When refreshedAt is non-nil, paths_updated_at (and updated_at)
// is written in the same transaction. Returns whether the active tag set
// changed.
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
	for rows.Next() {
		var tag string
		if err := rows.Scan(&tag); err != nil {
			_ = rows.Close()
			return false, mapDBErr(err)
		}
		oldTags = append(oldTags, tag)
	}
	if err := mapDBErr(rows.Err()); err != nil {
		_ = rows.Close()
		return false, err
	}
	_ = rows.Close()

	newTags := make(map[string]bool, len(normalized))
	for _, p := range normalized {
		newTags[p.Tag] = true
	}
	changed := len(oldTags) != len(newTags)
	if !changed {
		for _, t := range oldTags {
			if !newTags[t] {
				changed = true
				break
			}
		}
	}

	now := fmtTime(nowUTC())
	for _, p := range normalized {
		hopsRaw, err := jsonMarshal(p.Hops)
		if err != nil {
			return false, fmt.Errorf("%w: encode path hops: %v", domain.ErrInvalid, err)
		}
		if _, err := s.w.ExecContext(ctx, `INSERT INTO node_access_paths
			(landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at)
			VALUES (?, ?, ?, ?, 1, ?, ?)
			ON CONFLICT(landing_node_key, tag) DO UPDATE SET
				relay_node_key = excluded.relay_node_key,
				hops = excluded.hops,
				active = 1,
				updated_at = excluded.updated_at`,
			string(landing), string(p.RelayNodeKey), string(hopsRaw), p.Tag, now, now); err != nil {
			return false, mapDBErr(err)
		}
	}
	for _, tag := range oldTags {
		if newTags[tag] {
			continue
		}
		if _, err := s.w.ExecContext(ctx, `UPDATE node_access_paths SET active = 0, updated_at = ? WHERE landing_node_key = ? AND tag = ? AND active = 1`,
			now, string(landing), tag); err != nil {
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

// DeleteNodeAccessLanding removes one landing (guarded by expectRevision),
// its cascade-deleted paths and path health rows, and its explicit
// target_health('landing', landing) row. Legacy chains rows and legacy
// target_health('chain') rows are never touched.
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
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM target_health WHERE target_kind = 'landing' AND target_id = ?`, string(landing)); err != nil {
			return mapDBErr(err)
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM node_access_landings WHERE landing_node_key = ?`, string(landing)); err != nil {
			return mapDBErr(err)
		}
		return nil
	})
}

// SetNodeAccessLandingHealth writes aggregate landing health into
// target_health under target_kind='landing' (never 'node').
func (s *Store) SetNodeAccessLandingHealth(ctx context.Context, landing domain.NodeKey, health domain.Health) error {
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		var exists int
		if err := tx.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_landings WHERE landing_node_key = ?`, string(landing)).Scan(&exists); err != nil {
			return mapDBErr(err)
		}
		if exists == 0 {
			return domain.ErrNotFound
		}
		return tx.writeHealth(ctx, "landing", string(landing), health)
	})
}

// ListNodeAccessPaths returns the active paths of a landing with their health
// snapshots attached (unknown when absent), ordered by tag.
func (s *Store) ListNodeAccessPaths(ctx context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	return s.listNodeAccessPaths(ctx, landing)
}

func (s *Store) listNodeAccessPaths(ctx context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_landings WHERE landing_node_key = ?`, string(landing)).Scan(&exists); err != nil {
		return nil, mapDBErr(err)
	}
	if exists == 0 {
		return nil, domain.ErrNotFound
	}
	rows, err := s.r.QueryContext(ctx, `SELECT p.landing_node_key, p.relay_node_key, p.hops, p.tag, p.active, p.created_at, p.updated_at,
			COALESCE(h.state, 'unknown'), h.latency_ms, COALESCE(h.ewma_ms, 0), COALESCE(h.p95_ms, 0), COALESCE(h.jitter_ms, 0),
			COALESCE(h.success_count, 0), COALESCE(h.failure_count, 0), COALESCE(h.consecutive_failures, 0), COALESCE(h.sample_count, 0),
			COALESCE(h.last_error, ''), h.checked_at, COALESCE(h.stale, 0), COALESCE(h.source, ''), h.cooldown_until,
			COALESCE(h.updated_at, ''), COALESCE(h.recent_samples, '[]')
		FROM node_access_paths p
		LEFT JOIN node_access_path_health h ON h.landing_node_key = p.landing_node_key AND h.tag = p.tag
		WHERE p.landing_node_key = ? AND p.active = 1
		ORDER BY p.tag`, string(landing))
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.NodeAccessPath, 0)
	for rows.Next() {
		p, err := scanNodeAccessPathJoinedRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, mapDBErr(rows.Err())
}

// ListAllNodeAccessPaths returns active paths grouped by landing_node_key with
// their health attached, using a fixed 2 SQL queries. Landings with no active
// paths are omitted from the map.
func (s *Store) ListAllNodeAccessPaths(ctx context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at
		FROM node_access_paths WHERE active = 1 ORDER BY landing_node_key, tag`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	out := make(map[domain.NodeKey][]domain.NodeAccessPath)
	for rows.Next() {
		p, err := scanNodeAccessPathRow(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		out[p.LandingNodeKey] = append(out[p.LandingNodeKey], p)
	}
	if err := mapDBErr(rows.Err()); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	healthRows, err := s.r.QueryContext(ctx, `SELECT h.landing_node_key, h.tag, `+nodeAccessPathHealthSelectCols+`
		FROM node_access_path_health h
		JOIN node_access_paths p ON p.landing_node_key = h.landing_node_key AND p.tag = h.tag AND p.active = 1
		ORDER BY h.landing_node_key, h.tag`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = healthRows.Close() }()
	health := make(map[domain.NodeKey]map[string]domain.NodeAccessPathHealth)
	for healthRows.Next() {
		var landingStr string
		tag, h, err := scanNodeAccessPathHealthRow(healthRows, &landingStr)
		if err != nil {
			return nil, err
		}
		lk := domain.NodeKey(landingStr)
		idx, ok := health[lk]
		if !ok {
			idx = make(map[string]domain.NodeAccessPathHealth)
			health[lk] = idx
		}
		idx[tag] = h
	}
	if err := mapDBErr(healthRows.Err()); err != nil {
		return nil, err
	}
	for lk, paths := range out {
		for i := range paths {
			if h, ok := health[lk][paths[i].Tag]; ok {
				paths[i].Health = h
			}
		}
	}
	return out, nil
}

// GetNodeAccessPathHealth returns health snapshots for the landing's active
// paths keyed by tag. Stage 1 returns map[string]domain.NodeAccessPathHealth
// because domain.PathHealthIndex still maps to the legacy type.
func (s *Store) GetNodeAccessPathHealth(ctx context.Context, landing domain.NodeKey) (domain.PathHealthIndex, error) {
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_landings WHERE landing_node_key = ?`, string(landing)).Scan(&exists); err != nil {
		return nil, mapDBErr(err)
	}
	if exists == 0 {
		return nil, domain.ErrNotFound
	}
	rows, err := s.r.QueryContext(ctx, `SELECT h.tag, `+nodeAccessPathHealthSelectCols+`
		FROM node_access_path_health h
		JOIN node_access_paths p ON p.landing_node_key = h.landing_node_key AND p.tag = h.tag AND p.active = 1
		WHERE h.landing_node_key = ? ORDER BY h.tag`, string(landing))
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	idx := map[string]domain.NodeAccessPathHealth{}
	for rows.Next() {
		tag, h, err := scanNodeAccessPathHealthRow(rows)
		if err != nil {
			return nil, err
		}
		idx[tag] = h
	}
	return idx, mapDBErr(rows.Err())
}

// SetNodeAccessPathHealth upserts the health snapshot of one active path.
func (s *Store) SetNodeAccessPathHealth(ctx context.Context, landing domain.NodeKey, tag string, health domain.NodeAccessPathHealth) error {
	if strings.TrimSpace(tag) == "" {
		return fmt.Errorf("%w: path tag is required", domain.ErrInvalid)
	}
	health, err := normalizeNodeAccessPathHealth(health)
	if err != nil {
		return err
	}
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		if err := checkActiveNodeAccessPathTx(ctx, tx, landing, tag); err != nil {
			return err
		}
		return upsertNodeAccessPathHealthTx(ctx, tx, landing, tag, health)
	})
}

// SetNodeAccessPathHealthBatch upserts health snapshots for one landing in a
// single transaction. Every tag must belong to an active path whose terminal
// tag matches; all guards pass before any row is written, so a guard failure
// writes nothing. An empty map still validates landing existence.
func (s *Store) SetNodeAccessPathHealthBatch(ctx context.Context, landing domain.NodeKey, health map[string]domain.NodeAccessPathHealth) error {
	if strings.TrimSpace(string(landing)) == "" {
		return fmt.Errorf("%w: landing_node_key is required", domain.ErrInvalid)
	}
	keys := make([]string, 0, len(health))
	normalized := make(map[string]domain.NodeAccessPathHealth, len(health))
	for tag, h := range health {
		if strings.TrimSpace(tag) == "" {
			return fmt.Errorf("%w: path tag is required", domain.ErrInvalid)
		}
		nh, err := normalizeNodeAccessPathHealth(h)
		if err != nil {
			return err
		}
		normalized[tag] = nh
		keys = append(keys, tag)
	}
	sort.Strings(keys)

	return s.inTxOrSelf(ctx, func(tx *Store) error {
		var exists int
		if err := tx.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_landings WHERE landing_node_key = ?`, string(landing)).Scan(&exists); err != nil {
			return mapDBErr(err)
		}
		if exists == 0 {
			return domain.ErrNotFound
		}
		for _, tag := range keys {
			if err := checkActiveNodeAccessPathTx(ctx, tx, landing, tag); err != nil {
				return err
			}
		}
		for _, tag := range keys {
			if err := upsertNodeAccessPathHealthTx(ctx, tx, landing, tag, normalized[tag]); err != nil {
				return err
			}
		}
		return nil
	})
}

func checkActiveNodeAccessPathTx(ctx context.Context, tx *Store, landing domain.NodeKey, tag string) error {
	var hopsRaw string
	err := tx.r.QueryRowContext(ctx, `SELECT hops FROM node_access_paths WHERE landing_node_key = ? AND tag = ? AND active = 1`,
		string(landing), tag).Scan(&hopsRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: path %q is not active for landing %q", domain.ErrNotFound, tag, landing)
	}
	if err != nil {
		return mapDBErr(err)
	}
	hops := []domain.NodeKey{}
	if strings.TrimSpace(hopsRaw) != "" {
		if err := decodeUseNumber([]byte(hopsRaw), &hops); err != nil {
			return fmt.Errorf("%w: decode path %q hops: %v", domain.ErrInvalid, tag, err)
		}
	}
	if domain.PathTerminalTag(hops) != tag {
		return fmt.Errorf("%w: path tag %q does not match hops", domain.ErrInvalid, tag)
	}
	return nil
}

func landingHealthRow(sc interface{ Scan(...any) error }) (domain.Health, error) {
	h, _, err := scanHealth(sc)
	if err != nil {
		return domain.Health{}, err
	}
	return normalizeHealth(h), nil
}

func (s *Store) landingHealth(ctx context.Context, landing domain.NodeKey) (domain.Health, error) {
	h, err := landingHealthRow(s.r.QueryRowContext(ctx, `SELECT `+healthCols+` FROM target_health WHERE target_kind = 'landing' AND target_id = ?`, string(landing)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Health{State: domain.HealthUnknown}, nil
	}
	if err != nil {
		return domain.Health{}, mapDBErr(err)
	}
	return h, nil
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
	l.Health = domain.Health{State: domain.HealthUnknown}
	return l, nil
}

func scanNodeAccessPathRow(sc interface{ Scan(...any) error }) (domain.NodeAccessPath, error) {
	var p domain.NodeAccessPath
	var landingKey, relayKey, hopsRaw, createdAt, updatedAt string
	var active int
	if err := sc.Scan(&landingKey, &relayKey, &hopsRaw, &p.Tag, &active, &createdAt, &updatedAt); err != nil {
		return domain.NodeAccessPath{}, mapDBErr(err)
	}
	p.LandingNodeKey = domain.NodeKey(landingKey)
	p.RelayNodeKey = domain.NodeKey(relayKey)
	p.Active = active == 1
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
	p.Health = domain.NodeAccessPathHealth{State: domain.HealthUnknown}
	return p, nil
}

func scanNodeAccessPathJoinedRow(rows *sql.Rows) (domain.NodeAccessPath, error) {
	var p domain.NodeAccessPath
	var landingKey, relayKey, hopsRaw, createdAt, updatedAt string
	var active int
	var hState, lastErr, src, hUpdated, recentRaw string
	var latency sql.NullInt64
	var ewma, p95, jitter float64
	var succ, fail, cfail, samples, stale int
	var checked, cooldown sql.NullString
	if err := rows.Scan(&landingKey, &relayKey, &hopsRaw, &p.Tag, &active, &createdAt, &updatedAt,
		&hState, &latency, &ewma, &p95, &jitter, &succ, &fail, &cfail, &samples,
		&lastErr, &checked, &stale, &src, &cooldown, &hUpdated, &recentRaw); err != nil {
		return domain.NodeAccessPath{}, mapDBErr(err)
	}
	p.LandingNodeKey = domain.NodeKey(landingKey)
	p.RelayNodeKey = domain.NodeKey(relayKey)
	p.Active = active == 1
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
	h, err := buildNodeAccessPathHealth(hState, latency, ewma, p95, jitter, succ, fail, cfail, samples, lastErr, checked, stale, src, cooldown, hUpdated, recentRaw, p.Tag)
	if err != nil {
		return domain.NodeAccessPath{}, err
	}
	p.Health = h
	return p, nil
}

func scanNodeAccessPathHealthRow(sc interface{ Scan(...any) error }, prefix ...any) (string, domain.NodeAccessPathHealth, error) {
	var (
		tag, state, lastErr, src, updated, recentRaw string
		latency                                      sql.NullInt64
		ewma, p95, jitter                            float64
		succ, fail, cfail, samples                   int
		stale                                        int
		checked, cooldown                            sql.NullString
	)
	dest := make([]any, 0, len(prefix)+17)
	dest = append(dest, prefix...)
	dest = append(dest, &tag, &state, &latency, &ewma, &p95, &jitter,
		&succ, &fail, &cfail, &samples, &lastErr,
		&checked, &stale, &src, &cooldown, &updated, &recentRaw)
	if err := sc.Scan(dest...); err != nil {
		return "", domain.NodeAccessPathHealth{}, mapDBErr(err)
	}
	h, err := buildNodeAccessPathHealth(state, latency, ewma, p95, jitter, succ, fail, cfail, samples, lastErr, checked, stale, src, cooldown, updated, recentRaw, tag)
	if err != nil {
		return "", domain.NodeAccessPathHealth{}, err
	}
	return tag, h, nil
}

func buildNodeAccessPathHealth(state string, latency sql.NullInt64, ewma, p95, jitter float64, succ, fail, cfail, samples int,
	lastErr string, checked sql.NullString, stale int, src string, cooldown sql.NullString, updated, recentRaw, tag string) (domain.NodeAccessPathHealth, error) {
	h := domain.NodeAccessPathHealth{
		State:               domain.HealthState(state),
		EWMAms:              ewma,
		P95ms:               p95,
		JitterMS:            jitter,
		SuccessCount:        succ,
		FailureCount:        fail,
		ConsecutiveFailures: cfail,
		SampleCount:         samples,
		LastError:           lastErr,
		CheckedAt:           parseTimePtr(checked),
		Stale:               stale == 1,
		Source:              src,
		CooldownUntil:       parseTimePtr(cooldown),
		UpdatedAt:           parseTime(updated),
	}
	if strings.TrimSpace(recentRaw) != "" {
		var recent []domain.NodeAccessPathSample
		if err := decodeUseNumber([]byte(recentRaw), &recent); err != nil {
			return domain.NodeAccessPathHealth{}, fmt.Errorf("store: decode path health %s recent_samples: %w", tag, err)
		}
		if len(recent) > 0 {
			h.RecentSamples = recent
		}
	}
	if h.State == "" {
		h.State = domain.HealthUnknown
	}
	if latency.Valid {
		v := latency.Int64
		h.LatencyMS = &v
	}
	return h, nil
}

func normalizeNodeAccessPaths(landing domain.NodeKey, paths []domain.NodeAccessPath) ([]domain.NodeAccessPath, error) {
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
		normalized[i] = p
	}
	return normalized, nil
}

func normalizeNodeAccessPathHealth(health domain.NodeAccessPathHealth) (domain.NodeAccessPathHealth, error) {
	if health.State == "" {
		health.State = domain.HealthUnknown
	}
	if !health.State.Valid() {
		return domain.NodeAccessPathHealth{}, fmt.Errorf("%w: invalid path health state %q", domain.ErrInvalid, health.State)
	}
	return health, nil
}

func upsertNodeAccessPathHealthTx(ctx context.Context, tx *Store, landing domain.NodeKey, tag string, health domain.NodeAccessPathHealth) error {
	updated := health.UpdatedAt
	if updated.IsZero() {
		updated = nowUTC()
	}
	var latency any
	if health.LatencyMS != nil {
		latency = *health.LatencyMS
	}
	samples := domain.TrimNodeAccessPathSamples(health.RecentSamples)
	if samples == nil {
		samples = []domain.NodeAccessPathSample{}
	}
	recentRaw, err := jsonMarshal(samples)
	if err != nil {
		return fmt.Errorf("store: encode path health recent_samples: %w", err)
	}
	_, err = tx.w.ExecContext(ctx, `INSERT INTO node_access_path_health
		(landing_node_key, tag, state, latency_ms, ewma_ms, p95_ms, jitter_ms, success_count, failure_count,
		 consecutive_failures, sample_count, last_error, checked_at, stale, source, cooldown_until, updated_at, recent_samples)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(landing_node_key, tag) DO UPDATE SET
			state = excluded.state,
			latency_ms = excluded.latency_ms,
			ewma_ms = excluded.ewma_ms,
			p95_ms = excluded.p95_ms,
			jitter_ms = excluded.jitter_ms,
			success_count = excluded.success_count,
			failure_count = excluded.failure_count,
			consecutive_failures = excluded.consecutive_failures,
			sample_count = excluded.sample_count,
			last_error = excluded.last_error,
			checked_at = excluded.checked_at,
			stale = excluded.stale,
			source = excluded.source,
			cooldown_until = excluded.cooldown_until,
			updated_at = excluded.updated_at,
			recent_samples = excluded.recent_samples`,
		string(landing), tag, string(health.State), latency, health.EWMAms, health.P95ms, health.JitterMS,
		health.SuccessCount, health.FailureCount, health.ConsecutiveFailures, health.SampleCount,
		health.LastError, fmtTimePtr(health.CheckedAt), boolInt(health.Stale), health.Source,
		fmtTimePtr(health.CooldownUntil), fmtTime(updated), string(recentRaw))
	return mapDBErr(err)
}
