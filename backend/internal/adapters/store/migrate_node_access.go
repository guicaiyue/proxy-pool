package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessMigrationMarkerKey is a standalone settings KV row (NOT part of
// the key='control' JSON document, so settingsDoc serialization never drops
// it). It is written in the same transaction as the copied rows and is the
// ONLY criterion for skipping the copy: never infer "already migrated" from
// new tables being empty, or deleting all landings and restarting would
// resurrect them from the retained legacy tables.
const nodeAccessMigrationMarkerKey = "migration.node_access_tables"

type nodeAccessMigrationSummary struct {
	Landings            int `json:"landings"`
	Paths               int `json:"paths"`
	PathHealth          int `json:"path_health"`
	SkippedLandingRows  int `json:"skipped_landing_rows"`
	SkippedPathsInvalid int `json:"skipped_paths_invalid"`
	SkippedPathsDup     int `json:"skipped_paths_dup"`
	SkippedOrphanPaths  int `json:"skipped_orphan_paths"`
	SkippedOrphanHealth int `json:"skipped_orphan_health"`
}

type legacyNodeAccessChainRow struct {
	id             int64
	landing        string
	hopsRaw        string
	pathsUpdatedAt string
	createdAt      string
	updatedAt      string
	revision       int64
}

type mappedNodeAccessPath struct {
	landing   string
	tag       string
	relay     string
	hopsRaw   string
	active    int
	createdAt string
	updatedAt string
}

type legacyCandidateKey struct {
	chainID int64
	pathKey string
}

type legacyNodeAccessCandidateRow struct {
	id        int64
	chainID   int64
	pathKey   string
	hopsRaw   string
	active    int
	createdAt string
	updatedAt string
}

type legacyNodeAccessHealthRow struct {
	chainID            int64
	pathKey            string
	state              string
	latency            sql.NullInt64
	ewma, p95, jitter  float64
	succ, fail, cfail  int64
	samples            int64
	lastErr            string
	checkedAt, cdUntil sql.NullString
	stale              int
	src                string
	updatedAt          string
	recentRaw          string
}

// migrateNodeAccessTables copies surviving legacy node chains, their
// candidates (including active=0 rows) and matching candidate health into the
// 0010 node_access_* tables exactly once. Legacy tables are only read: rows
// are never deleted or updated there.
func migrateNodeAccessTables(ctx context.Context, db *sql.DB) (err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin node access migration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// (a) Marker already committed -> never copy again.
	var markerVal string
	err = tx.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, nodeAccessMigrationMarkerKey).Scan(&markerVal)
	if err == nil {
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("store: read node access migration marker: %w", err)
	}

	var sum nodeAccessMigrationSummary

	// (b) Legacy tables may already be dropped by a later cleanup migration:
	//     stamp the marker and exit without error.
	var hasChains int
	if err = tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='chains'`).Scan(&hasChains); err != nil {
		return fmt.Errorf("store: check legacy chains table: %w", err)
	}

	if hasChains > 0 {
		// Read all legacy rows before writing so no open cursor shares the
		// single write connection with an Exec statement.
		chainList, err := readLegacyNodeAccessChains(ctx, tx)
		if err != nil {
			return err
		}

		// Winner per landing_node_key: lowest legacy chain id (ORDER BY id ASC).
		winnerByLanding := make(map[string]bool, len(chainList))
		winnerByID := make(map[int64]legacyNodeAccessChainRow, len(chainList))
		winners := make([]legacyNodeAccessChainRow, 0, len(chainList))
		for _, r := range chainList {
			r.landing = strings.TrimSpace(r.landing)
			if winnerByLanding[r.landing] {
				sum.SkippedLandingRows++
				continue
			}
			winnerByLanding[r.landing] = true
			winnerByID[r.id] = r
			winners = append(winners, r)
		}

		// (d) Insert node_access_landings first (FK parent).
		for _, r := range winners {
			hopsOut := "[]"
			var hops []domain.NodeKey
			if herr := decodeUseNumber([]byte(r.hopsRaw), &hops); herr == nil && hops != nil {
				if raw, merr := jsonMarshal(hops); merr == nil {
					hopsOut = string(raw)
				}
			}
			var pUpdated any
			if r.pathsUpdatedAt != "" {
				pUpdated = r.pathsUpdatedAt
			}
			rev := r.revision
			if rev < 1 {
				rev = 1
			}
			if _, err = tx.ExecContext(ctx, `
				INSERT INTO node_access_landings
					(landing_node_key, hops, paths_updated_at, revision, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT(landing_node_key) DO NOTHING`,
				r.landing, hopsOut, pUpdated, rev, r.createdAt, r.updatedAt); err != nil {
				return fmt.Errorf("store: insert migrated landing %s: %w", r.landing, err)
			}
			sum.Landings++
		}

		// (e) Candidates of winning chains only; map (chain_id, path_key) ->
		//     migrated (landing, tag) so health rows can be matched by tag.
		//     Legacy chain_candidates has a FK to chains with ON DELETE
		//     CASCADE, so true orphan candidates normally cannot exist, but
		//     non-winner-chain candidates are skipped and counted too.
		candList, err := readLegacyNodeAccessCandidates(ctx, tx)
		if err != nil {
			return err
		}
		validByChainPath := make(map[legacyCandidateKey]mappedNodeAccessPath, len(candList))
		seenTag := make(map[[2]string]bool, len(candList))
		for _, c := range candList {
			r, ok := winnerByID[c.chainID]
			if !ok {
				sum.SkippedOrphanPaths++
				continue
			}
			hopsOut, tag, relay, ok := parseAndValidateNodeAccessHops(c.hopsRaw, r.landing)
			if !ok {
				sum.SkippedPathsInvalid++
				continue
			}
			tk := [2]string{r.landing, tag}
			if seenTag[tk] {
				sum.SkippedPathsDup++
				continue
			}
			seenTag[tk] = true
			active := 0
			if c.active != 0 {
				active = 1
			}
			mp := mappedNodeAccessPath{
				landing: r.landing, tag: tag, relay: relay, hopsRaw: hopsOut,
				active: active, createdAt: c.createdAt, updatedAt: c.updatedAt,
			}
			validByChainPath[legacyCandidateKey{chainID: c.chainID, pathKey: c.pathKey}] = mp
			if _, err = tx.ExecContext(ctx, `
				INSERT INTO node_access_paths
					(landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(landing_node_key, tag) DO NOTHING`,
				mp.landing, mp.relay, mp.hopsRaw, mp.tag, mp.active, mp.createdAt, mp.updatedAt); err != nil {
				return fmt.Errorf("store: insert migrated path %s/%s: %w", mp.landing, mp.tag, err)
			}
			sum.Paths++
		}

		// (f) Copy health ONLY for mapped candidate keys (includes active=0
		//     migrated paths). Orphan health rows (path_key not present among
		//     valid migrated candidates) stay untouched in the legacy table.
		healthList, err := readLegacyNodeAccessHealth(ctx, tx)
		if err != nil {
			return err
		}
		for _, h := range healthList {
			mp, ok := validByChainPath[legacyCandidateKey{chainID: h.chainID, pathKey: h.pathKey}]
			if !ok {
				sum.SkippedOrphanHealth++
				continue
			}
			state := h.state
			if !domain.HealthState(state).Valid() {
				state = string(domain.HealthUnknown)
			}
			stale := 0
			if h.stale == 1 {
				stale = 1
			}
			recentOut := sanitizeMigratedRecentSamples(h.recentRaw)
			if _, err = tx.ExecContext(ctx, `
				INSERT INTO node_access_path_health
					(landing_node_key, tag, state, latency_ms, ewma_ms, p95_ms, jitter_ms,
					 success_count, failure_count, consecutive_failures, sample_count,
					 last_error, checked_at, stale, source, cooldown_until, updated_at, recent_samples)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(landing_node_key, tag) DO NOTHING`,
				mp.landing, mp.tag, state, h.latency, h.ewma, h.p95, h.jitter,
				h.succ, h.fail, h.cfail, h.samples,
				h.lastErr, h.checkedAt, stale, h.src, h.cdUntil, h.updatedAt, recentOut); err != nil {
				return fmt.Errorf("store: insert migrated path health %s/%s: %w", mp.landing, mp.tag, err)
			}
			sum.PathHealth++
		}
	}

	// (g) Marker summary JSON, FK check inside the tx, then commit.
	markerJSON, err := jsonMarshal(sum)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `
		INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(key) DO NOTHING`, nodeAccessMigrationMarkerKey, string(markerJSON), fmtTime(nowUTC())); err != nil {
		return fmt.Errorf("store: write node access migration marker: %w", err)
	}
	if err = checkNodeAccessMigrationFK(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

func readLegacyNodeAccessChains(ctx context.Context, tx *sql.Tx) ([]legacyNodeAccessChainRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT id, landing_node_key, hops, COALESCE(candidates_updated_at, ''),
		       created_at, updated_at, revision
		FROM chains
		WHERE mode = 'node' AND TRIM(COALESCE(landing_node_key, '')) <> ''
		ORDER BY id ASC`)
	if err != nil {
		return nil, fmt.Errorf("store: query legacy node chains: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []legacyNodeAccessChainRow
	for rows.Next() {
		var r legacyNodeAccessChainRow
		if err := rows.Scan(&r.id, &r.landing, &r.hopsRaw, &r.pathsUpdatedAt, &r.createdAt, &r.updatedAt, &r.revision); err != nil {
			return nil, fmt.Errorf("store: scan legacy node chain: %w", err)
		}
		out = append(out, r)
	}
	return out, mapDBErr(rows.Err())
}

func readLegacyNodeAccessCandidates(ctx context.Context, tx *sql.Tx) ([]legacyNodeAccessCandidateRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT id, chain_id, path_key, hops, active, created_at, updated_at
		FROM chain_candidates
		ORDER BY chain_id ASC, active DESC, updated_at DESC, id ASC`)
	if err != nil {
		return nil, fmt.Errorf("store: query legacy chain candidates: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []legacyNodeAccessCandidateRow
	for rows.Next() {
		var c legacyNodeAccessCandidateRow
		if err := rows.Scan(&c.id, &c.chainID, &c.pathKey, &c.hopsRaw, &c.active, &c.createdAt, &c.updatedAt); err != nil {
			return nil, fmt.Errorf("store: scan legacy chain candidate: %w", err)
		}
		out = append(out, c)
	}
	return out, mapDBErr(rows.Err())
}

func readLegacyNodeAccessHealth(ctx context.Context, tx *sql.Tx) ([]legacyNodeAccessHealthRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT chain_id, path_key, state, latency_ms, ewma_ms, p95_ms, jitter_ms,
		       success_count, failure_count, consecutive_failures, sample_count,
		       last_error, checked_at, stale, source, cooldown_until, updated_at,
		       COALESCE(recent_samples, '[]')
		FROM chain_candidate_health
		ORDER BY chain_id ASC, path_key ASC`)
	if err != nil {
		return nil, fmt.Errorf("store: query legacy chain candidate health: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []legacyNodeAccessHealthRow
	for rows.Next() {
		var h legacyNodeAccessHealthRow
		if err := rows.Scan(&h.chainID, &h.pathKey, &h.state, &h.latency, &h.ewma, &h.p95, &h.jitter,
			&h.succ, &h.fail, &h.cfail, &h.samples,
			&h.lastErr, &h.checkedAt, &h.stale, &h.src, &h.cdUntil, &h.updatedAt, &h.recentRaw); err != nil {
			return nil, fmt.Errorf("store: scan legacy chain candidate health: %w", err)
		}
		out = append(out, h)
	}
	return out, mapDBErr(rows.Err())
}

func parseAndValidateNodeAccessHops(hopsRaw, landingStr string) (hopsOut, tag, relay string, ok bool) {
	hops := []domain.NodeKey{}
	if err := decodeUseNumber([]byte(hopsRaw), &hops); err != nil || hops == nil {
		return "", "", "", false
	}
	landing := domain.NodeKey(landingStr)
	if err := domain.ValidateNodeAccessHops(hops, landing); err != nil {
		return "", "", "", false
	}
	tag = domain.PathTerminalTag(hops)
	if tag == "" {
		return "", "", "", false
	}
	if len(hops) == 2 {
		relay = string(hops[0])
	}
	raw, err := jsonMarshal(hops)
	if err != nil {
		return "", "", "", false
	}
	return string(raw), tag, relay, true
}

func sanitizeMigratedRecentSamples(raw string) string {
	samples := []domain.NodeAccessPathSample{}
	if strings.TrimSpace(raw) != "" {
		var decoded []domain.NodeAccessPathSample
		if err := decodeUseNumber([]byte(raw), &decoded); err == nil && decoded != nil {
			samples = decoded
		}
	}
	samples = domain.TrimNodeAccessPathSamples(samples)
	if samples == nil {
		samples = []domain.NodeAccessPathSample{}
	}
	out, err := jsonMarshal(samples)
	if err != nil {
		return "[]"
	}
	return string(out)
}

func checkNodeAccessMigrationFK(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `PRAGMA foreign_key_check`)
	if err != nil {
		return fmt.Errorf("store: node access migration foreign_key_check: %w", err)
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		var tbl, parent string
		var rowid, fkid sql.NullInt64
		_ = rows.Scan(&tbl, &rowid, &parent, &fkid)
		return fmt.Errorf("store: node access migration foreign_key_check failed on %s -> %s", tbl, parent)
	}
	return mapDBErr(rows.Err())
}
