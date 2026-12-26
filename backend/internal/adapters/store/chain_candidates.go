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

// ReplaceNodeChainCandidates replaces a node chain's active candidates only if
// the chain still has expectRevision at commit time. The revision check,
// candidate rows and candidates_updated_at write run in one transaction: a
// stale refresh built from an older chain snapshot (for example after a
// candidate_limit shrink committed) fails as a precondition conflict instead of
// overwriting newer candidates. Callers treat the conflict as a failed refresh
// and retry from fresh chain state.
func (s *Store) ReplaceNodeChainCandidates(ctx context.Context, chainID int64, expectRevision string, candidates []domain.ChainCandidate, refreshedAt *time.Time) error {
	if refreshedAt != nil && refreshedAt.IsZero() {
		return fmt.Errorf("%w: candidate refresh time must not be zero", domain.ErrInvalid)
	}
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		var mode, revision string
		err := tx.r.QueryRowContext(ctx, `SELECT mode, revision FROM chains WHERE id = ?`, chainID).Scan(&mode, &revision)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNotFound
		}
		if err != nil {
			return mapDBErr(err)
		}
		if revision != expectRevision {
			return precondition(revision)
		}
		if domain.ChainMode(mode) != domain.ChainModeNode {
			return fmt.Errorf("%w: chain %d is not node mode", domain.ErrInvalid, chainID)
		}
		return tx.ReplaceChainCandidates(ctx, chainID, candidates, refreshedAt)
	})
}

// ReplaceChainCandidates upserts the active candidate paths for a chain.
// Candidates are matched by (chain_id, path_key), so candidate IDs and health
// rows for paths that remain keep their identity. Paths absent from candidates
// are removed; their health rows are retained for a later re-add and are
// removed only when the chain itself is deleted.
//
// When refreshedAt is non-nil the chain's candidates_updated_at is written in
// the same transaction as the candidate rows: a failed timestamp write rolls
// back the whole replacement, leaving the previous candidates, refresh time
// and health intact. A nil refreshedAt skips the timestamp update. The caller
// supplies the time (the app passes its injected clock); a non-nil zero time is
// rejected instead of falling back to the store clock.
func (s *Store) ReplaceChainCandidates(ctx context.Context, chainID int64, candidates []domain.ChainCandidate, refreshedAt *time.Time) error {
	normalized := make([]domain.ChainCandidate, len(candidates))
	seenPath := make(map[string]struct{}, len(candidates))
	seenSlot := make(map[int]struct{}, len(candidates))
	for i, c := range candidates {
		if c.ChainID != 0 && c.ChainID != chainID {
			return fmt.Errorf("%w: candidate chain_id %d does not match chain %d", domain.ErrInvalid, c.ChainID, chainID)
		}
		if strings.TrimSpace(c.PathKey) == "" {
			return fmt.Errorf("%w: candidate path_key is required", domain.ErrInvalid)
		}
		if err := domain.ValidateChainHops(c.Hops); err != nil {
			return err
		}
		if c.Slot < 0 {
			return fmt.Errorf("%w: candidate slot must be non-negative", domain.ErrInvalid)
		}
		if _, dup := seenPath[c.PathKey]; dup {
			return fmt.Errorf("%w: duplicate candidate path_key %q", domain.ErrInvalid, c.PathKey)
		}
		if _, dup := seenSlot[c.Slot]; dup {
			return fmt.Errorf("%w: duplicate candidate slot %d", domain.ErrInvalid, c.Slot)
		}
		seenPath[c.PathKey] = struct{}{}
		seenSlot[c.Slot] = struct{}{}
		c.ChainID = chainID
		c.Active = true
		normalized[i] = c
	}
	if refreshedAt != nil && refreshedAt.IsZero() {
		return fmt.Errorf("%w: candidate refresh time must not be zero", domain.ErrInvalid)
	}

	return s.inTxOrSelf(ctx, func(tx *Store) error {
		var mode, landing string
		err := tx.r.QueryRowContext(ctx, `SELECT mode, landing_node_key FROM chains WHERE id = ?`, chainID).Scan(&mode, &landing)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNotFound
		}
		if err != nil {
			return mapDBErr(err)
		}
		if domain.ChainMode(mode) == domain.ChainModeNode {
			for _, c := range normalized {
				if err := domain.ValidateNodeChainCandidate(chainID, domain.NodeKey(landing), c.Hops); err != nil {
					return err
				}
				if want := domain.NodeChainPathKey(chainID, domain.NodeKey(landing), c.Hops); c.PathKey != want {
					return fmt.Errorf("%w: node-chain candidate path_key %q does not match hops", domain.ErrInvalid, c.PathKey)
				}
			}
		}
		rows, err := tx.r.QueryContext(ctx, `SELECT path_key FROM chain_candidates WHERE chain_id = ?`, chainID)
		if err != nil {
			return mapDBErr(err)
		}
		existing := make([]string, 0)
		for rows.Next() {
			var pathKey string
			if err := rows.Scan(&pathKey); err != nil {
				_ = rows.Close()
				return mapDBErr(err)
			}
			existing = append(existing, pathKey)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return mapDBErr(err)
		}
		_ = rows.Close()
		for _, pathKey := range existing {
			if _, keep := seenPath[pathKey]; keep {
				continue
			}
			if _, err := tx.w.ExecContext(ctx, `DELETE FROM chain_candidates WHERE chain_id = ? AND path_key = ?`, chainID, pathKey); err != nil {
				return mapDBErr(err)
			}
		}

		// Move retained rows to temporary negative slots so a slot swap or
		// compaction cannot violate UNIQUE(chain_id, slot) while upserting.
		if _, err := tx.w.ExecContext(ctx, `UPDATE chain_candidates SET slot = -id - 1 WHERE chain_id = ?`, chainID); err != nil {
			return mapDBErr(err)
		}
		now := fmtTime(nowUTC())
		for _, c := range normalized {
			hopsRaw, err := jsonMarshal(c.Hops)
			if err != nil {
				return fmt.Errorf("%w: encode candidate hops: %v", domain.ErrInvalid, err)
			}
			if _, err := tx.w.ExecContext(ctx, `INSERT INTO chain_candidates (chain_id, slot, hops, path_key, active, created_at, updated_at)
				VALUES (?, ?, ?, ?, 1, ?, ?)
				ON CONFLICT(chain_id, path_key) DO UPDATE SET
					slot = excluded.slot,
					hops = excluded.hops,
					active = 1,
					updated_at = excluded.updated_at`,
				chainID, c.Slot, string(hopsRaw), c.PathKey, now, now); err != nil {
				return mapDBErr(err)
			}
		}
		if refreshedAt != nil {
			res, err := tx.w.ExecContext(ctx, `UPDATE chains SET candidates_updated_at=? WHERE id=?`, fmtTime(*refreshedAt), chainID)
			if err != nil {
				return mapDBErr(err)
			}
			if n, err := res.RowsAffected(); err != nil {
				return mapDBErr(err)
			} else if n == 0 {
				return domain.ErrNotFound
			}
		}
		return nil
	})
}

// ListChainCandidates returns the active candidate paths of a chain with their
// health snapshots, ordered by slot then id.
func (s *Store) ListChainCandidates(ctx context.Context, chainID int64) ([]domain.ChainCandidate, error) {
	candidates, err := s.listChainCandidates(ctx, chainID)
	if err != nil {
		return nil, err
	}
	health, err := s.GetChainCandidateHealth(ctx, chainID)
	if err != nil {
		return nil, err
	}
	for i := range candidates {
		h := domain.ChainCandidateHealth{State: domain.HealthUnknown}
		if v, ok := health[candidates[i].PathKey]; ok {
			h = v
		}
		candidates[i].Health = h
	}
	return candidates, nil
}

func (s *Store) listChainCandidates(ctx context.Context, chainID int64) ([]domain.ChainCandidate, error) {
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains WHERE id = ?`, chainID).Scan(&exists); err != nil {
		return nil, mapDBErr(err)
	}
	if exists == 0 {
		return nil, domain.ErrNotFound
	}
	rows, err := s.r.QueryContext(ctx, `SELECT id, chain_id, slot, hops, path_key, active
		FROM chain_candidates WHERE chain_id = ? AND active = 1 ORDER BY slot, id`, chainID)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.ChainCandidate, 0)
	for rows.Next() {
		var c domain.ChainCandidate
		var hopsRaw string
		var active int
		if err := rows.Scan(&c.ID, &c.ChainID, &c.Slot, &hopsRaw, &c.PathKey, &active); err != nil {
			return nil, mapDBErr(err)
		}
		c.Active = active == 1
		c.Hops = []domain.NodeKey{}
		if strings.TrimSpace(hopsRaw) != "" {
			if err := decodeUseNumber([]byte(hopsRaw), &c.Hops); err != nil {
				return nil, fmt.Errorf("store: decode chain candidate %d hops: %w", c.ID, err)
			}
		}
		if c.Hops == nil {
			c.Hops = []domain.NodeKey{}
		}
		c.Health = domain.ChainCandidateHealth{State: domain.HealthUnknown}
		out = append(out, c)
	}
	return out, mapDBErr(rows.Err())
}

// GetChainCandidateHealth returns health snapshots for the chain's active
// candidate paths, keyed by path_key.
func (s *Store) GetChainCandidateHealth(ctx context.Context, chainID int64) (domain.PathHealthIndex, error) {
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains WHERE id = ?`, chainID).Scan(&exists); err != nil {
		return nil, mapDBErr(err)
	}
	if exists == 0 {
		return nil, domain.ErrNotFound
	}
	rows, err := s.r.QueryContext(ctx, `SELECT h.path_key, h.state, h.latency_ms, h.ewma_ms, h.p95_ms, h.jitter_ms,
			h.success_count, h.failure_count, h.consecutive_failures, h.sample_count, h.last_error,
			h.checked_at, h.stale, h.source, h.cooldown_until, h.updated_at, h.recent_samples
		FROM chain_candidate_health h
		JOIN chain_candidates c ON c.chain_id = h.chain_id AND c.path_key = h.path_key AND c.active = 1
		WHERE h.chain_id = ? ORDER BY h.path_key`, chainID)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	idx := domain.PathHealthIndex{}
	for rows.Next() {
		var (
			pathKey, state, lastError, source, updated, recentRaw string
			latency                                               sql.NullInt64
			ewma, p95, jitter                                     float64
			success, failure, consecutive, samples                int
			stale                                                 int
			checked, cooldown                                     sql.NullString
		)
		if err := rows.Scan(&pathKey, &state, &latency, &ewma, &p95, &jitter,
			&success, &failure, &consecutive, &samples, &lastError,
			&checked, &stale, &source, &cooldown, &updated, &recentRaw); err != nil {
			return nil, mapDBErr(err)
		}
		h := domain.ChainCandidateHealth{
			State:               domain.HealthState(state),
			EWMAms:              ewma,
			P95ms:               p95,
			JitterMS:            jitter,
			SuccessCount:        success,
			FailureCount:        failure,
			ConsecutiveFailures: consecutive,
			SampleCount:         samples,
			LastError:           lastError,
			CheckedAt:           parseTimePtr(checked),
			Stale:               stale == 1,
			Source:              source,
			CooldownUntil:       parseTimePtr(cooldown),
			UpdatedAt:           parseTime(updated),
		}
		if strings.TrimSpace(recentRaw) != "" {
			var samples []domain.ChainCandidateSample
			if err := decodeUseNumber([]byte(recentRaw), &samples); err != nil {
				return nil, fmt.Errorf("store: decode chain candidate health %s recent_samples: %w", pathKey, err)
			}
			if len(samples) > 0 {
				h.RecentSamples = samples
			}
		}
		if h.State == "" {
			h.State = domain.HealthUnknown
		}
		if latency.Valid {
			v := latency.Int64
			h.LatencyMS = &v
		}
		idx[pathKey] = h
	}
	return idx, mapDBErr(rows.Err())
}

// normalizeChainCandidateHealth applies the default unknown state and rejects
// invalid health states before any database write.
func normalizeChainCandidateHealth(health domain.ChainCandidateHealth) (domain.ChainCandidateHealth, error) {
	if health.State == "" {
		health.State = domain.HealthUnknown
	}
	if !health.State.Valid() {
		return domain.ChainCandidateHealth{}, fmt.Errorf("%w: invalid candidate health state %q", domain.ErrInvalid, health.State)
	}
	return health, nil
}

// upsertChainCandidateHealthTx writes one health snapshot inside the caller's
// transaction. The caller is responsible for all guards.
func upsertChainCandidateHealthTx(ctx context.Context, tx *Store, chainID int64, pathKey string, health domain.ChainCandidateHealth) error {
	updated := health.UpdatedAt
	if updated.IsZero() {
		updated = nowUTC()
	}
	var latency any
	if health.LatencyMS != nil {
		latency = *health.LatencyMS
	}
	samples := domain.TrimChainCandidateSamples(health.RecentSamples)
	if samples == nil {
		samples = []domain.ChainCandidateSample{}
	}
	recentRaw, err := jsonMarshal(samples)
	if err != nil {
		return fmt.Errorf("store: encode chain candidate health recent_samples: %w", err)
	}
	_, err = tx.w.ExecContext(ctx, `INSERT INTO chain_candidate_health
		(chain_id, path_key, state, latency_ms, ewma_ms, p95_ms, jitter_ms, success_count, failure_count,
		 consecutive_failures, sample_count, last_error, checked_at, stale, source, cooldown_until, updated_at, recent_samples)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(chain_id, path_key) DO UPDATE SET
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
		chainID, pathKey, string(health.State), latency, health.EWMAms, health.P95ms, health.JitterMS,
		health.SuccessCount, health.FailureCount, health.ConsecutiveFailures, health.SampleCount,
		health.LastError, fmtTimePtr(health.CheckedAt), boolInt(health.Stale), health.Source,
		fmtTimePtr(health.CooldownUntil), fmtTime(updated), string(recentRaw))
	return mapDBErr(err)
}

// SetChainCandidateHealth upserts the health snapshot of one active candidate
// path. Unknown chains or candidate paths return domain.ErrNotFound.
func (s *Store) SetChainCandidateHealth(ctx context.Context, chainID int64, pathKey string, health domain.ChainCandidateHealth) error {
	if strings.TrimSpace(pathKey) == "" {
		return fmt.Errorf("%w: candidate path_key is required", domain.ErrInvalid)
	}
	health, err := normalizeChainCandidateHealth(health)
	if err != nil {
		return err
	}
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		var exists int
		if err := tx.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidates WHERE chain_id = ? AND path_key = ? AND active = 1`,
			chainID, pathKey).Scan(&exists); err != nil {
			return mapDBErr(err)
		}
		if exists == 0 {
			return domain.ErrNotFound
		}
		return upsertChainCandidateHealthTx(ctx, tx, chainID, pathKey, health)
	})
}

// SetChainCandidateHealthBatch upserts health snapshots for one node chain in
// a single transaction. Every guard is checked before any row is written and
// any failure rolls the whole batch back:
//   - the chain must exist (domain.ErrNotFound) and be mode=node (domain.ErrConflict);
//   - landing must still equal chains.landing_node_key (domain.ErrConflict);
//   - every path_key must be an active candidate of the chain (domain.ErrNotFound)
//     whose hops are a valid node-chain path for that landing and chain
//     (domain.ErrInvalid), with a matching path_key.
//
// An empty health map still validates the chain/mode/landing guards and writes
// nothing.
func (s *Store) SetChainCandidateHealthBatch(ctx context.Context, chainID int64, landing domain.NodeKey, health map[string]domain.ChainCandidateHealth) error {
	if strings.TrimSpace(string(landing)) == "" {
		return fmt.Errorf("%w: landing_node_key is required", domain.ErrInvalid)
	}
	keys := make([]string, 0, len(health))
	normalized := make(map[string]domain.ChainCandidateHealth, len(health))
	for pathKey, h := range health {
		if strings.TrimSpace(pathKey) == "" {
			return fmt.Errorf("%w: candidate path_key is required", domain.ErrInvalid)
		}
		nh, err := normalizeChainCandidateHealth(h)
		if err != nil {
			return err
		}
		normalized[pathKey] = nh
		keys = append(keys, pathKey)
	}
	sort.Strings(keys)

	return s.inTxOrSelf(ctx, func(tx *Store) error {
		var mode, actualLanding string
		err := tx.r.QueryRowContext(ctx, `SELECT mode, landing_node_key FROM chains WHERE id = ?`, chainID).Scan(&mode, &actualLanding)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNotFound
		}
		if err != nil {
			return mapDBErr(err)
		}
		if domain.ChainMode(mode) != domain.ChainModeNode {
			return fmt.Errorf("%w: chain %d is not a node chain (mode %q)", domain.ErrConflict, chainID, mode)
		}
		if domain.NodeKey(actualLanding) != landing {
			return fmt.Errorf("%w: chain %d landing_node_key changed", domain.ErrConflict, chainID)
		}
		// Validate every candidate before writing anything so a guard failure
		// cannot leave partial rows even inside a caller-owned transaction.
		for _, pathKey := range keys {
			var hopsRaw string
			err := tx.r.QueryRowContext(ctx, `SELECT hops FROM chain_candidates WHERE chain_id = ? AND path_key = ? AND active = 1`,
				chainID, pathKey).Scan(&hopsRaw)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: candidate %q is not active", domain.ErrNotFound, pathKey)
			}
			if err != nil {
				return mapDBErr(err)
			}
			hops := []domain.NodeKey{}
			if strings.TrimSpace(hopsRaw) != "" {
				if err := decodeUseNumber([]byte(hopsRaw), &hops); err != nil {
					return fmt.Errorf("%w: decode candidate %q hops: %v", domain.ErrInvalid, pathKey, err)
				}
			}
			if err := domain.ValidateNodeChainCandidate(chainID, landing, hops); err != nil {
				return err
			}
			if want := domain.NodeChainPathKey(chainID, landing, hops); want != pathKey {
				return fmt.Errorf("%w: node-chain candidate path_key %q does not match hops", domain.ErrInvalid, pathKey)
			}
		}
		for _, pathKey := range keys {
			if err := upsertChainCandidateHealthTx(ctx, tx, chainID, pathKey, normalized[pathKey]); err != nil {
				return err
			}
		}
		return nil
	})
}
