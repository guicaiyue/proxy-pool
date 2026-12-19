package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const nodeQualityCols = `node_key, tier, quality_score, purity_norm, stability_norm, bandwidth_mbps,
	last_probe_at, last_tier_change_at, reason, updated_at`

func scanNodeQualityState(sc interface{ Scan(...any) error }) (domain.NodeQualityState, error) {
	var q domain.NodeQualityState
	var nodeKey, reason, updated string
	var tier int
	var bandwidth sql.NullFloat64
	var lastProbe, lastTierChange sql.NullString
	if err := sc.Scan(&nodeKey, &tier, &q.QualityScore, &q.PurityNorm, &q.StabilityNorm,
		&bandwidth, &lastProbe, &lastTierChange, &reason, &updated); err != nil {
		return domain.NodeQualityState{}, err
	}
	q.NodeKey = domain.NodeKey(nodeKey)
	q.Tier = domain.NodeTier(tier)
	if bandwidth.Valid {
		v := bandwidth.Float64
		q.BandwidthMbps = &v
	}
	q.LastProbeAt = parseTimePtr(lastProbe)
	q.LastTierChangeAt = parseTimePtr(lastTierChange)
	q.Reason = reason
	q.UpdatedAt = parseTime(updated)
	return q, nil
}

// GetNodeQualityState returns the persisted quality/tier snapshot of one
// node. A missing row returns (zero, false, nil).
func (s *Store) GetNodeQualityState(ctx context.Context, key domain.NodeKey) (domain.NodeQualityState, bool, error) {
	row := s.r.QueryRowContext(ctx, `SELECT `+nodeQualityCols+` FROM node_quality_state WHERE node_key = ?`, string(key))
	q, err := scanNodeQualityState(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.NodeQualityState{}, false, nil
	}
	if err != nil {
		return domain.NodeQualityState{}, false, mapDBErr(err)
	}
	return q, true, nil
}

// ListNodeQualityStates returns all node quality snapshots ordered by
// node_key.
func (s *Store) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+nodeQualityCols+` FROM node_quality_state ORDER BY node_key`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.NodeQualityState, 0)
	for rows.Next() {
		q, err := scanNodeQualityState(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, q)
	}
	return out, mapDBErr(rows.Err())
}

// SetNodeQualityState upserts one node's quality/tier snapshot. The node must
// exist (the FK maps to domain.ErrInvalid when it does not). A zero tier
// defaults to T2 (normal/trial), and a zero UpdatedAt uses the store clock.
func (s *Store) SetNodeQualityState(ctx context.Context, state domain.NodeQualityState) error {
	if strings.TrimSpace(string(state.NodeKey)) == "" {
		return fmt.Errorf("%w: node_key is required", domain.ErrInvalid)
	}
	if state.Tier == 0 {
		state.Tier = domain.NodeTierNormal
	}
	if !state.Tier.Valid() {
		return fmt.Errorf("%w: invalid node tier %d", domain.ErrInvalid, state.Tier)
	}
	updated := state.UpdatedAt
	if updated.IsZero() {
		updated = nowUTC()
	}
	var bandwidth any
	if state.BandwidthMbps != nil {
		bandwidth = *state.BandwidthMbps
	}
	_, err := s.w.ExecContext(ctx, `INSERT INTO node_quality_state
		(node_key, tier, quality_score, purity_norm, stability_norm, bandwidth_mbps,
		 last_probe_at, last_tier_change_at, reason, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(node_key) DO UPDATE SET
			tier = excluded.tier,
			quality_score = excluded.quality_score,
			purity_norm = excluded.purity_norm,
			stability_norm = excluded.stability_norm,
			bandwidth_mbps = excluded.bandwidth_mbps,
			last_probe_at = excluded.last_probe_at,
			last_tier_change_at = excluded.last_tier_change_at,
			reason = excluded.reason,
			updated_at = excluded.updated_at`,
		string(state.NodeKey), int(state.Tier), state.QualityScore, state.PurityNorm, state.StabilityNorm,
		bandwidth, fmtTimePtr(state.LastProbeAt), fmtTimePtr(state.LastTierChangeAt), state.Reason, fmtTime(updated))
	return mapDBErr(err)
}

// DeleteNodeQualityState removes a node's quality snapshot. Deleting a
// missing node is a no-op.
func (s *Store) DeleteNodeQualityState(ctx context.Context, key domain.NodeKey) error {
	if _, err := s.w.ExecContext(ctx, `DELETE FROM node_quality_state WHERE node_key = ?`, string(key)); err != nil {
		return mapDBErr(err)
	}
	return nil
}
