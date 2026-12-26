package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// node_reachability keeps exactly one row per node ("latest result"). The
// domain record carries no updated_at, so the store stamps its own clock there;
// checked_at is the time the underlying probe actually ran.

const nodeReachabilityCols = `node_key, checked_at, status, items, exit_ip, exit_country`

func scanNodeReachability(sc interface{ Scan(...any) error }) (domain.NodeReachability, error) {
	var rec domain.NodeReachability
	var nodeKey, checkedAt, status, items, exitIP, exitCountry string
	if err := sc.Scan(&nodeKey, &checkedAt, &status, &items, &exitIP, &exitCountry); err != nil {
		return domain.NodeReachability{}, err
	}
	rec.NodeKey = domain.NodeKey(nodeKey)
	rec.CheckedAt = parseTime(checkedAt)
	rec.Status = domain.ReachabilityStatus(status)
	rec.ExitIP = exitIP
	rec.ExitCountry = exitCountry
	rec.Items = []domain.ReachabilityItem{}
	if raw := strings.TrimSpace(items); raw != "" {
		if err := decodeUseNumber([]byte(raw), &rec.Items); err != nil {
			return domain.NodeReachability{}, fmt.Errorf("store: decode node reachability items: %w", err)
		}
		if rec.Items == nil {
			rec.Items = []domain.ReachabilityItem{}
		}
	}
	return rec, nil
}

// GetNodeReachability returns the latest reachability result of one node. A
// node that was never checked returns (zero, false, nil).
func (s *Store) GetNodeReachability(ctx context.Context, key domain.NodeKey) (domain.NodeReachability, bool, error) {
	nodeKey := strings.TrimSpace(string(key))
	if nodeKey == "" {
		return domain.NodeReachability{}, false, fmt.Errorf("%w: node_key is required", domain.ErrInvalid)
	}
	row := s.r.QueryRowContext(ctx,
		`SELECT `+nodeReachabilityCols+` FROM node_reachability WHERE node_key = ?`, nodeKey)
	rec, err := scanNodeReachability(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.NodeReachability{}, false, nil
	}
	if err != nil {
		return domain.NodeReachability{}, false, mapDBErr(err)
	}
	return rec, true, nil
}

// ListNodeReachability returns every stored reachability result ordered by
// node_key. The list is non-nil even when no node was ever checked.
func (s *Store) ListNodeReachability(ctx context.Context) ([]domain.NodeReachability, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT `+nodeReachabilityCols+` FROM node_reachability ORDER BY node_key`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.NodeReachability, 0)
	for rows.Next() {
		rec, err := scanNodeReachability(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, rec)
	}
	return out, mapDBErr(rows.Err())
}

// PutNodeReachability upserts one node's latest reachability result, replacing
// any previous row. The node must exist (the foreign key maps to
// domain.ErrInvalid when it does not). An empty status defaults to unknown and
// a zero CheckedAt uses the store clock.
func (s *Store) PutNodeReachability(ctx context.Context, rec domain.NodeReachability) error {
	nodeKey := strings.TrimSpace(string(rec.NodeKey))
	if nodeKey == "" {
		return fmt.Errorf("%w: node_key is required", domain.ErrInvalid)
	}
	status := rec.Status
	if status == "" {
		status = domain.ReachabilityUnknown
	}
	if !status.Valid() {
		return fmt.Errorf("%w: invalid reachability status %q", domain.ErrInvalid, rec.Status)
	}
	checkedAt := rec.CheckedAt
	if checkedAt.IsZero() {
		checkedAt = nowUTC()
	}
	items := rec.Items
	if items == nil {
		items = []domain.ReachabilityItem{}
	}
	// Canonical JSON keeps the stored blob byte-stable across rewrites and
	// leaves nil http_status/latency_ms as JSON null (no measurement).
	raw, err := domain.CanonicalJSON(items)
	if err != nil {
		return fmt.Errorf("store: encode node reachability items: %w", err)
	}
	_, err = s.w.ExecContext(ctx, `INSERT INTO node_reachability
		(node_key, checked_at, status, items, exit_ip, exit_country, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(node_key) DO UPDATE SET
			checked_at = excluded.checked_at,
			status = excluded.status,
			items = excluded.items,
			exit_ip = excluded.exit_ip,
			exit_country = excluded.exit_country,
			updated_at = excluded.updated_at`,
		nodeKey, fmtTime(checkedAt), string(status), string(raw),
		strings.TrimSpace(rec.ExitIP), strings.TrimSpace(rec.ExitCountry), fmtTime(nowUTC()))
	return mapDBErr(err)
}
