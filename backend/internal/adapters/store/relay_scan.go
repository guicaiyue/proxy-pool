package store

import (
	"context"
	"fmt"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// CreateRelayLanding creates a landing with only its direct path. The refresh
// timestamp stays unset until a relay scan completes.
func (s *Store) CreateRelayLanding(ctx context.Context, key domain.NodeKey, direct domain.NodeAccessPath) (domain.NodeAccessLanding, error) {
	if direct.RelayNodeKey != "" || len(direct.Hops) != 1 || direct.Hops[0] != key {
		return domain.NodeAccessLanding{}, fmt.Errorf("%w: new relay landing requires a direct path", domain.ErrInvalid)
	}
	var created domain.NodeAccessLanding
	err := s.Tx(ctx, func(tx *Store) error {
		landing, err := tx.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: key})
		if err != nil {
			return err
		}
		if _, err := tx.replaceNodeAccessPathsTx(ctx, key, []domain.NodeAccessPath{direct}, nil); err != nil {
			return err
		}
		created = landing
		return nil
	})
	if err != nil {
		return domain.NodeAccessLanding{}, err
	}
	return created, nil
}

// CommitRelayScan replaces a landing's single active path and advances
// paths_updated_at in one transaction. The scan must still match the landing
// incarnation, revision and refresh timestamp it started from.
// landing.Paths carries at most one path (its LatencyMS and CheckedAt are the
// measured or selected values to persist).
func (s *Store) CommitRelayScan(ctx context.Context, landing domain.NodeAccessLanding, at time.Time) (bool, error) {
	key := landing.LandingNodeKey
	if len(landing.Paths) > 1 {
		return false, fmt.Errorf("%w: relay scan allows at most 1 path", domain.ErrInvalid)
	}
	var changed bool
	err := s.Tx(ctx, func(tx *Store) error {
		current, err := scanNodeAccessLandingRow(tx.r.QueryRowContext(ctx,
			`SELECT `+nodeAccessLandingCols+` FROM node_access_landings WHERE landing_node_key = ?`, string(key)))
		if err != nil {
			return err
		}
		if err := checkRevision(current.Revision, landing.Revision); err != nil {
			return err
		}
		if !current.CreatedAt.Equal(landing.CreatedAt) || fmtTimePtr(current.PathsUpdatedAt) != fmtTimePtr(landing.PathsUpdatedAt) {
			return precondition(current.Revision)
		}
		var err2 error
		changed, err2 = tx.replaceNodeAccessPathsTx(ctx, key, landing.Paths, &at)
		changed = changed || fmtTimePtr(current.PathsUpdatedAt) != fmtTime(at)
		return err2
	})
	if err != nil {
		return false, err
	}
	return changed, nil
}
