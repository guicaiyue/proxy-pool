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
	if direct.RelayNodeKey != "" || direct.ScanRank != 0 {
		return domain.NodeAccessLanding{}, fmt.Errorf("%w: new relay landing requires an unranked direct path", domain.ErrInvalid)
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

// CommitRelayScan replaces a landing's paths and writes health for the active
// tags and the landing in one transaction. The scan must still match the
// landing incarnation, revision and refresh timestamp it started from.
// Health for unselected candidates is ignored; every selected tag is required.
// Every selected path, including direct, must have a unique, contiguous rank.
// A new scan timestamp also counts as a change: it resets runtime failover.
func (s *Store) CommitRelayScan(ctx context.Context, landing domain.NodeAccessLanding, health domain.PathHealthIndex, aggregate domain.Health, at time.Time) (bool, error) {
	key := landing.LandingNodeKey
	if len(landing.Paths) > domain.NodeAccessCandidateLimit {
		return false, fmt.Errorf("%w: relay scan allows at most %d paths", domain.ErrInvalid, domain.NodeAccessCandidateLimit)
	}
	activeHealth := make(map[string]domain.NodeAccessPathHealth, len(landing.Paths))
	directTag := domain.PathTerminalTag([]domain.NodeKey{key})
	var ranks [domain.NodeAccessCandidateLimit + 1]bool
	for _, p := range landing.Paths {
		if p.ScanRank < 1 || p.ScanRank > len(landing.Paths) || ranks[p.ScanRank] {
			return false, fmt.Errorf("%w: invalid or duplicate relay scan rank %d for %q", domain.ErrInvalid, p.ScanRank, p.Tag)
		}
		ranks[p.ScanRank] = true
		h, ok := health[p.Tag]
		if !ok {
			return false, fmt.Errorf("%w: missing relay scan health for %q", domain.ErrInvalid, p.Tag)
		}
		activeHealth[p.Tag] = h
	}
	if _, ok := activeHealth[directTag]; !ok {
		return false, fmt.Errorf("%w: relay scan requires a direct path", domain.ErrInvalid)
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
		changed, err = tx.replaceNodeAccessPathsTx(ctx, key, landing.Paths, &at)
		if err != nil {
			return err
		}
		changed = changed || fmtTimePtr(current.PathsUpdatedAt) != fmtTime(at)
		if err := tx.SetNodeAccessPathHealthBatch(ctx, key, activeHealth); err != nil {
			return err
		}
		return tx.writeHealth(ctx, "landing", string(key), aggregate)
	})
	if err != nil {
		return false, err
	}
	return changed, nil
}
