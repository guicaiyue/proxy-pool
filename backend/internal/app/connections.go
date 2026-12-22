package app

import (
	"context"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ConnectionService exposes the entry listener's live connection tracker to
// the panel. Connections are process-local diagnostics: nothing is persisted
// and a restart starts with an empty list.
type ConnectionService struct {
	registry ConnectionRegistry
}

// List returns active connections first, then the bounded closed history.
func (s *ConnectionService) List(ctx context.Context) ([]domain.Connection, error) {
	if s == nil || s.registry == nil {
		return []domain.Connection{}, nil
	}
	return s.registry.ListConnections(), nil
}

// Close closes one active connection. An unknown id is not_found; an already
// closed connection is a conflict.
func (s *ConnectionService) Close(ctx context.Context, id uint64) error {
	if s == nil || s.registry == nil {
		return NotFoundError("connection not found")
	}
	if id == 0 {
		return NotFoundError("connection not found")
	}
	return mapStoreErr(s.registry.CloseConnection(id))
}
