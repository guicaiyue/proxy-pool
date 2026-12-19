package app

import (
	"context"
	"fmt"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// OperationService tracks long-running background operations.
type OperationService struct {
	clock Clock
	store Store
	bus   EventBus
}

// Get returns one operation.
func (s *OperationService) Get(ctx context.Context, id string) (domain.Operation, error) {
	op, err := s.store.GetOperation(ctx, id)
	if err != nil {
		return domain.Operation{}, mapStoreErr(err)
	}
	return op, nil
}

// List returns operations with cursor pagination.
func (s *OperationService) List(ctx context.Context, filter OperationFilter, page Page) ([]domain.Operation, string, error) {
	p, err := normalizePage(page)
	if err != nil {
		return nil, "", err
	}
	items, next, err := s.store.ListOperations(ctx, filter, p)
	if err != nil {
		return nil, "", mapStoreErr(err)
	}
	return items, next, nil
}

// Start creates a queued operation and runs fn in the background. When
// idempotencyKey is non-empty and a previous operation with that key exists,
// the previous operation is returned and fn is not called.
func (s *OperationService) Start(ctx context.Context, kind, idempotencyKey string, fn func(context.Context) (any, error)) (domain.Operation, error) {
	if kind == "" {
		return domain.Operation{}, ValidationErrorf("kind", "operation kind is required")
	}
	if idempotencyKey != "" {
		existing, ok, err := s.store.FindOperationByIdempotencyKey(ctx, idempotencyKey)
		if err != nil {
			return domain.Operation{}, mapStoreErr(err)
		}
		if ok {
			return existing, nil
		}
	}
	id, err := newRandomID("op_", 12)
	if err != nil {
		return domain.Operation{}, InternalError("generate operation id", err)
	}
	op := domain.Operation{
		ID:             id,
		Kind:           kind,
		State:          domain.OperationQueued,
		CreatedAt:      s.clock.Now(),
		IdempotencyKey: idempotencyKey,
	}
	created, err := s.store.CreateOperation(ctx, op)
	if err != nil {
		return domain.Operation{}, mapStoreErr(err)
	}
	go s.run(id, kind, fn)
	return created, nil
}

func (s *OperationService) run(id, kind string, fn func(context.Context) (any, error)) {
	ctx := context.Background()
	started := s.clock.Now()
	if _, err := s.store.UpdateOperation(ctx, id, func(o *domain.Operation) error {
		o.State = domain.OperationRunning
		o.StartedAt = &started
		return nil
	}); err == nil {
		s.emit(ctx, id, kind, domain.OperationRunning, nil)
	}

	var result any
	var runErr error
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				runErr = fmt.Errorf("operation panicked: %v", rec)
			}
		}()
		result, runErr = fn(ctx)
	}()

	finished := s.clock.Now()
	state := domain.OperationSucceeded
	var opErr *domain.OperationError
	if runErr != nil {
		state = domain.OperationFailed
		code, detail := CodeOf(runErr)
		opErr = &domain.OperationError{Code: code, Detail: detail}
	}
	if _, err := s.store.UpdateOperation(ctx, id, func(o *domain.Operation) error {
		o.State = state
		o.Result = result
		o.Error = opErr
		o.FinishedAt = &finished
		if o.Progress.Total > 0 && o.Progress.Done < o.Progress.Total {
			o.Progress.Done = o.Progress.Total
		}
		return nil
	}); err == nil {
		s.emit(ctx, id, kind, state, opErr)
	}
}

func (s *OperationService) emit(ctx context.Context, id, kind string, state domain.OperationState, opErr *domain.OperationError) {
	data := map[string]any{"id": id, "kind": kind, "state": state}
	if opErr != nil {
		data["error"] = map[string]any{"code": opErr.Code, "detail": opErr.Detail}
	}
	publish(ctx, s.bus, s.clock, domain.EventOperationUpdated, data)
}

// Progress records progress for a running operation.
func (s *OperationService) Progress(ctx context.Context, id string, done, total int) error {
	_, err := s.store.UpdateOperation(ctx, id, func(o *domain.Operation) error {
		o.Progress = domain.OperationProgress{Done: done, Total: total}
		return nil
	})
	if err != nil {
		return mapStoreErr(err)
	}
	return nil
}
