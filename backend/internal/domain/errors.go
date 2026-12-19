package domain

import "errors"

// Sentinel errors. Adapters and the app layer map these to stable problem codes
// (see docs/REFACTOR.md §2.4). Domain code never formats transport-specific
// errors; it only classifies what went wrong.
var (
	ErrInvalid      = errors.New("invalid value")
	ErrNotFound     = errors.New("not found")
	ErrConflict     = errors.New("conflict")
	ErrPrecondition = errors.New("precondition failed")
	ErrUnavailable  = errors.New("unavailable")
	ErrUnsupported  = errors.New("unsupported")
)

// PreconditionError is returned by stores when an If-Match revision is stale.
// Revision is the current revision of the resource.
type PreconditionError struct {
	Revision string
}

func (e *PreconditionError) Error() string { return "precondition failed" }

func (e *PreconditionError) Unwrap() error { return ErrPrecondition }
