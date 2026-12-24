package app

import (
	"errors"
	"fmt"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Problem codes (REFACTOR §2.4).
const (
	CodeValidationFailed   = "validation_failed"
	CodeNotFound           = "not_found"
	CodeConflict           = "conflict"
	CodePreconditionFailed = "precondition_failed"
	CodeUnauthenticated    = "unauthenticated"
	CodeForbidden          = "forbidden"
	CodeSourceSuspect      = "source_suspect"
	CodeConversionEmpty    = "conversion_empty"
	CodeEngineBuildFailed  = "engine_build_failed"
	CodeNoAvailableNode    = "no_available_node"
	CodeQualityUnavailable = "quality_unavailable"
	CodeTargetUnavailable  = "target_unavailable"
	CodeChainUnavailable   = "chain_unavailable"
	CodePortInUse          = "port_in_use"
	CodeListenerFailed     = "listener_failed"
	CodeOperationFailed    = "operation_failed"
	CodeInternal           = "internal"
)

// FieldError is one validation error field.
type FieldError struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

// Error is the app-level error carrying a stable problem code.
type Error struct {
	Code   string
	Detail string
	Fields []FieldError
	Status int
	Cause  error
	// Revision is set for precondition_failed (current resource revision).
	Revision string
}

func (e *Error) Error() string {
	if e.Detail != "" {
		return e.Code + ": " + e.Detail
	}
	return e.Code
}

func (e *Error) Unwrap() error { return e.Cause }

// HTTPStatus returns the HTTP status for the problem code.
func (e *Error) HTTPStatus() int {
	if e.Status != 0 {
		return e.Status
	}
	switch e.Code {
	case CodeValidationFailed:
		return 400
	case CodeNotFound:
		return 404
	case CodeConflict, CodeSourceSuspect, CodePortInUse:
		return 409
	case CodePreconditionFailed:
		return 412
	case CodeUnauthenticated:
		return 401
	case CodeForbidden:
		return 403
	case CodeConversionEmpty:
		return 422
	case CodeNoAvailableNode, CodeQualityUnavailable, CodeTargetUnavailable, CodeChainUnavailable:
		return 503
	case CodeEngineBuildFailed, CodeListenerFailed, CodeOperationFailed, CodeInternal:
		return 500
	default:
		return 500
	}
}

// NewError builds a coded error.
func NewError(code, detail string) *Error {
	return &Error{Code: code, Detail: detail}
}

// InvalidError builds a validation_failed error.
func InvalidError(detail string, fields ...FieldError) *Error {
	return &Error{Code: CodeValidationFailed, Detail: detail, Fields: fields}
}

// NotFoundError builds a not_found error.
func NotFoundError(detail string) *Error { return NewError(CodeNotFound, detail) }

// ConflictError builds a conflict error.
func ConflictError(detail string) *Error { return NewError(CodeConflict, detail) }

// PreconditionError builds a precondition_failed error carrying the current
// revision.
func PreconditionError(detail, currentRevision string) *Error {
	return &Error{Code: CodePreconditionFailed, Detail: detail, Revision: currentRevision}
}

// InternalError builds an internal error wrapping cause.
func InternalError(detail string, cause error) *Error {
	return &Error{Code: CodeInternal, Detail: detail, Cause: cause}
}

// CodeOf maps any error to a stable problem code and detail. It recognizes
// domain sentinels and *Error values.
func CodeOf(err error) (code, detail string) {
	if err == nil {
		return "", ""
	}
	var ae *Error
	if errors.As(err, &ae) {
		return ae.Code, ae.Detail
	}
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return CodeNotFound, err.Error()
	case errors.Is(err, domain.ErrConflict):
		return CodeConflict, err.Error()
	case errors.Is(err, domain.ErrPrecondition):
		return CodePreconditionFailed, err.Error()
	case errors.Is(err, domain.ErrUnavailable):
		return CodeTargetUnavailable, err.Error()
	case errors.Is(err, domain.ErrInvalid):
		return CodeValidationFailed, err.Error()
	case errors.Is(err, domain.ErrSystemCategory):
		return CodeConflict, err.Error()
	case errors.Is(err, domain.ErrUnsupported):
		return CodeValidationFailed, err.Error()
	}
	return CodeInternal, err.Error()
}

// AsError converts any error into *Error, preserving coded errors.
func AsError(err error) *Error {
	if err == nil {
		return nil
	}
	var ae *Error
	if errors.As(err, &ae) {
		return ae
	}
	code, detail := CodeOf(err)
	return &Error{Code: code, Detail: detail, Cause: err}
}

// WrapInvalid annotates a validation failure with a field path.
func WrapInvalid(path string, err error) *Error {
	return &Error{
		Code:   CodeValidationFailed,
		Detail: err.Error(),
		Fields: []FieldError{{Path: path, Message: err.Error()}},
		Cause:  err,
	}
}

// ValidationErrorf is a convenience for building validation errors.
func ValidationErrorf(path, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return &Error{
		Code:   CodeValidationFailed,
		Detail: msg,
		Fields: []FieldError{{Path: path, Message: msg}},
	}
}
