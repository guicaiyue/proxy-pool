package app

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// newRandomID returns prefix + hex(random bytes).
func newRandomID(prefix string, nbytes int) (string, error) {
	buf := make([]byte, nbytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(buf), nil
}

// newPassword returns a URL-safe random password (18 bytes -> 24 chars).
func newPassword() (string, error) {
	buf := make([]byte, 18)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func normalizePage(p Page) (Page, error) {
	if p.Limit == 0 {
		p.Limit = 50
	}
	if p.Limit < 1 || p.Limit > 200 {
		return Page{}, ValidationErrorf("limit", "limit must be 1..200")
	}
	return p, nil
}

func normalizeLimit(limit int, def, max int) int {
	if limit <= 0 {
		limit = def
	}
	if limit > max {
		limit = max
	}
	return limit
}

// publish emits an event through the bus; a nil bus is a no-op and a publish
// failure never fails the calling use case.
func publish(ctx context.Context, bus EventBus, clock Clock, typ string, data map[string]any) {
	if bus == nil {
		return
	}
	evt := domain.Event{Type: typ, At: clock.Now(), Data: data}
	_ = bus.Publish(ctx, evt)
}

// mapStoreErr converts store/domain errors into app coded errors.
func mapStoreErr(err error) error {
	if err == nil {
		return nil
	}
	var pe *domain.PreconditionError
	if asPrecondition(err, &pe) {
		return PreconditionError("revision does not match", pe.Revision)
	}
	if coded, ok := err.(*Error); ok {
		return coded
	}
	code, detail := CodeOf(err)
	switch code {
	case CodeNotFound, CodeConflict, CodePreconditionFailed, CodeValidationFailed:
		return &Error{Code: code, Detail: detail, Cause: err}
	}
	return err
}

func asPrecondition(err error, target **domain.PreconditionError) bool {
	for err != nil {
		if pe, ok := err.(*domain.PreconditionError); ok {
			*target = pe
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}
