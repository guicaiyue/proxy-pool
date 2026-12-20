package domain

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// SystemCategoryLowLatencyName is the seeded name of the system category that
// groups low-latency ports. The name is only a default: the category is
// identified by System, not by this string.
const SystemCategoryLowLatencyName = "低延迟"

// SystemCategoryLowLatencyMS is the latency ceiling of the system category's
// seeded port entry: nodes measured at or below it are candidates.
const SystemCategoryLowLatencyMS int64 = 500

// MaxEntryCategoryNameLen bounds a category name in characters.
const MaxEntryCategoryNameLen = 64

// EntryCategory groups port entries for the panel. Categories are labels, not
// routing scopes: an entry's candidates come from its own filter.
type EntryCategory struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	System    bool      `json:"system"`
	SortOrder int       `json:"sort_order"`
	Revision  string    `json:"revision"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Validate checks invariants that do not depend on stored state.
func (c EntryCategory) Validate() error {
	name := strings.TrimSpace(c.Name)
	if name == "" {
		return fmt.Errorf("%w: category name is required", ErrInvalid)
	}
	if len([]rune(name)) > MaxEntryCategoryNameLen {
		return fmt.Errorf("%w: category name must be at most %d characters", ErrInvalid, MaxEntryCategoryNameLen)
	}
	if c.SortOrder < 0 {
		return fmt.Errorf("%w: sort_order must not be negative", ErrInvalid)
	}
	return nil
}

// ErrSystemCategory is returned when a caller tries to remove the system
// category or move its port entry out of it. The system category is seeded and
// permanent so that the low-latency port always has a home.
var ErrSystemCategory = errors.New("system category is immutable")
