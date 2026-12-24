package httpapi

import (
	"encoding/json"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
)

// entryOnlyFilterAxes are filter fields only an entry may set. The chain-facing
// Filter schema does not carry them, so a chain write that sends them would
// otherwise decode silently: the caller would believe the gate was accepted
// while the chain runtime never reads it. Rejecting the write keeps the API
// honest and matches domain.Chain validation.
var entryOnlyFilterAxes = []string{"max_latency_ms", "quality_tiers"}

// rejectEntryOnlyFilterAxes inspects the raw top-level body keys and returns a
// validation error when the filter object carries an entry-only axis.
func rejectEntryOnlyFilterAxes(fields map[string]json.RawMessage) error {
	raw, ok := fields["filter"]
	if !ok {
		return nil
	}
	var filter map[string]json.RawMessage
	if err := json.Unmarshal(raw, &filter); err != nil {
		// A malformed filter is reported by the typed decode that follows.
		return nil
	}
	for _, axis := range entryOnlyFilterAxes {
		if _, ok := filter[axis]; ok {
			return app.ValidationErrorf("filter."+axis, "%s only applies to entries, not chains", axis)
		}
	}
	return nil
}
