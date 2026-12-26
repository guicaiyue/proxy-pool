package domain

import "context"

// entryRevisionContextKey keys the entry revision carried by a write context.
type entryRevisionContextKey struct{}

// WithExpectedEntryRevision attaches the entry revision an application caller
// observed before a write that depends on the entry (account create/update).
// The persistence adapter re-reads the entry inside the write transaction and
// returns a conflict when the revision moved in between, so a stale snapshot
// never lands a binding the caller did not see. An empty revision leaves the
// context unchanged so direct store callers keep their pre-existing behavior.
func WithExpectedEntryRevision(ctx context.Context, revision string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if revision == "" {
		return ctx
	}
	return context.WithValue(ctx, entryRevisionContextKey{}, revision)
}

// ExpectedEntryRevision returns the entry revision carried by ctx, if any.
func ExpectedEntryRevision(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	rev, ok := ctx.Value(entryRevisionContextKey{}).(string)
	if !ok || rev == "" {
		return "", false
	}
	return rev, true
}
