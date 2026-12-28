package app

import (
	"context"
	"errors"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// EntryInput creates an entry.
type EntryInput struct {
	Name       string
	ListenHost string
	Port       int
	Enabled    bool
	Mode       domain.EntryMode
	Strategy   domain.Strategy
	Filter     domain.Filter
	// Failover is the optional per-entry auto-failover policy. Nil keeps
	// failover disabled (existing specify entries stay strictly fixed).
	Failover   *domain.EntryFailover
	CategoryID *int64
	ChainID    *int64
	// SystemSlot is set only by the system-port seeder; API callers cannot
	// claim a slot.
	SystemSlot string
}

// EntryPatch partially updates an entry. Nil fields are unchanged. Switching
// away from chain mode clears chain_id automatically.
type EntryPatch struct {
	Name       *string
	ListenHost *string
	Port       *int
	Enabled    *bool
	Mode       *domain.EntryMode
	Strategy   *domain.Strategy
	Filter     *domain.Filter
	// Failover is only applied when FailoverSet is true, so an explicit null
	// (disable failover) is distinguishable from an omitted field.
	Failover    *domain.EntryFailover
	FailoverSet bool
	// CategoryID is only applied when CategorySet is true, so an explicit
	// null (uncategorize) is distinguishable from an omitted field.
	CategoryID  *int64
	CategorySet bool
	ChainID     *int64
}

// EntryService implements entry CRUD and listener reconciliation.
type EntryService struct {
	clock           Clock
	store           Store
	bus             EventBus
	listeners       ListenerManager
	listenerDetails ListenerDetailSource
	catalog         *CatalogService
	engine          EngineRuntime
	failover        *FailoverService
	// bindProbe reports whether a TCP listener can bind host:port. Tests
	// replace it; nil means the real probe.
	bindProbe func(host string, port int) bool
	// budget serializes chain-reference additions with chain writes and
	// Reconcile; nil behaves as a single-process writer in unit tests.
	budget *nodeChainBudgetGate
}

// List returns all entries.
func (s *EntryService) List(ctx context.Context) ([]domain.Entry, error) {
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	for i := range entries {
		s.overlayListenerDetail(&entries[i])
	}
	return entries, nil
}

// Get returns one entry.
func (s *EntryService) Get(ctx context.Context, id int64) (domain.Entry, error) {
	e, err := s.store.GetEntry(ctx, id)
	if err != nil {
		return domain.Entry{}, mapStoreErr(err)
	}
	s.overlayListenerDetail(&e)
	return e, nil
}

// overlayListenerDetail fills the optional listener code/addr from the
// detailed source; these fields are in-memory diagnostics and not persisted by
// the store.
func (s *EntryService) overlayListenerDetail(e *domain.Entry) {
	if s.listenerDetails == nil {
		return
	}
	if d, ok := s.listenerDetails.ListenerDetail(e.ID); ok {
		e.Listener.Code = d.Code
		e.Listener.Addr = d.Addr
	}
}

// Create creates an entry, starts its listener when enabled, and refreshes the
// policy snapshot.
func (s *EntryService) Create(ctx context.Context, in EntryInput) (domain.Entry, error) {
	now := s.clock.Now()
	host := strings.TrimSpace(in.ListenHost)
	if host == "" {
		host = "127.0.0.1"
	}
	strategy := in.Strategy
	if in.Mode == domain.EntryModeRandom && strategy == "" {
		strategy = domain.StrategyRotate
	}
	e := domain.Entry{
		Name:       strings.TrimSpace(in.Name),
		ListenHost: host,
		Port:       in.Port,
		Enabled:    in.Enabled,
		Mode:       in.Mode,
		Strategy:   strategy,
		Filter:     in.Filter.Normalize(),
		SystemSlot: in.SystemSlot,
		CategoryID: in.CategoryID,
		ChainID:    in.ChainID,
		Listener:   domain.ListenerStatus{State: domain.ListenerStopped},
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	if in.Failover != nil {
		normalized, err := domain.NormalizeEntryFailover(*in.Failover, e.Filter.Countries, e.Filter.ExcludeCountries)
		if err != nil {
			return domain.Entry{}, WrapInvalid("entry", err)
		}
		e.Failover = &normalized
	}
	if err := e.Validate(); err != nil {
		return domain.Entry{}, WrapInvalid("entry", err)
	}
	if err := s.validateEntryChain(ctx, e); err != nil {
		return domain.Entry{}, err
	}
	if _, err := s.requireCategory(ctx, e.CategoryID); err != nil {
		return domain.Entry{}, err
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return domain.Entry{}, mapStoreErr(err)
	}
	if err := checkPortConflict(entries, e); err != nil {
		return domain.Entry{}, err
	}
	if id, ok := entryChainReference(e); ok {
		unlockBudget := s.budget.lock()
		if err := checkReferenceBudget(ctx, s.store, referenceExclusion{}, []int64{id}); err != nil {
			unlockBudget()
			return domain.Entry{}, err
		}
		created, err := s.store.CreateEntry(ctx, e)
		unlockBudget()
		if err != nil {
			return domain.Entry{}, mapStoreErr(err)
		}
		if err := s.syncListeners(ctx); err != nil {
			return created, err
		}
		if s.catalog != nil {
			_ = s.catalog.Refresh(ctx)
			s.catalog.wakeNodeAccess()
		}
		if s.failover != nil {
			s.failover.MaybeReconcileAsync()
		}
		return created, nil
	}
	created, err := s.store.CreateEntry(ctx, e)
	if err != nil {
		return domain.Entry{}, mapStoreErr(err)
	}
	if err := s.syncListeners(ctx); err != nil {
		return created, err
	}
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
		s.catalog.wakeNodeAccess()
	}
	if s.failover != nil {
		s.failover.MaybeReconcileAsync()
	}
	return created, nil
}

// Update applies a partial update with If-Match semantics.
func (s *EntryService) Update(ctx context.Context, id int64, expectRevision string, patch EntryPatch) (domain.Entry, error) {
	cur, err := s.store.GetEntry(ctx, id)
	if err != nil {
		return domain.Entry{}, mapStoreErr(err)
	}
	if expectRevision == "" {
		return domain.Entry{}, PreconditionError("If-Match revision is required", cur.Revision)
	}
	current, err := s.categoryOf(ctx, cur.CategoryID)
	if err != nil {
		return domain.Entry{}, err
	}
	if current != nil && current.System && patch.CategorySet {
		if patch.CategoryID == nil || *patch.CategoryID != current.ID {
			return domain.Entry{}, ConflictError("entries of the system category cannot be moved out of it")
		}
	}
	if patch.CategorySet {
		if _, err := s.requireCategory(ctx, patch.CategoryID); err != nil {
			return domain.Entry{}, err
		}
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return domain.Entry{}, mapStoreErr(err)
	}
	// Determine the proposed reference change before committing so the
	// serialized budget check covers the update transaction. A reference that
	// relays an existing one (duplicate) costs nothing extra because the
	// reference set counts each chain once.
	proposed := cur
	applyEntryPatch(&proposed, patch)
	proposed.UpdatedAt = s.clock.Now()
	_, hasNewRef := entryChainReference(proposed)
	unlockBudget := s.budget.lock()
	if hasNewRef {
		if chainID, ok := entryChainReference(proposed); ok {
			if err := checkReferenceBudget(ctx, s.store, referenceExclusion{entryID: id}, []int64{chainID}); err != nil {
				unlockBudget()
				return domain.Entry{}, err
			}
		}
	}
	updated, err := s.store.UpdateEntry(ctx, id, expectRevision, func(e *domain.Entry) error {
		applyEntryPatch(e, patch)
		e.UpdatedAt = s.clock.Now()
		if err := e.Validate(); err != nil {
			return WrapInvalid("entry", err)
		}
		if err := s.validateEntryChain(ctx, *e); err != nil {
			return err
		}
		return checkPortConflict(entries, *e)
	})
	unlockBudget()
	if err != nil {
		return domain.Entry{}, mapStoreErr(err)
	}
	if err := s.syncListeners(ctx); err != nil {
		return updated, err
	}
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
		s.catalog.wakeNodeAccess()
	}
	if s.failover != nil {
		s.failover.MaybeReconcileAsync()
	}
	return updated, nil
}

// validateEntryChain rejects a chain reference to a managed node-access chain
// (it is maintained automatically and must never be selected explicitly), and
// reports a missing chain as a field validation error instead of a raw
// foreign-key failure.
func (s *EntryService) validateEntryChain(ctx context.Context, e domain.Entry) error {
	if e.Mode != domain.EntryModeChain || e.ChainID == nil {
		return nil
	}
	chain, err := s.store.GetChain(ctx, *e.ChainID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return ValidationErrorf("chain_id", "chain %d does not exist", *e.ChainID)
		}
		return mapStoreErr(err)
	}
	if chain.Managed {
		return ConflictError("managed node-access chains cannot be referenced by an entry")
	}
	return nil
}

// Delete removes an entry and stops its listener.
func (s *EntryService) Delete(ctx context.Context, id int64, expectRevision string) error {
	cur, err := s.store.GetEntry(ctx, id)
	if err != nil {
		return mapStoreErr(err)
	}
	category, err := s.categoryOf(ctx, cur.CategoryID)
	if err != nil {
		return err
	}
	if category != nil && category.System {
		return ConflictError("the system category keeps its permanent ports (one per system_slot); disable the entry instead of deleting it")
	}
	if expectRevision == "" {
		// If-Match is optional on DELETE; validate only when present.
		expectRevision = cur.Revision
	}
	if err := s.store.DeleteEntry(ctx, id, expectRevision); err != nil {
		return mapStoreErr(err)
	}
	if err := s.syncListeners(ctx); err != nil {
		return err
	}
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
		s.catalog.wakeNodeAccess()
	}
	if s.failover != nil {
		s.failover.MaybeReconcileAsync()
	}
	return nil
}

func applyEntryPatch(e *domain.Entry, patch EntryPatch) {
	if patch.Name != nil {
		e.Name = strings.TrimSpace(*patch.Name)
	}
	if patch.ListenHost != nil {
		e.ListenHost = strings.TrimSpace(*patch.ListenHost)
	}
	if patch.Port != nil {
		e.Port = *patch.Port
	}
	if patch.Enabled != nil {
		e.Enabled = *patch.Enabled
	}
	if patch.Mode != nil {
		e.Mode = *patch.Mode
		if e.Mode != domain.EntryModeChain {
			e.ChainID = nil
		}
		if e.Mode == domain.EntryModeRandom && e.Strategy == "" {
			e.Strategy = domain.StrategyRotate
		}
	}
	if patch.Strategy != nil {
		e.Strategy = *patch.Strategy
	}
	if patch.Filter != nil {
		e.Filter = patch.Filter.Normalize()
	}
	if patch.FailoverSet {
		if patch.Failover == nil {
			e.Failover = nil
		} else if normalized, err := domain.NormalizeEntryFailover(*patch.Failover, e.Filter.Countries, e.Filter.ExcludeCountries); err == nil {
			e.Failover = &normalized
		} else {
			// Keep the raw request so Validate reports the field error instead
			// of silently dropping the policy.
			raw := *patch.Failover
			e.Failover = &raw
		}
	}
	if patch.CategorySet {
		if patch.CategoryID == nil {
			e.CategoryID = nil
		} else {
			id := *patch.CategoryID
			e.CategoryID = &id
		}
	}
	if patch.ChainID != nil {
		id := *patch.ChainID
		e.ChainID = &id
	}
}

// categoryOf loads the category of an entry. A nil id or a category that has
// disappeared is reported as nil (uncategorized).
func (s *EntryService) categoryOf(ctx context.Context, id *int64) (*domain.EntryCategory, error) {
	if id == nil {
		return nil, nil
	}
	category, err := s.store.GetEntryCategory(ctx, *id)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, nil
		}
		return nil, mapStoreErr(err)
	}
	return &category, nil
}

// requireCategory rejects a category_id that does not exist so the caller gets
// a validation error instead of a raw foreign-key failure.
func (s *EntryService) requireCategory(ctx context.Context, id *int64) (*domain.EntryCategory, error) {
	if id == nil {
		return nil, nil
	}
	category, err := s.store.GetEntryCategory(ctx, *id)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, ValidationErrorf("category_id", "category %d does not exist", *id)
		}
		return nil, mapStoreErr(err)
	}
	return &category, nil
}

func checkPortConflict(entries []domain.Entry, e domain.Entry) error {
	for _, other := range entries {
		if other.ID == e.ID {
			continue
		}
		if other.Port != e.Port {
			continue
		}
		if other.ListenHost == e.ListenHost || isWildcardHost(other.ListenHost) || isWildcardHost(e.ListenHost) {
			return &Error{Code: CodePortInUse, Detail: "port is already used by another entry"}
		}
	}
	return nil
}

func isWildcardHost(h string) bool {
	switch strings.TrimSpace(h) {
	case "", "0.0.0.0", "::", "[::]":
		return true
	}
	return false
}

func (s *EntryService) syncListeners(ctx context.Context) error {
	if s.listeners == nil {
		return nil
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	statuses, err := s.listeners.Sync(ctx, entries)
	if err != nil {
		return &Error{Code: CodeListenerFailed, Detail: err.Error(), Cause: err}
	}
	byID := make(map[int64]domain.Entry, len(entries))
	for _, e := range entries {
		byID[e.ID] = e
	}
	for id, st := range statuses {
		if s.listenerDetails != nil {
			if d, ok := s.listenerDetails.ListenerDetail(id); ok {
				st.Code = d.Code
				st.Addr = d.Addr
			}
		}
		old, ok := byID[id]
		if err := s.store.SetEntryListenerStatus(ctx, id, st); err != nil {
			return mapStoreErr(err)
		}
		if ok && old.Listener.State == st.State && old.Listener.Error == st.Error && old.Listener.Code == st.Code {
			continue
		}
		publish(ctx, s.bus, s.clock, domain.EventEntryListenerChange, map[string]any{
			"entry_id": id,
			"state":    st.State,
			"error":    st.Error,
			"code":     st.Code,
		})
	}
	return nil
}
