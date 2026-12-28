package app

import (
	"context"
	"errors"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// accountWriteAttempts bounds how many times an automatically picked account
// target is retried after the store rejects the write with a conflict. The
// conflict means the entry revision or the node catalog changed between the
// app's snapshot check and the store transaction, so a retry re-reads under
// the allocation lock and re-picks instead of persisting a dead binding.
const accountWriteAttempts = 3

// AccountInput creates an account.
type AccountInput struct {
	Username string
	Enabled  bool
	Target   *domain.AccountTarget
	// AutoAssign asks the server to pick the first target from the entry's
	// candidate pool using the same admission and ranking rules as failover.
	AutoAssign bool
}

// AccountPatch partially updates an account.
type AccountPatch struct {
	Username    *string
	Enabled     *bool
	Target      *domain.AccountTarget
	ClearTarget bool
	// AutoAssign asks the server to re-pick a target from the entry's candidate
	// pool (manual "自动挑选" action). Mutually exclusive with Target/ClearTarget.
	AutoAssign bool
}

// AccountService manages entry accounts and credentials.
type AccountService struct {
	clock    Clock
	store    Store
	bus      EventBus
	catalog  *CatalogService
	failover *FailoverService
}

// List returns accounts of one entry.
func (s *AccountService) List(ctx context.Context, entryID int64) ([]domain.Account, error) {
	accounts, err := s.store.ListAccounts(ctx, entryID)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	if s.failover != nil {
		if entry, err := s.store.GetEntry(ctx, entryID); err == nil {
			s.failover.DecorateAccounts(ctx, entry, accounts)
		}
	}
	return accounts, nil
}

// Get returns one account.
func (s *AccountService) Get(ctx context.Context, entryID, id int64) (domain.Account, error) {
	a, err := s.store.GetAccount(ctx, entryID, id)
	if err != nil {
		return domain.Account{}, mapStoreErr(err)
	}
	if s.failover != nil {
		if entry, err := s.store.GetEntry(ctx, entryID); err == nil {
			accounts := []domain.Account{a}
			s.failover.DecorateAccounts(ctx, entry, accounts)
			a = accounts[0]
		}
	}
	return a, nil
}

// Create creates an account with a generated password. The password is not
// returned here; use Reveal or RotatePassword.
func (s *AccountService) Create(ctx context.Context, entryID int64, in AccountInput) (domain.Account, error) {
	entry, err := s.store.GetEntry(ctx, entryID)
	if err != nil {
		return domain.Account{}, mapStoreErr(err)
	}
	var unlockEntry func()
	if s.failover != nil && (entry.Failover != nil || in.AutoAssign) {
		unlock, ok := s.failover.lockEntry(ctx, entryID, failoverEntryLockWait, false)
		if !ok {
			return domain.Account{}, ConflictError("port pool is busy; retry the account creation")
		}
		unlockEntry = unlock
		defer func() {
			if unlockEntry != nil {
				unlockEntry()
			}
		}()
		// Re-read under the allocation lock: an allocator may have committed a
		// switch while this request waited, and auto-pick must see that binding.
		entry, err = s.store.GetEntry(ctx, entryID)
		if err != nil {
			return domain.Account{}, mapStoreErr(err)
		}
	}
	target, err := normalizeAccountTarget(in.Target)
	if err != nil {
		return domain.Account{}, err
	}
	if in.AutoAssign {
		if target != nil {
			return domain.Account{}, ValidationErrorf("auto_assign", "auto_assign and target are mutually exclusive")
		}
		if s.failover == nil {
			return domain.Account{}, &Error{Code: CodeOperationFailed, Detail: "failover service is not available"}
		}
	}
	acc := domain.Account{
		EntryID:  entryID,
		Username: strings.TrimSpace(in.Username),
		Enabled:  in.Enabled,
		Target:   target,
	}
	if err := acc.Validate(); err != nil {
		return domain.Account{}, WrapInvalid("account", err)
	}
	pw, err := newPassword()
	if err != nil {
		return domain.Account{}, InternalError("generate password", err)
	}
	// A manual target is written once: a store conflict means the chosen
	// target (or the entry revision) changed after the app checked it, which
	// must be reported instead of silently landing another binding. An
	// automatically picked target re-reads the entry and account list under
	// the held entry lock and picks again within this bounded retry loop.
	attempts := 1
	if in.AutoAssign {
		attempts = accountWriteAttempts
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			entry, err = s.store.GetEntry(ctx, entryID)
			if err != nil {
				return domain.Account{}, mapStoreErr(err)
			}
			target = nil
		}
		if in.AutoAssign {
			accounts, err := s.store.ListAccounts(ctx, entryID)
			if err != nil {
				return domain.Account{}, mapStoreErr(err)
			}
			key, err := s.failover.autoPickTarget(ctx, entry, accounts, 0)
			if err != nil {
				return domain.Account{}, err
			}
			target = &domain.AccountTarget{NodeKey: key}
		}
		if target != nil {
			if err := s.validateTarget(ctx, target); err != nil {
				return domain.Account{}, err
			}
			if !in.AutoAssign && s.failover != nil {
				accounts, err := s.store.ListAccounts(ctx, entryID)
				if err != nil {
					return domain.Account{}, mapStoreErr(err)
				}
				if err := s.failover.admitNodeTarget(ctx, entry, accounts, target.NodeKey); err != nil {
					return domain.Account{}, err
				}
			}
		}
		acc.Target = target
		if err := acc.Validate(); err != nil {
			return domain.Account{}, WrapInvalid("account", err)
		}
		created, err := s.createAccountWithBudget(ctx, entry, acc, pw)
		if err == nil {
			if unlockEntry != nil {
				unlockEntry()
				unlockEntry = nil
			}
			s.policyChanged(ctx)
			return created, nil
		}
		if !in.AutoAssign || !errors.Is(err, domain.ErrConflict) {
			return domain.Account{}, mapStoreErr(err)
		}
		lastErr = err
	}
	return domain.Account{}, mapStoreErr(lastErr)
}

// createAccountWithBudget commits the account insert with the entry revision
// the app read.
func (s *AccountService) createAccountWithBudget(ctx context.Context, entry domain.Entry, acc domain.Account, password string) (domain.Account, error) {
	writeCtx := domain.WithExpectedEntryRevision(ctx, entry.Revision)
	return s.store.CreateAccount(writeCtx, acc, password)
}

// Update applies a partial update with If-Match semantics.
func (s *AccountService) Update(ctx context.Context, entryID, id int64, expectRevision string, patch AccountPatch) (domain.Account, error) {
	cur, err := s.store.GetAccount(ctx, entryID, id)
	if err != nil {
		return domain.Account{}, mapStoreErr(err)
	}
	if expectRevision == "" {
		return domain.Account{}, PreconditionError("If-Match revision is required", cur.Revision)
	}
	entry, err := s.store.GetEntry(ctx, entryID)
	if err != nil {
		return domain.Account{}, mapStoreErr(err)
	}
	var unlockEntry func()
	if s.failover != nil && (entry.Failover != nil || patch.AutoAssign) {
		unlock, ok := s.failover.lockEntry(ctx, entryID, failoverEntryLockWait, false)
		if !ok {
			return domain.Account{}, ConflictError("port pool is busy; retry the account update")
		}
		unlockEntry = unlock
		defer func() {
			if unlockEntry != nil {
				unlockEntry()
			}
		}()
		// Re-read both rows under the allocation lock so auto-pick and the
		// unchanged-target check see the latest committed binding.
		cur, err = s.store.GetAccount(ctx, entryID, id)
		if err != nil {
			return domain.Account{}, mapStoreErr(err)
		}
		entry, err = s.store.GetEntry(ctx, entryID)
		if err != nil {
			return domain.Account{}, mapStoreErr(err)
		}
	}
	if patch.AutoAssign {
		if patch.Target != nil || patch.ClearTarget {
			return domain.Account{}, ValidationErrorf("auto_assign", "auto_assign is mutually exclusive with target and clear_target")
		}
		if s.failover == nil {
			return domain.Account{}, &Error{Code: CodeOperationFailed, Detail: "failover service is not available"}
		}
	}
	nextTarget := cur.Target
	if patch.ClearTarget {
		nextTarget = nil
	}
	if patch.Target != nil {
		t, err := normalizeAccountTarget(patch.Target)
		if err != nil {
			return domain.Account{}, err
		}
		nextTarget = t
	}
	// Only a moved target is validated (app snapshot check, admission and the
	// store's transaction check). Editing another field keeps the existing
	// binding even if its node was disabled or removed meanwhile, so an
	// account can still be disabled when its target went away.
	attempts := 1
	if patch.AutoAssign {
		attempts = accountWriteAttempts
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			cur, err = s.store.GetAccount(ctx, entryID, id)
			if err != nil {
				return domain.Account{}, mapStoreErr(err)
			}
			entry, err = s.store.GetEntry(ctx, entryID)
			if err != nil {
				return domain.Account{}, mapStoreErr(err)
			}
		}
		if patch.AutoAssign {
			accounts, err := s.store.ListAccounts(ctx, entryID)
			if err != nil {
				return domain.Account{}, mapStoreErr(err)
			}
			key, err := s.failover.autoPickTarget(ctx, entry, accounts, id)
			if err != nil {
				return domain.Account{}, err
			}
			nextTarget = &domain.AccountTarget{NodeKey: key}
		}
		targetChanged := !domain.AccountTargetsEqual(cur.Target, nextTarget)
		if targetChanged && nextTarget != nil {
			if err := s.validateTarget(ctx, nextTarget); err != nil {
				return domain.Account{}, err
			}
			if !patch.AutoAssign && patch.Target != nil && s.failover != nil {
				accounts, err := s.store.ListAccounts(ctx, entryID)
				if err != nil {
					return domain.Account{}, mapStoreErr(err)
				}
				if err := s.failover.admitNodeTarget(ctx, entry, accounts, nextTarget.NodeKey); err != nil {
					return domain.Account{}, err
				}
			}
		}
		updated, err := s.updateAccountWithBudget(ctx, entry, cur, entryID, id, expectRevision, nextTarget, targetChanged, patch)
		if err == nil {
			if unlockEntry != nil {
				unlockEntry()
				unlockEntry = nil
			}
			s.policyChanged(ctx)
			return updated, nil
		}
		if !patch.AutoAssign || !errors.Is(err, domain.ErrConflict) {
			return domain.Account{}, mapStoreErr(err)
		}
		lastErr = err
	}
	return domain.Account{}, mapStoreErr(lastErr)
}

// updateAccountWithBudget commits an account update with the entry revision
// the app read.
func (s *AccountService) updateAccountWithBudget(ctx context.Context, entry domain.Entry, cur domain.Account, entryID, id int64, expectRevision string, nextTarget *domain.AccountTarget, targetChanged bool, patch AccountPatch) (domain.Account, error) {
	writeCtx := domain.WithExpectedEntryRevision(ctx, entry.Revision)
	updated, err := s.store.UpdateAccount(writeCtx, entryID, id, expectRevision, func(a *domain.Account) error {
		if patch.Username != nil {
			a.Username = strings.TrimSpace(*patch.Username)
		}
		if patch.Enabled != nil {
			a.Enabled = *patch.Enabled
		}
		if patch.ClearTarget {
			a.Target = nil
		}
		if patch.Target != nil || patch.AutoAssign {
			a.Target = nextTarget
		}
		if err := a.Validate(); err != nil {
			return WrapInvalid("account", err)
		}
		return nil
	})
	return updated, err
}

// Delete removes an account.
func (s *AccountService) Delete(ctx context.Context, entryID, id int64, expectRevision string) error {
	cur, err := s.store.GetAccount(ctx, entryID, id)
	if err != nil {
		return mapStoreErr(err)
	}
	if expectRevision == "" {
		// If-Match is optional on DELETE; validate only when present.
		expectRevision = cur.Revision
	}
	if err := s.store.DeleteAccount(ctx, entryID, id, expectRevision); err != nil {
		return mapStoreErr(err)
	}
	s.policyChanged(ctx)
	return nil
}

// RotatePassword generates a new password and returns the username and the new
// password once.
func (s *AccountService) RotatePassword(ctx context.Context, entryID, id int64) (username, password string, err error) {
	acc, err := s.store.GetAccount(ctx, entryID, id)
	if err != nil {
		return "", "", mapStoreErr(err)
	}
	pw, err := newPassword()
	if err != nil {
		return "", "", InternalError("generate password", err)
	}
	if err := s.store.SetAccountPassword(ctx, entryID, id, pw); err != nil {
		return "", "", mapStoreErr(err)
	}
	publish(ctx, s.bus, s.clock, domain.EventAccountPasswordRotated, map[string]any{
		"entry_id": entryID, "account_id": id, "username": acc.Username,
	})
	return acc.Username, pw, nil
}

// Reveal returns the username and plaintext password and writes an audit event.
func (s *AccountService) Reveal(ctx context.Context, entryID, id int64) (username, password string, err error) {
	acc, err := s.store.GetAccount(ctx, entryID, id)
	if err != nil {
		return "", "", mapStoreErr(err)
	}
	pw, err := s.store.RevealAccountPassword(ctx, entryID, id)
	if err != nil {
		return "", "", mapStoreErr(err)
	}
	publish(ctx, s.bus, s.clock, domain.EventAccountPasswordRevealed, map[string]any{
		"entry_id": entryID, "account_id": id, "username": acc.Username,
	})
	return acc.Username, pw, nil
}

func (s *AccountService) policyChanged(ctx context.Context) {
	if s.catalog != nil {
		_ = s.catalog.PublishPolicy(ctx)
	}
	if s.failover != nil {
		s.failover.MaybeReconcileAsync()
	}
}

func normalizeAccountTarget(t *domain.AccountTarget) (*domain.AccountTarget, error) {
	if t == nil {
		return nil, nil
	}
	target := *t
	target.NodeKey = domain.NodeKey(strings.TrimSpace(string(target.NodeKey)))
	if err := target.Validate(); err != nil {
		return nil, WrapInvalid("target", err)
	}
	return &target, nil
}

func (s *AccountService) validateTarget(ctx context.Context, target *domain.AccountTarget) error {
	node, err := s.store.GetNode(ctx, target.NodeKey)
	if err != nil {
		return mapStoreErr(err)
	}
	if node.Disabled {
		return &Error{Code: CodeTargetUnavailable, Detail: "target node is disabled"}
	}
	return nil
}
