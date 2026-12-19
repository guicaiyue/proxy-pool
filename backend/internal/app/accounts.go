package app

import (
	"context"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// AccountInput creates an account.
type AccountInput struct {
	Username string
	Enabled  bool
	Target   *domain.AccountTarget
}

// AccountPatch partially updates an account.
type AccountPatch struct {
	Username    *string
	Enabled     *bool
	Target      *domain.AccountTarget
	ClearTarget bool
}

// AccountService manages entry accounts and credentials.
type AccountService struct {
	clock   Clock
	store   Store
	bus     EventBus
	catalog *CatalogService
}

// List returns accounts of one entry.
func (s *AccountService) List(ctx context.Context, entryID int64) ([]domain.Account, error) {
	accounts, err := s.store.ListAccounts(ctx, entryID)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return accounts, nil
}

// Get returns one account.
func (s *AccountService) Get(ctx context.Context, entryID, id int64) (domain.Account, error) {
	a, err := s.store.GetAccount(ctx, entryID, id)
	if err != nil {
		return domain.Account{}, mapStoreErr(err)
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
	target, err := normalizeAccountTarget(in.Target)
	if err != nil {
		return domain.Account{}, err
	}
	if entry.Mode == domain.EntryModeSpecify && target == nil {
		return domain.Account{}, ValidationErrorf("target", "specify mode requires an account target")
	}
	if target != nil {
		if err := s.validateTarget(ctx, target); err != nil {
			return domain.Account{}, err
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
	created, err := s.store.CreateAccount(ctx, acc, pw)
	if err != nil {
		return domain.Account{}, mapStoreErr(err)
	}
	s.policyChanged(ctx)
	return created, nil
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
	updated, err := s.store.UpdateAccount(ctx, entryID, id, expectRevision, func(a *domain.Account) error {
		if patch.Username != nil {
			a.Username = strings.TrimSpace(*patch.Username)
		}
		if patch.Enabled != nil {
			a.Enabled = *patch.Enabled
		}
		if patch.ClearTarget {
			a.Target = nil
		}
		if patch.Target != nil {
			t, err := normalizeAccountTarget(patch.Target)
			if err != nil {
				return err
			}
			a.Target = t
		}
		if err := a.Validate(); err != nil {
			return WrapInvalid("account", err)
		}
		if entry.Mode == domain.EntryModeSpecify && a.Target == nil {
			return ValidationErrorf("target", "specify mode requires an account target")
		}
		if a.Target != nil {
			if err := s.validateTarget(ctx, a.Target); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return domain.Account{}, mapStoreErr(err)
	}
	s.policyChanged(ctx)
	return updated, nil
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
	switch target.Kind {
	case domain.TargetKindNode:
		node, err := s.store.GetNode(ctx, target.NodeKey)
		if err != nil {
			return mapStoreErr(err)
		}
		if node.Disabled {
			return &Error{Code: CodeTargetUnavailable, Detail: "target node is disabled"}
		}
	case domain.TargetKindChain:
		chain, err := s.store.GetChain(ctx, *target.ChainID)
		if err != nil {
			return mapStoreErr(err)
		}
		if !chain.Enabled {
			return &Error{Code: CodeChainUnavailable, Detail: "target chain is disabled"}
		}
	}
	return nil
}
