package domain

import (
	"fmt"
	"strings"
	"unicode"
)

// TargetKind is the kind of node target a specify account points at.
type TargetKind string

const (
	TargetKindNode  TargetKind = "node"
	TargetKindChain TargetKind = "chain"
)

// AccountTarget is the explicit target of a specify-mode account.
type AccountTarget struct {
	Kind    TargetKind `json:"kind"`
	NodeKey NodeKey    `json:"node_key,omitempty"`
	ChainID *int64     `json:"chain_id,omitempty"`
}

// Validate checks that exactly one target is set for its kind.
func (t AccountTarget) Validate() error {
	switch t.Kind {
	case TargetKindNode:
		if strings.TrimSpace(string(t.NodeKey)) == "" {
			return fmt.Errorf("%w: node target requires node_key", ErrInvalid)
		}
		if t.ChainID != nil {
			return fmt.Errorf("%w: node target must not set chain_id", ErrInvalid)
		}
	case TargetKindChain:
		if t.ChainID == nil || *t.ChainID <= 0 {
			return fmt.Errorf("%w: chain target requires chain_id", ErrInvalid)
		}
		if t.NodeKey != "" {
			return fmt.Errorf("%w: chain target must not set node_key", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: unknown target kind %q", ErrInvalid, t.Kind)
	}
	return nil
}

// AccountTargetsEqual reports whether two targets bind the same target. Nil
// and nil are equal; a nil target differs from a set one. Only the target
// identity is compared, never account revisions or other account fields.
func AccountTargetsEqual(a, b *AccountTarget) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case TargetKindNode:
		return a.NodeKey == b.NodeKey
	case TargetKindChain:
		if a.ChainID == nil || b.ChainID == nil {
			return a.ChainID == nil && b.ChainID == nil
		}
		return *a.ChainID == *b.ChainID
	}
	return false
}

// Account is a credential bound to an entry. Passwords are never part of the
// domain record; they live in the store and are only exposed by explicit
// reveal/rotate operations.
type Account struct {
	ID       int64          `json:"id"`
	EntryID  int64          `json:"entry_id"`
	Username string         `json:"username"`
	Enabled  bool           `json:"enabled"`
	Target   *AccountTarget `json:"target"`
	Revision string         `json:"revision"`
	// Failover is a server-computed view for specify node accounts (never
	// persisted). It carries the current binding decision, effective path
	// evidence, occupancy and the last automatic switch.
	Failover *AccountFailoverView `json:"-"`
}

// ValidateUsername checks the routing key/basic-auth username rules: 1..128
// characters, no colon, no whitespace or control characters.
func ValidateUsername(username string) error {
	u := strings.TrimSpace(username)
	if u == "" {
		return fmt.Errorf("%w: username is required", ErrInvalid)
	}
	if len(u) > 128 {
		return fmt.Errorf("%w: username is too long", ErrInvalid)
	}
	for _, r := range u {
		if r == ':' || unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: username contains invalid characters", ErrInvalid)
		}
	}
	return nil
}

// Validate checks account invariants independent of the owning entry.
func (a Account) Validate() error {
	if a.EntryID <= 0 {
		return fmt.Errorf("%w: entry_id is required", ErrInvalid)
	}
	if err := ValidateUsername(a.Username); err != nil {
		return err
	}
	if a.Target != nil {
		if err := a.Target.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// ResolveAccount finds the enabled account for an entry by username.
func ResolveAccount(accounts []Account, entryID int64, username string) (Account, bool) {
	for _, a := range accounts {
		if a.EntryID == entryID && a.Enabled && a.Username == username {
			return a, true
		}
	}
	return Account{}, false
}
