package domain

import (
	"fmt"
	"strings"
	"unicode"
)

// AccountTarget is the optional landing-node binding of an account.
type AccountTarget struct {
	NodeKey NodeKey `json:"node_key"`
}

// Validate checks that the target names a node.
func (t AccountTarget) Validate() error {
	if strings.TrimSpace(string(t.NodeKey)) == "" {
		return fmt.Errorf("%w: node target requires node_key", ErrInvalid)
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
	return a.NodeKey == b.NodeKey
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
	// Failover is a server-computed view for node-bound accounts of a
	// failover-enabled entry (never persisted). It carries the current binding
	// decision, effective path evidence, occupancy and the last automatic
	// switch.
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
