package store

import (
	"context"
	"fmt"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Account failover switch history -------------------------------------------
//
// account_failover_switches is append-only: every committed automatic
// rebinding adds one row with the old/new landing node key, the machine reason
// and the selection basis. The account's current target on accounts.target_*
// remains the single source of truth; history never rewrites it.

const accountFailoverSwitchCols = `id, entry_id, account_id, old_node_key, new_node_key, reason, basis, created_at`

// scanAccountFailoverSwitch parses one history row. Timestamps use the store's
// fixed time layout so a row round-trips exactly.
func scanAccountFailoverSwitch(sc interface{ Scan(...any) error }) (domain.AccountFailoverSwitch, error) {
	var sw domain.AccountFailoverSwitch
	var oldKey, newKey, reason, basis, created string
	if err := sc.Scan(&sw.ID, &sw.EntryID, &sw.AccountID, &oldKey, &newKey, &reason, &basis, &created); err != nil {
		return domain.AccountFailoverSwitch{}, err
	}
	sw.OldNodeKey = domain.NodeKey(oldKey)
	sw.NewNodeKey = domain.NodeKey(newKey)
	sw.Reason = domain.FailoverReason(reason)
	sw.Basis = basis
	sw.CreatedAt = parseTime(created)
	return sw, nil
}

// ApplyAccountFailoverSwitches commits one allocator batch in a single
// transaction. Every switch moves an account's persisted target to a new node
// and appends one history row. Before any write, the entry revision, each
// account revision and the account's current node target are checked, so a
// concurrent manual edit or a second allocator fails as a conflict instead of
// silently overwriting the binding. Any error rolls the whole batch back: no
// account is changed and no history row is left behind.
//
// A duplicate account id in one batch is rejected up front (a batch must not
// move the same account twice); EntryID must exist and the entry must still
// have ExpectEntryRevision. At defaults to the store clock.
func (s *Store) ApplyAccountFailoverSwitches(ctx context.Context, batch domain.FailoverBatch) (domain.FailoverBatchResult, error) {
	if batch.EntryID <= 0 {
		return domain.FailoverBatchResult{}, fmt.Errorf("%w: entry_id is required", domain.ErrInvalid)
	}
	seen := make(map[int64]bool, len(batch.Switches))
	for _, req := range batch.Switches {
		if req.AccountID <= 0 {
			return domain.FailoverBatchResult{}, fmt.Errorf("%w: account_id is required", domain.ErrInvalid)
		}
		if seen[req.AccountID] {
			return domain.FailoverBatchResult{}, fmt.Errorf("%w: duplicate account %d in failover batch", domain.ErrInvalid, req.AccountID)
		}
		seen[req.AccountID] = true
		if strings.TrimSpace(string(req.NewNodeKey)) == "" {
			return domain.FailoverBatchResult{}, fmt.Errorf("%w: account %d new_node_key is required", domain.ErrInvalid, req.AccountID)
		}
	}
	at := batch.At
	if at.IsZero() {
		at = nowUTC()
	}
	at = at.UTC()
	stamp := fmtTime(at)

	var out domain.FailoverBatchResult
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		entry, _, err := tx.entryRow(ctx, batch.EntryID)
		if err != nil {
			return err
		}
		if err := checkRevision(entry.Revision, batch.ExpectEntryRevision); err != nil {
			return err
		}
		applied := make([]domain.AccountFailoverSwitch, 0, len(batch.Switches))
		accounts := make([]domain.Account, 0, len(batch.Switches))
		for _, req := range batch.Switches {
			acc, _, err := tx.accountRow(ctx, batch.EntryID, req.AccountID)
			if err != nil {
				return err
			}
			if err := checkRevision(acc.Revision, req.ExpectRevision); err != nil {
				return fmt.Errorf("%w: account %d revision changed", domain.ErrConflict, req.AccountID)
			}
			if !acc.Enabled {
				return fmt.Errorf("%w: account %d is disabled", domain.ErrConflict, req.AccountID)
			}
			if acc.Target == nil || acc.Target.Kind != domain.TargetKindNode || acc.Target.NodeKey != req.OldNodeKey {
				return fmt.Errorf("%w: account %d target changed", domain.ErrConflict, req.AccountID)
			}
			// The decision was computed from an earlier snapshot. The durable
			// target invariants must still hold inside this transaction: a
			// subscription apply between the snapshot check and here may have
			// removed, disabled or detached the replacement node. Returning a
			// conflict makes the allocator re-read and decide again instead of
			// leaving a committed history row that points at a dead node. The
			// same helper validates manual account writes, so every binding
			// path agrees on what a usable target is.
			problem, err := tx.checkNodeTarget(ctx, entry, req.NewNodeKey, true)
			if err != nil {
				return err
			}
			if problem != "" {
				return fmt.Errorf("%w: account %d new target node %q %s", domain.ErrConflict, req.AccountID, req.NewNodeKey, problem)
			}
			if _, err := tx.w.ExecContext(ctx,
				`UPDATE accounts SET target_node_key=?, target_kind='node', target_chain_id=NULL, updated_at=?, revision=revision+1 WHERE id=? AND entry_id=?`,
				string(req.NewNodeKey), stamp, req.AccountID, batch.EntryID); err != nil {
				return mapDBErr(err)
			}
			res, err := tx.w.ExecContext(ctx,
				`INSERT INTO account_failover_switches (entry_id, account_id, old_node_key, new_node_key, reason, basis, created_at)
				VALUES (?, ?, ?, ?, ?, ?, ?)`,
				batch.EntryID, req.AccountID, string(req.OldNodeKey), string(req.NewNodeKey), string(req.Reason), req.Basis, stamp)
			if err != nil {
				return mapDBErr(err)
			}
			id, err := res.LastInsertId()
			if err != nil {
				return err
			}
			loaded, err := tx.GetAccount(ctx, batch.EntryID, req.AccountID)
			if err != nil {
				return err
			}
			applied = append(applied, domain.AccountFailoverSwitch{
				ID:         id,
				EntryID:    batch.EntryID,
				AccountID:  req.AccountID,
				OldNodeKey: req.OldNodeKey,
				NewNodeKey: req.NewNodeKey,
				Reason:     req.Reason,
				Basis:      req.Basis,
				CreatedAt:  at,
			})
			accounts = append(accounts, loaded)
		}
		// A switch never edits the entry row, but re-read it after the writes so
		// the reported revision always reflects the state at commit time.
		fresh, err := tx.GetEntry(ctx, batch.EntryID)
		if err != nil {
			return err
		}
		out = domain.FailoverBatchResult{
			EntryRevision: fresh.Revision,
			Applied:       applied,
			Accounts:      accounts,
		}
		return nil
	})
	if err != nil {
		return domain.FailoverBatchResult{}, err
	}
	return out, nil
}

// LatestAccountFailoverSwitches returns the most recent committed switch per
// account of one entry, keyed by account id. Accounts that never switched are
// absent from the map. The entry need not exist; an unknown entry has no
// history.
func (s *Store) LatestAccountFailoverSwitches(ctx context.Context, entryID int64) (map[int64]domain.AccountFailoverSwitch, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT `+accountFailoverSwitchCols+` FROM account_failover_switches WHERE entry_id = ? ORDER BY id DESC`, entryID)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[int64]domain.AccountFailoverSwitch)
	for rows.Next() {
		sw, err := scanAccountFailoverSwitch(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		// Rows are ordered newest first, so the first row seen for an account is
		// its latest switch.
		if _, ok := out[sw.AccountID]; !ok {
			out[sw.AccountID] = sw
		}
	}
	return out, mapDBErr(rows.Err())
}

// ListAccountFailoverSwitches returns one account's switch history, newest
// first. limit defaults to 20 when unset (zero or negative) and is capped at
// 200.
func (s *Store) ListAccountFailoverSwitches(ctx context.Context, accountID int64, limit int) ([]domain.AccountFailoverSwitch, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	rows, err := s.r.QueryContext(ctx,
		`SELECT `+accountFailoverSwitchCols+` FROM account_failover_switches WHERE account_id = ? ORDER BY id DESC LIMIT ?`,
		accountID, limit)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.AccountFailoverSwitch, 0, limit)
	for rows.Next() {
		sw, err := scanAccountFailoverSwitch(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, sw)
	}
	return out, mapDBErr(rows.Err())
}
