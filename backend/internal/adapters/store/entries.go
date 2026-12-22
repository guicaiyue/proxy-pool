package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Entries -------------------------------------------------------------------

const entryCols = `id, name, listen_host, port, enabled, mode, strategy, filter, system_slot, category_id, chain_id,
	listener_state, listener_error, listener_since, created_at, updated_at, revision`

func scanEntry(sc interface{ Scan(...any) error }) (domain.Entry, int64, error) {
	var e domain.Entry
	var enabled int
	var filterRaw, mode, strategy, systemSlot, listenerState, listenerError, created, updated string
	var categoryID, chainID sql.NullInt64
	var listenerSince sql.NullString
	var rev int64
	if err := sc.Scan(&e.ID, &e.Name, &e.ListenHost, &e.Port, &enabled, &mode, &strategy, &filterRaw, &systemSlot, &categoryID, &chainID,
		&listenerState, &listenerError, &listenerSince, &created, &updated, &rev); err != nil {
		return domain.Entry{}, 0, err
	}
	e.Enabled = enabled == 1
	e.Mode = domain.EntryMode(mode)
	e.Strategy = domain.Strategy(strategy)
	e.SystemSlot = systemSlot
	if strings.TrimSpace(filterRaw) != "" {
		if err := decodeUseNumber([]byte(filterRaw), &e.Filter); err != nil {
			return domain.Entry{}, 0, fmt.Errorf("store: decode entry %d filter: %w", e.ID, err)
		}
	}
	e.Filter = e.Filter.Normalize()
	if categoryID.Valid {
		v := categoryID.Int64
		e.CategoryID = &v
	}
	if chainID.Valid {
		v := chainID.Int64
		e.ChainID = &v
	}
	e.Listener = domain.ListenerStatus{
		State: domain.ListenerState(listenerState),
		Error: listenerError,
		Since: parseTimePtr(listenerSince),
	}
	e.Revision = revisionString(rev)
	e.CreatedAt = parseTime(created)
	e.UpdatedAt = parseTime(updated)
	return e, rev, nil
}

func (s *Store) entryRow(ctx context.Context, id int64) (domain.Entry, int64, error) {
	e, rev, err := scanEntry(s.r.QueryRowContext(ctx, `SELECT `+entryCols+` FROM entries WHERE id = ?`, id))
	if err != nil {
		return domain.Entry{}, 0, mapDBErr(err)
	}
	return e, rev, nil
}

// ListEntries returns all entries ordered by id.
func (s *Store) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+entryCols+` FROM entries ORDER BY id`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.Entry, 0)
	for rows.Next() {
		e, _, err := scanEntry(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, e)
	}
	return out, mapDBErr(rows.Err())
}

// GetEntry returns one entry or domain.ErrNotFound.
func (s *Store) GetEntry(ctx context.Context, id int64) (domain.Entry, error) {
	e, _, err := s.entryRow(ctx, id)
	return e, err
}

// CreateEntry inserts a validated entry.
func (s *Store) CreateEntry(ctx context.Context, entry domain.Entry) (domain.Entry, error) {
	if err := entry.Validate(); err != nil {
		return domain.Entry{}, err
	}
	entry.Filter = entry.Filter.Normalize()
	created := entry.CreatedAt
	if created.IsZero() {
		created = nowUTC()
	}
	updated := entry.UpdatedAt
	if updated.IsZero() {
		updated = created
	}
	filterRaw, err := jsonMarshal(entry.Filter)
	if err != nil {
		return domain.Entry{}, fmt.Errorf("%w: encode filter: %v", domain.ErrInvalid, err)
	}
	ls := entry.Listener
	var since any
	if ls.Since != nil {
		since = fmtTime(*ls.Since)
	}
	res, err := s.w.ExecContext(ctx, `INSERT INTO entries (name, listen_host, port, enabled, mode, strategy, filter, system_slot, category_id, chain_id,
		listener_state, listener_error, listener_since, created_at, updated_at, revision)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`,
		entry.Name, entry.ListenHost, entry.Port, boolInt(entry.Enabled), string(entry.Mode), string(entry.Strategy),
		string(filterRaw), entry.SystemSlot, entry.CategoryID, entry.ChainID, string(ls.State), ls.Error, since, fmtTime(created), fmtTime(updated))
	if err != nil {
		return domain.Entry{}, mapDBErr(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return domain.Entry{}, err
	}
	return s.GetEntry(ctx, id)
}

// UpdateEntry applies mutate with If-Match semantics. Listener status is not
// changed here (use SetEntryListenerStatus).
func (s *Store) UpdateEntry(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Entry) error) (domain.Entry, error) {
	var out domain.Entry
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, rev, err := tx.entryRow(ctx, id)
		if err != nil {
			return err
		}
		if err := checkRevision(cur.Revision, expectRevision); err != nil {
			return err
		}
		if err := mutate(&cur); err != nil {
			return err
		}
		cur.ID = id
		cur.Revision = revisionString(rev)
		if err := cur.Validate(); err != nil {
			return err
		}
		cur.Filter = cur.Filter.Normalize()
		updated := cur.UpdatedAt
		if updated.IsZero() {
			updated = nowUTC()
		}
		filterRaw, err := jsonMarshal(cur.Filter)
		if err != nil {
			return fmt.Errorf("%w: encode filter: %v", domain.ErrInvalid, err)
		}
		if _, err := tx.w.ExecContext(ctx, `UPDATE entries SET name=?, listen_host=?, port=?, enabled=?, mode=?, strategy=?, filter=?, category_id=?, chain_id=?, updated_at=?, revision=? WHERE id=?`,
			cur.Name, cur.ListenHost, cur.Port, boolInt(cur.Enabled), string(cur.Mode), string(cur.Strategy),
			string(filterRaw), cur.CategoryID, cur.ChainID, fmtTime(updated), rev+1, id); err != nil {
			return mapDBErr(err)
		}
		loaded, err := tx.GetEntry(ctx, id)
		if err != nil {
			return err
		}
		out = loaded
		return nil
	})
	return out, err
}

// DeleteEntry removes an entry (accounts cascade). expectRevision is checked.
func (s *Store) DeleteEntry(ctx context.Context, id int64, expectRevision string) error {
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, _, err := tx.entryRow(ctx, id)
		if err != nil {
			return err
		}
		if err := checkRevision(cur.Revision, expectRevision); err != nil {
			return err
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM entries WHERE id = ?`, id); err != nil {
			return mapDBErr(err)
		}
		return nil
	})
}

// SetEntryListenerStatus updates only the listener columns (no revision bump).
func (s *Store) SetEntryListenerStatus(ctx context.Context, entryID int64, status domain.ListenerStatus) error {
	var since any
	if status.Since != nil {
		since = fmtTime(*status.Since)
	}
	res, err := s.w.ExecContext(ctx, `UPDATE entries SET listener_state=?, listener_error=?, listener_since=? WHERE id=?`,
		string(status.State), status.Error, since, entryID)
	if err != nil {
		return mapDBErr(err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// Accounts ------------------------------------------------------------------

const accountCols = `id, entry_id, username, enabled, target_kind, target_node_key, target_chain_id, revision`

func scanAccountRow(sc interface{ Scan(...any) error }) (domain.Account, int64, error) {
	var a domain.Account
	var enabled int
	var kind, nodeKey string
	var chainID sql.NullInt64
	var rev int64
	if err := sc.Scan(&a.ID, &a.EntryID, &a.Username, &enabled, &kind, &nodeKey, &chainID, &rev); err != nil {
		return domain.Account{}, 0, err
	}
	a.Enabled = enabled == 1
	switch domain.TargetKind(kind) {
	case domain.TargetKindNode:
		a.Target = &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: domain.NodeKey(nodeKey)}
	case domain.TargetKindChain:
		t := &domain.AccountTarget{Kind: domain.TargetKindChain}
		if chainID.Valid {
			v := chainID.Int64
			t.ChainID = &v
		}
		a.Target = t
	}
	a.Revision = revisionString(rev)
	return a, rev, nil
}

func targetColumns(t *domain.AccountTarget) (kind, nodeKey string, chainID any) {
	if t == nil {
		return "", "", nil
	}
	switch t.Kind {
	case domain.TargetKindNode:
		return string(t.Kind), string(t.NodeKey), nil
	case domain.TargetKindChain:
		if t.ChainID != nil {
			return string(t.Kind), "", *t.ChainID
		}
		return string(t.Kind), "", nil
	}
	return "", "", nil
}

func (s *Store) accountRow(ctx context.Context, entryID, id int64) (domain.Account, int64, error) {
	a, rev, err := scanAccountRow(s.r.QueryRowContext(ctx, `SELECT `+accountCols+` FROM accounts WHERE id = ? AND entry_id = ?`, id, entryID))
	if err != nil {
		return domain.Account{}, 0, mapDBErr(err)
	}
	return a, rev, nil
}

// ListAccounts returns an entry's accounts without passwords.
func (s *Store) ListAccounts(ctx context.Context, entryID int64) ([]domain.Account, error) {
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM entries WHERE id = ?`, entryID).Scan(&exists); err != nil {
		return nil, mapDBErr(err)
	}
	if exists == 0 {
		return nil, domain.ErrNotFound
	}
	rows, err := s.r.QueryContext(ctx, `SELECT `+accountCols+` FROM accounts WHERE entry_id = ? ORDER BY id`, entryID)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.Account, 0)
	for rows.Next() {
		a, _, err := scanAccountRow(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, a)
	}
	return out, mapDBErr(rows.Err())
}

// GetAccount returns one account without its password.
func (s *Store) GetAccount(ctx context.Context, entryID, id int64) (domain.Account, error) {
	a, _, err := s.accountRow(ctx, entryID, id)
	return a, err
}

// CreateAccount inserts an account with the given plaintext password.
func (s *Store) CreateAccount(ctx context.Context, account domain.Account, password string) (domain.Account, error) {
	if password == "" {
		return domain.Account{}, fmt.Errorf("%w: password is required", domain.ErrInvalid)
	}
	if err := account.Validate(); err != nil {
		return domain.Account{}, err
	}
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM entries WHERE id = ?`, account.EntryID).Scan(&exists); err != nil {
		return domain.Account{}, mapDBErr(err)
	}
	if exists == 0 {
		return domain.Account{}, domain.ErrNotFound
	}
	kind, nodeKey, chainID := targetColumns(account.Target)
	ts := fmtTime(nowUTC())
	res, err := s.w.ExecContext(ctx, `INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`,
		account.EntryID, account.Username, password, boolInt(account.Enabled), kind, nodeKey, chainID, ts, ts)
	if err != nil {
		return domain.Account{}, mapDBErr(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return domain.Account{}, err
	}
	return s.GetAccount(ctx, account.EntryID, id)
}

// UpdateAccount applies mutate with If-Match semantics. Password is untouched.
func (s *Store) UpdateAccount(ctx context.Context, entryID, id int64, expectRevision string, mutate func(*domain.Account) error) (domain.Account, error) {
	var out domain.Account
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, rev, err := tx.accountRow(ctx, entryID, id)
		if err != nil {
			return err
		}
		if err := checkRevision(cur.Revision, expectRevision); err != nil {
			return err
		}
		if err := mutate(&cur); err != nil {
			return err
		}
		cur.ID = id
		cur.EntryID = entryID
		cur.Revision = revisionString(rev)
		if err := cur.Validate(); err != nil {
			return err
		}
		kind, nodeKey, chainID := targetColumns(cur.Target)
		if _, err := tx.w.ExecContext(ctx, `UPDATE accounts SET username=?, enabled=?, target_kind=?, target_node_key=?, target_chain_id=?, updated_at=?, revision=? WHERE id=? AND entry_id=?`,
			cur.Username, boolInt(cur.Enabled), kind, nodeKey, chainID, fmtTime(nowUTC()), rev+1, id, entryID); err != nil {
			return mapDBErr(err)
		}
		loaded, err := tx.GetAccount(ctx, entryID, id)
		if err != nil {
			return err
		}
		out = loaded
		return nil
	})
	return out, err
}

// DeleteAccount removes an account, checking expectRevision.
func (s *Store) DeleteAccount(ctx context.Context, entryID, id int64, expectRevision string) error {
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, _, err := tx.accountRow(ctx, entryID, id)
		if err != nil {
			return err
		}
		if err := checkRevision(cur.Revision, expectRevision); err != nil {
			return err
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM accounts WHERE id = ? AND entry_id = ?`, id, entryID); err != nil {
			return mapDBErr(err)
		}
		return nil
	})
}

// SetAccountPassword replaces the password without touching the revision.
func (s *Store) SetAccountPassword(ctx context.Context, entryID, id int64, password string) error {
	if password == "" {
		return fmt.Errorf("%w: password is required", domain.ErrInvalid)
	}
	res, err := s.w.ExecContext(ctx, `UPDATE accounts SET password=?, updated_at=? WHERE id=? AND entry_id=?`,
		password, fmtTime(nowUTC()), id, entryID)
	if err != nil {
		return mapDBErr(err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// RevealAccountPassword returns the plaintext password of an account.
func (s *Store) RevealAccountPassword(ctx context.Context, entryID, id int64) (string, error) {
	var password string
	if err := s.r.QueryRowContext(ctx, `SELECT password FROM accounts WHERE id = ? AND entry_id = ?`, id, entryID).Scan(&password); err != nil {
		return "", mapDBErr(err)
	}
	return password, nil
}

// Chains --------------------------------------------------------------------

const chainCols = `id, name, enabled, hops, mode, filter, min_hops, max_hops, candidate_limit, probe_url,
	landing_node_key, candidates_updated_at, revision`

func scanChainTx(sc interface{ Scan(...any) error }) (domain.Chain, int64, error) {
	var c domain.Chain
	var enabled int
	var hopsRaw, mode, filterRaw, probeURL, landingNodeKey string
	var candidatesUpdated sql.NullString
	var minHops, maxHops, candidateLimit int
	var rev int64
	if err := sc.Scan(&c.ID, &c.Name, &enabled, &hopsRaw, &mode, &filterRaw, &minHops, &maxHops, &candidateLimit, &probeURL,
		&landingNodeKey, &candidatesUpdated, &rev); err != nil {
		return domain.Chain{}, 0, err
	}
	c.Enabled = enabled == 1
	c.Hops = []domain.NodeKey{}
	if strings.TrimSpace(hopsRaw) != "" {
		if err := json.Unmarshal([]byte(hopsRaw), &c.Hops); err != nil {
			return domain.Chain{}, 0, fmt.Errorf("store: decode chain %d hops: %w", c.ID, err)
		}
	}
	if c.Hops == nil {
		c.Hops = []domain.NodeKey{}
	}
	c.Mode = domain.ChainMode(mode)
	c.Filter = domain.Filter{}
	if strings.TrimSpace(filterRaw) != "" {
		if err := decodeUseNumber([]byte(filterRaw), &c.Filter); err != nil {
			return domain.Chain{}, 0, fmt.Errorf("store: decode chain %d filter: %w", c.ID, err)
		}
	}
	c.MinHops = minHops
	c.MaxHops = maxHops
	c.CandidateLimit = candidateLimit
	c.ProbeURL = probeURL
	c.LandingNodeKey = domain.NodeKey(landingNodeKey)
	c.CandidatesUpdatedAt = parseTimePtr(candidatesUpdated)
	c = c.Normalize()
	c.Revision = revisionString(rev)
	c.Health = domain.Health{State: domain.HealthUnknown}
	return c, rev, nil
}

func (s *Store) chainRow(ctx context.Context, id int64) (domain.Chain, int64, error) {
	c, rev, err := scanChainTx(s.r.QueryRowContext(ctx, `SELECT `+chainCols+` FROM chains WHERE id = ?`, id))
	if err != nil {
		return domain.Chain{}, 0, mapDBErr(err)
	}
	h, err := s.chainHealth(ctx, id)
	if err != nil {
		return domain.Chain{}, 0, err
	}
	c.Health = h
	return c, rev, nil
}

// ListChains returns all chains with health, ordered by id.
func (s *Store) ListChains(ctx context.Context) ([]domain.Chain, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+chainCols+` FROM chains ORDER BY id`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.Chain, 0)
	for rows.Next() {
		c, _, err := scanChainTx(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	for i := range out {
		h, err := s.chainHealth(ctx, out[i].ID)
		if err != nil {
			return nil, err
		}
		out[i].Health = h
	}
	return out, nil
}

// GetChain returns one chain with health or domain.ErrNotFound.
func (s *Store) GetChain(ctx context.Context, id int64) (domain.Chain, error) {
	c, _, err := s.chainRow(ctx, id)
	return c, err
}

// CreateChain inserts a validated chain.
func (s *Store) CreateChain(ctx context.Context, chain domain.Chain) (domain.Chain, error) {
	chain = chain.Normalize()
	if err := chain.Validate(); err != nil {
		return domain.Chain{}, err
	}
	hopsRaw, err := jsonMarshal(chain.Hops)
	if err != nil {
		return domain.Chain{}, fmt.Errorf("%w: encode chain hops: %v", domain.ErrInvalid, err)
	}
	filterRaw, err := jsonMarshal(chain.Filter)
	if err != nil {
		return domain.Chain{}, fmt.Errorf("%w: encode chain filter: %v", domain.ErrInvalid, err)
	}
	ts := fmtTime(nowUTC())
	res, err := s.w.ExecContext(ctx, `INSERT INTO chains (name, enabled, hops, mode, filter, min_hops, max_hops, candidate_limit, probe_url,
		landing_node_key, candidates_updated_at, created_at, updated_at, revision)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`,
		chain.Name, boolInt(chain.Enabled), string(hopsRaw), string(chain.Mode), string(filterRaw),
		chain.MinHops, chain.MaxHops, chain.CandidateLimit, chain.ProbeURL,
		string(chain.LandingNodeKey), fmtTimePtr(chain.CandidatesUpdatedAt), ts, ts)
	if err != nil {
		return domain.Chain{}, mapDBErr(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return domain.Chain{}, err
	}
	return s.GetChain(ctx, id)
}

// UpdateChain applies mutate with If-Match semantics.
func (s *Store) UpdateChain(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Chain) error) (domain.Chain, error) {
	var out domain.Chain
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, rev, err := tx.chainRow(ctx, id)
		if err != nil {
			return err
		}
		if err := checkRevision(cur.Revision, expectRevision); err != nil {
			return err
		}
		if err := mutate(&cur); err != nil {
			return err
		}
		cur.ID = id
		cur.Revision = revisionString(rev)
		cur = cur.Normalize()
		if err := cur.Validate(); err != nil {
			return err
		}
		hopsRaw, err := jsonMarshal(cur.Hops)
		if err != nil {
			return fmt.Errorf("%w: encode chain hops: %v", domain.ErrInvalid, err)
		}
		filterRaw, err := jsonMarshal(cur.Filter)
		if err != nil {
			return fmt.Errorf("%w: encode chain filter: %v", domain.ErrInvalid, err)
		}
		if _, err := tx.w.ExecContext(ctx, `UPDATE chains SET name=?, enabled=?, hops=?, mode=?, filter=?, min_hops=?, max_hops=?, candidate_limit=?, probe_url=?,
			landing_node_key=?, candidates_updated_at=?, updated_at=?, revision=? WHERE id=?`,
			cur.Name, boolInt(cur.Enabled), string(hopsRaw), string(cur.Mode), string(filterRaw),
			cur.MinHops, cur.MaxHops, cur.CandidateLimit, cur.ProbeURL,
			string(cur.LandingNodeKey), fmtTimePtr(cur.CandidatesUpdatedAt), fmtTime(nowUTC()), rev+1, id); err != nil {
			return mapDBErr(err)
		}
		loaded, err := tx.GetChain(ctx, id)
		if err != nil {
			return err
		}
		out = loaded
		return nil
	})
	return out, err
}

// SetChainCandidatesUpdatedAt records when a chain's candidate set was last
// refreshed. It does not bump the chain revision. A zero at uses the store
// clock (current UTC); the store also lets callers without an injected clock
// (such as the candidate generator) reuse this method.
func (s *Store) SetChainCandidatesUpdatedAt(ctx context.Context, chainID int64, at time.Time) error {
	if at.IsZero() {
		at = nowUTC()
	}
	res, err := s.w.ExecContext(ctx, `UPDATE chains SET candidates_updated_at=? WHERE id=?`, fmtTime(at), chainID)
	if err != nil {
		return mapDBErr(err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// DeleteChain removes a chain, clearing account targets and chain health.
// Entries pointing at the chain have chain_id set to NULL by the FK.
func (s *Store) DeleteChain(ctx context.Context, id int64, expectRevision string) error {
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, _, err := tx.chainRow(ctx, id)
		if err != nil {
			return err
		}
		if err := checkRevision(cur.Revision, expectRevision); err != nil {
			return err
		}
		if _, err := tx.w.ExecContext(ctx, `UPDATE accounts SET target_kind='', target_chain_id=NULL, updated_at=?, revision=revision+1
			WHERE target_kind='chain' AND target_chain_id = ?`, fmtTime(nowUTC()), id); err != nil {
			return mapDBErr(err)
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM target_health WHERE target_kind = 'chain' AND target_id = ?`, strconv.FormatInt(id, 10)); err != nil {
			return mapDBErr(err)
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM chains WHERE id = ?`, id); err != nil {
			return mapDBErr(err)
		}
		return nil
	})
}

// Zones ---------------------------------------------------------------------

// ListZones returns all zones ordered by country.
func (s *Store) ListZones(ctx context.Context) ([]domain.Zone, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT country, zone, updated_at FROM zones ORDER BY country`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.Zone, 0)
	for rows.Next() {
		var z domain.Zone
		var updated string
		if err := rows.Scan(&z.Country, &z.Zone, &updated); err != nil {
			return nil, mapDBErr(err)
		}
		z.UpdatedAt = parseTime(updated)
		out = append(out, z)
	}
	return out, mapDBErr(rows.Err())
}

// PutZones replaces the stored zone catalog with the given set.
func (s *Store) PutZones(ctx context.Context, zones []domain.Zone) error {
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		if len(zones) == 0 {
			if _, err := tx.w.ExecContext(ctx, `DELETE FROM zones`); err != nil {
				return mapDBErr(err)
			}
			return nil
		}
		countries := make([]any, 0, len(zones))
		for _, z := range zones {
			countries = append(countries, strings.ToUpper(strings.TrimSpace(z.Country)))
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM zones WHERE country NOT IN (`+placeholders(len(countries))+`)`, countries...); err != nil {
			return mapDBErr(err)
		}
		for _, z := range zones {
			country := strings.ToUpper(strings.TrimSpace(z.Country))
			if country == "" {
				continue
			}
			updated := z.UpdatedAt
			if updated.IsZero() {
				updated = nowUTC()
			}
			if _, err := tx.w.ExecContext(ctx, `INSERT INTO zones (country, zone, updated_at) VALUES (?, ?, ?)
				ON CONFLICT(country) DO UPDATE SET zone=excluded.zone, updated_at=excluded.updated_at`,
				country, strings.TrimSpace(z.Zone), fmtTime(updated)); err != nil {
				return mapDBErr(err)
			}
		}
		return nil
	})
}
