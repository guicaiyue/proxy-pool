package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Operations -----------------------------------------------------------------

const opCols = `id, kind, state, progress_done, progress_total, result, error, idempotency_key,
	created_at, started_at, finished_at, updated_at`

func scanOperation(sc interface{ Scan(...any) error }) (domain.Operation, error) {
	var o domain.Operation
	var state, resultRaw, errorRaw, created, updated string
	var started, finished sql.NullString
	if err := sc.Scan(&o.ID, &o.Kind, &state, &o.Progress.Done, &o.Progress.Total, &resultRaw, &errorRaw,
		&o.IdempotencyKey, &created, &started, &finished, &updated); err != nil {
		return domain.Operation{}, err
	}
	o.State = domain.OperationState(state)
	if strings.TrimSpace(resultRaw) != "" && resultRaw != "null" {
		if err := decodeUseNumber([]byte(resultRaw), &o.Result); err != nil {
			return domain.Operation{}, fmt.Errorf("store: decode operation %s result: %w", o.ID, err)
		}
	}
	if strings.TrimSpace(errorRaw) != "" && errorRaw != "null" {
		var oe domain.OperationError
		if err := decodeUseNumber([]byte(errorRaw), &oe); err != nil {
			return domain.Operation{}, fmt.Errorf("store: decode operation %s error: %w", o.ID, err)
		}
		o.Error = &oe
	}
	o.CreatedAt = parseTime(created)
	o.StartedAt = parseTimePtr(started)
	o.FinishedAt = parseTimePtr(finished)
	return o, nil
}

// CreateOperation inserts a queued operation. Duplicate idempotency keys
// return domain.ErrConflict.
func (s *Store) CreateOperation(ctx context.Context, op domain.Operation) (domain.Operation, error) {
	if op.ID == "" || op.Kind == "" {
		return domain.Operation{}, fmt.Errorf("%w: operation id and kind are required", domain.ErrInvalid)
	}
	if op.State == "" {
		op.State = domain.OperationQueued
	}
	if !op.State.Valid() {
		return domain.Operation{}, fmt.Errorf("%w: invalid operation state %q", domain.ErrInvalid, op.State)
	}
	if op.CreatedAt.IsZero() {
		op.CreatedAt = nowUTC()
	}
	resultRaw := "null"
	if op.Result != nil {
		raw, err := jsonMarshal(op.Result)
		if err != nil {
			return domain.Operation{}, fmt.Errorf("%w: encode result: %v", domain.ErrInvalid, err)
		}
		resultRaw = string(raw)
	}
	errorRaw := "null"
	if op.Error != nil {
		raw, err := jsonMarshal(op.Error)
		if err != nil {
			return domain.Operation{}, fmt.Errorf("%w: encode error: %v", domain.ErrInvalid, err)
		}
		errorRaw = string(raw)
	}
	_, err := s.w.ExecContext(ctx, `INSERT INTO operations (id, kind, state, progress_done, progress_total, result, error, idempotency_key, created_at, started_at, finished_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		op.ID, op.Kind, string(op.State), op.Progress.Done, op.Progress.Total, resultRaw, errorRaw, op.IdempotencyKey,
		fmtTime(op.CreatedAt), fmtTimePtr(op.StartedAt), fmtTimePtr(op.FinishedAt), fmtTime(nowUTC()))
	if err != nil {
		return domain.Operation{}, mapDBErr(err)
	}
	return s.GetOperation(ctx, op.ID)
}

// GetOperation returns one operation or domain.ErrNotFound.
func (s *Store) GetOperation(ctx context.Context, id string) (domain.Operation, error) {
	op, err := scanOperation(s.r.QueryRowContext(ctx, `SELECT `+opCols+` FROM operations WHERE id = ?`, id))
	if err != nil {
		return domain.Operation{}, mapDBErr(err)
	}
	return op, nil
}

// FindOperationByIdempotencyKey returns a previously created operation for the
// same Idempotency-Key. An empty key never matches.
func (s *Store) FindOperationByIdempotencyKey(ctx context.Context, key string) (domain.Operation, bool, error) {
	if key == "" {
		return domain.Operation{}, false, nil
	}
	op, err := scanOperation(s.r.QueryRowContext(ctx, `SELECT `+opCols+` FROM operations WHERE idempotency_key = ?`, key))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Operation{}, false, nil
	}
	if err != nil {
		return domain.Operation{}, false, mapDBErr(err)
	}
	return op, true, nil
}

// UpdateOperation applies mutate to an existing operation and persists its
// mutable fields. CreatedAt and IdempotencyKey are immutable.
func (s *Store) UpdateOperation(ctx context.Context, id string, mutate func(*domain.Operation) error) (domain.Operation, error) {
	var out domain.Operation
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		cur, err := tx.GetOperation(ctx, id)
		if err != nil {
			return err
		}
		if err := mutate(&cur); err != nil {
			return err
		}
		cur.ID = id
		if cur.State == "" {
			cur.State = domain.OperationQueued
		}
		if !cur.State.Valid() {
			return fmt.Errorf("%w: invalid operation state %q", domain.ErrInvalid, cur.State)
		}
		resultRaw := "null"
		if cur.Result != nil {
			raw, err := jsonMarshal(cur.Result)
			if err != nil {
				return fmt.Errorf("%w: encode result: %v", domain.ErrInvalid, err)
			}
			resultRaw = string(raw)
		}
		errorRaw := "null"
		if cur.Error != nil {
			raw, err := jsonMarshal(cur.Error)
			if err != nil {
				return fmt.Errorf("%w: encode error: %v", domain.ErrInvalid, err)
			}
			errorRaw = string(raw)
		}
		_, err = tx.w.ExecContext(ctx, `UPDATE operations SET kind=?, state=?, progress_done=?, progress_total=?, result=?, error=?,
			started_at=?, finished_at=?, updated_at=? WHERE id=?`,
			cur.Kind, string(cur.State), cur.Progress.Done, cur.Progress.Total, resultRaw, errorRaw,
			fmtTimePtr(cur.StartedAt), fmtTimePtr(cur.FinishedAt), fmtTime(nowUTC()), id)
		if err != nil {
			return mapDBErr(err)
		}
		loaded, err := tx.GetOperation(ctx, id)
		if err != nil {
			return err
		}
		out = loaded
		return nil
	})
	return out, err
}

func encodeOffsetCursor(offset int) string {
	return base64.RawURLEncoding.EncodeToString([]byte("off:" + fmt.Sprint(offset)))
}

func decodeOffsetCursor(cursor string) (int, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, err
	}
	s := string(raw)
	if !strings.HasPrefix(s, "off:") {
		return 0, errors.New("bad offset cursor")
	}
	var n int
	if _, err := fmt.Sscanf(strings.TrimPrefix(s, "off:"), "%d", &n); err != nil || n < 0 {
		return 0, errors.New("bad offset cursor")
	}
	return n, nil
}

// ListOperations returns operations newest first with offset-cursor paging.
func (s *Store) ListOperations(ctx context.Context, filter app.OperationFilter, page app.Page) ([]domain.Operation, string, error) {
	limit := page.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	offset := 0
	if page.Cursor != "" {
		var err error
		offset, err = decodeOffsetCursor(page.Cursor)
		if err != nil {
			return nil, "", fmt.Errorf("%w: invalid cursor", domain.ErrInvalid)
		}
	}
	query := `SELECT ` + opCols + ` FROM operations WHERE 1=1`
	var args []any
	if filter.State != "" {
		query += ` AND state = ?`
		args = append(args, string(filter.State))
	}
	if filter.Kind != "" {
		query += ` AND kind = ?`
		args = append(args, filter.Kind)
	}
	query += ` ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?`
	args = append(args, limit+1, offset)
	rows, err := s.r.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.Operation, 0, limit)
	for rows.Next() {
		op, err := scanOperation(rows)
		if err != nil {
			return nil, "", mapDBErr(err)
		}
		out = append(out, op)
	}
	if err := rows.Err(); err != nil {
		return nil, "", mapDBErr(err)
	}
	next := ""
	if len(out) > limit {
		out = out[:limit]
		next = encodeOffsetCursor(offset + limit)
	}
	return out, next, nil
}

// Events --------------------------------------------------------------------

// AppendEvent persists an event and returns it with its assigned Seq.
func (s *Store) AppendEvent(ctx context.Context, evt domain.Event) (domain.Event, error) {
	if strings.TrimSpace(evt.Type) == "" {
		return domain.Event{}, fmt.Errorf("%w: event type is required", domain.ErrInvalid)
	}
	at := evt.At
	if at.IsZero() {
		at = nowUTC()
	}
	dataRaw := "{}"
	if evt.Data != nil {
		raw, err := jsonMarshal(evt.Data)
		if err != nil {
			return domain.Event{}, fmt.Errorf("%w: encode event data: %v", domain.ErrInvalid, err)
		}
		dataRaw = string(raw)
	}
	res, err := s.w.ExecContext(ctx, `INSERT INTO events (type, data, at) VALUES (?, ?, ?)`, evt.Type, dataRaw, fmtTime(at))
	if err != nil {
		return domain.Event{}, mapDBErr(err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return domain.Event{}, err
	}
	evt.Seq = seq
	evt.At = at
	if evt.Data == nil {
		evt.Data = map[string]any{}
	}
	return evt, nil
}

// ListEvents returns persisted events with seq > afterSeq ordered by seq.
func (s *Store) ListEvents(ctx context.Context, afterSeq int64, limit int) ([]domain.Event, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	rows, err := s.r.QueryContext(ctx, `SELECT seq, type, data, at FROM events WHERE seq > ? ORDER BY seq ASC LIMIT ?`, afterSeq, limit)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.Event, 0)
	for rows.Next() {
		var evt domain.Event
		var dataRaw, at string
		if err := rows.Scan(&evt.Seq, &evt.Type, &dataRaw, &at); err != nil {
			return nil, mapDBErr(err)
		}
		evt.At = parseTime(at)
		evt.Data = map[string]any{}
		if strings.TrimSpace(dataRaw) != "" {
			if err := decodeUseNumber([]byte(dataRaw), &evt.Data); err != nil {
				return nil, fmt.Errorf("store: decode event %d data: %w", evt.Seq, err)
			}
		}
		out = append(out, evt)
	}
	return out, mapDBErr(rows.Err())
}

// LatestEventSeq returns the highest event sequence (0 when there are none).
func (s *Store) LatestEventSeq(ctx context.Context) (int64, error) {
	var seq sql.NullInt64
	if err := s.r.QueryRowContext(ctx, `SELECT MAX(seq) FROM events`).Scan(&seq); err != nil {
		return 0, mapDBErr(err)
	}
	if !seq.Valid {
		return 0, nil
	}
	return seq.Int64, nil
}

// Logs ----------------------------------------------------------------------

// AppendLog persists one log entry and returns it with its assigned Seq.
func (s *Store) AppendLog(ctx context.Context, entry domain.LogEntry) (domain.LogEntry, error) {
	at := entry.At
	if at.IsZero() {
		at = nowUTC()
	}
	level := strings.ToLower(strings.TrimSpace(entry.Level))
	if level == "" {
		level = "info"
	}
	attrsRaw := "{}"
	if entry.Attrs != nil {
		raw, err := jsonMarshal(entry.Attrs)
		if err != nil {
			return domain.LogEntry{}, fmt.Errorf("%w: encode log attrs: %v", domain.ErrInvalid, err)
		}
		attrsRaw = string(raw)
	}
	res, err := s.w.ExecContext(ctx, `INSERT INTO logs (at, level, message, attrs) VALUES (?, ?, ?, ?)`,
		fmtTime(at), level, entry.Message, attrsRaw)
	if err != nil {
		return domain.LogEntry{}, mapDBErr(err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return domain.LogEntry{}, err
	}
	entry.Seq = seq
	entry.At = at
	entry.Level = level
	return entry, nil
}

// ListLogs returns log entries with seq > after, optionally filtered by level,
// ordered by seq.
func (s *Store) ListLogs(ctx context.Context, after int64, limit int, level string) ([]domain.LogEntry, error) {
	if limit <= 0 {
		limit = 200
	}
	if limit > 1000 {
		limit = 1000
	}
	query := `SELECT seq, at, level, message, attrs FROM logs WHERE seq > ?`
	args := []any{after}
	if strings.TrimSpace(level) != "" {
		query += ` AND level = ?`
		args = append(args, strings.ToLower(strings.TrimSpace(level)))
	}
	query += ` ORDER BY seq ASC LIMIT ?`
	args = append(args, limit)
	rows, err := s.r.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.LogEntry, 0)
	for rows.Next() {
		var entry domain.LogEntry
		var at, attrsRaw string
		if err := rows.Scan(&entry.Seq, &at, &entry.Level, &entry.Message, &attrsRaw); err != nil {
			return nil, mapDBErr(err)
		}
		entry.At = parseTime(at)
		if strings.TrimSpace(attrsRaw) != "" && attrsRaw != "{}" {
			entry.Attrs = map[string]any{}
			if err := decodeUseNumber([]byte(attrsRaw), &entry.Attrs); err != nil {
				return nil, fmt.Errorf("store: decode log %d attrs: %w", entry.Seq, err)
			}
		}
		out = append(out, entry)
	}
	return out, mapDBErr(rows.Err())
}

// Maintenance helpers (not part of app.Store) --------------------------------

// PruneOperationsBefore deletes terminal operations created before cutoff.
func (s *Store) PruneOperationsBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.w.ExecContext(ctx, `DELETE FROM operations WHERE state IN ('succeeded','failed','canceled') AND created_at < ?`, fmtTime(cutoff))
	if err != nil {
		return 0, mapDBErr(err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// PruneEventsBefore deletes events older than cutoff.
func (s *Store) PruneEventsBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.w.ExecContext(ctx, `DELETE FROM events WHERE at < ?`, fmtTime(cutoff))
	if err != nil {
		return 0, mapDBErr(err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// PruneLogsBefore deletes logs older than cutoff.
func (s *Store) PruneLogsBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.w.ExecContext(ctx, `DELETE FROM logs WHERE at < ?`, fmtTime(cutoff))
	if err != nil {
		return 0, mapDBErr(err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}
