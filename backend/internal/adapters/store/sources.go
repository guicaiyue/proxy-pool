package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const sourceCols = `id, name, url, kind, enabled, schedule_interval_s, priority, options, headers,
	etag, last_modified, last_run_id, last_sha256, last_ok_at, node_count, next_attempt_at, last_error,
	created_at, updated_at, revision`

type sourceRow struct {
	src       domain.Source
	rev       int64
	headers   map[string]string
	lastError string
	created   time.Time
	updated   time.Time
}

func scanSourceRow(sc interface{ Scan(...any) error }) (sourceRow, error) {
	var row sourceRow
	var kind, options, headers string
	var enabled int
	var scheduleS, priority, nodeCount int
	var lastRun sql.NullInt64
	var lastOK, nextAttempt sql.NullString
	var rev int64
	var created, updated string
	if err := sc.Scan(&row.src.ID, &row.src.Name, &row.src.URL, &kind, &enabled, &scheduleS, &priority,
		&options, &headers, &row.src.State.ETag, &row.src.State.LastModified, &lastRun,
		&row.src.State.LastSHA256, &lastOK, &nodeCount, &nextAttempt, &row.lastError,
		&created, &updated, &rev); err != nil {
		return sourceRow{}, err
	}
	row.src.Kind = domain.SourceKind(kind)
	row.src.Enabled = enabled == 1
	row.src.Schedule.IntervalSeconds = scheduleS
	row.src.Priority = priority
	row.src.Options = domain.DefaultSourceOptions()
	if strings.TrimSpace(options) != "" {
		if err := decodeUseNumber([]byte(options), &row.src.Options); err != nil {
			return sourceRow{}, fmt.Errorf("store: decode source %d options: %w", row.src.ID, err)
		}
	}
	row.headers = map[string]string{}
	if strings.TrimSpace(headers) != "" {
		if err := json.Unmarshal([]byte(headers), &row.headers); err != nil {
			return sourceRow{}, fmt.Errorf("store: decode source %d headers: %w", row.src.ID, err)
		}
	}
	if row.src.Options.HeaderNames == nil {
		row.src.Options.HeaderNames = []string{}
	}
	if row.src.Options.DNSServers == nil {
		row.src.Options.DNSServers = []string{}
	}
	hdrs := make(map[string]string, len(row.headers))
	for k, v := range row.headers {
		hdrs[k] = v
	}
	row.src.Headers = hdrs
	if lastRun.Valid {
		v := lastRun.Int64
		row.src.State.LastRunID = &v
	}
	row.src.State.LastOKAt = parseTimePtr(lastOK)
	row.src.State.NodeCount = nodeCount
	row.src.State.NextAttemptAt = parseTimePtr(nextAttempt)
	row.src.Revision = revisionString(rev)
	row.rev = rev
	row.created = parseTime(created)
	row.updated = parseTime(updated)
	return row, nil
}

func (s *Store) sourceRowByID(ctx context.Context, id int64) (sourceRow, error) {
	row, err := scanSourceRow(s.r.QueryRowContext(ctx, `SELECT `+sourceCols+` FROM sources WHERE id = ?`, id))
	if err != nil {
		return sourceRow{}, mapDBErr(err)
	}
	return row, nil
}

// ListSources returns all sources ordered by priority ASC, id ASC.
func (s *Store) ListSources(ctx context.Context) ([]domain.Source, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+sourceCols+` FROM sources ORDER BY priority ASC, id ASC`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.Source, 0)
	for rows.Next() {
		row, err := scanSourceRow(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, row.src)
	}
	return out, mapDBErr(rows.Err())
}

// GetSource returns one source or domain.ErrNotFound.
func (s *Store) GetSource(ctx context.Context, id int64) (domain.Source, error) {
	row, err := s.sourceRowByID(ctx, id)
	if err != nil {
		return domain.Source{}, err
	}
	return row.src, nil
}

// CreateSource inserts a source. Name is unique (domain.ErrConflict).
func (s *Store) CreateSource(ctx context.Context, src domain.Source) (domain.Source, error) {
	if src.Kind == "" {
		src.Kind = domain.SourceKindURL
	}
	if src.Options.TimeoutMS == 0 && src.Options.MaxBytes == 0 && src.Options.SuspectMinRatio == 0 {
		src.Options = domain.DefaultSourceOptions()
	}
	if src.Options.HeaderNames == nil {
		src.Options.HeaderNames = []string{}
	}
	if src.Options.DNSServers == nil {
		src.Options.DNSServers = []string{}
	}
	options, err := jsonMarshal(src.Options)
	if err != nil {
		return domain.Source{}, fmt.Errorf("%w: encode options: %v", domain.ErrInvalid, err)
	}
	headers := src.Headers
	if headers == nil {
		headers = map[string]string{}
	}
	headersRaw, err := jsonMarshal(headers)
	if err != nil {
		return domain.Source{}, fmt.Errorf("%w: encode headers: %v", domain.ErrInvalid, err)
	}
	ts := fmtTime(nowUTC())
	res, err := s.w.ExecContext(ctx, `INSERT INTO sources (name, url, kind, enabled, schedule_interval_s, priority, options, headers, created_at, updated_at, revision)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`,
		src.Name, src.URL, string(src.Kind), boolInt(src.Enabled), src.Schedule.IntervalSeconds, src.Priority,
		string(options), string(headersRaw), ts, ts)
	if err != nil {
		return domain.Source{}, mapDBErr(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return domain.Source{}, err
	}
	return s.GetSource(ctx, id)
}

// UpdateSource applies mutate with If-Match semantics. State columns managed by
// the app (state, headers) are preserved; mutate may change State as well.
func (s *Store) UpdateSource(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Source) error) (domain.Source, error) {
	var out domain.Source
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		row, err := tx.sourceRowByID(ctx, id)
		if err != nil {
			return err
		}
		if err := checkRevision(row.src.Revision, expectRevision); err != nil {
			return err
		}
		cur := row.src
		oldPriority := cur.Priority
		if err := mutate(&cur); err != nil {
			return err
		}
		cur.ID = row.src.ID
		cur.Revision = row.src.Revision
		if cur.Options.DNSServers == nil {
			cur.Options.DNSServers = []string{}
		}
		options, err := jsonMarshal(cur.Options)
		if err != nil {
			return fmt.Errorf("%w: encode options: %v", domain.ErrInvalid, err)
		}
		headers := cur.Headers
		if headers == nil {
			headers = map[string]string{}
		}
		headersRaw, err := jsonMarshal(headers)
		if err != nil {
			return fmt.Errorf("%w: encode headers: %v", domain.ErrInvalid, err)
		}
		// State fields can only be changed through the state update helper by
		// the app, but UpdateSource also accepts state mutations.
		st := cur.State
		if st.LastRunID == nil {
			st.LastRunID = row.src.State.LastRunID
		}
		if st.LastOKAt == nil {
			st.LastOKAt = row.src.State.LastOKAt
		}
		if st.NextAttemptAt == nil {
			st.NextAttemptAt = row.src.State.NextAttemptAt
		}
		rev := row.rev + 1
		if _, err := tx.w.ExecContext(ctx, `UPDATE sources SET name=?, url=?, kind=?, enabled=?, schedule_interval_s=?, priority=?,
			options=?, headers=?, etag=?, last_modified=?, last_run_id=?, last_sha256=?, last_ok_at=?, node_count=?, next_attempt_at=?,
			last_error=?, updated_at=?, revision=? WHERE id=?`,
			cur.Name, cur.URL, string(cur.Kind), boolInt(cur.Enabled), cur.Schedule.IntervalSeconds, cur.Priority,
			string(options), string(headersRaw), st.ETag, st.LastModified, st.LastRunID, st.LastSHA256, fmtTimePtr(st.LastOKAt),
			st.NodeCount, fmtTimePtr(st.NextAttemptAt), row.lastError, fmtTime(nowUTC()), rev, id); err != nil {
			return mapDBErr(err)
		}
		if oldPriority != cur.Priority {
			keys, err := tx.sourceNodeKeys(ctx, id)
			if err != nil {
				return err
			}
			for _, key := range keys {
				if err := tx.recomputeNode(ctx, key, nowUTC()); err != nil {
					return err
				}
			}
		}
		updated, err := tx.sourceRowByID(ctx, id)
		if err != nil {
			return err
		}
		out = updated.src
		return nil
	})
	return out, err
}

// DeleteSource removes a source, cascading state/runs/source_nodes, and
// recomputes nodes that it provided. Nodes referenced by entries, accounts or
// chains are kept but may fall back to another source's config.
func (s *Store) DeleteSource(ctx context.Context, id int64, expectRevision string) error {
	return s.inTxOrSelf(ctx, func(tx *Store) error {
		row, err := tx.sourceRowByID(ctx, id)
		if err != nil {
			return err
		}
		if err := checkRevision(row.src.Revision, expectRevision); err != nil {
			return err
		}
		keys, err := tx.sourceNodeKeys(ctx, id)
		if err != nil {
			return err
		}
		if _, err := tx.w.ExecContext(ctx, `DELETE FROM sources WHERE id = ?`, id); err != nil {
			return mapDBErr(err)
		}
		for _, key := range keys {
			if err := tx.recomputeNode(ctx, key, nowUTC()); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) sourceNodeKeys(ctx context.Context, sourceID int64) ([]string, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT node_key FROM source_nodes WHERE source_id = ? ORDER BY node_key`, sourceID)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, mapDBErr(err)
		}
		keys = append(keys, key)
	}
	return keys, mapDBErr(rows.Err())
}

// GetSourceHeaders returns the decrypted (stored) secret headers of a source.
// Callers must never log them.
func (s *Store) GetSourceHeaders(ctx context.Context, id int64) (map[string]string, error) {
	row, err := s.sourceRowByID(ctx, id)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(row.headers))
	for k, v := range row.headers {
		out[k] = v
	}
	return out, nil
}

// PutSourceHeaders replaces the stored headers of a source (internal helper;
// the API exposes only header_names).
func (s *Store) PutSourceHeaders(ctx context.Context, id int64, headers map[string]string) error {
	row, err := s.sourceRowByID(ctx, id)
	if err != nil {
		return err
	}
	if headers == nil {
		headers = map[string]string{}
	}
	raw, err := jsonMarshal(headers)
	if err != nil {
		return fmt.Errorf("%w: encode headers: %v", domain.ErrInvalid, err)
	}
	_, err = s.w.ExecContext(ctx, `UPDATE sources SET headers=?, revision=? WHERE id=?`, string(raw), row.rev+1, id)
	return mapDBErr(err)
}

// Source runs ---------------------------------------------------------------

const sourceRunCols = `id, source_id, state, trigger_kind, started_at, finished_at, fetched_bytes, sha256,
	node_count, prev_node_count, diff, skipped, error, not_modified, etag, last_modified, candidate_nodes`

func (s *Store) scanSourceRun(sc interface{ Scan(...any) error }, withCandidates bool) (domain.SourceRun, error) {
	var run domain.SourceRun
	var state, started, diffRaw, skippedRaw string
	var finished sql.NullString
	var notModified int
	var candidatesRaw string
	dest := []any{&run.ID, &run.SourceID, &state, &run.Trigger, &started, &finished, &run.FetchedBytes, &run.SHA256,
		&run.NodeCount, &run.PrevNodeCount, &diffRaw, &skippedRaw, &run.Error, &notModified, &run.ETag, &run.LastModified}
	if withCandidates {
		dest = append(dest, &candidatesRaw)
	}
	if err := sc.Scan(dest...); err != nil {
		return domain.SourceRun{}, err
	}
	run.State = domain.SourceRunState(state)
	run.StartedAt = parseTime(started)
	run.FinishedAt = parseTimePtr(finished)
	run.NotModified = notModified == 1
	if strings.TrimSpace(diffRaw) != "" && diffRaw != "{}" {
		if err := decodeUseNumber([]byte(diffRaw), &run.Diff); err != nil {
			run.Diff = domain.NodeDiff{}
		}
	}
	normalizeDiff(&run.Diff)
	run.Skipped = []domain.SkippedNode{}
	if strings.TrimSpace(skippedRaw) != "" {
		_ = json.Unmarshal([]byte(skippedRaw), &run.Skipped)
	}
	if run.Skipped == nil {
		run.Skipped = []domain.SkippedNode{}
	}
	if withCandidates && strings.TrimSpace(candidatesRaw) != "" {
		run.CandidateNodes = []domain.NodeRecord{}
		if err := decodeUseNumber([]byte(candidatesRaw), &run.CandidateNodes); err != nil {
			return domain.SourceRun{}, fmt.Errorf("store: decode run %d candidates: %w", run.ID, err)
		}
		normalizeRecords(run.CandidateNodes)
	}
	return run, nil
}

func normalizeDiff(d *domain.NodeDiff) {
	if d.Added == nil {
		d.Added = []domain.NodeRef{}
	}
	if d.Removed == nil {
		d.Removed = []domain.NodeRef{}
	}
	if d.Changed == nil {
		d.Changed = []domain.NodeChange{}
	}
	if d.Unchanged == nil {
		d.Unchanged = []domain.NodeRef{}
	}
}

func normalizeRecords(records []domain.NodeRecord) {
	for i := range records {
		if records[i].Tags == nil {
			records[i].Tags = []string{}
		}
		if records[i].SourceIDs == nil {
			records[i].SourceIDs = []int64{}
		}
		if records[i].Config == nil {
			records[i].Config = map[string]any{}
		}
	}
}

// CreateSourceRun persists a new run. CandidateNodes are persisted so a
// suspect run can be approved later; they are never returned by API reads.
func (s *Store) CreateSourceRun(ctx context.Context, run domain.SourceRun) (domain.SourceRun, error) {
	if run.SourceID <= 0 {
		return domain.SourceRun{}, fmt.Errorf("%w: source_id is required", domain.ErrInvalid)
	}
	if _, err := s.sourceRowByID(ctx, run.SourceID); err != nil {
		return domain.SourceRun{}, err
	}
	if run.State == "" {
		run.State = domain.SourceRunQueued
	}
	started := run.StartedAt
	if started.IsZero() {
		started = nowUTC()
	}
	if run.Skipped == nil {
		run.Skipped = []domain.SkippedNode{}
	}
	normalizeDiff(&run.Diff)
	diffRaw, _ := jsonMarshal(run.Diff)
	skippedRaw, _ := jsonMarshal(run.Skipped)
	candidates := run.CandidateNodes
	if candidates == nil {
		candidates = []domain.NodeRecord{}
	}
	normalizeRecords(candidates)
	candidatesRaw, err := jsonMarshal(candidates)
	if err != nil {
		return domain.SourceRun{}, fmt.Errorf("%w: encode candidates: %v", domain.ErrInvalid, err)
	}
	res, err := s.w.ExecContext(ctx, `INSERT INTO source_runs (source_id, state, trigger_kind, started_at, finished_at,
		fetched_bytes, sha256, node_count, prev_node_count, diff, skipped, error, not_modified, etag, last_modified,
		candidate_nodes, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.SourceID, string(run.State), run.Trigger, fmtTime(started), fmtTimePtr(run.FinishedAt),
		run.FetchedBytes, run.SHA256, run.NodeCount, run.PrevNodeCount, string(diffRaw), string(skippedRaw),
		run.Error, boolInt(run.NotModified), run.ETag, run.LastModified, string(candidatesRaw), fmtTime(nowUTC()))
	if err != nil {
		return domain.SourceRun{}, mapDBErr(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return domain.SourceRun{}, err
	}
	// Keep the newest DefaultRunRetention runs per source.
	if _, err := s.w.ExecContext(ctx, `DELETE FROM source_runs WHERE source_id = ? AND id NOT IN (
		SELECT id FROM source_runs WHERE source_id = ? ORDER BY id DESC LIMIT ?)`, run.SourceID, run.SourceID, DefaultRunRetention); err != nil {
		return domain.SourceRun{}, mapDBErr(err)
	}
	return s.getSourceRun(ctx, run.SourceID, id, false)
}

// UpdateSourceRun applies mutate to an existing run and persists it. Source
// and ID cannot be changed. CandidateNodes are preserved unless the mutate
// function replaces them.
func (s *Store) UpdateSourceRun(ctx context.Context, sourceID, runID int64, mutate func(*domain.SourceRun) error) (domain.SourceRun, error) {
	run, err := s.getSourceRun(ctx, sourceID, runID, true)
	if err != nil {
		return domain.SourceRun{}, err
	}
	if err := mutate(&run); err != nil {
		return domain.SourceRun{}, err
	}
	run.ID = runID
	run.SourceID = sourceID
	normalizeDiff(&run.Diff)
	if run.Skipped == nil {
		run.Skipped = []domain.SkippedNode{}
	}
	diffRaw, _ := jsonMarshal(run.Diff)
	skippedRaw, _ := jsonMarshal(run.Skipped)
	candidates := run.CandidateNodes
	if candidates == nil {
		candidates = []domain.NodeRecord{}
	}
	normalizeRecords(candidates)
	candidatesRaw, err := jsonMarshal(candidates)
	if err != nil {
		return domain.SourceRun{}, fmt.Errorf("%w: encode candidates: %v", domain.ErrInvalid, err)
	}
	if _, err := s.w.ExecContext(ctx, `UPDATE source_runs SET state=?, trigger_kind=?, started_at=?, finished_at=?,
		fetched_bytes=?, sha256=?, node_count=?, prev_node_count=?, diff=?, skipped=?, error=?, not_modified=?,
		etag=?, last_modified=?, candidate_nodes=?, updated_at=? WHERE id=? AND source_id=?`,
		string(run.State), run.Trigger, fmtTime(run.StartedAt), fmtTimePtr(run.FinishedAt), run.FetchedBytes,
		run.SHA256, run.NodeCount, run.PrevNodeCount, string(diffRaw), string(skippedRaw), run.Error,
		boolInt(run.NotModified), run.ETag, run.LastModified, string(candidatesRaw), fmtTime(nowUTC()),
		runID, sourceID); err != nil {
		return domain.SourceRun{}, mapDBErr(err)
	}
	return s.getSourceRun(ctx, sourceID, runID, false)
}

// GetSourceRun returns one run without its staged candidates.
func (s *Store) GetSourceRun(ctx context.Context, sourceID, runID int64) (domain.SourceRun, error) {
	return s.getSourceRun(ctx, sourceID, runID, false)
}

func (s *Store) getSourceRun(ctx context.Context, sourceID, runID int64, withCandidates bool) (domain.SourceRun, error) {
	cols := sourceRunCols
	if !withCandidates {
		cols = strings.TrimSuffix(cols, ", candidate_nodes")
	}
	run, err := s.scanSourceRun(s.r.QueryRowContext(ctx, `SELECT `+cols+` FROM source_runs WHERE id = ? AND source_id = ?`, runID, sourceID), withCandidates)
	if err != nil {
		return domain.SourceRun{}, mapDBErr(err)
	}
	return run, nil
}

// ListSourceRuns returns runs of a source, newest first.
func (s *Store) ListSourceRuns(ctx context.Context, sourceID int64, limit int) ([]domain.SourceRun, error) {
	if _, err := s.sourceRowByID(ctx, sourceID); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	cols := strings.TrimSuffix(sourceRunCols, ", candidate_nodes")
	rows, err := s.r.QueryContext(ctx, `SELECT `+cols+` FROM source_runs WHERE source_id = ? ORDER BY id DESC LIMIT ?`, sourceID, limit)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.SourceRun, 0)
	for rows.Next() {
		run, err := s.scanSourceRun(rows, false)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, run)
	}
	return out, mapDBErr(rows.Err())
}

// SourceNodeRecords returns the currently present node records provided by a
// source.
func (s *Store) SourceNodeRecords(ctx context.Context, sourceID int64) ([]domain.NodeRecord, error) {
	if _, err := s.sourceRowByID(ctx, sourceID); err != nil {
		return nil, err
	}
	rows, err := s.r.QueryContext(ctx, `SELECT record FROM source_nodes WHERE source_id = ? AND present = 1 ORDER BY position, node_key`, sourceID)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.NodeRecord, 0)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, mapDBErr(err)
		}
		var rec domain.NodeRecord
		if err := decodeUseNumber([]byte(raw), &rec); err != nil {
			return nil, fmt.Errorf("store: decode source node record: %w", err)
		}
		rec.SourceID = sourceID
		normalizeRecords([]domain.NodeRecord{rec})
		if rec.Tags == nil {
			rec.Tags = []string{}
		}
		out = append(out, rec)
	}
	return out, mapDBErr(rows.Err())
}

// DefaultRunRetention is the number of runs kept per source.
const DefaultRunRetention = 50

// ApplySourceRun applies the candidate nodes staged with the run to the
// catalog. It updates source-node references, recomputes merged node configs
// by source priority (smaller priority wins, then smaller source id), and
// deletes nodes no longer provided by any source unless they are referenced
// by an entry, account or chain hop (those are kept and reported as Protected).
func (s *Store) ApplySourceRun(ctx context.Context, sourceID, runID int64) (app.SourceApplyResult, error) {
	var result app.SourceApplyResult
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		if _, err := tx.sourceRowByID(ctx, sourceID); err != nil {
			return err
		}
		run, err := tx.getSourceRun(ctx, sourceID, runID, true)
		if err != nil {
			return err
		}
		if len(run.CandidateNodes) == 0 {
			return fmt.Errorf("%w: run %d has no staged candidate nodes", domain.ErrInvalid, runID)
		}
		prev, err := tx.sourceNodeRecordsTx(ctx, sourceID)
		if err != nil {
			return err
		}
		prevRefs := make([]domain.NodeRef, 0, len(prev))
		for _, r := range prev {
			prevRefs = append(prevRefs, recordRef(r))
		}
		nextRefs := make([]domain.NodeRef, 0, len(run.CandidateNodes))
		seenKeys := make(map[domain.NodeKey]bool, len(run.CandidateNodes))
		for _, r := range run.CandidateNodes {
			if r.Key == "" {
				return fmt.Errorf("%w: staged node has empty key", domain.ErrInvalid)
			}
			if seenKeys[r.Key] {
				return fmt.Errorf("%w: duplicate staged node key %s", domain.ErrInvalid, r.Key)
			}
			seenKeys[r.Key] = true
			nextRefs = append(nextRefs, recordRef(r))
		}
		diff := domain.DiffNodes(prevRefs, nextRefs)
		result.Diff = diff

		now := nowUTC()
		ts := fmtTime(now)
		// Mark all previous presence rows absent first.
		if _, err := tx.w.ExecContext(ctx, `UPDATE source_nodes SET present = 0, last_run_id = ? WHERE source_id = ?`, runID, sourceID); err != nil {
			return mapDBErr(err)
		}
		// Upsert incoming nodes.
		for i, rec := range run.CandidateNodes {
			normalizeRecords([]domain.NodeRecord{rec})
			hash := recordHash(rec)
			raw, err := jsonMarshal(rec)
			if err != nil {
				return fmt.Errorf("%w: encode node record: %v", domain.ErrInvalid, err)
			}
			cfgRaw, err := jsonMarshal(rec.Config)
			if err != nil {
				return fmt.Errorf("%w: encode node config: %v", domain.ErrInvalid, err)
			}
			if _, err := tx.w.ExecContext(ctx, `INSERT INTO nodes (node_key, name, protocol, server, port, transport, security, config,
				country, country_source, disabled, tags, note, first_seen_at, last_seen_at, updated_at, revision)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', 0, '[]', '', ?, ?, ?, 1)
				ON CONFLICT(node_key) DO UPDATE SET last_seen_at = excluded.last_seen_at, updated_at = excluded.updated_at`,
				string(rec.Key), rec.Name, rec.Protocol, rec.Server, rec.Port,
				mustJSON(rec.Transport), mustJSON(rec.Security), string(cfgRaw), rec.Country, ts, ts, ts); err != nil {
				return mapDBErr(err)
			}
			// Source membership row: record stores the contribution for later
			// merges. New membership keeps first_seen_at.
			if _, err := tx.w.ExecContext(ctx, `INSERT INTO source_nodes (source_id, node_key, present, position, record, config_hash, first_seen_at, last_seen_at, last_run_id)
				VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(source_id, node_key) DO UPDATE SET present = 1, position = excluded.position,
					record = excluded.record, config_hash = excluded.config_hash,
					last_seen_at = excluded.last_seen_at, last_run_id = excluded.last_run_id`,
				sourceID, string(rec.Key), i, string(raw), hash, ts, ts, runID); err != nil {
				return mapDBErr(err)
			}
		}
		// Recompute affected nodes.
		affected := map[domain.NodeKey]bool{}
		for _, r := range diff.Added {
			affected[r.Key] = true
		}
		for _, r := range diff.Removed {
			affected[r.Key] = true
		}
		for _, ch := range diff.Changed {
			affected[ch.After.Key] = true
		}
		for _, r := range prevRefs {
			affected[r.Key] = true
		}
		for _, r := range nextRefs {
			affected[r.Key] = true
		}
		// Also revisit every node this source ever provided (including rows
		// that are already present=0) so protected nodes become deletable once
		// their references disappear.
		allKeys, err := tx.sourceNodeKeys(ctx, sourceID)
		if err != nil {
			return err
		}
		for _, k := range allKeys {
			affected[domain.NodeKey(k)] = true
		}
		keys := make([]domain.NodeKey, 0, len(affected))
		for k := range affected {
			keys = append(keys, k)
		}
		sortNodeKeys(keys)
		protected := []domain.NodeKey{}
		for _, key := range keys {
			refs, err := tx.nodeReferences(ctx, key)
			if err != nil {
				return err
			}
			kept, err := tx.recomputeNodeWithRefs(ctx, key, now, refs)
			if err != nil {
				return err
			}
			if kept {
				protected = append(protected, key)
			}
		}
		result.Protected = protected
		result.NodeCount = len(run.CandidateNodes)
		// Persist diff into the run.
		diffRaw, _ := jsonMarshal(diff)
		if _, err := tx.w.ExecContext(ctx, `UPDATE source_runs SET diff = ?, updated_at = ? WHERE id = ? AND source_id = ?`,
			string(diffRaw), ts, runID, sourceID); err != nil {
			return mapDBErr(err)
		}
		return nil
	})
	return result, err
}

func (s *Store) sourceNodeRecordsTx(ctx context.Context, sourceID int64) ([]domain.NodeRecord, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT record FROM source_nodes WHERE source_id = ? AND present = 1 ORDER BY position, node_key`, sourceID)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]domain.NodeRecord, 0)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, mapDBErr(err)
		}
		var rec domain.NodeRecord
		if err := decodeUseNumber([]byte(raw), &rec); err != nil {
			return nil, fmt.Errorf("store: decode source node record: %w", err)
		}
		rec.SourceID = sourceID
		out = append(out, rec)
	}
	return out, mapDBErr(rows.Err())
}

func recordRef(r domain.NodeRecord) domain.NodeRef {
	return domain.NodeRef{Key: r.Key, Name: r.Name, Protocol: r.Protocol, Server: r.Server, Port: r.Port}
}

// recordHash is the change-detection hash for one source's node record. It
// covers the normalized outbound config plus display metadata (name/protocol/
// server/port/transport/security/country), NOT node_key (identity is separate)
// and NOT source ordering.
func recordHash(r domain.NodeRecord) string {
	doc := struct {
		Name      string           `json:"name"`
		Protocol  string           `json:"protocol"`
		Server    string           `json:"server"`
		Port      int              `json:"port"`
		Transport domain.Transport `json:"transport"`
		Security  domain.Security  `json:"security"`
		Country   string           `json:"country"`
		Config    map[string]any   `json:"config"`
	}{
		Name: r.Name, Protocol: r.Protocol, Server: r.Server, Port: r.Port,
		Transport: r.Transport, Security: r.Security, Country: r.Country, Config: r.Config,
	}
	raw, err := jsonMarshal(doc)
	if err != nil {
		raw = []byte(fmt.Sprintf("%v", doc))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func sortNodeKeys(keys []domain.NodeKey) {
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
}

type nodeRefs struct {
	entries  []int64
	accounts []int64
	chains   []int64
}

func (r nodeRefs) any() bool {
	return len(r.entries) > 0 || len(r.accounts) > 0 || len(r.chains) > 0
}

func (s *Store) nodeReferences(ctx context.Context, key domain.NodeKey) (nodeRefs, error) {
	var refs nodeRefs
	// Entries reference nodes only through filters (not hard per-node refs),
	// so only accounts (specify targets) and chain hops are hard references.
	rows, err := s.r.QueryContext(ctx, `SELECT id FROM accounts WHERE target_kind = 'node' AND target_node_key = ?`, string(key))
	if err != nil {
		return refs, mapDBErr(err)
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return refs, mapDBErr(err)
		}
		refs.accounts = append(refs.accounts, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return refs, mapDBErr(err)
	}
	_ = rows.Close()
	// Managed node-access chains are maintained on demand for ordinary landing
	// nodes; they never pin a node in the catalog. Only explicit chains protect
	// their hops/landing from source-refresh deletion, so a node that a source
	// stops providing can disappear and the managed chain is then cleaned up
	// (missing landing) or its candidates are pruned on the next refresh.
	rows, err = s.r.QueryContext(ctx, `SELECT id, hops, landing_node_key FROM chains WHERE managed = 0`)
	if err != nil {
		return refs, mapDBErr(err)
	}
	for rows.Next() {
		var id int64
		var hopsRaw, landingRaw string
		if err := rows.Scan(&id, &hopsRaw, &landingRaw); err != nil {
			_ = rows.Close()
			return refs, mapDBErr(err)
		}
		var hops []domain.NodeKey
		hit := domain.NodeKey(landingRaw) == key
		if !hit && strings.TrimSpace(hopsRaw) != "" {
			if err := json.Unmarshal([]byte(hopsRaw), &hops); err == nil {
				for _, h := range hops {
					if h == key {
						hit = true
						break
					}
				}
			}
		}
		if hit {
			refs.chains = append(refs.chains, id)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return refs, mapDBErr(err)
	}
	_ = rows.Close()
	return refs, nil
}

// recomputeNode recomputes a node's merged config from all present source
// contributions, deleting it when unreferenced and no longer provided.
func (s *Store) recomputeNode(ctx context.Context, key string, at time.Time) error {
	refs, err := s.nodeReferences(ctx, domain.NodeKey(key))
	if err != nil {
		return err
	}
	_, err = s.recomputeNodeWithRefs(ctx, domain.NodeKey(key), at, refs)
	return err
}

// recomputeNodeWithRefs returns true when the node lost all sources but was
// kept because it is referenced (Protected).
func (s *Store) recomputeNodeWithRefs(ctx context.Context, key domain.NodeKey, at time.Time, refs nodeRefs) (bool, error) {
	var recRaw, hash string
	var srcID int64
	err := s.r.QueryRowContext(ctx, `SELECT sn.source_id, sn.record, sn.config_hash
		FROM source_nodes sn JOIN sources s ON s.id = sn.source_id
		WHERE sn.node_key = ? AND sn.present = 1
		ORDER BY s.priority ASC, s.id ASC LIMIT 1`, string(key)).Scan(&srcID, &recRaw, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		if refs.any() {
			// Keep the node (and its last config) because something still
			// references it; mark it absent from all sources.
			if _, err := s.w.ExecContext(ctx, `UPDATE nodes SET updated_at = ? WHERE node_key = ?`, fmtTime(at), string(key)); err != nil {
				return false, mapDBErr(err)
			}
			return true, nil
		}
		if _, err := s.w.ExecContext(ctx, `DELETE FROM nodes WHERE node_key = ?`, string(key)); err != nil {
			return false, mapDBErr(err)
		}
		if _, err := s.w.ExecContext(ctx, `DELETE FROM source_nodes WHERE node_key = ?`, string(key)); err != nil {
			return false, mapDBErr(err)
		}
		if _, err := s.w.ExecContext(ctx, `DELETE FROM target_health WHERE target_kind = 'node' AND target_id = ?`, string(key)); err != nil {
			return false, mapDBErr(err)
		}
		// Clear specify accounts pointing at the vanished node.
		if _, err := s.w.ExecContext(ctx, `UPDATE accounts SET target_kind = '', target_node_key = '', updated_at = ?, revision = revision + 1
			WHERE target_kind = 'node' AND target_node_key = ?`, fmtTime(at), string(key)); err != nil {
			return false, mapDBErr(err)
		}
		return false, nil
	}
	if err != nil {
		return false, mapDBErr(err)
	}
	var rec domain.NodeRecord
	if err := decodeUseNumber([]byte(recRaw), &rec); err != nil {
		return false, fmt.Errorf("store: decode node record: %w", err)
	}
	rec.SourceID = srcID
	cfgRaw, err := jsonMarshal(rec.Config)
	if err != nil {
		return false, fmt.Errorf("%w: encode node config: %v", domain.ErrInvalid, err)
	}
	// Read current row to detect changes and preserve user-managed fields.
	var curName, curProto, curServer, curTransport, curSecurity, curConfig, curCountry, curCountrySrc string
	var curPort int
	var curRev int64
	err = s.r.QueryRowContext(ctx, `SELECT name, protocol, server, port, transport, security, config, country, country_source, revision
		FROM nodes WHERE node_key = ?`, string(key)).Scan(&curName, &curProto, &curServer, &curPort,
		&curTransport, &curSecurity, &curConfig, &curCountry, &curCountrySrc, &curRev)
	if errors.Is(err, sql.ErrNoRows) {
		ts := fmtTime(at)
		_, err := s.w.ExecContext(ctx, `INSERT INTO nodes (node_key, name, protocol, server, port, transport, security, config,
			country, country_source, disabled, tags, note, first_seen_at, last_seen_at, updated_at, revision)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', 0, '[]', '', ?, ?, ?, 1)`,
			string(key), rec.Name, rec.Protocol, rec.Server, rec.Port, mustJSON(rec.Transport), mustJSON(rec.Security),
			string(cfgRaw), rec.Country, ts, ts, ts)
		return false, mapDBErr(err)
	}
	if err != nil {
		return false, mapDBErr(err)
	}
	country := curCountry
	countrySource := curCountrySrc
	if countrySource != "manual" {
		if rec.Country != "" && rec.Country != curCountry {
			country = rec.Country
			countrySource = "source"
		}
	}
	changed := curName != rec.Name || curProto != rec.Protocol || curServer != rec.Server || curPort != rec.Port ||
		curTransport != mustJSON(rec.Transport) || curSecurity != mustJSON(rec.Security) || curConfig != string(cfgRaw) ||
		country != curCountry || countrySource != curCountrySrc
	if !changed {
		return false, nil
	}
	_, err = s.w.ExecContext(ctx, `UPDATE nodes SET name=?, protocol=?, server=?, port=?, transport=?, security=?, config=?,
		country=?, country_source=?, updated_at=?, revision=? WHERE node_key=?`,
		rec.Name, rec.Protocol, rec.Server, rec.Port, mustJSON(rec.Transport), mustJSON(rec.Security), string(cfgRaw),
		country, countrySource, fmtTime(at), curRev+1, string(key))
	return false, mapDBErr(err)
}

// Compile-time interface checks.
var _ app.Store = (*Store)(nil)
