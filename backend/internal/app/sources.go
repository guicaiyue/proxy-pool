package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// SourceInput creates a source.
type SourceInput struct {
	Name     string
	URL      string
	Content  string
	Kind     domain.SourceKind
	Enabled  bool
	Schedule domain.SourceSchedule
	Priority int
	Options  domain.SourceOptions
	Headers  map[string]string
}

// SourcePatch partially updates a source.
type SourcePatch struct {
	Name     *string
	URL      *string
	Content  *string
	Kind     *domain.SourceKind
	Enabled  *bool
	Schedule *domain.SourceSchedule
	Priority *int
	Options  *domain.SourceOptions
	Headers  *map[string]string
}

const (
	defaultSourceIntervalS = 3600
	failedSourceRetry      = time.Minute
)

// SourceService manages sources and source refresh runs.
type SourceService struct {
	clock     Clock
	store     Store
	bus       EventBus
	fetcher   SourceFetcher
	converter Converter
	blobs     BlobStore
	flight    SourceFlight
	scheduler Scheduler
	catalog   *CatalogService

	flightMu sync.Mutex
	flights  map[int64]*sourceFlight
}

type sourceFlight struct {
	done chan struct{}
	run  domain.SourceRun
	err  error
}

// List returns all sources.
func (s *SourceService) List(ctx context.Context) ([]domain.Source, error) {
	items, err := s.store.ListSources(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return items, nil
}

// Get returns one source.
func (s *SourceService) Get(ctx context.Context, id int64) (domain.Source, error) {
	src, err := s.store.GetSource(ctx, id)
	if err != nil {
		return domain.Source{}, mapStoreErr(err)
	}
	return src, nil
}

// Create validates and stores a source.
func (s *SourceService) Create(ctx context.Context, in SourceInput) (domain.Source, error) {
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return domain.Source{}, mapStoreErr(err)
	}
	src := domain.Source{
		Name:     strings.TrimSpace(in.Name),
		URL:      strings.TrimSpace(in.URL),
		Content:  in.Content,
		Kind:     in.Kind,
		Enabled:  in.Enabled,
		Schedule: in.Schedule,
		Priority: in.Priority,
		Options:  in.Options,
		Headers:  in.Headers,
	}
	applySourceDefaults(&src, settings)
	if len(src.Headers) > 0 && len(src.Options.HeaderNames) == 0 {
		src.Options.HeaderNames = sortedHeaderNames(src.Headers)
	}
	if err := src.Validate(); err != nil {
		return domain.Source{}, WrapInvalid("source", err)
	}
	if src.Kind == domain.SourceKindManual {
		if err := s.validateManualContent(ctx, src, settings.Pepper); err != nil {
			return domain.Source{}, err
		}
	}
	created, err := s.store.CreateSource(ctx, src)
	if err != nil {
		return domain.Source{}, mapStoreErr(err)
	}
	if s.scheduler != nil {
		if err := s.scheduler.EnsureSource(created); err != nil {
			return created, &Error{Code: CodeInternal, Detail: err.Error(), Cause: err}
		}
	}
	if created.Kind == domain.SourceKindManual && created.Enabled {
		if _, rerr := s.Refresh(ctx, created.ID, "create"); rerr != nil {
			_ = s.store.DeleteSource(ctx, created.ID, "")
			if s.scheduler != nil {
				_ = s.scheduler.RemoveSource(created.ID)
			}
			return domain.Source{}, rerr
		}
		return s.Get(ctx, created.ID)
	}
	return created, nil
}

// validateManualContent checks that inline node definitions parse into at least
// one usable outbound before a manual source is persisted.
func (s *SourceService) validateManualContent(ctx context.Context, src domain.Source, pepper []byte) error {
	if s.converter == nil {
		return InternalError("source converter is not configured", nil)
	}
	res, err := s.converter.Convert(ctx, ConvertRequest{Source: src, Payload: []byte(src.Content), Pepper: pepper})
	if err != nil || len(res.Nodes) == 0 {
		if err != nil {
			return ValidationErrorf("source.content", "节点内容解析失败：%v", err)
		}
		return ValidationErrorf("source.content", "节点内容没有可转换的节点")
	}
	return nil
}

// Update applies a partial update with If-Match semantics.
func (s *SourceService) Update(ctx context.Context, id int64, expectRevision string, patch SourcePatch) (domain.Source, error) {
	cur, err := s.store.GetSource(ctx, id)
	if err != nil {
		return domain.Source{}, mapStoreErr(err)
	}
	if expectRevision == "" {
		return domain.Source{}, PreconditionError("If-Match revision is required", cur.Revision)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return domain.Source{}, mapStoreErr(err)
	}
	updated, err := s.store.UpdateSource(ctx, id, expectRevision, func(src *domain.Source) error {
		if patch.Name != nil {
			src.Name = strings.TrimSpace(*patch.Name)
		}
		if patch.URL != nil {
			src.URL = strings.TrimSpace(*patch.URL)
		}
		if patch.Content != nil {
			src.Content = *patch.Content
		}
		if patch.Kind != nil {
			src.Kind = *patch.Kind
		}
		if patch.Enabled != nil {
			src.Enabled = *patch.Enabled
		}
		if patch.Schedule != nil {
			src.Schedule = *patch.Schedule
		}
		if patch.Priority != nil {
			src.Priority = *patch.Priority
		}
		if patch.Options != nil {
			merged := src.Options
			o := *patch.Options
			if o.UserAgent != "" {
				merged.UserAgent = o.UserAgent
			}
			if o.TimeoutMS != 0 {
				merged.TimeoutMS = o.TimeoutMS
			}
			if o.MaxBytes != 0 {
				merged.MaxBytes = o.MaxBytes
			}
			if o.SuspectMinRatio != 0 {
				merged.SuspectMinRatio = o.SuspectMinRatio
			}
			if o.HeaderNames != nil {
				merged.HeaderNames = o.HeaderNames
			}
			if o.DNSServers != nil {
				merged.DNSServers = o.DNSServers
			}
			src.Options = merged
		}
		if patch.Headers != nil {
			src.Headers = *patch.Headers
			src.Options.HeaderNames = sortedHeaderNames(src.Headers)
		}
		if src.Kind == domain.SourceKindManual {
			src.Schedule.IntervalSeconds = 0
			src.State.ETag = ""
			src.State.LastModified = ""
		}
		if err := src.Validate(); err != nil {
			return WrapInvalid("source", err)
		}
		if src.Kind == domain.SourceKindManual {
			if err := s.validateManualContent(ctx, *src, settings.Pepper); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return domain.Source{}, mapStoreErr(err)
	}
	if s.scheduler != nil {
		if updated.Enabled {
			_ = s.scheduler.EnsureSource(updated)
		} else {
			_ = s.scheduler.RemoveSource(updated.ID)
		}
	}
	if updated.Kind == domain.SourceKindManual {
		if updated.Enabled {
			if _, rerr := s.Refresh(ctx, updated.ID, "update"); rerr != nil {
				return updated, rerr
			}
		}
		return s.Get(ctx, updated.ID)
	}
	if s.catalog != nil {
		if err := s.catalog.Refresh(ctx); err != nil {
			return updated, err
		}
		s.catalog.wakeNodeAccess()
	}
	return updated, nil
}

func sortedHeaderNames(headers map[string]string) []string {
	names := make([]string, 0, len(headers))
	for k := range headers {
		if strings.TrimSpace(k) == "" {
			continue
		}
		names = append(names, k)
	}
	sort.Strings(names)
	if names == nil {
		names = []string{}
	}
	return names
}

// Delete removes a source and its schedule.
func (s *SourceService) Delete(ctx context.Context, id int64, expectRevision string) error {
	cur, err := s.store.GetSource(ctx, id)
	if err != nil {
		return mapStoreErr(err)
	}
	if expectRevision == "" {
		// If-Match is optional on DELETE; validate only when present.
		expectRevision = cur.Revision
	}
	if err := s.store.DeleteSource(ctx, id, expectRevision); err != nil {
		return mapStoreErr(err)
	}
	if s.scheduler != nil {
		_ = s.scheduler.RemoveSource(id)
	}
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
		s.catalog.wakeNodeAccess()
	}
	return nil
}

// Runs lists recent runs of a source.
func (s *SourceService) Runs(ctx context.Context, sourceID int64, limit int) ([]domain.SourceRun, error) {
	if _, err := s.store.GetSource(ctx, sourceID); err != nil {
		return nil, mapStoreErr(err)
	}
	runs, err := s.store.ListSourceRuns(ctx, sourceID, normalizeLimit(limit, 50, 200))
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return runs, nil
}

// Run returns one run.
func (s *SourceService) Run(ctx context.Context, sourceID, runID int64) (domain.SourceRun, error) {
	run, err := s.store.GetSourceRun(ctx, sourceID, runID)
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	return run, nil
}

// Refresh fetches, converts, diffs and (unless suspect) applies one source.
// A suspect result is saved as a run awaiting Approve; it returns the run with
// a nil error. Concurrent refreshes of the same source are collapsed into one
// execution (SourceFlight when injected, otherwise an in-package equivalent).
func (s *SourceService) Refresh(ctx context.Context, sourceID int64, trigger string) (domain.SourceRun, error) {
	if trigger == "" {
		trigger = "manual"
	}
	fn := func() (domain.SourceRun, error) {
		return s.refreshOnce(ctx, sourceID, trigger)
	}
	if s.flight != nil {
		run, _, err := s.flight.Do(strconv.FormatInt(sourceID, 10), fn)
		return run, err
	}
	return s.singleFlight(sourceID, fn)
}

func (s *SourceService) singleFlight(sourceID int64, fn func() (domain.SourceRun, error)) (domain.SourceRun, error) {
	s.flightMu.Lock()
	if s.flights == nil {
		s.flights = make(map[int64]*sourceFlight)
	}
	if f, ok := s.flights[sourceID]; ok {
		s.flightMu.Unlock()
		<-f.done
		return f.run, f.err
	}
	f := &sourceFlight{done: make(chan struct{})}
	s.flights[sourceID] = f
	s.flightMu.Unlock()

	var run domain.SourceRun
	var err error
	defer func() {
		f.run, f.err = run, err
		close(f.done)
		s.flightMu.Lock()
		if s.flights[sourceID] == f {
			delete(s.flights, sourceID)
		}
		s.flightMu.Unlock()
	}()
	run, err = fn()
	return run, err
}

func (s *SourceService) refreshOnce(ctx context.Context, sourceID int64, trigger string) (domain.SourceRun, error) {
	source, err := s.store.GetSource(ctx, sourceID)
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	if s.fetcher == nil && source.Kind != domain.SourceKindManual {
		return domain.SourceRun{}, InternalError("source fetcher is not configured", nil)
	}
	started := s.clock.Now()
	var res FetchResult
	if source.Kind == domain.SourceKindManual {
		body := []byte(source.Content)
		sum := sha256.Sum256(body)
		res = FetchResult{Body: body, Bytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:])}
	} else {
		headers, herr := s.store.GetSourceHeaders(ctx, sourceID)
		if herr != nil {
			return domain.SourceRun{}, mapStoreErr(herr)
		}
		var ferr error
		res, ferr = s.fetcher.Fetch(ctx, FetchRequest{
			Source:       source,
			Headers:      headers,
			ETag:         source.State.ETag,
			LastModified: source.State.LastModified,
		})
		if ferr != nil {
			return s.failRun(ctx, source, trigger, started, CodeOperationFailed, "fetch failed: "+ferr.Error())
		}
	}
	if res.NotModified {
		finished := s.clock.Now()
		run, err := s.store.CreateSourceRun(ctx, domain.SourceRun{
			SourceID:      source.ID,
			State:         domain.SourceRunNotModified,
			Trigger:       trigger,
			StartedAt:     started,
			FinishedAt:    &finished,
			NotModified:   true,
			PrevNodeCount: source.State.NodeCount,
			NodeCount:     source.State.NodeCount,
			SHA256:        source.State.LastSHA256,
		})
		if err != nil {
			return domain.SourceRun{}, mapStoreErr(err)
		}
		_ = s.updateSourceState(ctx, source.ID, func(st *domain.SourceState) {
			st.LastRunID = &run.ID
			okAt := finished
			st.LastOKAt = &okAt
			if res.ETag != "" {
				st.ETag = res.ETag
			}
			if res.LastModified != "" {
				st.LastModified = res.LastModified
			}
			st.NextAttemptAt = nextSourceAttempt(source, finished)
		})
		publish(ctx, s.bus, s.clock, domain.EventSourceRunFinished, map[string]any{
			"source_id": source.ID, "run_id": run.ID, "state": run.State, "not_modified": true,
		})
		return run, nil
	}
	// Persist the raw payload content-addressed before any run/DB write or
	// conversion, so the database always references an existing blob.
	if s.blobs != nil {
		ref, berr := s.blobs.Put(res.Body)
		if berr != nil {
			return s.failRunMeta(ctx, source, trigger, started, CodeOperationFailed, "persist source blob: "+berr.Error(), "", 0)
		}
		if ref.SHA256 != "" {
			res.SHA256 = ref.SHA256
		}
		if ref.Size > 0 {
			res.Bytes = ref.Size
		}
	}
	if s.converter == nil {
		return s.failRunMeta(ctx, source, trigger, started, CodeInternal, "converter is not configured", res.SHA256, res.Bytes)
	}
	conv, cerr := s.converter.Convert(ctx, ConvertRequest{Source: source, Payload: res.Body, Pepper: settings.Pepper})
	if cerr != nil {
		return s.failRunMeta(ctx, source, trigger, started, CodeConversionEmpty, "conversion failed: "+cerr.Error(), res.SHA256, res.Bytes)
	}
	if len(conv.Nodes) == 0 {
		return s.failRunMeta(ctx, source, trigger, started, CodeConversionEmpty, "conversion produced no usable nodes", res.SHA256, res.Bytes)
	}
	prevRecords, err := s.store.SourceNodeRecords(ctx, source.ID)
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	diff := domain.DiffNodes(recordRefs(prevRecords), recordRefs(conv.Nodes))
	// Manual sources are edited explicitly by hand: an intentional node removal
	// is applied directly instead of stopping in the suspect approval flow.
	suspect := source.Kind != domain.SourceKindManual &&
		domain.IsSuspectDrop(len(prevRecords), len(conv.Nodes), source.Options.SuspectMinRatio)

	finished := s.clock.Now()
	state := domain.SourceRunApplied
	if suspect {
		state = domain.SourceRunSuspect
	}
	run, err := s.store.CreateSourceRun(ctx, domain.SourceRun{
		SourceID:       source.ID,
		State:          state,
		Trigger:        trigger,
		StartedAt:      started,
		FinishedAt:     &finished,
		FetchedBytes:   res.Bytes,
		SHA256:         res.SHA256,
		NodeCount:      len(conv.Nodes),
		PrevNodeCount:  len(prevRecords),
		Diff:           diff,
		Skipped:        conv.Skipped,
		ETag:           res.ETag,
		LastModified:   res.LastModified,
		CandidateNodes: conv.Nodes,
	})
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	if suspect {
		_ = s.updateSourceState(ctx, source.ID, func(st *domain.SourceState) {
			st.LastRunID = &run.ID
			st.NextAttemptAt = nextSourceAttempt(source, finished)
		})
		publish(ctx, s.bus, s.clock, domain.EventSourceSuspect, map[string]any{
			"source_id": source.ID, "run_id": run.ID, "prev_count": len(prevRecords), "node_count": len(conv.Nodes),
		})
		publish(ctx, s.bus, s.clock, domain.EventSourceRunFinished, map[string]any{
			"source_id": source.ID, "run_id": run.ID, "state": run.State,
		})
		return run, nil
	}
	applyRes, err := s.store.ApplySourceRun(ctx, source.ID, run.ID)
	if err != nil {
		_, _ = s.store.UpdateSourceRun(ctx, source.ID, run.ID, func(r *domain.SourceRun) error {
			failedAt := s.clock.Now()
			r.State = domain.SourceRunFailed
			r.Error = "apply failed: " + err.Error()
			r.FinishedAt = &failedAt
			return nil
		})
		_ = s.updateSourceState(ctx, source.ID, func(st *domain.SourceState) {
			st.LastRunID = &run.ID
			st.NextAttemptAt = nextFailureAttempt(source, finished)
		})
		return run, mapStoreErr(err)
	}
	nodeCount := applyRes.NodeCount
	_ = s.updateSourceState(ctx, source.ID, func(st *domain.SourceState) {
		if res.ETag != "" {
			st.ETag = res.ETag
		}
		if res.LastModified != "" {
			st.LastModified = res.LastModified
		}
		if res.SHA256 != "" {
			st.LastSHA256 = res.SHA256
		}
		okAt := finished
		st.LastOKAt = &okAt
		st.NodeCount = nodeCount
		st.LastRunID = &run.ID
		st.NextAttemptAt = nextSourceAttempt(source, finished)
	})
	publish(ctx, s.bus, s.clock, domain.EventNodeCatalogChanged, map[string]any{
		"source_id": source.ID, "run_id": run.ID, "node_count": nodeCount,
	})
	publish(ctx, s.bus, s.clock, domain.EventSourceRunFinished, map[string]any{
		"source_id": source.ID, "run_id": run.ID, "state": run.State,
	})
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
	}
	if s.catalog != nil {
		s.catalog.wakeNodeAccess()
	}
	return run, nil
}

// Approve applies a suspect run.
func (s *SourceService) Approve(ctx context.Context, sourceID, runID int64) (domain.SourceRun, error) {
	run, err := s.store.GetSourceRun(ctx, sourceID, runID)
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	if run.State != domain.SourceRunSuspect {
		return domain.SourceRun{}, ConflictError("source run is not awaiting approval")
	}
	applyRes, err := s.store.ApplySourceRun(ctx, sourceID, runID)
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	finished := s.clock.Now()
	updated, err := s.store.UpdateSourceRun(ctx, sourceID, runID, func(r *domain.SourceRun) error {
		r.State = domain.SourceRunApproved
		r.Error = ""
		r.FinishedAt = &finished
		return nil
	})
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	source, err := s.store.GetSource(ctx, sourceID)
	if err != nil {
		return updated, mapStoreErr(err)
	}
	_ = s.updateSourceState(ctx, sourceID, func(st *domain.SourceState) {
		if run.ETag != "" {
			st.ETag = run.ETag
		}
		if run.LastModified != "" {
			st.LastModified = run.LastModified
		}
		if run.SHA256 != "" {
			st.LastSHA256 = run.SHA256
		}
		okAt := finished
		st.LastOKAt = &okAt
		st.NodeCount = applyRes.NodeCount
		st.LastRunID = &runID
		st.NextAttemptAt = nextSourceAttempt(source, finished)
	})
	publish(ctx, s.bus, s.clock, domain.EventNodeCatalogChanged, map[string]any{
		"source_id": sourceID, "run_id": runID, "node_count": applyRes.NodeCount,
	})
	publish(ctx, s.bus, s.clock, domain.EventSourceRunFinished, map[string]any{
		"source_id": sourceID, "run_id": runID, "state": updated.State,
	})
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
	}
	if s.catalog != nil {
		s.catalog.wakeNodeAccess()
	}
	return updated, nil
}

func (s *SourceService) failRun(ctx context.Context, source domain.Source, trigger string, started time.Time, code, detail string) (domain.SourceRun, error) {
	return s.failRunMeta(ctx, source, trigger, started, code, detail, "", 0)
}

func (s *SourceService) failRunMeta(ctx context.Context, source domain.Source, trigger string, started time.Time, code, detail, sha string, fetched int64) (domain.SourceRun, error) {
	finished := s.clock.Now()
	run, err := s.store.CreateSourceRun(ctx, domain.SourceRun{
		SourceID:      source.ID,
		State:         domain.SourceRunFailed,
		Trigger:       trigger,
		StartedAt:     started,
		FinishedAt:    &finished,
		SHA256:        sha,
		FetchedBytes:  fetched,
		Error:         code + ": " + detail,
		PrevNodeCount: source.State.NodeCount,
		NodeCount:     source.State.NodeCount,
	})
	if err != nil {
		return domain.SourceRun{}, mapStoreErr(err)
	}
	_ = s.updateSourceState(ctx, source.ID, func(st *domain.SourceState) {
		st.LastRunID = &run.ID
		st.NextAttemptAt = nextFailureAttempt(source, finished)
	})
	publish(ctx, s.bus, s.clock, domain.EventSourceRunFinished, map[string]any{
		"source_id": source.ID, "run_id": run.ID, "state": run.State, "error": run.Error,
	})
	return run, &Error{Code: code, Detail: detail}
}

func (s *SourceService) updateSourceState(ctx context.Context, sourceID int64, mutate func(*domain.SourceState)) error {
	src, err := s.store.GetSource(ctx, sourceID)
	if err != nil {
		return mapStoreErr(err)
	}
	_, err = s.store.UpdateSource(ctx, sourceID, src.Revision, func(cur *domain.Source) error {
		mutate(&cur.State)
		return nil
	})
	if err != nil {
		return mapStoreErr(err)
	}
	return nil
}

func applySourceDefaults(src *domain.Source, settings domain.Settings) {
	if src.Kind == "" {
		src.Kind = domain.SourceKindURL
	}
	if src.Kind == domain.SourceKindManual {
		src.Schedule.IntervalSeconds = 0
	} else if src.Schedule.IntervalSeconds == 0 {
		src.Schedule.IntervalSeconds = defaultSourceIntervalS
	}
	o := &src.Options
	if o.UserAgent == "" {
		o.UserAgent = settings.DefaultSourceUserAgent
	}
	if o.TimeoutMS == 0 {
		o.TimeoutMS = settings.DefaultSourceTimeoutMS
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = settings.DefaultSourceMaxBytes
	}
	if o.SuspectMinRatio == 0 {
		o.SuspectMinRatio = settings.DefaultSourceSuspectRatio
	}
	if o.HeaderNames == nil {
		o.HeaderNames = []string{}
	}
	if o.DNSServers == nil {
		o.DNSServers = []string{}
	}
}

func intervalOf(src domain.Source) time.Duration {
	if src.Schedule.IntervalSeconds <= 0 {
		return time.Duration(defaultSourceIntervalS) * time.Second
	}
	return time.Duration(src.Schedule.IntervalSeconds) * time.Second
}

func nextSourceAttempt(src domain.Source, base time.Time) *time.Time {
	if src.Kind == domain.SourceKindManual {
		return nil
	}
	next := base.Add(intervalOf(src))
	return &next
}

func nextFailureAttempt(src domain.Source, base time.Time) *time.Time {
	if src.Kind == domain.SourceKindManual {
		return nil
	}
	next := base.Add(failedSourceRetry)
	return &next
}

func recordRefs(records []domain.NodeRecord) []domain.NodeRef {
	out := make([]domain.NodeRef, 0, len(records))
	for _, r := range records {
		out = append(out, domain.NodeRef{
			Key:      r.Key,
			Name:     r.Name,
			Protocol: r.Protocol,
			Server:   r.Server,
			Port:     r.Port,
		})
	}
	return out
}
