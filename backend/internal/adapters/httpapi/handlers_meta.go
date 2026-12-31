package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"go.yaml.in/yaml/v3"
)

var (
	openapiOnce sync.Once
	openapiData []byte
	openapiErr  error
)

// embeddedOpenAPISpec returns the spec embedded in api/gen as YAML.
func embeddedOpenAPISpec() ([]byte, error) {
	openapiOnce.Do(func() {
		raw, err := gen.GetSpecJSON()
		if err != nil {
			openapiErr = err
			return
		}
		var doc any
		if err := json.Unmarshal(raw, &doc); err != nil {
			openapiErr = err
			return
		}
		out, err := yaml.Marshal(doc)
		if err != nil {
			openapiErr = err
			return
		}
		openapiData = out
	})
	return openapiData, openapiErr
}

// GetHealthz implements GET /healthz.
func (s *Server) GetHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, gen.HealthResponse{Ok: true, Version: s.version})
}

// GetReadyz implements GET /readyz.
func (s *Server) GetReadyz(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if _, err := s.app.Settings.Get(ctx); err != nil {
		s.writeProblem(w, r, &app.Error{Code: app.CodeInternal, Status: http.StatusServiceUnavailable, Detail: "settings are not readable", Cause: err})
		return
	}
	engine := engineStatusToGen(s.app.EngineService.Status())
	if engine.State == gen.EngineStateFailed {
		s.writeProblem(w, r, &app.Error{Code: app.CodeInternal, Status: http.StatusServiceUnavailable, Detail: "engine is in a failed state"})
		return
	}
	writeJSON(w, http.StatusOK, gen.ReadyResponse{Ready: true, Version: s.version, Engine: &engine})
}

// GetAuthSession implements GET /api/v1/auth/session. The auth middleware has
// already validated the token.
func (s *Server) GetAuthSession(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, gen.Session{Authenticated: true, Kind: gen.Bootstrap})
}

// GetStatus implements GET /api/v1/status.
func (s *Server) GetStatus(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	view, err := s.app.Catalog.Snapshot(ctx)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	health, err := s.app.Catalog.HealthSummary(ctx)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	uptime := int64(s.clock.Now().Sub(s.startedAt).Seconds())
	if uptime < 0 {
		uptime = 0
	}
	resp := gen.StatusResponse{
		Ok:      true,
		Version: s.version,
		UptimeS: uptime,
		Engine:  engineStatusToGen(s.app.EngineService.Status()),
		Counts:  countsToGen(view.Counts),
		Health:  healthCountsToGen(health),
	}
	if s.commit != "" {
		commit := s.commit
		resp.Commit = &commit
	}
	if s.goVersion != "" {
		gv := s.goVersion
		resp.GoVersion = &gv
	}
	writeJSON(w, http.StatusOK, resp)
}

// GetEngine implements GET /api/v1/engine.
func (s *Server) GetEngine(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, engineStatusToGen(s.app.EngineService.Status()))
}

// ReconcileEngine implements POST /api/v1/engine/reconcile (202 Operation).
func (s *Server) ReconcileEngine(w http.ResponseWriter, r *http.Request, params gen.ReconcileEngineParams) {
	s.startOperation(w, r, "engine.reconcile", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		status, err := s.app.EngineService.Reconcile(ctx)
		if err != nil {
			return nil, err
		}
		genStatus := engineStatusToGen(status)
		return map[string]any{"engine": genStatus, "hash": status.Hash, "state": string(genStatus.State)}, nil
	})
}

// GetDiagnostics implements GET /api/v1/diagnostics.
func (s *Server) GetDiagnostics(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	view, err := s.app.Catalog.Snapshot(ctx)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	listeners := make([]gen.ListenerDiagnostic, 0)
	for id, st := range s.app.ListenerStatuses() {
		diag := gen.ListenerDiagnostic{
			EntryId: id,
			State:   listenerToGen(st).State,
			Error:   st.Error,
		}
		if st.Code != "" {
			code := gen.ListenerDiagnosticCode(st.Code)
			diag.Code = &code
		}
		if st.Addr != "" {
			addr := st.Addr
			diag.Addr = &addr
		}
		listeners = append(listeners, diag)
	}
	sort.Slice(listeners, func(i, j int) bool { return listeners[i].EntryId < listeners[j].EntryId })
	resp := gen.Diagnostics{
		GeneratedAt: s.clock.Now(),
		Version:     s.version,
		Engine:      engineStatusToGen(s.app.EngineService.Status()),
		Counts:      countsToGen(view.Counts),
		Listeners:   listeners,
	}
	if health, err := s.app.Catalog.HealthSummary(ctx); err == nil {
		hc := healthCountsToGen(health)
		resp.Health = &hc
	}
	writeJSON(w, http.StatusOK, resp)
}

// GetOpenapiDocument implements GET /api/v1/openapi.yaml.
func (s *Server) GetOpenapiDocument(w http.ResponseWriter, r *http.Request) {
	if s.openapiErr != nil {
		s.writeProblem(w, r, app.InternalError("embedded OpenAPI document is unavailable", s.openapiErr))
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(s.openapiYAML)
}

func countsToGen(c app.CatalogCounts) gen.CatalogCounts {
	return gen.CatalogCounts{
		Nodes:              c.Nodes,
		Entries:            c.Entries,
		NodeAccessLandings: c.NodeAccessLandings,
		Sources:            c.Sources,
		Zones:              c.Zones,
	}
}

// GetSnapshot implements GET /api/v1/snapshot.
func (s *Server) GetSnapshot(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	view, err := s.app.Catalog.Snapshot(ctx)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	etag := fmt.Sprintf(`W/"catalog-%s"`, view.Revision)
	setETag(w, etag)
	if ifNoneMatch(r, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	nodes := make([]gen.NodeBase, 0, len(view.Nodes))
	for _, n := range view.Nodes {
		nodes = append(nodes, nodeBaseToGen(n))
	}
	entries := make([]gen.Entry, 0, len(view.Entries))
	for _, e := range view.Entries {
		entries = append(entries, entryToGen(e))
	}
	landings := make([]gen.NodeAccessLanding, 0, len(view.NodeAccessLandings))
	for _, l := range view.NodeAccessLandings {
		landings = append(landings, nodeAccessLandingToGen(l))
	}
	zones := make([]gen.Zone, 0, len(view.Zones))
	for _, z := range view.Zones {
		zones = append(zones, zoneToGen(z))
	}
	writeJSON(w, http.StatusOK, gen.CatalogSnapshot{
		Revision:           view.Revision,
		GeneratedAt:        view.GeneratedAt,
		Engine:             engineStatusToGen(view.Engine),
		Nodes:              nodes,
		Entries:            entries,
		NodeAccessLandings: landings,
		Zones:              zones,
		Counts:             countsToGen(view.Counts),
	})
}

// GetNodeStatus implements GET /api/v1/node-status.
func (s *Server) GetNodeStatus(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	view, err := s.app.Catalog.NodeStatus(ctx)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	etag := fmt.Sprintf(`W/"node-status-%s"`, view.Revision)
	setETag(w, etag)
	if ifNoneMatch(r, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	items := make([]gen.NodeStatusItem, 0, len(view.Items))
	for _, it := range view.Items {
		items = append(items, gen.NodeStatusItem{
			NodeKey: string(it.NodeKey),
			Health:  healthToGen(it.Health),
			Profile: profileToGenPtr(it.Profile),
			Access:  nodeAccessSummaryToGen(it.Access),
		})
	}
	writeJSON(w, http.StatusOK, gen.NodeStatusView{Revision: view.Revision, Items: items})
}

// ListEvents implements GET /api/v1/events.
func (s *Server) ListEvents(w http.ResponseWriter, r *http.Request, params gen.ListEventsParams) {
	events, latest, err := s.app.ListEvents(r.Context(), derefInt64(params.AfterSeq), derefInt(params.Limit))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	items := make([]gen.Event, 0, len(events))
	for _, e := range events {
		items = append(items, eventToGen(e))
	}
	writeJSON(w, http.StatusOK, gen.EventList{Items: items, LatestSeq: latest})
}

// ListLogs implements GET /api/v1/logs.
func (s *Server) ListLogs(w http.ResponseWriter, r *http.Request, params gen.ListLogsParams) {
	level := ""
	if params.Level != nil {
		level = string(*params.Level)
		switch level {
		case string(gen.ListLogsParamsLevelDebug), string(gen.ListLogsParamsLevelInfo), string(gen.ListLogsParamsLevelWarn), string(gen.ListLogsParamsLevelError):
		default:
			s.writeProblem(w, r, app.ValidationErrorf("level", "level must be debug, info, warn or error"))
			return
		}
	}
	logs, err := s.app.ListLogs(r.Context(), derefInt64(params.After), derefInt(params.Limit), level)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	items := make([]gen.LogEntry, 0, len(logs))
	for _, l := range logs {
		items = append(items, logEntryToGen(l))
	}
	resp := gen.LogList{Items: items}
	if len(logs) > 0 {
		latest := logs[len(logs)-1].Seq
		resp.Latest = &latest
	}
	writeJSON(w, http.StatusOK, resp)
}

// startOperation starts a tracked long-running operation and writes the 202
// response with Location. fn results are converted into the Operation.result
// object shape.
func (s *Server) startOperation(w http.ResponseWriter, r *http.Request, kind, idempotencyKey string, fn func(ctx context.Context) (any, error)) {
	op, err := s.app.Operations.Start(r.Context(), kind, idempotencyKey, fn)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	w.Header().Set("Location", "/api/v1/operations/"+op.ID)
	writeJSON(w, http.StatusAccepted, operationToGen(op))
}
