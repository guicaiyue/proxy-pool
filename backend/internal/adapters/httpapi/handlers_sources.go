package httpapi

import (
	"context"
	"net/http"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ListSources implements GET /api/v1/sources.
func (s *Server) ListSources(w http.ResponseWriter, r *http.Request, params gen.ListSourcesParams) {
	items, err := s.app.Sources.List(r.Context())
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	page, next, err := paginateSlice(items, params.Limit, params.Cursor, func(src domain.Source) int64 { return src.ID })
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.Source, 0, len(page))
	for _, src := range page {
		out = append(out, sourceToGen(src))
	}
	writeJSON(w, http.StatusOK, gen.SourceList{Items: out, NextCursor: next})
}

// CreateSource implements POST /api/v1/sources.
func (s *Server) CreateSource(w http.ResponseWriter, r *http.Request) {
	body, err := decodeJSON[gen.SourceCreate](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	created, err := s.app.Sources.Create(r.Context(), sourceInputFromCreate(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, sourceToGen(created))
}

// GetSource implements GET /api/v1/sources/{id}.
func (s *Server) GetSource(w http.ResponseWriter, r *http.Request, id int64) {
	src, err := s.app.Sources.Get(r.Context(), id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sourceToGen(src))
}

// PatchSource implements PATCH /api/v1/sources/{id}.
func (s *Server) PatchSource(w http.ResponseWriter, r *http.Request, id int64, params gen.PatchSourceParams) {
	body, err := decodeJSON[gen.SourcePatch](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	updated, err := s.app.Sources.Update(r.Context(), id, parseIfMatch(string(params.IfMatch)), sourcePatchFromGen(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sourceToGen(updated))
}

// DeleteSource implements DELETE /api/v1/sources/{id}.
func (s *Server) DeleteSource(w http.ResponseWriter, r *http.Request, id int64, params gen.DeleteSourceParams) {
	if err := s.app.Sources.Delete(r.Context(), id, parseIfMatchPtr(params.IfMatch)); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// RefreshSource implements POST /api/v1/sources/{id}/refresh (202 Operation).
func (s *Server) RefreshSource(w http.ResponseWriter, r *http.Request, id int64, params gen.RefreshSourceParams) {
	ctx := r.Context()
	if _, err := s.app.Sources.Get(ctx, id); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	s.startOperation(w, r, "source.refresh", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		run, err := s.app.Sources.Refresh(ctx, id, "manual")
		if err != nil {
			return nil, err
		}
		return sourceRunToGen(run), nil
	})
}

// ListSourceRuns implements GET /api/v1/sources/{id}/runs.
func (s *Server) ListSourceRuns(w http.ResponseWriter, r *http.Request, id int64, params gen.ListSourceRunsParams) {
	// Verify the source exists even when it has no runs yet.
	if _, err := s.app.Sources.Get(r.Context(), id); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	runs, err := s.app.Sources.Runs(r.Context(), id, 200)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	page, next, err := paginateSliceDesc(runs, params.Limit, params.Cursor, func(run domain.SourceRun) int64 { return run.ID })
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.SourceRun, 0, len(page))
	for _, run := range page {
		out = append(out, sourceRunToGen(run))
	}
	writeJSON(w, http.StatusOK, gen.SourceRunList{Items: out, NextCursor: next})
}

// GetSourceRun implements GET /api/v1/sources/{id}/runs/{runId}.
func (s *Server) GetSourceRun(w http.ResponseWriter, r *http.Request, id int64, runId int64) {
	run, err := s.app.Sources.Run(r.Context(), id, runId)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sourceRunToGen(run))
}

// ApproveSourceRun implements POST /api/v1/sources/{id}/runs/{runId}/approve.
func (s *Server) ApproveSourceRun(w http.ResponseWriter, r *http.Request, id int64, runId int64, params gen.ApproveSourceRunParams) {
	ctx := r.Context()
	run, err := s.app.Sources.Run(ctx, id, runId)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	if run.State != domain.SourceRunSuspect {
		s.writeProblem(w, r, app.ConflictError("source run is not awaiting approval"))
		return
	}
	s.startOperation(w, r, "source.approve", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		updated, err := s.app.Sources.Approve(ctx, id, runId)
		if err != nil {
			return nil, err
		}
		return sourceRunToGen(updated), nil
	})
}
