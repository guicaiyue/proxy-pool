package httpapi

import (
	"net/http"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ListEntryCategories implements GET /api/v1/entry-categories.
func (s *Server) ListEntryCategories(w http.ResponseWriter, r *http.Request, params gen.ListEntryCategoriesParams) {
	items, err := s.app.Categories.List(r.Context())
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	page, next, err := paginateSlice(items, params.Limit, params.Cursor, func(c domain.EntryCategory) int64 { return c.ID })
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.EntryCategory, 0, len(page))
	for _, c := range page {
		out = append(out, categoryToGen(c))
	}
	writeJSON(w, http.StatusOK, gen.EntryCategoryList{Items: out, NextCursor: next})
}

// CreateEntryCategory implements POST /api/v1/entry-categories.
func (s *Server) CreateEntryCategory(w http.ResponseWriter, r *http.Request) {
	body, err := decodeJSON[gen.EntryCategoryCreate](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	created, err := s.app.Categories.Create(r.Context(), categoryInputFromCreate(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, categoryToGen(created))
}

// PatchEntryCategory implements PATCH /api/v1/entry-categories/{id}.
func (s *Server) PatchEntryCategory(w http.ResponseWriter, r *http.Request, id int64, params gen.PatchEntryCategoryParams) {
	body, err := decodeJSON[gen.EntryCategoryPatch](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	updated, err := s.app.Categories.Update(r.Context(), id, parseIfMatch(string(params.IfMatch)), categoryPatchFromGen(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, categoryToGen(updated))
}

// DeleteEntryCategory implements DELETE /api/v1/entry-categories/{id}.
func (s *Server) DeleteEntryCategory(w http.ResponseWriter, r *http.Request, id int64, params gen.DeleteEntryCategoryParams) {
	if err := s.app.Categories.Delete(r.Context(), id, parseIfMatchPtr(params.IfMatch)); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
