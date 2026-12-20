package httpapi

import (
	"context"
	"net/http"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ListEntries implements GET /api/v1/entries.
func (s *Server) ListEntries(w http.ResponseWriter, r *http.Request, params gen.ListEntriesParams) {
	items, err := s.app.Entries.List(r.Context())
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	page, next, err := paginateSlice(items, params.Limit, params.Cursor, func(e domain.Entry) int64 { return e.ID })
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.Entry, 0, len(page))
	for _, e := range page {
		out = append(out, entryToGen(e))
	}
	writeJSON(w, http.StatusOK, gen.EntryList{Items: out, NextCursor: next})
}

// CreateEntry implements POST /api/v1/entries.
func (s *Server) CreateEntry(w http.ResponseWriter, r *http.Request) {
	body, err := decodeJSON[gen.EntryCreate](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	created, err := s.app.Entries.Create(r.Context(), entryInputFromCreate(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, entryToGen(created))
}

// GetEntry implements GET /api/v1/entries/{id}.
func (s *Server) GetEntry(w http.ResponseWriter, r *http.Request, id int64) {
	e, err := s.app.Entries.Get(r.Context(), id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, entryToGen(e))
}

// PatchEntry implements PATCH /api/v1/entries/{id}.
func (s *Server) PatchEntry(w http.ResponseWriter, r *http.Request, id int64, params gen.PatchEntryParams) {
	body, keys, err := decodeJSONWithKeys[gen.EntryPatch](w, r)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	updated, err := s.app.Entries.Update(r.Context(), id, parseIfMatch(string(params.IfMatch)), entryPatchFromGen(body, keys))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, entryToGen(updated))
}

// DeleteEntry implements DELETE /api/v1/entries/{id}.
func (s *Server) DeleteEntry(w http.ResponseWriter, r *http.Request, id int64, params gen.DeleteEntryParams) {
	if err := s.app.Entries.Delete(r.Context(), id, parseIfMatchPtr(params.IfMatch)); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ListEntryCandidates implements GET /api/v1/entries/{id}/candidates.
func (s *Server) ListEntryCandidates(w http.ResponseWriter, r *http.Request, id int64) {
	candidates, err := s.app.Entries.Candidates(r.Context(), id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, entryCandidatesToGen(candidates))
}

// ProbeEntry implements POST /api/v1/entries/{id}/probe (202 Operation).
func (s *Server) ProbeEntry(w http.ResponseWriter, r *http.Request, id int64, params gen.ProbeEntryParams) {
	ctx := r.Context()
	if _, err := s.app.Entries.Get(ctx, id); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	s.startOperation(w, r, "entry.probe", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		outcome, err := s.app.Probes.ProbeEntry(ctx, id)
		if err != nil {
			return nil, err
		}
		// Never expose ProbeOutcome.Target: it carries the account credentials.
		result := map[string]any{
			"entry_id":   id,
			"ok":         outcome.OK,
			"latency_ms": outcome.LatencyMS,
			"error":      outcome.Error,
			"at":         outcome.At,
		}
		if outcome.ExitProfile != nil {
			result["exit_ip"] = outcome.ExitProfile.ExitIP
			result["country"] = outcome.ExitProfile.Country
			result["city"] = outcome.ExitProfile.City
			result["asn"] = outcome.ExitProfile.ASN
			result["org"] = outcome.ExitProfile.Org
		}
		return result, nil
	})
}

// ListAccounts implements GET /api/v1/entries/{id}/accounts.
func (s *Server) ListAccounts(w http.ResponseWriter, r *http.Request, id int64, params gen.ListAccountsParams) {
	ctx := r.Context()
	if _, err := s.app.Entries.Get(ctx, id); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	items, err := s.app.Accounts.List(ctx, id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	page, next, err := paginateSlice(items, params.Limit, params.Cursor, func(a domain.Account) int64 { return a.ID })
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.Account, 0, len(page))
	for _, a := range page {
		out = append(out, accountToGen(a))
	}
	writeJSON(w, http.StatusOK, gen.AccountList{Items: out, NextCursor: next})
}

// CreateAccount implements POST /api/v1/entries/{id}/accounts.
func (s *Server) CreateAccount(w http.ResponseWriter, r *http.Request, id int64) {
	body, err := decodeJSON[gen.AccountCreate](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	created, err := s.app.Accounts.Create(r.Context(), id, accountInputFromCreate(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, accountToGen(created))
}

// GetAccount implements GET /api/v1/entries/{id}/accounts/{accountId}.
func (s *Server) GetAccount(w http.ResponseWriter, r *http.Request, id int64, accountId int64) {
	a, err := s.app.Accounts.Get(r.Context(), id, accountId)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, accountToGen(a))
}

// PatchAccount implements PATCH /api/v1/entries/{id}/accounts/{accountId}.
func (s *Server) PatchAccount(w http.ResponseWriter, r *http.Request, id int64, accountId int64, params gen.PatchAccountParams) {
	body, err := decodeJSON[gen.AccountPatch](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	updated, err := s.app.Accounts.Update(r.Context(), id, accountId, parseIfMatch(string(params.IfMatch)), accountPatchFromGen(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, accountToGen(updated))
}

// DeleteAccount implements DELETE /api/v1/entries/{id}/accounts/{accountId}.
func (s *Server) DeleteAccount(w http.ResponseWriter, r *http.Request, id int64, accountId int64, params gen.DeleteAccountParams) {
	if err := s.app.Accounts.Delete(r.Context(), id, accountId, parseIfMatchPtr(params.IfMatch)); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// RevealAccountPassword implements POST
// /api/v1/entries/{id}/accounts/{accountId}/reveal (audited, no-store).
func (s *Server) RevealAccountPassword(w http.ResponseWriter, r *http.Request, id int64, accountId int64) {
	username, password, err := s.app.Accounts.Reveal(r.Context(), id, accountId)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeNoStore(w)
	writeJSON(w, http.StatusOK, gen.AccountSecret{Username: username, Password: password})
}

// RotateAccountPassword implements POST
// /api/v1/entries/{id}/accounts/{accountId}/rotate-password.
func (s *Server) RotateAccountPassword(w http.ResponseWriter, r *http.Request, id int64, accountId int64) {
	username, password, err := s.app.Accounts.RotatePassword(r.Context(), id, accountId)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeNoStore(w)
	writeJSON(w, http.StatusOK, gen.AccountSecret{Username: username, Password: password})
}
