package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ListChains implements GET /api/v1/chains.
func (s *Server) ListChains(w http.ResponseWriter, r *http.Request, params gen.ListChainsParams) {
	var mode domain.ChainMode
	if params.Mode != nil {
		mode = domain.ChainMode(*params.Mode)
		if !mode.Valid() {
			s.writeProblem(w, r, app.ValidationErrorf("mode", "mode must be fixed, auto or node"))
			return
		}
	}
	landing := derefString(params.LandingNodeKey)
	includeManaged := params.IncludeManaged != nil && *params.IncludeManaged
	items, err := s.app.Chains.ListFiltered(r.Context(), mode, landing, includeManaged)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	page, next, err := paginateSlice(items, params.Limit, params.Cursor, func(c domain.Chain) int64 { return c.ID })
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.Chain, 0, len(page))
	for _, c := range page {
		out = append(out, chainToGen(c))
	}
	writeJSON(w, http.StatusOK, gen.ChainList{Items: out, NextCursor: next})
}

// CreateChain implements POST /api/v1/chains.
func (s *Server) CreateChain(w http.ResponseWriter, r *http.Request) {
	body, fields, err := decodeJSONWithKeys[gen.ChainCreate](w, r)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	if err := rejectEntryOnlyFilterAxes(fields); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	created, err := s.app.Chains.Create(r.Context(), chainInputFromCreate(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, chainToGen(created))
}

// GetChain implements GET /api/v1/chains/{id}.
func (s *Server) GetChain(w http.ResponseWriter, r *http.Request, id int64) {
	c, err := s.app.Chains.Get(r.Context(), id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, chainToGen(c))
}

// PatchChain implements PATCH /api/v1/chains/{id}.
func (s *Server) PatchChain(w http.ResponseWriter, r *http.Request, id int64, params gen.PatchChainParams) {
	body, err := decodeChainPatch(w, r)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	updated, err := s.app.Chains.Update(r.Context(), id, parseIfMatch(string(params.IfMatch)), chainPatchFromGen(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, chainToGen(updated))
}

// decodeChainPatch decodes a PATCH /chains/{id} body and rejects any attempt
// to carry landing_node_key: the landing node is immutable after creation.
func decodeChainPatch(w http.ResponseWriter, r *http.Request) (gen.ChainPatch, error) {
	var out gen.ChainPatch
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return out, app.ValidationErrorf("body", "request body is too large")
		}
		return out, app.InvalidError("invalid JSON request body: " + err.Error())
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return out, app.InvalidError("invalid JSON request body: EOF")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return out, app.InvalidError("invalid JSON request body: " + err.Error())
	}
	if _, ok := fields["landing_node_key"]; ok {
		return out, app.ConflictError("landing_node_key is immutable; create a new chain instead")
	}
	if err := rejectEntryOnlyFilterAxes(fields); err != nil {
		return out, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, app.InvalidError("invalid JSON request body: " + err.Error())
	}
	return out, nil
}

// DeleteChain implements DELETE /api/v1/chains/{id}.
func (s *Server) DeleteChain(w http.ResponseWriter, r *http.Request, id int64, params gen.DeleteChainParams) {
	if err := s.app.Chains.Delete(r.Context(), id, parseIfMatchPtr(params.IfMatch)); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ProbeChain implements POST /api/v1/chains/{id}/probe (202 Operation).
func (s *Server) ProbeChain(w http.ResponseWriter, r *http.Request, id int64, params gen.ProbeChainParams) {
	ctx := r.Context()
	chain, err := s.app.Chains.Get(ctx, id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	s.startOperation(w, r, "chain.probe", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		health, err := s.app.Probes.ProbeChain(ctx, id)
		if err != nil {
			return nil, err
		}
		result := map[string]any{"chain_id": id, "health": healthToGen(health)}
		if chain.Mode == domain.ChainModeAuto || chain.Mode == domain.ChainModeNode {
			items, err := s.app.Chains.ListCandidates(ctx, id)
			if err != nil {
				return nil, err
			}
			out := make([]gen.ChainCandidate, 0, len(items))
			for _, item := range items {
				out = append(out, chainCandidateToGen(item))
			}
			result["candidates"] = out
		}
		return result, nil
	})
}

// RefreshChainCandidates implements POST /api/v1/chains/{id}/candidates/refresh
// (202 Operation). It regenerates candidates for an auto or node chain without
// probing them.
func (s *Server) RefreshChainCandidates(w http.ResponseWriter, r *http.Request, id int64, params gen.RefreshChainCandidatesParams) {
	ctx := r.Context()
	chain, err := s.app.Chains.Get(ctx, id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	if chain.Mode != domain.ChainModeAuto && chain.Mode != domain.ChainModeNode {
		s.writeProblem(w, r, app.ValidationErrorf("mode", "chain mode does not support candidate refresh"))
		return
	}
	s.startOperation(w, r, "chain.candidates_refresh", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		changed, err := s.app.Chains.RefreshCandidates(ctx, id)
		if err != nil {
			return nil, err
		}
		items, err := s.app.Chains.ListCandidates(ctx, id)
		if err != nil {
			return nil, err
		}
		out := make([]gen.ChainCandidate, 0, len(items))
		for _, item := range items {
			out = append(out, chainCandidateToGen(item))
		}
		return map[string]any{"chain_id": id, "changed": changed, "candidates": out}, nil
	})
}

// ListChainCandidates implements GET /api/v1/chains/{id}/candidates.
func (s *Server) ListChainCandidates(w http.ResponseWriter, r *http.Request, id int64, params gen.ListChainCandidatesParams) {
	items, err := s.app.Chains.ListCandidates(r.Context(), id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	page, next, err := paginateSlice(items, params.Limit, params.Cursor, func(c domain.ChainCandidate) int64 { return c.ID })
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.ChainCandidate, 0, len(page))
	for _, c := range page {
		out = append(out, chainCandidateToGen(c))
	}
	writeJSON(w, http.StatusOK, gen.ChainCandidateList{Items: out, NextCursor: next})
}

// ListZones implements GET /api/v1/zones.
func (s *Server) ListZones(w http.ResponseWriter, r *http.Request) {
	zones, err := s.app.Zones.List(r.Context())
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	items := make([]gen.Zone, 0, len(zones))
	for _, z := range zones {
		items = append(items, zoneToGen(z))
	}
	writeJSON(w, http.StatusOK, gen.ZoneList{Items: items})
}

// SyncZones implements POST /api/v1/zones/sync (202 Operation).
func (s *Server) SyncZones(w http.ResponseWriter, r *http.Request, params gen.SyncZonesParams) {
	s.startOperation(w, r, "zones.sync", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		zones, err := s.app.Zones.Sync(ctx)
		if err != nil {
			return nil, err
		}
		out := make([]gen.Zone, 0, len(zones))
		for _, z := range zones {
			out = append(out, zoneToGen(z))
		}
		return map[string]any{"zones": out, "count": len(out)}, nil
	})
}

// PatchZone implements PATCH /api/v1/zones/{country}.
func (s *Server) PatchZone(w http.ResponseWriter, r *http.Request, country string) {
	body, err := decodeJSON[gen.ZonePatch](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	zone, err := s.app.Zones.Update(r.Context(), country, body.Zone)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, zoneToGen(zone))
}
