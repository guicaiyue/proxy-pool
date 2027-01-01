package httpapi

import (
	"context"
	"net/http"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ListNodes implements GET /api/v1/nodes.
func (s *Server) ListNodes(w http.ResponseWriter, r *http.Request, params gen.ListNodesParams) {
	filter := app.NodeFilter{
		Query:    derefString(params.Q),
		Country:  derefString(params.Country),
		Protocol: derefString(params.Protocol),
		Disabled: params.Disabled,
		Tag:      derefString(params.Tag),
	}
	if params.SourceId != nil {
		filter.SourceID = *params.SourceId
	}
	if params.Health != nil {
		state := domain.HealthState(*params.Health)
		if !state.Valid() {
			s.writeProblem(w, r, app.ValidationErrorf("health", "health must be unknown, healthy, degraded or down"))
			return
		}
		filter.Health = state
	}
	page := app.Page{Limit: derefInt(params.Limit), Cursor: derefString(params.Cursor)}
	items, next, err := s.app.Nodes.List(r.Context(), filter, page)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.Node, 0, len(items))
	for _, n := range items {
		out = append(out, nodeToGen(n))
	}
	var nextCursor *string
	if next != "" {
		nextCursor = &next
	}
	writeJSON(w, http.StatusOK, gen.NodeList{Items: out, NextCursor: nextCursor})
}

// BulkUpdateNodes implements POST /api/v1/nodes/bulk.
func (s *Server) BulkUpdateNodes(w http.ResponseWriter, r *http.Request) {
	body, err := decodeJSON[gen.NodeBulkRequest](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	keys := make([]domain.NodeKey, 0, len(body.Keys))
	for _, k := range body.Keys {
		keys = append(keys, domain.NodeKey(k))
	}
	items, err := s.app.Nodes.Bulk(r.Context(), keys, nodePatchFromGen(body.Patch))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.Node, 0, len(items))
	for _, n := range items {
		out = append(out, nodeToGen(n))
	}
	writeJSON(w, http.StatusOK, gen.NodeBulkResult{Items: out, Updated: len(out)})
}

// ProbeNodes implements POST /api/v1/nodes/probe (202 Operation).
func (s *Server) ProbeNodes(w http.ResponseWriter, r *http.Request, params gen.ProbeNodesParams) {
	body, err := decodeJSON[gen.NodeProbeRequest](w, r, true)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	var keys []domain.NodeKey
	if body.Keys != nil && len(*body.Keys) > 0 {
		keys = make([]domain.NodeKey, 0, len(*body.Keys))
		for _, k := range *body.Keys {
			keys = append(keys, domain.NodeKey(k))
		}
	}
	s.startOperation(w, r, "nodes.probe", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		res, err := s.app.Probes.Sweep(ctx, keys...)
		if err != nil {
			return nil, err
		}
		return res, nil
	})
}

// GetNode implements GET /api/v1/nodes/{key}.
func (s *Server) GetNode(w http.ResponseWriter, r *http.Request, key string) {
	n, err := s.app.Nodes.Get(r.Context(), domain.NodeKey(key))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, nodeToGen(n))
}

// PatchNode implements PATCH /api/v1/nodes/{key}.
func (s *Server) PatchNode(w http.ResponseWriter, r *http.Request, key string, params gen.PatchNodeParams) {
	body, err := decodeJSON[gen.NodePatch](w, r, false)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	n, err := s.app.Nodes.Update(r.Context(), domain.NodeKey(key), parseIfMatch(string(params.IfMatch)), nodePatchFromGen(body))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, nodeToGen(n))
}

// ProbeNode implements POST /api/v1/nodes/{key}/probe (202 Operation).
func (s *Server) ProbeNode(w http.ResponseWriter, r *http.Request, key string, params gen.ProbeNodeParams) {
	ctx := r.Context()
	k := domain.NodeKey(key)
	if _, err := s.app.Nodes.Get(ctx, k); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	s.startOperation(w, r, "node.probe", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		health, err := s.app.Probes.ProbeNode(ctx, k)
		if err != nil {
			return nil, err
		}
		return map[string]any{"node_key": key, "health": healthToGen(health)}, nil
	})
}

// MeasureNodeAccess implements POST /api/v1/nodes/{key}/access/measure
// (202 Operation). It reconciles eligibility and re-measures the landing's
// already-published paths (direct-only when cap-exceeded), refreshing path and
// landing health and re-evaluating path selection without re-ranking or changing
// the relay set. It never writes accounts or port configuration.
func (s *Server) MeasureNodeAccess(w http.ResponseWriter, r *http.Request, key string, params gen.MeasureNodeAccessParams) {
	ctx := r.Context()
	k := domain.NodeKey(key)
	if _, err := s.app.Nodes.Get(ctx, k); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	s.startOperation(w, r, "node.access_measure", derefString(params.IdempotencyKey), func(ctx context.Context) (any, error) {
		res, err := s.app.NodeAccess.MeasureNow(ctx, k)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"node_key":       string(res.NodeKey),
			"created":        res.Created,
			"managed":        res.Managed,
			"probed":         res.Probed,
			"waiting_reason": res.WaitingReason,
			"view":           nodeAccessToGen(res.View),
		}, nil
	})
}

// GetNodeProfile implements GET /api/v1/nodes/{key}/profile.
func (s *Server) GetNodeProfile(w http.ResponseWriter, r *http.Request, key string) {
	profile, ok, err := s.app.Nodes.Profile(r.Context(), domain.NodeKey(key))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	if !ok {
		s.writeProblem(w, r, app.NotFoundError("node profile is not available"))
		return
	}
	writeJSON(w, http.StatusOK, profileToGen(profile))
}
