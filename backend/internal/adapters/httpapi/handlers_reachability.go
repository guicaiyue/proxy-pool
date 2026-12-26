package httpapi

import (
	"context"
	"net/http"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// GetNodeReachability implements GET /api/v1/nodes/{key}/reachability.
//
// 200 returns the latest result (stale=true when the node's known exit changed
// since the check, so the panel can keep showing it next to a re-check hint),
// 404 means the node was never checked, and 503 means the running process has
// no reachability capability wired.
func (s *Server) GetNodeReachability(w http.ResponseWriter, r *http.Request, key string) {
	svc := s.app.Reachability
	if svc == nil {
		s.writeProblem(w, r, app.NewError(app.CodeTargetUnavailable, "node reachability is not available"))
		return
	}
	rec, ok, err := svc.Get(r.Context(), domain.NodeKey(key))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	if !ok {
		s.writeProblem(w, r, app.NotFoundError("node reachability is not available"))
		return
	}
	writeJSON(w, http.StatusOK, reachabilityToGen(rec))
}

// CheckNodeReachability implements POST /api/v1/nodes/{key}/reachability-check.
//
// The request only validates the node and starts the tracked operation; every
// execution error (cooldown, insufficient local conditions, canceled check)
// is recorded on the operation instead of the response. The body is optional:
// {"force": true} bypasses the result cache but not the per-node start
// cooldown.
func (s *Server) CheckNodeReachability(w http.ResponseWriter, r *http.Request, key string, params gen.CheckNodeReachabilityParams) {
	svc := s.app.Reachability
	if svc == nil {
		s.writeProblem(w, r, app.NewError(app.CodeTargetUnavailable, "node reachability is not available"))
		return
	}
	body, err := decodeJSON[gen.ReachabilityCheckRequest](w, r, true)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	force := body.Force != nil && *body.Force
	nodeKey := domain.NodeKey(key)
	node, err := s.app.Nodes.Get(r.Context(), nodeKey)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	if node.Disabled {
		// Local guard before creating an operation: a disabled node starts no
		// check and sends no request, even while the old engine generation
		// still carries its outbound. Previously persisted results stay
		// readable through GET /nodes/{key}/reachability.
		s.writeProblem(w, r, app.NewError(app.CodeTargetUnavailable, "node is disabled; reachability check is unavailable"))
		return
	}
	idempotencyKey := reachabilityIdempotencyKey(derefString(params.IdempotencyKey), nodeKey, force)
	s.startOperation(w, r, "node.reachability", idempotencyKey, func(ctx context.Context) (any, error) {
		rec, err := svc.Check(ctx, nodeKey, force)
		if err != nil {
			return nil, err
		}
		return map[string]any{"node_key": key, "reachability": reachabilityToGen(rec)}, nil
	})
}

// reachabilityIdempotencyKey scopes the client Idempotency-Key to this node and
// force value. The operations table looks idempotency keys up globally, so an
// unscoped key would let a retry aimed at another node (or a different force
// value) silently replay an unrelated operation. An empty client key keeps the
// operation non-idempotent.
func reachabilityIdempotencyKey(clientKey string, key domain.NodeKey, force bool) string {
	if clientKey == "" {
		return ""
	}
	forcePart := "0"
	if force {
		forcePart = "1"
	}
	return "node.reachability:" + string(key) + ":force=" + forcePart + ":" + clientKey
}
