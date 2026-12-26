package httpapi

import (
	"net/http"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// GetNodeAccess implements GET /api/v1/nodes/{key}/access.
//
// It reports the transparent node-access state of one landing node: the path a
// new ordinary connection would use right now, the direct baseline, the
// candidate paths with their health and the reason code explaining the state.
// It is read-only and never creates or mutates managed chains or selection
// state.
func (s *Server) GetNodeAccess(w http.ResponseWriter, r *http.Request, key string) {
	if s.app.NodeAccess == nil {
		s.writeProblem(w, r, app.NewError(app.CodeTargetUnavailable, "node access view is not available"))
		return
	}
	view, err := s.app.NodeAccess.View(r.Context(), domain.NodeKey(key))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, nodeAccessToGen(view))
}
