package httpapi

import (
	"net/http"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ListConnections implements GET /api/v1/connections.
func (s *Server) ListConnections(w http.ResponseWriter, r *http.Request) {
	items, err := s.app.Connections.List(r.Context())
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.Connection, 0, len(items))
	active := 0
	for _, item := range items {
		if item.State == domain.ConnectionActive {
			active++
		}
		out = append(out, connectionToGen(item))
	}
	writeJSON(w, http.StatusOK, gen.ConnectionList{Items: out, Active: active})
}

// CloseConnection implements POST /api/v1/connections/{id}/close.
func (s *Server) CloseConnection(w http.ResponseWriter, r *http.Request, id int64) {
	if id <= 0 {
		s.writeProblem(w, r, app.NotFoundError("connection not found"))
		return
	}
	if err := s.app.Connections.Close(r.Context(), uint64(id)); err != nil {
		s.writeProblem(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func connectionToGen(c domain.Connection) gen.Connection {
	protocol := gen.ConnectionProtocol(c.Protocol)
	if !protocol.Valid() {
		protocol = gen.Socks5
	}
	state := gen.ConnectionState(c.State)
	if !state.Valid() {
		state = gen.Active
	}
	var chainID *int64
	if c.Route.ChainID > 0 {
		v := c.Route.ChainID
		chainID = &v
	}
	return gen.Connection{
		Id:         int64(c.ID),
		EntryId:    c.EntryID,
		ListenAddr: c.ListenAddr,
		ClientAddr: c.ClientAddr,
		Username:   c.Username,
		Protocol:   protocol,
		Network:    c.Network,
		Host:       c.Host,
		Port:       int(c.Port),
		Route: gen.DialRoute{
			NodeKey: string(c.Route.NodeKey),
			ChainId: chainID,
			PathKey: c.Route.PathKey,
			Tag:     c.Route.Tag,
			Country: c.Route.Country,
		},
		State:     state,
		Error:     c.Error,
		StartedAt: c.StartedAt,
		ClosedAt:  c.ClosedAt,
		BytesUp:   c.BytesUp,
		BytesDown: c.BytesDown,
	}
}
