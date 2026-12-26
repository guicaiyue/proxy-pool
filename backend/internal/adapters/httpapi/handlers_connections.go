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
		Route:      dialRouteToGen(c.Route),
		State:      state,
		Error:      c.Error,
		StartedAt:  c.StartedAt,
		ClosedAt:   c.ClosedAt,
		BytesUp:    c.BytesUp,
		BytesDown:  c.BytesDown,
	}
}

func dialRouteToGen(r domain.DialRoute) gen.DialRoute {
	out := gen.DialRoute{
		NodeKey: string(r.NodeKey),
		PathKey: r.PathKey,
		Tag:     r.Tag,
		Country: r.Country,
	}
	if r.ChainID > 0 {
		v := r.ChainID
		out.ChainId = &v
	}
	if r.Managed {
		v := true
		out.Managed = &v
	}
	if len(r.Hops) > 0 {
		hops := make([]string, 0, len(r.Hops))
		for _, h := range r.Hops {
			hops = append(hops, string(h))
		}
		out.Hops = &hops
	}
	return out
}
