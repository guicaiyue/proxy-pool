package httpapi

import (
	"context"
	"net/http"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
)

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
