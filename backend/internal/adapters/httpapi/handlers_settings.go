package httpapi

import (
	"net/http"
	"reflect"
	"sync"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// GetRelays implements GET /api/v1/relays.
func (s *Server) GetRelays(w http.ResponseWriter, r *http.Request) {
	overview, err := s.app.Relays(r.Context())
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, overview)
}

// GetSettings implements GET /api/v1/settings.
func (s *Server) GetSettings(w http.ResponseWriter, r *http.Request) {
	st, err := s.app.Settings.Get(r.Context())
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, settingsToGen(st))
}

// PatchSettings implements PATCH /api/v1/settings.
var settingsPatchFieldsOnce sync.Once
var settingsPatchFields map[string]bool

func settingsPatchJSONFields() map[string]bool {
	settingsPatchFieldsOnce.Do(func() {
		settingsPatchFields = map[string]bool{}
		t := reflect.TypeOf(gen.SettingsPatch{})
		for i := 0; i < t.NumField(); i++ {
			name := t.Field(i).Tag.Get("json")
			for i, ch := range name {
				if ch == ',' {
					name = name[:i]
					break
				}
			}
			if name != "" && name != "-" {
				settingsPatchFields[name] = true
			}
		}
	})
	return settingsPatchFields
}

func (s *Server) PatchSettings(w http.ResponseWriter, r *http.Request, params gen.PatchSettingsParams) {
	body, rawKeys, err := decodeJSONWithKeys[gen.SettingsPatch](w, r)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	// SettingsPatch sets additionalProperties: false; reject unknown keys
	// instead of silently dropping them.
	allowed := settingsPatchJSONFields()
	for k := range rawKeys {
		if !allowed[k] {
			s.writeProblem(w, r, app.ValidationErrorf(k, "unknown or read-only setting"))
			return
		}
	}
	patch := settingsPatchToMap(body)
	for _, key := range []string{"relay_pool_size", "relay_max_latency_ms", "relay_landing_min_latency_ms", "relay_scan_interval_s", "node_probe_ladder_s"} {
		if _, present := rawKeys[key]; present && patch[key] == nil {
			s.writeProblem(w, r, app.ValidationErrorf(key, "must be a non-null value of the expected type"))
			return
		}
	}
	updated, err := s.app.Settings.Patch(r.Context(), parseIfMatch(string(params.IfMatch)), patch)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, settingsToGen(updated))
}

// ListOperations implements GET /api/v1/operations.
func (s *Server) ListOperations(w http.ResponseWriter, r *http.Request, params gen.ListOperationsParams) {
	filter := app.OperationFilter{Kind: derefString(params.Kind)}
	if params.State != nil {
		state := domain.OperationState(*params.State)
		if !gen.OperationState(state).Valid() || !state.Valid() {
			s.writeProblem(w, r, app.ValidationErrorf("state", "state must be queued, running, succeeded, failed or canceled"))
			return
		}
		filter.State = state
	}
	page := app.Page{Limit: derefInt(params.Limit), Cursor: derefString(params.Cursor)}
	items, next, err := s.app.Operations.List(r.Context(), filter, page)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	out := make([]gen.Operation, 0, len(items))
	for _, op := range items {
		out = append(out, operationToGen(op))
	}
	var nextCursor *string
	if next != "" {
		nextCursor = &next
	}
	writeJSON(w, http.StatusOK, gen.OperationList{Items: out, NextCursor: nextCursor})
}

// GetOperation implements GET /api/v1/operations/{id}.
func (s *Server) GetOperation(w http.ResponseWriter, r *http.Request, id string) {
	op, err := s.app.Operations.Get(r.Context(), id)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, operationToGen(op))
}
