package httpapi

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
)

type traceKey struct{}

func traceIDFromContext(r *http.Request) string {
	if v, ok := r.Context().Value(traceKey{}).(string); ok {
		return v
	}
	return ""
}

func newTraceID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return ""
	}
	return hex.EncodeToString(buf[:])
}

// bindingError converts an oapi-codegen parameter binding error into a coded
// validation error with the offending parameter as the field path.
func bindingError(err error) error {
	var invalid *gen.InvalidParamFormatError
	if errors.As(err, &invalid) {
		return app.ValidationErrorf(invalid.ParamName, "%s", invalid.Error())
	}
	var required *gen.RequiredHeaderError
	if errors.As(err, &required) {
		return app.ValidationErrorf(required.ParamName, "%s", required.Error())
	}
	var reqParam *gen.RequiredParamError
	if errors.As(err, &reqParam) {
		return app.ValidationErrorf(reqParam.ParamName, "%s", reqParam.Error())
	}
	var tooMany *gen.TooManyValuesForParamError
	if errors.As(err, &tooMany) {
		return app.ValidationErrorf(tooMany.ParamName, "%s", tooMany.Error())
	}
	var unmarshal *gen.UnmarshalingParamError
	if errors.As(err, &unmarshal) {
		return app.ValidationErrorf(unmarshal.ParamName, "%s", unmarshal.Error())
	}
	var unescape *gen.UnescapedCookieParamError
	if errors.As(err, &unescape) {
		return app.ValidationErrorf(unescape.ParamName, "%s", unescape.Error())
	}
	return app.InvalidError(err.Error())
}

// writeProblem writes an RFC 9457 problem document for err. Coded app errors
// keep their code/status/fields/revision; unexpected errors are logged and
// reported as a generic internal error so internal details never leak.
func (s *Server) writeProblem(w http.ResponseWriter, r *http.Request, err error) {
	if err == nil {
		err = app.InternalError("internal error", nil)
	}
	ae := app.AsError(err)
	var coded *app.Error
	isCoded := errors.As(err, &coded)
	if !isCoded && ae.Code == app.CodeInternal {
		s.logger.Error("internal server error", "error", err, "method", r.Method, "path", r.URL.Path, "trace_id", traceIDFromContext(r))
		ae.Detail = "internal error"
	}
	status := ae.HTTPStatus()
	code := ae.Code
	pc := gen.ProblemCode(code)
	if !pc.Valid() {
		pc = gen.ProblemCodeInternal
		status = http.StatusInternalServerError
	}
	title := http.StatusText(status)
	if title == "" {
		title = "Error"
	}
	problem := gen.Problem{
		Type:     "about:blank",
		Title:    title,
		Status:   status,
		Code:     pc,
		Detail:   ae.Detail,
		Instance: r.URL.Path,
		TraceId:  traceIDFromContext(r),
	}
	if len(ae.Fields) > 0 {
		fields := make([]gen.FieldError, 0, len(ae.Fields))
		for _, f := range ae.Fields {
			fields = append(fields, gen.FieldError{Path: f.Path, Message: f.Message})
		}
		problem.Errors = &fields
	}
	if ae.Revision != "" {
		rev := ae.Revision
		problem.Revision = &rev
	}
	switch status {
	case http.StatusUnauthorized:
		w.Header().Set("WWW-Authenticate", "Bearer")
	case http.StatusPreconditionFailed:
		if ae.Revision != "" {
			w.Header().Set("ETag", strconv.Quote(ae.Revision))
		}
	case http.StatusTooManyRequests:
		if w.Header().Get("Retry-After") == "" {
			w.Header().Set("Retry-After", "30")
		}
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem)
}
