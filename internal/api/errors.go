package api

import (
	"encoding/json"
	"net/http"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/task"
)

// HTTP-layer protocol error codes that are produced by the API layer itself
// rather than by a scheduler service.
const (
	CodeUnauthorized     = "UNAUTHORIZED"
	CodeForbidden        = "FORBIDDEN"
	CodeNotFound         = "NOT_FOUND"
	CodeMethodNotAllowed = "METHOD_NOT_ALLOWED"
	CodePayloadTooLarge  = "PAYLOAD_TOO_LARGE"
	CodeTooManyRequests  = "TOO_MANY_REQUESTS"
	CodeNotImplemented   = "NOT_IMPLEMENTED"
)

// errorEnvelope is the unified error body {"error":{code,message,details}}.
// Details is always present (null when absent).
type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	payload, err := json.Marshal(v)
	if err != nil {
		payload = []byte(`{"error":{"code":"INTERNAL","message":"internal error","details":null}}`)
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}

func writeError(w http.ResponseWriter, status int, code, message string, details map[string]any) {
	writeJSON(w, status, errorEnvelope{Error: errorBody{
		Code:    code,
		Message: message,
		Details: details,
	}})
}

// writeServiceError maps scheduler/task domain errors to HTTP responses with
// the unified error body. Internal failures log their cause server-side and
// never expose it to the client.
func (s *Server) writeServiceError(w http.ResponseWriter, r *http.Request, err error) {
	if schedErr, ok := scheduler.AsError(err); ok {
		status := schedErr.HTTPStatus
		if status < 400 || status > 599 {
			status = http.StatusInternalServerError
		}
		code := schedErr.Code
		if code == "" {
			code = scheduler.CodeInternal
		}
		if status >= 500 {
			attrs := []any{
				"request_id", requestIDFromContext(r.Context()),
				"status", status,
				"code", code,
			}
			if cause := schedErr.Cause(); cause != nil {
				attrs = append(attrs, "cause", cause.Error())
			} else {
				attrs = append(attrs, "error", schedErr.Error())
			}
			s.logger.Error("request failed with service error", attrs...)
			message := schedErr.Message
			if status == http.StatusInternalServerError {
				code = scheduler.CodeInternal
				message = "internal error"
			}
			writeError(w, status, code, message, nil)
			return
		}
		writeError(w, status, code, schedErr.Message, schedErr.Details)
		return
	}
	if adjErr, ok := task.AsAdjudicationError(err); ok {
		status := adjErr.HTTPStatus
		if status < 400 || status > 599 {
			status = http.StatusUnprocessableEntity
		}
		writeError(w, status, adjErr.Code, adjErr.Message, nil)
		return
	}
	s.logger.Error("request failed with unexpected error",
		"request_id", requestIDFromContext(r.Context()),
		"error", err.Error(),
	)
	writeError(w, http.StatusInternalServerError, scheduler.CodeInternal, "internal error", nil)
}
