package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/task"
)

type taskEventsResponse struct {
	Events []scheduler.TaskEvent `json:"events"`
}

type daemonListResponse struct {
	Daemons []scheduler.DaemonView `json:"daemons"`
}

func requireIdentity(r *http.Request) (identity, *scheduler.Error) {
	ident, ok := identityFromContext(r.Context())
	if !ok {
		return identity{}, scheduler.InternalError(errors.New("missing authenticated identity"))
	}
	return ident, nil
}

func parsePathUUID(r *http.Request, name, field string) (uuid.UUID, *scheduler.Error) {
	raw := strings.TrimSpace(r.PathValue(name))
	if raw == "" {
		return uuid.Nil, validationError(field, field+" is required")
	}
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, validationError(field, field+" must be a valid UUID")
	}
	return id, nil
}

func parseListLimit(raw string, def int) (int, *scheduler.Error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return def, nil
	}
	n, err := strconv.Atoi(trimmed)
	if err != nil || n < 1 || n > maxListLimit {
		return 0, validationError("limit", "limit must be between 1 and 200")
	}
	return n, nil
}

func validateIdempotencyKeyHeader(raw string) (string, *scheduler.Error) {
	key := strings.TrimSpace(raw)
	if len(key) > 255 {
		return "", validationError("Idempotency-Key", "Idempotency-Key must be at most 255 characters")
	}
	if strings.IndexFunc(key, func(c rune) bool { return c < 0x20 || c == 0x7f }) >= 0 {
		return "", validationError("Idempotency-Key", "Idempotency-Key must not contain control characters")
	}
	return key, nil
}

func (s *Server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	ident, apiErr := requireIdentity(r)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	var body createTaskRequestBody
	if apiErr := decodeJSONBody(r, s.maxBodyBytes, &body); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	validated, apiErr := s.validateCreateTask(body)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	idempotencyKey, apiErr := validateIdempotencyKeyHeader(r.Header.Get("Idempotency-Key"))
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	snap, status, err := s.admin.CreateTask(r.Context(), scheduler.CreateTaskRequest{
		Principal:      ident.Principal,
		IdempotencyKey: idempotencyKey,
		Provider:       validated.Provider,
		RepoURL:        validated.RepoURL,
		Ref:            validated.Ref,
		Instruction:    validated.Instruction,
		Priority:       validated.Priority,
		MaxAttempts:    validated.MaxAttempts,
	})
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, status, snap)
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	values := r.URL.Query()
	query := scheduler.ListTasksQuery{
		Limit:    defaultTaskListLimit,
		Provider: strings.TrimSpace(values.Get("provider")),
	}
	if raw := strings.TrimSpace(values.Get("status")); raw != "" {
		status := task.Status(raw)
		if !status.Valid() {
			s.writeServiceError(w, r, validationError("status", "status is not a valid task status"))
			return
		}
		query.Status = &status
	}
	if raw := strings.TrimSpace(values.Get("created_after")); raw != "" {
		ts, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			s.writeServiceError(w, r, validationError("created_after", "created_after must be an RFC3339 timestamp"))
			return
		}
		ts = ts.UTC()
		query.CreatedAfter = &ts
	}
	if raw := strings.TrimSpace(values.Get("cursor")); raw != "" {
		cursor, err := scheduler.DecodeTaskCursor(raw)
		if err != nil {
			s.writeServiceError(w, r, err)
			return
		}
		query.Cursor = &cursor
	}
	limit, apiErr := parseListLimit(values.Get("limit"), defaultTaskListLimit)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	query.Limit = limit

	result, err := s.admin.ListTasks(r.Context(), query)
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	taskID, apiErr := parsePathUUID(r, "id", "id")
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	snap, err := s.admin.GetTaskSnapshot(r.Context(), taskID)
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleCancelTask(w http.ResponseWriter, r *http.Request) {
	taskID, apiErr := parsePathUUID(r, "id", "id")
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	snap, status, err := s.admin.CancelTask(r.Context(), taskID)
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, status, snap)
}

func (s *Server) handleListTaskEvents(w http.ResponseWriter, r *http.Request) {
	taskID, apiErr := parsePathUUID(r, "id", "id")
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	values := r.URL.Query()
	var afterSeq int64
	if raw := strings.TrimSpace(values.Get("after_seq")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			s.writeServiceError(w, r, validationError("after_seq", "after_seq must be a non-negative integer"))
			return
		}
		afterSeq = n
	}
	limit, apiErr := parseListLimit(values.Get("limit"), defaultEventListLimit)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	events, err := s.admin.ListTaskEvents(r.Context(), taskID, afterSeq, limit)
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, taskEventsResponse{Events: events})
}

func (s *Server) handleListDaemons(w http.ResponseWriter, r *http.Request) {
	daemons, err := s.admin.ListDaemons(r.Context())
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, daemonListResponse{Daemons: daemons})
}
