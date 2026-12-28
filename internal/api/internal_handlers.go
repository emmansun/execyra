package api

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/task"
)

type registerDaemonRequestBody struct {
	DaemonID      *string         `json:"daemon_id"`
	IncarnationID *string         `json:"incarnation_id"`
	Version       *string         `json:"version"`
	Capabilities  json.RawMessage `json:"capabilities"`
	// Providers is accepted for client compatibility but not persisted or
	// echoed: registration metadata is version + capabilities (D12).
	Providers []string `json:"providers"`
}

type claimRequestBody struct {
	DaemonID       *string         `json:"daemon_id"`
	RequestID      *string         `json:"request_id"`
	IncarnationID  *string         `json:"incarnation_id"`
	Version        *string         `json:"version"`
	Capabilities   json.RawMessage `json:"capabilities"`
	Providers      []string        `json:"providers"`
	AvailableSlots *int            `json:"available_slots"`
}

type attemptControlRequestBody struct {
	DaemonID      *string `json:"daemon_id"`
	IncarnationID *string `json:"incarnation_id"`
	Epoch         *int64  `json:"epoch"`
	Token         *string `json:"token"`
}

type completeRequestBody struct {
	DaemonID          *string `json:"daemon_id"`
	IncarnationID     *string `json:"incarnation_id"`
	Epoch             *int64  `json:"epoch"`
	Token             *string `json:"token"`
	Outcome           *string `json:"outcome"`
	ErrorCode         *string `json:"error_code"`
	ExitCode          *int32  `json:"exit_code"`
	TerminationResult *string `json:"termination_result"`
}

type claimResponse struct {
	TaskID            uuid.UUID   `json:"task_id"`
	AttemptID         uuid.UUID   `json:"attempt_id"`
	AttemptNo         int32       `json:"attempt_no"`
	Epoch             int64       `json:"epoch"`
	Token             string      `json:"token"`
	ExpiresAt         time.Time   `json:"expires_at"`
	Provider          string      `json:"provider"`
	RepoURL           string      `json:"repo_url"`
	Ref               string      `json:"ref"`
	InstructionSHA256 string      `json:"instruction_sha256"`
	CancelRequested   bool        `json:"cancel_requested"`
	TaskStatus        task.Status `json:"task_status"`
}

type heartbeatResponse struct {
	ExpiresAt       time.Time   `json:"expires_at"`
	CancelRequested bool        `json:"cancel_requested"`
	TaskStatus      task.Status `json:"task_status"`
}

type startResponse struct {
	TaskID        uuid.UUID          `json:"task_id"`
	AttemptID     uuid.UUID          `json:"attempt_id"`
	AttemptNo     int32              `json:"attempt_no"`
	TaskStatus    task.Status        `json:"task_status"`
	AttemptStatus task.AttemptStatus `json:"attempt_status"`
	Epoch         int64              `json:"epoch"`
	StartedAt     time.Time          `json:"started_at"`
	Idempotent    bool               `json:"idempotent"`
}

func checkDaemonAssertion(assertion *string, daemonID string) *scheduler.Error {
	if assertion != nil && *assertion != "" && *assertion != daemonID {
		return scheduler.NewError(http.StatusForbidden, scheduler.CodeDaemonIdentityMismatch,
			"daemon_id in request does not match authenticated daemon", nil)
	}
	return nil
}

func stringValue(raw *string) string {
	if raw == nil {
		return ""
	}
	return *raw
}

func requireIncarnationID(raw *string) (uuid.UUID, *scheduler.Error) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return uuid.Nil, validationError("incarnation_id", "incarnation_id is required")
	}
	id, err := uuid.Parse(strings.TrimSpace(*raw))
	if err != nil {
		return uuid.Nil, validationError("incarnation_id", "incarnation_id must be a valid UUID")
	}
	if id == uuid.Nil {
		return uuid.Nil, validationError("incarnation_id", "incarnation_id is required")
	}
	return id, nil
}

func requireRequestID(raw *string) (uuid.UUID, *scheduler.Error) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return uuid.Nil, validationError("request_id", "request_id is required")
	}
	id, err := uuid.Parse(strings.TrimSpace(*raw))
	if err != nil || id == uuid.Nil {
		return uuid.Nil, validationError("request_id", "request_id must be a valid UUID")
	}
	return id, nil
}

func requireEpoch(raw *int64) (int64, *scheduler.Error) {
	if raw == nil {
		return 0, validationError("epoch", "epoch is required")
	}
	if *raw < 0 {
		return 0, validationError("epoch", "epoch must be >= 0")
	}
	return *raw, nil
}

func requireToken(raw *string) (string, *scheduler.Error) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return "", validationError("token", "token is required")
	}
	return *raw, nil
}

func (s *Server) handleRegisterDaemon(w http.ResponseWriter, r *http.Request) {
	ident, apiErr := requireIdentity(r)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	var body registerDaemonRequestBody
	if apiErr := decodeJSONBody(r, s.maxBodyBytes, &body); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	if apiErr := checkDaemonAssertion(body.DaemonID, ident.DaemonID); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	incarnationID, apiErr := requireIncarnationID(body.IncarnationID)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	daemon, err := s.daemons.Register(r.Context(), scheduler.DaemonRegisterRequest{
		DaemonID:          ident.DaemonID,
		DaemonIDAssertion: stringValue(body.DaemonID),
		IncarnationID:     incarnationID,
		Version:           stringValue(body.Version),
		Capabilities:      body.Capabilities,
	})
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, scheduler.DaemonViewFromStore(daemon))
}

func (s *Server) handleClaim(w http.ResponseWriter, r *http.Request) {
	ident, apiErr := requireIdentity(r)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	var body claimRequestBody
	if apiErr := decodeJSONBody(r, s.maxBodyBytes, &body); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	if apiErr := checkDaemonAssertion(body.DaemonID, ident.DaemonID); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	requestID, apiErr := requireRequestID(body.RequestID)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	incarnationID, apiErr := requireIncarnationID(body.IncarnationID)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	if body.AvailableSlots == nil {
		s.writeServiceError(w, r, validationError("available_slots", "available_slots is required"))
		return
	}
	if *body.AvailableSlots < 0 {
		s.writeServiceError(w, r, validationError("available_slots", "available_slots must be >= 0"))
		return
	}
	outcome, err := s.claims.Claim(r.Context(), scheduler.ClaimRequest{
		DaemonID:          ident.DaemonID,
		DaemonIDAssertion: stringValue(body.DaemonID),
		RequestID:         requestID.String(),
		IncarnationID:     incarnationID,
		Capabilities:      body.Capabilities,
		Version:           stringValue(body.Version),
		Providers:         body.Providers,
		AvailableSlots:    *body.AvailableSlots,
	})
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	if outcome.Status == http.StatusNoContent || outcome.Lease == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	lease := outcome.Lease
	writeJSON(w, http.StatusOK, claimResponse{
		TaskID:            lease.TaskID,
		AttemptID:         lease.AttemptID,
		AttemptNo:         lease.AttemptNo,
		Epoch:             lease.Epoch,
		Token:             lease.Token,
		ExpiresAt:         lease.ExpiresAt.UTC(),
		Provider:          lease.Provider,
		RepoURL:           lease.RepoURL,
		Ref:               lease.Ref,
		InstructionSHA256: hex.EncodeToString(lease.InstructionSHA256),
		CancelRequested:   lease.CancelRequested,
		TaskStatus:        lease.TaskStatus,
	})
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	ident, apiErr := requireIdentity(r)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	var body attemptControlRequestBody
	if apiErr := decodeJSONBody(r, s.maxBodyBytes, &body); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	if apiErr := checkDaemonAssertion(body.DaemonID, ident.DaemonID); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	attemptID, apiErr := parsePathUUID(r, "id", "attempt_id")
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	incarnationID, apiErr := requireIncarnationID(body.IncarnationID)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	epoch, apiErr := requireEpoch(body.Epoch)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	token, apiErr := requireToken(body.Token)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	outcome, err := s.heartbeats.Heartbeat(r.Context(), scheduler.HeartbeatRequest{
		AttemptID:     attemptID,
		DaemonID:      ident.DaemonID,
		IncarnationID: incarnationID,
		Epoch:         epoch,
		Token:         token,
	})
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, heartbeatResponse{
		ExpiresAt:       outcome.ExpiresAt.UTC(),
		CancelRequested: outcome.CancelRequested,
		TaskStatus:      outcome.TaskStatus,
	})
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	ident, apiErr := requireIdentity(r)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	var body attemptControlRequestBody
	if apiErr := decodeJSONBody(r, s.maxBodyBytes, &body); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	if apiErr := checkDaemonAssertion(body.DaemonID, ident.DaemonID); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	attemptID, apiErr := parsePathUUID(r, "id", "attempt_id")
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	incarnationID, apiErr := requireIncarnationID(body.IncarnationID)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	epoch, apiErr := requireEpoch(body.Epoch)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	token, apiErr := requireToken(body.Token)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	outcome, err := s.starts.Start(r.Context(), scheduler.StartRequest{
		AttemptID:     attemptID,
		DaemonID:      ident.DaemonID,
		IncarnationID: incarnationID,
		Epoch:         epoch,
		Token:         token,
	})
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, startResponse{
		TaskID:        outcome.TaskID,
		AttemptID:     outcome.AttemptID,
		AttemptNo:     outcome.AttemptNo,
		TaskStatus:    outcome.TaskStatus,
		AttemptStatus: outcome.AttemptStatus,
		Epoch:         outcome.Epoch,
		StartedAt:     outcome.StartedAt.UTC(),
		Idempotent:    outcome.Idempotent,
	})
}

func (s *Server) handleComplete(w http.ResponseWriter, r *http.Request) {
	ident, apiErr := requireIdentity(r)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	var body completeRequestBody
	if apiErr := decodeJSONBody(r, s.maxBodyBytes, &body); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	if apiErr := checkDaemonAssertion(body.DaemonID, ident.DaemonID); apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	attemptID, apiErr := parsePathUUID(r, "id", "attempt_id")
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	incarnationID, apiErr := requireIncarnationID(body.IncarnationID)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	epoch, apiErr := requireEpoch(body.Epoch)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	token, apiErr := requireToken(body.Token)
	if apiErr != nil {
		s.writeServiceError(w, r, apiErr)
		return
	}
	envelope, err := s.completes.Complete(r.Context(), scheduler.CompleteRequest{
		AttemptID:         attemptID,
		DaemonID:          ident.DaemonID,
		IncarnationID:     incarnationID,
		Epoch:             epoch,
		Token:             token,
		Outcome:           task.Outcome(stringValue(body.Outcome)),
		ErrorCode:         stringValue(body.ErrorCode),
		ExitCode:          body.ExitCode,
		TerminationResult: task.TerminationResult(stringValue(body.TerminationResult)),
	})
	if err != nil {
		s.writeServiceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, envelope)
}

// handleUploadEvents is the M1 placeholder for daemon event upload: an
// authenticated daemon receives 501 NOT_IMPLEMENTED and nothing is written.
func (s *Server) handleUploadEvents(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotImplemented, CodeNotImplemented, "event upload is not implemented in M1", nil)
}
