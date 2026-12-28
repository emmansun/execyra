// Package fakedaemon provides an HTTP-only test client for the daemon internal
// API (design D12/D16, tasks 7.2). It never writes business tables directly
// and never spawns external processes: every interaction goes through
// /internal/* HTTP endpoints against a real API server (in-process fixture or
// multi-process cluster).
package fakedaemon

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Stable protocol error codes emitted by the daemon internal API.
const (
	CodeUnauthorized              = "UNAUTHORIZED"
	CodeForbidden                 = "FORBIDDEN"
	CodeInvalidRequest            = "INVALID_REQUEST"
	CodeClaimRequestConflict      = "CLAIM_REQUEST_CONFLICT"
	CodeClaimReplayUnavailable    = "CLAIM_REPLAY_UNAVAILABLE"
	CodeClaimSettled              = "CLAIM_SETTLED"
	CodeClaimExpired              = "CLAIM_EXPIRED"
	CodeDaemonIdentityMismatch    = "DAEMON_IDENTITY_MISMATCH"
	CodeDaemonNotRegistered       = "DAEMON_NOT_REGISTERED"
	CodeStaleIncarnation          = "STALE_INCARNATION"
	CodeDaemonDraining            = "DAEMON_DRAINING"
	CodeDaemonQuarantined         = "DAEMON_QUARANTINED"
	CodeStaleLease                = "STALE_LEASE"
	CodeCancellationRequested     = "CANCELLATION_REQUESTED"
	CodeAlreadyFinalized          = "ALREADY_FINALIZED"
	CodeTerminationResultRequired = "TERMINATION_RESULT_REQUIRED"
	CodeInvalidOutcome            = "INVALID_OUTCOME"
	CodeInvalidTerminationResult  = "INVALID_TERMINATION_RESULT"
	CodeInternal                  = "INTERNAL"
)

// RegisterOptions overrides fields of a register request.
type RegisterOptions struct {
	// IncarnationID overrides the incarnation sent and made current on a 200
	// response. When nil the Daemon's current incarnation is used.
	IncarnationID *uuid.UUID
	// DaemonID sets the optional daemon_id assertion in the body. A value that
	// differs from the token-bound identity yields 403 DAEMON_IDENTITY_MISMATCH.
	DaemonID     *string
	Version      *string
	Capabilities json.RawMessage
	Providers    []string
	// AuthToken overrides the Bearer token for this call.
	AuthToken *string
}

// ClaimOptions overrides fields of a claim request.
type ClaimOptions struct {
	// RequestID overrides the request_id (UUID); nil generates a fresh UUIDv7.
	RequestID *string
	// IncarnationID overrides the incarnation_id; nil uses the current one.
	IncarnationID  *uuid.UUID
	DaemonID       *string
	Version        *string
	Capabilities   json.RawMessage
	Providers      []string
	AvailableSlots *int
	AuthToken      *string
}

// LeaseOptions overrides the leasing credentials of Heartbeat/Start/Complete.
// Nil fields default to the Daemon's current Lease, including the incarnation
// and request_id that acquired it.
type LeaseOptions struct {
	AttemptID     *uuid.UUID
	IncarnationID *uuid.UUID
	Epoch         *int64
	// LeaseToken overrides the lease token (e.g. replaying a stale token).
	LeaseToken *string
	DaemonID   *string
	AuthToken  *string
}

// CompleteOptions configures a Complete request.
type CompleteOptions struct {
	LeaseOptions
	Outcome           string
	ErrorCode         string
	ExitCode          *int32
	TerminationResult string
}

// Lease is the wire Claim response plus client-side bookkeeping.
type Lease struct {
	TaskID            uuid.UUID `json:"task_id"`
	AttemptID         uuid.UUID `json:"attempt_id"`
	AttemptNo         int32     `json:"attempt_no"`
	Epoch             int64     `json:"epoch"`
	Token             string    `json:"token"`
	ExpiresAt         time.Time `json:"expires_at"`
	Provider          string    `json:"provider"`
	RepoURL           string    `json:"repo_url"`
	Ref               string    `json:"ref"`
	InstructionSHA256 string    `json:"instruction_sha256"`
	CancelRequested   bool      `json:"cancel_requested"`
	TaskStatus        string    `json:"task_status"`

	// RequestID and IncarnationID are the identifiers that acquired this
	// lease. They are not carried on the wire and are used as defaults by
	// Heartbeat/Start/Complete.
	RequestID     uuid.UUID `json:"-"`
	IncarnationID uuid.UUID `json:"-"`
}

// Options returns LeaseOptions pre-populated with this lease's attempt,
// incarnation, epoch and token. Useful for completing a captured old lease
// after the Daemon has claimed a newer one (out-of-order completion).
func (l Lease) Options() LeaseOptions {
	attemptID := l.AttemptID
	incarnationID := l.IncarnationID
	epoch := l.Epoch
	token := l.Token
	return LeaseOptions{
		AttemptID:     &attemptID,
		IncarnationID: &incarnationID,
		Epoch:         &epoch,
		LeaseToken:    &token,
	}
}

// DaemonView is the register response.
type DaemonView struct {
	ID                   string          `json:"id"`
	Version              string          `json:"version"`
	Capabilities         json.RawMessage `json:"capabilities"`
	Status               string          `json:"status"`
	CurrentIncarnationID *uuid.UUID      `json:"current_incarnation_id"`
	RegisteredAt         *time.Time      `json:"registered_at"`
	LastSeenAt           *time.Time      `json:"last_seen_at"`
}

// HeartbeatResponse is the heartbeat success body.
type HeartbeatResponse struct {
	ExpiresAt       time.Time `json:"expires_at"`
	CancelRequested bool      `json:"cancel_requested"`
	TaskStatus      string    `json:"task_status"`
}

// StartResponse is the start success body.
type StartResponse struct {
	TaskID        uuid.UUID `json:"task_id"`
	AttemptID     uuid.UUID `json:"attempt_id"`
	AttemptNo     int32     `json:"attempt_no"`
	TaskStatus    string    `json:"task_status"`
	AttemptStatus string    `json:"attempt_status"`
	Epoch         int64     `json:"epoch"`
	StartedAt     time.Time `json:"started_at"`
	Idempotent    bool      `json:"idempotent"`
}

// CompletionEnvelope is the Complete success body (committed result envelope
// and idempotent replay envelope).
type CompletionEnvelope struct {
	AttemptID              string    `json:"attempt_id"`
	CompletionAccepted     bool      `json:"completion_accepted"`
	IdempotentReplay       bool      `json:"idempotent_replay"`
	CommittedOutcome       string    `json:"committed_outcome"`
	CommittedTaskStatus    string    `json:"committed_task_status"`
	AttemptStatus          string    `json:"attempt_status"`
	ErrorCode              string    `json:"error_code,omitempty"`
	ExitCode               *int32    `json:"exit_code,omitempty"`
	TerminationResult      string    `json:"termination_result,omitempty"`
	TerminationConfirmed   bool      `json:"termination_confirmed"`
	ExecutionCleanupStatus string    `json:"execution_cleanup_status"`
	ResultFingerprint      []byte    `json:"result_fingerprint"`
	FinishedAt             time.Time `json:"finished_at"`
	CurrentTaskStatus      string    `json:"current_task_status"`
}

// Exchange is a recorded request/response pair. The Authorization header is
// never recorded, but RequestBody/ResponseBody contain raw wire bodies that
// carry lease tokens, bootstrap tokens, or other credentials (for example the
// Claim response token and Complete request token). Never print or persist
// exchanges as-is in logs or failure messages.
type Exchange struct {
	At           time.Time       `json:"at"`
	Method       string          `json:"method"`
	Path         string          `json:"path"`
	RequestBody  json.RawMessage `json:"request_body,omitempty"`
	StatusCode   int             `json:"status_code"`
	ResponseBody json.RawMessage `json:"response_body,omitempty"`
	ErrorCode    string          `json:"error_code,omitempty"`
}

// Wire request bodies.

type registerWireRequest struct {
	DaemonID      *string         `json:"daemon_id,omitempty"`
	IncarnationID string          `json:"incarnation_id"`
	Version       string          `json:"version,omitempty"`
	Capabilities  json.RawMessage `json:"capabilities,omitempty"`
	Providers     []string        `json:"providers,omitempty"`
}

type claimWireRequest struct {
	DaemonID       *string         `json:"daemon_id,omitempty"`
	RequestID      string          `json:"request_id"`
	IncarnationID  string          `json:"incarnation_id"`
	Version        string          `json:"version,omitempty"`
	Capabilities   json.RawMessage `json:"capabilities,omitempty"`
	Providers      []string        `json:"providers"`
	AvailableSlots int             `json:"available_slots"`
}

type attemptControlWireRequest struct {
	DaemonID      *string `json:"daemon_id,omitempty"`
	IncarnationID string  `json:"incarnation_id"`
	Epoch         int64   `json:"epoch"`
	Token         string  `json:"token"`
}

type completeWireRequest struct {
	DaemonID          *string `json:"daemon_id,omitempty"`
	IncarnationID     string  `json:"incarnation_id"`
	Epoch             int64   `json:"epoch"`
	Token             string  `json:"token"`
	Outcome           string  `json:"outcome"`
	ErrorCode         string  `json:"error_code,omitempty"`
	ExitCode          *int32  `json:"exit_code,omitempty"`
	TerminationResult string  `json:"termination_result,omitempty"`
}

func cloneCapabilities(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	return append(json.RawMessage(nil), raw...)
}

func cloneStrings(in []string) []string {
	if in == nil {
		return nil
	}
	return append([]string(nil), in...)
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneClaimWire(req claimWireRequest) claimWireRequest {
	return claimWireRequest{
		DaemonID:       cloneStringPtr(req.DaemonID),
		RequestID:      req.RequestID,
		IncarnationID:  req.IncarnationID,
		Version:        req.Version,
		Capabilities:   cloneCapabilities(req.Capabilities),
		Providers:      cloneStrings(req.Providers),
		AvailableSlots: req.AvailableSlots,
	}
}

func cloneRaw(raw []byte) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	return append(json.RawMessage(nil), raw...)
}
