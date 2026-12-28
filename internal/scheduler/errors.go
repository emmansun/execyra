package scheduler

import (
	"errors"
	"fmt"
)

// Stable protocol error codes emitted by the scheduler services (design D3/D4).
const (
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
	CodeIdempotencyConflict       = "IDEMPOTENCY_CONFLICT"
	CodeTaskNotFound              = "TASK_NOT_FOUND"
	CodeTXConflictRetryExhausted  = "TX_CONFLICT_RETRY_EXHAUSTED"
	CodeInternal                  = "INTERNAL"
	CodeInvalidRequest            = "INVALID_REQUEST"
)

// Error is a scheduler domain error with a stable protocol code, HTTP status
// and optional structured details, so HTTP handlers can map it directly.
type Error struct {
	Code       string
	Message    string
	HTTPStatus int
	Details    map[string]any

	cause error
}

func (e *Error) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// NewError builds a scheduler domain error.
func NewError(httpStatus int, code, message string, details map[string]any) *Error {
	return &Error{Code: code, Message: message, HTTPStatus: httpStatus, Details: details}
}

// AsError extracts *Error from err, if any.
func AsError(err error) (*Error, bool) {
	var target *Error
	if errors.As(err, &target) {
		return target, true
	}
	return nil, false
}

// Cause returns the underlying failure for server-side logging only. It is
// never serialized into HTTP error responses.
func (e *Error) Cause() error {
	return e.cause
}

// InternalError wraps an unexpected failure as a 500 INTERNAL error without
// exposing the underlying cause to callers. The public message is fixed so
// SQL, constraint names, table names and internal identifiers never reach an
// HTTP response body; handlers log Cause separately.
func InternalError(cause error) *Error {
	// Details are intentionally omitted so secrets never leak through HTTP.
	return &Error{Code: CodeInternal, Message: "internal error", HTTPStatus: 500, cause: cause}
}
