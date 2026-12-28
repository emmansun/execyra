package task

import (
	"errors"
	"fmt"
	"time"
)

// Outcome is the outcome reported by a Daemon in a Complete request.
type Outcome string

const (
	OutcomeSucceeded Outcome = "succeeded"
	OutcomeFailed    Outcome = "failed"
	OutcomeCancelled Outcome = "cancelled"
)

// Valid reports whether o is a supported Complete outcome.
func (o Outcome) Valid() bool {
	switch o {
	case OutcomeSucceeded, OutcomeFailed, OutcomeCancelled:
		return true
	default:
		return false
	}
}

// TerminationResult describes how execution was terminated during cancellation
// and is required on Complete when the Task has a cancellation intent.
type TerminationResult string

const (
	TerminationGraceful      TerminationResult = "graceful"
	TerminationForced        TerminationResult = "forced"
	TerminationAlreadyExited TerminationResult = "already_exited"
	TerminationKillFailed    TerminationResult = "kill_failed"
)

// Valid reports whether r is one of the four supported termination results.
func (r TerminationResult) Valid() bool {
	switch r {
	case TerminationGraceful, TerminationForced, TerminationAlreadyExited, TerminationKillFailed:
		return true
	default:
		return false
	}
}

// Present reports whether a termination result was supplied.
func (r TerminationResult) Present() bool { return r != "" }

// CleanupStatus is the execution cleanup status persisted on attempts
// (attempts.execution_cleanup_status, design D8). It is independent of Task
// terminal status.
type CleanupStatus string

const (
	CleanupNotRequired CleanupStatus = "not_required"
	CleanupConfirmed   CleanupStatus = "confirmed"
	CleanupUnknown     CleanupStatus = "unknown"
	CleanupFailed      CleanupStatus = "failed"
)

// Valid reports whether c is a valid execution cleanup status.
func (c CleanupStatus) Valid() bool {
	switch c {
	case CleanupNotRequired, CleanupConfirmed, CleanupUnknown, CleanupFailed:
		return true
	default:
		return false
	}
}

// Attempt error codes defined by the design (lowercase snake_case values stored
// in tasks.error_code / attempts.error_code).
const (
	ErrorCodeKillFailed        = "kill_failed"
	ErrorCodeCancelUnconfirmed = "cancel_unconfirmed"
	ErrorCodeLeaseExpired      = "lease_expired"
)

// Stable protocol error codes for adjudication failures (uppercase, design D11).
const (
	CodeTerminationResultRequired = "TERMINATION_RESULT_REQUIRED"
	CodeInvalidTerminationResult  = "INVALID_TERMINATION_RESULT"
	CodeInvalidOutcome            = "INVALID_OUTCOME"
)

// AdjudicationError is a domain error with a stable protocol code and HTTP
// status so API handlers can map it without reinterpreting messages.
type AdjudicationError struct {
	Code       string
	Message    string
	HTTPStatus int
}

func (e *AdjudicationError) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

var (
	// ErrTerminationResultRequired is returned when Complete targets a Task
	// with a cancellation intent but does not carry termination_result (422).
	ErrTerminationResultRequired = &AdjudicationError{
		Code:       CodeTerminationResultRequired,
		Message:    "termination_result is required when completing an attempt with a cancellation intent",
		HTTPStatus: 422,
	}
	// ErrInvalidTerminationResult is returned for unknown termination_result values.
	ErrInvalidTerminationResult = &AdjudicationError{
		Code:       CodeInvalidTerminationResult,
		Message:    "termination_result must be one of graceful, forced, already_exited, kill_failed",
		HTTPStatus: 422,
	}
	// ErrInvalidOutcome is returned for unknown Complete outcome values.
	ErrInvalidOutcome = &AdjudicationError{
		Code:       CodeInvalidOutcome,
		Message:    "outcome must be one of succeeded, failed, cancelled",
		HTTPStatus: 422,
	}
)

// AsAdjudicationError extracts *AdjudicationError from err, if any.
func AsAdjudicationError(err error) (*AdjudicationError, bool) {
	var target *AdjudicationError
	if errors.As(err, &target) {
		return target, true
	}
	return nil, false
}

// CancelMode describes the deterministic action of the cancellation matrix
// (design D1) for a Task in a given status.
type CancelMode string

const (
	// CancelModeDirect cancels queued/retry_wait immediately (HTTP 200).
	CancelModeDirect CancelMode = "direct"
	// CancelModeRequest records cancellation intent on leased/running and CASes
	// the Task to cancelling (HTTP 202).
	CancelModeRequest CancelMode = "request"
	// CancelModeNoop is the idempotent no-op for an already cancelling Task (HTTP 202).
	CancelModeNoop CancelMode = "noop"
	// CancelModeTerminal leaves a terminal Task unchanged (HTTP 200 snapshot).
	CancelModeTerminal CancelMode = "terminal"
)

// CancelPlan is the pure result of applying the cancellation matrix.
type CancelPlan struct {
	Mode              CancelMode
	HTTPStatus        int
	NextStatus        Status    // empty when the Task status must not be written
	CancelRequestedAt time.Time // only set for CancelModeRequest
}

// CancellationIntent is the transition produced by MarkCancelling: Task moves
// to cancelling with cancel_requested_at set to the sampled decision_time.
type CancellationIntent struct {
	NextStatus        Status
	CancelRequestedAt time.Time
}

// PlanCancel computes the cancellation matrix action for current. decisionTime
// MUST be a single database `clock_timestamp()` sample taken after the Task row
// lock is acquired (design D10) and is stored as cancel_requested_at for the
// lease/running → cancelling transition. Terminal Tasks are unchanged; an
// already cancelling Task is an idempotent no-op that must not rewrite
// cancel_requested_at.
func PlanCancel(current Status, decisionTime time.Time) (CancelPlan, error) {
	switch current {
	case StatusQueued, StatusRetryWait:
		return CancelPlan{
			Mode:       CancelModeDirect,
			HTTPStatus: 200,
			NextStatus: StatusCancelled,
		}, nil
	case StatusLeased, StatusRunning:
		if decisionTime.IsZero() {
			return CancelPlan{}, fmt.Errorf("plan cancel for %s: decision_time must not be zero", current)
		}
		intent := MarkCancelling(decisionTime)
		return CancelPlan{
			Mode:              CancelModeRequest,
			HTTPStatus:        202,
			NextStatus:        intent.NextStatus,
			CancelRequestedAt: intent.CancelRequestedAt,
		}, nil
	case StatusCancelling:
		return CancelPlan{
			Mode:       CancelModeNoop,
			HTTPStatus: 202,
		}, nil
	case StatusSucceeded, StatusFailed, StatusCancelled:
		return CancelPlan{
			Mode:       CancelModeTerminal,
			HTTPStatus: 200,
		}, nil
	default:
		return CancelPlan{}, &InvalidTransitionError{
			Entity: "cancel",
			From:   string(current),
			Detail: "unknown task status",
		}
	}
}

// MarkCancelling returns the cancellation-intent transition used for a
// leased/running Task: next status cancelling with cancel_requested_at set to
// decisionTime. Callers MUST pass a single sampled database decision_time (D10)
// and execute it as a CAS update inside the Task row lock.
func MarkCancelling(decisionTime time.Time) CancellationIntent {
	return CancellationIntent{
		NextStatus:        StatusCancelling,
		CancelRequestedAt: decisionTime,
	}
}

// CompleteInput is the reported completion of an Attempt.
type CompleteInput struct {
	Outcome           Outcome
	ErrorCode         string
	ExitCode          *int32
	TerminationResult TerminationResult
}

// CompleteAdjudication is the server-side decision for a Complete request.
// It is the authoritative mapping persisted to Attempt and Task columns.
type CompleteAdjudication struct {
	TaskStatus             Status
	AttemptStatus          AttemptStatus
	ErrorCode              string
	TerminationConfirmed   bool
	ExecutionCleanupStatus CleanupStatus
	// CommittedTaskStatus is persisted as attempts.committed_task_status for
	// idempotent Complete replay (design D11).
	CommittedTaskStatus Status
	// QuarantineDaemon instructs the caller to set daemons.status='quarantined'
	// in the same transaction (kill_failed, design D8).
	QuarantineDaemon bool
}

// AdjudicateCancelComplete applies the cancellation-intent Complete decision
// table (design D1/D8): once cancellation intent is committed, the reported
// outcome never overrides it and termination_result decides the final state.
//
//   - graceful/forced: Task/Attempt cancelled, termination_confirmed=true,
//     execution_cleanup_status='confirmed'
//   - already_exited: Task/Attempt cancelled, termination_confirmed=true,
//     execution_cleanup_status='not_required'
//   - kill_failed: Task/Attempt failed(error_code=kill_failed),
//     termination_confirmed=false, execution_cleanup_status='failed', and the
//     Daemon must be quarantined
//   - missing termination_result: ErrTerminationResultRequired (422)
func AdjudicateCancelComplete(in CompleteInput) (CompleteAdjudication, error) {
	if !in.Outcome.Valid() {
		return CompleteAdjudication{}, ErrInvalidOutcome
	}
	switch in.TerminationResult {
	case "":
		return CompleteAdjudication{}, ErrTerminationResultRequired
	case TerminationGraceful, TerminationForced:
		return CompleteAdjudication{
			TaskStatus:             StatusCancelled,
			AttemptStatus:          AttemptCancelled,
			TerminationConfirmed:   true,
			ExecutionCleanupStatus: CleanupConfirmed,
			CommittedTaskStatus:    StatusCancelled,
		}, nil
	case TerminationAlreadyExited:
		return CompleteAdjudication{
			TaskStatus:             StatusCancelled,
			AttemptStatus:          AttemptCancelled,
			TerminationConfirmed:   true,
			ExecutionCleanupStatus: CleanupNotRequired,
			CommittedTaskStatus:    StatusCancelled,
		}, nil
	case TerminationKillFailed:
		return CompleteAdjudication{
			TaskStatus:             StatusFailed,
			AttemptStatus:          AttemptFailed,
			ErrorCode:              ErrorCodeKillFailed,
			TerminationConfirmed:   false,
			ExecutionCleanupStatus: CleanupFailed,
			CommittedTaskStatus:    StatusFailed,
			QuarantineDaemon:       true,
		}, nil
	default:
		return CompleteAdjudication{}, ErrInvalidTerminationResult
	}
}
