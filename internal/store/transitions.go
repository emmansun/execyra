package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/task"
)

// Sentinel errors for the transition helpers. Callers distinguish these from
// database failures with errors.Is.
var (
	// ErrTaskCASConflict is returned when a Task CAS update matched no row
	// because the observed status/version no longer matches.
	ErrTaskCASConflict = errors.New("store: task CAS update matched no row")
	// ErrTaskNotFound is returned when a Task row does not exist.
	ErrTaskNotFound = errors.New("store: task not found")
	// ErrLeaseNotFound is returned when no active lease exists for the Task.
	ErrLeaseNotFound = errors.New("store: lease not found")
	// ErrAttemptNotFound is returned when an Attempt row does not exist.
	ErrAttemptNotFound = errors.New("store: attempt not found")
	// ErrAttemptAlreadyFinalized is returned when FinalizeAttempt targets an
	// Attempt that is no longer leased/running; its terminal data is preserved.
	ErrAttemptAlreadyFinalized = errors.New("store: attempt already finalized")
)

func wrapNoRows(err, sentinel error, format string, args ...any) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%s: %w", fmt.Sprintf(format, args...), sentinel)
	}
	return err
}

// TransitionTask performs the version-guarded Task status CAS
// (UPDATE ... WHERE id=$1 AND status=$expected AND version=$expected_version,
// version = version + 1). Illegal transitions fail before touching the
// database with *task.InvalidTransitionError.
//
// tasks.current_attempt_id is written in the same CAS UPDATE according to the
// target status mapping (design D1/D3): active targets (leased/running/
// cancelling) require a non-nil AttemptID and store it; non-active targets
// clear it to NULL. This keeps lease release, current_attempt_id clearing and
// the terminal/retry CAS atomic with the schema CHECK invariant.
//
// The caller MUST already hold the Task row lock (design D17) or be the only
// writer of the row; the CAS predicate is the final safety net. For a
// queued->leased transition the Attempt row must already exist because
// tasks.current_attempt_id references attempts(id).
func TransitionTask(ctx context.Context, db DBTX, params TransitionTaskParams) (Task, error) {
	if err := task.ValidateTransition(params.ExpectedStatus, params.NewStatus); err != nil {
		return Task{}, err
	}
	if params.ExpectedVersion < 1 {
		return Task{}, fmt.Errorf("TransitionTask: expected version %d must be >= 1", params.ExpectedVersion)
	}
	currentAttemptID, err := task.CurrentAttemptIDForStatus(params.NewStatus, params.AttemptID)
	if err != nil {
		return Task{}, fmt.Errorf("TransitionTask %s %s->%s: %w", params.TaskID, params.ExpectedStatus, params.NewStatus, err)
	}
	row, err := New(db).CASUpdateTaskStatus(ctx, CASUpdateTaskStatusParams{
		NewStatus:        string(params.NewStatus),
		CurrentAttemptID: currentAttemptID,
		ID:               params.TaskID,
		ExpectedStatus:   string(params.ExpectedStatus),
		ExpectedVersion:  params.ExpectedVersion,
	})
	if err != nil {
		return Task{}, wrapNoRows(err, ErrTaskCASConflict,
			"cas task %s %s->%s (expected version %d)", params.TaskID, params.ExpectedStatus, params.NewStatus, params.ExpectedVersion)
	}
	committed, err := task.ParseStatus(row.Status)
	if err != nil {
		return Task{}, fmt.Errorf("TransitionTask: task %s returned %w", params.TaskID, err)
	}
	if err := task.ValidateCurrentAttemptInvariant(committed, row.CurrentAttemptID); err != nil {
		return Task{}, fmt.Errorf("TransitionTask %s %s->%s: %w", params.TaskID, params.ExpectedStatus, params.NewStatus, err)
	}
	return row, nil
}

// TransitionTaskParams are the inputs for TransitionTask.
type TransitionTaskParams struct {
	TaskID          uuid.UUID
	ExpectedStatus  task.Status
	ExpectedVersion int64
	NewStatus       task.Status
	// AttemptID is required when NewStatus is active (leased/running/
	// cancelling) and is stored as current_attempt_id in the same CAS UPDATE.
	// It is ignored for non-active NewStatus (current_attempt_id becomes NULL).
	AttemptID uuid.UUID
}

// MarkTaskCancellingParams are the inputs for MarkTaskCancelling.
type MarkTaskCancellingParams struct {
	TaskID          uuid.UUID
	ExpectedStatus  task.Status
	ExpectedVersion int64
	// DecisionTime is the single sampled database decision_time (design D10)
	// stored as cancel_requested_at.
	DecisionTime time.Time
}

// MarkTaskCancelling CASes a leased/running Task to cancelling and records the
// cancellation intent timestamp (design D1/D10). It is NOT idempotent: an
// already cancelling Task is a no-op handled by the caller and must not rewrite
// cancel_requested_at.
func MarkTaskCancelling(ctx context.Context, db DBTX, params MarkTaskCancellingParams) (Task, error) {
	if params.DecisionTime.IsZero() {
		return Task{}, errors.New("MarkTaskCancelling: decision time must not be zero")
	}
	// Only leased/running have a cancelling edge in the state machine.
	if err := task.ValidateTransition(params.ExpectedStatus, task.StatusCancelling); err != nil {
		return Task{}, err
	}
	if params.ExpectedVersion < 1 {
		return Task{}, fmt.Errorf("MarkTaskCancelling: expected version %d must be >= 1", params.ExpectedVersion)
	}
	row, err := New(db).CASMarkTaskCancelling(ctx, CASMarkTaskCancellingParams{
		CancelRequestedAt: pgtype.Timestamptz{Time: params.DecisionTime, Valid: true},
		ID:                params.TaskID,
		ExpectedStatus:    string(params.ExpectedStatus),
		ExpectedVersion:   params.ExpectedVersion,
	})
	if err != nil {
		return Task{}, wrapNoRows(err, ErrTaskCASConflict,
			"mark task %s cancelling (expected status %s version %d)", params.TaskID, params.ExpectedStatus, params.ExpectedVersion)
	}
	return row, nil
}

// AllocateTaskSeq allocates the next per-task event sequence number by
// incrementing tasks.event_seq in place and returning the new value
// (design D13/D17). It MUST be called in a transaction that already holds the
// Task row lock; MAX(task_seq)+1 is forbidden.
func AllocateTaskSeq(ctx context.Context, db DBTX, taskID uuid.UUID) (int64, error) {
	seq, err := New(db).IncrementTaskEventSeq(ctx, taskID)
	if err != nil {
		return 0, wrapNoRows(err, ErrTaskNotFound, "allocate task_seq for task %s", taskID)
	}
	return seq, nil
}

// ReleaseLeaseParams are the inputs for ReleaseLeaseAndClearCurrentAttempt.
type ReleaseLeaseParams struct {
	TaskID          uuid.UUID
	ExpectedStatus  task.Status
	ExpectedVersion int64
	// NewStatus is the non-active Task status committed in the same CAS.
	NewStatus task.Status
}

// ReleaseLeaseAndClearCurrentAttempt deletes the Task's active lease row and
// CASes the Task to a non-active status with tasks.current_attempt_id cleared
// in one transaction (design D1/D3, task 3.5). It is used when an Attempt
// settles (Complete or Reconciler) so lease removal, current_attempt_id
// clearing and the status transition are atomic and satisfy the bidirectional
// tasks_current_attempt_status_check constraint.
//
// The helper locks the Task row itself (re-locking an already held row is
// harmless), requires an existing lease (no silent no-op) and requires
// NewStatus to be non-active. The returned Task carries the committed
// non-active status and NULL current_attempt_id; callers must roll the
// transaction back on error.
func ReleaseLeaseAndClearCurrentAttempt(ctx context.Context, db DBTX, params ReleaseLeaseParams) (Lease, Task, error) {
	if params.TaskID == uuid.Nil {
		return Lease{}, Task{}, errors.New("ReleaseLeaseAndClearCurrentAttempt: task id is required")
	}
	if err := task.ValidateTransition(params.ExpectedStatus, params.NewStatus); err != nil {
		return Lease{}, Task{}, err
	}
	if params.NewStatus.Active() {
		return Lease{}, Task{}, fmt.Errorf("ReleaseLeaseAndClearCurrentAttempt: new status %q must be non-active", params.NewStatus)
	}
	if params.ExpectedVersion < 1 {
		return Lease{}, Task{}, fmt.Errorf("ReleaseLeaseAndClearCurrentAttempt: expected version %d must be >= 1", params.ExpectedVersion)
	}
	q := New(db)
	if _, err := q.LockTaskByID(ctx, params.TaskID); err != nil {
		return Lease{}, Task{}, wrapNoRows(err, ErrTaskNotFound, "lock task %s for lease release", params.TaskID)
	}
	lease, err := q.DeleteLeaseByTaskID(ctx, params.TaskID)
	if err != nil {
		return Lease{}, Task{}, wrapNoRows(err, ErrLeaseNotFound, "delete lease for task %s", params.TaskID)
	}
	row, err := TransitionTask(ctx, db, TransitionTaskParams{
		TaskID:          params.TaskID,
		ExpectedStatus:  params.ExpectedStatus,
		ExpectedVersion: params.ExpectedVersion,
		NewStatus:       params.NewStatus,
	})
	if err != nil {
		return Lease{}, Task{}, err
	}
	return lease, row, nil
}

// ReleaseTaskOutcomeParams are the inputs for ReleaseTaskOutcome.
type ReleaseTaskOutcomeParams struct {
	TaskID            uuid.UUID
	ExpectedStatus    task.Status
	ExpectedVersion   int64
	ExpectedAttemptID uuid.UUID
	// NewStatus is the non-active Task status committed in the same CAS.
	NewStatus task.Status
	// ErrorCode is recorded on tasks.error_code; empty leaves it NULL.
	ErrorCode string
	// NextRunAt is only applied when non-nil (Complete/Reconciler retry_wait).
	NextRunAt *time.Time
	// CancelIntent allows an active Task carrying a committed cancellation
	// intent (cancelling, or cancel_requested_at set) to resolve directly to
	// cancelled/failed during Complete cancellation confirmation. Without
	// CancelIntent the base state machine transitions are enforced unchanged.
	CancelIntent bool
}

// ReleaseTaskOutcome atomically releases the Task's current attempt: it CASes
// the Task to a non-active status, clears current_attempt_id, optionally
// records error_code and next_run_at, and increments version. The CAS predicate
// includes current_attempt_id so a stale Attempt can never release a Task now
// owned by another Attempt. Callers MUST already hold the Task row lock
// (design D17) and MUST delete the lease row in the same transaction.
func ReleaseTaskOutcome(ctx context.Context, db DBTX, params ReleaseTaskOutcomeParams) (Task, error) {
	if params.TaskID == uuid.Nil {
		return Task{}, errors.New("ReleaseTaskOutcome: task id is required")
	}
	if params.ExpectedAttemptID == uuid.Nil {
		return Task{}, errors.New("ReleaseTaskOutcome: expected attempt id is required")
	}
	if !params.ExpectedStatus.Valid() {
		return Task{}, fmt.Errorf("ReleaseTaskOutcome: invalid expected status %q", params.ExpectedStatus)
	}
	if !params.NewStatus.Valid() {
		return Task{}, fmt.Errorf("ReleaseTaskOutcome: invalid new status %q", params.NewStatus)
	}
	if params.NewStatus.Active() {
		return Task{}, fmt.Errorf("ReleaseTaskOutcome: new status %q must be non-active", params.NewStatus)
	}
	if params.ExpectedVersion < 1 {
		return Task{}, fmt.Errorf("ReleaseTaskOutcome: expected version %d must be >= 1", params.ExpectedVersion)
	}
	cancelResolution := params.CancelIntent && params.ExpectedStatus.Active() &&
		(params.NewStatus == task.StatusCancelled || params.NewStatus == task.StatusFailed)
	if !cancelResolution {
		if err := task.ValidateTransition(params.ExpectedStatus, params.NewStatus); err != nil {
			return Task{}, err
		}
	}
	var errorCode pgtype.Text
	if params.ErrorCode != "" {
		errorCode = pgtype.Text{String: params.ErrorCode, Valid: true}
	}
	var nextRunAt pgtype.Timestamptz
	if params.NextRunAt != nil {
		if params.NextRunAt.IsZero() {
			return Task{}, errors.New("ReleaseTaskOutcome: next_run_at must not be zero")
		}
		nextRunAt = pgtype.Timestamptz{Time: *params.NextRunAt, Valid: true}
	}
	row, err := New(db).CASReleaseTask(ctx, CASReleaseTaskParams{
		NewStatus:         string(params.NewStatus),
		ErrorCode:         errorCode,
		NextRunAt:         nextRunAt,
		ID:                params.TaskID,
		ExpectedStatus:    string(params.ExpectedStatus),
		ExpectedVersion:   params.ExpectedVersion,
		ExpectedAttemptID: uuid.NullUUID{UUID: params.ExpectedAttemptID, Valid: true},
	})
	if err != nil {
		return Task{}, wrapNoRows(err, ErrTaskCASConflict,
			"release task %s %s->%s (expected version %d, attempt %s)",
			params.TaskID, params.ExpectedStatus, params.NewStatus, params.ExpectedVersion, params.ExpectedAttemptID)
	}
	committed, err := task.ParseStatus(row.Status)
	if err != nil {
		return Task{}, fmt.Errorf("ReleaseTaskOutcome: task %s returned %w", params.TaskID, err)
	}
	if err := task.ValidateCurrentAttemptInvariant(committed, row.CurrentAttemptID); err != nil {
		return Task{}, fmt.Errorf("ReleaseTaskOutcome %s %s->%s: %w", params.TaskID, params.ExpectedStatus, params.NewStatus, err)
	}
	return row, nil
}

// FinalizeAttemptInput are the inputs for FinalizeAttempt.
type FinalizeAttemptInput struct {
	AttemptID              uuid.UUID
	Status                 task.AttemptStatus
	FinishedAt             time.Time
	ExitCode               *int32
	ErrorCode              string
	TerminationResult      task.TerminationResult
	TerminationConfirmed   bool
	ExecutionCleanupStatus task.CleanupStatus
	// ResultFingerprint is SHA-256(canonical Complete result) from
	// task.ResultFingerprint. It is nil for non-Complete terminal states such
	// as a Reconciler lease_expired recovery.
	ResultFingerprint []byte
	// CommittedTaskStatus is the Task status committed by Complete for
	// idempotent replay; empty for non-Complete terminal states.
	CommittedTaskStatus task.Status
}

// FinalizeAttempt persists the terminal Attempt state decided by Complete or
// the Reconciler (tasks 3.3). It validates the terminal shape before writing,
// maps a missing Attempt to ErrAttemptNotFound and refuses to overwrite an
// Attempt that is already terminal (ErrAttemptAlreadyFinalized; existing data
// is preserved). Ownership/CAS checks are the caller's responsibility under the
// D17 lock order.
func FinalizeAttempt(ctx context.Context, db DBTX, in FinalizeAttemptInput) (Attempt, error) {
	if in.AttemptID == uuid.Nil {
		return Attempt{}, errors.New("FinalizeAttempt: attempt id is required")
	}
	if !in.Status.Valid() || !in.Status.Terminal() {
		return Attempt{}, fmt.Errorf("FinalizeAttempt: status %q must be a terminal attempt status", in.Status)
	}
	if in.FinishedAt.IsZero() {
		return Attempt{}, errors.New("FinalizeAttempt: finished_at must not be zero")
	}
	if !in.ExecutionCleanupStatus.Valid() {
		return Attempt{}, fmt.Errorf("FinalizeAttempt: invalid execution_cleanup_status %q", in.ExecutionCleanupStatus)
	}
	if in.TerminationResult.Present() && !in.TerminationResult.Valid() {
		return Attempt{}, fmt.Errorf("FinalizeAttempt: invalid termination_result %q", in.TerminationResult)
	}
	switch in.CommittedTaskStatus {
	case "", task.StatusSucceeded, task.StatusFailed, task.StatusCancelled, task.StatusRetryWait:
	default:
		return Attempt{}, fmt.Errorf("FinalizeAttempt: invalid committed_task_status %q", in.CommittedTaskStatus)
	}
	if len(in.ResultFingerprint) != 0 && len(in.ResultFingerprint) != sha256.Size {
		return Attempt{}, fmt.Errorf("FinalizeAttempt: result_fingerprint length %d, want 0 or %d", len(in.ResultFingerprint), sha256.Size)
	}

	var exitCode pgtype.Int4
	if in.ExitCode != nil {
		exitCode = pgtype.Int4{Int32: *in.ExitCode, Valid: true}
	}
	var errorCode pgtype.Text
	if in.ErrorCode != "" {
		errorCode = pgtype.Text{String: in.ErrorCode, Valid: true}
	}
	var terminationResult pgtype.Text
	if in.TerminationResult.Present() {
		terminationResult = pgtype.Text{String: string(in.TerminationResult), Valid: true}
	}
	var committed pgtype.Text
	if in.CommittedTaskStatus != "" {
		committed = pgtype.Text{String: string(in.CommittedTaskStatus), Valid: true}
	}

	row, err := New(db).FinalizeAttempt(ctx, FinalizeAttemptParams{
		Status:                 string(in.Status),
		FinishedAt:             pgtype.Timestamptz{Time: in.FinishedAt, Valid: true},
		ExitCode:               exitCode,
		ErrorCode:              errorCode,
		TerminationResult:      terminationResult,
		TerminationConfirmed:   in.TerminationConfirmed,
		ExecutionCleanupStatus: string(in.ExecutionCleanupStatus),
		ResultFingerprint:      in.ResultFingerprint,
		CommittedTaskStatus:    committed,
		ID:                     in.AttemptID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			if _, getErr := New(db).GetAttemptByID(ctx, in.AttemptID); getErr != nil {
				return Attempt{}, wrapNoRows(getErr, ErrAttemptNotFound, "finalize attempt %s", in.AttemptID)
			}
			return Attempt{}, fmt.Errorf("finalize attempt %s: %w", in.AttemptID, ErrAttemptAlreadyFinalized)
		}
		return Attempt{}, fmt.Errorf("finalize attempt %s: %w", in.AttemptID, err)
	}
	return row, nil
}
