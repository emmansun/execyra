package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
)

// CompleteRequest is the authenticated input for Complete. DaemonID is
// derived from the authenticated daemon credential.
type CompleteRequest struct {
	AttemptID         uuid.UUID
	DaemonID          string
	IncarnationID     uuid.UUID
	Epoch             int64
	Token             string
	Outcome           task.Outcome
	ErrorCode         string
	ExitCode          *int32
	TerminationResult task.TerminationResult
}

// CompletionEnvelope is the committed result envelope returned by Complete
// (design D11). An identical retried Complete returns the original envelope
// rebuilt from the finalized Attempt row with IdempotentReplay=true and
// CurrentTaskStatus as a live reference only.
type CompletionEnvelope struct {
	AttemptID              string             `json:"attempt_id"`
	CompletionAccepted     bool               `json:"completion_accepted"`
	IdempotentReplay       bool               `json:"idempotent_replay"`
	CommittedOutcome       task.Outcome       `json:"committed_outcome"`
	CommittedTaskStatus    task.Status        `json:"committed_task_status"`
	AttemptStatus          task.AttemptStatus `json:"attempt_status"`
	ErrorCode              string             `json:"error_code,omitempty"`
	ExitCode               *int32             `json:"exit_code,omitempty"`
	TerminationResult      string             `json:"termination_result,omitempty"`
	TerminationConfirmed   bool               `json:"termination_confirmed"`
	ExecutionCleanupStatus task.CleanupStatus `json:"execution_cleanup_status"`
	ResultFingerprint      []byte             `json:"result_fingerprint"`
	FinishedAt             time.Time          `json:"finished_at"`
	CurrentTaskStatus      task.Status        `json:"current_task_status"`
}

// CompleteService implements the Complete transaction, cancellation-adjusted
// adjudication and the idempotent replay matrix (design D1/D4/D5/D8/D11,
// task 5.5).
type CompleteService struct {
	DB    store.Beginner
	Retry TxRetryOptions
	// DisableRetryOnProcessExit turns off retry scheduling for the
	// process_exit error code. The zero value keeps the D16 default (retry
	// process_exit enabled); wire it from !cfg.RetryOnProcessExit.
	DisableRetryOnProcessExit bool
	Jitter                    task.JitterSource
}

func (s *CompleteService) jitterSource() task.JitterSource {
	if s.Jitter != nil {
		return s.Jitter
	}
	return task.NewSeededJitter(time.Now().UnixNano())
}

// Complete finalizes an active Attempt or replays an identical previously
// committed result. The active path follows the D17 lock order
// (Task -> Attempt -> Lease -> Quota ASC -> Daemon), re-verifies the Daemon
// incarnation under the Daemon row lock, samples decision_time once after all
// lock waits, verifies active ownership, adjudicates the outcome (honouring a
// committed cancellation intent), persists result_fingerprint and
// committed_task_status, deletes the lease, releases quotas exactly once,
// releases the Task with current_attempt_id = NULL, quarantines the Daemon on
// kill_failed and appends the audit event.
func (s *CompleteService) Complete(ctx context.Context, req CompleteRequest) (*CompletionEnvelope, error) {
	if s.DB == nil {
		return nil, InternalError(errors.New("complete service is not configured"))
	}
	control := attemptControlRequest{
		AttemptID:     req.AttemptID,
		DaemonID:      req.DaemonID,
		IncarnationID: req.IncarnationID,
		Epoch:         req.Epoch,
		Token:         req.Token,
	}
	if err := control.validate(); err != nil {
		return nil, err
	}
	if !req.Outcome.Valid() {
		return nil, NewError(422, CodeInvalidOutcome, task.ErrInvalidOutcome.Message, nil)
	}
	if req.TerminationResult.Present() && !req.TerminationResult.Valid() {
		return nil, NewError(422, CodeInvalidTerminationResult, task.ErrInvalidTerminationResult.Message, nil)
	}
	taskID, err := loadAttemptTaskID(ctx, s.DB, req.AttemptID)
	if err != nil {
		return nil, err
	}

	var envelope *CompletionEnvelope
	err = RunTxWithRetry(ctx, s.DB, s.Retry, func(tx pgx.Tx) error {
		q := store.New(tx)
		la, err := lockTaskAttemptLease(ctx, q, taskID, req.AttemptID)
		if err != nil {
			return err
		}
		if la.AttemptStatus.Terminal() {
			env, err := replayTerminalComplete(ctx, q, la, control, req)
			if err != nil {
				return err
			}
			envelope = env
			return nil
		}
		env, err := s.completeActive(ctx, tx, q, la, control, req)
		if err != nil {
			return err
		}
		envelope = env
		return nil
	})
	if err != nil {
		return nil, err
	}
	return envelope, nil
}

// replayTerminalComplete handles Complete targeting a finalized Attempt
// (design D11): the Daemon row lock verifies incarnation/status first
// (STALE_INCARNATION / DAEMON_QUARANTINED), then attempt identity, epoch and
// token credentials (STALE_LEASE). A terminal state without a persisted
// result_fingerprint (e.g. Reconciler lease_expired) is STALE_LEASE; only a
// matching fingerprint replays the original envelope with no writes or events.
func replayTerminalComplete(ctx context.Context, q *store.Queries, la lockedAttempt, control attemptControlRequest, req CompleteRequest) (*CompletionEnvelope, error) {
	if _, err := lockControlledDaemon(ctx, q, req.DaemonID, req.IncarnationID); err != nil {
		return nil, err
	}
	if err := verifyTerminalReplayCredentials(la.Attempt, control); err != nil {
		return nil, err
	}
	attempt := la.Attempt
	if len(attempt.ResultFingerprint) == 0 {
		return nil, staleLeaseError(req.AttemptID, la.Task.ID, "attempt was finalized without a completion result")
	}
	computed := task.ResultFingerprint(task.ResultFingerprintInput{
		Outcome:           req.Outcome,
		ErrorCode:         req.ErrorCode,
		ExitCode:          req.ExitCode,
		TerminationResult: req.TerminationResult,
	})
	if !task.SameResultFingerprint(attempt.ResultFingerprint, computed) {
		return nil, NewError(409, CodeAlreadyFinalized,
			"attempt was already finalized with a different completion result", nil)
	}
	if !attempt.CommittedTaskStatus.Valid {
		return nil, InternalError(fmt.Errorf("finalized attempt %s is missing committed_task_status", attempt.ID))
	}
	committedTaskStatus, err := task.ParseStatus(attempt.CommittedTaskStatus.String)
	if err != nil {
		return nil, InternalError(fmt.Errorf("attempt %s: %w", attempt.ID, err))
	}
	if !attempt.FinishedAt.Valid {
		return nil, InternalError(fmt.Errorf("finalized attempt %s is missing finished_at", attempt.ID))
	}
	errorCode := ""
	if attempt.ErrorCode.Valid {
		errorCode = attempt.ErrorCode.String
	}
	terminationResult := ""
	if attempt.TerminationResult.Valid {
		terminationResult = attempt.TerminationResult.String
	}
	return &CompletionEnvelope{
		AttemptID:              attempt.ID.String(),
		CompletionAccepted:     true,
		IdempotentReplay:       true,
		CommittedOutcome:       req.Outcome,
		CommittedTaskStatus:    committedTaskStatus,
		AttemptStatus:          la.AttemptStatus,
		ErrorCode:              errorCode,
		ExitCode:               cloneInt32(attempt.ExitCode.Int32, attempt.ExitCode.Valid),
		TerminationResult:      terminationResult,
		TerminationConfirmed:   attempt.TerminationConfirmed,
		ExecutionCleanupStatus: task.CleanupStatus(attempt.ExecutionCleanupStatus),
		ResultFingerprint:      append([]byte(nil), attempt.ResultFingerprint...),
		FinishedAt:             attempt.FinishedAt.Time,
		CurrentTaskStatus:      la.TaskStatus,
	}, nil
}

// completeActive finalizes an active Attempt inside tx. The caller already
// holds the Task, Attempt and Lease row locks.
func (s *CompleteService) completeActive(ctx context.Context, tx pgx.Tx, q *store.Queries, la lockedAttempt, control attemptControlRequest, req CompleteRequest) (*CompletionEnvelope, error) {
	// Quota rows are locked in ascending scope_key order between the Lease and
	// Daemon locks (design D17) following the isolated scope snapshot.
	reservations, err := q.ListQuotaReservationsByAttemptID(ctx, la.Attempt.ID)
	if err != nil {
		return nil, fmt.Errorf("list quota reservations for attempt %s: %w", la.Attempt.ID, err)
	}
	if len(reservations) > 0 {
		scopeKeys := make([]string, 0, len(reservations))
		for _, reservation := range reservations {
			scopeKeys = append(scopeKeys, reservation.ScopeKey)
		}
		if _, err := q.LockQuotasByScopeKeys(ctx, scopeKeys); err != nil {
			return nil, fmt.Errorf("lock quotas for attempt %s: %w", la.Attempt.ID, err)
		}
	}
	if _, err := lockControlledDaemon(ctx, q, req.DaemonID, req.IncarnationID); err != nil {
		return nil, err
	}
	decisionTime, err := sampleDecisionTime(ctx, q)
	if err != nil {
		return nil, err
	}
	cancelIntent, err := verifyActiveOwnership(la, control, decisionTime)
	if err != nil {
		return nil, err
	}

	fromStatus := la.TaskStatus
	if cancelIntent {
		fromStatus = task.StatusCancelling
	}

	var (
		adj            task.CompleteAdjudication
		backoff        task.RetryBackoff
		nextRunAt      *time.Time
		retryExhausted bool
	)
	if cancelIntent {
		// Once cancellation intent is committed the reported outcome never
		// overrides it; termination_result decides the final state (D1/D8).
		if !task.AttemptAllows(task.OperationComplete, la.AttemptStatus, true) {
			return nil, staleLeaseError(req.AttemptID, la.Task.ID, "attempt status does not allow complete")
		}
		decided, err := task.AdjudicateCancelComplete(task.CompleteInput{
			Outcome:           req.Outcome,
			ErrorCode:         req.ErrorCode,
			ExitCode:          req.ExitCode,
			TerminationResult: req.TerminationResult,
		})
		if err != nil {
			if adjErr, ok := task.AsAdjudicationError(err); ok {
				return nil, NewError(adjErr.HTTPStatus, adjErr.Code, adjErr.Message, nil)
			}
			return nil, err
		}
		adj = decided
	} else {
		if !task.AttemptAllows(task.OperationComplete, la.AttemptStatus, false) {
			return nil, staleLeaseError(req.AttemptID, la.Task.ID, "attempt status does not allow complete")
		}
		cleanup := task.CleanupConfirmed
		if !la.Attempt.StartedAt.Valid {
			cleanup = task.CleanupNotRequired
		}
		killFailed := req.TerminationResult == task.TerminationKillFailed ||
			(req.Outcome == task.OutcomeFailed && strings.TrimSpace(req.ErrorCode) == task.ErrorCodeKillFailed)
		switch {
		case killFailed:
			adj = task.CompleteAdjudication{
				TaskStatus:             task.StatusFailed,
				AttemptStatus:          task.AttemptFailed,
				ErrorCode:              task.ErrorCodeKillFailed,
				TerminationConfirmed:   false,
				ExecutionCleanupStatus: task.CleanupFailed,
				CommittedTaskStatus:    task.StatusFailed,
				QuarantineDaemon:       true,
			}
		case req.Outcome == task.OutcomeSucceeded:
			adj = task.CompleteAdjudication{
				TaskStatus:             task.StatusSucceeded,
				AttemptStatus:          task.AttemptSucceeded,
				TerminationConfirmed:   true,
				ExecutionCleanupStatus: cleanup,
				CommittedTaskStatus:    task.StatusSucceeded,
			}
		case req.Outcome == task.OutcomeCancelled:
			// A cancelled outcome without cancellation intent is a protocol
			// conflict: the Task fails (never cancelled) with the reported error
			// code or the default "cancelled".
			code := strings.TrimSpace(req.ErrorCode)
			if code == "" {
				code = task.ErrorCodeCancelled
			}
			adj = task.CompleteAdjudication{
				TaskStatus:             task.StatusFailed,
				AttemptStatus:          task.AttemptFailed,
				ErrorCode:              code,
				TerminationConfirmed:   true,
				ExecutionCleanupStatus: cleanup,
				CommittedTaskStatus:    task.StatusFailed,
			}
		default: // failed
			if strings.TrimSpace(req.ErrorCode) == "" {
				return nil, NewError(422, CodeInvalidRequest, "error_code is required when outcome is failed", nil)
			}
			decision := task.DecideFailure(req.ErrorCode, la.Attempt.AttemptNo, la.Task.MaxAttempts, !s.DisableRetryOnProcessExit)
			if decision.Retry {
				b, err := task.ComputeRetryBackoff(la.Attempt.AttemptNo, decisionTime, s.jitterSource())
				if err != nil {
					return nil, InternalError(fmt.Errorf("compute retry backoff for attempt %s: %w", la.Attempt.ID, err))
				}
				backoff = b
				next := b.NextRunAt
				nextRunAt = &next
				adj = task.CompleteAdjudication{
					TaskStatus:             task.StatusRetryWait,
					AttemptStatus:          task.AttemptFailed,
					ErrorCode:              req.ErrorCode,
					TerminationConfirmed:   true,
					ExecutionCleanupStatus: cleanup,
					CommittedTaskStatus:    task.StatusRetryWait,
				}
			} else {
				retryExhausted = decision.RetryExhausted
				adj = task.CompleteAdjudication{
					TaskStatus:             task.StatusFailed,
					AttemptStatus:          task.AttemptFailed,
					ErrorCode:              req.ErrorCode,
					TerminationConfirmed:   true,
					ExecutionCleanupStatus: cleanup,
					CommittedTaskStatus:    task.StatusFailed,
				}
			}
		}
	}

	fingerprint := task.ResultFingerprint(task.ResultFingerprintInput{
		Outcome:           req.Outcome,
		ErrorCode:         req.ErrorCode,
		ExitCode:          req.ExitCode,
		TerminationResult: req.TerminationResult,
	})
	if _, err := store.FinalizeAttempt(ctx, tx, store.FinalizeAttemptInput{
		AttemptID:              la.Attempt.ID,
		Status:                 adj.AttemptStatus,
		FinishedAt:             decisionTime,
		ExitCode:               req.ExitCode,
		ErrorCode:              adj.ErrorCode,
		TerminationResult:      req.TerminationResult,
		TerminationConfirmed:   adj.TerminationConfirmed,
		ExecutionCleanupStatus: adj.ExecutionCleanupStatus,
		ResultFingerprint:      fingerprint,
		CommittedTaskStatus:    adj.CommittedTaskStatus,
	}); err != nil {
		return nil, fmt.Errorf("finalize attempt %s: %w", la.Attempt.ID, err)
	}
	if _, err := store.ReleaseQuotas(ctx, tx, la.Attempt.ID); err != nil {
		return nil, err
	}
	if _, err := q.DeleteLeaseByTaskID(ctx, la.Task.ID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, staleLeaseError(req.AttemptID, la.Task.ID, "lease not found")
		}
		return nil, fmt.Errorf("delete lease for task %s: %w", la.Task.ID, err)
	}
	committedTask, err := store.ReleaseTaskOutcome(ctx, tx, store.ReleaseTaskOutcomeParams{
		TaskID:            la.Task.ID,
		ExpectedStatus:    la.TaskStatus,
		ExpectedVersion:   la.Task.Version,
		ExpectedAttemptID: la.Attempt.ID,
		NewStatus:         adj.TaskStatus,
		ErrorCode:         adj.ErrorCode,
		NextRunAt:         nextRunAt,
		CancelIntent:      cancelIntent,
	})
	if err != nil {
		return nil, fmt.Errorf("release task %s %s->%s: %w", la.Task.ID, la.TaskStatus, adj.TaskStatus, err)
	}
	currentTaskStatus, err := task.ParseStatus(committedTask.Status)
	if err != nil {
		return nil, InternalError(fmt.Errorf("task %s: %w", la.Task.ID, err))
	}
	if adj.QuarantineDaemon {
		if _, err := q.UpdateDaemonStatus(ctx, store.UpdateDaemonStatusParams{
			ID:     req.DaemonID,
			Status: "quarantined",
		}); err != nil {
			return nil, fmt.Errorf("quarantine daemon %q: %w", req.DaemonID, err)
		}
	}
	if err := appendCompleteEvent(ctx, tx, la, req, adj, fromStatus, decisionTime, backoff, retryExhausted); err != nil {
		return nil, err
	}
	return &CompletionEnvelope{
		AttemptID:              la.Attempt.ID.String(),
		CompletionAccepted:     true,
		IdempotentReplay:       false,
		CommittedOutcome:       req.Outcome,
		CommittedTaskStatus:    adj.TaskStatus,
		AttemptStatus:          adj.AttemptStatus,
		ErrorCode:              adj.ErrorCode,
		ExitCode:               cloneInt32Ptr(req.ExitCode),
		TerminationResult:      string(req.TerminationResult),
		TerminationConfirmed:   adj.TerminationConfirmed,
		ExecutionCleanupStatus: adj.ExecutionCleanupStatus,
		ResultFingerprint:      append([]byte(nil), fingerprint...),
		FinishedAt:             decisionTime,
		CurrentTaskStatus:      currentTaskStatus,
	}, nil
}

// appendCompleteEvent writes the single audit event for a committed Complete.
func appendCompleteEvent(ctx context.Context, tx pgx.Tx, la lockedAttempt, req CompleteRequest, adj task.CompleteAdjudication, fromStatus task.Status, decisionTime time.Time, backoff task.RetryBackoff, retryExhausted bool) error {
	base := events.NewBasePayload(la.Task.ID, decisionTime)
	var (
		kind    events.Kind
		payload events.Payload
	)
	switch {
	case adj.TaskStatus == task.StatusCancelled:
		confirmed := true
		kind = events.KindTaskCancelled
		payload = events.TaskCancelledPayload{
			BasePayload:            base,
			AttemptID:              la.Attempt.ID.String(),
			AttemptNo:              la.Attempt.AttemptNo,
			DaemonID:               req.DaemonID,
			FromStatus:             string(task.StatusCancelling),
			ToStatus:               string(task.StatusCancelled),
			AttemptStatus:          string(task.AttemptCancelled),
			Outcome:                string(req.Outcome),
			TerminationResult:      string(req.TerminationResult),
			TerminationConfirmed:   &confirmed,
			ExecutionCleanupStatus: string(adj.ExecutionCleanupStatus),
		}
	case adj.TaskStatus == task.StatusSucceeded:
		kind = events.KindTaskSucceeded
		payload = events.TaskSucceededPayload{
			BasePayload:            base,
			AttemptID:              la.Attempt.ID.String(),
			AttemptNo:              la.Attempt.AttemptNo,
			DaemonID:               req.DaemonID,
			FromStatus:             string(fromStatus),
			ToStatus:               string(task.StatusSucceeded),
			AttemptStatus:          string(task.AttemptSucceeded),
			Outcome:                string(task.OutcomeSucceeded),
			ExitCode:               cloneInt32Ptr(req.ExitCode),
			TerminationResult:      string(req.TerminationResult),
			TerminationConfirmed:   adj.TerminationConfirmed,
			ExecutionCleanupStatus: string(adj.ExecutionCleanupStatus),
		}
	case adj.TaskStatus == task.StatusRetryWait:
		kind = events.KindTaskRetryScheduled
		payload = events.TaskRetryScheduledPayload{
			BasePayload:            base,
			AttemptID:              la.Attempt.ID.String(),
			AttemptNo:              la.Attempt.AttemptNo,
			MaxAttempts:            la.Task.MaxAttempts,
			DaemonID:               req.DaemonID,
			FromStatus:             string(fromStatus),
			ToStatus:               string(task.StatusRetryWait),
			AttemptStatus:          string(adj.AttemptStatus),
			Outcome:                string(req.Outcome),
			ErrorCode:              adj.ErrorCode,
			ExitCode:               cloneInt32Ptr(req.ExitCode),
			TerminationResult:      string(req.TerminationResult),
			TerminationConfirmed:   adj.TerminationConfirmed,
			ExecutionCleanupStatus: string(adj.ExecutionCleanupStatus),
			BaseDelayMs:            backoff.BaseDelayMs,
			JitterMs:               backoff.JitterMs,
			NextRunAt:              backoff.NextRunAt,
			RetryExhausted:         false,
		}
	default: // failed (kill_failed, cancelled conflict, non-retryable or exhausted)
		kind = events.KindTaskFailed
		payload = events.TaskFailedPayload{
			BasePayload:            base,
			AttemptID:              la.Attempt.ID.String(),
			AttemptNo:              la.Attempt.AttemptNo,
			MaxAttempts:            la.Task.MaxAttempts,
			DaemonID:               req.DaemonID,
			FromStatus:             string(fromStatus),
			ToStatus:               string(task.StatusFailed),
			AttemptStatus:          string(adj.AttemptStatus),
			Outcome:                string(req.Outcome),
			ErrorCode:              adj.ErrorCode,
			ExitCode:               cloneInt32Ptr(req.ExitCode),
			TerminationResult:      string(req.TerminationResult),
			TerminationConfirmed:   adj.TerminationConfirmed,
			ExecutionCleanupStatus: string(adj.ExecutionCleanupStatus),
			RetryExhausted:         retryExhausted,
		}
	}
	attemptIDCopy := la.Attempt.ID
	if _, err := events.Append(ctx, tx, events.AppendParams{
		TaskID:    la.Task.ID,
		AttemptID: &attemptIDCopy,
		Kind:      kind,
		Payload:   payload,
	}); err != nil {
		return fmt.Errorf("append %s event: %w", kind, err)
	}
	return nil
}

func cloneInt32(v int32, valid bool) *int32 {
	if !valid {
		return nil
	}
	return &v
}

func cloneInt32Ptr(v *int32) *int32 {
	if v == nil {
		return nil
	}
	copied := *v
	return &copied
}
