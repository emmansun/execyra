package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
)

// DefaultReconcileBatchSize bounds the number of expired lease candidates and
// due retry_wait tasks examined per ReconcileOnce scan.
const DefaultReconcileBatchSize = 100

// Reconciler reclaims expired leases and promotes due retry_wait Tasks back to
// queued (design D6/D8, tasks 5.6/5.7).
type Reconciler struct {
	DB        store.Beginner
	Jitter    task.JitterSource
	Retry     TxRetryOptions
	BatchSize int
}

// ReconcileResult reports the actions taken by one ReconcileOnce scan.
type ReconcileResult struct {
	ExpiredLeases          int
	Requeued               int
	Skipped                int
	ExpiredIdempotencyKeys int64
}

// errReconcileSkip signals that a candidate no longer qualifies under the held
// row locks; returning it rolls back the candidate transaction with no writes.
var errReconcileSkip = errors.New("scheduler: reconcile candidate skipped")

func (r *Reconciler) jitterSource() task.JitterSource {
	if r.Jitter != nil {
		return r.Jitter
	}
	return task.NewSeededJitter(time.Now().UnixNano())
}

// ReconcileOnce scans expired leases and due retry_wait tasks lock-free in a
// short READ ONLY snapshot, then processes every candidate in its own
// transaction following the design D17 lock order (Task FOR UPDATE SKIP LOCKED
// -> Attempt -> Lease -> Quota ascending). Expiry and retry due times are
// re-checked against a single decision_time sampled after all row locks, so a
// candidate renewed or completed concurrently is skipped without writes.
// A failing candidate is recorded and the remaining candidates are still
// processed, so one bad task cannot block recovery of the rest of the batch;
// all candidate errors are returned joined together with the partial result.
// Candidate processing stops early when ctx is cancelled. The scan also prunes
// idempotency_keys rows whose expires_at has passed (D6), so the table does not
// grow without bound.
func (r *Reconciler) ReconcileOnce(ctx context.Context) (ReconcileResult, error) {
	if r.DB == nil {
		return ReconcileResult{}, InternalError(errors.New("reconciler is not configured"))
	}
	batch := r.BatchSize
	if batch <= 0 {
		batch = DefaultReconcileBatchSize
	}

	tx, err := r.DB.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.ReadCommitted,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return ReconcileResult{}, fmt.Errorf("begin reconcile candidate scan: %w", err)
	}
	q := store.New(tx)
	expiredTaskIDs, err := q.ListExpiredLeaseCandidates(ctx, int32(batch))
	if err != nil {
		_ = tx.Rollback(ctx)
		return ReconcileResult{}, fmt.Errorf("list expired lease candidates: %w", err)
	}
	dueRetryTaskIDs, err := q.ListDueRetryWaitTaskIDs(ctx, int32(batch))
	if err != nil {
		_ = tx.Rollback(ctx)
		return ReconcileResult{}, fmt.Errorf("list due retry_wait tasks: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return ReconcileResult{}, fmt.Errorf("commit reconcile candidate scan: %w", err)
	}

	var (
		result   ReconcileResult
		errs     []error
		canceled bool
	)
	for _, taskID := range expiredTaskIDs {
		if ctxErr := ctx.Err(); ctxErr != nil {
			errs = append(errs, ctxErr)
			canceled = true
			break
		}
		handleErr := RunTxWithRetry(ctx, r.DB, r.Retry, func(tx pgx.Tx) error {
			return r.reconcileExpiredLease(ctx, tx, taskID)
		})
		switch {
		case errors.Is(handleErr, errReconcileSkip):
			result.Skipped++
		case handleErr != nil:
			errs = append(errs, fmt.Errorf("reconcile expired lease for task %s: %w", taskID, handleErr))
		default:
			result.ExpiredLeases++
		}
	}
	if !canceled {
		for _, taskID := range dueRetryTaskIDs {
			if ctxErr := ctx.Err(); ctxErr != nil {
				errs = append(errs, ctxErr)
				canceled = true
				break
			}
			handleErr := RunTxWithRetry(ctx, r.DB, r.Retry, func(tx pgx.Tx) error {
				return r.requeueDueTask(ctx, tx, taskID)
			})
			switch {
			case errors.Is(handleErr, errReconcileSkip):
				result.Skipped++
			case handleErr != nil:
				errs = append(errs, fmt.Errorf("requeue retry_wait task %s: %w", taskID, handleErr))
			default:
				result.Requeued++
			}
		}
	}
	if !canceled {
		expiredKeys, cleanupErr := r.cleanupExpiredIdempotencyKeys(ctx)
		if cleanupErr != nil {
			errs = append(errs, cleanupErr)
		} else {
			result.ExpiredIdempotencyKeys = expiredKeys
		}
	}
	return result, errors.Join(errs...)
}

// cleanupExpiredIdempotencyKeys deletes idempotency_keys rows past their
// expires_at in a short standalone transaction. Expired keys are reusable as
// new requests by CreateTask, so removing them does not change semantics.
func (r *Reconciler) cleanupExpiredIdempotencyKeys(ctx context.Context) (int64, error) {
	tx, err := r.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin expired idempotency key cleanup: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	deleted, err := store.New(tx).DeleteExpiredIdempotencyKeys(ctx)
	if err != nil {
		return 0, fmt.Errorf("delete expired idempotency keys: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit expired idempotency key cleanup: %w", err)
	}
	return deleted, nil
}

// reconcileExpiredLease recovers one expired lease: the Attempt becomes
// lease_expired (finished_at=decision_time, termination_confirmed=false,
// execution_cleanup_status='unknown', result_fingerprint stays NULL), quotas
// are released from the persisted reservation snapshot, the lease is deleted
// and the Task is released with current_attempt_id NULL. A Task with a
// committed cancellation intent fails with cancel_unconfirmed (never auto
// cancelled); otherwise the Attempt retries while attempt_no < max_attempts and
// fails with lease_expired when exhausted. The Daemon row is never modified.
func (r *Reconciler) reconcileExpiredLease(ctx context.Context, tx pgx.Tx, taskID uuid.UUID) error {
	q := store.New(tx)
	taskRow, err := q.LockTaskByIDSkipLocked(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errReconcileSkip
		}
		return fmt.Errorf("lock task %s skip locked: %w", taskID, err)
	}
	taskStatus, err := task.ParseStatus(taskRow.Status)
	if err != nil {
		return InternalError(fmt.Errorf("task %s: %w", taskID, err))
	}
	if !taskStatus.Active() || !taskRow.CurrentAttemptID.Valid {
		return errReconcileSkip
	}
	attemptID := taskRow.CurrentAttemptID.UUID
	attempt, err := q.LockAttemptByID(ctx, attemptID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errReconcileSkip
		}
		return fmt.Errorf("lock attempt %s: %w", attemptID, err)
	}
	if attempt.TaskID != taskRow.ID {
		return errReconcileSkip
	}
	attemptStatus, err := task.ParseAttemptStatus(attempt.Status)
	if err != nil {
		return InternalError(fmt.Errorf("attempt %s: %w", attemptID, err))
	}
	if attemptStatus.Terminal() || !task.AttemptAllows(task.OperationReconcile, attemptStatus, false) {
		return errReconcileSkip
	}
	lease, err := q.LockLeaseByTaskID(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errReconcileSkip
		}
		return fmt.Errorf("lock lease for task %s: %w", taskID, err)
	}
	if lease.TaskID != taskRow.ID || lease.AttemptID != attempt.ID ||
		lease.OwnerDaemonID != attempt.DaemonID ||
		lease.Epoch != attempt.FenceEpoch || lease.Epoch != taskRow.FencingEpoch {
		return errReconcileSkip
	}
	reservations, err := q.ListQuotaReservationsByAttemptID(ctx, attempt.ID)
	if err != nil {
		return fmt.Errorf("list quota reservations for attempt %s: %w", attempt.ID, err)
	}
	if len(reservations) > 0 {
		scopeKeys := make([]string, 0, len(reservations))
		for _, reservation := range reservations {
			scopeKeys = append(scopeKeys, reservation.ScopeKey)
		}
		if _, err := q.LockQuotasByScopeKeys(ctx, scopeKeys); err != nil {
			return fmt.Errorf("lock quotas for attempt %s: %w", attempt.ID, err)
		}
	}
	decisionTime, err := sampleDecisionTime(ctx, q)
	if err != nil {
		return err
	}
	if !lease.ExpiresAt.Valid || lease.ExpiresAt.Time.After(decisionTime) {
		return errReconcileSkip
	}

	cancelIntent := taskStatus == task.StatusCancelling || taskRow.CancelRequestedAt.Valid
	var (
		newTaskStatus  task.Status
		errorCode      string
		retryExhausted bool
		backoff        task.RetryBackoff
		nextRunAt      *time.Time
	)
	switch {
	case cancelIntent:
		// A cancelling Task whose lease expired cannot be confirmed terminated
		// by the server; it fails cancel_unconfirmed and is never auto-cancelled.
		newTaskStatus = task.StatusFailed
		errorCode = task.ErrorCodeCancelUnconfirmed
	case attempt.AttemptNo < taskRow.MaxAttempts:
		newTaskStatus = task.StatusRetryWait
		errorCode = task.ErrorCodeLeaseExpired
		b, err := task.ComputeRetryBackoff(attempt.AttemptNo, decisionTime, r.jitterSource())
		if err != nil {
			return InternalError(fmt.Errorf("compute retry backoff for attempt %s: %w", attempt.ID, err))
		}
		backoff = b
		next := b.NextRunAt
		nextRunAt = &next
	default:
		newTaskStatus = task.StatusFailed
		errorCode = task.ErrorCodeLeaseExpired
		retryExhausted = true
	}

	if _, err := store.FinalizeAttempt(ctx, tx, store.FinalizeAttemptInput{
		AttemptID:              attempt.ID,
		Status:                 task.AttemptLeaseExpired,
		FinishedAt:             decisionTime,
		ErrorCode:              errorCode,
		TerminationConfirmed:   false,
		ExecutionCleanupStatus: task.CleanupUnknown,
		CommittedTaskStatus:    newTaskStatus,
	}); err != nil {
		return fmt.Errorf("finalize attempt %s as lease_expired: %w", attempt.ID, err)
	}
	if _, err := store.ReleaseQuotas(ctx, tx, attempt.ID); err != nil {
		return err
	}
	if _, err := q.DeleteLeaseByTaskID(ctx, taskID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errReconcileSkip
		}
		return fmt.Errorf("delete lease for task %s: %w", taskID, err)
	}
	if _, err := store.ReleaseTaskOutcome(ctx, tx, store.ReleaseTaskOutcomeParams{
		TaskID:            taskID,
		ExpectedStatus:    taskStatus,
		ExpectedVersion:   taskRow.Version,
		ExpectedAttemptID: attempt.ID,
		NewStatus:         newTaskStatus,
		ErrorCode:         errorCode,
		NextRunAt:         nextRunAt,
		CancelIntent:      cancelIntent,
	}); err != nil {
		return fmt.Errorf("release task %s %s->%s: %w", taskID, taskStatus, newTaskStatus, err)
	}

	base := events.NewBasePayload(taskID, decisionTime)
	var (
		kind    events.Kind
		payload events.Payload
	)
	if newTaskStatus == task.StatusRetryWait {
		kind = events.KindTaskRetryScheduled
		payload = events.TaskRetryScheduledPayload{
			BasePayload:            base,
			AttemptID:              attempt.ID.String(),
			AttemptNo:              attempt.AttemptNo,
			MaxAttempts:            taskRow.MaxAttempts,
			DaemonID:               attempt.DaemonID,
			FromStatus:             string(taskStatus),
			ToStatus:               string(task.StatusRetryWait),
			AttemptStatus:          string(task.AttemptLeaseExpired),
			ErrorCode:              errorCode,
			TerminationConfirmed:   false,
			ExecutionCleanupStatus: string(task.CleanupUnknown),
			BaseDelayMs:            backoff.BaseDelayMs,
			JitterMs:               backoff.JitterMs,
			NextRunAt:              backoff.NextRunAt,
		}
	} else {
		kind = events.KindTaskFailed
		payload = events.TaskFailedPayload{
			BasePayload:            base,
			AttemptID:              attempt.ID.String(),
			AttemptNo:              attempt.AttemptNo,
			MaxAttempts:            taskRow.MaxAttempts,
			DaemonID:               attempt.DaemonID,
			FromStatus:             string(taskStatus),
			ToStatus:               string(task.StatusFailed),
			AttemptStatus:          string(task.AttemptLeaseExpired),
			ErrorCode:              errorCode,
			TerminationConfirmed:   false,
			ExecutionCleanupStatus: string(task.CleanupUnknown),
			RetryExhausted:         retryExhausted,
		}
	}
	attemptIDCopy := attempt.ID
	if _, err := events.Append(ctx, tx, events.AppendParams{
		TaskID:    taskID,
		AttemptID: &attemptIDCopy,
		Kind:      kind,
		Payload:   payload,
	}); err != nil {
		return fmt.Errorf("append %s event: %w", kind, err)
	}
	return nil
}

// requeueDueTask promotes a due retry_wait Task back to queued with a
// task.requeued task-level event (attempt_id NULL).
func (r *Reconciler) requeueDueTask(ctx context.Context, tx pgx.Tx, taskID uuid.UUID) error {
	q := store.New(tx)
	taskRow, err := q.LockTaskByIDSkipLocked(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errReconcileSkip
		}
		return fmt.Errorf("lock task %s skip locked: %w", taskID, err)
	}
	if task.Status(taskRow.Status) != task.StatusRetryWait {
		return errReconcileSkip
	}
	decisionTime, err := sampleDecisionTime(ctx, q)
	if err != nil {
		return err
	}
	if !taskRow.NextRunAt.Valid || taskRow.NextRunAt.Time.After(decisionTime) {
		return errReconcileSkip
	}
	if _, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID:          taskID,
		ExpectedStatus:  task.StatusRetryWait,
		ExpectedVersion: taskRow.Version,
		NewStatus:       task.StatusQueued,
		AttemptID:       uuid.Nil,
	}); err != nil {
		return fmt.Errorf("transition task %s retry_wait->queued: %w", taskID, err)
	}
	if _, err := events.Append(ctx, tx, events.AppendParams{
		TaskID: taskID,
		Kind:   events.KindTaskRequeued,
		Payload: events.TaskRequeuedPayload{
			BasePayload: events.NewBasePayload(taskID, decisionTime),
			FromStatus:  string(task.StatusRetryWait),
			ToStatus:    string(task.StatusQueued),
		},
	}); err != nil {
		return fmt.Errorf("append task.requeued event: %w", err)
	}
	return nil
}

// StartReconcilerLoop starts the background reconciler goroutine: it runs
// ReconcileOnce on every ticker interval until ctx is cancelled (signalled
// from main via --reconciler=false to disable). Scan errors are logged and the
// loop keeps running. A nil reconciler or non-positive interval is a no-op.
func StartReconcilerLoop(ctx context.Context, r *Reconciler, interval time.Duration, log *slog.Logger) {
	if r == nil || interval <= 0 {
		return
	}
	if log == nil {
		log = slog.Default()
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				result, err := r.ReconcileOnce(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					log.Error("reconciler scan failed",
						"error", err.Error(),
						"expired_leases", result.ExpiredLeases,
						"requeued", result.Requeued,
						"skipped", result.Skipped,
						"expired_idempotency_keys", result.ExpiredIdempotencyKeys)
					continue
				}
				log.Debug("reconciler scan completed",
					"interval", interval.String(),
					"expired_leases", result.ExpiredLeases,
					"requeued", result.Requeued,
					"skipped", result.Skipped,
					"expired_idempotency_keys", result.ExpiredIdempotencyKeys)
			}
		}
	}()
}
