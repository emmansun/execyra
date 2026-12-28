package scheduler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
)

// StartRequest is the authenticated input for an attempt start.
type StartRequest struct {
	AttemptID     uuid.UUID
	DaemonID      string
	IncarnationID uuid.UUID
	Epoch         int64
	Token         string
}

// StartOutcome is the result of Start. Idempotent is true when the same
// Attempt was already running and no write occurred.
type StartOutcome struct {
	TaskID        uuid.UUID
	AttemptID     uuid.UUID
	AttemptNo     int32
	TaskStatus    task.Status
	AttemptStatus task.AttemptStatus
	Epoch         int64
	StartedAt     time.Time
	Idempotent    bool
}

// StartService implements the ownership-controlled Attempt start
// (design D4/D12, task 5.3).
type StartService struct {
	DB    store.Beginner
	Retry TxRetryOptions
}

// Start moves a leased Attempt to running together with its Task
// (leased -> running), stamps attempts.started_at, increments tasks.version and
// appends the task.started audit event. A committed cancellation intent always
// yields 409 CANCELLATION_REQUESTED (checked before idempotency); an already
// running Attempt on a running Task is an idempotent 200 with no write and no
// event.
func (s *StartService) Start(ctx context.Context, req StartRequest) (*StartOutcome, error) {
	if s.DB == nil {
		return nil, InternalError(errors.New("start service is not configured"))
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
	taskID, err := loadAttemptTaskID(ctx, s.DB, req.AttemptID)
	if err != nil {
		return nil, err
	}

	var outcome *StartOutcome
	err = RunTxWithRetry(ctx, s.DB, s.Retry, func(tx pgx.Tx) error {
		q := store.New(tx)
		la, err := lockTaskAttemptLease(ctx, q, taskID, req.AttemptID)
		if err != nil {
			return err
		}
		if _, err := lockControlledDaemon(ctx, q, req.DaemonID, req.IncarnationID); err != nil {
			return err
		}
		decisionTime, err := sampleDecisionTime(ctx, q)
		if err != nil {
			return err
		}
		cancelIntent, err := verifyActiveOwnership(la, control, decisionTime)
		if err != nil {
			return err
		}
		if cancelIntent {
			return NewError(409, CodeCancellationRequested,
				"task has a cancellation request; start is not allowed", nil)
		}
		if la.AttemptStatus == task.AttemptRunning && la.TaskStatus == task.StatusRunning {
			if !la.Attempt.StartedAt.Valid {
				return InternalError(fmt.Errorf("running attempt %s is missing started_at", la.Attempt.ID))
			}
			outcome = &StartOutcome{
				TaskID:        taskID,
				AttemptID:     la.Attempt.ID,
				AttemptNo:     la.Attempt.AttemptNo,
				TaskStatus:    task.StatusRunning,
				AttemptStatus: task.AttemptRunning,
				Epoch:         req.Epoch,
				StartedAt:     la.Attempt.StartedAt.Time,
				Idempotent:    true,
			}
			return nil
		}
		if la.AttemptStatus != task.AttemptLeased || la.TaskStatus != task.StatusLeased {
			return staleLeaseError(req.AttemptID, taskID, "attempt is not in a startable state")
		}
		if !task.AttemptAllows(task.OperationStart, la.AttemptStatus, false) {
			return staleLeaseError(req.AttemptID, taskID, "attempt status does not allow start")
		}
		if _, err := q.StartAttempt(ctx, store.StartAttemptParams{
			StartedAt: pgtype.Timestamptz{Time: decisionTime, Valid: true},
			ID:        la.Attempt.ID,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return staleLeaseError(req.AttemptID, taskID, "attempt is no longer startable")
			}
			return fmt.Errorf("start attempt %s: %w", la.Attempt.ID, err)
		}
		if _, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
			TaskID:          taskID,
			ExpectedStatus:  task.StatusLeased,
			ExpectedVersion: la.Task.Version,
			NewStatus:       task.StatusRunning,
			AttemptID:       la.Attempt.ID,
		}); err != nil {
			return fmt.Errorf("transition task %s leased->running: %w", taskID, err)
		}
		attemptIDCopy := la.Attempt.ID
		if _, err := events.Append(ctx, tx, events.AppendParams{
			TaskID:    taskID,
			AttemptID: &attemptIDCopy,
			Kind:      events.KindTaskStarted,
			Payload: events.TaskStartedPayload{
				BasePayload:   events.NewBasePayload(taskID, decisionTime),
				AttemptID:     la.Attempt.ID.String(),
				AttemptNo:     la.Attempt.AttemptNo,
				DaemonID:      req.DaemonID,
				FromStatus:    string(task.StatusLeased),
				ToStatus:      string(task.StatusRunning),
				AttemptStatus: string(task.AttemptRunning),
			},
		}); err != nil {
			return fmt.Errorf("append task.started event: %w", err)
		}
		outcome = &StartOutcome{
			TaskID:        taskID,
			AttemptID:     la.Attempt.ID,
			AttemptNo:     la.Attempt.AttemptNo,
			TaskStatus:    task.StatusRunning,
			AttemptStatus: task.AttemptRunning,
			Epoch:         req.Epoch,
			StartedAt:     decisionTime,
			Idempotent:    false,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return outcome, nil
}
