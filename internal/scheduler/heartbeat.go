package scheduler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
)

// HeartbeatRequest is the authenticated input for an attempt heartbeat.
type HeartbeatRequest struct {
	AttemptID     uuid.UUID
	DaemonID      string
	IncarnationID uuid.UUID
	Epoch         int64
	Token         string
}

// HeartbeatOutcome is the renewed lease view returned by Heartbeat.
type HeartbeatOutcome struct {
	TaskID          uuid.UUID
	AttemptID       uuid.UUID
	ExpiresAt       time.Time
	CancelRequested bool
	TaskStatus      task.Status
}

// HeartbeatService implements the ownership-controlled lease renewal
// (design D4/D12, task 5.2).
type HeartbeatService struct {
	DB       store.Beginner
	LeaseTTL time.Duration
	Retry    TxRetryOptions
}

// Heartbeat renews the active lease of a leased/running Attempt on a
// leased/running/cancelling Task. It follows the design D17 lock order
// (Task -> Attempt -> Lease -> Daemon), re-verifies the Daemon incarnation
// under the Daemon row lock, samples decision_time once after every lock wait,
// verifies active ownership including lease expiry, then atomically extends
// expires_at = decision_time + ttl and heartbeat_at = decision_time and updates
// daemons.last_seen_at. Heartbeat writes no audit event and does not bump
// tasks.version.
func (s *HeartbeatService) Heartbeat(ctx context.Context, req HeartbeatRequest) (*HeartbeatOutcome, error) {
	if s.DB == nil {
		return nil, InternalError(errors.New("heartbeat service is not configured"))
	}
	if s.LeaseTTL <= 0 {
		return nil, InternalError(errors.New("heartbeat service lease TTL must be > 0"))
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

	var outcome *HeartbeatOutcome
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
		if !task.AttemptAllows(task.OperationHeartbeat, la.AttemptStatus, false) {
			return staleLeaseError(req.AttemptID, taskID, "attempt status does not allow heartbeat")
		}
		expiresAt := decisionTime.Add(s.LeaseTTL)
		if _, err := q.UpdateLeaseHeartbeat(ctx, store.UpdateLeaseHeartbeatParams{
			ExpiresAt:     pgtype.Timestamptz{Time: expiresAt, Valid: true},
			HeartbeatAt:   pgtype.Timestamptz{Time: decisionTime, Valid: true},
			TaskID:        taskID,
			AttemptID:     req.AttemptID,
			OwnerDaemonID: req.DaemonID,
			Epoch:         req.Epoch,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return staleLeaseError(req.AttemptID, taskID, "lease changed during heartbeat")
			}
			return fmt.Errorf("update lease heartbeat for task %s: %w", taskID, err)
		}
		if err := q.UpdateDaemonLastSeen(ctx, store.UpdateDaemonLastSeenParams{
			LastSeenAt: pgtype.Timestamptz{Time: decisionTime, Valid: true},
			ID:         req.DaemonID,
		}); err != nil {
			return fmt.Errorf("update daemon last_seen_at: %w", err)
		}
		reported := la.TaskStatus
		if cancelIntent {
			reported = task.StatusCancelling
		}
		outcome = &HeartbeatOutcome{
			TaskID:          taskID,
			AttemptID:       req.AttemptID,
			ExpiresAt:       expiresAt,
			CancelRequested: cancelIntent,
			TaskStatus:      reported,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return outcome, nil
}
