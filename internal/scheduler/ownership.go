package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
)

// attemptControlRequest is the ownership credential shared by the
// attempt-scoped controlled operations (Heartbeat, Start, Complete). DaemonID
// is derived from the authenticated daemon credential, never from the body.
type attemptControlRequest struct {
	AttemptID     uuid.UUID
	DaemonID      string
	IncarnationID uuid.UUID
	Epoch         int64
	Token         string
}

func (r attemptControlRequest) validate() error {
	if r.AttemptID == uuid.Nil {
		return NewError(422, CodeInvalidRequest, "attempt_id is required", nil)
	}
	if strings.TrimSpace(r.DaemonID) == "" {
		return NewError(422, CodeInvalidRequest, "daemon_id is required", nil)
	}
	if r.IncarnationID == uuid.Nil {
		return NewError(422, CodeInvalidRequest, "incarnation_id is required", nil)
	}
	if strings.TrimSpace(r.Token) == "" {
		return NewError(422, CodeInvalidRequest, "token is required", nil)
	}
	if r.Epoch < 0 {
		return NewError(422, CodeInvalidRequest, "epoch must be >= 0", nil)
	}
	return nil
}

// staleLeaseError builds the 409 STALE_LEASE error shared by every ownership
// check failure (design D4). Details name the attempt and task when known.
func staleLeaseError(attemptID, taskID uuid.UUID, message string) *Error {
	details := make(map[string]any, 2)
	if attemptID != uuid.Nil {
		details["attempt_id"] = attemptID.String()
	}
	if taskID != uuid.Nil {
		details["task_id"] = taskID.String()
	}
	if len(details) == 0 {
		details = nil
	}
	return NewError(409, CodeStaleLease, message, details)
}

// loadAttemptTaskID resolves the Task owning attemptID in a short READ ONLY
// transaction before any row lock is taken, because the D17 lock order locks
// the Task first. A missing attempt is indistinguishable from a stale lease.
func loadAttemptTaskID(ctx context.Context, db store.Beginner, attemptID uuid.UUID) (uuid.UUID, error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.ReadCommitted,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return uuid.Nil, fmt.Errorf("begin attempt lookup: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	attempt, err := store.New(tx).GetAttemptByID(ctx, attemptID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, staleLeaseError(attemptID, uuid.Nil, "attempt not found")
		}
		return uuid.Nil, fmt.Errorf("load attempt %s: %w", attemptID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, fmt.Errorf("commit attempt lookup: %w", err)
	}
	return attempt.TaskID, nil
}

// lockControlledDaemon holds the Daemon row lock and verifies the request
// incarnation against the current registration (design D4/D12): an unregistered
// daemon (or one without a registered incarnation) is DAEMON_NOT_REGISTERED, a
// quarantined daemon is DAEMON_QUARANTINED, active and draining daemons are
// allowed for controlled operations, and any other incarnation is
// STALE_INCARNATION (checked after status).
func lockControlledDaemon(ctx context.Context, q *store.Queries, daemonID string, incarnationID uuid.UUID) (store.Daemon, error) {
	daemon, err := q.LockDaemonByID(ctx, daemonID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return store.Daemon{}, NewError(409, CodeDaemonNotRegistered, "daemon is not registered", nil)
		}
		return store.Daemon{}, fmt.Errorf("lock daemon %q: %w", daemonID, err)
	}
	if !daemon.CurrentIncarnationID.Valid {
		return store.Daemon{}, NewError(409, CodeDaemonNotRegistered, "daemon has no registered incarnation", nil)
	}
	switch daemon.Status {
	case "quarantined":
		return store.Daemon{}, NewError(409, CodeDaemonQuarantined, "daemon is quarantined", nil)
	case "active", "draining":
		// Controlled operations are allowed on draining daemons (D12).
	default:
		return store.Daemon{}, InternalError(fmt.Errorf("daemon %q has invalid status %q", daemon.ID, daemon.Status))
	}
	if daemon.CurrentIncarnationID.UUID != incarnationID {
		return store.Daemon{}, NewError(409, CodeStaleIncarnation,
			"incarnation_id does not match the daemon's current registration", nil)
	}
	return daemon, nil
}

// sampleDecisionTime reads the single authoritative database clock sample.
// Callers MUST take it after acquiring every relevant row lock (design D10).
func sampleDecisionTime(ctx context.Context, q *store.Queries) (time.Time, error) {
	nowRow, err := q.GetDatabaseClock(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("read database clock: %w", err)
	}
	if !nowRow.Valid {
		return time.Time{}, errors.New("read database clock: invalid timestamp")
	}
	return nowRow.Time, nil
}

// lockedAttempt bundles the Task, Attempt and optional Lease rows locked for
// one controlled operation, together with their parsed statuses.
type lockedAttempt struct {
	Task          store.Task
	Attempt       store.Attempt
	Lease         store.Lease
	LeaseFound    bool
	TaskStatus    task.Status
	AttemptStatus task.AttemptStatus
}

// lockTaskAttemptLease locks the Task, Attempt and Lease rows in the design
// D17 order (Task -> Attempt -> Lease). A missing or unrelated row is mapped to
// 409 STALE_LEASE; a missing lease is reported via LeaseFound=false so the
// terminal replay path can still proceed without a lease row.
func lockTaskAttemptLease(ctx context.Context, q *store.Queries, taskID, attemptID uuid.UUID) (lockedAttempt, error) {
	taskRow, err := q.LockTaskByID(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return lockedAttempt{}, staleLeaseError(attemptID, taskID, "task not found")
		}
		return lockedAttempt{}, fmt.Errorf("lock task %s: %w", taskID, err)
	}
	attempt, err := q.LockAttemptByID(ctx, attemptID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return lockedAttempt{}, staleLeaseError(attemptID, taskID, "attempt not found")
		}
		return lockedAttempt{}, fmt.Errorf("lock attempt %s: %w", attemptID, err)
	}
	if attempt.TaskID != taskID {
		return lockedAttempt{}, staleLeaseError(attemptID, taskID, "attempt does not belong to task")
	}
	taskStatus, err := task.ParseStatus(taskRow.Status)
	if err != nil {
		return lockedAttempt{}, InternalError(fmt.Errorf("task %s: %w", taskID, err))
	}
	attemptStatus, err := task.ParseAttemptStatus(attempt.Status)
	if err != nil {
		return lockedAttempt{}, InternalError(fmt.Errorf("attempt %s: %w", attemptID, err))
	}
	la := lockedAttempt{
		Task:          taskRow,
		Attempt:       attempt,
		TaskStatus:    taskStatus,
		AttemptStatus: attemptStatus,
	}
	lease, err := q.LockLeaseByTaskID(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return la, nil
		}
		return lockedAttempt{}, fmt.Errorf("lock lease for task %s: %w", taskID, err)
	}
	la.Lease = lease
	la.LeaseFound = true
	return la, nil
}

// verifyActiveOwnership enforces the design D4 active ownership conditions. The
// caller MUST already hold the Task, Attempt, Lease, Quota (ascending) and
// Daemon row locks and MUST have sampled decisionTime after every lock wait.
// Every ownership failure maps to 409 STALE_LEASE; the returned cancelIntent
// reports a committed cancellation intent on the Task.
func verifyActiveOwnership(la lockedAttempt, req attemptControlRequest, decisionTime time.Time) (bool, error) {
	stale := func(message string) (bool, error) {
		return false, staleLeaseError(req.AttemptID, la.Task.ID, message)
	}
	if la.AttemptStatus.Terminal() {
		return stale("attempt is already terminal")
	}
	if la.AttemptStatus != task.AttemptLeased && la.AttemptStatus != task.AttemptRunning {
		return stale("attempt is not active")
	}
	if !la.LeaseFound {
		return stale("lease not found")
	}
	if la.Lease.TaskID != la.Task.ID || la.Lease.AttemptID != la.Attempt.ID || la.Lease.OwnerDaemonID != req.DaemonID {
		return stale("lease does not belong to this daemon and attempt")
	}
	if la.Attempt.DaemonID != req.DaemonID || la.Attempt.IncarnationID != req.IncarnationID {
		return stale("attempt identity mismatch")
	}
	if req.Epoch != la.Task.FencingEpoch || req.Epoch != la.Attempt.FenceEpoch || req.Epoch != la.Lease.Epoch {
		return stale("fencing epoch mismatch")
	}
	if !la.Task.CurrentAttemptID.Valid || la.Task.CurrentAttemptID.UUID != la.Attempt.ID {
		return stale("attempt is not the task's current attempt")
	}
	if la.TaskStatus != task.StatusLeased && la.TaskStatus != task.StatusRunning && la.TaskStatus != task.StatusCancelling {
		return stale("task is not active")
	}
	version, ok := ParseTokenVersion(req.Token)
	if !ok || version != int(la.Lease.KeyVersion) || la.Lease.KeyVersion != la.Attempt.LeaseKeyVersion {
		return stale("token key version mismatch")
	}
	if !LeaseTokenHashMatches(la.Lease.TokenHash, req.Token) || !leaseTokenHashMatchesAttempt(la.Attempt.LeaseTokenHash, req.Token) {
		return stale("token mismatch")
	}
	if !la.Lease.ExpiresAt.Valid || !la.Lease.ExpiresAt.Time.After(decisionTime) {
		return stale("lease has expired")
	}
	cancelIntent := la.TaskStatus == task.StatusCancelling || la.Task.CancelRequestedAt.Valid
	return cancelIntent, nil
}

// verifyTerminalReplayCredentials checks the attempt identity, fencing epoch,
// key version and token hash against the finalized Attempt row for the
// idempotent Complete replay path (design D4/D11). The caller MUST already hold
// the Daemon row lock (lockControlledDaemon verifies incarnation and status).
// The attempt_token_hash comparison prevents a new incarnation from reusing an
// old attempt's token even when the daemon id matches.
func verifyTerminalReplayCredentials(attempt store.Attempt, req attemptControlRequest) error {
	stale := func(message string) error {
		return staleLeaseError(req.AttemptID, attempt.TaskID, message)
	}
	if attempt.DaemonID != req.DaemonID || attempt.IncarnationID != req.IncarnationID {
		return stale("attempt identity mismatch")
	}
	if attempt.FenceEpoch != req.Epoch {
		return stale("fencing epoch mismatch")
	}
	version, ok := ParseTokenVersion(req.Token)
	if !ok || version != int(attempt.LeaseKeyVersion) {
		return stale("token key version mismatch")
	}
	if !leaseTokenHashMatchesAttempt(attempt.LeaseTokenHash, req.Token) {
		return stale("token mismatch")
	}
	return nil
}
