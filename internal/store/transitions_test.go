package store_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

func insertQueuedTask(t *testing.T, ctx context.Context, db *pg.DB) uuid.UUID {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status)
		VALUES ($1, 'codex', 'https://github.com/example/repo.git', 'main', 'test instruction', $2, 'queued')
	`, id, []byte("ihash")); err != nil {
		t.Fatalf("insert queued task: %v", err)
	}
	return id
}

func insertLeasedAttempt(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID, attemptNo int) uuid.UUID {
	return insertAttemptWithStatus(t, ctx, db, taskID, attemptNo, "leased")
}

func insertAttemptWithStatus(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID, attemptNo int, status string) uuid.UUID {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO attempts (
			id, task_id, attempt_no, daemon_id, incarnation_id,
			lease_token_hash, lease_key_version, fence_epoch, status
		) VALUES ($1, $2, $3, 'daemon-1', $4, $5, 1, 1, $6)
	`, id, taskID, attemptNo, uuid.New(), []byte("thash"), status); err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
	return id
}

// setupActiveLease creates a leased Task with an active Attempt, a populated
// current_attempt_id and an active lease row. It returns the Task version after
// the queued->leased transition (2).
func setupActiveLease(t *testing.T, ctx context.Context, db *pg.DB) (uuid.UUID, uuid.UUID, int64) {
	t.Helper()
	taskID, attemptID := seedTaskAndAttempt(t, ctx, db)
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin setup: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	row, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
		NewStatus: task.StatusLeased, AttemptID: attemptID,
	})
	if err != nil {
		t.Fatalf("setup transition queued->leased: %v", err)
	}
	if !row.CurrentAttemptID.Valid || row.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("setup current_attempt_id = %+v, want %s", row.CurrentAttemptID, attemptID)
	}
	expires := time.Now().UTC().Add(time.Minute)
	if _, err := store.New(tx).UpsertLease(ctx, store.UpsertLeaseParams{
		TaskID:        taskID,
		AttemptID:     attemptID,
		OwnerDaemonID: "daemon-1",
		Epoch:         1,
		TokenHash:     []byte("thash"),
		KeyVersion:    1,
		ExpiresAt:     pgtype.Timestamptz{Time: expires, Valid: true},
		HeartbeatAt:   pgtype.Timestamptz{Time: expires, Valid: true},
	}); err != nil {
		t.Fatalf("setup lease: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit setup: %v", err)
	}
	return taskID, attemptID, row.Version
}

func TestTransitionTaskCAS(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attemptID := insertLeasedAttempt(t, ctx, db, taskID, 1)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Active target without an attempt id is rejected before touching the DB.
	if _, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1, NewStatus: task.StatusLeased,
	}); err == nil {
		t.Fatal("TransitionTask to leased without attempt id error = nil")
	}

	row, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
		NewStatus: task.StatusLeased, AttemptID: attemptID,
	})
	if err != nil {
		t.Fatalf("TransitionTask queued->leased: %v", err)
	}
	if row.Status != string(task.StatusLeased) || row.Version != 2 {
		t.Fatalf("task after CAS = status %s version %d, want leased version 2", row.Status, row.Version)
	}
	if !row.CurrentAttemptID.Valid || row.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("current_attempt_id after CAS = %+v, want %s", row.CurrentAttemptID, attemptID)
	}
	if err := task.ValidateCurrentAttemptInvariant(task.StatusLeased, row.CurrentAttemptID); err != nil {
		t.Fatalf("current_attempt_id invariant: %v", err)
	}

	// Repeating the stale CAS must conflict rather than transition twice.
	_, err = store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
		NewStatus: task.StatusLeased, AttemptID: attemptID,
	})
	if !errors.Is(err, store.ErrTaskCASConflict) {
		t.Fatalf("stale CAS error = %v, want ErrTaskCASConflict", err)
	}

	// Illegal transition fails before touching the database.
	_, err = store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusLeased, ExpectedVersion: 2, NewStatus: task.StatusQueued,
	})
	var invalid *task.InvalidTransitionError
	if !errors.As(err, &invalid) {
		t.Fatalf("illegal transition error = %v, want *task.InvalidTransitionError", err)
	}
	if invalid.Entity != "task" || invalid.From != "leased" || invalid.To != "queued" {
		t.Fatalf("InvalidTransitionError = %+v", invalid)
	}

	// Legal transition on a missing row surfaces as a CAS conflict.
	_, err = store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: uuid.New(), ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
		NewStatus: task.StatusLeased, AttemptID: attemptID,
	})
	if !errors.Is(err, store.ErrTaskCASConflict) {
		t.Fatalf("missing task error = %v, want ErrTaskCASConflict", err)
	}

	// Expected version must be positive.
	if _, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusLeased, ExpectedVersion: 0,
		NewStatus: task.StatusRunning, AttemptID: attemptID,
	}); err == nil {
		t.Fatal("TransitionTask expected version 0 error = nil")
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, err := store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if got.Status != string(task.StatusLeased) || got.Version != 2 {
		t.Fatalf("persisted task = status %s version %d, want leased version 2", got.Status, got.Version)
	}
	if !got.CurrentAttemptID.Valid || got.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("persisted current_attempt_id = %+v, want %s", got.CurrentAttemptID, attemptID)
	}
}

func TestTransitionTaskConcurrentCASOnlyOneWins(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attemptID := insertLeasedAttempt(t, ctx, db, taskID, 1)

	// Poll on an independent pool: the main pool can be fully occupied by the
	// holder and blocked workers when MaxConns is small (VM test host).
	pollPool := db.NewPool(t)

	// The holder owns the Task row lock and performs the winning CAS; the
	// competitor must really block until the holder commits (P2-6).
	holder, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin holder: %v", err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	if _, err := store.New(holder).LockTaskByID(ctx, taskID); err != nil {
		t.Fatalf("holder lock task: %v", err)
	}
	var holderPID int
	if err := holder.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
		t.Fatalf("holder backend pid: %v", err)
	}

	competitorErr := make(chan error, 1)
	go func() {
		tx, err := db.Pool.Begin(ctx)
		if err != nil {
			competitorErr <- err
			return
		}
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = store.TransitionTask(ctx, tx, store.TransitionTaskParams{
			TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
			NewStatus: task.StatusLeased, AttemptID: attemptID,
		})
		if err != nil {
			competitorErr <- err
			return
		}
		txErr := tx.Commit(ctx)
		competitorErr <- txErr
	}()

	waitForLockWaiters(t, ctx, pollPool, holderPID, 1)

	winner, err := store.TransitionTask(ctx, holder, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
		NewStatus: task.StatusLeased, AttemptID: attemptID,
	})
	if err != nil {
		t.Fatalf("holder TransitionTask queued->leased: %v", err)
	}
	if winner.Status != string(task.StatusLeased) || winner.Version != 2 {
		t.Fatalf("winner task = status %s version %d, want leased version 2", winner.Status, winner.Version)
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("holder commit: %v", err)
	}

	err = <-competitorErr
	if err == nil {
		t.Fatal("competing CAS succeeded after winner committed")
	}
	if !errors.Is(err, store.ErrTaskCASConflict) {
		t.Fatalf("competing CAS error = %v, want ErrTaskCASConflict", err)
	}

	got, err := store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if got.Status != string(task.StatusLeased) || got.Version != 2 {
		t.Fatalf("persisted task = status %s version %d, want leased version 2 (one CAS only)", got.Status, got.Version)
	}
	if !got.CurrentAttemptID.Valid || got.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("persisted current_attempt_id = %+v, want %s", got.CurrentAttemptID, attemptID)
	}
}

func TestMarkTaskCancelling(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attemptID := insertLeasedAttempt(t, ctx, db, taskID, 1)
	decisionTime := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// queued -> cancelling is not a legal transition; direct cancellation is.
	_, err = store.MarkTaskCancelling(ctx, tx, store.MarkTaskCancellingParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1, DecisionTime: decisionTime,
	})
	var invalid *task.InvalidTransitionError
	if !errors.As(err, &invalid) {
		t.Fatalf("queued MarkTaskCancelling error = %v, want *task.InvalidTransitionError", err)
	}

	leased, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
		NewStatus: task.StatusLeased, AttemptID: attemptID,
	})
	if err != nil {
		t.Fatalf("transition queued->leased: %v", err)
	}
	if leased.Version != 2 {
		t.Fatalf("leased version = %d, want 2", leased.Version)
	}

	// Zero decision time is rejected before writing.
	if _, err := store.MarkTaskCancelling(ctx, tx, store.MarkTaskCancellingParams{
		TaskID: taskID, ExpectedStatus: task.StatusLeased, ExpectedVersion: leased.Version,
	}); err == nil {
		t.Fatal("MarkTaskCancelling zero decision time error = nil")
	}

	row, err := store.MarkTaskCancelling(ctx, tx, store.MarkTaskCancellingParams{
		TaskID: taskID, ExpectedStatus: task.StatusLeased, ExpectedVersion: leased.Version, DecisionTime: decisionTime,
	})
	if err != nil {
		t.Fatalf("MarkTaskCancelling: %v", err)
	}
	if row.Status != string(task.StatusCancelling) {
		t.Fatalf("status = %s, want cancelling", row.Status)
	}
	if row.Version != leased.Version+1 {
		t.Fatalf("version = %d, want %d", row.Version, leased.Version+1)
	}
	if !row.CurrentAttemptID.Valid || row.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("cancelling current_attempt_id = %+v, want %s", row.CurrentAttemptID, attemptID)
	}
	if !row.CancelRequestedAt.Valid || !row.CancelRequestedAt.Time.Equal(decisionTime) {
		t.Fatalf("cancel_requested_at = %+v, want %s", row.CancelRequestedAt, decisionTime)
	}

	// Repeating with the stale version conflicts; cancelling is idempotent as
	// a no-op handled by the caller and never rewrites cancel_requested_at.
	_, err = store.MarkTaskCancelling(ctx, tx, store.MarkTaskCancellingParams{
		TaskID: taskID, ExpectedStatus: task.StatusLeased, ExpectedVersion: leased.Version,
		DecisionTime: decisionTime.Add(time.Second),
	})
	if !errors.Is(err, store.ErrTaskCASConflict) {
		t.Fatalf("repeated MarkTaskCancelling error = %v, want ErrTaskCASConflict", err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, err := store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if got.Status != string(task.StatusCancelling) || got.Version != 3 {
		t.Fatalf("persisted task = status %s version %d, want cancelling version 3", got.Status, got.Version)
	}
	if !got.CurrentAttemptID.Valid || got.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("persisted current_attempt_id = %+v, want %s", got.CurrentAttemptID, attemptID)
	}
	if !got.CancelRequestedAt.Valid || !got.CancelRequestedAt.Time.Equal(decisionTime) {
		t.Fatalf("persisted cancel_requested_at = %+v, want %s", got.CancelRequestedAt, decisionTime)
	}
}

func TestTransitionTaskCurrentAttemptMapping(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attemptID := insertLeasedAttempt(t, ctx, db, taskID, 1)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Active target requires a non-nil attempt id (validation before DB).
	if _, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1, NewStatus: task.StatusLeased,
	}); err == nil {
		t.Fatal("leased with nil attempt id error = nil")
	}

	leased, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
		NewStatus: task.StatusLeased, AttemptID: attemptID,
	})
	if err != nil {
		t.Fatalf("transition queued->leased: %v", err)
	}
	if leased.Version != 2 {
		t.Fatalf("leased version = %d, want 2", leased.Version)
	}
	if !leased.CurrentAttemptID.Valid || leased.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("leased current_attempt_id = %+v, want %s", leased.CurrentAttemptID, attemptID)
	}
	if err := task.ValidateCurrentAttemptInvariant(task.StatusLeased, leased.CurrentAttemptID); err != nil {
		t.Fatalf("leased invariant: %v", err)
	}

	// leased -> running keeps the same current attempt.
	running, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusLeased, ExpectedVersion: leased.Version,
		NewStatus: task.StatusRunning, AttemptID: attemptID,
	})
	if err != nil {
		t.Fatalf("transition leased->running: %v", err)
	}
	if !running.CurrentAttemptID.Valid || running.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("running current_attempt_id = %+v, want %s", running.CurrentAttemptID, attemptID)
	}

	// running -> cancelling keeps the same current attempt.
	cancelling, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusRunning, ExpectedVersion: running.Version,
		NewStatus: task.StatusCancelling, AttemptID: attemptID,
	})
	if err != nil {
		t.Fatalf("transition running->cancelling: %v", err)
	}
	if !cancelling.CurrentAttemptID.Valid || cancelling.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("cancelling current_attempt_id = %+v, want %s", cancelling.CurrentAttemptID, attemptID)
	}

	// Non-active target clears current_attempt_id in the same CAS even when an
	// attempt id is supplied; the schema CHECK is satisfied atomically.
	failed, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: taskID, ExpectedStatus: task.StatusCancelling, ExpectedVersion: cancelling.Version,
		NewStatus: task.StatusFailed, AttemptID: attemptID,
	})
	if err != nil {
		t.Fatalf("transition cancelling->failed: %v", err)
	}
	if failed.CurrentAttemptID.Valid {
		t.Fatalf("failed current_attempt_id = %s, want NULL", failed.CurrentAttemptID.UUID)
	}
	if err := task.ValidateCurrentAttemptInvariant(task.StatusFailed, failed.CurrentAttemptID); err != nil {
		t.Fatalf("failed invariant: %v", err)
	}

	// Missing task surfaces ErrTaskCASConflict.
	if _, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID: uuid.New(), ExpectedStatus: task.StatusQueued, ExpectedVersion: 1,
		NewStatus: task.StatusLeased, AttemptID: attemptID,
	}); !errors.Is(err, store.ErrTaskCASConflict) {
		t.Fatalf("missing task error = %v, want ErrTaskCASConflict", err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, err := store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if got.Status != string(task.StatusFailed) || got.CurrentAttemptID.Valid {
		t.Fatalf("persisted task = status %s current_attempt %+v, want failed NULL", got.Status, got.CurrentAttemptID)
	}
}

func TestReleaseLeaseAndClearCurrentAttempt(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID, attemptID, version := setupActiveLease(t, ctx, db)
	q := store.New(db.Pool)
	if _, err := q.GetLeaseByTaskID(ctx, taskID); err != nil {
		t.Fatalf("setup lease missing: %v", err)
	}

	// Happy path: deleting the lease, clearing current_attempt_id and CASing
	// to a non-active status happen atomically in the helper.
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	locked, err := store.New(tx).LockTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("lock task: %v", err)
	}
	if !locked.CurrentAttemptID.Valid || locked.CurrentAttemptID.UUID != attemptID {
		t.Fatalf("locked current_attempt_id = %+v, want %s", locked.CurrentAttemptID, attemptID)
	}
	lease, row, err := store.ReleaseLeaseAndClearCurrentAttempt(ctx, tx, store.ReleaseLeaseParams{
		TaskID: taskID, ExpectedStatus: task.StatusLeased, ExpectedVersion: version, NewStatus: task.StatusSucceeded,
	})
	if err != nil {
		t.Fatalf("release lease: %v", err)
	}
	if lease.TaskID != taskID || lease.AttemptID != attemptID || lease.Epoch != 1 {
		t.Fatalf("released lease = %+v", lease)
	}
	if row.CurrentAttemptID.Valid {
		t.Fatalf("current_attempt_id after release = %s, want NULL", row.CurrentAttemptID.UUID)
	}
	if row.Status != string(task.StatusSucceeded) || row.Version != version+1 {
		t.Fatalf("task after release = status %s version %d, want succeeded version %d", row.Status, row.Version, version+1)
	}
	if err := task.ValidateCurrentAttemptInvariant(task.StatusSucceeded, row.CurrentAttemptID); err != nil {
		t.Fatalf("final invariant: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	if _, err := q.GetLeaseByTaskID(ctx, taskID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("lease after release error = %v, want pgx.ErrNoRows", err)
	}
	// Attempt history is retained after its lease is gone.
	if _, err := q.GetAttemptByID(ctx, attemptID); err != nil {
		t.Fatalf("attempt history missing after release: %v", err)
	}
	got, err := q.GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if got.Status != string(task.StatusSucceeded) || got.CurrentAttemptID.Valid {
		t.Fatalf("persisted task = status %s current_attempt %+v, want succeeded NULL", got.Status, got.CurrentAttemptID)
	}
	if err := task.ValidateCurrentAttemptInvariant(task.StatusSucceeded, got.CurrentAttemptID); err != nil {
		t.Fatalf("persisted invariant: %v", err)
	}

	// Second release does not decrement or succeed silently.
	tx2, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t2: %v", err)
	}
	if _, _, err := store.ReleaseLeaseAndClearCurrentAttempt(ctx, tx2, store.ReleaseLeaseParams{
		TaskID: taskID, ExpectedStatus: task.StatusLeased, ExpectedVersion: version, NewStatus: task.StatusSucceeded,
	}); !errors.Is(err, store.ErrLeaseNotFound) {
		t.Fatalf("second release error = %v, want ErrLeaseNotFound", err)
	}
	_ = tx2.Rollback(ctx)

	// Rollback keeps lease, current_attempt_id and version atomic.
	taskID2, attemptID2, version2 := setupActiveLease(t, ctx, db)
	tx3, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t3: %v", err)
	}
	if _, _, err := store.ReleaseLeaseAndClearCurrentAttempt(ctx, tx3, store.ReleaseLeaseParams{
		TaskID: taskID2, ExpectedStatus: task.StatusLeased, ExpectedVersion: version2, NewStatus: task.StatusFailed,
	}); err != nil {
		t.Fatalf("release lease t3: %v", err)
	}
	if err := tx3.Rollback(ctx); err != nil {
		t.Fatalf("rollback t3: %v", err)
	}
	if _, err := q.GetLeaseByTaskID(ctx, taskID2); err != nil {
		t.Fatalf("lease after rollback missing: %v", err)
	}
	got2, err := q.GetTaskByID(ctx, taskID2)
	if err != nil {
		t.Fatalf("get task t3: %v", err)
	}
	if !got2.CurrentAttemptID.Valid || got2.CurrentAttemptID.UUID != attemptID2 {
		t.Fatalf("current_attempt_id after rollback = %+v, want %s", got2.CurrentAttemptID, attemptID2)
	}
	if got2.Status != string(task.StatusLeased) || got2.Version != version2 {
		t.Fatalf("task after rollback = status %s version %d, want leased version %d", got2.Status, got2.Version, version2)
	}

	// A Task without a lease cannot be released (no silent no-op).
	lonelyTask := insertQueuedTask(t, ctx, db)
	tx4, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t4: %v", err)
	}
	if _, _, err := store.ReleaseLeaseAndClearCurrentAttempt(ctx, tx4, store.ReleaseLeaseParams{
		TaskID: lonelyTask, ExpectedStatus: task.StatusQueued, ExpectedVersion: 1, NewStatus: task.StatusCancelled,
	}); !errors.Is(err, store.ErrLeaseNotFound) {
		t.Fatalf("missing lease error = %v, want ErrLeaseNotFound", err)
	}
	_ = tx4.Rollback(ctx)

	// Active NewStatus, illegal transitions and missing tasks are rejected.
	tx5, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t5: %v", err)
	}
	defer func() { _ = tx5.Rollback(ctx) }()
	if _, _, err := store.ReleaseLeaseAndClearCurrentAttempt(ctx, tx5, store.ReleaseLeaseParams{
		TaskID: taskID2, ExpectedStatus: task.StatusLeased, ExpectedVersion: version2, NewStatus: task.StatusRunning,
	}); err == nil {
		t.Fatal("release to active status error = nil")
	}
	if _, _, err := store.ReleaseLeaseAndClearCurrentAttempt(ctx, tx5, store.ReleaseLeaseParams{
		TaskID: taskID2, ExpectedStatus: task.StatusQueued, ExpectedVersion: version2, NewStatus: task.StatusSucceeded,
	}); err == nil {
		t.Fatal("release with illegal transition error = nil")
	}
	if _, _, err := store.ReleaseLeaseAndClearCurrentAttempt(ctx, tx5, store.ReleaseLeaseParams{
		TaskID: uuid.New(), ExpectedStatus: task.StatusLeased, ExpectedVersion: version2, NewStatus: task.StatusSucceeded,
	}); !errors.Is(err, store.ErrTaskNotFound) {
		t.Fatalf("missing task release error = %v, want ErrTaskNotFound", err)
	}

	// The schema CHECK still rejects a raw status-only UPDATE that would leave
	// current_attempt_id set on a terminal Task, so callers must settle through
	// TransitionTask/ReleaseLeaseAndClearCurrentAttempt.
	taskID3, _, _ := setupActiveLease(t, ctx, db)
	tx6, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t6: %v", err)
	}
	defer func() { _ = tx6.Rollback(ctx) }()
	if _, err := tx6.Exec(ctx, `UPDATE tasks SET status = 'succeeded' WHERE id = $1`, taskID3); err == nil {
		t.Fatal("raw terminal status update with current_attempt_id set error = nil, want CHECK violation")
	}
}

func TestAllocateTaskSeq(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := store.New(tx).LockTaskByID(ctx, taskID); err != nil {
		t.Fatalf("lock task: %v", err)
	}
	seq1, err := store.AllocateTaskSeq(ctx, tx, taskID)
	if err != nil || seq1 != 1 {
		t.Fatalf("AllocateTaskSeq #1 = %d, %v; want 1", seq1, err)
	}
	seq2, err := store.AllocateTaskSeq(ctx, tx, taskID)
	if err != nil || seq2 != 2 {
		t.Fatalf("AllocateTaskSeq #2 = %d, %v; want 2", seq2, err)
	}
	if _, err := store.AllocateTaskSeq(ctx, tx, uuid.New()); !errors.Is(err, store.ErrTaskNotFound) {
		t.Fatalf("missing task AllocateTaskSeq error = %v, want ErrTaskNotFound", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, err := store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if got.EventSeq != 2 {
		t.Fatalf("event_seq = %d, want 2", got.EventSeq)
	}

	// An allocation in a rolled-back transaction leaves event_seq untouched.
	tx2, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t2: %v", err)
	}
	if _, err := store.New(tx2).LockTaskByID(ctx, taskID); err != nil {
		t.Fatalf("lock task t2: %v", err)
	}
	if seq, err := store.AllocateTaskSeq(ctx, tx2, taskID); err != nil || seq != 3 {
		t.Fatalf("AllocateTaskSeq in t2 = %d, %v; want 3", seq, err)
	}
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatalf("rollback t2: %v", err)
	}
	got, err = store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task after rollback: %v", err)
	}
	if got.EventSeq != 2 {
		t.Fatalf("event_seq after rollback = %d, want 2", got.EventSeq)
	}

	// The next committed transaction reuses task_seq 3 (no gap).
	tx3, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t3: %v", err)
	}
	defer func() { _ = tx3.Rollback(ctx) }()
	if _, err := store.New(tx3).LockTaskByID(ctx, taskID); err != nil {
		t.Fatalf("lock task t3: %v", err)
	}
	if seq, err := store.AllocateTaskSeq(ctx, tx3, taskID); err != nil || seq != 3 {
		t.Fatalf("AllocateTaskSeq in t3 = %d, %v; want 3", seq, err)
	}
	if err := tx3.Commit(ctx); err != nil {
		t.Fatalf("commit t3: %v", err)
	}
	got, err = store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task t3: %v", err)
	}
	if got.EventSeq != 3 {
		t.Fatalf("event_seq = %d, want 3", got.EventSeq)
	}
}

func TestFinalizeAttempt(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID, attemptID := seedTaskAndAttempt(t, ctx, db)
	attemptKill := insertLeasedAttempt(t, ctx, db, taskID, 2)
	attemptExpired := insertLeasedAttempt(t, ctx, db, taskID, 3)
	attemptPreTerminal := insertAttemptWithStatus(t, ctx, db, taskID, 4, "succeeded")
	finished := time.Date(2026, 12, 28, 12, 0, 0, 123456000, time.UTC)
	exitCode := int32(0)
	fpOK := task.ResultFingerprint(task.ResultFingerprintInput{Outcome: task.OutcomeSucceeded, ExitCode: &exitCode})
	fpKill := task.ResultFingerprint(task.ResultFingerprintInput{Outcome: task.OutcomeFailed, ErrorCode: task.ErrorCodeKillFailed, TerminationResult: task.TerminationKillFailed})

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	invalid := []struct {
		name string
		in   store.FinalizeAttemptInput
	}{
		{
			"nil attempt id",
			store.FinalizeAttemptInput{Status: task.AttemptSucceeded, FinishedAt: finished, ExecutionCleanupStatus: task.CleanupNotRequired},
		},
		{
			"non-terminal status",
			store.FinalizeAttemptInput{AttemptID: attemptID, Status: task.AttemptRunning, FinishedAt: finished, ExecutionCleanupStatus: task.CleanupNotRequired},
		},
		{
			"unknown status",
			store.FinalizeAttemptInput{AttemptID: attemptID, Status: "bogus", FinishedAt: finished, ExecutionCleanupStatus: task.CleanupNotRequired},
		},
		{
			"zero finished_at",
			store.FinalizeAttemptInput{AttemptID: attemptID, Status: task.AttemptSucceeded, ExecutionCleanupStatus: task.CleanupNotRequired},
		},
		{
			"invalid cleanup status",
			store.FinalizeAttemptInput{AttemptID: attemptID, Status: task.AttemptSucceeded, FinishedAt: finished, ExecutionCleanupStatus: "done"},
		},
		{
			"invalid termination result",
			store.FinalizeAttemptInput{AttemptID: attemptID, Status: task.AttemptFailed, FinishedAt: finished, TerminationResult: "bogus", ExecutionCleanupStatus: task.CleanupFailed},
		},
		{
			"invalid committed task status",
			store.FinalizeAttemptInput{AttemptID: attemptID, Status: task.AttemptSucceeded, FinishedAt: finished, ExecutionCleanupStatus: task.CleanupNotRequired, CommittedTaskStatus: task.StatusRunning},
		},
		{
			"bad fingerprint length",
			store.FinalizeAttemptInput{AttemptID: attemptID, Status: task.AttemptSucceeded, FinishedAt: finished, ExecutionCleanupStatus: task.CleanupNotRequired, ResultFingerprint: []byte{1, 2, 3}},
		},
	}
	for _, tc := range invalid {
		if _, err := store.FinalizeAttempt(ctx, tx, tc.in); err == nil {
			t.Errorf("%s: FinalizeAttempt error = nil", tc.name)
		}
	}

	// Succeeded Complete shape.
	att, err := store.FinalizeAttempt(ctx, tx, store.FinalizeAttemptInput{
		AttemptID:              attemptID,
		Status:                 task.AttemptSucceeded,
		FinishedAt:             finished,
		ExitCode:               &exitCode,
		TerminationConfirmed:   true,
		ExecutionCleanupStatus: task.CleanupNotRequired,
		ResultFingerprint:      fpOK,
		CommittedTaskStatus:    task.StatusSucceeded,
	})
	if err != nil {
		t.Fatalf("FinalizeAttempt succeeded: %v", err)
	}
	if att.Status != string(task.AttemptSucceeded) {
		t.Fatalf("status = %s, want succeeded", att.Status)
	}
	if !att.FinishedAt.Valid || !att.FinishedAt.Time.Equal(finished) {
		t.Fatalf("finished_at = %+v, want %s", att.FinishedAt, finished)
	}
	if !att.ExitCode.Valid || att.ExitCode.Int32 != 0 {
		t.Fatalf("exit_code = %+v, want 0", att.ExitCode)
	}
	if att.ErrorCode.Valid || att.TerminationResult.Valid {
		t.Fatalf("error_code/termination_result = %+v/%+v, want NULL", att.ErrorCode, att.TerminationResult)
	}
	if !att.TerminationConfirmed {
		t.Fatal("termination_confirmed = false, want true")
	}
	if att.ExecutionCleanupStatus != string(task.CleanupNotRequired) {
		t.Fatalf("execution_cleanup_status = %s, want not_required", att.ExecutionCleanupStatus)
	}
	if !bytes.Equal(att.ResultFingerprint, fpOK) {
		t.Fatalf("result_fingerprint mismatch")
	}
	if !att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != string(task.StatusSucceeded) {
		t.Fatalf("committed_task_status = %+v, want succeeded", att.CommittedTaskStatus)
	}

	// Re-finalizing the same Attempt is refused and preserves the original
	// terminal data instead of overwriting it.
	if _, err := store.FinalizeAttempt(ctx, tx, store.FinalizeAttemptInput{
		AttemptID:              attemptID,
		Status:                 task.AttemptFailed,
		FinishedAt:             finished.Add(time.Minute),
		ErrorCode:              task.ErrorCodeKillFailed,
		TerminationResult:      task.TerminationKillFailed,
		TerminationConfirmed:   false,
		ExecutionCleanupStatus: task.CleanupFailed,
	}); !errors.Is(err, store.ErrAttemptAlreadyFinalized) {
		t.Fatalf("second FinalizeAttempt error = %v, want ErrAttemptAlreadyFinalized", err)
	}
	preserved, err := store.New(tx).GetAttemptByID(ctx, attemptID)
	if err != nil {
		t.Fatalf("get attempt after rejected re-finalize: %v", err)
	}
	if preserved.Status != string(task.AttemptSucceeded) || preserved.ErrorCode.Valid ||
		!preserved.ExitCode.Valid || preserved.ExitCode.Int32 != 0 ||
		!bytes.Equal(preserved.ResultFingerprint, fpOK) {
		t.Fatalf("attempt overwritten by rejected re-finalize: %+v", preserved)
	}

	// kill_failed cancellation confirmation shape.
	attKill, err := store.FinalizeAttempt(ctx, tx, store.FinalizeAttemptInput{
		AttemptID:              attemptKill,
		Status:                 task.AttemptFailed,
		FinishedAt:             finished,
		ErrorCode:              task.ErrorCodeKillFailed,
		TerminationResult:      task.TerminationKillFailed,
		TerminationConfirmed:   false,
		ExecutionCleanupStatus: task.CleanupFailed,
		ResultFingerprint:      fpKill,
		CommittedTaskStatus:    task.StatusFailed,
	})
	if err != nil {
		t.Fatalf("FinalizeAttempt kill_failed: %v", err)
	}
	if attKill.Status != string(task.AttemptFailed) || attKill.ErrorCode.String != task.ErrorCodeKillFailed {
		t.Fatalf("kill_failed attempt = status %s error_code %+v", attKill.Status, attKill.ErrorCode)
	}
	if attKill.TerminationResult.String != string(task.TerminationKillFailed) || attKill.TerminationConfirmed {
		t.Fatalf("kill_failed termination = %+v confirmed=%v", attKill.TerminationResult, attKill.TerminationConfirmed)
	}
	if attKill.ExecutionCleanupStatus != string(task.CleanupFailed) {
		t.Fatalf("kill_failed cleanup = %s, want failed", attKill.ExecutionCleanupStatus)
	}
	if !attKill.CommittedTaskStatus.Valid || attKill.CommittedTaskStatus.String != string(task.StatusFailed) {
		t.Fatalf("kill_failed committed_task_status = %+v, want failed", attKill.CommittedTaskStatus)
	}

	// Reconciler shape: lease_expired with NULL fingerprint and committed status.
	attExpired, err := store.FinalizeAttempt(ctx, tx, store.FinalizeAttemptInput{
		AttemptID:              attemptExpired,
		Status:                 task.AttemptLeaseExpired,
		FinishedAt:             finished,
		ErrorCode:              task.ErrorCodeCancelUnconfirmed,
		TerminationConfirmed:   false,
		ExecutionCleanupStatus: task.CleanupUnknown,
	})
	if err != nil {
		t.Fatalf("FinalizeAttempt lease_expired: %v", err)
	}
	if attExpired.Status != string(task.AttemptLeaseExpired) {
		t.Fatalf("status = %s, want lease_expired", attExpired.Status)
	}
	if attExpired.ResultFingerprint != nil {
		t.Fatalf("result_fingerprint = %v, want NULL", attExpired.ResultFingerprint)
	}
	if attExpired.CommittedTaskStatus.Valid {
		t.Fatalf("committed_task_status = %+v, want NULL", attExpired.CommittedTaskStatus)
	}
	if attExpired.ExecutionCleanupStatus != string(task.CleanupUnknown) || attExpired.ErrorCode.String != task.ErrorCodeCancelUnconfirmed {
		t.Fatalf("lease_expired shape = cleanup %s error_code %+v", attExpired.ExecutionCleanupStatus, attExpired.ErrorCode)
	}

	// An Attempt that was already terminal before the call is refused as well.
	if _, err := store.FinalizeAttempt(ctx, tx, store.FinalizeAttemptInput{
		AttemptID:              attemptPreTerminal,
		Status:                 task.AttemptFailed,
		FinishedAt:             finished,
		ExecutionCleanupStatus: task.CleanupUnknown,
	}); !errors.Is(err, store.ErrAttemptAlreadyFinalized) {
		t.Fatalf("pre-terminal attempt error = %v, want ErrAttemptAlreadyFinalized", err)
	}
	preTerminal, err := store.New(tx).GetAttemptByID(ctx, attemptPreTerminal)
	if err != nil {
		t.Fatalf("get pre-terminal attempt: %v", err)
	}
	if preTerminal.Status != string(task.AttemptSucceeded) || preTerminal.FinishedAt.Valid {
		t.Fatalf("pre-terminal attempt rewritten: %+v", preTerminal)
	}

	// Missing attempt maps to ErrAttemptNotFound.
	if _, err := store.FinalizeAttempt(ctx, tx, store.FinalizeAttemptInput{
		AttemptID:              uuid.New(),
		Status:                 task.AttemptSucceeded,
		FinishedAt:             finished,
		ExecutionCleanupStatus: task.CleanupNotRequired,
	}); !errors.Is(err, store.ErrAttemptNotFound) {
		t.Fatalf("missing attempt error = %v, want ErrAttemptNotFound", err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	q := store.New(db.Pool)
	persisted, err := q.GetAttemptByID(ctx, attemptID)
	if err != nil {
		t.Fatalf("get attempt: %v", err)
	}
	if persisted.Status != string(task.AttemptSucceeded) || !bytes.Equal(persisted.ResultFingerprint, fpOK) {
		t.Fatalf("persisted succeeded attempt = %+v", persisted)
	}
	persistedKill, err := q.GetAttemptByID(ctx, attemptKill)
	if err != nil {
		t.Fatalf("get kill_failed attempt: %v", err)
	}
	if persistedKill.Status != string(task.AttemptFailed) || persistedKill.TerminationResult.String != string(task.TerminationKillFailed) ||
		!bytes.Equal(persistedKill.ResultFingerprint, fpKill) {
		t.Fatalf("persisted kill_failed attempt = %+v", persistedKill)
	}
	persistedExpired, err := q.GetAttemptByID(ctx, attemptExpired)
	if err != nil {
		t.Fatalf("get lease_expired attempt: %v", err)
	}
	if persistedExpired.Status != string(task.AttemptLeaseExpired) || persistedExpired.ResultFingerprint != nil || persistedExpired.CommittedTaskStatus.Valid {
		t.Fatalf("persisted lease_expired attempt = %+v", persistedExpired)
	}
	if !persistedExpired.FinishedAt.Valid || !persistedExpired.FinishedAt.Time.Equal(finished) {
		t.Fatalf("persisted finished_at = %+v, want %s", persistedExpired.FinishedAt, finished)
	}
}

// waitForLockWaiters polls pg_stat_activity until at least want sessions are
// blocked by the session blockerPID. pg_blocking_pids covers tuple and
// transactionid waits, so it works for both SELECT FOR UPDATE and UPDATE.
func waitForLockWaiters(t *testing.T, ctx context.Context, pool *pgxpool.Pool, blockerPID int, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var count int
	for {
		if err := pool.QueryRow(ctx, `
			SELECT count(*)
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND pid <> pg_backend_pid()
			  AND $1 = ANY(pg_blocking_pids(pid))
		`, blockerPID).Scan(&count); err != nil {
			t.Fatalf("query lock waiters: %v", err)
		}
		if count >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("sessions blocked by holder pid %d = %d, want >= %d (workers never blocked)", blockerPID, count, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
