package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
)

func TestReconcileOnceRecoversExpiredLeaseToRetryWait(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	daemonBefore := getDaemonRow(t, f.ctx, f.db, claimTestDaemonID)
	expireLeaseDirect(t, f.ctx, f.db, f.taskID)

	r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
	result, err := r.ReconcileOnce(f.ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if result != (ReconcileResult{ExpiredLeases: 1}) {
		t.Fatalf("result = %+v, want ExpiredLeases=1", result)
	}

	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptLeaseExpired) ||
		!attemptRow.FinishedAt.Valid ||
		attemptRow.TerminationConfirmed ||
		attemptRow.ExecutionCleanupStatus != string(task.CleanupUnknown) ||
		len(attemptRow.ResultFingerprint) != 0 ||
		attemptRow.ExitCode.Valid || attemptRow.TerminationResult.Valid ||
		!attemptRow.ErrorCode.Valid || attemptRow.ErrorCode.String != task.ErrorCodeLeaseExpired ||
		!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(task.StatusRetryWait) {
		t.Fatalf("attempt after reconcile = %+v", attemptRow)
	}
	wantNextRun := attemptRow.FinishedAt.Time.Add(30 * time.Second)
	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusRetryWait) || taskRow.Version != 4 ||
		taskRow.CurrentAttemptID.Valid ||
		!taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != task.ErrorCodeLeaseExpired ||
		!taskRow.NextRunAt.Valid || !taskRow.NextRunAt.Time.Equal(wantNextRun) {
		t.Fatalf("task after reconcile = %+v, want retry_wait lease_expired next_run_at=%v", taskRow, wantNextRun)
	}
	if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
		t.Fatalf("leases = %d, want 0", n)
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
		t.Fatalf("quota_reservations = %d, want 0", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})

	// The reconciler never modifies the Daemon row.
	daemonAfter := getDaemonRow(t, f.ctx, f.db, claimTestDaemonID)
	if daemonAfter.Status != "active" ||
		daemonAfter.CurrentIncarnationID != daemonBefore.CurrentIncarnationID ||
		daemonAfter.LastSeenAt.Valid != daemonBefore.LastSeenAt.Valid ||
		(daemonAfter.LastSeenAt.Valid && !daemonAfter.LastSeenAt.Time.Equal(daemonBefore.LastSeenAt.Time)) {
		t.Fatalf("daemon changed during reconcile: before=%+v after=%+v", daemonBefore, daemonAfter)
	}

	evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
	if len(evs) != 3 || evs[2].Kind != string(events.KindTaskRetryScheduled) {
		t.Fatalf("events = %d, want last task.retry_scheduled", len(evs))
	}
	if !evs[2].AttemptID.Valid || evs[2].AttemptID.UUID != f.lease.AttemptID {
		t.Fatalf("task.retry_scheduled attempt_id = %+v, want %s", evs[2].AttemptID, f.lease.AttemptID)
	}
	payload := eventPayloadMap(t, evs[2])
	requireDetailString(t, payload, "attempt_id", f.lease.AttemptID.String())
	requireDetailString(t, payload, "daemon_id", claimTestDaemonID)
	requireDetailString(t, payload, "from_status", "running")
	requireDetailString(t, payload, "to_status", "retry_wait")
	requireDetailString(t, payload, "attempt_status", "lease_expired")
	requireDetailString(t, payload, "error_code", "lease_expired")
	requireDetailString(t, payload, "execution_cleanup_status", "unknown")
	requirePayloadBool(t, payload, "termination_confirmed", false)
	requirePayloadNumber(t, payload, "attempt_no", 1)
	requirePayloadNumber(t, payload, "max_attempts", 3)
	requirePayloadNumber(t, payload, "base_delay_ms", 30000)
	requirePayloadNumber(t, payload, "jitter_ms", 0)
	requirePayloadTime(t, payload, "next_run_at", wantNextRun)
	requirePayloadAbsent(t, payload, "outcome")
	requirePayloadAbsent(t, payload, "retry_exhausted")
	requirePayloadAbsent(t, payload, "termination_result")
	requirePayloadAbsent(t, payload, "exit_code")

	// A second scan finds nothing: the task is not due yet and the lease is gone.
	again, err := r.ReconcileOnce(f.ctx)
	if err != nil {
		t.Fatalf("second ReconcileOnce: %v", err)
	}
	if again != (ReconcileResult{}) {
		t.Fatalf("second result = %+v, want zero", again)
	}
	f.db.AssertQuotaInvariants(t, f.ctx)
	f.db.AssertLeaseKeyInvariants(t, f.ctx, testLeaseSecrets())
}

func TestReconcileOncePrunesExpiredIdempotencyKeys(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	if _, err := f.db.Pool.Exec(f.ctx, `
		INSERT INTO idempotency_keys (principal, key, request_hash, task_id, expires_at)
		VALUES
			('bootstrap-management', 'expired-key', $2, $1, clock_timestamp() - interval '1 hour'),
			('bootstrap-management', 'active-key', $2, $1, clock_timestamp() + interval '1 hour')
	`, f.taskID, []byte{0x01, 0x02}); err != nil {
		t.Fatalf("seed idempotency keys: %v", err)
	}

	r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
	result, err := r.ReconcileOnce(f.ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if result != (ReconcileResult{ExpiredIdempotencyKeys: 1}) {
		t.Fatalf("result = %+v, want ExpiredIdempotencyKeys=1", result)
	}
	var remainingKey string
	if err := f.db.Pool.QueryRow(f.ctx,
		`SELECT key FROM idempotency_keys WHERE principal = 'bootstrap-management'`).Scan(&remainingKey); err != nil {
		t.Fatalf("load remaining idempotency key: %v", err)
	}
	if remainingKey != "active-key" {
		t.Fatalf("remaining idempotency key = %q, want active-key", remainingKey)
	}
	if n := countRows(t, f.ctx, f.db, "idempotency_keys"); n != 1 {
		t.Fatalf("idempotency_keys rows = %d, want 1", n)
	}
}

func TestReconcileOnceCancellationSkipsIdempotencyCleanup(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	svc := newCompleteService(f.db.Pool, testJitter(0.5))
	req := completeRequestFromFixture(f, task.OutcomeFailed)
	req.ErrorCode = task.ErrorCodeTimeout
	if _, err := svc.Complete(f.ctx, req); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if _, err := f.db.Pool.Exec(f.ctx,
		`UPDATE tasks SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1`, f.taskID); err != nil {
		t.Fatalf("make retry_wait due: %v", err)
	}
	if _, err := f.db.Pool.Exec(f.ctx, `
		INSERT INTO idempotency_keys (principal, key, request_hash, task_id, expires_at)
		VALUES ('bootstrap-management', 'expired-key', $2, $1, clock_timestamp() - interval '1 hour')
	`, f.taskID, []byte{0x01, 0x02}); err != nil {
		t.Fatalf("seed expired idempotency key: %v", err)
	}

	loopCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	r := &Reconciler{
		DB:     &cancelOnScanCommitPool{inner: f.db.Pool, cancel: cancel},
		Jitter: testJitter(0.5),
	}
	result, err := r.ReconcileOnce(loopCtx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ReconcileOnce error = %v, want context.Canceled", err)
	}
	if result != (ReconcileResult{}) {
		t.Fatalf("result = %+v, want zero after cancellation", result)
	}
	if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusRetryWait) {
		t.Fatalf("task = %s after cancelled reconcile, want retry_wait", taskRow.Status)
	}
	if n := countRows(t, f.ctx, f.db, "idempotency_keys"); n != 1 {
		t.Fatalf("idempotency_keys rows = %d, want 1 (cleanup skipped after cancellation)", n)
	}
	if got := strings.Count(err.Error(), context.Canceled.Error()); got != 1 {
		t.Fatalf("cancellation error count = %d in %q, want 1", got, err.Error())
	}
}

// cancelOnScanCommitPool cancels the reconcile context right after the READ
// ONLY candidate scan commits, simulating cancellation before the due-retry
// loop runs.
type cancelOnScanCommitPool struct {
	inner  store.Beginner
	cancel context.CancelFunc
}

func (p *cancelOnScanCommitPool) Begin(ctx context.Context) (pgx.Tx, error) {
	return p.inner.Begin(ctx)
}

func (p *cancelOnScanCommitPool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	tx, err := p.inner.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	if opts.AccessMode == pgx.ReadOnly {
		return &cancelOnCommitTx{Tx: tx, cancel: p.cancel}, nil
	}
	return tx, nil
}

type cancelOnCommitTx struct {
	pgx.Tx
	cancel context.CancelFunc
}

func (t *cancelOnCommitTx) Commit(ctx context.Context) error {
	err := t.Tx.Commit(ctx)
	t.cancel()
	return err
}

func TestReconcileOnceExhaustsRetries(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	if _, err := f.db.Pool.Exec(f.ctx, `UPDATE tasks SET max_attempts = 1 WHERE id = $1`, f.taskID); err != nil {
		t.Fatalf("set max_attempts: %v", err)
	}
	expireLeaseDirect(t, f.ctx, f.db, f.taskID)

	r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
	result, err := r.ReconcileOnce(f.ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if result != (ReconcileResult{ExpiredLeases: 1}) {
		t.Fatalf("result = %+v, want ExpiredLeases=1", result)
	}

	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusFailed) || taskRow.Version != 4 ||
		taskRow.CurrentAttemptID.Valid ||
		!taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != task.ErrorCodeLeaseExpired {
		t.Fatalf("task after reconcile = %+v, want failed lease_expired", taskRow)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptLeaseExpired) ||
		attemptRow.TerminationConfirmed ||
		attemptRow.ExecutionCleanupStatus != string(task.CleanupUnknown) ||
		!attemptRow.ErrorCode.Valid || attemptRow.ErrorCode.String != task.ErrorCodeLeaseExpired ||
		!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(task.StatusFailed) {
		t.Fatalf("attempt after reconcile = %+v", attemptRow)
	}
	if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
		t.Fatalf("leases = %d, want 0", n)
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
		t.Fatalf("quota_reservations = %d, want 0", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})
	if daemonRow := getDaemonRow(t, f.ctx, f.db, claimTestDaemonID); daemonRow.Status != "active" {
		t.Fatalf("daemon status = %s, want active", daemonRow.Status)
	}

	evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
	if len(evs) != 3 || evs[2].Kind != string(events.KindTaskFailed) {
		t.Fatalf("events = %d, want last task.failed", len(evs))
	}
	payload := eventPayloadMap(t, evs[2])
	requireDetailString(t, payload, "attempt_id", f.lease.AttemptID.String())
	requireDetailString(t, payload, "daemon_id", claimTestDaemonID)
	requireDetailString(t, payload, "from_status", "running")
	requireDetailString(t, payload, "to_status", "failed")
	requireDetailString(t, payload, "attempt_status", "lease_expired")
	requireDetailString(t, payload, "error_code", "lease_expired")
	requireDetailString(t, payload, "execution_cleanup_status", "unknown")
	requirePayloadBool(t, payload, "termination_confirmed", false)
	requirePayloadBool(t, payload, "retry_exhausted", true)
	requirePayloadNumber(t, payload, "attempt_no", 1)
	requirePayloadNumber(t, payload, "max_attempts", 1)
	requirePayloadAbsent(t, payload, "outcome")
	requirePayloadAbsent(t, payload, "termination_result")
	requirePayloadAbsent(t, payload, "exit_code")
	f.db.AssertQuotaInvariants(t, f.ctx)
}

func TestReconcileOnceCancellingTaskFailsCancelUnconfirmed(t *testing.T) {
	t.Run("task status cancelling", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		markTaskCancellingDirect(t, f.ctx, f.db, f.taskID)
		expireLeaseDirect(t, f.ctx, f.db, f.taskID)

		r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
		result, err := r.ReconcileOnce(f.ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if result != (ReconcileResult{ExpiredLeases: 1}) {
			t.Fatalf("result = %+v, want ExpiredLeases=1", result)
		}

		// A cancelling task with a lost runner fails cancel_unconfirmed and is
		// never retried or auto-cancelled, even though attempt 1 < max_attempts.
		taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
		if taskRow.Status != string(task.StatusFailed) ||
			taskRow.CurrentAttemptID.Valid ||
			!taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != task.ErrorCodeCancelUnconfirmed {
			t.Fatalf("task after reconcile = %+v, want failed cancel_unconfirmed", taskRow)
		}
		attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
		if attemptRow.Status != string(task.AttemptLeaseExpired) ||
			!attemptRow.ErrorCode.Valid || attemptRow.ErrorCode.String != task.ErrorCodeCancelUnconfirmed ||
			!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(task.StatusFailed) {
			t.Fatalf("attempt after reconcile = %+v", attemptRow)
		}
		if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
			t.Fatalf("leases = %d, want 0", n)
		}
		if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
			t.Fatalf("quota_reservations = %d, want 0", n)
		}
		assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})

		evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
		if len(evs) != 3 || evs[2].Kind != string(events.KindTaskFailed) {
			t.Fatalf("events = %d, want last task.failed", len(evs))
		}
		payload := eventPayloadMap(t, evs[2])
		requireDetailString(t, payload, "from_status", "cancelling")
		requireDetailString(t, payload, "to_status", "failed")
		requireDetailString(t, payload, "attempt_status", "lease_expired")
		requireDetailString(t, payload, "error_code", "cancel_unconfirmed")
		requireDetailString(t, payload, "execution_cleanup_status", "unknown")
		requirePayloadBool(t, payload, "termination_confirmed", false)
		requirePayloadAbsent(t, payload, "retry_exhausted")
		requirePayloadAbsent(t, payload, "outcome")
		f.db.AssertQuotaInvariants(t, f.ctx)
	})

	t.Run("cancel_requested_at while still leased", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		if _, err := f.db.Pool.Exec(f.ctx,
			`UPDATE tasks SET cancel_requested_at = clock_timestamp() WHERE id = $1`, f.taskID); err != nil {
			t.Fatalf("set cancel_requested_at: %v", err)
		}
		expireLeaseDirect(t, f.ctx, f.db, f.taskID)

		r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
		result, err := r.ReconcileOnce(f.ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if result != (ReconcileResult{ExpiredLeases: 1}) {
			t.Fatalf("result = %+v, want ExpiredLeases=1", result)
		}

		taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
		if taskRow.Status != string(task.StatusFailed) ||
			taskRow.CurrentAttemptID.Valid ||
			!taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != task.ErrorCodeCancelUnconfirmed {
			t.Fatalf("task after reconcile = %+v, want failed cancel_unconfirmed", taskRow)
		}
		attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
		if attemptRow.Status != string(task.AttemptLeaseExpired) ||
			!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(task.StatusFailed) {
			t.Fatalf("attempt after reconcile = %+v", attemptRow)
		}
		evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
		if len(evs) != 2 || evs[1].Kind != string(events.KindTaskFailed) {
			t.Fatalf("events = %d, want last task.failed", len(evs))
		}
		payload := eventPayloadMap(t, evs[1])
		requireDetailString(t, payload, "from_status", "leased")
		requireDetailString(t, payload, "error_code", "cancel_unconfirmed")
		requireDetailString(t, payload, "attempt_status", "lease_expired")
		requirePayloadAbsent(t, payload, "retry_exhausted")
		f.db.AssertQuotaInvariants(t, f.ctx)
	})
}

func TestReconcileOnceRequeuesDueRetryWaitTask(t *testing.T) {
	t.Run("due", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		svc := newCompleteService(f.db.Pool, testJitter(0.5))
		req := completeRequestFromFixture(f, task.OutcomeFailed)
		req.ErrorCode = task.ErrorCodeTimeout
		if _, err := svc.Complete(f.ctx, req); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusRetryWait) {
			t.Fatalf("task status after Complete = %s, want retry_wait", taskRow.Status)
		}
		if _, err := f.db.Pool.Exec(f.ctx,
			`UPDATE tasks SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1`, f.taskID); err != nil {
			t.Fatalf("make retry_wait due: %v", err)
		}

		r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
		result, err := r.ReconcileOnce(f.ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if result != (ReconcileResult{Requeued: 1}) {
			t.Fatalf("result = %+v, want Requeued=1", result)
		}
		taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
		if taskRow.Status != string(task.StatusQueued) || taskRow.Version != 5 ||
			taskRow.CurrentAttemptID.Valid {
			t.Fatalf("task after requeue = %+v, want queued/5 with NULL current_attempt_id", taskRow)
		}
		evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
		if len(evs) != 4 || evs[3].Kind != string(events.KindTaskRequeued) {
			t.Fatalf("events = %d, want last task.requeued", len(evs))
		}
		if evs[3].AttemptID.Valid {
			t.Fatalf("task.requeued attempt_id = %+v, want NULL", evs[3].AttemptID)
		}
		payload := eventPayloadMap(t, evs[3])
		requireDetailString(t, payload, "from_status", "retry_wait")
		requireDetailString(t, payload, "to_status", "queued")

		again, err := r.ReconcileOnce(f.ctx)
		if err != nil {
			t.Fatalf("second ReconcileOnce: %v", err)
		}
		if again != (ReconcileResult{}) {
			t.Fatalf("second result = %+v, want zero", again)
		}
		f.db.AssertQuotaInvariants(t, f.ctx)
	})

	t.Run("not due", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		svc := newCompleteService(f.db.Pool, testJitter(0.5))
		req := completeRequestFromFixture(f, task.OutcomeFailed)
		req.ErrorCode = task.ErrorCodeTimeout
		if _, err := svc.Complete(f.ctx, req); err != nil {
			t.Fatalf("Complete: %v", err)
		}

		r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
		result, err := r.ReconcileOnce(f.ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if result != (ReconcileResult{}) {
			t.Fatalf("result = %+v, want zero while next_run_at is in the future", result)
		}
		taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
		if taskRow.Status != string(task.StatusRetryWait) || taskRow.Version != 4 {
			t.Fatalf("task = %s version %d, want unchanged retry_wait/4", taskRow.Status, taskRow.Version)
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 3 {
			t.Fatalf("events = %d, want 3", n)
		}
	})
}

func TestReconcileOnceSkipsLockedOrRenewedCandidates(t *testing.T) {
	t.Run("locked task row is skipped", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		expireLeaseDirect(t, f.ctx, f.db, f.taskID)

		conn := f.db.Conn(t)
		lockTx, err := conn.Begin(f.ctx)
		if err != nil {
			t.Fatalf("begin task lock tx: %v", err)
		}
		defer func() { _ = lockTx.Rollback(f.ctx) }()
		var lockedID uuid.UUID
		if err := lockTx.QueryRow(f.ctx, `SELECT id FROM tasks WHERE id = $1 FOR UPDATE`, f.taskID).Scan(&lockedID); err != nil {
			t.Fatalf("lock task row: %v", err)
		}

		r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
		// LockTaskByIDSkipLocked skips the locked row without blocking.
		result, err := r.ReconcileOnce(f.ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce while task locked: %v", err)
		}
		if result != (ReconcileResult{Skipped: 1}) {
			t.Fatalf("result while task locked = %+v, want Skipped=1", result)
		}
		if attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID); attemptRow.Status != string(task.AttemptRunning) {
			t.Fatalf("attempt = %s, want unchanged running", attemptRow.Status)
		}
		if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusRunning) || taskRow.Version != 3 {
			t.Fatalf("task = %s version %d, want unchanged running/3", taskRow.Status, taskRow.Version)
		}
		if _, found := getLeaseRow(t, f.ctx, f.db, f.taskID); !found {
			t.Fatal("lease missing after skipped reconcile")
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 2 {
			t.Fatalf("events = %d, want 2", n)
		}

		if err := lockTx.Rollback(f.ctx); err != nil {
			t.Fatalf("release task lock: %v", err)
		}
		result, err = r.ReconcileOnce(f.ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce after unlock: %v", err)
		}
		if result != (ReconcileResult{ExpiredLeases: 1}) {
			t.Fatalf("result after unlock = %+v, want ExpiredLeases=1", result)
		}
		if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusRetryWait) {
			t.Fatalf("task = %s after unlock, want retry_wait", taskRow.Status)
		}
	})

	t.Run("lease renewed while waiting is skipped", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		expireLeaseDirect(t, f.ctx, f.db, f.taskID)

		conn := f.db.Conn(t)
		lockTx, err := conn.Begin(f.ctx)
		if err != nil {
			t.Fatalf("begin attempt lock tx: %v", err)
		}
		defer func() { _ = lockTx.Rollback(f.ctx) }()
		var lockedAttempt uuid.UUID
		if err := lockTx.QueryRow(f.ctx, `SELECT id FROM attempts WHERE id = $1 FOR UPDATE`, f.lease.AttemptID).Scan(&lockedAttempt); err != nil {
			t.Fatalf("lock attempt row: %v", err)
		}

		type result struct {
			reconcile ReconcileResult
			err       error
		}
		done := make(chan result, 1)
		r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
		reconcileCtx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
		defer cancel()
		go func() {
			res, err := r.ReconcileOnce(reconcileCtx)
			done <- result{reconcile: res, err: err}
		}()

		// The candidate locks Task first (skip locked, succeeds) and then blocks
		// on LockAttemptByID while this connection holds the Attempt row.
		waitForBlockedLock(t, f.ctx, f.db, "attempts")
		if _, err := f.db.Pool.Exec(f.ctx, `
			UPDATE leases
			SET expires_at = clock_timestamp() + interval '1 minute',
			    heartbeat_at = clock_timestamp()
			WHERE task_id = $1
		`, f.taskID); err != nil {
			t.Fatalf("renew lease while reconcile waits: %v", err)
		}
		if err := lockTx.Rollback(f.ctx); err != nil {
			t.Fatalf("release attempt lock: %v", err)
		}

		var got result
		select {
		case got = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("ReconcileOnce did not complete after releasing the attempt lock")
		}
		if got.err != nil {
			t.Fatalf("ReconcileOnce: %v", got.err)
		}
		// The renewed lease is re-checked against decision_time sampled after
		// the lock wait, so the candidate is skipped without writes.
		if got.reconcile != (ReconcileResult{Skipped: 1}) {
			t.Fatalf("result after renewal = %+v, want Skipped=1", got.reconcile)
		}
		if attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID); attemptRow.Status != string(task.AttemptRunning) {
			t.Fatalf("attempt = %s, want unchanged running", attemptRow.Status)
		}
		if _, found := getLeaseRow(t, f.ctx, f.db, f.taskID); !found {
			t.Fatal("lease missing after renewed-lease skip")
		}
		taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
		if taskRow.Status != string(task.StatusRunning) || taskRow.Version != 3 {
			t.Fatalf("task = %s version %d, want unchanged running/3", taskRow.Status, taskRow.Version)
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 2 {
			t.Fatalf("events = %d, want 2", n)
		}
	})
}

func TestReconcileOnceConcurrentSingleWinner(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	expireLeaseDirect(t, f.ctx, f.db, f.taskID)

	reconcilers := []*Reconciler{
		{DB: f.db.NewPool(t), Jitter: testJitter(0.5)},
		{DB: f.db.NewPool(t), Jitter: testJitter(0.5)},
	}
	type result struct {
		reconcile ReconcileResult
		err       error
	}
	results := make([]result, len(reconcilers))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, r := range reconcilers {
		wg.Add(1)
		go func(i int, r *Reconciler) {
			defer wg.Done()
			<-start
			res, err := r.ReconcileOnce(f.ctx)
			results[i] = result{reconcile: res, err: err}
		}(i, r)
	}
	close(start)
	wg.Wait()

	totalExpired := 0
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("ReconcileOnce[%d]: %v", i, res.err)
		}
		totalExpired += res.reconcile.ExpiredLeases
	}
	if totalExpired != 1 {
		t.Fatalf("ExpiredLeases total = %d, want exactly 1 (results=%+v)", totalExpired, results)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptLeaseExpired) ||
		!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(task.StatusRetryWait) {
		t.Fatalf("attempt after concurrent reconcile = %+v", attemptRow)
	}
	if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusRetryWait) {
		t.Fatalf("task = %s, want retry_wait", taskRow.Status)
	}
	if n := countRows(t, f.ctx, f.db, "events"); n != 3 {
		t.Fatalf("events = %d, want 3", n)
	}
	if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
		t.Fatalf("leases = %d, want 0", n)
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
		t.Fatalf("quota_reservations = %d, want 0", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})
	f.db.AssertQuotaInvariants(t, f.ctx)
}

// claimSecondStartedTask claims and starts a second task on the fixture's
// daemon so a single scan can hold two active attempts.
func claimSecondStartedTask(t *testing.T, f *claimedFixture, requestID string) (uuid.UUID, *ClaimedLease) {
	t.Helper()
	taskID := insertClaimTask(t, f.ctx, f.db, "codex")
	outcome, err := f.service.Claim(f.ctx, baseClaimRequest(claimTestDaemonID, f.incarnation, requestID))
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if outcome.Status != 200 || outcome.Lease == nil {
		t.Fatalf("second Claim outcome = %+v, want 200 with lease", outcome)
	}
	lease := outcome.Lease
	if _, err := (&StartService{DB: f.db.Pool}).Start(f.ctx, StartRequest{
		AttemptID:     lease.AttemptID,
		DaemonID:      claimTestDaemonID,
		IncarnationID: f.incarnation,
		Epoch:         lease.Epoch,
		Token:         lease.Token,
	}); err != nil {
		t.Fatalf("Start second attempt: %v", err)
	}
	return taskID, lease
}

func TestReconcileOnceContinuesAfterCandidateError(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)

	// Claim and start a second task on the same daemon so a single scan holds
	// two expired lease candidates.
	taskID2, _ := claimSecondStartedTask(t, f, "req-2")
	expireLeaseDirect(t, f.ctx, f.db, f.taskID)
	expireLeaseDirect(t, f.ctx, f.db, taskID2)

	pool := &failFirstCandidatePool{inner: f.db.Pool}
	r := &Reconciler{DB: pool, Jitter: testJitter(0.5)}
	result, err := r.ReconcileOnce(f.ctx)
	if err == nil {
		t.Fatal("ReconcileOnce error = nil, want the injected candidate transaction failure")
	}
	if !strings.Contains(err.Error(), "injected candidate transaction failure") {
		t.Fatalf("ReconcileOnce error = %v, want the injected candidate failure", err)
	}
	if !pool.failed.Load() {
		t.Fatal("injected candidate failure was never triggered")
	}
	// The failing candidate must not abort the batch: the other expired lease
	// is still recovered in the same scan.
	if result != (ReconcileResult{ExpiredLeases: 1}) {
		t.Fatalf("result = %+v, want ExpiredLeases=1 with remaining candidate processed", result)
	}

	recovered := 0
	stillRunning := 0
	for _, taskID := range []uuid.UUID{f.taskID, taskID2} {
		switch getTaskRow(t, f.ctx, f.db, taskID).Status {
		case string(task.StatusRetryWait):
			recovered++
		case string(task.StatusRunning):
			stillRunning++
		default:
			t.Fatalf("task %s in unexpected status %q", taskID, getTaskRow(t, f.ctx, f.db, taskID).Status)
		}
	}
	if recovered != 1 || stillRunning != 1 {
		t.Fatalf("recovered=%d stillRunning=%d, want exactly one of each", recovered, stillRunning)
	}
	// The untouched task keeps its lease for the next scan.
	if n := countRows(t, f.ctx, f.db, "leases"); n != 1 {
		t.Fatalf("leases = %d, want 1 (lease of the failed candidate kept)", n)
	}

	// A later scan (without the injected failure) recovers the remaining one.
	result, err = (&Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}).ReconcileOnce(f.ctx)
	if err != nil {
		t.Fatalf("follow-up ReconcileOnce: %v", err)
	}
	if result != (ReconcileResult{ExpiredLeases: 1}) {
		t.Fatalf("follow-up result = %+v, want ExpiredLeases=1", result)
	}
}

// failFirstCandidatePool fails the first candidate transaction Begin so a
// single candidate errors, and delegates the scan and remaining candidates.
// Candidate transactions enter through Begin (RunTxWithRetry); the lock-free
// candidate scan uses BeginTx with READ ONLY.
type failFirstCandidatePool struct {
	inner  store.Beginner
	failed atomic.Bool
}

func (p *failFirstCandidatePool) Begin(ctx context.Context) (pgx.Tx, error) {
	if p.failed.CompareAndSwap(false, true) {
		return nil, errors.New("injected candidate transaction failure")
	}
	return p.inner.Begin(ctx)
}

func (p *failFirstCandidatePool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	return p.inner.BeginTx(ctx, opts)
}

func TestStartReconcilerLoopRunsUntilContextCancelled(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	expireLeaseDirect(t, f.ctx, f.db, f.taskID)

	r := &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
	loopCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	StartReconcilerLoop(loopCtx, r, 30*time.Millisecond, log)

	waitForCondition(t, 5*time.Second, func() bool {
		return getTaskRow(t, f.ctx, f.db, f.taskID).Status == string(task.StatusRetryWait)
	}, "reconciler loop to recover the expired lease")

	cancel()
	time.Sleep(100 * time.Millisecond)

	// After cancellation the loop must no longer requeue due retry_wait tasks.
	if _, err := f.db.Pool.Exec(f.ctx,
		`UPDATE tasks SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1`, f.taskID); err != nil {
		t.Fatalf("make retry_wait due after cancel: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusRetryWait) {
		t.Fatalf("task = %s after loop cancellation, want retry_wait", taskRow.Status)
	}
	if evs := listTaskEvents(t, f.ctx, f.db, f.taskID); len(evs) != 3 {
		t.Fatalf("events = %d after loop cancellation, want 3", len(evs))
	}
}

// failFirstScanPool fails the first READ ONLY transaction so the first
// ReconcileOnce candidate scan errors, and delegates everything else.
type failFirstScanPool struct {
	inner  store.Beginner
	failed atomic.Bool
}

func (p *failFirstScanPool) Begin(ctx context.Context) (pgx.Tx, error) {
	return p.inner.Begin(ctx)
}

func (p *failFirstScanPool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	if opts.AccessMode == pgx.ReadOnly && p.failed.CompareAndSwap(false, true) {
		return nil, errors.New("injected reconcile scan failure")
	}
	return p.inner.BeginTx(ctx, opts)
}

func TestStartReconcilerLoopContinuesAfterScanError(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	expireLeaseDirect(t, f.ctx, f.db, f.taskID)

	pool := &failFirstScanPool{inner: f.db.Pool}
	r := &Reconciler{DB: pool, Jitter: testJitter(0.5)}
	loopCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	StartReconcilerLoop(loopCtx, r, 30*time.Millisecond, log)

	waitForCondition(t, 5*time.Second, func() bool {
		return getTaskRow(t, f.ctx, f.db, f.taskID).Status == string(task.StatusRetryWait)
	}, "reconciler loop to keep running after the injected scan error")
	cancel()
	time.Sleep(100 * time.Millisecond)
	if !pool.failed.Load() {
		t.Fatal("injected scan failure was never triggered")
	}
}

// lockedBuffer is a concurrency-safe slog output sink for loop tests.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestStartReconcilerLoopLogsPartialCountsOnCandidateError(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	taskID2, _ := claimSecondStartedTask(t, f, "req-2")
	expireLeaseDirect(t, f.ctx, f.db, f.taskID)
	expireLeaseDirect(t, f.ctx, f.db, taskID2)

	pool := &failFirstCandidatePool{inner: f.db.Pool}
	r := &Reconciler{DB: pool, Jitter: testJitter(0.5)}
	logs := &lockedBuffer{}
	loopCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	log := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	StartReconcilerLoop(loopCtx, r, 30*time.Millisecond, log)

	waitForCondition(t, 5*time.Second, func() bool {
		return strings.Contains(logs.String(), "reconciler scan failed")
	}, "reconciler loop to log the candidate failure")
	cancel()
	time.Sleep(100 * time.Millisecond)

	var failureLine string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "reconciler scan failed") {
			failureLine = line
			break
		}
	}
	if failureLine == "" {
		t.Fatal("no reconciler failure log line captured")
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(failureLine), &entry); err != nil {
		t.Fatalf("unmarshal failure log line %q: %v", failureLine, err)
	}
	if entry["msg"] != "reconciler scan failed" {
		t.Fatalf("log msg = %v, want reconciler scan failed", entry["msg"])
	}
	if errText, _ := entry["error"].(string); !strings.Contains(errText, "injected candidate transaction failure") {
		t.Fatalf("log error = %v, want injected candidate failure", entry["error"])
	}
	// The first candidate failed and the second was recovered in the same scan,
	// so the failure log must still report the partial counts.
	for key, want := range map[string]float64{"expired_leases": 1, "requeued": 0, "skipped": 0} {
		got, ok := entry[key].(float64)
		if !ok || got != want {
			t.Fatalf("log field %q = %v, want %v", key, entry[key], want)
		}
	}
}

func TestStartReconcilerLoopNoop(t *testing.T) {
	cases := []struct {
		name       string
		reconciler func(f *claimedFixture) *Reconciler
		interval   time.Duration
	}{
		{
			name:       "nil reconciler",
			reconciler: func(*claimedFixture) *Reconciler { return nil },
			interval:   20 * time.Millisecond,
		},
		{
			name: "non-positive interval",
			reconciler: func(f *claimedFixture) *Reconciler {
				return &Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}
			},
			interval: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			startClaimedAttempt(t, f)
			expireLeaseDirect(t, f.ctx, f.db, f.taskID)

			StartReconcilerLoop(f.ctx, tc.reconciler(f), tc.interval, nil)
			time.Sleep(120 * time.Millisecond)

			if attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID); attemptRow.Status != string(task.AttemptRunning) {
				t.Fatalf("attempt = %s, want unchanged running (loop should be a no-op)", attemptRow.Status)
			}
			if _, found := getLeaseRow(t, f.ctx, f.db, f.taskID); !found {
				t.Fatal("lease missing (loop should be a no-op)")
			}
			if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusRunning) || taskRow.Version != 3 {
				t.Fatalf("task = %s version %d, want unchanged running/3", taskRow.Status, taskRow.Version)
			}
			if n := countRows(t, f.ctx, f.db, "events"); n != 2 {
				t.Fatalf("events = %d, want 2", n)
			}
		})
	}
}

func TestReconcileOnceWithoutDatabase(t *testing.T) {
	result, err := (&Reconciler{}).ReconcileOnce(schedulerTestContext(t))
	if result != (ReconcileResult{}) {
		t.Fatalf("result = %+v, want zero", result)
	}
	requireSchedulerError(t, err, 500, CodeInternal)
}
