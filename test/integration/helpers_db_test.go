package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

func dbCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 60*time.Second)
}

func dbExec(t *testing.T, db *pg.DB, query string, args ...any) int64 {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	tag, err := db.Pool.Exec(ctx, query, args...)
	if err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
	return tag.RowsAffected()
}

func dbCount(t *testing.T, db *pg.DB, query string, args ...any) int {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	var n int64
	if err := db.Pool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	return int(n)
}

func countTasks(t *testing.T, db *pg.DB) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM tasks`)
}

func countAttempts(t *testing.T, db *pg.DB) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM attempts`)
}

func countClaimRequests(t *testing.T, db *pg.DB) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM claim_requests`)
}

func countLeases(t *testing.T, db *pg.DB) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM leases`)
}

func countReservations(t *testing.T, db *pg.DB) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM quota_reservations`)
}

func countReservationsForAttempt(t *testing.T, db *pg.DB, attemptID uuid.UUID) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM quota_reservations WHERE attempt_id = $1`, attemptID)
}

func countEvents(t *testing.T, db *pg.DB) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM events`)
}

func countEventsForTask(t *testing.T, db *pg.DB, taskID uuid.UUID) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM events WHERE task_id = $1`, taskID)
}

func countEventsForTaskKind(t *testing.T, db *pg.DB, taskID uuid.UUID, kind string) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM events WHERE task_id = $1 AND kind = $2`, taskID, kind)
}

func lockWaitCount(t *testing.T, db *pg.DB) int {
	t.Helper()
	return dbCount(t, db, lockWaitersSQL)
}

// lockWaitersSQL counts active lock waiters that target relations of the
// current test schema. The test database is shared by packages that run in
// parallel (schema-per-test), so an unscoped pg_stat_activity count would
// attribute other packages' waits to this test. A waiter counts when its
// pending lock is on a relation of the current schema (relation/tuple/
// extent locks carry the relation) or when it waits on a transactionid whose
// holder holds a granted lock on one of the schema's relations.
const lockWaitersSQL = `
	SELECT count(*) FROM pg_stat_activity a
	WHERE a.datname = current_database()
	  AND a.state = 'active'
	  AND a.wait_event_type = 'Lock'
	  AND EXISTS (
		SELECT 1
		FROM pg_locks l
		LEFT JOIN pg_class c ON c.oid = l.relation
		LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN pg_stat_activity holder ON holder.backend_xid = l.transactionid
		WHERE l.pid = a.pid AND NOT l.granted
		  AND (
			n.nspname = current_schema()
			OR (l.locktype = 'transactionid' AND EXISTS (
				SELECT 1 FROM pg_locks hl
				JOIN pg_class hc ON hc.oid = hl.relation
				JOIN pg_namespace hn ON hn.oid = hc.relnamespace
				WHERE hl.pid = holder.pid AND hl.granted AND hn.nspname = current_schema()
			))
		  )
	  )`

func quotaInUse(t *testing.T, db *pg.DB, scope string) int {
	t.Helper()
	q, ok := db.GetQuota(t, scope)
	if !ok {
		t.Fatalf("quota scope %q not found", scope)
	}
	return q.InUse
}

func requireQuota(t *testing.T, db *pg.DB, scope string, wantLimit, wantInUse int, label string) {
	t.Helper()
	q, ok := db.GetQuota(t, scope)
	if !ok {
		t.Fatalf("%s: quota scope %q not found", label, scope)
	}
	if q.Limit != wantLimit || q.InUse != wantInUse {
		t.Fatalf("%s: quota %q = (limit=%d, in_use=%d), want (limit=%d, in_use=%d)",
			label, scope, q.Limit, q.InUse, wantLimit, wantInUse)
	}
}

// resetTaskData clears all task-scoped rows while keeping daemons, api_tokens
// and quota rows (in_use reset to 0).
func resetTaskData(t *testing.T, db *pg.DB) {
	t.Helper()
	dbExec(t, db, `TRUNCATE TABLE events, claim_requests, leases, quota_reservations, attempts, tasks RESTART IDENTITY CASCADE`)
	dbExec(t, db, `UPDATE quotas SET in_use = 0`)
}

// requireNoTaskSideEffects asserts attempts/leases/reservations are zero and
// the task row was not modified (used by error-path tests).
func requireTaskUntouched(t *testing.T, db *pg.DB, taskID uuid.UUID, wantStatus string, wantFencingEpoch, wantVersion int64, label string) {
	t.Helper()
	row := getTaskRow(t, db, taskID)
	if row.Status != wantStatus {
		t.Fatalf("%s: task status = %q, want %q", label, row.Status, wantStatus)
	}
	if row.FencingEpoch != wantFencingEpoch {
		t.Fatalf("%s: task fencing_epoch = %d, want %d", label, row.FencingEpoch, wantFencingEpoch)
	}
	if row.Version != wantVersion {
		t.Fatalf("%s: task version = %d, want %d", label, row.Version, wantVersion)
	}
	if row.CurrentAttemptID.Valid {
		t.Fatalf("%s: task current_attempt_id was set", label)
	}
	if n := countAttempts(t, db); n != 0 {
		t.Fatalf("%s: attempts = %d, want 0", label, n)
	}
	if n := countLeases(t, db); n != 0 {
		t.Fatalf("%s: leases = %d, want 0", label, n)
	}
	if n := countClaimRequests(t, db); n != 0 {
		t.Fatalf("%s: claim_requests = %d, want 0", label, n)
	}
	if n := countReservations(t, db); n != 0 {
		t.Fatalf("%s: quota_reservations = %d, want 0", label, n)
	}
	if n := countEventsForTask(t, db, taskID); n != 0 {
		t.Fatalf("%s: task events = %d, want 0", label, n)
	}
}

// --- Row structs ---

type taskDBRow struct {
	ID                uuid.UUID
	Status            string
	ErrorCode         pgtype.Text
	CurrentAttemptID  uuid.NullUUID
	Version           int64
	FencingEpoch      int64
	EventSeq          int64
	CancelRequestedAt pgtype.Timestamptz
	NextRunAt         time.Time
	MaxAttempts       int32
	Priority          int32
	Provider          string
	Instruction       string
	InstructionSHA256 []byte
}

func getTaskRow(t *testing.T, db *pg.DB, taskID uuid.UUID) taskDBRow {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	var r taskDBRow
	err := db.Pool.QueryRow(ctx, `
		SELECT id, status, error_code, current_attempt_id, version, fencing_epoch, event_seq,
		       cancel_requested_at, next_run_at, max_attempts, priority, provider, instruction, instruction_sha256
		FROM tasks WHERE id = $1`, taskID).Scan(
		&r.ID, &r.Status, &r.ErrorCode, &r.CurrentAttemptID, &r.Version, &r.FencingEpoch, &r.EventSeq,
		&r.CancelRequestedAt, &r.NextRunAt, &r.MaxAttempts, &r.Priority, &r.Provider, &r.Instruction, &r.InstructionSHA256)
	if err != nil {
		t.Fatalf("load task %s: %v", taskID, err)
	}
	return r
}

type attemptDBRow struct {
	ID                     uuid.UUID
	TaskID                 uuid.UUID
	AttemptNo              int32
	DaemonID               string
	IncarnationID          uuid.UUID
	LeaseTokenHash         []byte
	LeaseKeyVersion        int32
	FenceEpoch             int64
	Status                 string
	StartedAt              pgtype.Timestamptz
	FinishedAt             pgtype.Timestamptz
	ExitCode               pgtype.Int4
	ErrorCode              pgtype.Text
	TerminationResult      pgtype.Text
	TerminationConfirmed   bool
	ExecutionCleanupStatus string
	ResultFingerprint      []byte
	CommittedTaskStatus    pgtype.Text
	CreatedAt              time.Time
}

func getAttemptRow(t *testing.T, db *pg.DB, attemptID uuid.UUID) attemptDBRow {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	var r attemptDBRow
	err := db.Pool.QueryRow(ctx, `
		SELECT id, task_id, attempt_no, daemon_id, incarnation_id, lease_token_hash, lease_key_version,
		       fence_epoch, status, started_at, finished_at, exit_code, error_code, termination_result,
		       termination_confirmed, execution_cleanup_status, result_fingerprint, committed_task_status, created_at
		FROM attempts WHERE id = $1`, attemptID).Scan(
		&r.ID, &r.TaskID, &r.AttemptNo, &r.DaemonID, &r.IncarnationID, &r.LeaseTokenHash, &r.LeaseKeyVersion,
		&r.FenceEpoch, &r.Status, &r.StartedAt, &r.FinishedAt, &r.ExitCode, &r.ErrorCode, &r.TerminationResult,
		&r.TerminationConfirmed, &r.ExecutionCleanupStatus, &r.ResultFingerprint, &r.CommittedTaskStatus, &r.CreatedAt)
	if err != nil {
		t.Fatalf("load attempt %s: %v", attemptID, err)
	}
	return r
}

type leaseDBRow struct {
	TaskID        uuid.UUID
	AttemptID     uuid.UUID
	OwnerDaemonID string
	Epoch         int64
	TokenHash     []byte
	KeyVersion    int32
	ExpiresAt     time.Time
	HeartbeatAt   time.Time
}

func getLeaseRow(t *testing.T, db *pg.DB, taskID uuid.UUID) (leaseDBRow, bool) {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	var r leaseDBRow
	err := db.Pool.QueryRow(ctx, `
		SELECT task_id, attempt_id, owner_daemon_id, epoch, token_hash, key_version, expires_at, heartbeat_at
		FROM leases WHERE task_id = $1`, taskID).Scan(
		&r.TaskID, &r.AttemptID, &r.OwnerDaemonID, &r.Epoch, &r.TokenHash, &r.KeyVersion, &r.ExpiresAt, &r.HeartbeatAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return leaseDBRow{}, false
		}
		t.Fatalf("load lease for task %s: %v", taskID, err)
	}
	return r, true
}

func daemonStatus(t *testing.T, db *pg.DB, daemonID string) string {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	var status string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM daemons WHERE id = $1`, daemonID).Scan(&status); err != nil {
		t.Fatalf("load daemon %q status: %v", daemonID, err)
	}
	return status
}

func daemonCurrentIncarnation(t *testing.T, db *pg.DB, daemonID string) uuid.UUID {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	var inc uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT current_incarnation_id FROM daemons WHERE id = $1`, daemonID).Scan(&inc); err != nil {
		t.Fatalf("load daemon %q incarnation: %v", daemonID, err)
	}
	return inc
}

func requireDaemonIncarnation(t *testing.T, db *pg.DB, daemonID string, want uuid.UUID, label string) {
	t.Helper()
	got := daemonCurrentIncarnation(t, db, daemonID)
	if got != want {
		t.Fatalf("%s: daemon %q current_incarnation_id = %s, want %s", label, daemonID, got, want)
	}
}

// --- Seeding and time helpers ---

// seedQueuedTask inserts a queued task directly (no task.created event) with a
// past next_run_at so it is immediately claimable. event_seq starts at 0.
func seedQueuedTask(t *testing.T, db *pg.DB, provider string, maxAttempts, priority int32) (uuid.UUID, string) {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("new task id: %v", err)
	}
	instruction := "seeded integration task " + id.String()
	sum := sha256.Sum256([]byte(instruction))
	ctx, cancel := dbCtx()
	defer cancel()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status, priority, max_attempts, next_run_at)
		VALUES ($1, $2, $3, $4, $5, $6, 'queued', $7, $8, clock_timestamp() - interval '1 second')`,
		id, provider, pg.DefaultRepoURL, pg.DefaultRef, instruction, sum[:], priority, maxAttempts); err != nil {
		t.Fatalf("seed queued task: %v", err)
	}
	return id, instruction
}

func expireLeaseNow(t *testing.T, db *pg.DB, taskID uuid.UUID) {
	t.Helper()
	affected := dbExec(t, db, `UPDATE leases SET expires_at = clock_timestamp() - interval '1 second' WHERE task_id = $1`, taskID)
	if affected != 1 {
		t.Fatalf("expire lease for task %s: affected %d rows, want 1", taskID, affected)
	}
}

func makeRetryDue(t *testing.T, db *pg.DB, taskID uuid.UUID) {
	t.Helper()
	affected := dbExec(t, db, `UPDATE tasks SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1 AND status = 'retry_wait'`, taskID)
	if affected != 1 {
		t.Fatalf("make retry due for task %s: affected %d rows, want 1", taskID, affected)
	}
}

func deferAllTasks(t *testing.T, db *pg.DB) {
	t.Helper()
	dbExec(t, db, `UPDATE tasks SET next_run_at = clock_timestamp() + interval '1 hour' WHERE status = 'queued'`)
}

func dbNow(t *testing.T, db *pg.DB) time.Time {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	var now time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		t.Fatalf("read db clock: %v", err)
	}
	return now
}

func waitUntil(t *testing.T, timeout time.Duration, label string, cond func(ctx context.Context) (bool, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var lastErr error
	for {
		ok, err := cond(ctx)
		if err == nil && ok {
			return
		}
		lastErr = err
		select {
		case <-ctx.Done():
			if lastErr != nil {
				t.Fatalf("%s: timed out waiting (last error: %v)", label, lastErr)
			}
			t.Fatalf("%s: timed out waiting", label)
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func waitLeaseExpired(t *testing.T, db *pg.DB, taskID uuid.UUID) {
	t.Helper()
	waitUntil(t, 15*time.Second, "lease expiry of task "+taskID.String(), func(ctx context.Context) (bool, error) {
		var expired bool
		if err := db.Pool.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM leases WHERE task_id = $1 AND expires_at <= clock_timestamp())`,
			taskID).Scan(&expired); err != nil {
			return false, err
		}
		return expired, nil
	})
}

// waitPastLeaseExpiry additionally requires the database clock to be clearly
// past the lease's expires_at, so a lock-woken request observes an expired lease.
func waitPastLeaseExpiry(t *testing.T, db *pg.DB, taskID uuid.UUID) time.Time {
	t.Helper()
	waitUntil(t, 15*time.Second, "database clock past lease expiry of task "+taskID.String(), func(ctx context.Context) (bool, error) {
		var ok bool
		if err := db.Pool.QueryRow(ctx,
			`SELECT clock_timestamp() > (SELECT expires_at FROM leases WHERE task_id = $1) + interval '50 milliseconds'`,
			taskID).Scan(&ok); err != nil {
			return false, err
		}
		return ok, nil
	})
	return dbNow(t, db)
}

// --- Reconciler and invariant helpers ---

func reconcileOnce(t *testing.T, api *pgapi.API) scheduler.ReconcileResult {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	res, err := api.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	return res
}

func reconcileOnceDB(t *testing.T, db *pg.DB) scheduler.ReconcileResult {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	res, err := newDirectReconciler(db).ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce(db): %v", err)
	}
	return res
}

func newDirectReconciler(db *pg.DB) *scheduler.Reconciler {
	return &scheduler.Reconciler{
		DB:        db.Pool,
		Jitter:    task.NewSeededJitter(1),
		BatchSize: scheduler.DefaultReconcileBatchSize,
	}
}

func verifyQuotaInvariants(t *testing.T, db *pg.DB) {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	if err := store.VerifyQuotaInvariants(ctx, db.Pool); err != nil {
		t.Fatalf("VerifyQuotaInvariants: %v", err)
	}
}

func verifyLeaseKeyInvariants(t *testing.T, db *pg.DB, secrets map[int][]byte) {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	if err := store.VerifyLeaseKeyInvariants(ctx, db.Pool, secrets); err != nil {
		t.Fatalf("VerifyLeaseKeyInvariants: %v", err)
	}
}

// assertCurrentAttemptConsistency enforces the ownership/lease invariant:
// active tasks have current_attempt_id and a matching lease row, terminal or
// waiting tasks have no current_attempt_id and no lease row, and no orphan
// leases exist.
func assertCurrentAttemptConsistency(t *testing.T, db *pg.DB, label string) {
	t.Helper()
	ctx, cancel := dbCtx()
	defer cancel()
	var activeMismatch, inactiveMismatch, orphanLease, leaseMismatch int64
	err := db.Pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM tasks t WHERE t.status IN ('leased','running','cancelling') AND (
				t.current_attempt_id IS NULL
				OR NOT EXISTS (SELECT 1 FROM leases l WHERE l.task_id = t.id AND l.attempt_id = t.current_attempt_id)
			)),
			(SELECT count(*) FROM tasks t WHERE t.status NOT IN ('leased','running','cancelling') AND (
				t.current_attempt_id IS NOT NULL
				OR EXISTS (SELECT 1 FROM leases l WHERE l.task_id = t.id)
			)),
			(SELECT count(*) FROM leases l WHERE NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id = l.task_id)),
			(SELECT count(*) FROM leases l JOIN tasks t ON t.id = l.task_id
				WHERE t.current_attempt_id IS NULL OR t.current_attempt_id <> l.attempt_id)
	`).Scan(&activeMismatch, &inactiveMismatch, &orphanLease, &leaseMismatch)
	if err != nil {
		t.Fatalf("%s: consistency query failed: %v", label, err)
	}
	if activeMismatch+inactiveMismatch+orphanLease+leaseMismatch > 0 {
		t.Fatalf("%s: current_attempt/lease consistency violated: active_mismatch=%d inactive_mismatch=%d orphan_lease=%d lease_mismatch=%d",
			label, activeMismatch, inactiveMismatch, orphanLease, leaseMismatch)
	}
}

// --- Row equality helpers (never print instruction or token contents) ---

func timestamptzEqual(a, b pgtype.Timestamptz) bool {
	if a.Valid != b.Valid {
		return false
	}
	if !a.Valid {
		return true
	}
	return a.Time.Equal(b.Time)
}

func textEqual(a, b pgtype.Text) bool {
	return a.Valid == b.Valid && (!a.Valid || a.String == b.String)
}

func int4Equal(a, b pgtype.Int4) bool {
	return a.Valid == b.Valid && (!a.Valid || a.Int32 == b.Int32)
}

func requireTaskRowEqual(t *testing.T, got, want taskDBRow, label string) {
	t.Helper()
	if got.ID != want.ID ||
		got.Status != want.Status ||
		!textEqual(got.ErrorCode, want.ErrorCode) ||
		got.CurrentAttemptID != want.CurrentAttemptID ||
		got.Version != want.Version ||
		got.FencingEpoch != want.FencingEpoch ||
		got.EventSeq != want.EventSeq ||
		!timestamptzEqual(got.CancelRequestedAt, want.CancelRequestedAt) ||
		!got.NextRunAt.Equal(want.NextRunAt) ||
		got.MaxAttempts != want.MaxAttempts ||
		got.Priority != want.Priority ||
		got.Provider != want.Provider ||
		got.Instruction != want.Instruction ||
		!bytes.Equal(got.InstructionSHA256, want.InstructionSHA256) {
		t.Fatalf("%s: task row changed unexpectedly (status %s->%s, version %d->%d, event_seq %d->%d, fencing_epoch %d->%d)",
			label, want.Status, got.Status, want.Version, got.Version, want.EventSeq, got.EventSeq, want.FencingEpoch, got.FencingEpoch)
	}
}

func requireAttemptRowEqual(t *testing.T, got, want attemptDBRow, label string) {
	t.Helper()
	if got.ID != want.ID ||
		got.TaskID != want.TaskID ||
		got.AttemptNo != want.AttemptNo ||
		got.DaemonID != want.DaemonID ||
		got.IncarnationID != want.IncarnationID ||
		!bytes.Equal(got.LeaseTokenHash, want.LeaseTokenHash) ||
		got.LeaseKeyVersion != want.LeaseKeyVersion ||
		got.FenceEpoch != want.FenceEpoch ||
		got.Status != want.Status ||
		!timestamptzEqual(got.StartedAt, want.StartedAt) ||
		!timestamptzEqual(got.FinishedAt, want.FinishedAt) ||
		!int4Equal(got.ExitCode, want.ExitCode) ||
		!textEqual(got.ErrorCode, want.ErrorCode) ||
		!textEqual(got.TerminationResult, want.TerminationResult) ||
		got.TerminationConfirmed != want.TerminationConfirmed ||
		got.ExecutionCleanupStatus != want.ExecutionCleanupStatus ||
		!bytes.Equal(got.ResultFingerprint, want.ResultFingerprint) ||
		!textEqual(got.CommittedTaskStatus, want.CommittedTaskStatus) ||
		!got.CreatedAt.Equal(want.CreatedAt) {
		t.Fatalf("%s: attempt row changed unexpectedly (status %s->%s, error_code changed=%t, fingerprint changed=%t, finished_at changed=%t)",
			label, want.Status, got.Status, !textEqual(got.ErrorCode, want.ErrorCode),
			!bytes.Equal(got.ResultFingerprint, want.ResultFingerprint), !timestamptzEqual(got.FinishedAt, want.FinishedAt))
	}
}

func requireLeaseRowEqual(t *testing.T, got, want leaseDBRow, label string) {
	t.Helper()
	if got.TaskID != want.TaskID ||
		got.AttemptID != want.AttemptID ||
		got.OwnerDaemonID != want.OwnerDaemonID ||
		got.Epoch != want.Epoch ||
		!bytes.Equal(got.TokenHash, want.TokenHash) ||
		got.KeyVersion != want.KeyVersion ||
		!got.ExpiresAt.Equal(want.ExpiresAt) ||
		!got.HeartbeatAt.Equal(want.HeartbeatAt) {
		t.Fatalf("%s: lease row changed unexpectedly (epoch %d->%d, expires_at changed=%t, heartbeat_at changed=%t)",
			label, want.Epoch, got.Epoch, !got.ExpiresAt.Equal(want.ExpiresAt), !got.HeartbeatAt.Equal(want.HeartbeatAt))
	}
}

func requireNoLease(t *testing.T, db *pg.DB, taskID uuid.UUID, label string) {
	t.Helper()
	if _, ok := getLeaseRow(t, db, taskID); ok {
		t.Fatalf("%s: lease row still exists for task %s", label, taskID)
	}
}

func requireNoReservations(t *testing.T, db *pg.DB, label string) {
	t.Helper()
	if n := countReservations(t, db); n != 0 {
		t.Fatalf("%s: quota_reservations = %d, want 0", label, n)
	}
}

func requireNoLeases(t *testing.T, db *pg.DB, label string) {
	t.Helper()
	if n := countLeases(t, db); n != 0 {
		t.Fatalf("%s: leases = %d, want 0", label, n)
	}
}

func requireTaskStatus(t *testing.T, db *pg.DB, taskID uuid.UUID, want, label string) taskDBRow {
	t.Helper()
	row := getTaskRow(t, db, taskID)
	if row.Status != want {
		t.Fatalf("%s: task status = %q, want %q", label, row.Status, want)
	}
	return row
}
