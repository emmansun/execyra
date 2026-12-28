package scheduler

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

// testJitter is a deterministic JitterSource: 0.5 yields u=0 and zero jitter.
type testJitter float64

func (j testJitter) Float64() float64 { return float64(j) }

func heartbeatRequestFromFixture(f *claimedFixture) HeartbeatRequest {
	return HeartbeatRequest{
		AttemptID:     f.lease.AttemptID,
		DaemonID:      claimTestDaemonID,
		IncarnationID: f.incarnation,
		Epoch:         f.lease.Epoch,
		Token:         f.lease.Token,
	}
}

func startRequestFromFixture(f *claimedFixture) StartRequest {
	return StartRequest{
		AttemptID:     f.lease.AttemptID,
		DaemonID:      claimTestDaemonID,
		IncarnationID: f.incarnation,
		Epoch:         f.lease.Epoch,
		Token:         f.lease.Token,
	}
}

func completeRequestFromFixture(f *claimedFixture, outcome task.Outcome) CompleteRequest {
	return CompleteRequest{
		AttemptID:     f.lease.AttemptID,
		DaemonID:      claimTestDaemonID,
		IncarnationID: f.incarnation,
		Epoch:         f.lease.Epoch,
		Token:         f.lease.Token,
		Outcome:       outcome,
	}
}

func newCompleteService(db store.Beginner, jitter task.JitterSource) *CompleteService {
	return &CompleteService{DB: db, Jitter: jitter}
}

func startClaimedAttempt(t *testing.T, f *claimedFixture) *StartOutcome {
	t.Helper()
	outcome, err := (&StartService{DB: f.db.Pool}).Start(f.ctx, startRequestFromFixture(f))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return outcome
}

// markTaskCancellingDirect commits the cancellation intent (leased/running ->
// cancelling with cancel_requested_at set) the same way the management cancel
// path does, so Complete/Heartbeat/Start can observe a committed intent.
func markTaskCancellingDirect(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID) {
	t.Helper()
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin mark cancelling tx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := store.New(tx)
	row, err := q.LockTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("lock task for cancel: %v", err)
	}
	status, err := task.ParseStatus(row.Status)
	if err != nil {
		t.Fatalf("parse task status: %v", err)
	}
	nowRow, err := q.GetDatabaseClock(ctx)
	if err != nil || !nowRow.Valid {
		t.Fatalf("read database clock: %v (valid=%v)", err, nowRow.Valid)
	}
	if _, err := store.MarkTaskCancelling(ctx, tx, store.MarkTaskCancellingParams{
		TaskID:          taskID,
		ExpectedStatus:  status,
		ExpectedVersion: row.Version,
		DecisionTime:    nowRow.Time,
	}); err != nil {
		t.Fatalf("mark task cancelling: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit mark cancelling: %v", err)
	}
}

// expireLeaseDirect moves the lease expiry into the past without touching the
// Task or Attempt rows, simulating a Daemon that stopped heartbeating.
func expireLeaseDirect(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID) {
	t.Helper()
	if _, err := db.Pool.Exec(ctx, `
		UPDATE leases
		SET expires_at = clock_timestamp() - interval '1 second',
		    heartbeat_at = clock_timestamp() - interval '1 minute'
		WHERE task_id = $1
	`, taskID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
}

func listTaskEvents(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID) []store.Event {
	t.Helper()
	evs, err := store.New(db.Pool).ListEventsByTaskAfter(ctx, store.ListEventsByTaskAfterParams{
		TaskID:  taskID,
		TaskSeq: 0,
		Limit:   100,
	})
	if err != nil {
		t.Fatalf("ListEventsByTaskAfter: %v", err)
	}
	return evs
}

func eventPayloadMap(t *testing.T, ev store.Event) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(ev.Payload, &payload); err != nil {
		t.Fatalf("unmarshal event payload: %v", err)
	}
	return payload
}

func getTaskRow(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID) store.Task {
	t.Helper()
	row, err := store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("GetTaskByID: %v", err)
	}
	return row
}

func getAttemptRow(t *testing.T, ctx context.Context, db *pg.DB, attemptID uuid.UUID) store.Attempt {
	t.Helper()
	row, err := store.New(db.Pool).GetAttemptByID(ctx, attemptID)
	if err != nil {
		t.Fatalf("GetAttemptByID: %v", err)
	}
	return row
}

func getDaemonRow(t *testing.T, ctx context.Context, db *pg.DB, daemonID string) store.Daemon {
	t.Helper()
	row, err := store.New(db.Pool).GetDaemonByID(ctx, daemonID)
	if err != nil {
		t.Fatalf("GetDaemonByID: %v", err)
	}
	return row
}

func getLeaseRow(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID) (store.Lease, bool) {
	t.Helper()
	row, err := store.New(db.Pool).GetLeaseByTaskID(ctx, taskID)
	if err != nil {
		return store.Lease{}, false
	}
	return row, true
}

// waitForCondition polls cond until it returns true or timeout elapses.
func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

const testLeaseSecret = "0123456789abcdef0123456789abcdef"

// testLeaseSecrets is the key-version map matching newTestTokenManager, for
// AssertLeaseKeyInvariants.
func testLeaseSecrets() map[int][]byte {
	return map[int][]byte{1: []byte(testLeaseSecret)}
}

func requirePayloadNumber(t *testing.T, payload map[string]any, key string, want float64) {
	t.Helper()
	got, ok := payload[key].(float64)
	if !ok || got != want {
		t.Fatalf("payload[%q] = %v, want %v", key, payload[key], want)
	}
}

func requirePayloadBool(t *testing.T, payload map[string]any, key string, want bool) {
	t.Helper()
	got, ok := payload[key].(bool)
	if !ok || got != want {
		t.Fatalf("payload[%q] = %v, want %v", key, payload[key], want)
	}
}

func requirePayloadAbsent(t *testing.T, payload map[string]any, key string) {
	t.Helper()
	if v, ok := payload[key]; ok {
		t.Fatalf("payload[%q] = %v, want omitted", key, v)
	}
}

func requirePayloadTime(t *testing.T, payload map[string]any, key string, want time.Time) {
	t.Helper()
	raw, ok := payload[key].(string)
	if !ok {
		t.Fatalf("payload[%q] = %v, want RFC3339 time string", key, payload[key])
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || !parsed.Equal(want) {
		t.Fatalf("payload[%q] = %q, want %v (parse err: %v)", key, raw, want, err)
	}
}
