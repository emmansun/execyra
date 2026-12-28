package events_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func insertTask(t *testing.T, ctx context.Context, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status)
		VALUES ($1, 'codex', 'https://github.com/example/repo.git', 'main', 'secret instruction body', $2, 'queued')
	`, id, []byte("ihash")); err != nil {
		t.Fatalf("insert task: %v", err)
	}
	return id
}

func insertAttempt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, taskID uuid.UUID) uuid.UUID {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO attempts (
			id, task_id, attempt_no, daemon_id, incarnation_id,
			lease_token_hash, lease_key_version, fence_epoch, status
		) VALUES ($1, $2, 1, 'daemon-1', $3, $4, 1, 1, 'leased')
	`, id, taskID, uuid.New(), []byte("thash")); err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
	return id
}

func TestAppendWritesTaskAndAttemptEvents(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertTask(t, ctx, db.Pool)
	attemptID := insertAttempt(t, ctx, db.Pool, taskID)
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := store.New(tx).LockTaskByID(ctx, taskID); err != nil {
		t.Fatalf("lock task: %v", err)
	}

	created, err := events.Append(ctx, tx, events.AppendParams{
		TaskID: taskID,
		Kind:   events.KindTaskCreated,
		Payload: events.TaskCreatedPayload{
			BasePayload: events.NewBasePayload(taskID, now),
			ToStatus:    "queued",
			MaxAttempts: 3,
		},
	})
	if err != nil {
		t.Fatalf("append task.created: %v", err)
	}
	if created.TaskSeq != 1 {
		t.Fatalf("task.created task_seq = %d, want 1", created.TaskSeq)
	}
	if created.TaskID != taskID || created.Kind != string(events.KindTaskCreated) {
		t.Fatalf("task.created event = %+v", created)
	}
	if created.AttemptID.Valid {
		t.Fatalf("task.created attempt_id = %s, want NULL", created.AttemptID.UUID)
	}
	if created.DaemonSeq.Valid {
		t.Fatalf("task.created daemon_seq = %d, want NULL", created.DaemonSeq.Int64)
	}

	leased, err := events.Append(ctx, tx, events.AppendParams{
		TaskID:    taskID,
		AttemptID: &attemptID,
		Kind:      events.KindTaskLeased,
		Payload: events.TaskLeasedPayload{
			BasePayload: events.NewBasePayload(taskID, now),
			AttemptID:   attemptID.String(), AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
			FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
		},
	})
	if err != nil {
		t.Fatalf("append task.leased: %v", err)
	}
	if leased.TaskSeq != 2 || !leased.AttemptID.Valid || leased.AttemptID.UUID != attemptID {
		t.Fatalf("task.leased event = %+v, want task_seq=2 attempt_id=%s", leased, attemptID)
	}

	termConfirmed := true
	cancelled, err := events.Append(ctx, tx, events.AppendParams{
		TaskID:    taskID,
		AttemptID: &attemptID,
		Kind:      events.KindTaskCancelled,
		Payload: events.TaskCancelledPayload{
			BasePayload: events.NewBasePayload(taskID, now),
			AttemptID:   attemptID.String(), AttemptNo: 1, DaemonID: "daemon-1",
			FromStatus: "cancelling", ToStatus: "cancelled", AttemptStatus: "cancelled",
			Outcome: "cancelled", TerminationResult: "forced", TerminationConfirmed: &termConfirmed,
			ExecutionCleanupStatus: "confirmed",
		},
	})
	if err != nil {
		t.Fatalf("append task.cancelled: %v", err)
	}
	if cancelled.TaskSeq != 3 {
		t.Fatalf("task.cancelled task_seq = %d, want 3", cancelled.TaskSeq)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	q := store.New(db.Pool)
	rows, err := q.ListEventsByTaskAfter(ctx, store.ListEventsByTaskAfterParams{TaskID: taskID, TaskSeq: 0, Limit: 10})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("events = %d, want 3", len(rows))
	}
	for i, ev := range rows {
		if ev.TaskSeq != int64(i+1) {
			t.Errorf("events[%d].task_seq = %d, want %d", i, ev.TaskSeq, i+1)
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(ev.Payload, &obj); err != nil {
			t.Errorf("events[%d] payload invalid JSON: %v", i, err)
			continue
		}
		if _, leaked := obj["instruction"]; leaked {
			t.Errorf("events[%d] payload leaked instruction", i)
		}
		allowed, err := events.AllowedKeys(events.Kind(ev.Kind))
		if err != nil {
			t.Errorf("events[%d] unknown kind %q: %v", i, ev.Kind, err)
			continue
		}
		for key := range obj {
			found := false
			for _, a := range allowed {
				if a == key {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("events[%d] kind %s payload key %q not whitelisted", i, ev.Kind, key)
			}
		}
	}
	if rows[0].AttemptID.Valid {
		t.Error("task.created event must have NULL attempt_id")
	}
	if !rows[1].AttemptID.Valid || rows[1].AttemptID.UUID != attemptID {
		t.Errorf("task.leased attempt_id = %+v, want %s", rows[1].AttemptID, attemptID)
	}
	if !rows[2].AttemptID.Valid || rows[2].AttemptID.UUID != attemptID {
		t.Errorf("task.cancelled attempt_id = %+v, want %s", rows[2].AttemptID, attemptID)
	}

	task, err := q.GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if task.EventSeq != 3 {
		t.Fatalf("tasks.event_seq = %d, want 3", task.EventSeq)
	}
}

func TestAppendRollbackLeavesNoEvent(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertTask(t, ctx, db.Pool)
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := store.New(tx).LockTaskByID(ctx, taskID); err != nil {
		t.Fatalf("lock task: %v", err)
	}
	ev, err := events.Append(ctx, tx, events.AppendParams{
		TaskID: taskID,
		Kind:   events.KindTaskCreated,
		Payload: events.TaskCreatedPayload{
			BasePayload: events.NewBasePayload(taskID, now), ToStatus: "queued", MaxAttempts: 3,
		},
	})
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if ev.TaskSeq != 1 {
		t.Fatalf("task_seq = %d, want 1", ev.TaskSeq)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	q := store.New(db.Pool)
	var eventCount int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE task_id = $1`, taskID).Scan(&eventCount); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if eventCount != 0 {
		t.Fatalf("events after rollback = %d, want 0", eventCount)
	}
	task, err := q.GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if task.EventSeq != 0 {
		t.Fatalf("tasks.event_seq after rollback = %d, want 0", task.EventSeq)
	}

	// A later committed transaction must reuse task_seq 1 (no gap).
	tx2, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t2: %v", err)
	}
	if _, err := store.New(tx2).LockTaskByID(ctx, taskID); err != nil {
		t.Fatalf("lock task t2: %v", err)
	}
	ev2, err := events.Append(ctx, tx2, events.AppendParams{
		TaskID: taskID,
		Kind:   events.KindTaskCreated,
		Payload: events.TaskCreatedPayload{
			BasePayload: events.NewBasePayload(taskID, now), ToStatus: "queued", MaxAttempts: 3,
		},
	})
	if err != nil {
		t.Fatalf("append t2: %v", err)
	}
	if ev2.TaskSeq != 1 {
		t.Fatalf("task_seq after rollback retry = %d, want 1", ev2.TaskSeq)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit t2: %v", err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE task_id = $1`, taskID).Scan(&eventCount); err != nil {
		t.Fatalf("count events t2: %v", err)
	}
	if eventCount != 1 {
		t.Fatalf("events after commit = %d, want 1", eventCount)
	}
}

func TestAppendValidationErrorsDoNotAllocateSeq(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertTask(t, ctx, db.Pool)
	attemptID := insertAttempt(t, ctx, db.Pool, taskID)
	otherID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	confirmed := true

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := store.New(tx).LockTaskByID(ctx, taskID); err != nil {
		t.Fatalf("lock task: %v", err)
	}

	createdPayload := events.TaskCreatedPayload{
		BasePayload: events.NewBasePayload(taskID, now), ToStatus: "queued", MaxAttempts: 3,
	}
	cases := []struct {
		name   string
		params events.AppendParams
	}{
		{
			"unknown kind",
			events.AppendParams{TaskID: taskID, Kind: "task.bogus", Payload: createdPayload},
		},
		{
			"attempt-level kind without attempt_id",
			events.AppendParams{
				TaskID: taskID, Kind: events.KindTaskLeased,
				Payload: events.TaskLeasedPayload{
					BasePayload: events.NewBasePayload(taskID, now),
					AttemptID:   attemptID.String(), AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
					FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
				},
			},
		},
		{
			"task-level kind with attempt_id",
			events.AppendParams{TaskID: taskID, AttemptID: &attemptID, Kind: events.KindTaskCreated, Payload: createdPayload},
		},
		{
			"payload task_id mismatch",
			events.AppendParams{
				TaskID: taskID, Kind: events.KindTaskCreated,
				Payload: events.TaskCreatedPayload{
					BasePayload: events.NewBasePayload(otherID, now), ToStatus: "queued", MaxAttempts: 3,
				},
			},
		},
		{
			"payload attempt_id mismatch",
			events.AppendParams{
				TaskID: taskID, AttemptID: &attemptID, Kind: events.KindTaskLeased,
				Payload: events.TaskLeasedPayload{
					BasePayload: events.NewBasePayload(taskID, now),
					AttemptID:   otherID.String(), AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
					FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
				},
			},
		},
		{
			"payload carries attempt_id while append has none",
			events.AppendParams{
				TaskID: taskID, Kind: events.KindTaskCancelled,
				Payload: events.TaskCancelledPayload{
					BasePayload: events.NewBasePayload(taskID, now),
					AttemptID:   attemptID.String(), AttemptNo: 1, DaemonID: "daemon-1",
					FromStatus: "cancelling", ToStatus: "cancelled", AttemptStatus: "cancelled",
					Outcome: "cancelled", TerminationResult: "forced", TerminationConfirmed: &confirmed,
					ExecutionCleanupStatus: "confirmed",
				},
			},
		},
		{
			"attempt does not exist",
			events.AppendParams{
				TaskID: taskID, AttemptID: &otherID, Kind: events.KindTaskLeased,
				Payload: events.TaskLeasedPayload{
					BasePayload: events.NewBasePayload(taskID, now),
					AttemptID:   otherID.String(), AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
					FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
				},
			},
		},
		{
			"nil task id",
			events.AppendParams{Kind: events.KindTaskCreated, Payload: createdPayload},
		},
	}
	for _, tc := range cases {
		if _, err := events.Append(ctx, tx, tc.params); err == nil {
			t.Errorf("%s: Append error = nil, want error", tc.name)
		}
	}

	// None of the failed calls may allocate task_seq or write events.
	task, err := store.New(tx).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if task.EventSeq != 0 {
		t.Fatalf("tasks.event_seq = %d, want 0 after rejected appends", task.EventSeq)
	}
	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM events WHERE task_id = $1`, taskID).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if count != 0 {
		t.Fatalf("events = %d, want 0 after rejected appends", count)
	}

	// nil transaction is rejected before touching the database.
	if _, err := events.Append(ctx, nil, events.AppendParams{TaskID: taskID, Kind: events.KindTaskCreated, Payload: createdPayload}); err == nil {
		t.Error("Append(nil tx) error = nil")
	}

	// The next valid append gets task_seq 1 and commits cleanly.
	ev, err := events.Append(ctx, tx, events.AppendParams{TaskID: taskID, Kind: events.KindTaskCreated, Payload: createdPayload})
	if err != nil {
		t.Fatalf("valid append: %v", err)
	}
	if ev.TaskSeq != 1 {
		t.Fatalf("valid append task_seq = %d, want 1", ev.TaskSeq)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestAppendRejectsForeignAttempt(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskA := insertTask(t, ctx, db.Pool)
	taskB := insertTask(t, ctx, db.Pool)
	attemptA := insertAttempt(t, ctx, db.Pool, taskA)
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = events.Append(ctx, tx, events.AppendParams{
		TaskID: taskB, AttemptID: &attemptA, Kind: events.KindTaskLeased,
		Payload: events.TaskLeasedPayload{
			BasePayload: events.NewBasePayload(taskB, now),
			AttemptID:   attemptA.String(), AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
			FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
		},
	})
	if err == nil {
		t.Fatal("Append accepted an attempt owned by another task")
	}
	if !strings.Contains(err.Error(), "belongs to task") {
		t.Fatalf("error = %q, want foreign attempt ownership error", err)
	}

	q := store.New(tx)
	for _, taskID := range []uuid.UUID{taskA, taskB} {
		task, err := q.GetTaskByID(ctx, taskID)
		if err != nil {
			t.Fatalf("get task %s: %v", taskID, err)
		}
		if task.EventSeq != 0 {
			t.Fatalf("task %s event_seq = %d, want 0 (no sequence consumed)", taskID, task.EventSeq)
		}
	}
	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if count != 0 {
		t.Fatalf("events = %d, want 0 after rejected foreign attempt", count)
	}
}

func TestAppendConcurrentTaskSeqContiguous(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertTask(t, ctx, db.Pool)
	const workers = 10

	// Poll on an independent pool: the main pool can be fully occupied by the
	// holder and blocked workers when MaxConns is small (VM test host).
	pollPool := db.NewPool(t)

	// Hold the Task row lock so every worker genuinely blocks before the
	// holder releases it (P2-6: prove contention instead of relying on luck).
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

	start := make(chan struct{})
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			tx, err := db.Pool.Begin(ctx)
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = tx.Rollback(ctx) }()
			payload := events.TaskRequeuedPayload{
				BasePayload: events.NewBasePayload(taskID, time.Now().Add(time.Duration(i)*time.Millisecond)),
				FromStatus:  "retry_wait",
				ToStatus:    "queued",
			}
			if _, err := events.Append(ctx, tx, events.AppendParams{
				TaskID: taskID, Kind: events.KindTaskRequeued, Payload: payload,
			}); err != nil {
				errCh <- err
				return
			}
			if err := tx.Commit(ctx); err != nil {
				errCh <- err
			}
		}(i)
	}
	close(start)

	waitForLockWaiters(t, ctx, pollPool, holderPID, 1)
	if err := holder.Rollback(ctx); err != nil {
		t.Fatalf("rollback holder: %v", err)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent append: %v", err)
		}
	}

	q := store.New(db.Pool)
	rows, err := q.ListEventsByTaskAfter(ctx, store.ListEventsByTaskAfterParams{
		TaskID: taskID, TaskSeq: 0, Limit: int32(workers) + 10,
	})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(rows) != workers {
		t.Fatalf("events = %d, want %d", len(rows), workers)
	}
	seen := map[int64]bool{}
	for i, ev := range rows {
		want := int64(i + 1)
		if ev.TaskSeq != want {
			t.Errorf("events[%d].task_seq = %d, want %d (must be contiguous, no duplicates)", i, ev.TaskSeq, want)
		}
		if seen[ev.TaskSeq] {
			t.Errorf("duplicate task_seq %d", ev.TaskSeq)
		}
		seen[ev.TaskSeq] = true
	}
	task, err := q.GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if task.EventSeq != workers {
		t.Fatalf("tasks.event_seq = %d, want %d", task.EventSeq, workers)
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
