package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

func TestStartAttemptUsesInjectedTime(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attemptID := insertLeasedAttempt(t, ctx, db, taskID, 1)
	started := time.Date(2026, 12, 28, 12, 0, 0, 123456000, time.UTC)
	q := store.New(db.Pool)

	att, err := q.StartAttempt(ctx, store.StartAttemptParams{
		StartedAt: pgtype.Timestamptz{Time: started, Valid: true},
		ID:        attemptID,
	})
	if err != nil {
		t.Fatalf("StartAttempt: %v", err)
	}
	if att.Status != "running" {
		t.Fatalf("status = %s, want running", att.Status)
	}
	if !att.StartedAt.Valid || !att.StartedAt.Time.Equal(started) {
		t.Fatalf("started_at = %+v, want injected %s", att.StartedAt, started)
	}

	// leased -> running is the only allowed edge: a second start matches no row.
	if _, err := q.StartAttempt(ctx, store.StartAttemptParams{
		StartedAt: pgtype.Timestamptz{Time: started.Add(time.Minute), Valid: true},
		ID:        attemptID,
	}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("second StartAttempt error = %v, want pgx.ErrNoRows", err)
	}
	persisted, err := q.GetAttemptByID(ctx, attemptID)
	if err != nil {
		t.Fatalf("get attempt: %v", err)
	}
	if persisted.Status != "running" || !persisted.StartedAt.Valid || !persisted.StartedAt.Time.Equal(started) {
		t.Fatalf("persisted attempt = %+v, want running started_at %s", persisted, started)
	}
}

func TestLockNextQueuedTaskUsesDecisionTime(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	decision := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	due := insertQueuedTaskAt(t, ctx, db, decision)
	future := insertQueuedTaskAt(t, ctx, db, decision.Add(time.Minute))
	q := store.New(db.Pool)

	// next_run_at > decision_time is excluded even though it is <= now() from
	// the database clock's perspective (the fixture dates are in the past).
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := q.WithTx(tx).LockNextQueuedTask(ctx, store.LockNextQueuedTaskParams{
		DecisionTime: pgtype.Timestamptz{Time: decision.Add(-time.Minute), Valid: true},
		Providers:    []string{},
	}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("before next_run_at error = %v, want pgx.ErrNoRows", err)
	}
	_ = tx.Rollback(ctx)

	// next_run_at <= decision_time is eligible; the boundary is inclusive and
	// the later task is ignored.
	tx2, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t2: %v", err)
	}
	defer func() { _ = tx2.Rollback(ctx) }()
	locked, err := q.WithTx(tx2).LockNextQueuedTask(ctx, store.LockNextQueuedTaskParams{
		DecisionTime: pgtype.Timestamptz{Time: decision, Valid: true},
		Providers:    []string{},
	})
	if err != nil {
		t.Fatalf("LockNextQueuedTask at decision time: %v", err)
	}
	if locked.ID != due {
		t.Fatalf("locked task = %s, want due task %s (future task %s must be excluded)", locked.ID, due, future)
	}
}

func TestDaemonTimestampsUseInjectedTime(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	const daemonID = "daemon-1"
	registered := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	seen := registered.Add(5 * time.Minute)
	incarnation := uuid.New()
	capabilities := []byte(`{"providers":["codex"]}`)
	q := store.New(db.Pool)

	if err := q.InsertDaemonIfMissing(ctx, daemonID); err != nil {
		t.Fatalf("InsertDaemonIfMissing: %v", err)
	}
	d, err := q.UpdateDaemonRegistration(ctx, store.UpdateDaemonRegistrationParams{
		Version:              "1.2.3",
		Capabilities:         capabilities,
		CurrentIncarnationID: uuid.NullUUID{UUID: incarnation, Valid: true},
		RegisteredAt:         pgtype.Timestamptz{Time: registered, Valid: true},
		ID:                   daemonID,
	})
	if err != nil {
		t.Fatalf("UpdateDaemonRegistration: %v", err)
	}
	if d.Version != "1.2.3" {
		t.Fatalf("version = %q, want 1.2.3", d.Version)
	}
	if !json.Valid(d.Capabilities) {
		t.Fatalf("capabilities = %s, want valid JSON", d.Capabilities)
	}
	if !d.CurrentIncarnationID.Valid || d.CurrentIncarnationID.UUID != incarnation {
		t.Fatalf("current_incarnation_id = %+v, want %s", d.CurrentIncarnationID, incarnation)
	}
	if !d.RegisteredAt.Valid || !d.RegisteredAt.Time.Equal(registered) {
		t.Fatalf("registered_at = %+v, want injected %s", d.RegisteredAt, registered)
	}
	if !d.LastSeenAt.Valid || !d.LastSeenAt.Time.Equal(registered) {
		t.Fatalf("last_seen_at after registration = %+v, want injected %s", d.LastSeenAt, registered)
	}

	if err := q.UpdateDaemonLastSeen(ctx, store.UpdateDaemonLastSeenParams{
		LastSeenAt: pgtype.Timestamptz{Time: seen, Valid: true},
		ID:         daemonID,
	}); err != nil {
		t.Fatalf("UpdateDaemonLastSeen: %v", err)
	}
	persisted, err := q.GetDaemonByID(ctx, daemonID)
	if err != nil {
		t.Fatalf("GetDaemonByID: %v", err)
	}
	if !persisted.LastSeenAt.Valid || !persisted.LastSeenAt.Time.Equal(seen) {
		t.Fatalf("persisted last_seen_at = %+v, want injected %s", persisted.LastSeenAt, seen)
	}
	if !persisted.RegisteredAt.Valid || !persisted.RegisteredAt.Time.Equal(registered) {
		t.Fatalf("persisted registered_at = %+v, want injected %s", persisted.RegisteredAt, registered)
	}
}

func insertQueuedTaskAt(t *testing.T, ctx context.Context, db *pg.DB, nextRunAt time.Time) uuid.UUID {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status, next_run_at)
		VALUES ($1, 'codex', 'https://github.com/example/repo.git', 'main', 'test instruction', $2, 'queued', $3)
	`, id, []byte("ihash"), pgtype.Timestamptz{Time: nextRunAt, Valid: true}); err != nil {
		t.Fatalf("insert queued task at %s: %v", nextRunAt, err)
	}
	return id
}
