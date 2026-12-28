package migrations_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/migrations"
)

const (
	sqlUniqueViolation     = "23505"
	sqlForeignKeyViolation = "23503"
	sqlCheckViolation      = "23514"
)

func TestMigrationAppliesOnEmptyDatabaseAndIsIdempotent(t *testing.T) {
	db := pg.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	first, err := migrations.Up(ctx, db.Pool)
	if err != nil {
		t.Fatalf("first Up() error = %v", err)
	}
	if len(first) == 0 {
		t.Fatal("first Up() applied 0 migrations, want >= 1")
	}

	second, err := migrations.Up(ctx, db.Pool)
	if err != nil {
		t.Fatalf("second Up() error = %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("second Up() applied %d migrations, want 0 (idempotent)", len(second))
	}

	rows, err := db.Pool.Query(ctx, `
		SELECT table_name
		FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'
	`)
	if err != nil {
		t.Fatalf("query tables: %v", err)
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table: %v", err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate tables: %v", err)
	}

	for _, want := range []string{
		"tasks", "attempts", "claim_requests", "leases", "quota_reservations",
		"quotas", "events", "daemons", "idempotency_keys", "api_tokens",
	} {
		if !slices.Contains(tables, want) {
			t.Errorf("table %q missing; got %v", want, tables)
		}
	}
}

func TestSchemaConstraints(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("primary keys", func(t *testing.T) {
		assertPrimaryKeyColumns(t, ctx, db.Pool, "leases", []string{"task_id"})
		assertPrimaryKeyColumns(t, ctx, db.Pool, "claim_requests", []string{"daemon_id", "request_id"})
		assertPrimaryKeyColumns(t, ctx, db.Pool, "quota_reservations", []string{"attempt_id", "scope_key"})
		assertPrimaryKeyColumns(t, ctx, db.Pool, "quotas", []string{"scope_key"})
	})

	t.Run("unique constraints", func(t *testing.T) {
		assertUniqueConstraintColumns(t, ctx, db.Pool, "attempts", []string{"task_id", "attempt_no"})
		assertUniqueConstraintColumns(t, ctx, db.Pool, "events", []string{"task_id", "task_seq"})
		assertUniqueConstraintColumns(t, ctx, db.Pool, "leases", []string{"attempt_id"})
	})

	t.Run("partial unique index on events daemon_seq", func(t *testing.T) {
		var indexDef string
		err := db.Pool.QueryRow(ctx, `
			SELECT indexdef FROM pg_indexes
			WHERE schemaname = current_schema()
			  AND tablename = 'events'
			  AND indexname = 'events_attempt_id_daemon_seq_key'
		`).Scan(&indexDef)
		if err != nil {
			t.Fatalf("partial unique index missing: %v", err)
		}
		if !strings.Contains(indexDef, "UNIQUE") || !strings.Contains(indexDef, "daemon_seq IS NOT NULL") {
			t.Fatalf("unexpected partial index definition: %s", indexDef)
		}
	})

	t.Run("queued task indexes exist", func(t *testing.T) {
		for _, name := range []string{"tasks_queued_idx", "tasks_provider_created_at_idx", "tasks_created_at_idx", "leases_expires_at_idx"} {
			var count int
			if err := db.Pool.QueryRow(ctx, `
				SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1
			`, name).Scan(&count); err != nil {
				t.Fatalf("query index %s: %v", name, err)
			}
			if count != 1 {
				t.Errorf("index %s count = %d, want 1", name, count)
			}
		}
	})

	t.Run("redundant attempts index removed", func(t *testing.T) {
		var count int
		if err := db.Pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_indexes
			WHERE schemaname = current_schema() AND indexname = 'attempts_task_id_attempt_no_idx'
		`).Scan(&count); err != nil {
			t.Fatalf("query redundant index: %v", err)
		}
		if count != 0 {
			t.Errorf("attempts_task_id_attempt_no_idx count = %d, want 0 (covered by attempts_task_id_attempt_no_key)", count)
		}
	})

	t.Run("attempts status and cleanup CHECK constraints", func(t *testing.T) {
		taskID := insertTask(t, ctx, db.Pool, "queued")

		_, err := insertAttemptRaw(ctx, db.Pool, taskID, 1, "bogus", "unknown")
		expectSQLState(t, err, sqlCheckViolation, "attempts.status invalid")

		_, err = insertAttemptRaw(ctx, db.Pool, taskID, 2, "leased", "bogus")
		expectSQLState(t, err, sqlCheckViolation, "attempts.execution_cleanup_status invalid")

		_, err = insertAttemptRaw(ctx, db.Pool, taskID, 3, "leased", "not_required")
		if err != nil {
			t.Fatalf("valid attempt insert failed: %v", err)
		}

		// Unique (task_id, attempt_no).
		_, err = insertAttemptRaw(ctx, db.Pool, taskID, 3, "leased", "not_required")
		expectSQLState(t, err, sqlUniqueViolation, "duplicate (task_id, attempt_no)")
	})

	t.Run("quotas CHECK constraints allow in_use greater than limit", func(t *testing.T) {
		// in_use > limit MUST be allowed (limit is an admission limit, D7).
		if _, err := db.Pool.Exec(ctx, `
			INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('global', 5, 8)
		`); err != nil {
			t.Fatalf("insert in_use > limit failed: %v", err)
		}

		_, err := db.Pool.Exec(ctx, `
			INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('bad_limit', -1, 0)
		`)
		expectSQLState(t, err, sqlCheckViolation, "quotas.limit < 0")

		_, err = db.Pool.Exec(ctx, `
			INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('bad_in_use', 1, -1)
		`)
		expectSQLState(t, err, sqlCheckViolation, "quotas.in_use < 0")
	})

	t.Run("leases task PK and attempt uniqueness", func(t *testing.T) {
		taskA := insertTask(t, ctx, db.Pool, "queued")
		taskB := insertTask(t, ctx, db.Pool, "queued")
		attemptA := insertAttempt(t, ctx, db.Pool, taskA, 1)
		attemptB := insertAttempt(t, ctx, db.Pool, taskB, 1)

		_, err := insertLeaseRaw(ctx, db.Pool, taskA, attemptA, 1)
		if err != nil {
			t.Fatalf("insert lease A: %v", err)
		}

		// Same task_id twice violates the PK (one lease row per task).
		_, err = insertLeaseRaw(ctx, db.Pool, taskA, attemptB, 2)
		expectSQLState(t, err, sqlUniqueViolation, "duplicate leases.task_id")

		// Same attempt_id twice violates UNIQUE (one lease row per attempt).
		_, err = insertLeaseRaw(ctx, db.Pool, taskB, attemptA, 2)
		expectSQLState(t, err, sqlUniqueViolation, "duplicate leases.attempt_id")

		// A second task with a distinct attempt is fine.
		if _, err := insertLeaseRaw(ctx, db.Pool, taskB, attemptB, 1); err != nil {
			t.Fatalf("insert lease B: %v", err)
		}

		// Unknown task_id violates the FK to tasks.
		taskC := insertTask(t, ctx, db.Pool, "queued")
		attemptC := insertAttempt(t, ctx, db.Pool, taskC, 1)
		_, err = insertLeaseRaw(ctx, db.Pool, uuid.New(), attemptC, 1)
		expectSQLState(t, err, sqlForeignKeyViolation, "unknown leases.task_id")
	})

	t.Run("claim_requests PK (daemon_id, request_id)", func(t *testing.T) {
		taskID := insertTask(t, ctx, db.Pool, "queued")
		attemptID := insertAttempt(t, ctx, db.Pool, taskID, 1)

		insert := func(daemonID, requestID string) error {
			_, err := db.Pool.Exec(ctx, `
				INSERT INTO claim_requests (
					daemon_id, request_id, request_hash, incarnation_id,
					task_id, attempt_id, fencing_epoch
				) VALUES ($1, $2, $3, $4, $5, $6, 1)
			`, daemonID, requestID, []byte("hash"), uuid.New(), taskID, attemptID)
			return err
		}
		if err := insert("daemon-a", "req-1"); err != nil {
			t.Fatalf("insert claim request: %v", err)
		}
		expectSQLState(t, insert("daemon-a", "req-1"), sqlUniqueViolation, "duplicate (daemon_id, request_id)")
		if err := insert("daemon-b", "req-1"); err != nil {
			t.Fatalf("same request_id for another daemon should be allowed: %v", err)
		}
		if err := insert("daemon-a", "req-2"); err != nil {
			t.Fatalf("another request_id for same daemon should be allowed: %v", err)
		}
	})

	t.Run("events uniqueness and partial daemon_seq index", func(t *testing.T) {
		taskID := insertTask(t, ctx, db.Pool, "queued")
		attemptID := insertAttempt(t, ctx, db.Pool, taskID, 1)

		insertEvent := func(taskSeq int64, attemptID *uuid.UUID, daemonSeq *int64) error {
			_, err := db.Pool.Exec(ctx, `
				INSERT INTO events (task_id, attempt_id, task_seq, daemon_seq, kind, payload)
				VALUES ($1, $2, $3, $4, 'test', '{}'::jsonb)
			`, taskID, attemptID, taskSeq, daemonSeq)
			return err
		}
		seq1 := int64(1)
		seq2 := int64(2)

		if err := insertEvent(1, &attemptID, nil); err != nil {
			t.Fatalf("insert event 1: %v", err)
		}
		// Duplicate (task_id, task_seq) rejected.
		expectSQLState(t, insertEvent(1, &attemptID, &seq1), sqlUniqueViolation, "duplicate (task_id, task_seq)")

		// Multiple events with daemon_seq NULL are allowed.
		if err := insertEvent(2, &attemptID, nil); err != nil {
			t.Fatalf("insert event 2 with NULL daemon_seq: %v", err)
		}
		// Non-null daemon_seq unique per attempt.
		if err := insertEvent(3, &attemptID, &seq1); err != nil {
			t.Fatalf("insert event 3 daemon_seq=1: %v", err)
		}
		expectSQLState(t, insertEvent(4, &attemptID, &seq1), sqlUniqueViolation, "duplicate (attempt_id, daemon_seq)")
		if err := insertEvent(5, &attemptID, &seq2); err != nil {
			t.Fatalf("insert event 5 daemon_seq=2: %v", err)
		}
	})

	t.Run("quota_reservations primary key and foreign keys", func(t *testing.T) {
		taskID := insertTask(t, ctx, db.Pool, "queued")
		attemptID := insertAttempt(t, ctx, db.Pool, taskID, 1)

		if _, err := db.Pool.Exec(ctx, `
			INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('provider:test', 1, 1)
		`); err != nil {
			t.Fatalf("insert quota: %v", err)
		}
		if _, err := db.Pool.Exec(ctx, `
			INSERT INTO quota_reservations (attempt_id, scope_key) VALUES ($1, 'provider:test')
		`, attemptID); err != nil {
			t.Fatalf("insert quota reservation: %v", err)
		}

		// Duplicate PK (attempt_id, scope_key).
		_, err := db.Pool.Exec(ctx, `
			INSERT INTO quota_reservations (attempt_id, scope_key) VALUES ($1, 'provider:test')
		`, attemptID)
		expectSQLState(t, err, sqlUniqueViolation, "duplicate (attempt_id, scope_key)")

		// attempt_id FK: unknown attempt rejected.
		_, err = db.Pool.Exec(ctx, `
			INSERT INTO quota_reservations (attempt_id, scope_key) VALUES ($1, 'provider:test')
		`, uuid.New())
		expectSQLState(t, err, sqlForeignKeyViolation, "quota_reservations.attempt_id FK")

		// scope_key FK: unknown scope rejected.
		_, err = db.Pool.Exec(ctx, `
			INSERT INTO quota_reservations (attempt_id, scope_key) VALUES ($1, 'provider:missing')
		`, attemptID)
		expectSQLState(t, err, sqlForeignKeyViolation, "quota_reservations.scope_key FK")

		// ON DELETE RESTRICT: deleting a quota row still referenced by a
		// reservation must be rejected.
		_, err = db.Pool.Exec(ctx, `DELETE FROM quotas WHERE scope_key = 'provider:test'`)
		expectSQLState(t, err, sqlForeignKeyViolation, "delete referenced quota row")
	})

	t.Run("tasks current_attempt_id FK and active status check", func(t *testing.T) {
		taskID := insertTask(t, ctx, db.Pool, "queued")

		// Unknown current_attempt_id rejected by FK. Use an active status so
		// the status CHECK does not fire first.
		_, err := db.Pool.Exec(ctx, `UPDATE tasks SET status = 'leased', current_attempt_id = $1 WHERE id = $2`, uuid.New(), taskID)
		expectSQLState(t, err, sqlForeignKeyViolation, "tasks.current_attempt_id FK")

		// queued task may not point at a current attempt.
		attemptID := insertAttempt(t, ctx, db.Pool, taskID, 1)
		_, err = db.Pool.Exec(ctx, `UPDATE tasks SET current_attempt_id = $1 WHERE id = $2`, attemptID, taskID)
		expectSQLState(t, err, sqlCheckViolation, "queued task with current_attempt_id")

		// leased task may point at a current attempt.
		if _, err := db.Pool.Exec(ctx, `UPDATE tasks SET status = 'leased', current_attempt_id = $1 WHERE id = $2`, attemptID, taskID); err != nil {
			t.Fatalf("leased task with current_attempt_id failed: %v", err)
		}

		// Bidirectional CHECK: an active status requires a non-NULL
		// current_attempt_id, and a non-active status forbids one.
		queuedOnly := insertTask(t, ctx, db.Pool, "queued")
		_, err = db.Pool.Exec(ctx, `UPDATE tasks SET status = 'leased' WHERE id = $1`, queuedOnly)
		expectSQLState(t, err, sqlCheckViolation, "leased task without current_attempt_id")

		_, err = db.Pool.Exec(ctx, `UPDATE tasks SET current_attempt_id = NULL WHERE id = $1`, taskID)
		expectSQLState(t, err, sqlCheckViolation, "leased task clearing current_attempt_id")

		_, err = db.Pool.Exec(ctx, `UPDATE tasks SET status = 'succeeded' WHERE id = $1`, taskID)
		expectSQLState(t, err, sqlCheckViolation, "succeeded task keeping current_attempt_id")
	})

	t.Run("api_tokens role and daemon_id CHECK", func(t *testing.T) {
		insertToken := func(role string, daemonID any) error {
			_, err := db.Pool.Exec(ctx, `
				INSERT INTO api_tokens (id, principal, role, daemon_id, token_hash)
				VALUES ($1, 'p', $2, $3, $4)
			`, uuid.New(), role, daemonID, []byte(uuid.NewString()))
			return err
		}
		if err := insertToken("management", nil); err != nil {
			t.Fatalf("management token insert failed: %v", err)
		}
		if err := insertToken("daemon", "daemon-1"); err != nil {
			t.Fatalf("daemon token insert failed: %v", err)
		}
		expectSQLState(t, insertToken("daemon", nil), sqlCheckViolation, "daemon token without daemon_id")
		expectSQLState(t, insertToken("management", "daemon-1"), sqlCheckViolation, "management token with daemon_id")
		expectSQLState(t, insertToken("admin", nil), sqlCheckViolation, "invalid role")

		// Only one active token may exist per identity (partial unique index).
		firstID := uuid.New()
		if _, err := db.Pool.Exec(ctx, `
			INSERT INTO api_tokens (id, principal, role, daemon_id, token_hash)
			VALUES ($1, 'active-p', 'management', NULL, $2)
		`, firstID, []byte("active-hash-1")); err != nil {
			t.Fatalf("insert active token failed: %v", err)
		}
		_, err := db.Pool.Exec(ctx, `
			INSERT INTO api_tokens (id, principal, role, daemon_id, token_hash)
			VALUES ($1, 'active-p', 'management', NULL, $2)
		`, uuid.New(), []byte("active-hash-2"))
		expectSQLState(t, err, sqlUniqueViolation, "second active token for same identity")

		if _, err := db.Pool.Exec(ctx, `UPDATE api_tokens SET revoked_at = now() WHERE id = $1`, firstID); err != nil {
			t.Fatalf("revoke active token failed: %v", err)
		}
		if _, err := db.Pool.Exec(ctx, `
			INSERT INTO api_tokens (id, principal, role, daemon_id, token_hash)
			VALUES ($1, 'active-p', 'management', NULL, $2)
		`, uuid.New(), []byte("active-hash-2")); err != nil {
			t.Fatalf("insert replacement active token failed: %v", err)
		}
	})
}

func assertPrimaryKeyColumns(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string, want []string) {
	t.Helper()
	got, err := keyColumns(ctx, pool, table, "p")
	if err != nil {
		t.Fatalf("query primary key of %s: %v", table, err)
	}
	if len(got) != 1 {
		t.Fatalf("%s primary key constraints = %v, want exactly 1", table, got)
	}
	if !slices.Equal(got[0], want) {
		t.Errorf("%s primary key = %v, want %v", table, got[0], want)
	}
}

func assertUniqueConstraintColumns(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string, want []string) {
	t.Helper()
	got, err := keyColumns(ctx, pool, table, "u")
	if err != nil {
		t.Fatalf("query unique constraints of %s: %v", table, err)
	}
	for _, cols := range got {
		if slices.Equal(cols, want) {
			return
		}
	}
	t.Errorf("%s unique constraints = %v, want one equal to %v", table, got, want)
}

func keyColumns(ctx context.Context, pool *pgxpool.Pool, table, contype string) ([][]string, error) {
	rows, err := pool.Query(ctx, `
		SELECT con.conname,
		       array_agg(att.attname ORDER BY k.ord) AS cols
		FROM pg_constraint con
		JOIN pg_class c ON c.oid = con.conrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN pg_attribute att ON att.attrelid = c.oid AND att.attnum = k.attnum
		WHERE n.nspname = current_schema()
		  AND c.relname = $1
		  AND con.contype = $2
		GROUP BY con.conname
		ORDER BY con.conname
	`, table, contype)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]string
	for rows.Next() {
		var name string
		var cols []string
		if err := rows.Scan(&name, &cols); err != nil {
			return nil, err
		}
		out = append(out, cols)
	}
	return out, rows.Err()
}

func insertTask(t *testing.T, ctx context.Context, pool *pgxpool.Pool, status string) uuid.UUID {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status)
		VALUES ($1, 'codex', 'https://github.com/example/repo.git', 'main', 'do the thing', $2, $3)
	`, id, []byte("instruction-hash"), status)
	if err != nil {
		t.Fatalf("insert task: %v", err)
	}
	return id
}

func insertAttempt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, taskID uuid.UUID, attemptNo int) uuid.UUID {
	t.Helper()
	id, err := insertAttemptRaw(ctx, pool, taskID, attemptNo, "leased", "unknown")
	if err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
	return id
}

func insertAttemptRaw(ctx context.Context, pool *pgxpool.Pool, taskID uuid.UUID, attemptNo int, status, cleanupStatus string) (uuid.UUID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, err
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO attempts (
			id, task_id, attempt_no, daemon_id, incarnation_id,
			lease_token_hash, lease_key_version, fence_epoch,
			status, execution_cleanup_status
		) VALUES ($1, $2, $3, 'daemon-test', $4, $5, 1, 1, $6, $7)
	`, id, taskID, attemptNo, uuid.New(), []byte("token-hash"), status, cleanupStatus)
	return id, err
}

func insertLeaseRaw(ctx context.Context, pool *pgxpool.Pool, taskID, attemptID uuid.UUID, epoch int64) (uuid.UUID, error) {
	_, err := pool.Exec(ctx, `
		INSERT INTO leases (
			task_id, attempt_id, owner_daemon_id, epoch,
			token_hash, key_version, expires_at, heartbeat_at
		) VALUES ($1, $2, 'daemon-test', $3, $4, 1, now() + interval '1 minute', now())
	`, taskID, attemptID, epoch, []byte("token-hash"))
	return taskID, err
}

func expectSQLState(t *testing.T, err error, code, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected SQLSTATE %s, got nil error", label, code)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("%s: expected PostgreSQL error %s, got %v", label, code, err)
	}
	if pgErr.Code != code {
		t.Fatalf("%s: SQLSTATE = %s (%s), want %s", label, pgErr.Code, pgErr.Message, code)
	}
}
