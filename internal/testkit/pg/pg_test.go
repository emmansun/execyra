package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/testkit/pg"
)

func TestMigratedSchemaAndTruncateAll(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := context.Background()

	taskID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status)
		VALUES ($1, $2, $3, $4, $5, $6, 'queued')
	`, taskID, pg.DefaultProvider, pg.DefaultRepoURL, pg.DefaultRef, pg.DefaultInstruction, []byte("hash")); err != nil {
		t.Fatalf("insert task: %v", err)
	}

	var gooseTableCount int
	if err := db.Pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM pg_tables
		WHERE schemaname = $1 AND tablename LIKE 'goose_%'
	`, db.Schema).Scan(&gooseTableCount); err != nil {
		t.Fatalf("count goose tables: %v", err)
	}
	var gooseRowsBefore int
	if gooseTableCount > 0 {
		if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM goose_db_version`).Scan(&gooseRowsBefore); err != nil {
			t.Fatalf("count goose rows: %v", err)
		}
	}

	db.TruncateAll(t)

	var taskCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&taskCount); err != nil {
		t.Fatalf("count tasks: %v", err)
	}
	if taskCount != 0 {
		t.Fatalf("tasks after TruncateAll = %d, want 0", taskCount)
	}
	if gooseTableCount > 0 {
		var gooseRowsAfter int
		if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM goose_db_version`).Scan(&gooseRowsAfter); err != nil {
			t.Fatalf("count goose rows after truncate: %v", err)
		}
		if gooseRowsAfter != gooseRowsBefore {
			t.Fatalf("goose rows after TruncateAll = %d, want %d", gooseRowsAfter, gooseRowsBefore)
		}
	}
	// Truncating must not break migration bookkeeping: re-running Migrate is a
	// no-op.
	db.Migrate(t)
}

func TestQuotaHelpersAllowLoweringLimitBelowInUse(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := context.Background()

	db.UpsertQuota(t, "global", 10)
	db.UpsertQuota(t, "provider:"+pg.DefaultProvider, 10)
	db.UpsertQuota(t, "provider:"+pg.DefaultProvider, 12) // update existing, in_use preserved

	q, ok := db.GetQuota(t, "provider:"+pg.DefaultProvider)
	if !ok {
		t.Fatalf("quota scope missing after UpsertQuota")
	}
	if q.Limit != 12 || q.InUse != 0 {
		t.Fatalf("quota after upsert = %+v, want limit=12 in_use=0", q)
	}

	taskID := uuid.New()
	attemptID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status)
		VALUES ($1, $2, $3, $4, $5, $6, 'queued')
	`, taskID, pg.DefaultProvider, pg.DefaultRepoURL, pg.DefaultRef, pg.DefaultInstruction, make([]byte, 32)); err != nil {
		t.Fatalf("insert task: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO attempts (id, task_id, attempt_no, daemon_id, incarnation_id, lease_token_hash, lease_key_version, fence_epoch, status)
		VALUES ($1, $2, 1, 'daemon-1', $3, $4, 1, 1, 'leased')
	`, attemptID, taskID, uuid.New(), []byte("token-hash")); err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
	for _, scope := range []string{"global", "provider:" + pg.DefaultProvider} {
		if _, err := db.Pool.Exec(ctx, `INSERT INTO quota_reservations (attempt_id, scope_key) VALUES ($1, $2)`, attemptID, scope); err != nil {
			t.Fatalf("insert reservation %s: %v", scope, err)
		}
		if _, err := db.Pool.Exec(ctx, `UPDATE quotas SET in_use = in_use + 1 WHERE scope_key = $1`, scope); err != nil {
			t.Fatalf("increment in_use %s: %v", scope, err)
		}
	}
	db.AssertQuotaInvariants(t, ctx)

	// Lowering the limit below the current in_use must succeed and preserve
	// in_use (RH-M1-028).
	db.SetQuotaLimit(t, "global", 0)
	q, ok = db.GetQuota(t, "global")
	if !ok {
		t.Fatalf("global quota missing")
	}
	if q.Limit != 0 || q.InUse != 1 {
		t.Fatalf("global quota after lowering = %+v, want limit=0 in_use=1", q)
	}
	db.AssertQuotaInvariants(t, ctx)

	all := db.ListQuotas(t)
	if len(all) != 2 {
		t.Fatalf("ListQuotas len = %d, want 2", len(all))
	}
	if all[0].ScopeKey != "global" || all[1].ScopeKey != "provider:"+pg.DefaultProvider {
		t.Fatalf("ListQuotas order = %+v", all)
	}
}

func TestRowLockHelpers(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := context.Background()

	taskID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status)
		VALUES ($1, $2, $3, $4, $5, $6, 'queued')
	`, taskID, pg.DefaultProvider, pg.DefaultRepoURL, pg.DefaultRef, pg.DefaultInstruction, make([]byte, 32)); err != nil {
		t.Fatalf("insert task: %v", err)
	}
	daemonID := "daemon-lock"
	if _, err := db.Pool.Exec(ctx, `INSERT INTO daemons (id) VALUES ($1)`, daemonID); err != nil {
		t.Fatalf("insert daemon: %v", err)
	}

	verifyLockBlocks := func(lock *pg.RowLock, query string, args ...any) {
		t.Helper()
		result := make(chan error, 1)
		go func() {
			waitCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := db.Pool.Exec(waitCtx, query, args...)
			result <- err
		}()
		select {
		case err := <-result:
			t.Fatalf("update %q succeeded while row lock was held: %v", query, err)
		case <-time.After(200 * time.Millisecond):
		}
		if err := lock.Release(ctx); err != nil {
			t.Fatalf("release lock: %v", err)
		}
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("update %q failed after release: %v", query, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("update %q did not complete after release", query)
		}
	}

	taskLock := db.LockTaskRow(t, taskID)
	verifyLockBlocks(taskLock, `UPDATE tasks SET priority = priority + 1 WHERE id = $1`, taskID)

	daemonLock := db.LockDaemonRow(t, daemonID)
	verifyLockBlocks(daemonLock, `UPDATE daemons SET version = 'v2' WHERE id = $1`, daemonID)
}
