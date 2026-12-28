package store_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

func insertQuota(t *testing.T, ctx context.Context, db *pg.DB, scope string, limit, inUse int) {
	t.Helper()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO quotas (scope_key, "limit", in_use) VALUES ($1, $2, $3)
		ON CONFLICT (scope_key) DO UPDATE SET "limit" = EXCLUDED."limit", in_use = EXCLUDED.in_use
	`, scope, limit, inUse); err != nil {
		t.Fatalf("insert quota %s: %v", scope, err)
	}
}

func quotaInUse(t *testing.T, ctx context.Context, db *pg.DB, scope string) int {
	t.Helper()
	var inUse int
	if err := db.Pool.QueryRow(ctx, `SELECT in_use FROM quotas WHERE scope_key = $1`, scope).Scan(&inUse); err != nil {
		t.Fatalf("read quota %s: %v", scope, err)
	}
	return inUse
}

func reservationScopes(t *testing.T, ctx context.Context, db *pg.DB, attemptID uuid.UUID) []string {
	t.Helper()
	rows, err := store.New(db.Pool).ListQuotaReservationsByAttemptID(ctx, attemptID)
	if err != nil {
		t.Fatalf("list reservations: %v", err)
	}
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.ScopeKey)
	}
	return out
}

func TestReserveQuotasUnmanagedScopesAreUnlimited(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attemptID := insertLeasedAttempt(t, ctx, db, taskID, 1)
	insertQuota(t, ctx, db, "global", 2, 0)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	reserved, err := store.ReserveQuotas(ctx, tx, attemptID, "codex")
	if err != nil {
		t.Fatalf("ReserveQuotas: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(reserved) != 1 || reserved[0] != "global" {
		t.Fatalf("reserved = %v, want [global]", reserved)
	}
	if got := reservationScopes(t, ctx, db, attemptID); len(got) != 1 || got[0] != "global" {
		t.Fatalf("persisted reservations = %v, want [global]", got)
	}
	if got := quotaInUse(t, ctx, db, "global"); got != 1 {
		t.Fatalf("global in_use = %d, want 1", got)
	}
}

func TestReserveQuotasChecksLimitAndHandlesReducedLimit(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attempt1 := insertLeasedAttempt(t, ctx, db, taskID, 1)
	attempt2 := insertLeasedAttempt(t, ctx, db, taskID, 2)
	insertQuota(t, ctx, db, "global", 5, 0)
	insertQuota(t, ctx, db, "provider:codex", 1, 0)

	// First reservation passes both scopes.
	tx1, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t1: %v", err)
	}
	reserved, err := store.ReserveQuotas(ctx, tx1, attempt1, "codex")
	if err != nil {
		t.Fatalf("ReserveQuotas #1: %v", err)
	}
	if len(reserved) != 2 || reserved[0] != "global" || reserved[1] != "provider:codex" {
		t.Fatalf("reserved #1 = %v, want [global provider:codex]", reserved)
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("commit t1: %v", err)
	}

	// Provider limit reached: second reservation is rejected and writes nothing.
	tx2, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t2: %v", err)
	}
	if _, err := store.ReserveQuotas(ctx, tx2, attempt2, "codex"); !errors.Is(err, store.ErrQuotaExceeded) {
		t.Fatalf("ReserveQuotas #2 error = %v, want ErrQuotaExceeded", err)
	}
	_ = tx2.Rollback(ctx)
	if got := quotaInUse(t, ctx, db, "global"); got != 1 {
		t.Fatalf("global in_use after rejected claim = %d, want 1", got)
	}
	if got := reservationScopes(t, ctx, db, attempt2); len(got) != 0 {
		t.Fatalf("rejected attempt reservations = %v, want none", got)
	}

	// limit may be lowered below in_use; the next claim is still rejected and
	// existing state is untouched (design D7 / RH-M1-028).
	insertQuota(t, ctx, db, "provider:codex", 0, 1)
	tx3, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin t3: %v", err)
	}
	if _, err := store.ReserveQuotas(ctx, tx3, attempt2, "codex"); !errors.Is(err, store.ErrQuotaExceeded) {
		t.Fatalf("ReserveQuotas with limit < in_use error = %v, want ErrQuotaExceeded", err)
	}
	_ = tx3.Rollback(ctx)
	if got := quotaInUse(t, ctx, db, "provider:codex"); got != 1 {
		t.Fatalf("provider:codex in_use = %d, want 1", got)
	}
}

func TestReserveQuotasConcurrentOnlyOneSucceeds(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attemptA := insertLeasedAttempt(t, ctx, db, taskID, 1)
	attemptB := insertLeasedAttempt(t, ctx, db, taskID, 2)
	insertQuota(t, ctx, db, "provider:codex", 1, 0)

	poolA := db.NewPool(t)
	poolB := db.NewPool(t)
	start := make(chan struct{})
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i, item := range []struct {
		pool *pgxpool.Pool
		att  uuid.UUID
	}{{poolA, attemptA}, {poolB, attemptB}} {
		wg.Add(1)
		go func(i int, pool *pgxpool.Pool, attemptID uuid.UUID) {
			defer wg.Done()
			<-start
			tx, err := pool.Begin(ctx)
			if err != nil {
				errs[i] = err
				return
			}
			if _, err := store.ReserveQuotas(ctx, tx, attemptID, "codex"); err != nil {
				_ = tx.Rollback(ctx)
				errs[i] = err
				return
			}
			errs[i] = tx.Commit(ctx)
		}(i, item.pool, item.att)
	}
	close(start)
	wg.Wait()

	success, exceeded := 0, 0
	for _, err := range errs {
		switch {
		case err == nil:
			success++
		case errors.Is(err, store.ErrQuotaExceeded):
			exceeded++
		default:
			t.Fatalf("unexpected reserve error: %v", err)
		}
	}
	if success != 1 || exceeded != 1 {
		t.Fatalf("concurrent reserves: success=%d exceeded=%d, want 1 and 1", success, exceeded)
	}
	if got := quotaInUse(t, ctx, db, "provider:codex"); got != 1 {
		t.Fatalf("provider:codex in_use = %d, want 1", got)
	}
	if err := store.VerifyQuotaInvariants(ctx, db.Pool); err != nil {
		t.Fatalf("VerifyQuotaInvariants: %v", err)
	}
}

func TestReleaseQuotasExactlyOnceAndByOriginalScopes(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	taskID := insertQueuedTask(t, ctx, db)
	attemptID := insertLeasedAttempt(t, ctx, db, taskID, 1)
	insertQuota(t, ctx, db, "global", 2, 0)
	insertQuota(t, ctx, db, "provider:codex", 2, 0)

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin reserve: %v", err)
	}
	if _, err := store.ReserveQuotas(ctx, tx, attemptID, "codex"); err != nil {
		t.Fatalf("ReserveQuotas: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit reserve: %v", err)
	}

	// Quota configuration changes after the reservation: global limit reduced
	// and a new provider scope added. Release must only touch the scopes in the
	// persisted reservation snapshot.
	insertQuota(t, ctx, db, "global", 0, 1)
	insertQuota(t, ctx, db, "provider:claude", 5, 0)

	tx2, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin release: %v", err)
	}
	released, err := store.ReleaseQuotas(ctx, tx2, attemptID)
	if err != nil {
		t.Fatalf("ReleaseQuotas: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit release: %v", err)
	}
	if len(released) != 2 || released[0] != "global" || released[1] != "provider:codex" {
		t.Fatalf("released = %v, want [global provider:codex]", released)
	}
	if got := quotaInUse(t, ctx, db, "global"); got != 0 {
		t.Fatalf("global in_use = %d, want 0", got)
	}
	if got := quotaInUse(t, ctx, db, "provider:codex"); got != 0 {
		t.Fatalf("provider:codex in_use = %d, want 0", got)
	}
	if got := quotaInUse(t, ctx, db, "provider:claude"); got != 0 {
		t.Fatalf("provider:claude in_use = %d, want 0 (unrelated scope untouched)", got)
	}
	if got := reservationScopes(t, ctx, db, attemptID); len(got) != 0 {
		t.Fatalf("reservations after release = %v, want none", got)
	}

	// Second release deletes nothing and must not decrement again.
	tx3, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin second release: %v", err)
	}
	releasedAgain, err := store.ReleaseQuotas(ctx, tx3, attemptID)
	if err != nil {
		t.Fatalf("second ReleaseQuotas: %v", err)
	}
	if err := tx3.Commit(ctx); err != nil {
		t.Fatalf("commit second release: %v", err)
	}
	if len(releasedAgain) != 0 {
		t.Fatalf("second release = %v, want none", releasedAgain)
	}
	if got := quotaInUse(t, ctx, db, "global"); got != 0 {
		t.Fatalf("global in_use after second release = %d, want 0", got)
	}
	if err := store.VerifyQuotaInvariants(ctx, db.Pool); err != nil {
		t.Fatalf("VerifyQuotaInvariants: %v", err)
	}
}
