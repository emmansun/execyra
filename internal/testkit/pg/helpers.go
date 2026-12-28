package pg

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// TruncateAll deletes every row in all business tables of the fixture schema
// (everything except goose_* migration bookkeeping tables) and restarts
// identity sequences. Used by tests that prefer a clean database between
// phases instead of a fresh schema.
func (db *DB) TruncateAll(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rows, err := db.Pool.Query(ctx, `
		SELECT tablename
		FROM pg_tables
		WHERE schemaname = $1 AND tablename NOT LIKE 'goose_%'
		ORDER BY tablename`, db.Schema)
	if err != nil {
		t.Fatalf("list tables for truncate: %v", err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("collect tables for truncate: %v", err)
	}
	if len(tables) == 0 {
		return
	}
	qualified := make([]string, len(tables))
	for i, table := range tables {
		qualified[i] = quoteIdent(db.Schema) + "." + quoteIdent(table)
	}
	if _, err := db.Pool.Exec(ctx, "TRUNCATE TABLE "+strings.Join(qualified, ", ")+" RESTART IDENTITY CASCADE"); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}
}

// RowLock is a row lock held by an independent connection in its own
// transaction. Release ends the transaction and frees the lock; t.Cleanup
// rolls back any lock that was not released explicitly.
type RowLock struct {
	mu       sync.Mutex
	tx       pgx.Tx
	released bool
}

// LockTaskRow locks the tasks row with SELECT ... FOR UPDATE on an independent
// connection. Tests hold it to manufacture lock waits (e.g. RH-M1-024) or to
// order concurrent Register/Claim transactions deterministically.
func (db *DB) LockTaskRow(t *testing.T, taskID uuid.UUID) *RowLock {
	t.Helper()
	return db.LockRowByQuery(t, `SELECT id FROM tasks WHERE id = $1 FOR UPDATE`, taskID)
}

// LockDaemonRow locks the daemons row with SELECT ... FOR UPDATE on an
// independent connection. Tests can use it as a Register/Claim concurrency
// barrier or to freeze daemon state transitions.
func (db *DB) LockDaemonRow(t *testing.T, daemonID string) *RowLock {
	t.Helper()
	return db.LockRowByQuery(t, `SELECT id FROM daemons WHERE id = $1 FOR UPDATE`, daemonID)
}

// LockRowByQuery runs a SELECT ... FOR UPDATE style query on an independent
// connection and keeps the surrounding transaction open until Release. The
// query must return at least one row; no result columns are scanned.
func (db *DB) LockRowByQuery(t *testing.T, query string, args ...any) *RowLock {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn := db.Conn(t)
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin row lock tx: %v", err)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatalf("row lock query %q: %v", query, err)
	}
	hasRow := rows.Next()
	if err := rows.Err(); err != nil {
		rows.Close()
		_ = tx.Rollback(context.Background())
		t.Fatalf("row lock query %q: %v", query, err)
	}
	rows.Close()
	if !hasRow {
		_ = tx.Rollback(context.Background())
		t.Fatalf("row lock query %q returned no rows", query)
	}

	lock := &RowLock{tx: tx}
	t.Cleanup(func() {
		_ = lock.Release(context.Background())
	})
	return lock
}

// Release ends the lock transaction, releasing all locks it holds. It is safe
// to call multiple times and after the test has already failed.
func (l *RowLock) Release(ctx context.Context) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true
	return l.tx.Rollback(ctx)
}

// Quota is a quota scope row used by the quota policy helpers.
type Quota struct {
	ScopeKey string
	Limit    int
	InUse    int
}

// UpsertQuota inserts a quota scope with in_use=0 or updates the limit of an
// existing scope while preserving its in_use counter. limit must be >= 0.
func (db *DB) UpsertQuota(t *testing.T, scopeKey string, limit int) {
	t.Helper()
	if limit < 0 {
		t.Fatalf("quota limit for %q must be >= 0", scopeKey)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO quotas (scope_key, "limit", in_use)
		VALUES ($1, $2, 0)
		ON CONFLICT (scope_key) DO UPDATE SET "limit" = EXCLUDED."limit"
	`, scopeKey, limit); err != nil {
		t.Fatalf("upsert quota %q: %v", scopeKey, err)
	}
}

// SetQuotaLimit updates the limit of an existing quota scope without touching
// in_use. Lowering limit below the current in_use is allowed by design
// (RH-M1-028); the scope simply rejects new admissions until usage drops.
func (db *DB) SetQuotaLimit(t *testing.T, scopeKey string, limit int) {
	t.Helper()
	if limit < 0 {
		t.Fatalf("quota limit for %q must be >= 0", scopeKey)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tag, err := db.Pool.Exec(ctx, `UPDATE quotas SET "limit" = $2 WHERE scope_key = $1`, scopeKey, limit)
	if err != nil {
		t.Fatalf("set quota limit %q: %v", scopeKey, err)
	}
	if tag.RowsAffected() == 0 {
		t.Fatalf("set quota limit %q: scope does not exist", scopeKey)
	}
}

// GetQuota returns the quota row for scopeKey, if present.
func (db *DB) GetQuota(t *testing.T, scopeKey string) (Quota, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var q Quota
	err := db.Pool.QueryRow(ctx, `SELECT scope_key, "limit", in_use FROM quotas WHERE scope_key = $1`, scopeKey).
		Scan(&q.ScopeKey, &q.Limit, &q.InUse)
	if err != nil {
		if err == pgx.ErrNoRows {
			return Quota{}, false
		}
		t.Fatalf("get quota %q: %v", scopeKey, err)
	}
	return q, true
}

// ListQuotas returns all quota rows ordered by scope_key.
func (db *DB) ListQuotas(t *testing.T) []Quota {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rows, err := db.Pool.Query(ctx, `SELECT scope_key, "limit", in_use FROM quotas ORDER BY scope_key`)
	if err != nil {
		t.Fatalf("list quotas: %v", err)
	}
	defer rows.Close()
	out := []Quota{}
	for rows.Next() {
		var q Quota
		if err := rows.Scan(&q.ScopeKey, &q.Limit, &q.InUse); err != nil {
			t.Fatalf("scan quota: %v", err)
		}
		out = append(out, q)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("list quotas: %v", err)
	}
	return out
}

// Barrier is a one-shot concurrency gate: every participating goroutine calls
// Wait and all are released together once parties goroutines have arrived.
// A Barrier is not reused after release; create a new one per round.
type Barrier struct {
	mu      sync.Mutex
	parties int
	arrived int
	done    chan struct{}
}

// NewBarrier creates a barrier for parties participants (minimum 1).
func NewBarrier(parties int) *Barrier {
	if parties < 1 {
		parties = 1
	}
	return &Barrier{parties: parties, done: make(chan struct{})}
}

// Wait blocks until all participants have arrived or ctx is cancelled.
func (b *Barrier) Wait(ctx context.Context) error {
	b.mu.Lock()
	if b.arrived >= b.parties {
		b.mu.Unlock()
		return nil
	}
	b.arrived++
	if b.arrived == b.parties {
		close(b.done)
		b.mu.Unlock()
		return nil
	}
	done := b.done
	b.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RaceRegisterClaim synchronizes a Register call and a Claim call on a shared
// barrier and returns both results. It is the register/claim concurrency race
// driver for RH-M1-026.
func RaceRegisterClaim(ctx context.Context, register func(context.Context) error, claim func(context.Context) error) (registerErr, claimErr error) {
	barrier := NewBarrier(2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := barrier.Wait(ctx); err != nil {
			registerErr = err
			return
		}
		registerErr = register(ctx)
	}()
	go func() {
		defer wg.Done()
		if err := barrier.Wait(ctx); err != nil {
			claimErr = err
			return
		}
		claimErr = claim(ctx)
	}()
	wg.Wait()
	return registerErr, claimErr
}
