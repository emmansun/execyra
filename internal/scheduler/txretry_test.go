package scheduler

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/emmansun/execyra/internal/testkit/pg"
)

func TestClassifyTxError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want TxErrorClass
	}{
		{"nil", nil, TxErrorOther},
		{"plain error", errors.New("boom"), TxErrorOther},
		{"serialization failure", &pgconn.PgError{Code: "40001"}, TxErrorRetryableConflict},
		{"deadlock detected", &pgconn.PgError{Code: "40P01"}, TxErrorRetryableConflict},
		{"wrapped serialization failure", fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "40001"}), TxErrorRetryableConflict},
		{"claim_requests pkey", &pgconn.PgError{Code: "23505", ConstraintName: "claim_requests_pkey"}, TxErrorClaimRequestDuplicate},
		{"idempotency_keys pkey", &pgconn.PgError{Code: "23505", ConstraintName: "idempotency_keys_pkey"}, TxErrorIdempotencyDuplicate},
		{"attempts unique", &pgconn.PgError{Code: "23505", ConstraintName: "attempts_task_id_attempt_no_key"}, TxErrorInternalUnique},
		{"events unique", &pgconn.PgError{Code: "23505", ConstraintName: "events_task_id_task_seq_key"}, TxErrorInternalUnique},
		{"leases pkey", &pgconn.PgError{Code: "23505", ConstraintName: "leases_task_id_pkey"}, TxErrorInternalUnique},
		{"leases attempt unique", &pgconn.PgError{Code: "23505", ConstraintName: "leases_attempt_id_key"}, TxErrorInternalUnique},
		{"quota_reservations pkey", &pgconn.PgError{Code: "23505", ConstraintName: "quota_reservations_pkey"}, TxErrorInternalUnique},
		{"unknown unique", &pgconn.PgError{Code: "23505", ConstraintName: "some_other_constraint"}, TxErrorInternalUnique},
		{"foreign key violation", &pgconn.PgError{Code: "23503"}, TxErrorOther},
	}
	for _, tc := range cases {
		if got := ClassifyTxError(tc.err); got != tc.want {
			t.Fatalf("%s: ClassifyTxError = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRunTxWithRetryRetriesConflictsAndSucceeds(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)

	var delays []time.Duration
	calls := 0
	opts := TxRetryOptions{
		MaxRetries: 2,
		BaseDelay:  time.Millisecond,
		Sleep: func(_ context.Context, d time.Duration) error {
			delays = append(delays, d)
			return nil
		},
	}
	codes := []string{"40001", "40P01"}
	err := RunTxWithRetry(ctx, db.Pool, opts, func(tx pgx.Tx) error {
		calls++
		// Simulate a partial write that must be rolled back on conflict.
		if _, err := tx.Exec(ctx, `INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('global', 1, 0)`); err != nil {
			return err
		}
		if calls <= len(codes) {
			return fmt.Errorf("simulated conflict: %w", &pgconn.PgError{Code: codes[calls-1]})
		}
		return nil
	})
	if err != nil {
		t.Fatalf("RunTxWithRetry: %v", err)
	}
	if calls != 3 {
		t.Fatalf("fn calls = %d, want 3 (initial + 2 retries)", calls)
	}
	if len(delays) != 2 || delays[0] != time.Millisecond || delays[1] != 2*time.Millisecond {
		t.Fatalf("backoff delays = %v, want [1ms 2ms]", delays)
	}
	var quotaCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM quotas WHERE scope_key = 'global'`).Scan(&quotaCount); err != nil {
		t.Fatalf("count quotas: %v", err)
	}
	if quotaCount != 1 {
		t.Fatalf("quotas rows = %d, want 1 (failed attempts rolled back)", quotaCount)
	}
}

func TestRunTxWithRetryExhaustsAndMapsTo503(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)

	if DefaultMaxTxRetries != 3 {
		t.Fatalf("DefaultMaxTxRetries = %d, want 3", DefaultMaxTxRetries)
	}

	// Zero MaxRetries uses the default of 3 retries (4 total attempts).
	var delays []time.Duration
	calls := 0
	err := RunTxWithRetry(ctx, db.Pool, TxRetryOptions{
		Sleep: func(_ context.Context, d time.Duration) error {
			delays = append(delays, d)
			return nil
		},
	}, func(tx pgx.Tx) error {
		calls++
		return &pgconn.PgError{Code: "40001"}
	})
	requireSchedulerError(t, err, 503, CodeTXConflictRetryExhausted)
	if calls != 1+DefaultMaxTxRetries {
		t.Fatalf("fn calls = %d, want %d", calls, 1+DefaultMaxTxRetries)
	}
	wantDelays := []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond}
	if len(delays) != len(wantDelays) {
		t.Fatalf("delays = %v, want %v", delays, wantDelays)
	}
	for i := range wantDelays {
		if delays[i] != wantDelays[i] {
			t.Fatalf("delay[%d] = %v, want %v", i, delays[i], wantDelays[i])
		}
	}

	// Negative MaxRetries disables retries entirely.
	calls = 0
	err = RunTxWithRetry(ctx, db.Pool, TxRetryOptions{MaxRetries: -1}, func(tx pgx.Tx) error {
		calls++
		return &pgconn.PgError{Code: "40P01"}
	})
	requireSchedulerError(t, err, 503, CodeTXConflictRetryExhausted)
	if calls != 1 {
		t.Fatalf("fn calls with negative MaxRetries = %d, want 1", calls)
	}

	// A cancelled context aborts during backoff.
	calls = 0
	err = RunTxWithRetry(ctx, db.Pool, TxRetryOptions{
		Sleep: func(context.Context, time.Duration) error { return context.Canceled },
	}, func(tx pgx.Tx) error {
		calls++
		return &pgconn.PgError{Code: "40001"}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("sleep error = %v, want context.Canceled", err)
	}
	if calls != 1 {
		t.Fatalf("fn calls after cancelled sleep = %d, want 1", calls)
	}
}

func TestRunTxWithRetryClassifiesUniqueViolations(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)

	t.Run("internal unique maps to 500 without retry", func(t *testing.T) {
		calls := 0
		err := RunTxWithRetry(ctx, db.Pool, TxRetryOptions{}, func(tx pgx.Tx) error {
			calls++
			return fmt.Errorf("insert lease: %w", &pgconn.PgError{Code: "23505", ConstraintName: "leases_task_id_pkey"})
		})
		requireSchedulerError(t, err, 500, CodeInternal)
		if calls != 1 {
			t.Fatalf("fn calls = %d, want 1", calls)
		}
	})

	t.Run("claim_requests duplicate returned for replay path", func(t *testing.T) {
		calls := 0
		dupErr := fmt.Errorf("insert claim request: %w", &pgconn.PgError{Code: "23505", ConstraintName: "claim_requests_pkey"})
		err := RunTxWithRetry(ctx, db.Pool, TxRetryOptions{}, func(tx pgx.Tx) error {
			calls++
			return dupErr
		})
		if calls != 1 {
			t.Fatalf("fn calls = %d, want 1", calls)
		}
		if !errors.Is(err, dupErr) {
			t.Fatalf("error = %v, want original duplicate error", err)
		}
		if ClassifyTxError(err) != TxErrorClaimRequestDuplicate {
			t.Fatalf("classified error = %v, want TxErrorClaimRequestDuplicate", ClassifyTxError(err))
		}
		if _, ok := AsError(err); ok {
			t.Fatalf("claim_requests duplicate mapped to domain *Error, want unmodified error")
		}
	})

	t.Run("idempotency_keys duplicate returned for lookup path", func(t *testing.T) {
		calls := 0
		dupErr := fmt.Errorf("insert idempotency key: %w", &pgconn.PgError{Code: "23505", ConstraintName: "idempotency_keys_pkey"})
		err := RunTxWithRetry(ctx, db.Pool, TxRetryOptions{}, func(tx pgx.Tx) error {
			calls++
			return dupErr
		})
		if !errors.Is(err, dupErr) || calls != 1 {
			t.Fatalf("error = %v, calls = %d; want original error, 1 call", err, calls)
		}
		if ClassifyTxError(err) != TxErrorIdempotencyDuplicate {
			t.Fatalf("classified error = %v, want TxErrorIdempotencyDuplicate", ClassifyTxError(err))
		}
	})

	t.Run("real database unique violation maps to 500 without retry", func(t *testing.T) {
		calls := 0
		err := RunTxWithRetry(ctx, db.Pool, TxRetryOptions{}, func(tx pgx.Tx) error {
			calls++
			if _, err := tx.Exec(ctx, `INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('global', 1, 0)`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('global', 2, 0)`)
			return err
		})
		requireSchedulerError(t, err, 500, CodeInternal)
		if calls != 1 {
			t.Fatalf("fn calls = %d, want 1", calls)
		}
		var quotaCount int
		if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM quotas WHERE scope_key = 'global'`).Scan(&quotaCount); err != nil {
			t.Fatalf("count quotas: %v", err)
		}
		if quotaCount != 0 {
			t.Fatalf("quotas rows = %d, want 0 (duplicate transaction rolled back)", quotaCount)
		}
	})
}
