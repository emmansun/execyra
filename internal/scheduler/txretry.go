package scheduler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/emmansun/execyra/internal/store"
)

// DefaultMaxTxRetries is the maximum number of transaction retries after the
// first attempt for PostgreSQL serialization_failure (40001) and
// deadlock_detected (40P01) (design D3, task 4.7). Task-level Attempt retries
// (D5) are a separate mechanism and are never driven from here.
const DefaultMaxTxRetries = 3

// TxErrorClass classifies a transaction error by SQLSTATE/constraint name.
type TxErrorClass int

const (
	// TxErrorOther is any error that is not a recognized transaction conflict
	// or unique violation (including nil handled separately).
	TxErrorOther TxErrorClass = iota
	// TxErrorRetryableConflict is 40001 or 40P01 and may be retried.
	TxErrorRetryableConflict
	// TxErrorClaimRequestDuplicate is a 23505 on the claim_requests primary
	// key; Claim rolls back and hands the request to the replay matrix.
	TxErrorClaimRequestDuplicate
	// TxErrorIdempotencyDuplicate is a 23505 on the idempotency_keys primary
	// key; callers fall back to the idempotent-create lookup path.
	TxErrorIdempotencyDuplicate
	// TxErrorInternalUnique is a 23505 on constraints that indicate an
	// implementation defect; it maps to 500 INTERNAL and is never retried.
	TxErrorInternalUnique
)

// ClassifyTxError inspects err for a PostgreSQL error and classifies it
// according to design D3 and task 4.7.
func ClassifyTxError(err error) TxErrorClass {
	if err == nil {
		return TxErrorOther
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return TxErrorOther
	}
	switch pgErr.Code {
	case "40001", "40P01":
		return TxErrorRetryableConflict
	case "23505":
		switch pgErr.ConstraintName {
		case "claim_requests_pkey":
			return TxErrorClaimRequestDuplicate
		case "idempotency_keys_pkey":
			return TxErrorIdempotencyDuplicate
		case "attempts_task_id_attempt_no_key",
			"events_task_id_task_seq_key",
			"leases_task_id_pkey",
			"leases_attempt_id_key",
			"quota_reservations_pkey":
			return TxErrorInternalUnique
		default:
			// Unknown unique violations are also treated as implementation
			// defects rather than retried blindly.
			return TxErrorInternalUnique
		}
	default:
		return TxErrorOther
	}
}

// TxRetryOptions configures RunTxWithRetry. Zero values select the production
// defaults: DefaultMaxTxRetries retries, 20ms base delay and a context-aware
// timer sleep.
type TxRetryOptions struct {
	// MaxRetries is the number of retries after the first attempt. Zero means
	// DefaultMaxTxRetries; negative means no retries.
	MaxRetries int
	// BaseDelay is the initial backoff, doubled after each retry.
	BaseDelay time.Duration
	// Sleep waits for the backoff delay; injectable for deterministic tests.
	Sleep func(ctx context.Context, d time.Duration) error
}

func (o TxRetryOptions) maxRetries() int {
	switch {
	case o.MaxRetries < 0:
		return 0
	case o.MaxRetries == 0:
		return DefaultMaxTxRetries
	default:
		return o.MaxRetries
	}
}

func (o TxRetryOptions) baseDelay() time.Duration {
	if o.BaseDelay > 0 {
		return o.BaseDelay
	}
	return 20 * time.Millisecond
}

func (o TxRetryOptions) sleep(ctx context.Context, d time.Duration) error {
	if o.Sleep != nil {
		return o.Sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (o TxRetryOptions) delay(retryIndex int) time.Duration {
	base := o.baseDelay()
	for i := 0; i < retryIndex; i++ {
		if base >= time.Minute {
			return base
		}
		base *= 2
	}
	return base
}

// RunTxWithRetry executes fn inside a transaction with bounded retries on
// 40001/40P01 (exponential small backoff). When retries are exhausted it
// returns a 503 TX_CONFLICT_RETRY_EXHAUSTED *Error. Unique violations on
// implementation-defect constraints map to 500 INTERNAL without retrying;
// claim_requests/idempotency primary key duplicates are returned unmodified so
// callers can enter their replay/lookup paths.
func RunTxWithRetry(ctx context.Context, db store.Beginner, opts TxRetryOptions, fn func(pgx.Tx) error) error {
	maxRetries := opts.maxRetries()
	for attempt := 0; ; attempt++ {
		err := runTxOnce(ctx, db, fn)
		if err == nil {
			return nil
		}
		switch ClassifyTxError(err) {
		case TxErrorRetryableConflict:
			if attempt >= maxRetries {
				return &Error{
					Code:       CodeTXConflictRetryExhausted,
					HTTPStatus: 503,
					Message:    fmt.Sprintf("transaction conflict retry exhausted after %d retries", maxRetries),
				}
			}
			if sleepErr := opts.sleep(ctx, opts.delay(attempt)); sleepErr != nil {
				return sleepErr
			}
		case TxErrorInternalUnique:
			return &Error{
				Code:       CodeInternal,
				HTTPStatus: 500,
				Message:    "internal transaction error",
			}
		default:
			return err
		}
	}
}

func runTxOnce(ctx context.Context, db store.Beginner, fn func(pgx.Tx) error) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}
