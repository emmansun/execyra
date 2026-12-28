package store

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ErrQuotaExceeded is returned by ReserveQuotas when at least one managed
// quota scope has in_use >= limit. The caller must roll back the enclosing
// transaction.
var ErrQuotaExceeded = errors.New("store: quota exceeded")

// QuotaScopesForProvider returns the sorted quota scope keys checked for a
// Claim of a task using provider: global plus provider:<name> (design D7).
func QuotaScopesForProvider(provider string) []string {
	scopes := []string{"global", "provider:" + provider}
	sort.Strings(scopes)
	return scopes
}

// ReserveQuotas locks the managed quota rows for provider's scopes in
// ascending scope_key order (design D7/D17), verifies in_use < limit for every
// managed row (in_use >= limit is rejected; the code never assumes in_use <=
// limit), and for each actually managed scope inserts a quota_reservations
// row and increments quotas.in_use by one.
//
// Scopes without a row in quotas are unmanaged and unlimited, so no
// reservation is written for them. The returned slice lists the scopes that
// were reserved (ascending), which is the snapshot ReleaseQuotas later
// decrements. On ErrQuotaExceeded no reservation or increment has been
// written; callers MUST roll back to discard any other Claim writes.
func ReserveQuotas(ctx context.Context, db DBTX, attemptID uuid.UUID, provider string) ([]string, error) {
	if attemptID == uuid.Nil {
		return nil, errors.New("ReserveQuotas: attempt id is required")
	}
	if provider == "" {
		return nil, errors.New("ReserveQuotas: provider is required")
	}
	q := New(db)
	scopes := QuotaScopesForProvider(provider)
	rows, err := q.LockQuotasByScopeKeys(ctx, scopes)
	if err != nil {
		return nil, fmt.Errorf("lock quotas for provider %q: %w", provider, err)
	}
	for _, row := range rows {
		if row.InUse >= row.Limit {
			return nil, fmt.Errorf("scope %q: in_use %d >= limit %d: %w", row.ScopeKey, row.InUse, row.Limit, ErrQuotaExceeded)
		}
	}
	reserved := make([]string, 0, len(rows))
	for _, row := range rows {
		if err := q.InsertQuotaReservation(ctx, InsertQuotaReservationParams{
			AttemptID: attemptID,
			ScopeKey:  row.ScopeKey,
		}); err != nil {
			return nil, fmt.Errorf("insert quota reservation for scope %q: %w", row.ScopeKey, err)
		}
		if _, err := q.IncrementQuotaInUse(ctx, row.ScopeKey); err != nil {
			return nil, fmt.Errorf("increment quota in_use for scope %q: %w", row.ScopeKey, err)
		}
		reserved = append(reserved, row.ScopeKey)
	}
	return reserved, nil
}

// ReleaseQuotas releases the quota reservations persisted for attemptID
// exactly once (design D7): it deletes every quota_reservations row for the
// attempt and decrements in_use only for the scope_keys returned by that
// DELETE. A second call deletes zero rows and therefore decrements nothing.
// Release follows the persisted reservation snapshot, not the current quota
// configuration. The returned slice lists the released scopes (ascending).
func ReleaseQuotas(ctx context.Context, db DBTX, attemptID uuid.UUID) ([]string, error) {
	if attemptID == uuid.Nil {
		return nil, errors.New("ReleaseQuotas: attempt id is required")
	}
	q := New(db)
	released, err := q.DeleteQuotaReservationsByAttemptID(ctx, attemptID)
	if err != nil {
		return nil, fmt.Errorf("delete quota reservations for attempt %s: %w", attemptID, err)
	}
	sort.Strings(released)
	for _, scope := range released {
		if _, err := q.DecrementQuotaInUse(ctx, scope); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("decrement quota in_use for scope %q: %w", scope, ErrQuotaInvariant)
			}
			return nil, fmt.Errorf("decrement quota in_use for scope %q: %w", scope, err)
		}
	}
	return released, nil
}

// ErrQuotaInvariant reports that releasing a reservation could not decrement
// its quota row (missing row or in_use already zero), which indicates the
// database quota counters are inconsistent.
var ErrQuotaInvariant = errors.New("store: quota invariant violated during release")
