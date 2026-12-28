package store

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

// QuotaInvariantMismatch describes a single scope whose quotas.in_use differs
// from the number of quota_reservations rows for that scope.
type QuotaInvariantMismatch struct {
	ScopeKey         string
	InUse            int32
	ReservationCount int32
}

// QuotaInvariantError is returned by VerifyQuotaInvariants when the database is
// inconsistent. It intentionally does NOT attempt auto-repair (fail fast).
type QuotaInvariantError struct {
	Mismatches []QuotaInvariantMismatch
}

func (e *QuotaInvariantError) Error() string {
	parts := make([]string, 0, len(e.Mismatches))
	for _, m := range e.Mismatches {
		parts = append(parts, fmt.Sprintf("%s: in_use=%d reservations=%d", m.ScopeKey, m.InUse, m.ReservationCount))
	}
	return "quota invariants violated: " + strings.Join(parts, "; ")
}

// VerifyQuotaInvariants checks that for every scope_key,
// quotas.in_use == COUNT(*) of quota_reservations for that scope.
//
// Per design D7 (fourth review P1), both counters are read in a single
// REPEATABLE READ READ ONLY snapshot so concurrent Claim/Complete transactions
// on other API instances cannot cause cross-statement false positives.
// A real mismatch still fails fast with *QuotaInvariantError.
func VerifyQuotaInvariants(ctx context.Context, db Beginner) error {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return fmt.Errorf("begin quota invariant snapshot: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := New(tx).ListQuotaUsageForInvariant(ctx)
	if err != nil {
		return fmt.Errorf("read quota usage: %w", err)
	}

	var mismatches []QuotaInvariantMismatch
	for _, row := range rows {
		if row.InUse != row.Reserved {
			mismatches = append(mismatches, QuotaInvariantMismatch{
				ScopeKey:         row.ScopeKey,
				InUse:            row.InUse,
				ReservationCount: row.Reserved,
			})
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit quota invariant snapshot: %w", err)
	}
	if len(mismatches) > 0 {
		return &QuotaInvariantError{Mismatches: mismatches}
	}
	return nil
}

// VerifyLeaseKeyInvariants fails fast when any active lease references a
// key_version for which no secret is configured (design D3/D16, tasks 5.8).
//
// Only active leases matter: lease rows exist only while ownership is active,
// so historical settled requests do not require their old keys (RH-M1-030).
func VerifyLeaseKeyInvariants(ctx context.Context, db DBTX, secrets map[int][]byte) error {
	versions, err := New(db).ListDistinctLeaseKeyVersions(ctx)
	if err != nil {
		return fmt.Errorf("read active lease key versions: %w", err)
	}
	var missing []int
	for _, v := range versions {
		if len(secrets[int(v)]) == 0 {
			missing = append(missing, int(v))
		}
	}
	if len(missing) > 0 {
		sort.Ints(missing)
		return fmt.Errorf("active leases reference unconfigured lease key_version(s): %v", missing)
	}
	return nil
}

// IsQuotaInvariantError reports whether err (or any wrapped error) is a
// *QuotaInvariantError.
func IsQuotaInvariantError(err error) bool {
	var target *QuotaInvariantError
	return errors.As(err, &target)
}
