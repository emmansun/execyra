package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Beginner is satisfied by *pgxpool.Pool (and any transaction-aware test pool).
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
}

var (
	_ Beginner = (*pgxpool.Pool)(nil)
	_ DBTX     = (*pgxpool.Pool)(nil)
	_ DBTX     = (pgx.Tx)(nil)
)

// BootstrapDaemonToken binds a plaintext bootstrap token to a stable daemon_id.
type BootstrapDaemonToken struct {
	DaemonID string
	Token    string
}

// TokenHash returns the SHA-256 hash stored in api_tokens.token_hash.
// Plaintext tokens MUST never be persisted or logged.
func TokenHash(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

// InitQuotas seeds quota rows from deployment configuration (design D7/D16).
//
// By default it only inserts missing scopes (ON CONFLICT (scope_key) DO
// NOTHING); existing limits and in_use counters are left untouched so multiple
// API instances never overwrite each other's database-authoritative quotas.
// When syncExisting is true (EXECYRA_QUOTA_SYNC=true), existing rows have only
// their "limit" updated from configuration; in_use is NEVER modified, and a
// limit lower than the current in_use is permitted.
func InitQuotas(ctx context.Context, db Beginner, configured map[string]int, syncExisting bool) error {
	if len(configured) == 0 {
		return nil
	}
	scopes := make([]string, 0, len(configured))
	for scope, limit := range configured {
		if limit < 0 {
			return fmt.Errorf("quota %q: limit must be >= 0", scope)
		}
		scopes = append(scopes, scope)
	}
	sort.Strings(scopes)

	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin quota init tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := New(tx)
	for _, scope := range scopes {
		limit := configured[scope]
		if syncExisting {
			err = q.UpsertQuotaLimit(ctx, UpsertQuotaLimitParams{ScopeKey: scope, Limit: int32(limit)})
		} else {
			err = q.InsertQuotaIfMissing(ctx, InsertQuotaIfMissingParams{ScopeKey: scope, Limit: int32(limit)})
		}
		if err != nil {
			return fmt.Errorf("init quota %q: %w", scope, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit quota init: %w", err)
	}
	return nil
}

// BootstrapTokensParams describes bootstrap credentials written at startup.
type BootstrapTokensParams struct {
	ManagementToken string
	DaemonTokens    []BootstrapDaemonToken
}

// BootstrapTokens converges api_tokens to the configured bootstrap credentials
// (tasks 2.4, design D12/D16). Only SHA-256 hashes are stored; token values
// never appear in errors.
//
// The call is serialized by a transaction-scoped bootstrap advisory lock and is
// idempotent:
//   - the management token is bound to principal "bootstrap-management"
//     (role management, daemon_id NULL);
//   - each daemon token is bound to (daemon_id, role daemon);
//   - when a configured token changes for an identity, previously active rows
//     for that identity are revoked; re-configuring a previously revoked token
//     reactivates it;
//   - a token hash already bound to a different identity is rejected instead of
//     being silently ignored;
//   - identities absent from the configuration are left untouched. Removing a
//     token or daemon entry from configuration does NOT revoke existing rows;
//     explicit revocation is a separate operational action.
//
// Inserts use a plain INSERT so a concurrent writer that bypasses the bootstrap
// advisory lock aborts the transaction on the unique constraints instead of
// silently leaving an identity with no active token.
func BootstrapTokens(ctx context.Context, db Beginner, params BootstrapTokensParams) error {
	if params.ManagementToken == "" && len(params.DaemonTokens) == 0 {
		return nil
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin bootstrap tokens tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := New(tx)
	if err := q.LockAPITokenBootstrap(ctx); err != nil {
		return fmt.Errorf("lock bootstrap tokens: %w", err)
	}

	if params.ManagementToken != "" {
		if err := convergeBootstrapToken(ctx, q, bootstrapTokenSpec{
			principal: "bootstrap-management",
			role:      "management",
			daemonID:  pgtype.Text{Valid: false},
			token:     params.ManagementToken,
		}); err != nil {
			return fmt.Errorf("bootstrap management token: %w", err)
		}
	}

	for _, tok := range params.DaemonTokens {
		if tok.DaemonID == "" || tok.Token == "" {
			return fmt.Errorf("bootstrap daemon token requires non-empty daemon_id and token")
		}
		if err := convergeBootstrapToken(ctx, q, bootstrapTokenSpec{
			principal: tok.DaemonID,
			role:      "daemon",
			daemonID:  pgtype.Text{String: tok.DaemonID, Valid: true},
			token:     tok.Token,
		}); err != nil {
			return fmt.Errorf("bootstrap daemon token for %q: %w", tok.DaemonID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit bootstrap tokens: %w", err)
	}
	return nil
}

type bootstrapTokenSpec struct {
	principal string
	role      string
	daemonID  pgtype.Text
	token     string
}

func convergeBootstrapToken(ctx context.Context, q *Queries, spec bootstrapTokenSpec) error {
	hash := TokenHash(spec.token)

	existing, err := q.GetAPITokenByHash(ctx, hash)
	hasExisting := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("lookup token hash: %w", err)
	}
	if hasExisting {
		if existing.Principal != spec.principal || existing.Role != spec.role ||
			!sameDaemonBinding(existing.DaemonID, spec.daemonID) {
			return fmt.Errorf("token hash is already bound to a different principal")
		}
	}

	active, err := q.LockActiveAPITokensByIdentity(ctx, LockActiveAPITokensByIdentityParams{
		Principal: spec.principal,
		Role:      spec.role,
		DaemonID:  spec.daemonID,
	})
	if err != nil {
		return fmt.Errorf("lock active tokens: %w", err)
	}

	if hasExisting {
		// Revoke superseded active rows before reactivating the target so the
		// partial unique index (one active token per identity) is never violated
		// mid-transaction.
		for _, row := range active {
			if row.ID == existing.ID {
				continue
			}
			if err := q.RevokeAPIToken(ctx, row.ID); err != nil {
				return fmt.Errorf("revoke superseded token: %w", err)
			}
		}
		if existing.RevokedAt.Valid {
			if err := q.ReactivateAPIToken(ctx, existing.ID); err != nil {
				return fmt.Errorf("reactivate token: %w", err)
			}
		}
		return nil
	}

	for _, row := range active {
		if err := q.RevokeAPIToken(ctx, row.ID); err != nil {
			return fmt.Errorf("revoke superseded token: %w", err)
		}
	}
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("generate token id: %w", err)
	}
	if err := q.InsertAPIToken(ctx, InsertAPITokenParams{
		ID:        id,
		Principal: spec.principal,
		Role:      spec.role,
		DaemonID:  spec.daemonID,
		TokenHash: hash,
		ExpiresAt: pgtype.Timestamptz{Valid: false},
	}); err != nil {
		return fmt.Errorf("insert token: %w", err)
	}
	return nil
}

func sameDaemonBinding(a, b pgtype.Text) bool {
	if a.Valid != b.Valid {
		return false
	}
	return !a.Valid || a.String == b.String
}
