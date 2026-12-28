package store_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestTokenHash(t *testing.T) {
	t.Parallel()
	h1 := store.TokenHash("token-abc")
	h2 := store.TokenHash("token-abc")
	if !bytes.Equal(h1, h2) {
		t.Fatal("TokenHash is not deterministic")
	}
	if len(h1) != 32 {
		t.Fatalf("len(TokenHash) = %d, want 32", len(h1))
	}
	if bytes.Contains(h1, []byte("token-abc")) {
		t.Fatal("TokenHash contains the plaintext token")
	}
	if bytes.Equal(h1, store.TokenHash("token-abd")) {
		t.Fatal("TokenHash collided for different tokens")
	}
}

func TestInitQuotasDefaultOnlySeedsMissingScopes(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)

	if err := store.InitQuotas(ctx, db.Pool, map[string]int{
		"global":         5,
		"provider:codex": 2,
	}, false); err != nil {
		t.Fatalf("InitQuotas initial error = %v", err)
	}

	q := store.New(db.Pool)
	global, err := q.GetQuotaByScopeKey(ctx, "global")
	if err != nil {
		t.Fatalf("get global quota: %v", err)
	}
	if global.Limit != 5 || global.InUse != 0 {
		t.Fatalf("global quota = %+v, want limit=5 in_use=0", global)
	}

	// Simulate runtime state and an operator-modified DB limit.
	if _, err := db.Pool.Exec(ctx, `UPDATE quotas SET "limit" = 9, in_use = 3 WHERE scope_key = 'global'`); err != nil {
		t.Fatalf("update global quota: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE quotas SET "limit" = 7 WHERE scope_key = 'provider:codex'`); err != nil {
		t.Fatalf("update codex quota: %v", err)
	}

	// Another instance starts with different config; default mode must not
	// overwrite existing limits or in_use, but should insert missing scopes.
	if err := store.InitQuotas(ctx, db.Pool, map[string]int{
		"global":          1,
		"provider:codex":  1,
		"provider:claude": 4,
	}, false); err != nil {
		t.Fatalf("InitQuotas second error = %v", err)
	}

	global, err = q.GetQuotaByScopeKey(ctx, "global")
	if err != nil {
		t.Fatalf("get global quota: %v", err)
	}
	if global.Limit != 9 || global.InUse != 3 {
		t.Fatalf("global quota after default seed = %+v, want limit=9 in_use=3 (untouched)", global)
	}
	codex, err := q.GetQuotaByScopeKey(ctx, "provider:codex")
	if err != nil {
		t.Fatalf("get codex quota: %v", err)
	}
	if codex.Limit != 7 {
		t.Fatalf("codex limit = %d, want 7 (untouched)", codex.Limit)
	}
	claude, err := q.GetQuotaByScopeKey(ctx, "provider:claude")
	if err != nil {
		t.Fatalf("get claude quota: %v", err)
	}
	if claude.Limit != 4 || claude.InUse != 0 {
		t.Fatalf("claude quota = %+v, want limit=4 in_use=0", claude)
	}
}

func TestInitQuotasSyncUpdatesLimitOnly(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)

	if _, err := db.Pool.Exec(ctx, `INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('global', 10, 8)`); err != nil {
		t.Fatalf("seed quota: %v", err)
	}

	// QUOTA_SYNC=true updates existing limit even below in_use, never in_use.
	if err := store.InitQuotas(ctx, db.Pool, map[string]int{
		"global":         5,
		"provider:codex": 2,
	}, true); err != nil {
		t.Fatalf("InitQuotas sync error = %v", err)
	}

	q := store.New(db.Pool)
	global, err := q.GetQuotaByScopeKey(ctx, "global")
	if err != nil {
		t.Fatalf("get global quota: %v", err)
	}
	if global.Limit != 5 {
		t.Fatalf("global limit = %d, want 5 (synced)", global.Limit)
	}
	if global.InUse != 8 {
		t.Fatalf("global in_use = %d, want 8 (never modified)", global.InUse)
	}
	codex, err := q.GetQuotaByScopeKey(ctx, "provider:codex")
	if err != nil {
		t.Fatalf("get codex quota: %v", err)
	}
	if codex.Limit != 2 || codex.InUse != 0 {
		t.Fatalf("codex quota = %+v, want limit=2 in_use=0", codex)
	}

	if err := store.InitQuotas(ctx, db.Pool, map[string]int{"bad": -1}, false); err == nil {
		t.Fatal("InitQuotas negative limit error = nil, want error")
	}
	if err := store.InitQuotas(ctx, db.Pool, nil, false); err != nil {
		t.Fatalf("InitQuotas empty error = %v", err)
	}
}

func TestVerifyQuotaInvariants(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)

	if _, err := db.Pool.Exec(ctx, `INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('global', 5, 1)`); err != nil {
		t.Fatalf("seed quota: %v", err)
	}
	_, attemptID := seedTaskAndAttempt(t, ctx, db)
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO quota_reservations (attempt_id, scope_key) VALUES ($1, 'global')
	`, attemptID); err != nil {
		t.Fatalf("seed reservation: %v", err)
	}

	if err := store.VerifyQuotaInvariants(ctx, db.Pool); err != nil {
		t.Fatalf("VerifyQuotaInvariants consistent error = %v", err)
	}

	// Introduce a real mismatch: in_use=2 but only one reservation row.
	if _, err := db.Pool.Exec(ctx, `UPDATE quotas SET in_use = 2 WHERE scope_key = 'global'`); err != nil {
		t.Fatalf("update quota: %v", err)
	}
	err := store.VerifyQuotaInvariants(ctx, db.Pool)
	if err == nil {
		t.Fatal("VerifyQuotaInvariants mismatch error = nil, want error")
	}
	if !store.IsQuotaInvariantError(err) {
		t.Fatalf("error type = %T, want *store.QuotaInvariantError", err)
	}
	var invErr *store.QuotaInvariantError
	if !errors.As(err, &invErr) {
		t.Fatalf("errors.As failed: %v", err)
	}
	if len(invErr.Mismatches) != 1 {
		t.Fatalf("mismatches = %+v, want 1", invErr.Mismatches)
	}
	m := invErr.Mismatches[0]
	if m.ScopeKey != "global" || m.InUse != 2 || m.ReservationCount != 1 {
		t.Fatalf("mismatch = %+v, want global in_use=2 reservations=1", m)
	}
}

func TestVerifyLeaseKeyInvariants(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)

	secrets := map[int][]byte{1: []byte("0123456789abcdef0123456789abcdef")}
	if err := store.VerifyLeaseKeyInvariants(ctx, db.Pool, secrets); err != nil {
		t.Fatalf("no leases should pass: %v", err)
	}

	taskID, attemptID := seedTaskAndAttempt(t, ctx, db)
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO leases (
			task_id, attempt_id, owner_daemon_id, epoch,
			token_hash, key_version, expires_at, heartbeat_at
		) VALUES ($1, $2, 'daemon-1', 1, $3, 2, now() + interval '1 minute', now())
	`, taskID, attemptID, []byte("hash")); err != nil {
		t.Fatalf("seed lease: %v", err)
	}

	err := store.VerifyLeaseKeyInvariants(ctx, db.Pool, secrets)
	if err == nil {
		t.Fatal("VerifyLeaseKeyInvariants with missing key_version error = nil, want error")
	}
	if !strings.Contains(err.Error(), "2") {
		t.Fatalf("error = %q, want mention of missing key_version 2", err)
	}

	secrets[2] = []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err := store.VerifyLeaseKeyInvariants(ctx, db.Pool, secrets); err != nil {
		t.Fatalf("with configured versions error = %v", err)
	}

	// Settled leases are deleted; history does not block key removal.
	if _, err := db.Pool.Exec(ctx, `DELETE FROM leases WHERE task_id = $1`, taskID); err != nil {
		t.Fatalf("delete lease: %v", err)
	}
	delete(secrets, 2)
	if err := store.VerifyLeaseKeyInvariants(ctx, db.Pool, secrets); err != nil {
		t.Fatalf("after lease settlement error = %v, want nil", err)
	}
}

func TestBootstrapTokens(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)

	const (
		mgmtToken  = "management-bootstrap-secret"
		daemonTok  = "daemon-bootstrap-secret"
		daemonID   = "daemon-1"
		otherToken = "other-daemon-secret"
	)
	params := store.BootstrapTokensParams{
		ManagementToken: mgmtToken,
		DaemonTokens: []store.BootstrapDaemonToken{
			{DaemonID: daemonID, Token: daemonTok},
			{DaemonID: "daemon-2", Token: otherToken},
		},
	}
	if err := store.BootstrapTokens(ctx, db.Pool, params); err != nil {
		t.Fatalf("BootstrapTokens error = %v", err)
	}

	q := store.New(db.Pool)
	mgmt, err := q.GetAPITokenByHash(ctx, store.TokenHash(mgmtToken))
	if err != nil {
		t.Fatalf("get management token: %v", err)
	}
	if mgmt.Role != "management" || mgmt.Principal != "bootstrap-management" || mgmt.DaemonID.Valid {
		t.Fatalf("management token = %+v", mgmt)
	}
	if mgmt.ExpiresAt.Valid || mgmt.RevokedAt.Valid {
		t.Fatalf("management token should not be pre-expired or revoked: %+v", mgmt)
	}

	dt, err := q.GetAPITokenByHash(ctx, store.TokenHash(daemonTok))
	if err != nil {
		t.Fatalf("get daemon token: %v", err)
	}
	if dt.Role != "daemon" || dt.Principal != daemonID || !dt.DaemonID.Valid || dt.DaemonID.String != daemonID {
		t.Fatalf("daemon token = %+v", dt)
	}

	// Database must store only hashes, never plaintext tokens.
	rows, err := db.Pool.Query(ctx, `SELECT token_hash FROM api_tokens`)
	if err != nil {
		t.Fatalf("query token hashes: %v", err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var hash []byte
		if err := rows.Scan(&hash); err != nil {
			t.Fatalf("scan token hash: %v", err)
		}
		seen++
		for _, plain := range []string{mgmtToken, daemonTok, otherToken} {
			if bytes.Contains(hash, []byte(plain)) {
				t.Fatalf("api_tokens.token_hash contains plaintext token %q", plain)
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate token hashes: %v", err)
	}
	if seen != 3 {
		t.Fatalf("api_tokens rows = %d, want 3", seen)
	}

	// Idempotent when the same bootstrap tokens are provided again.
	if err := store.BootstrapTokens(ctx, db.Pool, params); err != nil {
		t.Fatalf("second BootstrapTokens error = %v", err)
	}
	var count int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM api_tokens`).Scan(&count); err != nil {
		t.Fatalf("count api_tokens: %v", err)
	}
	if count != 3 {
		t.Fatalf("api_tokens count after bootstrap rerun = %d, want 3", count)
	}

	// No-op when nothing configured.
	if err := store.BootstrapTokens(ctx, db.Pool, store.BootstrapTokensParams{}); err != nil {
		t.Fatalf("empty BootstrapTokens error = %v", err)
	}

	// Errors must not leak token values.
	err = store.BootstrapTokens(ctx, db.Pool, store.BootstrapTokensParams{
		DaemonTokens: []store.BootstrapDaemonToken{{DaemonID: "", Token: "leaky-secret-token"}},
	})
	if err == nil {
		t.Fatal("invalid bootstrap token error = nil, want error")
	}
	if strings.Contains(err.Error(), "leaky-secret-token") {
		t.Fatalf("error leaked token: %v", err)
	}
}

func TestBootstrapTokensRotation(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := testContext(t)
	q := store.New(db.Pool)

	initial := store.BootstrapTokensParams{
		ManagementToken: "mgmt-token-v1",
		DaemonTokens: []store.BootstrapDaemonToken{
			{DaemonID: "daemon-1", Token: "daemon-1-token-v1"},
			{DaemonID: "daemon-2", Token: "daemon-2-token-v1"},
		},
	}
	rerotated := store.BootstrapTokensParams{
		ManagementToken: "mgmt-token-v2",
		DaemonTokens: []store.BootstrapDaemonToken{
			{DaemonID: "daemon-1", Token: "daemon-1-token-v2"},
			{DaemonID: "daemon-2", Token: "daemon-2-token-v2"},
		},
	}
	countTokens := func() int {
		t.Helper()
		var count int
		if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM api_tokens`).Scan(&count); err != nil {
			t.Fatalf("count api_tokens: %v", err)
		}
		return count
	}
	assertRevoked := func(label string, revoked bool, token string) {
		t.Helper()
		row, err := q.GetAPITokenByHash(ctx, store.TokenHash(token))
		if err != nil {
			t.Fatalf("get %s token: %v", label, err)
		}
		if row.RevokedAt.Valid != revoked {
			t.Fatalf("%s token revoked = %v, want %v", label, row.RevokedAt.Valid, revoked)
		}
	}

	if err := store.BootstrapTokens(ctx, db.Pool, initial); err != nil {
		t.Fatalf("initial BootstrapTokens error = %v", err)
	}
	if err := store.BootstrapTokens(ctx, db.Pool, rerotated); err != nil {
		t.Fatalf("rotated BootstrapTokens error = %v", err)
	}

	// Rotation revokes every superseded hash while the new hashes are active.
	assertRevoked("management v1", true, "mgmt-token-v1")
	assertRevoked("daemon-1 v1", true, "daemon-1-token-v1")
	assertRevoked("daemon-2 v1", true, "daemon-2-token-v1")
	assertRevoked("management v2", false, "mgmt-token-v2")
	assertRevoked("daemon-1 v2", false, "daemon-1-token-v2")
	assertRevoked("daemon-2 v2", false, "daemon-2-token-v2")
	if got := countTokens(); got != 6 {
		t.Fatalf("api_tokens count after rotation = %d, want 6 (old rows retained but revoked)", got)
	}

	// A hash already bound to a different identity must fail loudly instead of
	// being silently swallowed, and must roll back the whole transaction.
	err := store.BootstrapTokens(ctx, db.Pool, store.BootstrapTokensParams{
		DaemonTokens: []store.BootstrapDaemonToken{{DaemonID: "daemon-3", Token: "mgmt-token-v2"}},
	})
	if err == nil || !strings.Contains(err.Error(), "different principal") {
		t.Fatalf("conflicting bootstrap token error = %v, want different principal", err)
	}
	if strings.Contains(err.Error(), "mgmt-token-v2") {
		t.Fatalf("conflicting bootstrap error leaked token value: %v", err)
	}
	if got := countTokens(); got != 6 {
		t.Fatalf("api_tokens count after conflict = %d, want 6 (rolled back)", got)
	}

	// Re-configuring the original tokens reactivates them in place and revokes
	// the v2 rows without growing the table.
	if err := store.BootstrapTokens(ctx, db.Pool, initial); err != nil {
		t.Fatalf("revert BootstrapTokens error = %v", err)
	}
	assertRevoked("management v1", false, "mgmt-token-v1")
	assertRevoked("daemon-1 v1", false, "daemon-1-token-v1")
	assertRevoked("daemon-2 v1", false, "daemon-2-token-v1")
	assertRevoked("management v2", true, "mgmt-token-v2")
	assertRevoked("daemon-1 v2", true, "daemon-1-token-v2")
	assertRevoked("daemon-2 v2", true, "daemon-2-token-v2")
	if got := countTokens(); got != 6 {
		t.Fatalf("api_tokens count after revert = %d, want 6", got)
	}

	// Identities absent from the configuration are left untouched.
	if err := store.BootstrapTokens(ctx, db.Pool, store.BootstrapTokensParams{
		ManagementToken: "mgmt-token-v1",
	}); err != nil {
		t.Fatalf("partial BootstrapTokens error = %v", err)
	}
	assertRevoked("daemon-1 v1", false, "daemon-1-token-v1")
	assertRevoked("daemon-2 v1", false, "daemon-2-token-v1")
}

func seedTaskAndAttempt(t *testing.T, ctx context.Context, db *pg.DB) (uuid.UUID, uuid.UUID) {
	t.Helper()
	taskID, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	attemptID, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status)
		VALUES ($1, 'codex', 'https://github.com/example/repo.git', 'main', 'test instruction', $2, 'queued')
	`, taskID, []byte("ihash")); err != nil {
		t.Fatalf("insert task: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO attempts (
			id, task_id, attempt_no, daemon_id, incarnation_id,
			lease_token_hash, lease_key_version, fence_epoch, status
		) VALUES ($1, $2, 1, 'daemon-1', $3, $4, 1, 1, 'leased')
	`, attemptID, taskID, uuid.New(), []byte("thash")); err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
	return taskID, attemptID
}
