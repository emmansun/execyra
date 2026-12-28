-- name: LockAPITokenBootstrap :exec
SELECT pg_advisory_xact_lock(hashtextextended('execyra:api_tokens:bootstrap', 0));

-- name: LockActiveAPITokensByIdentity :many
SELECT * FROM api_tokens
WHERE principal = sqlc.arg(principal)
  AND role = sqlc.arg(role)
  AND daemon_id IS NOT DISTINCT FROM (sqlc.narg(daemon_id)::text)
  AND revoked_at IS NULL
ORDER BY created_at ASC, id ASC
FOR UPDATE;

-- name: RevokeAPIToken :exec
UPDATE api_tokens
SET revoked_at = clock_timestamp()
WHERE id = sqlc.arg(id)
  AND revoked_at IS NULL;

-- name: ReactivateAPIToken :exec
UPDATE api_tokens
SET revoked_at = NULL
WHERE id = sqlc.arg(id);

-- name: InsertAPIToken :exec
INSERT INTO api_tokens (id, principal, role, daemon_id, token_hash, expires_at)
VALUES ($1, $2, $3, $4, $5, $6);

-- name: GetAPITokenByHash :one
SELECT * FROM api_tokens WHERE token_hash = $1;

-- name: GetActiveAPITokenByHash :one
SELECT * FROM api_tokens
WHERE token_hash = $1
  AND revoked_at IS NULL
  AND (expires_at IS NULL OR expires_at > clock_timestamp());

-- name: ListAPITokens :many
SELECT * FROM api_tokens ORDER BY created_at ASC, id ASC;
