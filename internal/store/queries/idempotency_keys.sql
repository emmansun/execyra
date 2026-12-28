-- name: InsertIdempotencyKey :exec
INSERT INTO idempotency_keys (principal, key, request_hash, task_id, expires_at)
VALUES ($1, $2, $3, $4, $5);

-- name: GetIdempotencyKey :one
SELECT * FROM idempotency_keys
WHERE principal = $1 AND key = $2;

-- name: DeleteExpiredIdempotencyKeys :execrows
DELETE FROM idempotency_keys
WHERE expires_at <= now();
