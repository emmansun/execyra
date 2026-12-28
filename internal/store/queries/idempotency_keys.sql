-- name: InsertIdempotencyKey :exec
INSERT INTO idempotency_keys (principal, key, request_hash, task_id, expires_at)
VALUES ($1, $2, $3, $4, $5);

-- name: GetIdempotencyKey :one
SELECT * FROM idempotency_keys
WHERE principal = $1 AND key = $2;

-- name: DeleteExpiredIdempotencyKeys :execrows
DELETE FROM idempotency_keys
WHERE expires_at <= now();

-- name: DeleteExpiredIdempotencyKey :execrows
DELETE FROM idempotency_keys
WHERE principal = sqlc.arg(principal)
  AND key = sqlc.arg(key)
  AND expires_at <= sqlc.arg(now_time);
