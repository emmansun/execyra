-- name: InsertQuotaIfMissing :exec
INSERT INTO quotas (scope_key, "limit", in_use)
VALUES ($1, $2, 0)
ON CONFLICT (scope_key) DO NOTHING;

-- name: UpsertQuotaLimit :exec
INSERT INTO quotas (scope_key, "limit", in_use)
VALUES ($1, $2, 0)
ON CONFLICT (scope_key) DO UPDATE
SET "limit" = EXCLUDED."limit";

-- name: GetQuotaByScopeKey :one
SELECT * FROM quotas WHERE scope_key = $1;

-- name: LockQuotaByScopeKey :one
SELECT * FROM quotas WHERE scope_key = $1 FOR UPDATE;

-- name: LockQuotasByScopeKeys :many
SELECT * FROM quotas
WHERE scope_key = ANY(sqlc.arg(scope_keys)::text[])
ORDER BY scope_key ASC
FOR UPDATE;

-- name: IncrementQuotaInUse :one
UPDATE quotas
SET in_use = in_use + 1
WHERE scope_key = $1
RETURNING *;

-- name: DecrementQuotaInUse :one
UPDATE quotas
SET in_use = in_use - 1
WHERE scope_key = $1
  AND in_use > 0
RETURNING *;

-- name: ListQuotas :many
SELECT * FROM quotas ORDER BY scope_key ASC;

-- name: ListQuotaUsageForInvariant :many
SELECT
    q.scope_key,
    q.in_use,
    COALESCE(r.reserved, 0)::int AS reserved
FROM quotas q
LEFT JOIN (
    SELECT scope_key, COUNT(*)::int AS reserved
    FROM quota_reservations
    GROUP BY scope_key
) r ON r.scope_key = q.scope_key
ORDER BY q.scope_key ASC;
