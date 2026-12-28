-- name: InsertDaemonIfMissing :exec
INSERT INTO daemons (id)
VALUES ($1)
ON CONFLICT (id) DO NOTHING;

-- name: GetDaemonByID :one
SELECT * FROM daemons WHERE id = $1;

-- name: LockDaemonByID :one
SELECT * FROM daemons WHERE id = $1 FOR UPDATE;

-- name: UpdateDaemonRegistration :one
UPDATE daemons
SET version = sqlc.arg(version),
    capabilities = sqlc.arg(capabilities),
    current_incarnation_id = sqlc.narg(current_incarnation_id),
    registered_at = sqlc.arg(registered_at),
    last_seen_at = sqlc.arg(registered_at)
WHERE id = sqlc.arg(id)
RETURNING *;

-- name: RefreshDaemonRegistration :one
UPDATE daemons
SET version = sqlc.arg(version),
    capabilities = sqlc.arg(capabilities),
    last_seen_at = sqlc.arg(last_seen_at)
WHERE id = sqlc.arg(id)
RETURNING *;

-- name: UpdateDaemonLastSeen :exec
UPDATE daemons
SET last_seen_at = sqlc.arg(last_seen_at)
WHERE id = sqlc.arg(id);

-- name: UpdateDaemonStatus :one
UPDATE daemons
SET status = $2
WHERE id = $1
RETURNING *;

-- name: ListDaemons :many
SELECT * FROM daemons
ORDER BY last_seen_at DESC NULLS LAST, id ASC;
