-- name: UpsertLease :one
INSERT INTO leases (
    task_id, attempt_id, owner_daemon_id, epoch,
    token_hash, key_version, expires_at, heartbeat_at
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7, $8
)
ON CONFLICT (task_id) DO UPDATE
SET attempt_id = EXCLUDED.attempt_id,
    owner_daemon_id = EXCLUDED.owner_daemon_id,
    epoch = EXCLUDED.epoch,
    token_hash = EXCLUDED.token_hash,
    key_version = EXCLUDED.key_version,
    expires_at = EXCLUDED.expires_at,
    heartbeat_at = EXCLUDED.heartbeat_at
RETURNING *;

-- name: GetLeaseByTaskID :one
SELECT * FROM leases WHERE task_id = $1;

-- name: GetLeaseByAttemptID :one
SELECT * FROM leases WHERE attempt_id = $1;

-- name: LockLeaseByTaskID :one
SELECT * FROM leases WHERE task_id = $1 FOR UPDATE;

-- name: DeleteLeaseByTaskID :one
DELETE FROM leases WHERE task_id = $1
RETURNING *;

-- name: ListDistinctLeaseKeyVersions :many
SELECT DISTINCT key_version FROM leases ORDER BY key_version;
