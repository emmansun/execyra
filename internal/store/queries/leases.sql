-- name: InsertLease :one
-- Claim inserts the lease row for a queued task (which must not already own a
-- lease). A plain INSERT keeps a duplicate key a 23505 signal that maps to
-- INTERNAL instead of silently updating an existing lease row.
INSERT INTO leases (
    task_id, attempt_id, owner_daemon_id, epoch,
    token_hash, key_version, expires_at, heartbeat_at
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7, $8
)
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
