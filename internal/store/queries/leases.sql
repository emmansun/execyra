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

-- name: UpdateLeaseHeartbeat :one
-- Heartbeat extends an active lease; the WHERE clause repeats the ownership
-- binding so a concurrently replaced lease can never be renewed.
UPDATE leases
SET expires_at = sqlc.arg(expires_at),
    heartbeat_at = sqlc.arg(heartbeat_at)
WHERE task_id = sqlc.arg(task_id)
  AND attempt_id = sqlc.arg(attempt_id)
  AND owner_daemon_id = sqlc.arg(owner_daemon_id)
  AND epoch = sqlc.arg(epoch)
RETURNING *;

-- name: ListExpiredLeaseCandidates :many
-- Reconciler candidate selection is lock-free; each candidate is rechecked
-- after all row locks are held (design D6/D10).
SELECT task_id FROM leases
WHERE expires_at <= clock_timestamp()
ORDER BY task_id
LIMIT sqlc.arg(limit_count);

-- name: DeleteLeaseByTaskID :one
DELETE FROM leases WHERE task_id = $1
RETURNING *;

-- name: ListDistinctLeaseKeyVersions :many
SELECT DISTINCT key_version FROM leases ORDER BY key_version;
