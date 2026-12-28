-- name: CreateAttempt :one
INSERT INTO attempts (
    id, task_id, attempt_no, daemon_id, incarnation_id,
    lease_token_hash, lease_key_version, fence_epoch, status
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9
)
RETURNING *;

-- name: GetAttemptByID :one
SELECT * FROM attempts WHERE id = $1;

-- name: LockAttemptByID :one
SELECT * FROM attempts WHERE id = $1 FOR UPDATE;

-- name: ListAttemptsByTask :many
SELECT * FROM attempts
WHERE task_id = $1
ORDER BY attempt_no DESC;

-- name: GetLatestAttemptByTaskID :one
SELECT * FROM attempts
WHERE task_id = $1
ORDER BY attempt_no DESC
LIMIT 1;

-- name: GetMaxAttemptNoForTask :one
SELECT COALESCE(MAX(attempt_no), 0)::int AS max_attempt_no
FROM attempts
WHERE task_id = $1;

-- name: StartAttempt :one
UPDATE attempts
SET status = 'running',
    started_at = sqlc.arg(started_at)
WHERE id = sqlc.arg(id)
  AND status = 'leased'
RETURNING *;

-- name: FinalizeAttempt :one
UPDATE attempts
SET status = sqlc.arg(status),
    finished_at = sqlc.arg(finished_at),
    exit_code = sqlc.narg(exit_code),
    error_code = sqlc.narg(error_code),
    termination_result = sqlc.narg(termination_result),
    termination_confirmed = sqlc.arg(termination_confirmed),
    execution_cleanup_status = sqlc.arg(execution_cleanup_status),
    result_fingerprint = sqlc.narg(result_fingerprint),
    committed_task_status = sqlc.narg(committed_task_status)
WHERE id = sqlc.arg(id)
  AND status IN ('leased', 'running')
RETURNING *;
