-- name: CreateTask :one
INSERT INTO tasks (
    id, provider, repo_url, ref, instruction, instruction_sha256,
    status, priority, max_attempts, next_run_at
) VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10
)
RETURNING *;

-- name: GetTaskByID :one
SELECT * FROM tasks WHERE id = $1;

-- name: LockTaskByID :one
SELECT * FROM tasks WHERE id = $1 FOR UPDATE;

-- name: LockNextQueuedTask :one
SELECT * FROM tasks
WHERE status = 'queued'
  AND next_run_at <= sqlc.arg(decision_time)
  AND cancel_requested_at IS NULL
  AND (
      cardinality(sqlc.arg(providers)::text[]) = 0
      OR provider = ANY(sqlc.arg(providers)::text[])
  )
ORDER BY priority DESC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;

-- name: LockNextClaimableTask :one
SELECT * FROM tasks
WHERE status = 'queued'
  AND next_run_at <= clock_timestamp()
  AND cancel_requested_at IS NULL
  AND provider = ANY(sqlc.arg(providers)::text[])
ORDER BY priority DESC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;

-- name: ListTasks :many
SELECT * FROM tasks
ORDER BY created_at DESC, id DESC
LIMIT sqlc.arg(limit_count);

-- name: IncrementTaskFencingEpoch :one
UPDATE tasks
SET fencing_epoch = fencing_epoch + 1
WHERE id = $1
RETURNING fencing_epoch;

-- name: IncrementTaskEventSeq :one
UPDATE tasks
SET event_seq = event_seq + 1
WHERE id = $1
RETURNING event_seq;

-- name: CASUpdateTaskStatus :one
UPDATE tasks
SET status = sqlc.arg(new_status),
    current_attempt_id = sqlc.narg(current_attempt_id),
    version = version + 1,
    updated_at = clock_timestamp()
WHERE id = sqlc.arg(id)
  AND status = sqlc.arg(expected_status)
  AND version = sqlc.arg(expected_version)
RETURNING *;

-- name: CASMarkTaskCancelling :one
UPDATE tasks
SET status = 'cancelling',
    cancel_requested_at = sqlc.arg(cancel_requested_at),
    version = version + 1,
    updated_at = clock_timestamp()
WHERE id = sqlc.arg(id)
  AND status = sqlc.arg(expected_status)
  AND version = sqlc.arg(expected_version)
RETURNING *;
