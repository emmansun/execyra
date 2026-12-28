-- name: InsertEvent :one
INSERT INTO events (task_id, attempt_id, task_seq, daemon_seq, kind, payload)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING *;

-- name: ListEventsByTaskAfter :many
SELECT * FROM events
WHERE task_id = $1
  AND task_seq > $2
ORDER BY task_seq ASC
LIMIT $3;
