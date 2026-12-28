-- name: InsertQuotaReservation :exec
INSERT INTO quota_reservations (attempt_id, scope_key)
VALUES ($1, $2);

-- name: DeleteQuotaReservationsByAttemptID :many
DELETE FROM quota_reservations
WHERE attempt_id = $1
RETURNING scope_key;

-- name: ListQuotaReservationsByAttemptID :many
SELECT * FROM quota_reservations
WHERE attempt_id = $1
ORDER BY scope_key ASC;

-- name: ListQuotaReservationsByScopeKey :many
SELECT * FROM quota_reservations
WHERE scope_key = $1
ORDER BY attempt_id ASC;
