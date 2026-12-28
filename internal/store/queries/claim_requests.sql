-- name: InsertClaimRequest :exec
INSERT INTO claim_requests (
    daemon_id, request_id, request_hash, incarnation_id,
    task_id, attempt_id, fencing_epoch
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7
);

-- name: GetClaimRequest :one
SELECT * FROM claim_requests
WHERE daemon_id = $1 AND request_id = $2;

-- name: ListClaimRequestsByAttemptID :many
SELECT * FROM claim_requests
WHERE attempt_id = $1;
