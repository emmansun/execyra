-- name: GetDatabaseClock :one
SELECT clock_timestamp()::timestamptz AS now;
