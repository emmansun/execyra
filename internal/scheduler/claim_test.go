package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

const claimTestDaemonID = "daemon-1"

func schedulerTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newTestTokenManager(t *testing.T) *LeaseTokenManager {
	t.Helper()
	return testManager(t, map[int][]byte{1: []byte("0123456789abcdef0123456789abcdef")}, 1)
}

func insertClaimTask(t *testing.T, ctx context.Context, db *pg.DB, provider string) uuid.UUID {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO tasks (id, provider, repo_url, ref, instruction, instruction_sha256, status, next_run_at)
		VALUES ($1, $2, 'https://github.com/example/repo.git', 'main', 'test instruction', $3, 'queued', clock_timestamp() - interval '1 second')
	`, id, provider, []byte("ihash")); err != nil {
		t.Fatalf("insert queued task: %v", err)
	}
	return id
}

func registerClaimDaemon(t *testing.T, ctx context.Context, db *pg.DB, daemonID string, incarnation uuid.UUID) {
	t.Helper()
	svc := &DaemonService{DB: db.Pool}
	if _, err := svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:      daemonID,
		IncarnationID: incarnation,
		Version:       "1.0.0",
		Capabilities:  json.RawMessage(`{"providers":["codex"]}`),
	}); err != nil {
		t.Fatalf("register daemon %q: %v", daemonID, err)
	}
}

func newClaimService(db store.Beginner, tokens *LeaseTokenManager, ttl time.Duration) *ClaimService {
	return &ClaimService{DB: db, Tokens: tokens, LeaseTTL: ttl}
}

func baseClaimRequest(daemonID string, incarnation uuid.UUID, requestID string) ClaimRequest {
	return ClaimRequest{
		DaemonID:       daemonID,
		RequestID:      requestID,
		IncarnationID:  incarnation,
		Capabilities:   json.RawMessage(`{"b":2,"a":1}`),
		Version:        "1.0.0",
		Providers:      []string{"codex"},
		AvailableSlots: 2,
	}
}

func countRows(t *testing.T, ctx context.Context, db *pg.DB, table string) int {
	t.Helper()
	var n int
	if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func requireSchedulerError(t *testing.T, err error, status int, code string) *Error {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want %d %s", status, code)
	}
	domainErr, ok := AsError(err)
	if !ok {
		t.Fatalf("error = %v, want *Error with code %s", err, code)
	}
	if domainErr.HTTPStatus != status || domainErr.Code != code {
		t.Fatalf("error = %d %s (%s), want %d %s",
			domainErr.HTTPStatus, domainErr.Code, domainErr.Message, status, code)
	}
	return domainErr
}

func requireDetailString(t *testing.T, details map[string]any, key, want string) {
	t.Helper()
	if details == nil {
		t.Fatalf("details missing %s=%q", key, want)
	}
	got, ok := details[key].(string)
	if !ok || got != want {
		t.Fatalf("details[%q] = %v, want %q", key, details[key], want)
	}
}

func assertNoClaimTrace(t *testing.T, ctx context.Context, db *pg.DB) {
	t.Helper()
	for _, table := range []string{"attempts", "leases", "claim_requests", "quota_reservations", "events"} {
		if n := countRows(t, ctx, db, table); n != 0 {
			t.Fatalf("%s rows = %d, want 0 after failed/204 claim", table, n)
		}
	}
}

func TestClaimCreatesLeaseAndAuditEvent(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	tokens := newTestTokenManager(t)
	incarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
	taskID := insertClaimTask(t, ctx, db, "codex")
	seedClaimQuotas(t, ctx, db)

	svc := newClaimService(db.Pool, tokens, time.Minute)
	before := time.Now()
	outcome, err := svc.Claim(ctx, baseClaimRequest(claimTestDaemonID, incarnation, "req-1"))
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if outcome.Status != 200 || outcome.Lease == nil {
		t.Fatalf("outcome = %+v, want 200 with lease", outcome)
	}
	lease := outcome.Lease
	if lease.TaskID != taskID {
		t.Fatalf("lease.TaskID = %s, want %s", lease.TaskID, taskID)
	}
	if lease.AttemptID == uuid.Nil {
		t.Fatal("lease.AttemptID is nil")
	}
	if lease.Epoch != 1 {
		t.Fatalf("lease.Epoch = %d, want 1", lease.Epoch)
	}
	if lease.CancelRequested || lease.TaskStatus != task.StatusLeased {
		t.Fatalf("lease cancel/status = %v/%s, want false/leased", lease.CancelRequested, lease.TaskStatus)
	}
	if lease.AttemptNo != 1 || lease.Provider != "codex" ||
		lease.RepoURL != "https://github.com/example/repo.git" || lease.Ref != "main" ||
		!bytes.Equal(lease.InstructionSHA256, []byte("ihash")) {
		t.Fatalf("lease metadata = %+v", lease)
	}
	if !strings.HasPrefix(lease.Token, "k1.") {
		t.Fatalf("lease.Token = %q, want k1. prefix", lease.Token)
	}
	if !tokens.Verify(1, lease.Token, lease.TaskID, lease.AttemptID, claimTestDaemonID, lease.Epoch) {
		t.Fatal("issued lease token failed verification")
	}
	if !lease.ExpiresAt.After(before.Add(50*time.Second)) || lease.ExpiresAt.After(time.Now().Add(2*time.Minute)) {
		t.Fatalf("lease.ExpiresAt = %v, want about one minute from now", lease.ExpiresAt)
	}

	q := store.New(db.Pool)
	taskRow, err := q.GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("GetTaskByID: %v", err)
	}
	if taskRow.Status != string(task.StatusLeased) || taskRow.Version != 2 || taskRow.FencingEpoch != 1 {
		t.Fatalf("task = status %s version %d epoch %d, want leased/2/1",
			taskRow.Status, taskRow.Version, taskRow.FencingEpoch)
	}
	if !taskRow.CurrentAttemptID.Valid || taskRow.CurrentAttemptID.UUID != lease.AttemptID {
		t.Fatalf("task.current_attempt_id = %+v, want %s", taskRow.CurrentAttemptID, lease.AttemptID)
	}

	attemptRow, err := q.GetAttemptByID(ctx, lease.AttemptID)
	if err != nil {
		t.Fatalf("GetAttemptByID: %v", err)
	}
	if attemptRow.TaskID != taskID || attemptRow.AttemptNo != 1 || attemptRow.DaemonID != claimTestDaemonID ||
		attemptRow.IncarnationID != incarnation || attemptRow.Status != string(task.AttemptLeased) ||
		attemptRow.FenceEpoch != 1 || attemptRow.LeaseKeyVersion != 1 {
		t.Fatalf("attempt row = %+v", attemptRow)
	}
	if !bytes.Equal(attemptRow.LeaseTokenHash, LeaseTokenHash(lease.Token)) {
		t.Fatal("attempt.lease_token_hash does not match SHA-256(token)")
	}

	leaseRow, err := q.GetLeaseByAttemptID(ctx, lease.AttemptID)
	if err != nil {
		t.Fatalf("GetLeaseByAttemptID: %v", err)
	}
	if leaseRow.TaskID != taskID || leaseRow.OwnerDaemonID != claimTestDaemonID ||
		leaseRow.Epoch != 1 || leaseRow.KeyVersion != 1 {
		t.Fatalf("lease row = %+v", leaseRow)
	}
	if !bytes.Equal(leaseRow.TokenHash, LeaseTokenHash(lease.Token)) {
		t.Fatal("lease.token_hash does not match SHA-256(token)")
	}
	if !leaseRow.ExpiresAt.Valid || !leaseRow.ExpiresAt.Time.Equal(lease.ExpiresAt) {
		t.Fatalf("lease.expires_at = %v, want %v", leaseRow.ExpiresAt.Time, lease.ExpiresAt)
	}
	if !leaseRow.HeartbeatAt.Valid {
		t.Fatal("lease.heartbeat_at is NULL")
	}

	claimRow, err := q.GetClaimRequest(ctx, store.GetClaimRequestParams{
		DaemonID:  claimTestDaemonID,
		RequestID: "req-1",
	})
	if err != nil {
		t.Fatalf("GetClaimRequest: %v", err)
	}
	if claimRow.TaskID != taskID || claimRow.AttemptID != lease.AttemptID ||
		claimRow.IncarnationID != incarnation || claimRow.FencingEpoch != 1 || len(claimRow.RequestHash) != 32 {
		t.Fatalf("claim_requests row = %+v", claimRow)
	}

	daemonRow, err := q.GetDaemonByID(ctx, claimTestDaemonID)
	if err != nil {
		t.Fatalf("GetDaemonByID: %v", err)
	}
	if !daemonRow.LastSeenAt.Valid || daemonRow.LastSeenAt.Time.Before(leaseRow.HeartbeatAt.Time) {
		t.Fatalf("daemon.last_seen_at = %v, want >= %v", daemonRow.LastSeenAt.Time, leaseRow.HeartbeatAt.Time)
	}

	evs, err := q.ListEventsByTaskAfter(ctx, store.ListEventsByTaskAfterParams{
		TaskID:  taskID,
		TaskSeq: 0,
		Limit:   10,
	})
	if err != nil {
		t.Fatalf("ListEventsByTaskAfter: %v", err)
	}
	if len(evs) != 1 || evs[0].Kind != string(events.KindTaskLeased) {
		t.Fatalf("events = %+v, want one task.leased event", evs)
	}
	if bytes.Contains(evs[0].Payload, []byte(lease.Token)) {
		t.Fatal("task.leased event payload leaked the lease token")
	}

	// The successful claim reserves both managed quota scopes and records a
	// quota_reservations snapshot for the attempt.
	assertQuotaInUse(t, ctx, db, map[string]int32{"global": 1, "provider:codex": 1})
	reservations, err := q.ListQuotaReservationsByAttemptID(ctx, lease.AttemptID)
	if err != nil {
		t.Fatalf("ListQuotaReservationsByAttemptID: %v", err)
	}
	if len(reservations) != 2 ||
		reservations[0].ScopeKey != "global" || reservations[1].ScopeKey != "provider:codex" {
		t.Fatalf("quota_reservations = %+v, want global and provider:codex", reservations)
	}
	if err := store.VerifyQuotaInvariants(ctx, db.Pool); err != nil {
		t.Fatalf("VerifyQuotaInvariants: %v", err)
	}
}

func TestClaimFingerprintCanonicalizationAndConflict(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	tokens := newTestTokenManager(t)
	incarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
	insertClaimTask(t, ctx, db, "codex")

	svc := newClaimService(db.Pool, tokens, time.Minute)
	req := baseClaimRequest(claimTestDaemonID, incarnation, "req-fp")
	first, err := svc.Claim(ctx, req)
	if err != nil || first.Status != 200 {
		t.Fatalf("initial Claim = %+v, %v", first, err)
	}

	// Same semantic request with reordered capabilities, duplicate/reordered
	// providers must hash identically and replay the same lease.
	canonical := req
	canonical.Capabilities = json.RawMessage(`{ "a" : 1 , "b" : 2 }`)
	canonical.Providers = []string{" codex ", "codex"}
	replay, err := svc.Claim(ctx, canonical)
	if err != nil {
		t.Fatalf("canonical replay Claim: %v", err)
	}
	if replay.Status != 200 || replay.Lease == nil {
		t.Fatalf("canonical replay outcome = %+v", replay)
	}
	if replay.Lease.AttemptID != first.Lease.AttemptID || replay.Lease.Token != first.Lease.Token {
		t.Fatal("canonical replay returned a different lease")
	}

	conflicts := []struct {
		name   string
		mutate func(*ClaimRequest)
	}{
		{"available_slots", func(r *ClaimRequest) { r.AvailableSlots = 3 }},
		{"version", func(r *ClaimRequest) { r.Version = "2.0.0" }},
		{"capabilities", func(r *ClaimRequest) { r.Capabilities = json.RawMessage(`{"a":1,"b":3}`) }},
		{"providers", func(r *ClaimRequest) { r.Providers = []string{"codex", "claude"} }},
	}
	for _, tc := range conflicts {
		changed := req
		tc.mutate(&changed)
		outcome, err := svc.Claim(ctx, changed)
		if outcome != nil {
			t.Fatalf("%s conflict returned outcome %+v, want nil", tc.name, outcome)
		}
		requireSchedulerError(t, err, 409, CodeClaimRequestConflict)
	}
	if n := countRows(t, ctx, db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1 after conflicts", n)
	}

	// An incarnation_id that is not the daemon's current registration is an
	// identity error, not a fingerprint conflict.
	stale := req
	stale.IncarnationID = uuid.New()
	_, err = svc.Claim(ctx, stale)
	requireSchedulerError(t, err, 409, CodeStaleIncarnation)

	// After the daemon registers a new incarnation, that new incarnation
	// replaying the old request_id hits the fingerprint conflict because the
	// recorded hash contains the old incarnation_id.
	newIncarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, newIncarnation)
	reused := req
	reused.IncarnationID = newIncarnation
	_, err = svc.Claim(ctx, reused)
	requireSchedulerError(t, err, 409, CodeClaimRequestConflict)
	// The superseded incarnation gets STALE_INCARNATION, never a lease.
	_, err = svc.Claim(ctx, req)
	requireSchedulerError(t, err, 409, CodeStaleIncarnation)
	if n := countRows(t, ctx, db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1 after incarnation checks", n)
	}
}

func TestClaimReplayActiveLeaseReturnsSameLease(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)

	replay, err := f.service.Claim(f.ctx, f.request)
	if err != nil {
		t.Fatalf("replay Claim: %v", err)
	}
	if replay.Status != 200 || replay.Lease == nil {
		t.Fatalf("replay outcome = %+v, want 200 with lease", replay)
	}
	got := replay.Lease
	if got.TaskID != f.lease.TaskID || got.AttemptID != f.lease.AttemptID ||
		got.Epoch != f.lease.Epoch || got.Token != f.lease.Token {
		t.Fatalf("replayed lease = %+v, want identical identity/token", got)
	}
	if !got.ExpiresAt.Equal(f.lease.ExpiresAt) {
		t.Fatalf("replayed expires_at = %v, want %v (TTL must not be extended)", got.ExpiresAt, f.lease.ExpiresAt)
	}
	if got.CancelRequested || got.TaskStatus != task.StatusLeased {
		t.Fatalf("replayed cancel/status = %v/%s, want false/leased", got.CancelRequested, got.TaskStatus)
	}
	if got.AttemptNo != 1 || got.Provider != "codex" ||
		got.RepoURL != "https://github.com/example/repo.git" || got.Ref != "main" ||
		!bytes.Equal(got.InstructionSHA256, []byte("ihash")) {
		t.Fatalf("replayed lease metadata = %+v", got)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 1, "provider:codex": 1})
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 2 {
		t.Fatalf("quota_reservations = %d, want 2 after replay", n)
	}
	if n := countRows(t, f.ctx, f.db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1 after replay", n)
	}
	if n := countRows(t, f.ctx, f.db, "claim_requests"); n != 1 {
		t.Fatalf("claim_requests = %d, want 1 after replay", n)
	}
	if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1 after replay", n)
	}
	taskRow, err := store.New(f.db.Pool).GetTaskByID(f.ctx, f.taskID)
	if err != nil {
		t.Fatalf("GetTaskByID: %v", err)
	}
	if taskRow.Version != 2 || taskRow.FencingEpoch != 1 {
		t.Fatalf("task version/epoch = %d/%d, want 2/1 after replay", taskRow.Version, taskRow.FencingEpoch)
	}

	// Replay is read-only and must not wait on Task row locks: hold the Task
	// row FOR UPDATE on an independent connection while replaying.
	conn := f.db.Conn(t)
	tx, err := conn.Begin(f.ctx)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	defer func() { _ = tx.Rollback(f.ctx) }()
	var lockedID uuid.UUID
	if err := tx.QueryRow(f.ctx, `SELECT id FROM tasks WHERE id = $1 FOR UPDATE`, f.taskID).Scan(&lockedID); err != nil {
		t.Fatalf("lock task row: %v", err)
	}

	replayCtx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	type result struct {
		outcome *ClaimOutcome
		err     error
	}
	done := make(chan result, 1)
	go func() {
		outcome, err := f.service.Claim(replayCtx, f.request)
		done <- result{outcome: outcome, err: err}
	}()
	select {
	case res := <-done:
		if res.err != nil || res.outcome.Status != 200 {
			t.Fatalf("replay under task row lock = %+v, %v", res.outcome, res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("replay blocked on the Task row lock; replay must be read-only")
	}
}

func TestClaimReplayRunningAttemptReturnsSameLease(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)

	if _, err := f.db.Pool.Exec(f.ctx, `
		UPDATE attempts
		SET status = 'running', started_at = clock_timestamp()
		WHERE id = $1
	`, f.lease.AttemptID); err != nil {
		t.Fatalf("mark attempt running: %v", err)
	}
	if _, err := f.db.Pool.Exec(f.ctx, `
		UPDATE tasks
		SET status = 'running', version = version + 1
		WHERE id = $1
	`, f.taskID); err != nil {
		t.Fatalf("mark task running: %v", err)
	}

	replay, err := f.service.Claim(f.ctx, f.request)
	if err != nil {
		t.Fatalf("replay Claim for running attempt: %v", err)
	}
	if replay.Status != 200 || replay.Lease == nil {
		t.Fatalf("running replay outcome = %+v, want 200 with lease", replay)
	}
	got := replay.Lease
	if got.TaskID != f.lease.TaskID || got.AttemptID != f.lease.AttemptID ||
		got.AttemptNo != f.lease.AttemptNo || got.Epoch != f.lease.Epoch ||
		got.Token != f.lease.Token || !got.ExpiresAt.Equal(f.lease.ExpiresAt) {
		t.Fatalf("running replay lease = %+v, want identical identity/token/expiry", got)
	}
	if got.CancelRequested || got.TaskStatus != task.StatusRunning {
		t.Fatalf("running replay cancel/status = %v/%s, want false/running", got.CancelRequested, got.TaskStatus)
	}
	if got.Provider != "codex" || got.RepoURL != "https://github.com/example/repo.git" ||
		got.Ref != "main" || !bytes.Equal(got.InstructionSHA256, []byte("ihash")) {
		t.Fatalf("running replay lease metadata = %+v", got)
	}
	if n := countRows(t, f.ctx, f.db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1 after running replay", n)
	}
	if n := countRows(t, f.ctx, f.db, "claim_requests"); n != 1 {
		t.Fatalf("claim_requests = %d, want 1 after running replay", n)
	}
	if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1 after running replay (replay must not append events)", n)
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 2 {
		t.Fatalf("quota_reservations = %d, want 2 after running replay", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 1, "provider:codex": 1})

	attemptRow, err := store.New(f.db.Pool).GetAttemptByID(f.ctx, f.lease.AttemptID)
	if err != nil {
		t.Fatalf("GetAttemptByID: %v", err)
	}
	if attemptRow.Status != string(task.AttemptRunning) {
		t.Fatalf("attempt status = %s, want running (replay must not change it)", attemptRow.Status)
	}
	taskRow, err := store.New(f.db.Pool).GetTaskByID(f.ctx, f.taskID)
	if err != nil {
		t.Fatalf("GetTaskByID: %v", err)
	}
	if taskRow.Status != string(task.StatusRunning) || taskRow.Version != 3 || taskRow.FencingEpoch != 1 {
		t.Fatalf("task = status %s version %d epoch %d, want running/3/1 after replay",
			taskRow.Status, taskRow.Version, taskRow.FencingEpoch)
	}
}

func TestClaimReplayCancellingTask(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)

	if _, err := f.db.Pool.Exec(f.ctx, `UPDATE tasks SET cancel_requested_at = clock_timestamp() WHERE id = $1`, f.taskID); err != nil {
		t.Fatalf("set cancel_requested_at: %v", err)
	}
	replay, err := f.service.Claim(f.ctx, f.request)
	if err != nil {
		t.Fatalf("replay with cancel_requested_at: %v", err)
	}
	if replay.Status != 200 || replay.Lease == nil {
		t.Fatalf("replay outcome = %+v, want 200", replay)
	}
	if !replay.Lease.CancelRequested || replay.Lease.TaskStatus != task.StatusCancelling {
		t.Fatalf("replay cancel/status = %v/%s, want true/cancelling", replay.Lease.CancelRequested, replay.Lease.TaskStatus)
	}
	if replay.Lease.Token != f.lease.Token || replay.Lease.AttemptID != f.lease.AttemptID || replay.Lease.Epoch != f.lease.Epoch {
		t.Fatal("cancelling replay changed lease identity or token")
	}

	if _, err := f.db.Pool.Exec(f.ctx, `UPDATE tasks SET status = 'cancelling', version = version + 1 WHERE id = $1`, f.taskID); err != nil {
		t.Fatalf("mark task cancelling: %v", err)
	}
	replay, err = f.service.Claim(f.ctx, f.request)
	if err != nil {
		t.Fatalf("replay on cancelling task: %v", err)
	}
	if replay.Status != 200 || replay.Lease == nil ||
		!replay.Lease.CancelRequested || replay.Lease.TaskStatus != task.StatusCancelling {
		t.Fatalf("cancelling replay outcome = %+v", replay)
	}
	if replay.Lease.Token != f.lease.Token || !replay.Lease.ExpiresAt.Equal(f.lease.ExpiresAt) {
		t.Fatal("cancelling replay changed token or expires_at")
	}
	if n := countRows(t, f.ctx, f.db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1", n)
	}
	if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1 (replay must not append events)", n)
	}
}

func TestClaimReplaySettled(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)

	if _, err := f.db.Pool.Exec(f.ctx, `
		UPDATE attempts
		SET status = 'succeeded', finished_at = clock_timestamp(), error_code = 'runner_error'
		WHERE id = $1
	`, f.lease.AttemptID); err != nil {
		t.Fatalf("settle attempt: %v", err)
	}
	if _, err := f.db.Pool.Exec(f.ctx, `
		UPDATE tasks
		SET status = 'succeeded', current_attempt_id = NULL, version = version + 1
		WHERE id = $1
	`, f.taskID); err != nil {
		t.Fatalf("settle task: %v", err)
	}
	if _, err := f.db.Pool.Exec(f.ctx, `DELETE FROM leases WHERE attempt_id = $1`, f.lease.AttemptID); err != nil {
		t.Fatalf("delete lease: %v", err)
	}

	outcome, err := f.service.Claim(f.ctx, f.request)
	if outcome != nil {
		t.Fatalf("settled replay outcome = %+v, want nil", outcome)
	}
	domainErr := requireSchedulerError(t, err, 409, CodeClaimSettled)
	requireDetailString(t, domainErr.Details, "task_id", f.taskID.String())
	requireDetailString(t, domainErr.Details, "attempt_id", f.lease.AttemptID.String())
	requireDetailString(t, domainErr.Details, "attempt_status", "succeeded")
	requireDetailString(t, domainErr.Details, "task_status", "succeeded")
	requireDetailString(t, domainErr.Details, "error_code", "runner_error")

	// Task error_code is preferred over attempt error_code when present.
	if _, err := f.db.Pool.Exec(f.ctx, `UPDATE tasks SET error_code = 'task_error' WHERE id = $1`, f.taskID); err != nil {
		t.Fatalf("set task error_code: %v", err)
	}
	_, err = f.service.Claim(f.ctx, f.request)
	domainErr = requireSchedulerError(t, err, 409, CodeClaimSettled)
	requireDetailString(t, domainErr.Details, "error_code", "task_error")

	// Historical settled replay must not require the old key version.
	storeOnlyNewKey := newClaimService(f.db.Pool,
		testManager(t, map[int][]byte{2: []byte("22222222222222222222222222222222")}, 2), time.Minute)
	_, err = storeOnlyNewKey.Claim(f.ctx, f.request)
	requireSchedulerError(t, err, 409, CodeClaimSettled)
	if n := countRows(t, f.ctx, f.db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1 after settled replay", n)
	}
	if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
		t.Fatalf("leases = %d, want 0 after settled replay", n)
	}
}

func TestClaimReplayExpiredMatrix(t *testing.T) {
	t.Run("lease expired", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		if _, err := f.db.Pool.Exec(f.ctx,
			`UPDATE leases SET expires_at = clock_timestamp() - interval '1 second' WHERE attempt_id = $1`,
			f.lease.AttemptID); err != nil {
			t.Fatalf("expire lease: %v", err)
		}
		outcome, err := f.service.Claim(f.ctx, f.request)
		if outcome != nil {
			t.Fatalf("outcome = %+v, want nil", outcome)
		}
		domainErr := requireSchedulerError(t, err, 409, CodeClaimExpired)
		requireDetailString(t, domainErr.Details, "task_id", f.taskID.String())
		requireDetailString(t, domainErr.Details, "attempt_id", f.lease.AttemptID.String())
		requireDetailString(t, domainErr.Details, "attempt_status", "leased")
		requireDetailString(t, domainErr.Details, "task_status", "leased")

		// Historical expired replay works without the old key version.
		newKeyOnly := newClaimService(f.db.Pool,
			testManager(t, map[int][]byte{2: []byte("22222222222222222222222222222222")}, 2), time.Minute)
		_, err = newKeyOnly.Claim(f.ctx, f.request)
		requireSchedulerError(t, err, 409, CodeClaimExpired)
		if n := countRows(t, f.ctx, f.db, "attempts"); n != 1 {
			t.Fatalf("attempts = %d, want 1", n)
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
			t.Fatalf("events = %d, want 1", n)
		}
	})

	t.Run("lease row reclaimed", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		if _, err := f.db.Pool.Exec(f.ctx, `DELETE FROM leases WHERE attempt_id = $1`, f.lease.AttemptID); err != nil {
			t.Fatalf("delete lease: %v", err)
		}
		outcome, err := f.service.Claim(f.ctx, f.request)
		if outcome != nil {
			t.Fatalf("outcome = %+v, want nil", outcome)
		}
		requireSchedulerError(t, err, 409, CodeClaimExpired)
	})

	t.Run("fencing epoch changed", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		if _, err := f.db.Pool.Exec(f.ctx,
			`UPDATE tasks SET fencing_epoch = fencing_epoch + 1 WHERE id = $1`, f.taskID); err != nil {
			t.Fatalf("bump epoch: %v", err)
		}
		outcome, err := f.service.Claim(f.ctx, f.request)
		if outcome != nil {
			t.Fatalf("outcome = %+v, want nil", outcome)
		}
		requireSchedulerError(t, err, 409, CodeClaimExpired)
	})

	t.Run("incarnation takeover", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		newIncarnation := uuid.New()
		registerClaimDaemon(t, f.ctx, f.db, claimTestDaemonID, newIncarnation)
		outcome, err := f.service.Claim(f.ctx, f.request)
		if outcome != nil {
			t.Fatalf("outcome = %+v, want nil", outcome)
		}
		// The old incarnation is no longer current: identity error, not
		// CLAIM_EXPIRED, and never a reissued lease.
		requireSchedulerError(t, err, 409, CodeStaleIncarnation)
		if n := countRows(t, f.ctx, f.db, "attempts"); n != 1 {
			t.Fatalf("attempts = %d, want 1 (stale replay must not create attempts)", n)
		}
	})

	t.Run("reassigned to another attempt", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		otherAttempt := uuid.New()
		if _, err := f.db.Pool.Exec(f.ctx, `
			INSERT INTO attempts (id, task_id, attempt_no, daemon_id, incarnation_id,
				lease_token_hash, lease_key_version, fence_epoch, status)
			VALUES ($1, $2, 2, 'daemon-2', $3, $4, 1, 2, 'leased')
		`, otherAttempt, f.taskID, uuid.New(), []byte("otherhash")); err != nil {
			t.Fatalf("insert other attempt: %v", err)
		}
		if _, err := f.db.Pool.Exec(f.ctx, `
			UPDATE leases
			SET attempt_id = $1, owner_daemon_id = 'daemon-2', epoch = 2
			WHERE task_id = $2
		`, otherAttempt, f.taskID); err != nil {
			t.Fatalf("reassign lease: %v", err)
		}
		outcome, err := f.service.Claim(f.ctx, f.request)
		if outcome != nil {
			t.Fatalf("outcome = %+v, want nil", outcome)
		}
		requireSchedulerError(t, err, 409, CodeClaimExpired)
	})
}

func TestClaimReplayRequiresConfiguredKeyVersion(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)

	secretV1 := []byte("0123456789abcdef0123456789abcdef")
	secretV2 := []byte("22222222222222222222222222222222")

	// Rotation window: previous key 1 retained while current is 2.
	rotated := newClaimService(f.db.Pool,
		testManager(t, map[int][]byte{1: secretV1, 2: secretV2}, 2), time.Minute)
	replay, err := rotated.Claim(f.ctx, f.request)
	if err != nil {
		t.Fatalf("replay under rotation window: %v", err)
	}
	if replay.Status != 200 || replay.Lease == nil || replay.Lease.Token != f.lease.Token {
		t.Fatalf("replay under rotation = %+v, want original k1 token", replay)
	}

	// Previous key removed while lease is still active: replay cannot rederive.
	onlyV2 := newClaimService(f.db.Pool, testManager(t, map[int][]byte{2: secretV2}, 2), time.Minute)
	outcome, err := onlyV2.Claim(f.ctx, f.request)
	if outcome != nil {
		t.Fatalf("outcome = %+v, want nil", outcome)
	}
	requireSchedulerError(t, err, 409, CodeClaimReplayUnavailable)
}

func TestClaimReplayConcurrentSameRequest(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	tokens := newTestTokenManager(t)
	incarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
	taskID := insertClaimTask(t, ctx, db, "codex")
	seedClaimQuotas(t, ctx, db)

	const concurrency = 20
	services := make([]*ClaimService, 0, 5)
	for i := 0; i < 5; i++ {
		services = append(services, newClaimService(db.NewPool(t), tokens, time.Minute))
	}

	req := baseClaimRequest(claimTestDaemonID, incarnation, "req-concurrent")
	type result struct {
		outcome *ClaimOutcome
		err     error
	}
	results := make([]result, concurrency)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int, s *ClaimService) {
			defer wg.Done()
			<-start
			outcome, err := s.Claim(ctx, req)
			results[idx] = result{outcome: outcome, err: err}
		}(i, services[i%len(services)])
	}
	close(start)
	wg.Wait()

	var first *ClaimedLease
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("concurrent Claim %d error = %v", i, res.err)
		}
		if res.outcome.Status != 200 || res.outcome.Lease == nil {
			t.Fatalf("concurrent Claim %d outcome = %+v, want 200", i, res.outcome)
		}
		lease := res.outcome.Lease
		if first == nil {
			first = lease
			continue
		}
		if lease.TaskID != first.TaskID || lease.AttemptID != first.AttemptID ||
			lease.AttemptNo != first.AttemptNo || lease.Epoch != first.Epoch ||
			lease.Token != first.Token || !lease.ExpiresAt.Equal(first.ExpiresAt) {
			t.Fatalf("concurrent same-request leases differ: %+v vs %+v", lease, first)
		}
	}
	if first == nil || first.TaskID != taskID {
		t.Fatalf("first lease = %+v, want task %s", first, taskID)
	}
	if n := countRows(t, ctx, db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1", n)
	}
	if n := countRows(t, ctx, db, "leases"); n != 1 {
		t.Fatalf("leases = %d, want 1", n)
	}
	if n := countRows(t, ctx, db, "claim_requests"); n != 1 {
		t.Fatalf("claim_requests = %d, want 1", n)
	}
	if n := countRows(t, ctx, db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
	if n := countRows(t, ctx, db, "quota_reservations"); n != 2 {
		t.Fatalf("quota_reservations = %d, want 2", n)
	}
	assertQuotaInUse(t, ctx, db, map[string]int32{"global": 1, "provider:codex": 1})
	taskRow, err := store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("GetTaskByID: %v", err)
	}
	if taskRow.Version != 2 || taskRow.FencingEpoch != 1 {
		t.Fatalf("task version/epoch = %d/%d, want 2/1", taskRow.Version, taskRow.FencingEpoch)
	}

	// Replays are read-only: hold the Task row FOR UPDATE on an independent
	// connection and verify 20 concurrent replays complete without waiting on
	// it and without any further writes (no extra Task locks or quota writes).
	conn := db.Conn(t)
	lockTx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	defer func() { _ = lockTx.Rollback(ctx) }()
	var lockedID uuid.UUID
	if err := lockTx.QueryRow(ctx, `SELECT id FROM tasks WHERE id = $1 FOR UPDATE`, taskID).Scan(&lockedID); err != nil {
		t.Fatalf("lock task row: %v", err)
	}

	replayCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	replayResults := make([]result, concurrency)
	startReplay := make(chan struct{})
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int, s *ClaimService) {
			defer wg.Done()
			<-startReplay
			outcome, err := s.Claim(replayCtx, req)
			replayResults[idx] = result{outcome: outcome, err: err}
		}(i, services[i%len(services)])
	}
	close(startReplay)
	wg.Wait()

	for i, res := range replayResults {
		if res.err != nil {
			t.Fatalf("concurrent replay %d error = %v", i, res.err)
		}
		if res.outcome.Status != 200 || res.outcome.Lease == nil {
			t.Fatalf("concurrent replay %d outcome = %+v, want 200", i, res.outcome)
		}
		lease := res.outcome.Lease
		if lease.TaskID != first.TaskID || lease.AttemptID != first.AttemptID ||
			lease.Token != first.Token || !lease.ExpiresAt.Equal(first.ExpiresAt) {
			t.Fatalf("concurrent replay %d lease = %+v, want original %+v", i, lease, first)
		}
	}
	if n := countRows(t, ctx, db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1 after replays", n)
	}
	if n := countRows(t, ctx, db, "claim_requests"); n != 1 {
		t.Fatalf("claim_requests = %d, want 1 after replays", n)
	}
	if n := countRows(t, ctx, db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1 after replays", n)
	}
	if n := countRows(t, ctx, db, "quota_reservations"); n != 2 {
		t.Fatalf("quota_reservations = %d, want 2 after replays", n)
	}
	assertQuotaInUse(t, ctx, db, map[string]int32{"global": 1, "provider:codex": 1})
}

func TestClaim204BranchesLeaveNoTrace(t *testing.T) {
	t.Run("no queued task", func(t *testing.T) {
		db := pg.NewMigrated(t)
		ctx := schedulerTestContext(t)
		tokens := newTestTokenManager(t)
		incarnation := uuid.New()
		registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
		q := store.New(db.Pool)
		before, err := q.GetDaemonByID(ctx, claimTestDaemonID)
		if err != nil {
			t.Fatalf("GetDaemonByID: %v", err)
		}
		svc := newClaimService(db.Pool, tokens, time.Minute)
		outcome, err := svc.Claim(ctx, baseClaimRequest(claimTestDaemonID, incarnation, "req-none"))
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if outcome.Status != 204 || outcome.Lease != nil {
			t.Fatalf("outcome = %+v, want 204 with nil lease", outcome)
		}
		assertNoClaimTrace(t, ctx, db)
		if n := countRows(t, ctx, db, "tasks"); n != 0 {
			t.Fatalf("tasks = %d, want 0", n)
		}
		after, err := q.GetDaemonByID(ctx, claimTestDaemonID)
		if err != nil {
			t.Fatalf("GetDaemonByID after: %v", err)
		}
		if !after.LastSeenAt.Time.Equal(before.LastSeenAt.Time) {
			t.Fatalf("204 changed daemon.last_seen_at from %v to %v", before.LastSeenAt.Time, after.LastSeenAt.Time)
		}
	})

	t.Run("available_slots=0", func(t *testing.T) {
		db := pg.NewMigrated(t)
		ctx := schedulerTestContext(t)
		tokens := newTestTokenManager(t)
		incarnation := uuid.New()
		registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
		taskID := insertClaimTask(t, ctx, db, "codex")
		if _, err := db.Pool.Exec(ctx, `INSERT INTO quotas (scope_key, "limit", in_use) VALUES ('global', 5, 0), ('provider:codex', 5, 0)`); err != nil {
			t.Fatalf("seed quotas: %v", err)
		}

		svc := newClaimService(db.Pool, tokens, time.Minute)
		req := baseClaimRequest(claimTestDaemonID, incarnation, "req-slots")
		req.AvailableSlots = 0
		outcome, err := svc.Claim(ctx, req)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if outcome.Status != 204 || outcome.Lease != nil {
			t.Fatalf("outcome = %+v, want 204", outcome)
		}
		assertNoClaimTrace(t, ctx, db)
		assertTaskUntouched(t, ctx, db, taskID)
		assertQuotaInUse(t, ctx, db, map[string]int32{"global": 0, "provider:codex": 0})
	})

	t.Run("no matching provider", func(t *testing.T) {
		db := pg.NewMigrated(t)
		ctx := schedulerTestContext(t)
		tokens := newTestTokenManager(t)
		incarnation := uuid.New()
		registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
		taskID := insertClaimTask(t, ctx, db, "codex")

		svc := newClaimService(db.Pool, tokens, time.Minute)
		req := baseClaimRequest(claimTestDaemonID, incarnation, "req-provider")
		req.Providers = []string{"claude"}
		outcome, err := svc.Claim(ctx, req)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if outcome.Status != 204 || outcome.Lease != nil {
			t.Fatalf("outcome = %+v, want 204", outcome)
		}
		assertNoClaimTrace(t, ctx, db)
		assertTaskUntouched(t, ctx, db, taskID)
	})

	quotaCases := []struct {
		name   string
		global [2]int32 // limit, in_use
		codex  [2]int32
	}{
		{"provider limit 0 in_use 0", [2]int32{5, 0}, [2]int32{0, 0}},
		{"provider at limit", [2]int32{5, 0}, [2]int32{2, 2}},
		{"global over limit", [2]int32{1, 3}, [2]int32{5, 0}},
	}
	for _, tc := range quotaCases {
		t.Run("quota exceeded "+tc.name, func(t *testing.T) {
			db := pg.NewMigrated(t)
			ctx := schedulerTestContext(t)
			tokens := newTestTokenManager(t)
			incarnation := uuid.New()
			registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
			taskID := insertClaimTask(t, ctx, db, "codex")
			if _, err := db.Pool.Exec(ctx, `
				INSERT INTO quotas (scope_key, "limit", in_use)
				VALUES ('global', $1, $2), ('provider:codex', $3, $4)
			`, tc.global[0], tc.global[1], tc.codex[0], tc.codex[1]); err != nil {
				t.Fatalf("seed quotas: %v", err)
			}

			svc := newClaimService(db.Pool, tokens, time.Minute)
			outcome, err := svc.Claim(ctx, baseClaimRequest(claimTestDaemonID, incarnation, "req-quota"))
			if err != nil {
				t.Fatalf("Claim: %v", err)
			}
			if outcome.Status != 204 || outcome.Lease != nil {
				t.Fatalf("outcome = %+v, want 204", outcome)
			}
			assertNoClaimTrace(t, ctx, db)
			assertTaskUntouched(t, ctx, db, taskID)
			assertQuotaInUse(t, ctx, db, map[string]int32{
				"global":         tc.global[1],
				"provider:codex": tc.codex[1],
			})
		})
	}
}

func TestClaim204ShortCircuitsStillValidateDaemon(t *testing.T) {
	cases := []struct {
		name     string
		register bool
		status   string
		stale    bool
		wantCode string
	}{
		{"unregistered daemon", false, "", false, CodeDaemonNotRegistered},
		{"stale incarnation", true, "", true, CodeStaleIncarnation},
		{"draining daemon", true, "draining", false, CodeDaemonDraining},
		{"quarantined daemon", true, "quarantined", false, CodeDaemonQuarantined},
	}
	for _, tc := range cases {
		t.Run("zero slots "+tc.name, func(t *testing.T) {
			db := pg.NewMigrated(t)
			ctx := schedulerTestContext(t)
			tokens := newTestTokenManager(t)
			registered := uuid.New()
			if tc.register {
				registerClaimDaemon(t, ctx, db, claimTestDaemonID, registered)
				if tc.status != "" {
					if _, err := db.Pool.Exec(ctx, `UPDATE daemons SET status = $1 WHERE id = $2`, tc.status, claimTestDaemonID); err != nil {
						t.Fatalf("update daemon status: %v", err)
					}
				}
			}
			taskID := insertClaimTask(t, ctx, db, "codex")
			seedClaimQuotas(t, ctx, db)

			claimInc := registered
			if !tc.register || tc.stale {
				claimInc = uuid.New()
			}
			req := baseClaimRequest(claimTestDaemonID, claimInc, "req-zero-slot")
			req.AvailableSlots = 0
			svc := newClaimService(db.Pool, tokens, time.Minute)
			outcome, err := svc.Claim(ctx, req)
			if outcome != nil {
				t.Fatalf("outcome = %+v, want nil", outcome)
			}
			requireSchedulerError(t, err, 409, tc.wantCode)
			assertFailedClaimRolledBack(t, ctx, db, taskID)
		})
	}

	t.Run("draining daemon with no queued task", func(t *testing.T) {
		db := pg.NewMigrated(t)
		ctx := schedulerTestContext(t)
		tokens := newTestTokenManager(t)
		incarnation := uuid.New()
		registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
		if _, err := db.Pool.Exec(ctx, `UPDATE daemons SET status = 'draining' WHERE id = $1`, claimTestDaemonID); err != nil {
			t.Fatalf("update daemon status: %v", err)
		}
		svc := newClaimService(db.Pool, tokens, time.Minute)
		outcome, err := svc.Claim(ctx, baseClaimRequest(claimTestDaemonID, incarnation, "req-no-task"))
		if outcome != nil {
			t.Fatalf("outcome = %+v, want nil", outcome)
		}
		requireSchedulerError(t, err, 409, CodeDaemonDraining)
		assertNoClaimTrace(t, ctx, db)
	})
}

func TestClaimReplayRejectsUnavailableDaemon(t *testing.T) {
	cases := []struct {
		name     string
		mutate   string
		wantCode string
	}{
		{"draining", `UPDATE daemons SET status = 'draining' WHERE id = $1`, CodeDaemonDraining},
		{"quarantined", `UPDATE daemons SET status = 'quarantined' WHERE id = $1`, CodeDaemonQuarantined},
		{"no current incarnation", `UPDATE daemons SET current_incarnation_id = NULL WHERE id = $1`, CodeDaemonNotRegistered},
		{"missing daemon row", `DELETE FROM daemons WHERE id = $1`, CodeDaemonNotRegistered},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			if _, err := f.db.Pool.Exec(f.ctx, tc.mutate, claimTestDaemonID); err != nil {
				t.Fatalf("mutate daemon: %v", err)
			}
			outcome, err := f.service.Claim(f.ctx, f.request)
			if outcome != nil {
				t.Fatalf("replay outcome = %+v, want nil (no token may be issued)", outcome)
			}
			requireSchedulerError(t, err, 409, tc.wantCode)
			if n := countRows(t, f.ctx, f.db, "attempts"); n != 1 {
				t.Fatalf("attempts = %d, want 1", n)
			}
			if n := countRows(t, f.ctx, f.db, "leases"); n != 1 {
				t.Fatalf("leases = %d, want 1", n)
			}
			if n := countRows(t, f.ctx, f.db, "claim_requests"); n != 1 {
				t.Fatalf("claim_requests = %d, want 1", n)
			}
			if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
				t.Fatalf("events = %d, want 1", n)
			}
			if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 2 {
				t.Fatalf("quota_reservations = %d, want 2", n)
			}
			assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 1, "provider:codex": 1})
		})
	}
}

func waitForBlockedLock(t *testing.T, ctx context.Context, db *pg.DB, table string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		// A blocked FOR UPDATE row lock waits on the holder's transaction id
		// (locktype='transactionid'), so detect the waiter via pg_stat_activity
		// on its current daemon-lock query instead of a relation filter.
		if err := db.Pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE $1`,
			"%FROM "+table+"%",
		).Scan(&waiting); err != nil {
			t.Fatalf("poll pg_stat_activity for %s lock waiter: %v", table, err)
		}
		if waiting > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for a lock on %s", table)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestClaimDecisionTimeSampledAfterAllLockWaits(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	tokens := newTestTokenManager(t)
	incarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
	taskID := insertClaimTask(t, ctx, db, "codex")
	seedClaimQuotas(t, ctx, db)

	const ttl = 400 * time.Millisecond
	svc := newClaimService(db.Pool, tokens, ttl)

	// Hold the Daemon row lock on an independent connection beyond the TTL:
	// the Claim blocks after locking Task, Attempt and Quota rows but before
	// sampling decision_time.
	conn := db.Conn(t)
	lockTx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin daemon lock tx: %v", err)
	}
	defer func() { _ = lockTx.Rollback(ctx) }()
	var lockedDaemon string
	if err := lockTx.QueryRow(ctx, `SELECT id FROM daemons WHERE id = $1 FOR UPDATE`, claimTestDaemonID).Scan(&lockedDaemon); err != nil {
		t.Fatalf("lock daemon row: %v", err)
	}

	type result struct {
		outcome *ClaimOutcome
		err     error
	}
	done := make(chan result, 1)
	claimCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	go func() {
		outcome, err := svc.Claim(claimCtx, baseClaimRequest(claimTestDaemonID, incarnation, "req-lock-wait"))
		done <- result{outcome: outcome, err: err}
	}()

	waitForBlockedLock(t, ctx, db, "daemons")
	time.Sleep(ttl + 150*time.Millisecond)
	if err := lockTx.Rollback(ctx); err != nil {
		t.Fatalf("release daemon row lock: %v", err)
	}
	// Sample the release moment from the database clock so comparing it with
	// lease.heartbeat_at (also database clock_timestamp()) is not affected by
	// host/container clock skew.
	var releaseTime time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&releaseTime); err != nil {
		t.Fatalf("sample release clock_timestamp: %v", err)
	}
	const clockTolerance = 100 * time.Millisecond

	var res result
	select {
	case res = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Claim did not complete after releasing the daemon row lock")
	}
	if res.err != nil {
		t.Fatalf("Claim: %v", res.err)
	}
	if res.outcome.Status != 200 || res.outcome.Lease == nil {
		t.Fatalf("outcome = %+v, want 200 with lease", res.outcome)
	}
	lease := res.outcome.Lease
	if lease.TaskID != taskID {
		t.Fatalf("lease.TaskID = %s, want %s", lease.TaskID, taskID)
	}
	// decision_time was sampled after the lock wait completed, so the lease
	// still carries (close to) a full TTL at release time instead of already
	// being expired.
	if remaining := lease.ExpiresAt.Sub(releaseTime); remaining < ttl/2 {
		t.Fatalf("remaining TTL at release = %v, want at least %v (decision_time sampled before lock waits)", remaining, ttl/2)
	}
	leaseRow, err := store.New(db.Pool).GetLeaseByAttemptID(ctx, lease.AttemptID)
	if err != nil {
		t.Fatalf("GetLeaseByAttemptID: %v", err)
	}
	if !leaseRow.ExpiresAt.Valid || !leaseRow.ExpiresAt.Time.Equal(lease.ExpiresAt) {
		t.Fatalf("lease row expires_at = %v, want %v", leaseRow.ExpiresAt.Time, lease.ExpiresAt)
	}
	if !leaseRow.HeartbeatAt.Valid || leaseRow.ExpiresAt.Time.Sub(leaseRow.HeartbeatAt.Time) != ttl {
		t.Fatalf("heartbeat/expires = %v/%v, want exactly TTL %v apart", leaseRow.HeartbeatAt.Time, leaseRow.ExpiresAt.Time, ttl)
	}
	if leaseRow.HeartbeatAt.Time.Before(releaseTime.Add(-clockTolerance)) {
		t.Fatalf("lease heartbeat_at = %v, sampled before the lock wait completed (release %v)", leaseRow.HeartbeatAt.Time, releaseTime)
	}
	daemonRow, err := store.New(db.Pool).GetDaemonByID(ctx, claimTestDaemonID)
	if err != nil {
		t.Fatalf("GetDaemonByID: %v", err)
	}
	if !daemonRow.LastSeenAt.Valid || daemonRow.LastSeenAt.Time.Before(releaseTime.Add(-clockTolerance)) {
		t.Fatalf("daemon last_seen_at = %v, want sampled after release %v", daemonRow.LastSeenAt.Time, releaseTime)
	}
}

// hideFirstClaimLookupPool hides the first claim_requests pre-check in the
// Claim write transaction so the new-claim path proceeds and hits the
// claim_requests primary key (23505), exercising the residual-conflict replay
// fallback. The read-only replay snapshot transaction is not wrapped.
type hideFirstClaimLookupPool struct {
	inner store.Beginner
	once  sync.Once
}

func (p *hideFirstClaimLookupPool) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := p.inner.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &hideFirstClaimLookupTx{Tx: tx, once: &p.once}, nil
}

func (p *hideFirstClaimLookupPool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	return p.inner.BeginTx(ctx, opts)
}

type hideFirstClaimLookupTx struct {
	pgx.Tx
	once *sync.Once
}

func (t *hideFirstClaimLookupTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if strings.Contains(sql, "FROM claim_requests") {
		hide := false
		t.once.Do(func() { hide = true })
		if hide {
			return errNoRowsRow{}
		}
	}
	return t.Tx.QueryRow(ctx, sql, args...)
}

type errNoRowsRow struct{}

func (errNoRowsRow) Scan(dest ...any) error { return pgx.ErrNoRows }

func TestClaimResidualClaimRequestDuplicateReplays(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	tokens := newTestTokenManager(t)
	incarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
	seedClaimQuotas(t, ctx, db)
	firstTaskID := insertClaimTask(t, ctx, db, "codex")

	svc := newClaimService(db.Pool, tokens, time.Minute)
	req := baseClaimRequest(claimTestDaemonID, incarnation, "req-fallback")
	firstOutcome, err := svc.Claim(ctx, req)
	if err != nil || firstOutcome.Status != 200 || firstOutcome.Lease == nil {
		t.Fatalf("initial Claim = %+v, %v", firstOutcome, err)
	}
	firstLease := firstOutcome.Lease
	if firstLease.TaskID != firstTaskID {
		t.Fatalf("initial lease task = %s, want %s", firstLease.TaskID, firstTaskID)
	}
	otherTaskID := insertClaimTask(t, ctx, db, "codex")

	fallbackSvc := newClaimService(&hideFirstClaimLookupPool{inner: db.Pool}, tokens, time.Minute)
	outcome, err := fallbackSvc.Claim(ctx, req)
	if err != nil {
		t.Fatalf("fallback Claim: %v", err)
	}
	if outcome.Status != 200 || outcome.Lease == nil {
		t.Fatalf("fallback outcome = %+v, want 200", outcome)
	}
	got := outcome.Lease
	if got.TaskID != firstLease.TaskID || got.AttemptID != firstLease.AttemptID ||
		got.AttemptNo != firstLease.AttemptNo || got.Epoch != firstLease.Epoch ||
		got.Token != firstLease.Token || !got.ExpiresAt.Equal(firstLease.ExpiresAt) {
		t.Fatalf("fallback replay lease = %+v, want original %+v", got, firstLease)
	}

	assertTaskUntouched(t, ctx, db, otherTaskID)
	if n := countRows(t, ctx, db, "attempts"); n != 1 {
		t.Fatalf("attempts = %d, want 1", n)
	}
	if n := countRows(t, ctx, db, "leases"); n != 1 {
		t.Fatalf("leases = %d, want 1", n)
	}
	if n := countRows(t, ctx, db, "claim_requests"); n != 1 {
		t.Fatalf("claim_requests = %d, want 1", n)
	}
	if n := countRows(t, ctx, db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
	if n := countRows(t, ctx, db, "quota_reservations"); n != 2 {
		t.Fatalf("quota_reservations = %d, want 2", n)
	}
	assertQuotaInUse(t, ctx, db, map[string]int32{"global": 1, "provider:codex": 1})
	if err := store.VerifyQuotaInvariants(ctx, db.Pool); err != nil {
		t.Fatalf("VerifyQuotaInvariants: %v", err)
	}
}

func assertTaskUntouched(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID) {
	t.Helper()
	taskRow, err := store.New(db.Pool).GetTaskByID(ctx, taskID)
	if err != nil {
		t.Fatalf("GetTaskByID: %v", err)
	}
	if taskRow.Status != string(task.StatusQueued) || taskRow.Version != 1 ||
		taskRow.FencingEpoch != 0 || taskRow.CurrentAttemptID.Valid {
		t.Fatalf("task after 204 = status %s version %d epoch %d attempt %+v, want untouched queued task",
			taskRow.Status, taskRow.Version, taskRow.FencingEpoch, taskRow.CurrentAttemptID)
	}
}

func assertQuotaInUse(t *testing.T, ctx context.Context, db *pg.DB, want map[string]int32) {
	t.Helper()
	q := store.New(db.Pool)
	for scope, expected := range want {
		row, err := q.GetQuotaByScopeKey(ctx, scope)
		if err != nil {
			t.Fatalf("GetQuotaByScopeKey(%q): %v", scope, err)
		}
		if row.InUse != expected {
			t.Fatalf("quota %q in_use = %d, want %d", scope, row.InUse, expected)
		}
	}
}

type claimedFixture struct {
	db          *pg.DB
	ctx         context.Context
	tokens      *LeaseTokenManager
	service     *ClaimService
	incarnation uuid.UUID
	taskID      uuid.UUID
	lease       *ClaimedLease
	request     ClaimRequest
}

func setupClaimedFixture(t *testing.T, ttl time.Duration) *claimedFixture {
	t.Helper()
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	tokens := newTestTokenManager(t)
	incarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
	taskID := insertClaimTask(t, ctx, db, "codex")
	seedClaimQuotas(t, ctx, db)
	svc := newClaimService(db.Pool, tokens, ttl)
	req := baseClaimRequest(claimTestDaemonID, incarnation, "req-1")
	outcome, err := svc.Claim(ctx, req)
	if err != nil {
		t.Fatalf("setup Claim: %v", err)
	}
	if outcome.Status != 200 || outcome.Lease == nil {
		t.Fatalf("setup Claim outcome = %+v, want 200 with lease", outcome)
	}
	return &claimedFixture{
		db:          db,
		ctx:         ctx,
		tokens:      tokens,
		service:     svc,
		incarnation: incarnation,
		taskID:      taskID,
		lease:       outcome.Lease,
		request:     req,
	}
}
