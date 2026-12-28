package fakedaemon_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

func strPtr(s string) *string { return &s }
func int32Ptr(v int32) *int32 { return &v }

func createTask(t *testing.T, api *pgapi.API, instruction string) uuid.UUID {
	t.Helper()
	res := api.Do(t, http.MethodPost, "/v1/tasks", pg.DefaultManagementToken, map[string]any{
		"provider":    pg.DefaultProvider,
		"repo_url":    pg.DefaultRepoURL,
		"ref":         pg.DefaultRef,
		"instruction": instruction,
	})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create task status = %d, body = %s", res.StatusCode, res.Body)
	}
	var snap struct {
		ID uuid.UUID `json:"id"`
	}
	res.DecodeJSON(t, &snap)
	if snap.ID == uuid.Nil {
		t.Fatalf("created task id is nil, body = %s", res.Body)
	}
	return snap.ID
}

func newDaemon(t *testing.T, api *pgapi.API, mutate ...func(*fakedaemon.Config)) *fakedaemon.Daemon {
	t.Helper()
	cfg := fakedaemon.Config{
		BaseURL:    api.URL,
		DaemonID:   pg.DefaultDaemonID,
		Token:      pg.DefaultDaemonToken,
		Providers:  []string{pg.DefaultProvider},
		HTTPClient: &http.Client{Timeout: 15 * time.Second},
	}
	for _, fn := range mutate {
		fn(&cfg)
	}
	d, err := fakedaemon.New(cfg)
	if err != nil {
		t.Fatalf("fakedaemon.New: %v", err)
	}
	t.Cleanup(d.StopHeartbeat)
	return d
}

func countHeartbeatExchanges(d *fakedaemon.Daemon) int {
	count := 0
	for _, ex := range d.Exchanges() {
		if strings.HasPrefix(ex.Path, "/internal/attempts/") && strings.HasSuffix(ex.Path, "/heartbeat") {
			count++
		}
	}
	return count
}

// waitHeartbeatStable waits until no new heartbeat exchange has been recorded
// for window and returns the stabilised count. It replaces fixed sleeps that
// could race an in-flight heartbeat on a loaded CI machine.
func waitHeartbeatStable(t *testing.T, d *fakedaemon.Daemon, window time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	last := countHeartbeatExchanges(d)
	stableSince := time.Now()
	for time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
		cur := countHeartbeatExchanges(d)
		if cur != last {
			last = cur
			stableSince = time.Now()
			continue
		}
		if time.Since(stableSince) >= window {
			return last
		}
	}
	t.Fatalf("heartbeat exchanges did not stabilise (last count %d)", last)
	return last
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestFullLifecycleAndExchangeRecording(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 30 * time.Second})
	taskID := createTask(t, api, "lifecycle task")

	d := newDaemon(t, api)
	registerResp := d.Register()
	registerResp.RequireOK(t)
	view := registerResp.DecodeDaemonView(t)
	if view.ID != pg.DefaultDaemonID {
		t.Fatalf("register view id = %q, want %q", view.ID, pg.DefaultDaemonID)
	}
	if view.CurrentIncarnationID == nil || *view.CurrentIncarnationID != d.IncarnationID() {
		t.Fatalf("register view incarnation = %v, want %s", view.CurrentIncarnationID, d.IncarnationID())
	}

	claimResp := d.Claim()
	claimResp.RequireOK(t)
	lease := d.CurrentLease()
	if lease == nil {
		t.Fatalf("CurrentLease is nil after a successful claim")
	}
	if lease.TaskID != taskID {
		t.Fatalf("lease task = %s, want %s", lease.TaskID, taskID)
	}
	if lease.AttemptNo != 1 || lease.Epoch <= 0 || lease.Token == "" {
		t.Fatalf("lease credentials = %+v", lease)
	}
	if lease.Provider != pg.DefaultProvider || lease.RepoURL != pg.DefaultRepoURL || lease.Ref != pg.DefaultRef {
		t.Fatalf("lease metadata = provider %q repo %q ref %q", lease.Provider, lease.RepoURL, lease.Ref)
	}
	if len(lease.InstructionSHA256) != 64 {
		t.Fatalf("instruction_sha256 length = %d, want 64 hex chars", len(lease.InstructionSHA256))
	}
	if lease.CancelRequested || lease.TaskStatus != "leased" {
		t.Fatalf("lease state = cancel_requested %v task_status %q, want false/leased", lease.CancelRequested, lease.TaskStatus)
	}
	if lease.RequestID == uuid.Nil || lease.IncarnationID != d.IncarnationID() {
		t.Fatalf("lease bookkeeping request_id=%s incarnation=%s, want non-nil/%s",
			lease.RequestID, lease.IncarnationID, d.IncarnationID())
	}
	if !lease.ExpiresAt.After(time.Now().UTC()) {
		t.Fatalf("lease expires_at %s is not in the future", lease.ExpiresAt)
	}

	var attemptStatus string
	if err := db.Pool.QueryRow(context.Background(),
		`SELECT status FROM attempts WHERE id = $1`, lease.AttemptID).Scan(&attemptStatus); err != nil {
		t.Fatalf("query attempt status: %v", err)
	}
	if attemptStatus != "leased" {
		t.Fatalf("attempt status after claim = %q, want leased", attemptStatus)
	}

	hbResp := d.Heartbeat()
	hbResp.RequireOK(t)
	hb := hbResp.DecodeHeartbeat(t)
	if hb.TaskStatus != "leased" || hb.CancelRequested {
		t.Fatalf("heartbeat = %+v, want leased/false", hb)
	}
	if !hb.ExpiresAt.After(time.Now().UTC()) {
		t.Fatalf("heartbeat expires_at %s is not in the future", hb.ExpiresAt)
	}

	startResp := d.Start()
	startResp.RequireOK(t)
	started := startResp.DecodeStart(t)
	if started.TaskID != taskID || started.AttemptID != lease.AttemptID || started.Epoch != lease.Epoch {
		t.Fatalf("start response = %+v, want task %s attempt %s epoch %d",
			started, taskID, lease.AttemptID, lease.Epoch)
	}
	if started.TaskStatus != "running" || started.AttemptStatus != "running" || started.Idempotent {
		t.Fatalf("start state = task %q attempt %q idempotent %v",
			started.TaskStatus, started.AttemptStatus, started.Idempotent)
	}

	completeResp := d.Complete("succeeded")
	completeResp.RequireOK(t)
	envelope := completeResp.DecodeCompletion(t)
	if envelope.AttemptID != lease.AttemptID.String() {
		t.Fatalf("envelope attempt_id = %q, want %s", envelope.AttemptID, lease.AttemptID)
	}
	if !envelope.CompletionAccepted || envelope.IdempotentReplay {
		t.Fatalf("envelope accepted=%v replay=%v, want true/false",
			envelope.CompletionAccepted, envelope.IdempotentReplay)
	}
	if envelope.CommittedOutcome != "succeeded" || envelope.CommittedTaskStatus != "succeeded" ||
		envelope.AttemptStatus != "succeeded" || envelope.CurrentTaskStatus != "succeeded" {
		t.Fatalf("envelope state = %+v", envelope)
	}
	if !envelope.TerminationConfirmed || len(envelope.ResultFingerprint) == 0 {
		t.Fatalf("envelope termination_confirmed=%v fingerprint_len=%d",
			envelope.TerminationConfirmed, len(envelope.ResultFingerprint))
	}

	// The task snapshot reflects the terminal success and the daemon's local
	// lease bookkeeping tracks the latest task status.
	if leaseNow := d.CurrentLease(); leaseNow == nil || leaseNow.TaskStatus != "succeeded" {
		t.Fatalf("CurrentLease after complete = %+v, want task_status succeeded", leaseNow)
	}
	taskRes := api.Do(t, http.MethodGet, "/v1/tasks/"+taskID.String(), pg.DefaultManagementToken, nil)
	if taskRes.StatusCode != http.StatusOK {
		t.Fatalf("get task status = %d, body = %s", taskRes.StatusCode, taskRes.Body)
	}
	var snapshot struct {
		Status string `json:"status"`
	}
	taskRes.DecodeJSON(t, &snapshot)
	if snapshot.Status != "succeeded" {
		t.Fatalf("task status = %q, want succeeded", snapshot.Status)
	}

	// Every interaction is recorded in order with method, path, bodies, status
	// and error code.
	exchanges := d.Exchanges()
	wantPaths := []string{
		"/internal/daemons/register",
		"/internal/claims",
		"/internal/attempts/" + lease.AttemptID.String() + "/heartbeat",
		"/internal/attempts/" + lease.AttemptID.String() + "/start",
		"/internal/attempts/" + lease.AttemptID.String() + "/complete",
	}
	if len(exchanges) != len(wantPaths) {
		t.Fatalf("exchange count = %d, want %d", len(exchanges), len(wantPaths))
	}
	for i, wantPath := range wantPaths {
		ex := exchanges[i]
		if ex.Method != http.MethodPost || ex.Path != wantPath {
			t.Fatalf("exchange[%d] = %s %s, want POST %s", i, ex.Method, ex.Path, wantPath)
		}
		if ex.StatusCode != http.StatusOK {
			t.Fatalf("exchange[%d] status = %d, want 200", i, ex.StatusCode)
		}
		if ex.ErrorCode != "" {
			t.Fatalf("exchange[%d] error_code = %q, want empty", i, ex.ErrorCode)
		}
		if len(ex.RequestBody) == 0 || len(ex.ResponseBody) == 0 {
			t.Fatalf("exchange[%d] missing recorded body: request=%q response=%q",
				i, ex.RequestBody, ex.ResponseBody)
		}
	}
	if !strings.Contains(string(exchanges[0].RequestBody), "incarnation_id") {
		t.Fatalf("register request body = %s, want incarnation_id", exchanges[0].RequestBody)
	}
	last, ok := d.LastExchange()
	if !ok || !strings.HasSuffix(last.Path, "/complete") {
		t.Fatalf("LastExchange = %+v ok=%v, want complete", last, ok)
	}
	d.ClearExchanges()
	if d.ExchangeCount() != 0 {
		t.Fatalf("ExchangeCount after ClearExchanges = %d, want 0", d.ExchangeCount())
	}
	if _, ok := d.LastExchange(); ok {
		t.Fatalf("LastExchange after ClearExchanges still reported an exchange")
	}

	db.AssertQuotaInvariants(t, context.Background())
}

func TestClaimReplayAndConflictMatrix(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 30 * time.Second})
	createTask(t, api, "claim replay task")

	d := newDaemon(t, api)
	d.Register().RequireOK(t)
	d.Claim().RequireOK(t)
	original := d.CurrentLease()
	if original == nil {
		t.Fatalf("CurrentLease nil after claim")
	}
	originalRequestID, ok := d.LastClaimRequestID()
	if !ok || originalRequestID == uuid.Nil {
		t.Fatalf("LastClaimRequestID = %s ok=%v, want non-nil", originalRequestID, ok)
	}

	// Replaying the same request_id before Start returns the identical lease.
	replayResp := d.ReplayLastClaim()
	replayResp.RequireOK(t)
	replayed := replayResp.DecodeLease(t)
	if replayed.TaskID != original.TaskID || replayed.AttemptID != original.AttemptID ||
		replayed.AttemptNo != original.AttemptNo || replayed.Epoch != original.Epoch ||
		replayed.Token != original.Token || !replayed.ExpiresAt.Equal(original.ExpiresAt) ||
		replayed.TaskStatus != original.TaskStatus || replayed.CancelRequested != original.CancelRequested {
		t.Fatalf("replayed lease = %+v, want identical to %+v", replayed, original)
	}
	if cur := d.CurrentLease(); cur == nil || cur.RequestID != originalRequestID {
		t.Fatalf("CurrentLease after replay = %+v, want request_id %s", cur, originalRequestID)
	}
	var attemptCount int
	if err := db.Pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM attempts`).Scan(&attemptCount); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attemptCount != 1 {
		t.Fatalf("attempt count after replay = %d, want 1", attemptCount)
	}

	d.Start().RequireOK(t)
	d.Complete("succeeded").RequireOK(t)

	// After settlement an identical replay reports CLAIM_SETTLED.
	d.ReplayLastClaim().RequireConflict(t, fakedaemon.CodeClaimSettled)

	// Reusing the same request_id with different parameters is a request
	// conflict regardless of attempt settlement.
	conflictResp := d.ClaimWith(fakedaemon.ClaimOptions{
		RequestID: strPtr(originalRequestID.String()),
		Providers: []string{"claude"},
	})
	conflictResp.RequireConflict(t, fakedaemon.CodeClaimRequestConflict)

	// The conflict exchange is recorded with its unified error code.
	last, ok := d.LastExchange()
	if !ok {
		t.Fatalf("no last exchange after conflict claim")
	}
	if last.StatusCode != http.StatusConflict || last.ErrorCode != fakedaemon.CodeClaimRequestConflict {
		t.Fatalf("last exchange = status %d code %q, want 409 %s",
			last.StatusCode, last.ErrorCode, fakedaemon.CodeClaimRequestConflict)
	}
}

func TestForgedIdentityAndAuthErrors(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 30 * time.Second})
	createTask(t, api, "forged identity task")

	d := newDaemon(t, api)
	forged := strPtr("forged-daemon")

	// daemon_id assertion mismatch and invalid bearer token on Register.
	d.RegisterWith(fakedaemon.RegisterOptions{DaemonID: forged}).
		RequireError(t, http.StatusForbidden, fakedaemon.CodeDaemonIdentityMismatch)
	d.RegisterWith(fakedaemon.RegisterOptions{AuthToken: strPtr("not-a-valid-token")}).
		RequireError(t, http.StatusUnauthorized, fakedaemon.CodeUnauthorized)
	d.Register().RequireOK(t)

	// Forged daemon_id on Claim is rejected before any lease is issued.
	d.ClaimWith(fakedaemon.ClaimOptions{DaemonID: forged}).
		RequireError(t, http.StatusForbidden, fakedaemon.CodeDaemonIdentityMismatch)
	if d.CurrentLease() != nil {
		t.Fatalf("forged claim stored a lease: %+v", d.CurrentLease())
	}
	d.Claim().RequireOK(t)
	lease := d.CurrentLease()
	if lease == nil {
		t.Fatalf("normal claim after forged attempt failed to store a lease")
	}

	// Forged daemon_id and bad token on attempt control endpoints.
	d.HeartbeatWith(fakedaemon.LeaseOptions{DaemonID: forged}).
		RequireError(t, http.StatusForbidden, fakedaemon.CodeDaemonIdentityMismatch)
	d.HeartbeatWith(fakedaemon.LeaseOptions{AuthToken: strPtr("wrong-token")}).
		RequireError(t, http.StatusUnauthorized, fakedaemon.CodeUnauthorized)
	d.StartWith(fakedaemon.LeaseOptions{DaemonID: forged}).
		RequireError(t, http.StatusForbidden, fakedaemon.CodeDaemonIdentityMismatch)

	d.Start().RequireOK(t)
	d.CompleteWith(fakedaemon.CompleteOptions{
		LeaseOptions: fakedaemon.LeaseOptions{DaemonID: forged},
		Outcome:      "succeeded",
	}).RequireError(t, http.StatusForbidden, fakedaemon.CodeDaemonIdentityMismatch)

	// The rejected calls did not disturb the lease: the real Complete succeeds.
	envelope := d.Complete("succeeded").RequireOK(t).DecodeCompletion(t)
	if envelope.AttemptID != lease.AttemptID.String() || envelope.CommittedTaskStatus != "succeeded" {
		t.Fatalf("completion after forged calls = %+v", envelope)
	}
}

func TestIncarnationSwitchAndReconcilerReclaim(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 300 * time.Millisecond})
	createTask(t, api, "incarnation task")

	d := newDaemon(t, api)
	i1 := d.IncarnationID()
	d.Register().RequireOK(t)
	d.Claim().RequireOK(t)
	lease := d.CurrentLease()
	if lease == nil {
		t.Fatalf("CurrentLease nil after claim")
	}

	// Switch incarnations and register the new one.
	i2 := d.NewIncarnation()
	if i2 == i1 || d.IncarnationID() != i2 {
		t.Fatalf("NewIncarnation returned %s (current %s), want a new id distinct from %s",
			i2, d.IncarnationID(), i1)
	}
	previous := d.PreviousIncarnations()
	if len(previous) != 1 || previous[0] != i1 {
		t.Fatalf("PreviousIncarnations = %v, want [%s]", previous, i1)
	}
	view := d.Register().RequireOK(t).DecodeDaemonView(t)
	if view.CurrentIncarnationID == nil || *view.CurrentIncarnationID != i2 {
		t.Fatalf("register view after switch = %+v, want current incarnation %s", view, i2)
	}

	// The old lease carries the old incarnation: every control call using it
	// is rejected with STALE_INCARNATION.
	d.Heartbeat().RequireStaleIncarnation(t)
	d.Start().RequireStaleIncarnation(t)
	d.Complete("succeeded").RequireStaleIncarnation(t)
	d.ReplayLastClaim().RequireConflict(t, fakedaemon.CodeStaleIncarnation)

	// Presenting the new incarnation with the old attempt token/epoch is a
	// lease credential mismatch (STALE_LEASE).
	oldWithNewIncarnation := lease.Options()
	oldWithNewIncarnation.IncarnationID = &i2
	d.HeartbeatWith(oldWithNewIncarnation).RequireStaleLease(t)
	d.CompleteWith(fakedaemon.CompleteOptions{
		LeaseOptions: oldWithNewIncarnation,
		Outcome:      "succeeded",
	}).RequireStaleLease(t)

	// The old lease is not inherited: once it expires the Reconciler reclaims
	// the attempt with no result fingerprint.
	time.Sleep(500 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := api.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	var (
		attemptStatus string
		fingerprint   []byte
	)
	if err := db.Pool.QueryRow(ctx,
		`SELECT status, result_fingerprint FROM attempts WHERE id = $1`, lease.AttemptID).
		Scan(&attemptStatus, &fingerprint); err != nil {
		t.Fatalf("query attempt after reconcile: %v", err)
	}
	if attemptStatus != "lease_expired" {
		t.Fatalf("attempt status after reconcile = %q, want lease_expired", attemptStatus)
	}
	if len(fingerprint) != 0 {
		t.Fatalf("reclaimed attempt result_fingerprint = %v, want NULL/empty", fingerprint)
	}
	var leaseRows int
	if err := db.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM leases WHERE attempt_id = $1`, lease.AttemptID).Scan(&leaseRows); err != nil {
		t.Fatalf("count leases: %v", err)
	}
	if leaseRows != 0 {
		t.Fatalf("lease rows after reconcile = %d, want 0", leaseRows)
	}
	db.AssertQuotaInvariants(t, ctx)
}

func TestRepeatedOutOfOrderCompleteAndTerminationResult(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 30 * time.Second})
	createTask(t, api, "out of order a")
	createTask(t, api, "out of order b")

	d := newDaemon(t, api, func(c *fakedaemon.Config) { c.AvailableSlots = 2 })
	d.Register().RequireOK(t)

	d.Claim().RequireOK(t)
	lease1 := d.CurrentLease()
	if lease1 == nil {
		t.Fatalf("first claim did not produce a lease")
	}
	d.Claim().RequireOK(t)
	lease2 := d.CurrentLease()
	if lease2 == nil || lease2.TaskID == lease1.TaskID || lease2.AttemptID == lease1.AttemptID {
		t.Fatalf("second claim lease = %+v, want a distinct task/attempt from %+v", lease2, lease1)
	}

	// Start the older lease while the newer one is current (out of order).
	started1 := d.StartWith(lease1.Options()).RequireOK(t).DecodeStart(t)
	if started1.TaskID != lease1.TaskID || started1.AttemptID != lease1.AttemptID ||
		started1.Epoch != lease1.Epoch || started1.AttemptStatus != "running" || started1.Idempotent {
		t.Fatalf("start lease1 = %+v", started1)
	}
	started2 := d.StartWith(lease2.Options()).RequireOK(t).DecodeStart(t)
	if started2.TaskID != lease2.TaskID || started2.AttemptID != lease2.AttemptID || started2.AttemptStatus != "running" {
		t.Fatalf("start lease2 = %+v", started2)
	}

	// Complete the newer lease first, then the older lease out of order.
	env2 := d.CompleteWith(fakedaemon.CompleteOptions{
		LeaseOptions: lease2.Options(),
		Outcome:      "succeeded",
	}).RequireOK(t).DecodeCompletion(t)
	if env2.AttemptID != lease2.AttemptID.String() || env2.CommittedTaskStatus != "succeeded" || env2.IdempotentReplay {
		t.Fatalf("complete lease2 envelope = %+v", env2)
	}

	complete1 := fakedaemon.CompleteOptions{
		LeaseOptions:      lease1.Options(),
		Outcome:           "succeeded",
		ExitCode:          int32Ptr(0),
		TerminationResult: "graceful",
	}
	env1 := d.CompleteWith(complete1).RequireOK(t).DecodeCompletion(t)
	if env1.AttemptID != lease1.AttemptID.String() || env1.CommittedOutcome != "succeeded" ||
		env1.CommittedTaskStatus != "succeeded" || env1.AttemptStatus != "succeeded" ||
		env1.IdempotentReplay || env1.CurrentTaskStatus != "succeeded" {
		t.Fatalf("complete lease1 envelope = %+v", env1)
	}
	if env1.TerminationResult != "graceful" || !env1.TerminationConfirmed {
		t.Fatalf("lease1 termination_result=%q confirmed=%v, want graceful/true",
			env1.TerminationResult, env1.TerminationConfirmed)
	}
	if env1.ExitCode == nil || *env1.ExitCode != 0 {
		t.Fatalf("lease1 exit_code = %v, want 0", env1.ExitCode)
	}
	if len(env1.ResultFingerprint) == 0 {
		t.Fatalf("lease1 result_fingerprint is empty")
	}

	// An identical repeat returns the original envelope as an idempotent
	// replay with the same fingerprint and finished_at.
	replayEnv := d.CompleteWith(complete1).RequireOK(t).DecodeCompletion(t)
	if !replayEnv.IdempotentReplay || replayEnv.AttemptID != env1.AttemptID ||
		replayEnv.CommittedOutcome != env1.CommittedOutcome ||
		replayEnv.CommittedTaskStatus != env1.CommittedTaskStatus ||
		!bytes.Equal(replayEnv.ResultFingerprint, env1.ResultFingerprint) ||
		!replayEnv.FinishedAt.Equal(env1.FinishedAt) {
		t.Fatalf("replayed envelope = %+v, want idempotent copy of %+v", replayEnv, env1)
	}

	// A different result for an already finalized attempt is rejected.
	conflict := fakedaemon.CompleteOptions{
		LeaseOptions:      lease1.Options(),
		Outcome:           "succeeded",
		ExitCode:          int32Ptr(1),
		TerminationResult: "graceful",
	}
	d.CompleteWith(conflict).RequireConflict(t, fakedaemon.CodeAlreadyFinalized)

	// An active attempt rejects an invalid termination_result before writing
	// anything, then completes cleanly with a valid one.
	createTask(t, api, "termination result task")
	d.Claim().RequireOK(t)
	lease3 := d.CurrentLease()
	if lease3 == nil {
		t.Fatalf("third claim did not produce a lease")
	}
	d.Start().RequireOK(t)
	d.CompleteWith(fakedaemon.CompleteOptions{
		LeaseOptions:      lease3.Options(),
		Outcome:           "succeeded",
		TerminationResult: "aborted",
	}).RequireError(t, http.StatusUnprocessableEntity, fakedaemon.CodeInvalidTerminationResult)
	env3 := d.Complete("succeeded").RequireOK(t).DecodeCompletion(t)
	if env3.AttemptID != lease3.AttemptID.String() || env3.CommittedTaskStatus != "succeeded" {
		t.Fatalf("lease3 envelope = %+v", env3)
	}

	var openLeases int
	if err := db.Pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM leases`).Scan(&openLeases); err != nil {
		t.Fatalf("count leases: %v", err)
	}
	if openLeases != 0 {
		t.Fatalf("open leases after completions = %d, want 0", openLeases)
	}
	db.AssertQuotaInvariants(t, context.Background())
}

func TestHeartbeatPauseResumeAndStop(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 30 * time.Second})
	createTask(t, api, "heartbeat loop task")

	d := newDaemon(t, api)
	d.Register().RequireOK(t)
	d.Claim().RequireOK(t)

	before := countHeartbeatExchanges(d)
	d.StartHeartbeat(30 * time.Millisecond)
	waitFor(t, 3*time.Second, "two background heartbeats", func() bool {
		return countHeartbeatExchanges(d) >= before+2
	})

	d.PauseHeartbeat()
	if !d.HeartbeatPaused() {
		t.Fatalf("HeartbeatPaused() = false after PauseHeartbeat")
	}
	// Wait for any in-flight heartbeat to settle instead of sleeping a fixed
	// amount of time, then assert the count stays flat while paused.
	pausedCount := waitHeartbeatStable(t, d, 400*time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	if got := countHeartbeatExchanges(d); got != pausedCount {
		t.Fatalf("heartbeats advanced while paused: %d -> %d", pausedCount, got)
	}

	d.ResumeHeartbeat()
	if d.HeartbeatPaused() {
		t.Fatalf("HeartbeatPaused() = true after ResumeHeartbeat")
	}
	waitFor(t, 3*time.Second, "heartbeats after resume", func() bool {
		return countHeartbeatExchanges(d) >= pausedCount+2
	})

	d.StopHeartbeat()
	stoppedCount := countHeartbeatExchanges(d)
	time.Sleep(200 * time.Millisecond)
	if got := countHeartbeatExchanges(d); got != stoppedCount {
		t.Fatalf("heartbeats advanced after StopHeartbeat: %d -> %d", stoppedCount, got)
	}
	// StopHeartbeat is idempotent.
	d.StopHeartbeat()

	for _, ex := range d.Exchanges() {
		if strings.HasSuffix(ex.Path, "/heartbeat") && ex.StatusCode != http.StatusOK {
			t.Fatalf("background heartbeat exchange = %+v, want 200", ex)
		}
	}
}

func TestClockOffsetDoesNotAffectProtocol(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 30 * time.Second})
	taskID := createTask(t, api, "clock offset task")

	d := newDaemon(t, api)
	d.Register().RequireOK(t)
	d.Claim().RequireOK(t)
	lease := d.CurrentLease()
	if lease == nil {
		t.Fatalf("CurrentLease nil after claim")
	}
	assertExpiresNearServerLease(t, "claim", lease.ExpiresAt)

	d.SetClockOffset(24 * time.Hour)
	if got := d.ClockOffset(); got != 24*time.Hour {
		t.Fatalf("ClockOffset = %s, want 24h", got)
	}
	assertLocalNowShifted(t, d, 24*time.Hour)

	hb1 := d.Heartbeat()
	hb1.RequireOK(t)
	hbDecoded := hb1.DecodeHeartbeat(t)
	assertExpiresNearServerLease(t, "heartbeat +24h", hbDecoded.ExpiresAt)

	d.SetClockOffset(-48 * time.Hour)
	if got := d.ClockOffset(); got != -48*time.Hour {
		t.Fatalf("ClockOffset = %s, want -48h", got)
	}
	assertLocalNowShifted(t, d, -48*time.Hour)

	hb2 := d.Heartbeat()
	hb2.RequireOK(t)
	hbDecoded2 := hb2.DecodeHeartbeat(t)
	assertExpiresNearServerLease(t, "heartbeat -48h", hbDecoded2.ExpiresAt)

	d.Start().RequireOK(t)
	env := d.Complete("succeeded").RequireOK(t).DecodeCompletion(t)
	if env.CommittedTaskStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" {
		t.Fatalf("completion envelope with local clock offset = %+v", env)
	}

	taskRes := api.Do(t, http.MethodGet, "/v1/tasks/"+taskID.String(), pg.DefaultManagementToken, nil)
	if taskRes.StatusCode != http.StatusOK {
		t.Fatalf("get task status = %d, body = %s", taskRes.StatusCode, taskRes.Body)
	}
	var snapshot struct {
		Status string `json:"status"`
	}
	taskRes.DecodeJSON(t, &snapshot)
	if snapshot.Status != "succeeded" {
		t.Fatalf("task status = %q, want succeeded", snapshot.Status)
	}
	db.AssertQuotaInvariants(t, context.Background())
}

func assertExpiresNearServerLease(t *testing.T, label string, expiresAt time.Time) {
	t.Helper()
	now := time.Now().UTC()
	if !expiresAt.After(now.Add(-2 * time.Second)) {
		t.Fatalf("%s expires_at %s is not near the server clock now %s", label, expiresAt, now)
	}
	if expiresAt.After(now.Add(35 * time.Second)) {
		t.Fatalf("%s expires_at %s appears shifted by the daemon's local clock (now %s)", label, expiresAt, now)
	}
}

func assertLocalNowShifted(t *testing.T, d *fakedaemon.Daemon, offset time.Duration) {
	t.Helper()
	diff := d.Now().Sub(time.Now().UTC())
	if diff < offset-5*time.Second || diff > offset+5*time.Second {
		t.Fatalf("Now() - real now = %s, want about %s", diff, offset)
	}
}

func TestExpiredReplayAndLateCompleteStaleLease(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 300 * time.Millisecond})
	createTask(t, api, "late complete task")

	d := newDaemon(t, api)
	d.Register().RequireOK(t)
	d.Claim().RequireOK(t)
	lease := d.CurrentLease()
	if lease == nil {
		t.Fatalf("CurrentLease nil after claim")
	}

	// Let the lease expire; replaying the claim now reports CLAIM_EXPIRED.
	time.Sleep(550 * time.Millisecond)
	d.ReplayLastClaim().RequireConflict(t, fakedaemon.CodeClaimExpired)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := api.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	var (
		attemptStatus string
		fingerprint   []byte
	)
	if err := db.Pool.QueryRow(ctx,
		`SELECT status, result_fingerprint FROM attempts WHERE id = $1`, lease.AttemptID).
		Scan(&attemptStatus, &fingerprint); err != nil {
		t.Fatalf("query attempt: %v", err)
	}
	if attemptStatus != "lease_expired" {
		t.Fatalf("attempt status after reconcile = %q, want lease_expired", attemptStatus)
	}
	if len(fingerprint) != 0 {
		t.Fatalf("reclaimed attempt result_fingerprint = %v, want NULL/empty", fingerprint)
	}

	// Once reclaimed, replay is CLAIM_SETTLED and a late Complete with the old
	// token is rejected with 409 STALE_LEASE (no idempotent envelope).
	d.ReplayLastClaim().RequireConflict(t, fakedaemon.CodeClaimSettled)
	d.Complete("succeeded").RequireStaleLease(t)
	d.CompleteWith(fakedaemon.CompleteOptions{
		LeaseOptions: lease.Options(),
		Outcome:      "failed",
		ErrorCode:    "process_exit",
	}).RequireStaleLease(t)

	// The unified error envelope is parsed into Response.Error.
	last, ok := d.LastExchange()
	if !ok || last.StatusCode != http.StatusConflict || last.ErrorCode != fakedaemon.CodeStaleLease {
		t.Fatalf("last late-complete exchange = %+v ok=%v, want 409 STALE_LEASE", last, ok)
	}
	db.AssertQuotaInvariants(t, ctx)
}

func TestClientBasicsWithoutServer(t *testing.T) {
	if _, err := fakedaemon.New(fakedaemon.Config{}); err == nil {
		t.Fatalf("New with empty BaseURL succeeded, want error")
	}
	if _, err := fakedaemon.New(fakedaemon.Config{BaseURL: "http://127.0.0.1:1", AvailableSlots: -1}); err == nil {
		t.Fatalf("New with negative AvailableSlots succeeded, want error")
	}

	d, err := fakedaemon.New(fakedaemon.Config{BaseURL: "http://127.0.0.1:1/", Token: pg.DefaultDaemonToken})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if d.IncarnationID() == uuid.Nil {
		t.Fatalf("New generated a nil incarnation id")
	}
	if len(d.PreviousIncarnations()) != 0 || d.CurrentLease() != nil || d.ExchangeCount() != 0 {
		t.Fatalf("fresh daemon has unexpected state: prev=%v lease=%v exchanges=%d",
			d.PreviousIncarnations(), d.CurrentLease(), d.ExchangeCount())
	}

	// Control calls without a lease fail locally and send no HTTP request.
	for name, resp := range map[string]*fakedaemon.Response{
		"heartbeat": d.Heartbeat(),
		"start":     d.Start(),
		"complete":  d.Complete("succeeded"),
		"replay":    d.ReplayLastClaim(),
	} {
		if resp == nil || resp.Err == nil {
			t.Fatalf("%s without lease returned Err=nil, want local error", name)
		}
	}
	if d.ExchangeCount() != 0 {
		t.Fatalf("local errors recorded %d exchanges, want 0", d.ExchangeCount())
	}

	// Incarnation bookkeeping without HTTP calls.
	id1 := d.IncarnationID()
	id2 := d.NewIncarnation()
	if id2 == id1 || d.IncarnationID() != id2 {
		t.Fatalf("NewIncarnation = %s, current %s", id2, d.IncarnationID())
	}
	if prev := d.PreviousIncarnations(); len(prev) != 1 || prev[0] != id1 {
		t.Fatalf("PreviousIncarnations = %v, want [%s]", prev, id1)
	}
	d.SetIncarnationID(id1)
	if d.IncarnationID() != id1 {
		t.Fatalf("SetIncarnationID did not switch back to %s", id1)
	}
	if prev := d.PreviousIncarnations(); len(prev) != 1 || prev[0] != id2 {
		t.Fatalf("PreviousIncarnations after switching back = %v, want [%s]", prev, id2)
	}
}

// TestDecodeErrorsSurfaceOnResponse verifies that an unreadable 200 body on
// claim/heartbeat/start/complete sets Response.Err (matching sendClaim) and
// leaves the locally recorded lease untouched.
func TestDecodeErrorsSurfaceOnResponse(t *testing.T) {
	const (
		attemptID = "01900000-0000-7000-8000-000000000001"
		taskID    = "01900000-0000-7000-8000-000000000003"
	)
	claimBody := `{"task_id":"` + taskID + `","attempt_id":"` + attemptID + `","attempt_no":1,"epoch":1,` +
		`"token":"test-token","expires_at":"2030-01-01T00:00:00Z","provider":"codex",` +
		`"repo_url":"https://github.com/example/repo.git","ref":"refs/heads/main",` +
		`"instruction_sha256":"abc","cancel_requested":false,"task_status":"leased"}`
	var claimCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/internal/claims":
			claimCalls++
			if claimCalls == 1 {
				_, _ = io.WriteString(w, claimBody)
				return
			}
			_, _ = io.WriteString(w, `{"task_id":`)
		case strings.HasPrefix(r.URL.Path, "/internal/attempts/"):
			_, _ = io.WriteString(w, `{"broken":`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	d, err := fakedaemon.New(fakedaemon.Config{
		BaseURL:   server.URL,
		DaemonID:  pg.DefaultDaemonID,
		Token:     pg.DefaultDaemonToken,
		Providers: []string{pg.DefaultProvider},
	})
	if err != nil {
		t.Fatalf("fakedaemon.New: %v", err)
	}
	d.Claim().RequireOK(t)
	lease := d.CurrentLease()
	if lease == nil || lease.TaskStatus != "leased" || lease.ExpiresAt.Year() != 2030 {
		t.Fatalf("lease after claim = %+v", lease)
	}

	for name, tc := range map[string]struct {
		call func() *fakedaemon.Response
		want string
	}{
		"heartbeat": {func() *fakedaemon.Response { return d.Heartbeat() }, "decode heartbeat response"},
		"start":     {func() *fakedaemon.Response { return d.Start() }, "decode start response"},
		"complete":  {func() *fakedaemon.Response { return d.Complete("succeeded") }, "decode complete response"},
	} {
		resp := tc.call()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", name, resp.StatusCode)
		}
		if resp.Err == nil || !strings.Contains(resp.Err.Error(), tc.want) {
			t.Fatalf("%s Err = %v, want error containing %q", name, resp.Err, tc.want)
		}
		cur := d.CurrentLease()
		if cur == nil || cur.TaskStatus != "leased" || !cur.ExpiresAt.Equal(lease.ExpiresAt) {
			t.Fatalf("%s mutated the local lease: %+v", name, cur)
		}
	}

	resp := d.Claim()
	if resp.StatusCode != http.StatusOK || resp.Err == nil || !strings.Contains(resp.Err.Error(), "decode claim response") {
		t.Fatalf("unreadable claim response: status=%d err=%v", resp.StatusCode, resp.Err)
	}
	if cur := d.CurrentLease(); cur == nil || cur.AttemptID.String() != attemptID {
		t.Fatalf("lease changed after failed claim decode: %+v", cur)
	}
}
