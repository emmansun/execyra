package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/testkit/compete"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// --- Shared helpers for the M1 scenarios (8.12+) ---

func requireCounts(t *testing.T, db *pg.DB, attempts, claimRequests, leases, reservations, events int, label string) {
	t.Helper()
	if n := countAttempts(t, db); n != attempts {
		t.Fatalf("%s: attempts = %d, want %d", label, n, attempts)
	}
	if n := countClaimRequests(t, db); n != claimRequests {
		t.Fatalf("%s: claim_requests = %d, want %d", label, n, claimRequests)
	}
	if n := countLeases(t, db); n != leases {
		t.Fatalf("%s: leases = %d, want %d", label, n, leases)
	}
	if n := countReservations(t, db); n != reservations {
		t.Fatalf("%s: quota_reservations = %d, want %d", label, n, reservations)
	}
	if n := countEvents(t, db); n != events {
		t.Fatalf("%s: events = %d, want %d", label, n, events)
	}
}

func requireInUse(t *testing.T, db *pg.DB, scope string, want int, label string) {
	t.Helper()
	if got := quotaInUse(t, db, scope); got != want {
		t.Fatalf("%s: quota %q in_use = %d, want %d", label, scope, got, want)
	}
}

func requireDetailString(t *testing.T, env apiErrorEnvelope, key, want, label string) {
	t.Helper()
	got, ok := env.Error.Details[key].(string)
	if !ok || got != want {
		t.Fatalf("%s: error details[%q] = %v, want %q", label, key, env.Error.Details[key], want)
	}
}

func requireDetailInt(t *testing.T, env apiErrorEnvelope, key string, want int64, label string) {
	t.Helper()
	got, ok := numberToInt64(env.Error.Details[key])
	if !ok || got != want {
		t.Fatalf("%s: error details[%q] = %v, want %d", label, key, env.Error.Details[key], want)
	}
}

func requireMapDetailString(t *testing.T, details map[string]any, key, want, label string) {
	t.Helper()
	got, ok := details[key].(string)
	if !ok || got != want {
		t.Fatalf("%s: details[%q] = %v, want %q", label, key, details[key], want)
	}
}

func requireMapDetailInt(t *testing.T, details map[string]any, key string, want int64, label string) {
	t.Helper()
	got, ok := numberToInt64(details[key])
	if !ok || got != want {
		t.Fatalf("%s: details[%q] = %v, want %d", label, key, details[key], want)
	}
}

// requireOwnedRowsEqual asserts the task, attempt and lease rows are
// byte-for-byte unchanged from the captured baseline.
func requireOwnedRowsEqual(t *testing.T, db *pg.DB, taskID, attemptID uuid.UUID, wantTask taskDBRow, wantAttempt attemptDBRow, wantLease leaseDBRow, label string) {
	t.Helper()
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), wantTask, label+": task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptID), wantAttempt, label+": attempt")
	gotLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("%s: lease row is missing", label)
	}
	requireLeaseRowEqual(t, gotLease, wantLease, label+": lease")
}

// 8.12 RH-M1-015: a Claim whose response was lost is replayed with the same
// daemon, request_id and parameters, returning 200 with the identical
// attempt_id/epoch/expires_at/token and no new attempt or quota rows; changing
// parameters or the incarnation yields 409 CLAIM_REQUEST_CONFLICT.
func TestRH_M1_015_ClaimReplayAfterLostResponse(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{LeaseTTL: 60 * time.Second})
	taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)

	inc := uuid.New()
	fd := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:       api.URL,
		DaemonID:      pg.DefaultDaemonID,
		Token:         pg.DefaultDaemonToken,
		Providers:     []string{pg.DefaultProvider},
		IncarnationID: inc,
	})
	registerOK(t, fd, "register daemon-1")

	reqID := uuid.NewString()
	firstRes, err := rawClaim(api.URL, pg.DefaultDaemonToken, inc, reqID)
	if err != nil {
		t.Fatalf("initial claim transport error: %v", err)
	}
	requireStatus(t, firstRes, http.StatusOK, "initial claim")
	l0 := decodeWire[wireClaimResponse](t, firstRes, "initial claim")
	if l0.TaskID != taskID || l0.AttemptNo != 1 || l0.Epoch != 1 || l0.TaskStatus != "leased" ||
		l0.CancelRequested || l0.Token == "" {
		t.Fatalf("initial lease = (task=%s attempt_no=%d epoch=%d status=%s cancel=%t token_set=%t)",
			l0.TaskID, l0.AttemptNo, l0.Epoch, l0.TaskStatus, l0.CancelRequested, l0.Token != "")
	}

	baseTask := getTaskRow(t, db, taskID)
	baseAttempt := getAttemptRow(t, db, l0.AttemptID)
	baseLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatal("lease row missing after initial claim")
	}
	assertBaseline := func(label string) {
		t.Helper()
		requireOwnedRowsEqual(t, db, taskID, l0.AttemptID, baseTask, baseAttempt, baseLease, label)
		requireCounts(t, db, 1, 1, 1, 2, 1, label)
		requireInUse(t, db, "global", 1, label+" quota")
		requireInUse(t, db, "provider:codex", 1, label+" quota")
	}
	assertBaseline("after initial claim")

	// Two identical replays return 200 with the same lease and no new rows.
	for i := 1; i <= 2; i++ {
		label := fmt.Sprintf("replay %d", i)
		resp := fd.ClaimWith(fakedaemon.ClaimOptions{RequestID: &reqID})
		requireDaemonOK(t, resp, label)
		var got wireClaimResponse
		if err := json.Unmarshal(resp.Body, &got); err != nil {
			t.Fatalf("%s: decode replayed claim body: %v", label, err)
		}
		if got.TaskID != l0.TaskID || got.AttemptID != l0.AttemptID || got.AttemptNo != l0.AttemptNo ||
			got.Epoch != l0.Epoch || got.Token != l0.Token || !got.ExpiresAt.Equal(l0.ExpiresAt) ||
			got.TaskStatus != "leased" || got.CancelRequested ||
			got.Provider != l0.Provider || got.RepoURL != l0.RepoURL || got.Ref != l0.Ref ||
			got.InstructionSHA256 != l0.InstructionSHA256 {
			t.Fatalf("%s: replayed lease differs from original (attempt_equal=%t epoch=%d/%d expires_equal=%t token_equal=%t status=%s cancel=%t)",
				label, got.AttemptID == l0.AttemptID, got.Epoch, l0.Epoch, got.ExpiresAt.Equal(l0.ExpiresAt),
				got.Token == l0.Token, got.TaskStatus, got.CancelRequested)
		}
		assertBaseline(label)
	}

	// Changed parameters with the same request_id are a fingerprint conflict.
	conflictCases := []struct {
		name string
		body map[string]any
	}{
		{"changed available_slots", map[string]any{
			"request_id":      reqID,
			"incarnation_id":  inc.String(),
			"version":         "1.0.0",
			"providers":       []string{pg.DefaultProvider},
			"available_slots": 2,
		}},
		{"changed version", map[string]any{
			"request_id":      reqID,
			"incarnation_id":  inc.String(),
			"version":         "2.0.0",
			"providers":       []string{pg.DefaultProvider},
			"available_slots": 1,
		}},
	}
	for _, tc := range conflictCases {
		res, cerr := rawClaimFull(api.URL, pg.DefaultDaemonToken, tc.body)
		if cerr != nil {
			t.Fatalf("%s: transport error: %v", tc.name, cerr)
		}
		requireError(t, res, http.StatusConflict, "CLAIM_REQUEST_CONFLICT", tc.name)
		requireNullDetails(t, res, tc.name)
		requireNoForbidden(t, string(res.Body), map[string]string{"lease token": l0.Token}, tc.name+" body")
		assertBaseline(tc.name)
	}

	// Changed incarnation: registering the new incarnation makes it the
	// daemon's current registration; reusing request_id with it differs from
	// the stored fingerprint (which includes incarnation_id) -> conflict.
	newInc := fd.NewIncarnation()
	view := registerOK(t, fd, "register new incarnation")
	if view.CurrentIncarnationID == nil || *view.CurrentIncarnationID != newInc {
		t.Fatalf("re-registered incarnation = %v, want %s", view.CurrentIncarnationID, newInc)
	}
	incConflictRes, incErr := rawClaim(api.URL, pg.DefaultDaemonToken, newInc, reqID)
	if incErr != nil {
		t.Fatalf("changed incarnation replay transport error: %v", incErr)
	}
	requireError(t, incConflictRes, http.StatusConflict, "CLAIM_REQUEST_CONFLICT", "changed incarnation replay")
	requireNullDetails(t, incConflictRes, "changed incarnation replay")
	requireNoForbidden(t, string(incConflictRes.Body), map[string]string{"lease token": l0.Token}, "changed incarnation replay body")
	assertBaseline("changed incarnation replay")

	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "RH-M1-015")
}

// 8.13 RH-M1-016: after A's lease expires and is reclaimed, A cannot restore
// ownership through its old request_id or old credentials; B acquires a new
// epoch and drives the task to a terminal state.
func TestRH_M1_016_OldClaimCannotRestoreOwnership(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{LeaseTTL: 60 * time.Second})
	taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)

	incA := uuid.New()
	fdA := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:       api.URL,
		DaemonID:      pg.DefaultDaemonID,
		Token:         pg.DefaultDaemonToken,
		Providers:     []string{pg.DefaultProvider},
		IncarnationID: incA,
	})
	registerOK(t, fdA, "register daemon-1")
	leaseA := claimOK(t, fdA, "claim A")
	if leaseA.TaskID != taskID || leaseA.AttemptNo != 1 || leaseA.Epoch != 1 || leaseA.TaskStatus != "leased" {
		t.Fatalf("lease A = (task=%s attempt_no=%d epoch=%d status=%s), want (task, 1, 1, leased)",
			leaseA.TaskID, leaseA.AttemptNo, leaseA.Epoch, leaseA.TaskStatus)
	}
	attemptAID := leaseA.AttemptID
	wireA := wireLeaseFromFake(leaseA)
	requireCounts(t, db, 1, 1, 1, 2, 1, "after A claim")

	expireLeaseNow(t, db, taskID)
	baseTask := getTaskRow(t, db, taskID)
	baseAttempt := getAttemptRow(t, db, attemptAID)
	baseLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatal("lease row missing before expiry replay")
	}

	// Replay after expiry: 409 CLAIM_EXPIRED with snapshot details, no writes.
	expiredResp := fdA.ReplayLastClaim()
	expiredErr := requireDaemonError(t, expiredResp, http.StatusConflict, "CLAIM_EXPIRED", "A replay after expiry")
	requireMapDetailString(t, expiredErr.Details, "task_id", taskID.String(), "CLAIM_EXPIRED details")
	requireMapDetailString(t, expiredErr.Details, "attempt_id", attemptAID.String(), "CLAIM_EXPIRED details")
	requireMapDetailString(t, expiredErr.Details, "attempt_status", "leased", "CLAIM_EXPIRED details")
	requireMapDetailString(t, expiredErr.Details, "task_status", "leased", "CLAIM_EXPIRED details")
	requireMapDetailInt(t, expiredErr.Details, "fencing_epoch", 1, "CLAIM_EXPIRED details")
	requireNoForbidden(t, string(expiredResp.Body), map[string]string{"lease token": leaseA.Token}, "CLAIM_EXPIRED body")
	requireOwnedRowsEqual(t, db, taskID, attemptAID, baseTask, baseAttempt, baseLease, "after CLAIM_EXPIRED")
	requireCounts(t, db, 1, 1, 1, 2, 1, "after CLAIM_EXPIRED")
	requireInUse(t, db, "global", 1, "after CLAIM_EXPIRED")
	requireInUse(t, db, "provider:codex", 1, "after CLAIM_EXPIRED")

	// A's old credentials cannot act while the lease is expired.
	assertOldCredsRejected := func(label string) {
		t.Helper()
		if res, err := rawHeartbeatFor(api.URL, pg.DefaultDaemonToken, incA, wireA); !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("%s: A old heartbeat: %s, want 409 STALE_LEASE", label, wireSummary(res, err))
		}
		if res, err := rawStartFor(api.URL, pg.DefaultDaemonToken, incA, wireA); !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("%s: A old start: %s, want 409 STALE_LEASE", label, wireSummary(res, err))
		}
		if res, err := rawCompleteFor(api.URL, pg.DefaultDaemonToken, incA, wireA, "succeeded", "", ""); !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("%s: A old complete: %s, want 409 STALE_LEASE", label, wireSummary(res, err))
		}
	}
	assertOldCredsRejected("old creds while expired")
	requireOwnedRowsEqual(t, db, taskID, attemptAID, baseTask, baseAttempt, baseLease, "old creds while expired")
	requireCounts(t, db, 1, 1, 1, 2, 1, "old creds while expired")

	// Reconcile reclaims the expired lease: attempt lease_expired, task
	// retry_wait with lease_expired error code.
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 || rec.Requeued != 0 {
		t.Fatalf("reconcile after expiry = (expired=%d requeued=%d skipped=%d), want (1, 0)",
			rec.ExpiredLeases, rec.Requeued, rec.Skipped)
	}
	attA := getAttemptRow(t, db, attemptAID)
	if attA.Status != "lease_expired" || !attA.ErrorCode.Valid || attA.ErrorCode.String != "lease_expired" ||
		attA.TerminationConfirmed || attA.ExecutionCleanupStatus != "unknown" ||
		len(attA.ResultFingerprint) != 0 || !attA.CommittedTaskStatus.Valid || attA.CommittedTaskStatus.String != "retry_wait" ||
		!attA.FinishedAt.Valid {
		t.Fatalf("attempt A after reconcile = (status=%s error=%s confirmed=%t cleanup=%s fingerprint=%d committed=%s finished_set=%t)",
			attA.Status, attA.ErrorCode.String, attA.TerminationConfirmed, attA.ExecutionCleanupStatus,
			len(attA.ResultFingerprint), attA.CommittedTaskStatus.String, attA.FinishedAt.Valid)
	}
	retryTask := requireTaskStatus(t, db, taskID, "retry_wait", "task after reconcile")
	if retryTask.CurrentAttemptID.Valid || !retryTask.ErrorCode.Valid || retryTask.ErrorCode.String != "lease_expired" {
		t.Fatalf("task after reconcile = (current set=%t error_code=%q), want (NULL, lease_expired)",
			retryTask.CurrentAttemptID.Valid, retryTask.ErrorCode.String)
	}
	requireNoLease(t, db, taskID, "after reconcile")
	requireNoReservations(t, db, "after reconcile")
	requireInUse(t, db, "global", 0, "after reconcile")
	requireInUse(t, db, "provider:codex", 0, "after reconcile")
	if n := countEventsForTask(t, db, taskID); n != 2 {
		t.Fatalf("events after reconcile = %d, want 2", n)
	}
	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{events.KindTaskLeased, events.KindTaskRetryScheduled}, "after reconcile events")
	requireEventSeqContiguous(t, evs, "", "after reconcile events")
	requireAllEventsValid(t, evs, taskID, "after reconcile events")

	// Replay after settlement: 409 CLAIM_SETTLED naming the settled attempt.
	settledRetry := fdA.ReplayLastClaim()
	settledRetryErr := requireDaemonError(t, settledRetry, http.StatusConflict, "CLAIM_SETTLED", "A replay after reclaim")
	requireMapDetailString(t, settledRetryErr.Details, "task_id", taskID.String(), "CLAIM_SETTLED retry_wait details")
	requireMapDetailString(t, settledRetryErr.Details, "attempt_id", attemptAID.String(), "CLAIM_SETTLED retry_wait details")
	requireMapDetailString(t, settledRetryErr.Details, "attempt_status", "lease_expired", "CLAIM_SETTLED retry_wait details")
	requireMapDetailString(t, settledRetryErr.Details, "task_status", "retry_wait", "CLAIM_SETTLED retry_wait details")
	requireMapDetailString(t, settledRetryErr.Details, "error_code", "lease_expired", "CLAIM_SETTLED retry_wait details")
	requireNoForbidden(t, string(settledRetry.Body), map[string]string{"lease token": leaseA.Token}, "CLAIM_SETTLED retry_wait body")
	postReconcileTask := getTaskRow(t, db, taskID)
	postReconcileAttempt := getAttemptRow(t, db, attemptAID)
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), postReconcileTask, "after CLAIM_SETTLED retry_wait: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptAID), postReconcileAttempt, "after CLAIM_SETTLED retry_wait: attempt")
	requireCounts(t, db, 1, 1, 0, 0, 2, "after CLAIM_SETTLED retry_wait")

	assertOldCredsRejected("old creds after reclaim")
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), postReconcileTask, "old creds after reclaim: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptAID), postReconcileAttempt, "old creds after reclaim: attempt")
	requireCounts(t, db, 1, 1, 0, 0, 2, "old creds after reclaim")

	// Promote retry_wait -> queued, then B claims attempt 2 with epoch 2.
	makeRetryDue(t, db, taskID)
	rec2 := reconcileOnce(t, api)
	if rec2.ExpiredLeases != 0 || rec2.Requeued != 1 {
		t.Fatalf("requeue reconcile = (expired=%d requeued=%d skipped=%d), want (0, 1)",
			rec2.ExpiredLeases, rec2.Requeued, rec2.Skipped)
	}
	requireTaskStatus(t, db, taskID, "queued", "after requeue")
	evs = listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskLeased, events.KindTaskRetryScheduled, events.KindTaskRequeued,
	}, "after requeue events")
	requireEventSeqContiguous(t, evs, "", "after requeue events")
	requireAllEventsValid(t, evs, taskID, "after requeue events")
	if evs[2].AttemptID != nil {
		t.Fatalf("task.requeued attempt_id is non-null, want null")
	}

	incB := uuid.New()
	fdB := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:       api.URL,
		DaemonID:      pg.DefaultDaemonID2,
		Token:         pg.DefaultDaemonToken2,
		Providers:     []string{pg.DefaultProvider},
		IncarnationID: incB,
	})
	registerOK(t, fdB, "register daemon-2")
	leaseB := claimOK(t, fdB, "claim B")
	if leaseB.TaskID != taskID || leaseB.AttemptNo != 2 || leaseB.Epoch != 2 || leaseB.TaskStatus != "leased" {
		t.Fatalf("lease B = (task=%s attempt_no=%d epoch=%d status=%s), want (task, 2, 2, leased)",
			leaseB.TaskID, leaseB.AttemptNo, leaseB.Epoch, leaseB.TaskStatus)
	}
	if leaseB.AttemptID == attemptAID || leaseB.Token == leaseA.Token {
		t.Fatalf("lease B reused A's attempt or token (attempt_equal=%t token_equal=%t)",
			leaseB.AttemptID == attemptAID, leaseB.Token == leaseA.Token)
	}
	attemptBID := leaseB.AttemptID
	requireTaskStatus(t, db, taskID, "leased", "after B claim")
	leaseBRow, ok := getLeaseRow(t, db, taskID)
	if !ok || leaseBRow.OwnerDaemonID != pg.DefaultDaemonID2 || leaseBRow.Epoch != 2 || leaseBRow.AttemptID != attemptBID {
		t.Fatalf("lease B row = (owner=%s epoch=%d attempt_match=%t), want (daemon-2, 2, true)",
			leaseBRow.OwnerDaemonID, leaseBRow.Epoch, leaseBRow.AttemptID == attemptBID)
	}
	requireCounts(t, db, 2, 2, 1, 2, 4, "after B claim")
	requireInUse(t, db, "global", 1, "after B claim")
	requireInUse(t, db, "provider:codex", 1, "after B claim")
	evs = listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskLeased, events.KindTaskRetryScheduled, events.KindTaskRequeued, events.KindTaskLeased,
	}, "after B claim events")
	requireEventSeqContiguous(t, evs, "", "after B claim events")
	requireAllEventsValid(t, evs, taskID, "after B claim events")

	// A's old request_id is settled: no lease, no writes.
	postBClaimTask := getTaskRow(t, db, taskID)
	postBClaimAttemptA := getAttemptRow(t, db, attemptAID)
	postBClaimAttemptB := getAttemptRow(t, db, attemptBID)
	postBClaimLease := leaseBRow
	settledLeased := fdA.ReplayLastClaim()
	settledLeasedErr := requireDaemonError(t, settledLeased, http.StatusConflict, "CLAIM_SETTLED", "A replay after B claim")
	requireMapDetailString(t, settledLeasedErr.Details, "attempt_id", attemptAID.String(), "CLAIM_SETTLED leased details")
	requireMapDetailString(t, settledLeasedErr.Details, "attempt_status", "lease_expired", "CLAIM_SETTLED leased details")
	requireMapDetailString(t, settledLeasedErr.Details, "task_status", "leased", "CLAIM_SETTLED leased details")
	requireNoForbidden(t, string(settledLeased.Body), map[string]string{
		"lease A token": leaseA.Token,
		"lease B token": leaseB.Token,
	}, "CLAIM_SETTLED leased body")
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), postBClaimTask, "after CLAIM_SETTLED leased: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptAID), postBClaimAttemptA, "after CLAIM_SETTLED leased: attempt A")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptBID), postBClaimAttemptB, "after CLAIM_SETTLED leased: attempt B")
	gotLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatal("lease B disappeared after A's replay")
	}
	requireLeaseRowEqual(t, gotLease, postBClaimLease, "after CLAIM_SETTLED leased: lease")
	requireCounts(t, db, 2, 2, 1, 2, 4, "after CLAIM_SETTLED leased")

	// A's old credentials still cannot touch B's active attempt/task.
	assertOldCredsRejected("old creds while B holds lease")
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), postBClaimTask, "old creds while B holds lease: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptAID), postBClaimAttemptA, "old creds while B holds lease: attempt A")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptBID), postBClaimAttemptB, "old creds while B holds lease: attempt B")
	gotLease, ok = getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatal("lease B disappeared after A's old credentials were rejected")
	}
	requireLeaseRowEqual(t, gotLease, postBClaimLease, "old creds while B holds lease: lease")
	requireCounts(t, db, 2, 2, 1, 2, 4, "old creds while B holds lease")
	requireInUse(t, db, "global", 1, "old creds while B holds lease")
	requireInUse(t, db, "provider:codex", 1, "old creds while B holds lease")

	// B completes the task; everything is released exactly once.
	startWithOK(t, fdB, leaseB.Options(), "start B")
	env := completeOK(t, fdB, fakedaemon.CompleteOptions{LeaseOptions: leaseB.Options(), Outcome: "succeeded"}, "complete B")
	if !env.CompletionAccepted || env.IdempotentReplay || env.CommittedOutcome != "succeeded" ||
		env.CommittedTaskStatus != "succeeded" || env.AttemptStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" {
		t.Fatalf("B completion envelope = (accepted=%t replay=%t outcome=%s committed=%s attempt=%s current=%s)",
			env.CompletionAccepted, env.IdempotentReplay, env.CommittedOutcome,
			env.CommittedTaskStatus, env.AttemptStatus, env.CurrentTaskStatus)
	}
	finalTask := requireTaskStatus(t, db, taskID, "succeeded", "after B completes")
	if finalTask.CurrentAttemptID.Valid || finalTask.ErrorCode.Valid {
		t.Fatalf("succeeded task = (current set=%t error_code set=%t), want NULL/NULL",
			finalTask.CurrentAttemptID.Valid, finalTask.ErrorCode.Valid)
	}
	attB := getAttemptRow(t, db, attemptBID)
	if attB.Status != "succeeded" || len(attB.ResultFingerprint) == 0 ||
		!bytes.Equal(attB.ResultFingerprint, env.ResultFingerprint) {
		t.Fatalf("attempt B after complete = (status=%s fingerprint_set=%t)",
			attB.Status, len(attB.ResultFingerprint) > 0)
	}
	requireNoLeases(t, db, "after B completes")
	requireNoReservations(t, db, "after B completes")
	requireInUse(t, db, "global", 0, "after B completes")
	requireInUse(t, db, "provider:codex", 0, "after B completes")
	if n := countEventsForTask(t, db, taskID); n != 6 {
		t.Fatalf("events after B completes = %d, want 6", n)
	}
	evs = listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskLeased, events.KindTaskRetryScheduled, events.KindTaskRequeued,
		events.KindTaskLeased, events.KindTaskStarted, events.KindTaskSucceeded,
	}, "after B completes events")
	requireEventSeqContiguous(t, evs, "", "after B completes events")
	requireAllEventsValid(t, evs, taskID, "after B completes events")

	// A's replay after the task is terminal: CLAIM_SETTLED naming succeeded.
	finalTaskRow := getTaskRow(t, db, taskID)
	finalAttemptA := getAttemptRow(t, db, attemptAID)
	finalAttemptB := getAttemptRow(t, db, attemptBID)
	settledDone := fdA.ReplayLastClaim()
	settledDoneErr := requireDaemonError(t, settledDone, http.StatusConflict, "CLAIM_SETTLED", "A replay after task succeeded")
	requireMapDetailString(t, settledDoneErr.Details, "attempt_id", attemptAID.String(), "CLAIM_SETTLED succeeded details")
	requireMapDetailString(t, settledDoneErr.Details, "attempt_status", "lease_expired", "CLAIM_SETTLED succeeded details")
	requireMapDetailString(t, settledDoneErr.Details, "task_status", "succeeded", "CLAIM_SETTLED succeeded details")
	requireNoForbidden(t, string(settledDone.Body), map[string]string{
		"lease A token": leaseA.Token,
		"lease B token": leaseB.Token,
	}, "CLAIM_SETTLED succeeded body")
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), finalTaskRow, "after CLAIM_SETTLED succeeded: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptAID), finalAttemptA, "after CLAIM_SETTLED succeeded: attempt A")
	requireAttemptRowEqual(t, getAttemptRow(t, db, attemptBID), finalAttemptB, "after CLAIM_SETTLED succeeded: attempt B")
	requireCounts(t, db, 2, 2, 0, 0, 6, "after CLAIM_SETTLED succeeded")

	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "RH-M1-016")
}

// 8.14 RH-M1-017: Complete and ReconcileOnce race on the same attempt. Each
// round ends with exactly one authority result: when Complete wins, the
// fingerprint is idempotently replayed; when the reconciler reclaims first,
// the late Complete is 409 STALE_LEASE and never writes a fingerprint.
func TestRH_M1_017_CompleteVsReconcilerRace(t *testing.T) {
	c := compete.StartCase(t, "RH-017")
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 60 * time.Second,
		Quotas:   map[string]int{"global": 1000, "provider:codex": 1000},
	})
	inc := uuid.New()
	regRes, regErr := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
	if !wireStatusIs(regRes, regErr, http.StatusOK) {
		t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
	}

	// Seed-shuffle which side wins each round instead of a fixed even/odd
	// pattern (L2): half the rounds exercise complete-wins and half
	// reconciler-wins, in a seed-derived order, with both outcomes guaranteed
	// for any run with at least two rounds.
	completeSides := make([]bool, c.Rounds())
	for i := range completeSides {
		completeSides[i] = i%2 == 0
	}
	for i := len(completeSides) - 1; i > 0; i-- {
		j := int(c.Config().RoundSeed(i) % int64(i+1))
		completeSides[i], completeSides[j] = completeSides[j], completeSides[i]
	}

	barrier := compete.NewBarrier(2)
	completeWins, reconcilerWins := 0, 0
	for round := 0; round < c.Rounds(); round++ {
		label := fmt.Sprintf("round %d", round+1)
		roundSeed := c.Config().RoundSeed(round)
		completeSide := completeSides[round]
		maxAttempts := int32(3)
		if !completeSide {
			maxAttempts = 1
		}
		snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": maxAttempts})
		taskID := snap.ID

		claimRes, cerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, uuid.NewString())
		if !wireStatusIs(claimRes, cerr, http.StatusOK) {
			t.Fatalf("%s: claim: %s", label, wireSummary(claimRes, cerr))
		}
		lease := decodeWire[wireClaimResponse](t, claimRes, label+" claim")
		startRes, serr := rawStartFor(api.URL, pg.DefaultDaemonToken, inc, lease)
		if !wireStatusIs(startRes, serr, http.StatusOK) {
			t.Fatalf("%s: start: %s", label, wireSummary(startRes, serr))
		}
		if completeSide {
			// Lease remains active: Complete must win, the reconciler is a no-op.
		} else {
			// Lease is expired before the race: only the reconciler can finalize.
			// Vary how far past expiry it sits (1ms..2s) from the round seed so
			// the clock_timestamp() comparison sees different latenesses.
			expiredMs := 1 + roundSeed%2000
			affected := dbExec(t, db,
				`UPDATE leases SET expires_at = clock_timestamp() - ($2::double precision * interval '1 millisecond') WHERE task_id = $1`,
				taskID, expiredMs)
			if affected != 1 {
				t.Fatalf("%s: expire lease: affected %d rows, want 1", label, affected)
			}
		}

		var compRes *wireResult
		var compErr error
		var rec struct {
			expiredLeases, requeued, skipped int
			err                              error
		}
		ctx, stop := context.WithTimeout(context.Background(), 60*time.Second)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				compErr = werr
				return
			}
			compRes, compErr = rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, "succeeded", "", "")
		}()
		go func() {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				rec.err = werr
				return
			}
			res, err := api.ReconcileOnce(ctx)
			rec.expiredLeases, rec.requeued, rec.skipped, rec.err = res.ExpiredLeases, res.Requeued, res.Skipped, err
		}()
		wg.Wait()
		stop()

		noTransport := compErr == nil && rec.err == nil
		no5xx := noTransport && compRes != nil && compRes.Status < http.StatusInternalServerError
		c.Assert(label+" no transport/5xx error", no5xx,
			wireSummary(compRes, compErr)+" / reconcile_err="+fmt.Sprintf("%v", rec.err), "RH-017")
		if !noTransport || !no5xx {
			t.Fatalf("%s: transport error or 5xx: complete=%s reconcile=%v",
				label, wireSummary(compRes, compErr), rec.err)
		}

		if completeSide {
			completeWins++
			if compRes.Status != http.StatusOK {
				t.Fatalf("%s: active-lease complete = %s, want 200", label, wireSummary(compRes, compErr))
			}
			if rec.expiredLeases != 0 || rec.requeued != 0 {
				t.Fatalf("%s: reconciler touched an active lease (expired=%d requeued=%d skipped=%d)",
					label, rec.expiredLeases, rec.requeued, rec.skipped)
			}
			env := decodeWire[fakedaemon.CompletionEnvelope](t, compRes, label+" complete envelope")
			if env.AttemptID != lease.AttemptID.String() || !env.CompletionAccepted || env.IdempotentReplay ||
				env.CommittedOutcome != "succeeded" || env.CommittedTaskStatus != "succeeded" ||
				env.AttemptStatus != "succeeded" || env.ErrorCode != "" ||
				!env.TerminationConfirmed || env.ExecutionCleanupStatus != "confirmed" ||
				len(env.ResultFingerprint) == 0 || env.FinishedAt.IsZero() ||
				env.CurrentTaskStatus != "succeeded" {
				t.Fatalf("%s: complete envelope = (accepted=%t replay=%t outcome=%s committed=%s attempt=%s confirmed=%t cleanup=%s fingerprint_set=%t current=%s)",
					label, env.CompletionAccepted, env.IdempotentReplay, env.CommittedOutcome,
					env.CommittedTaskStatus, env.AttemptStatus, env.TerminationConfirmed,
					env.ExecutionCleanupStatus, len(env.ResultFingerprint) > 0, env.CurrentTaskStatus)
			}
			att := getAttemptRow(t, db, lease.AttemptID)
			if att.Status != "succeeded" || att.ErrorCode.Valid ||
				!bytes.Equal(att.ResultFingerprint, env.ResultFingerprint) ||
				!att.FinishedAt.Valid || !att.FinishedAt.Time.Equal(env.FinishedAt) ||
				!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "succeeded" {
				t.Fatalf("%s: attempt after complete = (status=%s error_set=%t fingerprint_equal=%t finished_equal=%t committed=%s)",
					label, att.Status, att.ErrorCode.Valid,
					bytes.Equal(att.ResultFingerprint, env.ResultFingerprint),
					att.FinishedAt.Valid && att.FinishedAt.Time.Equal(env.FinishedAt), att.CommittedTaskStatus.String)
			}
			requireTaskStatus(t, db, taskID, "succeeded", label+" complete-wins task")
			requireNoLeases(t, db, label+" complete-wins")
			requireNoReservations(t, db, label+" complete-wins")
			requireInUse(t, db, "global", 0, label+" complete-wins")
			requireInUse(t, db, "provider:codex", 0, label+" complete-wins")

			evs := listEventsOK(t, api.URL, taskID, "")
			requireEventKinds(t, evs, []events.Kind{
				events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskSucceeded,
			}, label+" complete-wins events")
			requireEventSeqContiguous(t, evs, "", label+" complete-wins events")
			requireAllEventsValid(t, evs, taskID, label+" complete-wins events")
			sp := parseEventPayload(t, evs[3])
			if from, _ := payloadString(sp, "from_status"); from != "running" {
				t.Fatalf("%s: task.succeeded from_status = %q, want running", label, from)
			}
			if outcome, _ := payloadString(sp, "outcome"); outcome != "succeeded" {
				t.Fatalf("%s: task.succeeded outcome = %q, want succeeded", label, outcome)
			}

			baseTask := getTaskRow(t, db, taskID)
			baseAttempt := getAttemptRow(t, db, lease.AttemptID)

			// Identical replay returns the original envelope with no writes.
			replayRes, rerr := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, "succeeded", "", "")
			if !wireStatusIs(replayRes, rerr, http.StatusOK) {
				t.Fatalf("%s: idempotent replay: %s", label, wireSummary(replayRes, rerr))
			}
			replayEnv := decodeWire[fakedaemon.CompletionEnvelope](t, replayRes, label+" idempotent replay")
			if !replayEnv.CompletionAccepted || !replayEnv.IdempotentReplay ||
				replayEnv.CommittedOutcome != "succeeded" || replayEnv.CommittedTaskStatus != "succeeded" ||
				replayEnv.AttemptStatus != "succeeded" ||
				!bytes.Equal(replayEnv.ResultFingerprint, env.ResultFingerprint) ||
				!replayEnv.FinishedAt.Equal(env.FinishedAt) || replayEnv.CurrentTaskStatus != "succeeded" {
				t.Fatalf("%s: replay envelope = (accepted=%t replay=%t committed=%s attempt=%s fingerprint_equal=%t finished_equal=%t current=%s)",
					label, replayEnv.CompletionAccepted, replayEnv.IdempotentReplay,
					replayEnv.CommittedTaskStatus, replayEnv.AttemptStatus,
					bytes.Equal(replayEnv.ResultFingerprint, env.ResultFingerprint),
					replayEnv.FinishedAt.Equal(env.FinishedAt), replayEnv.CurrentTaskStatus)
			}
			requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, label+" replay: task")
			requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, label+" replay: attempt")
			if n := countEventsForTask(t, db, taskID); n != 4 {
				t.Fatalf("%s: events after replay = %d, want 4", label, n)
			}

			// A different result is ALREADY_FINALIZED and never overwrites the
			// committed outcome or fingerprint.
			conflictRes, ferr := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, "failed", "timeout", "")
			if !wireStatusIs(conflictRes, ferr, http.StatusConflict) {
				t.Fatalf("%s: conflicting complete: %s, want 409 ALREADY_FINALIZED", label, wireSummary(conflictRes, ferr))
			}
			requireError(t, conflictRes, http.StatusConflict, "ALREADY_FINALIZED", label+" conflicting complete")
			requireNullDetails(t, conflictRes, label+" conflicting complete details")
			requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, label+" conflicting complete: task")
			requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, label+" conflicting complete: attempt")
			if n := countEventsForTask(t, db, taskID); n != 4 {
				t.Fatalf("%s: events after conflicting complete = %d, want 4", label, n)
			}

			recAfter := reconcileOnce(t, api)
			if recAfter.ExpiredLeases != 0 || recAfter.Requeued != 0 {
				t.Fatalf("%s: reconcile after terminal = (expired=%d requeued=%d), want (0, 0)",
					label, recAfter.ExpiredLeases, recAfter.Requeued)
			}
			if n := countEventsForTask(t, db, taskID); n != 4 {
				t.Fatalf("%s: events after post-terminal reconcile = %d, want 4", label, n)
			}
			finalTaskRow := getTaskRow(t, db, taskID)
			finalAtt := getAttemptRow(t, db, lease.AttemptID)
			finalEvents := countEventsForTask(t, db, taskID)
			completeWinsOK := finalTaskRow.Status == "succeeded" && !finalTaskRow.CurrentAttemptID.Valid &&
				finalAtt.Status == "succeeded" && len(finalAtt.ResultFingerprint) > 0 &&
				finalEvents == 4 && countLeases(t, db) == 0 && countReservations(t, db) == 0
			c.Assert(label+" complete-wins final state", completeWinsOK,
				fmt.Sprintf("task=%s attempt=%s fingerprint_set=%t events=%d leases=%d reservations=%d",
					finalTaskRow.Status, finalAtt.Status, len(finalAtt.ResultFingerprint) > 0,
					finalEvents, countLeases(t, db), countReservations(t, db)), "RH-017")
		} else {
			reconcilerWins++
			if compRes.Status != http.StatusConflict || compRes.ErrorCode() != "STALE_LEASE" {
				t.Fatalf("%s: expired-lease complete = %s, want 409 STALE_LEASE", label, wireSummary(compRes, compErr))
			}
			// Complete may observe the expired lease, hold the task row briefly and
			// reject with 409 before rolling back. If that lock overlaps the
			// reconciler's FOR UPDATE SKIP LOCKED pass, the candidate is legitimately
			// skipped; the rejected Complete wrote nothing, so a follow-up pass
			// must finalize the expired lease.
			for attempt := 0; attempt < 5 && rec.expiredLeases == 0 && rec.skipped > 0; attempt++ {
				next := reconcileOnce(t, api)
				rec.expiredLeases, rec.requeued, rec.skipped = next.ExpiredLeases, next.Requeued, next.Skipped
			}
			if rec.expiredLeases != 1 || rec.requeued != 0 {
				t.Fatalf("%s: reconciler result = (expired=%d requeued=%d skipped=%d), want (1, 0)",
					label, rec.expiredLeases, rec.requeued, rec.skipped)
			}
			att := getAttemptRow(t, db, lease.AttemptID)
			if att.Status != "lease_expired" || !att.ErrorCode.Valid || att.ErrorCode.String != "lease_expired" ||
				att.TerminationConfirmed || att.ExecutionCleanupStatus != "unknown" ||
				len(att.ResultFingerprint) != 0 ||
				!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "failed" ||
				!att.FinishedAt.Valid {
				t.Fatalf("%s: attempt after reconciler-wins = (status=%s error=%s confirmed=%t cleanup=%s fingerprint=%d committed=%s finished_set=%t)",
					label, att.Status, att.ErrorCode.String, att.TerminationConfirmed,
					att.ExecutionCleanupStatus, len(att.ResultFingerprint), att.CommittedTaskStatus.String, att.FinishedAt.Valid)
			}
			taskRow := requireTaskStatus(t, db, taskID, "failed", label+" reconciler-wins task")
			if taskRow.CurrentAttemptID.Valid || !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "lease_expired" {
				t.Fatalf("%s: task after reconciler-wins = (current set=%t error_code=%q), want (NULL, lease_expired)",
					label, taskRow.CurrentAttemptID.Valid, taskRow.ErrorCode.String)
			}
			requireNoLease(t, db, taskID, label+" reconciler-wins")
			requireNoReservations(t, db, label+" reconciler-wins")
			requireInUse(t, db, "global", 0, label+" reconciler-wins")
			requireInUse(t, db, "provider:codex", 0, label+" reconciler-wins")

			evs := listEventsOK(t, api.URL, taskID, "")
			requireEventKinds(t, evs, []events.Kind{
				events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskFailed,
			}, label+" reconciler-wins events")
			requireEventSeqContiguous(t, evs, "", label+" reconciler-wins events")
			requireAllEventsValid(t, evs, taskID, label+" reconciler-wins events")
			if countEventKind(evs, events.KindTaskFailed) != 1 || countEventKind(evs, events.KindTaskSucceeded) != 0 {
				t.Fatalf("%s: terminal events failed=%d succeeded=%d, want (1, 0)",
					label, countEventKind(evs, events.KindTaskFailed), countEventKind(evs, events.KindTaskSucceeded))
			}
			failedEv := evs[3]
			if failedEv.AttemptID == nil || *failedEv.AttemptID != lease.AttemptID {
				t.Fatalf("%s: task.failed attempt_id does not match the reclaimed attempt", label)
			}
			fp := parseEventPayload(t, failedEv)
			if from, _ := payloadString(fp, "from_status"); from != "running" {
				t.Fatalf("%s: task.failed from_status = %q, want running", label, from)
			}
			if to, _ := payloadString(fp, "to_status"); to != "failed" {
				t.Fatalf("%s: task.failed to_status = %q, want failed", label, to)
			}
			if st, _ := payloadString(fp, "attempt_status"); st != "lease_expired" {
				t.Fatalf("%s: task.failed attempt_status = %q, want lease_expired", label, st)
			}
			if ec, _ := payloadString(fp, "error_code"); ec != "lease_expired" {
				t.Fatalf("%s: task.failed error_code = %q, want lease_expired", label, ec)
			}
			if re, ok := payloadBool(fp, "retry_exhausted"); !ok || !re {
				t.Fatalf("%s: task.failed retry_exhausted = (%t,%t), want true", label, re, ok)
			}
			if conf, ok := payloadBool(fp, "termination_confirmed"); !ok || conf {
				t.Fatalf("%s: task.failed termination_confirmed = (%t,%t), want false", label, conf, ok)
			}
			if cl, _ := payloadString(fp, "execution_cleanup_status"); cl != "unknown" {
				t.Fatalf("%s: task.failed execution_cleanup_status = %q, want unknown", label, cl)
			}
			if payloadHasKey(fp, "outcome") || payloadHasKey(fp, "termination_result") {
				t.Fatalf("%s: task.failed payload carries outcome/termination_result for a reclaimed attempt", label)
			}

			// Late completes (success or failed) are rejected with STALE_LEASE
			// and never write a fingerprint or change any row.
			baseTask := getTaskRow(t, db, taskID)
			baseAttempt := getAttemptRow(t, db, lease.AttemptID)
			for _, tc := range []struct {
				name              string
				outcome           string
				errorCode         string
				terminationResult string
			}{
				{"late succeeded complete", "succeeded", "", ""},
				{"late failed complete", "failed", "timeout", ""},
			} {
				lateRes, lerr := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, tc.outcome, tc.errorCode, tc.terminationResult)
				if !wireStatusIs(lateRes, lerr, http.StatusConflict) {
					t.Fatalf("%s: %s: %s, want 409 STALE_LEASE", label, tc.name, wireSummary(lateRes, lerr))
				}
				requireError(t, lateRes, http.StatusConflict, "STALE_LEASE", label+" "+tc.name)
				requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, label+" "+tc.name+": task")
				requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, label+" "+tc.name+": attempt")
				if n := countEventsForTask(t, db, taskID); n != 4 {
					t.Fatalf("%s: %s produced events: got %d, want 4", label, tc.name, n)
				}
				requireInUse(t, db, "global", 0, label+" "+tc.name)
				requireInUse(t, db, "provider:codex", 0, label+" "+tc.name)
			}

			recAfter := reconcileOnce(t, api)
			if recAfter.ExpiredLeases != 0 || recAfter.Requeued != 0 {
				t.Fatalf("%s: reconcile after terminal = (expired=%d requeued=%d), want (0, 0)",
					label, recAfter.ExpiredLeases, recAfter.Requeued)
			}
			if n := countEventsForTask(t, db, taskID); n != 4 {
				t.Fatalf("%s: events after post-terminal reconcile = %d, want 4", label, n)
			}
			finalTaskRow := getTaskRow(t, db, taskID)
			finalAtt := getAttemptRow(t, db, lease.AttemptID)
			finalEvents := countEventsForTask(t, db, taskID)
			reconcilerWinsOK := finalTaskRow.Status == "failed" && !finalTaskRow.CurrentAttemptID.Valid &&
				finalAtt.Status == "lease_expired" && len(finalAtt.ResultFingerprint) == 0 &&
				finalEvents == 4 && countLeases(t, db) == 0 && countReservations(t, db) == 0
			c.Assert(label+" reconciler-wins final state", reconcilerWinsOK,
				fmt.Sprintf("task=%s attempt=%s fingerprint_set=%t events=%d leases=%d reservations=%d",
					finalTaskRow.Status, finalAtt.Status, len(finalAtt.ResultFingerprint) > 0,
					finalEvents, countLeases(t, db), countReservations(t, db)), "RH-017")
		}

		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, label+" RH-017")
	}
	c.Assert("all rounds exercised", completeWins+reconcilerWins == c.Rounds(),
		fmt.Sprintf("complete_wins=%d reconciler_wins=%d rounds=%d", completeWins, reconcilerWins, c.Rounds()), "RH-017")
}
