package integration

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/testkit/compete"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// 8.26 RH-M1-027: after the Reconciler marks an attempt lease_expired and
// deletes the lease, the original Daemon sending a late Complete with the old
// token (different outcomes/fingerprints) gets 409 STALE_LEASE with details,
// writes no result_fingerprint, appends no events and releases quota only
// once.
func TestRH_M1_027_LateCompleteAfterLeaseExpiration(t *testing.T) {
	c := compete.StartCase(t, "RH-027")
	db, api := startTestAPI(t, pgapi.APIConfig{LeaseTTL: 60 * time.Second})
	snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
	taskID := snap.ID

	fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")
	lease := claimOK(t, fd, "claim")
	if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 {
		t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d), want (task %s, 1, 1)",
			lease.TaskID, lease.AttemptNo, lease.Epoch, taskID)
	}
	startOK(t, fd, "start")

	expireLeaseNow(t, db, taskID)
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 || rec.Requeued != 0 {
		t.Fatalf("reconcile = (expired=%d requeued=%d skipped=%d), want (1, 0)",
			rec.ExpiredLeases, rec.Requeued, rec.Skipped)
	}

	att := getAttemptRow(t, db, lease.AttemptID)
	if att.Status != "lease_expired" ||
		!att.ErrorCode.Valid || att.ErrorCode.String != "lease_expired" ||
		att.TerminationConfirmed || att.ExecutionCleanupStatus != "unknown" ||
		len(att.ResultFingerprint) != 0 ||
		!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "retry_wait" ||
		!att.StartedAt.Valid || !att.FinishedAt.Valid {
		t.Fatalf("attempt after reconcile = (status=%s error=%q confirmed=%t cleanup=%s fingerprint_len=%d committed=%q started_set=%t finished_set=%t)",
			att.Status, att.ErrorCode.String, att.TerminationConfirmed, att.ExecutionCleanupStatus,
			len(att.ResultFingerprint), att.CommittedTaskStatus.String, att.StartedAt.Valid, att.FinishedAt.Valid)
	}
	taskRow := requireTaskStatus(t, db, taskID, "retry_wait", "task after reconcile")
	if taskRow.CurrentAttemptID.Valid ||
		!taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "lease_expired" {
		t.Fatalf("task after reconcile = (current_set=%t error_code=%q), want (NULL, lease_expired)",
			taskRow.CurrentAttemptID.Valid, taskRow.ErrorCode.String)
	}
	requireNoLease(t, db, taskID, "after reconcile")
	requireNoReservations(t, db, "after reconcile")
	requireInUse(t, db, "global", 0, "after reconcile")
	requireInUse(t, db, "provider:codex", 0, "after reconcile")
	requireCounts(t, db, 1, 1, 0, 0, 4, "after reconcile")

	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskRetryScheduled,
	}, "after reconcile events")
	requireEventSeqContiguous(t, evs, "", "after reconcile events")
	requireAllEventsValid(t, evs, taskID, "after reconcile events")
	rp := parseEventPayload(t, evs[3])
	if from, _ := payloadString(rp, "from_status"); from != "running" {
		t.Fatalf("task.retry_scheduled from_status = %q, want running", from)
	}
	if to, _ := payloadString(rp, "to_status"); to != "retry_wait" {
		t.Fatalf("task.retry_scheduled to_status = %q, want retry_wait", to)
	}
	if st, _ := payloadString(rp, "attempt_status"); st != "lease_expired" {
		t.Fatalf("task.retry_scheduled attempt_status = %q, want lease_expired", st)
	}
	if ec, _ := payloadString(rp, "error_code"); ec != "lease_expired" {
		t.Fatalf("task.retry_scheduled error_code = %q, want lease_expired", ec)
	}
	if conf, ok := payloadBool(rp, "termination_confirmed"); !ok || conf {
		t.Fatalf("task.retry_scheduled termination_confirmed = (%t,%t), want false", conf, ok)
	}
	if cl, _ := payloadString(rp, "execution_cleanup_status"); cl != "unknown" {
		t.Fatalf("task.retry_scheduled execution_cleanup_status = %q, want unknown", cl)
	}

	baseTask := getTaskRow(t, db, taskID)
	baseAttempt := att
	wireLease := wireLeaseFromFake(lease)
	inc := fd.IncarnationID()

	// Late completes with different outcomes/fingerprints are rejected and
	// leave the finalized attempt, task, events and quota counters untouched.
	lateCases := []struct {
		name              string
		outcome           string
		errorCode         string
		terminationResult string
	}{
		{"late failed timeout complete", "failed", "timeout", ""},
		{"late succeeded complete", "succeeded", "", ""},
		{"late failed graceful complete", "failed", "timeout", "graceful"},
	}
	for _, tc := range lateCases {
		res, err := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, wireLease,
			tc.outcome, tc.errorCode, tc.terminationResult)
		if !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("%s: %s, want 409 STALE_LEASE", tc.name, wireSummary(res, err))
		}
		env := requireError(t, res, http.StatusConflict, "STALE_LEASE", tc.name)
		requireDetailString(t, env, "attempt_id", lease.AttemptID.String(), tc.name)
		requireDetailString(t, env, "task_id", taskID.String(), tc.name)
		requireNoForbidden(t, string(res.Body), map[string]string{
			"completion_accepted": "completion_accepted",
			"result_fingerprint":  "result_fingerprint",
			"committed_outcome":   "committed_outcome",
			"lease token":         lease.Token,
		}, tc.name+" body")
		requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, tc.name+": task")
		requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, tc.name+": attempt")
		requireCounts(t, db, 1, 1, 0, 0, 4, tc.name)
		requireInUse(t, db, "global", 0, tc.name)
		requireInUse(t, db, "provider:codex", 0, tc.name)
	}

	recAfter := reconcileOnce(t, api)
	if recAfter.ExpiredLeases != 0 || recAfter.Requeued != 0 {
		t.Fatalf("reconcile after late completes = (expired=%d requeued=%d), want (0, 0)",
			recAfter.ExpiredLeases, recAfter.Requeued)
	}
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, "after post-late reconcile: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, "after post-late reconcile: attempt")
	requireCounts(t, db, 1, 1, 0, 0, 4, "after post-late reconcile")
	lateRejectOK := !baseTask.CurrentAttemptID.Valid && baseTask.Status == "retry_wait" &&
		baseAttempt.Status == "lease_expired" && len(baseAttempt.ResultFingerprint) == 0 &&
		countAttemptsForTask(t, db, taskID) == 1 && countLeases(t, db) == 0 &&
		countReservations(t, db) == 0 && countEventsForTask(t, db, taskID) == 4 &&
		quotaInUse(t, db, "global") == 0 && quotaInUse(t, db, "provider:codex") == 0
	c.Assert("RH-027 late complete rejected without side effects", lateRejectOK,
		fmt.Sprintf("task=%s current_set=%t attempt=%s fingerprint_len=%d attempts=%d leases=%d reservations=%d events=%d",
			baseTask.Status, baseTask.CurrentAttemptID.Valid, baseAttempt.Status,
			len(baseAttempt.ResultFingerprint), countAttemptsForTask(t, db, taskID),
			countLeases(t, db), countReservations(t, db), countEventsForTask(t, db, taskID)), "RH-027")
	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "8.26")
}

// 8.27 RH-M1-028: lowering a quota limit below the current in_use succeeds
// (limit=5 while in_use=8); existing leases keep heartbeating/completing, new
// Claims return 204 without adding quota_reservations, and in_use drops as
// existing tasks complete or are reclaimed until a new Claim succeeds again.
func TestRH_M1_028_QuotaLimitReduction(t *testing.T) {
	c := compete.StartCase(t, "RH-028")
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 60 * time.Second,
		Quotas:   map[string]int{"global": 10, "provider:codex": 10},
	})
	url := api.URL
	token := pg.DefaultDaemonToken

	const seeded = 12
	taskIDs := make([]uuid.UUID, seeded)
	for i := range taskIDs {
		taskIDs[i], _ = seedQueuedTask(t, db, pg.DefaultProvider, 2, 0)
	}

	inc := uuid.New()
	regRes, regErr := rawRegister(url, token, inc)
	if !wireStatusIs(regRes, regErr, http.StatusOK) {
		t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
	}

	const initialClaims = 8
	leases := make([]wireClaimResponse, initialClaims)
	claimed := make(map[uuid.UUID]bool, seeded)
	for i := range leases {
		label := fmt.Sprintf("initial claim %d", i+1)
		res, err := rawClaim(url, token, inc, uuid.NewString())
		if !wireStatusIs(res, err, http.StatusOK) {
			t.Fatalf("%s: %s", label, wireSummary(res, err))
		}
		l := decodeWire[wireClaimResponse](t, res, label)
		if l.TaskID == uuid.Nil || l.AttemptNo != 1 || l.Epoch != 1 ||
			l.TaskStatus != "leased" || l.Token == "" {
			t.Fatalf("%s lease = (task=%s attempt_no=%d epoch=%d status=%s token_set=%t)",
				label, l.TaskID, l.AttemptNo, l.Epoch, l.TaskStatus, l.Token != "")
		}
		if claimed[l.TaskID] {
			t.Fatalf("%s: task %s was claimed twice", label, l.TaskID)
		}
		claimed[l.TaskID] = true
		leases[i] = l
	}
	requireCounts(t, db, 8, 8, 8, 16, 8, "after 8 claims")
	requireQuota(t, db, "global", 10, 8, "after 8 claims")
	requireQuota(t, db, "provider:codex", 10, 8, "after 8 claims")
	verifyQuotaInvariants(t, db)

	// Lowering limits below in_use is allowed by design.
	db.SetQuotaLimit(t, "global", 5)
	db.SetQuotaLimit(t, "provider:codex", 5)
	requireQuota(t, db, "global", 5, 8, "after limit reduction")
	requireQuota(t, db, "provider:codex", 5, 8, "after limit reduction")
	verifyQuotaInvariants(t, db)

	heartbeatAndStart := func(lease wireClaimResponse, label string) {
		t.Helper()
		hbRes, hbErr := rawHeartbeatFor(url, token, inc, lease)
		if !wireStatusIs(hbRes, hbErr, http.StatusOK) {
			t.Fatalf("%s heartbeat: %s", label, wireSummary(hbRes, hbErr))
		}
		stRes, stErr := rawStartFor(url, token, inc, lease)
		if !wireStatusIs(stRes, stErr, http.StatusOK) {
			t.Fatalf("%s start: %s", label, wireSummary(stRes, stErr))
		}
	}
	completeSucceeded := func(lease wireClaimResponse, label string) {
		t.Helper()
		coRes, coErr := rawCompleteFor(url, token, inc, lease, "succeeded", "", "")
		if !wireStatusIs(coRes, coErr, http.StatusOK) {
			t.Fatalf("%s complete: %s", label, wireSummary(coRes, coErr))
		}
		env := decodeWire[fakedaemon.CompletionEnvelope](t, coRes, label)
		if env.CommittedTaskStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" ||
			env.AttemptStatus != "succeeded" {
			t.Fatalf("%s envelope = (committed=%s attempt=%s current=%s)",
				label, env.CommittedTaskStatus, env.AttemptStatus, env.CurrentTaskStatus)
		}
		requireTaskStatus(t, db, lease.TaskID, "succeeded", label)
	}

	// Existing lease 0 keeps working under the reduced limit.
	heartbeatAndStart(leases[0], "lease 0")
	completeSucceeded(leases[0], "lease 0")
	requireCounts(t, db, 8, 8, 7, 14, 10, "after lease 0 completes")
	requireQuota(t, db, "global", 5, 7, "after lease 0 completes")
	requireQuota(t, db, "provider:codex", 5, 7, "after lease 0 completes")
	verifyQuotaInvariants(t, db)

	// New Claim while in_use(7) >= limit(5) returns 204 with no side effects.
	noRes, noErr := rawClaim(url, token, inc, uuid.NewString())
	if !wireStatusIs(noRes, noErr, http.StatusNoContent) {
		t.Fatalf("claim above limit: %s, want 204", wireSummary(noRes, noErr))
	}
	requireCounts(t, db, 8, 8, 7, 14, 10, "after rejected claim above limit")
	requireQuota(t, db, "global", 5, 7, "after rejected claim above limit")
	requireQuota(t, db, "provider:codex", 5, 7, "after rejected claim above limit")
	verifyQuotaInvariants(t, db)

	// Existing lease 1 also keeps working.
	heartbeatAndStart(leases[1], "lease 1")
	completeSucceeded(leases[1], "lease 1")
	requireCounts(t, db, 8, 8, 6, 12, 12, "after lease 1 completes")
	requireQuota(t, db, "global", 5, 6, "after lease 1 completes")
	requireQuota(t, db, "provider:codex", 5, 6, "after lease 1 completes")
	verifyQuotaInvariants(t, db)

	// Reclaiming lease 2 reduces in_use to the reduced limit (5).
	expireLeaseNow(t, db, leases[2].TaskID)
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 || rec.Requeued != 0 {
		t.Fatalf("reconcile lease 2 = (expired=%d requeued=%d), want (1, 0)",
			rec.ExpiredLeases, rec.Requeued)
	}
	retryRow := requireTaskStatus(t, db, leases[2].TaskID, "retry_wait", "lease 2 reclaimed task")
	if retryRow.CurrentAttemptID.Valid ||
		!retryRow.ErrorCode.Valid || retryRow.ErrorCode.String != "lease_expired" {
		t.Fatalf("lease 2 reclaimed task = (current_set=%t error_code=%q), want (NULL, lease_expired)",
			retryRow.CurrentAttemptID.Valid, retryRow.ErrorCode.String)
	}
	att2 := getAttemptRow(t, db, leases[2].AttemptID)
	if att2.Status != "lease_expired" ||
		!att2.ErrorCode.Valid || att2.ErrorCode.String != "lease_expired" ||
		!att2.CommittedTaskStatus.Valid || att2.CommittedTaskStatus.String != "retry_wait" ||
		len(att2.ResultFingerprint) != 0 {
		t.Fatalf("lease 2 reclaimed attempt = (status=%s error=%q committed=%q fingerprint_len=%d)",
			att2.Status, att2.ErrorCode.String, att2.CommittedTaskStatus.String, len(att2.ResultFingerprint))
	}
	requireNoLease(t, db, leases[2].TaskID, "lease 2 reclaimed")
	requireCounts(t, db, 8, 8, 5, 10, 13, "after lease 2 reclaimed")
	requireQuota(t, db, "global", 5, 5, "after lease 2 reclaimed")
	requireQuota(t, db, "provider:codex", 5, 5, "after lease 2 reclaimed")
	verifyQuotaInvariants(t, db)

	// Still at in_use=5 == limit=5: another Claim is 204.
	noRes, noErr = rawClaim(url, token, inc, uuid.NewString())
	if !wireStatusIs(noRes, noErr, http.StatusNoContent) {
		t.Fatalf("claim at limit: %s, want 204", wireSummary(noRes, noErr))
	}
	requireCounts(t, db, 8, 8, 5, 10, 13, "after rejected claim at limit")
	verifyQuotaInvariants(t, db)

	// Lease 3 completes, bringing in_use to 4 < limit 5.
	heartbeatAndStart(leases[3], "lease 3")
	completeSucceeded(leases[3], "lease 3")
	requireCounts(t, db, 8, 8, 4, 8, 15, "after lease 3 completes")
	requireQuota(t, db, "global", 5, 4, "after lease 3 completes")
	requireQuota(t, db, "provider:codex", 5, 4, "after lease 3 completes")
	verifyQuotaInvariants(t, db)

	// Below the reduced limit a new Claim succeeds again.
	okRes, okErr := rawClaim(url, token, inc, uuid.NewString())
	if !wireStatusIs(okRes, okErr, http.StatusOK) {
		t.Fatalf("claim below limit: %s, want 200", wireSummary(okRes, okErr))
	}
	newLease := decodeWire[wireClaimResponse](t, okRes, "claim below limit")
	if newLease.TaskID == uuid.Nil || claimed[newLease.TaskID] ||
		newLease.AttemptNo != 1 || newLease.Epoch != 1 ||
		newLease.TaskStatus != "leased" || newLease.Token == "" {
		t.Fatalf("claim below limit lease = (task=%s already_claimed=%t attempt_no=%d epoch=%d status=%s token_set=%t)",
			newLease.TaskID, claimed[newLease.TaskID], newLease.AttemptNo, newLease.Epoch,
			newLease.TaskStatus, newLease.Token != "")
	}
	newTaskRow := requireTaskStatus(t, db, newLease.TaskID, "leased", "new claim task")
	if !newTaskRow.CurrentAttemptID.Valid || newTaskRow.CurrentAttemptID.UUID != newLease.AttemptID ||
		newTaskRow.FencingEpoch != 1 {
		t.Fatalf("new claim task row = (current_set=%t fencing_epoch=%d), want (attempt %s, 1)",
			newTaskRow.CurrentAttemptID.Valid, newTaskRow.FencingEpoch, newLease.AttemptID)
	}
	requireCounts(t, db, 9, 9, 5, 10, 16, "after claim below limit")
	requireQuota(t, db, "global", 5, 5, "after claim below limit")
	requireQuota(t, db, "provider:codex", 5, 5, "after claim below limit")
	verifyQuotaInvariants(t, db)

	// Back at in_use=5 == limit=5: the next Claim is 204 again.
	noRes, noErr = rawClaim(url, token, inc, uuid.NewString())
	if !wireStatusIs(noRes, noErr, http.StatusNoContent) {
		t.Fatalf("claim after refill: %s, want 204", wireSummary(noRes, noErr))
	}
	requireCounts(t, db, 9, 9, 5, 10, 16, "after rejected claim after refill")
	requireQuota(t, db, "global", 5, 5, "after rejected claim after refill")
	requireQuota(t, db, "provider:codex", 5, 5, "after rejected claim after refill")
	finalTask := getTaskRow(t, db, newLease.TaskID)
	reductionOK := finalTask.Status == "leased" && finalTask.CurrentAttemptID.Valid &&
		finalTask.CurrentAttemptID.UUID == newLease.AttemptID &&
		countAttempts(t, db) == 9 && countClaimRequests(t, db) == 9 &&
		countLeases(t, db) == 5 && countReservations(t, db) == 10 &&
		countEvents(t, db) == 16 &&
		quotaInUse(t, db, "global") == 5 && quotaInUse(t, db, "provider:codex") == 5
	c.Assert("RH-028 quota reduction lifecycle", reductionOK,
		fmt.Sprintf("task=%s attempts=%d claims=%d leases=%d reservations=%d events=%d global=%d provider:codex=%d",
			finalTask.Status, countAttempts(t, db), countClaimRequests(t, db), countLeases(t, db),
			countReservations(t, db), countEvents(t, db),
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex")), "RH-028")
	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "8.27 final")
}
