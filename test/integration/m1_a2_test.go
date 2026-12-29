package integration

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/testkit/cluster"
	"github.com/emmansun/execyra/internal/testkit/compete"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// --- Helpers for the RH-M1-018/019 scenarios ---

func countClaimRequestsForTask(t *testing.T, db *pg.DB, taskID uuid.UUID) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM claim_requests WHERE task_id = $1`, taskID)
}

func requirePayloadKeysAbsent(t *testing.T, payload map[string]any, keys []string, label string) {
	t.Helper()
	for _, key := range keys {
		if payloadHasKey(payload, key) {
			t.Errorf("%s: payload unexpectedly carries key %q", label, key)
		}
	}
}

var taskLevelCancelAbsentKeys = []string{
	"attempt_id", "attempt_no", "daemon_id", "attempt_status",
	"outcome", "termination_result", "termination_confirmed", "execution_cleanup_status",
}

// 8.15 RH-M1-018: Cancel and Claim racing on a queued task never bypass the
// cancel. If Cancel commits first the task goes straight to cancelled and is
// never leased/running; if Claim commits first the task enters cancelling and
// Start returns 409 CANCELLATION_REQUESTED. Cancelling a retry_wait task
// cancels directly with 200 and is never requeued.
func TestRH_M1_018_CancelVsClaimNoBypass(t *testing.T) {
	c := compete.StartCase(t, "RH-018")

	// --- Part A: multi-process Cancel vs Claim race on queued tasks ---
	db := pg.NewMigrated(t)
	cl := cluster.StartCluster(t, db, 2, cluster.WithQuotas(map[string]int{
		"global":         100000,
		"provider:codex": 100000,
	}))
	urls := cl.URLs()
	inc := uuid.New()
	regRes, regErr := rawRegister(urls[0], pg.DefaultDaemonToken, inc)
	if !wireStatusIs(regRes, regErr, http.StatusOK) {
		t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
	}

	barrier := compete.NewBarrier(2)
	claimWins, cancelWins := 0, 0
	for round := 0; round < c.Rounds(); round++ {
		label := fmt.Sprintf("round %d", round+1)
		snap := createTaskWith(t, urls[0], map[string]any{"max_attempts": 3})
		taskID := snap.ID

		type opResult struct {
			res *wireResult
			err error
		}
		var claimOut, cancelOut opResult
		ctx, stop := context.WithTimeout(context.Background(), 60*time.Second)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				claimOut.err = werr
				return
			}
			claimOut.res, claimOut.err = rawClaim(urls[round%2], pg.DefaultDaemonToken, inc, uuid.NewString())
		}()
		go func() {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				cancelOut.err = werr
				return
			}
			cancelOut.res, cancelOut.err = rawDo(urls[(round+1)%2], http.MethodPost,
				"/v1/tasks/"+taskID.String()+"/cancel", pg.DefaultManagementToken, nil, nil)
		}()
		wg.Wait()
		stop()

		noTransport := claimOut.err == nil && cancelOut.err == nil
		no5xx := noTransport &&
			claimOut.res.Status < http.StatusInternalServerError &&
			cancelOut.res.Status < http.StatusInternalServerError
		c.Assert(label+" no transport/5xx error", no5xx,
			wireSummary(claimOut.res, claimOut.err)+" / "+wireSummary(cancelOut.res, cancelOut.err), "RH-018")
		if !noTransport || !no5xx {
			t.Fatalf("%s: transport error or 5xx: %s / %s",
				label, wireSummary(claimOut.res, claimOut.err), wireSummary(cancelOut.res, cancelOut.err))
		}

		switch {
		case claimOut.res.Status == http.StatusOK && cancelOut.res.Status == http.StatusAccepted:
			claimWins++
			lease := decodeWire[wireClaimResponse](t, claimOut.res, label+" claim")
			if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 ||
				lease.TaskStatus != "leased" || lease.CancelRequested || lease.Token == "" {
				t.Fatalf("%s: claim lease = (task=%s attempt_no=%d epoch=%d status=%s cancel=%t token_set=%t)",
					label, lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus,
					lease.CancelRequested, lease.Token != "")
			}
			cancelSnap := decodeWire[taskSnapshotWire](t, cancelOut.res, label+" cancel snapshot")
			if cancelSnap.Status != "cancelling" || cancelSnap.CancelRequestedAt == nil ||
				cancelSnap.CurrentAttempt == nil || cancelSnap.CurrentAttempt.ID != lease.AttemptID ||
				cancelSnap.CurrentAttempt.Status != "leased" ||
				cancelSnap.Lease == nil || cancelSnap.Lease.Epoch != 1 {
				t.Fatalf("%s: cancel snapshot status=%s cancel_at_set=%t current_set=%t lease_set=%t",
					label, cancelSnap.Status, cancelSnap.CancelRequestedAt != nil,
					cancelSnap.CurrentAttempt != nil, cancelSnap.Lease != nil)
			}
			taskRow := requireTaskStatus(t, db, taskID, "cancelling", label+" claim-wins")
			if !taskRow.CurrentAttemptID.Valid || taskRow.CurrentAttemptID.UUID != lease.AttemptID ||
				taskRow.FencingEpoch != 1 || !taskRow.CancelRequestedAt.Valid {
				t.Fatalf("%s: cancelling task row = (current_set=%t fencing_epoch=%d cancel_at_set=%t)",
					label, taskRow.CurrentAttemptID.Valid, taskRow.FencingEpoch, taskRow.CancelRequestedAt.Valid)
			}
			leaseRow, ok := getLeaseRow(t, db, taskID)
			if !ok || leaseRow.OwnerDaemonID != pg.DefaultDaemonID || leaseRow.Epoch != 1 ||
				leaseRow.AttemptID != lease.AttemptID {
				t.Fatalf("%s: lease row mismatch (found=%t owner=%s epoch=%d)",
					label, ok, leaseRow.OwnerDaemonID, leaseRow.Epoch)
			}
			att0 := getAttemptRow(t, db, lease.AttemptID)
			if att0.Status != "leased" || att0.StartedAt.Valid || att0.FinishedAt.Valid {
				t.Fatalf("%s: leased attempt row status=%s started_set=%t finished_set=%t",
					label, att0.Status, att0.StartedAt.Valid, att0.FinishedAt.Valid)
			}
			if n := countAttemptsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: attempts for task = %d, want 1", label, n)
			}
			if n := countClaimRequestsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: claim_requests for task = %d, want 1", label, n)
			}
			if n := countReservationsForAttempt(t, db, lease.AttemptID); n != 2 {
				t.Fatalf("%s: quota_reservations for attempt = %d, want 2", label, n)
			}
			evs := listEventsOK(t, urls[0], taskID, "")
			requireEventKinds(t, evs, []events.Kind{
				events.KindTaskCreated,
				events.KindTaskLeased,
				events.KindTaskCancelRequested,
			}, label+" claim-wins events")
			requireEventSeqContiguous(t, evs, "", label+" claim-wins events")
			requireAllEventsValid(t, evs, taskID, label+" claim-wins events")

			// Start on a cancelling task is rejected and writes nothing.
			baseTask := getTaskRow(t, db, taskID)
			baseAttempt := getAttemptRow(t, db, lease.AttemptID)
			baseLease := leaseRow
			startRes, serr := rawStartFor(urls[round%2], pg.DefaultDaemonToken, inc, lease)
			if serr != nil {
				t.Fatalf("%s: start transport error: %v", label, serr)
			}
			requireError(t, startRes, http.StatusConflict, "CANCELLATION_REQUESTED", label+" start on cancelling task")
			requireNullDetails(t, startRes, label+" start 409 details")
			requireOwnedRowsEqual(t, db, taskID, lease.AttemptID, baseTask, baseAttempt, baseLease,
				label+" after rejected start")
			if n := countEventsForTask(t, db, taskID); n != 3 {
				t.Fatalf("%s: events after rejected start = %d, want 3", label, n)
			}
			if n := countReservationsForAttempt(t, db, lease.AttemptID); n != 2 {
				t.Fatalf("%s: reservations after rejected start = %d, want 2", label, n)
			}

			// Confirm cancellation with graceful termination; the task must
			// become cancelled (never succeeded/running).
			compRes, cerr := rawCompleteFor(urls[round%2], pg.DefaultDaemonToken, inc, lease,
				"failed", "cancelled", "graceful")
			if !wireStatusIs(compRes, cerr, http.StatusOK) {
				t.Fatalf("%s: cancelling complete: %s", label, wireSummary(compRes, cerr))
			}
			env := decodeWire[fakedaemon.CompletionEnvelope](t, compRes, label+" cancelling complete")
			if env.AttemptID != lease.AttemptID.String() || !env.CompletionAccepted || env.IdempotentReplay ||
				env.CommittedOutcome != "failed" || env.CommittedTaskStatus != "cancelled" ||
				env.AttemptStatus != "cancelled" || env.ErrorCode != "" ||
				env.TerminationResult != "graceful" || !env.TerminationConfirmed ||
				env.ExecutionCleanupStatus != "confirmed" || len(env.ResultFingerprint) == 0 ||
				env.FinishedAt.IsZero() || env.CurrentTaskStatus != "cancelled" {
				t.Fatalf("%s: cancelled envelope = (committed=%s attempt=%s outcome=%s term=%s confirmed=%t cleanup=%s current=%s)",
					label, env.CommittedTaskStatus, env.AttemptStatus, env.CommittedOutcome,
					env.TerminationResult, env.TerminationConfirmed, env.ExecutionCleanupStatus, env.CurrentTaskStatus)
			}
			finalTask := requireTaskStatus(t, db, taskID, "cancelled", label+" cancelled task")
			if finalTask.CurrentAttemptID.Valid || finalTask.ErrorCode.Valid || !finalTask.CancelRequestedAt.Valid {
				t.Fatalf("%s: cancelled task row = (current_set=%t error_set=%t cancel_at_set=%t)",
					label, finalTask.CurrentAttemptID.Valid, finalTask.ErrorCode.Valid,
					finalTask.CancelRequestedAt.Valid)
			}
			att := getAttemptRow(t, db, lease.AttemptID)
			if att.Status != "cancelled" || !att.TerminationResult.Valid || att.TerminationResult.String != "graceful" ||
				!att.TerminationConfirmed || att.ExecutionCleanupStatus != "confirmed" ||
				!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "cancelled" ||
				att.StartedAt.Valid || !bytes.Equal(att.ResultFingerprint, env.ResultFingerprint) ||
				len(att.ResultFingerprint) == 0 {
				t.Fatalf("%s: cancelled attempt row = (status=%s termination=%s confirmed=%t cleanup=%s committed=%s started_set=%t)",
					label, att.Status, att.TerminationResult.String, att.TerminationConfirmed,
					att.ExecutionCleanupStatus, att.CommittedTaskStatus.String, att.StartedAt.Valid)
			}
			if countLeases(t, db) != 0 || countReservationsForAttempt(t, db, lease.AttemptID) != 0 {
				t.Fatalf("%s: leases=%d reservations=%d after cancelled, want 0/0",
					label, countLeases(t, db), countReservationsForAttempt(t, db, lease.AttemptID))
			}
			if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
				t.Fatalf("%s: quota in_use = (%d,%d), want (0,0)",
					label, quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
			}
			evs2 := listEventsOK(t, urls[0], taskID, "")
			requireEventKinds(t, evs2, []events.Kind{
				events.KindTaskCreated,
				events.KindTaskLeased,
				events.KindTaskCancelRequested,
				events.KindTaskCancelled,
			}, label+" claim-wins final events")
			requireEventSeqContiguous(t, evs2, "", label+" claim-wins final events")
			requireAllEventsValid(t, evs2, taskID, label+" claim-wins final events")
			if countEventKind(evs2, events.KindTaskStarted) != 0 || countEventKind(evs2, events.KindTaskSucceeded) != 0 {
				t.Fatalf("%s: claim-wins cancel produced unexpected started/succeeded events", label)
			}
			cancelEv := evs2[3]
			if cancelEv.AttemptID == nil || *cancelEv.AttemptID != lease.AttemptID {
				t.Fatalf("%s: task.cancelled attempt_id does not match the cancelled attempt", label)
			}
			cp := parseEventPayload(t, cancelEv)
			if v, _ := payloadString(cp, "from_status"); v != "cancelling" {
				t.Fatalf("%s: task.cancelled from_status = %q, want cancelling", label, v)
			}
			if v, _ := payloadString(cp, "to_status"); v != "cancelled" {
				t.Fatalf("%s: task.cancelled to_status = %q, want cancelled", label, v)
			}
			if v, _ := payloadString(cp, "attempt_status"); v != "cancelled" {
				t.Fatalf("%s: task.cancelled attempt_status = %q, want cancelled", label, v)
			}
			if v, _ := payloadString(cp, "termination_result"); v != "graceful" {
				t.Fatalf("%s: task.cancelled termination_result = %q, want graceful", label, v)
			}
			if v, ok := payloadBool(cp, "termination_confirmed"); !ok || !v {
				t.Fatalf("%s: task.cancelled termination_confirmed = %v, want true", label, v)
			}
			if v, _ := payloadString(cp, "execution_cleanup_status"); v != "confirmed" {
				t.Fatalf("%s: task.cancelled execution_cleanup_status = %q, want confirmed", label, v)
			}
			finalTaskRow := getTaskRow(t, db, taskID)
			finalEvents := listEventsOK(t, urls[0], taskID, "")
			claimWinsOK := finalTaskRow.Status == "cancelled" && !finalTaskRow.CurrentAttemptID.Valid &&
				finalTaskRow.CancelRequestedAt.Valid &&
				att.Status == "cancelled" && att.TerminationConfirmed &&
				att.TerminationResult.Valid && att.TerminationResult.String == "graceful" &&
				att.ExecutionCleanupStatus == "confirmed" && !att.StartedAt.Valid &&
				countEventKind(finalEvents, events.KindTaskCancelled) == 1 &&
				countEventKind(finalEvents, events.KindTaskStarted) == 0 &&
				countEventKind(finalEvents, events.KindTaskSucceeded) == 0 &&
				countLeases(t, db) == 0 && countReservationsForAttempt(t, db, lease.AttemptID) == 0
			c.Assert(label+" claim-wins cancel path", claimWinsOK,
				fmt.Sprintf("task=%s attempt=%s termination=%s confirmed=%t started_events=%d cancelled_events=%d leases=%d",
					finalTaskRow.Status, att.Status, att.TerminationResult.String, att.TerminationConfirmed,
					countEventKind(finalEvents, events.KindTaskStarted),
					countEventKind(finalEvents, events.KindTaskCancelled), countLeases(t, db)), "RH-018")

		case claimOut.res.Status == http.StatusNoContent && cancelOut.res.Status == http.StatusOK:
			cancelWins++
			cancelSnap := decodeWire[taskSnapshotWire](t, cancelOut.res, label+" cancel snapshot")
			if cancelSnap.Status != "cancelled" || cancelSnap.CurrentAttempt != nil ||
				cancelSnap.Lease != nil || cancelSnap.CancelRequestedAt != nil ||
				cancelSnap.LatestAttempt != nil {
				t.Fatalf("%s: cancel-wins snapshot status=%s current_set=%t lease_set=%t cancel_at_set=%t latest_set=%t",
					label, cancelSnap.Status, cancelSnap.CurrentAttempt != nil, cancelSnap.Lease != nil,
					cancelSnap.CancelRequestedAt != nil, cancelSnap.LatestAttempt != nil)
			}
			taskRow := requireTaskStatus(t, db, taskID, "cancelled", label+" cancel-wins")
			if taskRow.CurrentAttemptID.Valid || taskRow.CancelRequestedAt.Valid {
				t.Fatalf("%s: cancel-wins task row = (current_set=%t cancel_at_set=%t)",
					label, taskRow.CurrentAttemptID.Valid, taskRow.CancelRequestedAt.Valid)
			}
			if n := countAttemptsForTask(t, db, taskID); n != 0 {
				t.Fatalf("%s: cancel-wins task has %d attempts, want 0", label, n)
			}
			if n := countClaimRequestsForTask(t, db, taskID); n != 0 {
				t.Fatalf("%s: cancel-wins task has %d claim_requests, want 0", label, n)
			}
			if countLeases(t, db) != 0 || countReservations(t, db) != 0 {
				t.Fatalf("%s: leases=%d reservations=%d, want 0/0", label, countLeases(t, db), countReservations(t, db))
			}
			if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
				t.Fatalf("%s: quota in_use = (%d,%d), want (0,0)",
					label, quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
			}
			evs := listEventsOK(t, urls[0], taskID, "")
			requireEventKinds(t, evs, []events.Kind{
				events.KindTaskCreated,
				events.KindTaskCancelled,
			}, label+" cancel-wins events")
			requireEventSeqContiguous(t, evs, "", label+" cancel-wins events")
			requireAllEventsValid(t, evs, taskID, label+" cancel-wins events")
			cancelEv := evs[1]
			if cancelEv.AttemptID != nil {
				t.Fatalf("%s: direct cancel event carries attempt_id, want NULL", label)
			}
			cp := parseEventPayload(t, cancelEv)
			if v, _ := payloadString(cp, "from_status"); v != "queued" {
				t.Fatalf("%s: task.cancelled from_status = %q, want queued", label, v)
			}
			if v, _ := payloadString(cp, "to_status"); v != "cancelled" {
				t.Fatalf("%s: task.cancelled to_status = %q, want cancelled", label, v)
			}
			requirePayloadKeysAbsent(t, cp, taskLevelCancelAbsentKeys, label+" cancel-wins payload")
			finalTaskRow := getTaskRow(t, db, taskID)
			finalEvents := listEventsOK(t, urls[0], taskID, "")
			cancelWinsOK := finalTaskRow.Status == "cancelled" && !finalTaskRow.CurrentAttemptID.Valid &&
				!finalTaskRow.CancelRequestedAt.Valid &&
				countAttemptsForTask(t, db, taskID) == 0 && countClaimRequestsForTask(t, db, taskID) == 0 &&
				countLeases(t, db) == 0 && countReservations(t, db) == 0 &&
				countEventKind(finalEvents, events.KindTaskCancelled) == 1 &&
				countEventKind(finalEvents, events.KindTaskLeased) == 0 &&
				countEventKind(finalEvents, events.KindTaskStarted) == 0
			c.Assert(label+" cancel-wins direct path", cancelWinsOK,
				fmt.Sprintf("task=%s attempts=%d leased_events=%d started_events=%d cancelled_events=%d leases=%d",
					finalTaskRow.Status, countAttemptsForTask(t, db, taskID),
					countEventKind(finalEvents, events.KindTaskLeased),
					countEventKind(finalEvents, events.KindTaskStarted),
					countEventKind(finalEvents, events.KindTaskCancelled), countLeases(t, db)), "RH-018")

		default:
			c.Assert(label+" legal outcome pair", false,
				wireSummary(claimOut.res, claimOut.err)+" / "+wireSummary(cancelOut.res, cancelOut.err), "RH-018")
			t.Fatalf("%s: illegal race outcome: claim=%s cancel=%s",
				label, wireSummary(claimOut.res, claimOut.err), wireSummary(cancelOut.res, cancelOut.err))
		}

		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, label)
	}
	c.Assert("all rounds exercised", claimWins+cancelWins == c.Rounds(),
		fmt.Sprintf("claim_wins=%d cancel_wins=%d rounds=%d", claimWins, cancelWins, c.Rounds()), "RH-018")
	if n := lockWaitCount(t, db); n != 0 {
		t.Fatalf("lock waiters after Part A = %d, want 0", n)
	}

	// --- Part B: retry_wait task cancels directly (200) and never requeues ---
	dbB, apiB := startTestAPI(t, pgapi.APIConfig{LeaseTTL: 60 * time.Second})
	snapB := createTaskWith(t, apiB.URL, map[string]any{"max_attempts": 3})
	taskB := snapB.ID
	fd := newFakeDaemon(t, apiB.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")
	leaseB := claimOK(t, fd, "claim retry_wait task")
	if leaseB.TaskID != taskB || leaseB.AttemptNo != 1 || leaseB.Epoch != 1 {
		t.Fatalf("retry_wait task lease = (task=%s attempt_no=%d epoch=%d), want (task,1,1)",
			leaseB.TaskID, leaseB.AttemptNo, leaseB.Epoch)
	}
	startOK(t, fd, "start retry_wait task")
	envB := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "failed", ErrorCode: "timeout"},
		"complete failed timeout")
	if envB.CommittedTaskStatus != "retry_wait" || envB.AttemptStatus != "failed" ||
		envB.CurrentTaskStatus != "retry_wait" || envB.ErrorCode != "timeout" {
		t.Fatalf("retry_wait envelope = (committed=%s attempt=%s current=%s error=%s)",
			envB.CommittedTaskStatus, envB.AttemptStatus, envB.CurrentTaskStatus, envB.ErrorCode)
	}
	retryTask := requireTaskStatus(t, dbB, taskB, "retry_wait", "after failed timeout")
	if retryTask.CurrentAttemptID.Valid || !retryTask.ErrorCode.Valid || retryTask.ErrorCode.String != "timeout" {
		t.Fatalf("retry_wait task row = (current_set=%t error=%q)",
			retryTask.CurrentAttemptID.Valid, retryTask.ErrorCode.String)
	}
	attB := getAttemptRow(t, dbB, leaseB.AttemptID)
	if attB.Status != "failed" || !attB.ErrorCode.Valid || attB.ErrorCode.String != "timeout" ||
		len(attB.ResultFingerprint) == 0 || !attB.TerminationConfirmed ||
		attB.ExecutionCleanupStatus != "confirmed" || !attB.CommittedTaskStatus.Valid ||
		attB.CommittedTaskStatus.String != "retry_wait" {
		t.Fatalf("retry_wait attempt row = (status=%s error=%q fingerprint=%d confirmed=%t cleanup=%s committed=%s)",
			attB.Status, attB.ErrorCode.String, len(attB.ResultFingerprint), attB.TerminationConfirmed,
			attB.ExecutionCleanupStatus, attB.CommittedTaskStatus.String)
	}
	if countLeases(t, dbB) != 0 || countReservations(t, dbB) != 0 {
		t.Fatalf("after failed timeout leases=%d reservations=%d, want 0/0",
			countLeases(t, dbB), countReservations(t, dbB))
	}
	requireInUse(t, dbB, "global", 0, "after failed timeout")
	requireInUse(t, dbB, "provider:codex", 0, "after failed timeout")
	evsB := listEventsOK(t, apiB.URL, taskB, "")
	requireEventKinds(t, evsB, []events.Kind{
		events.KindTaskCreated,
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskRetryScheduled,
	}, "retry_wait events")
	requireEventSeqContiguous(t, evsB, "", "retry_wait events")
	requireAllEventsValid(t, evsB, taskB, "retry_wait events")

	// Cancel a retry_wait task: direct 200 cancelled, history preserved.
	cancelRes := cancelTaskRes(t, apiB.URL, taskB)
	requireStatus(t, cancelRes, http.StatusOK, "cancel retry_wait task")
	cancelSnap := decodeWire[taskSnapshotWire](t, cancelRes, "cancel retry_wait snapshot")
	if cancelSnap.Status != "cancelled" || cancelSnap.CurrentAttempt != nil || cancelSnap.Lease != nil ||
		cancelSnap.CancelRequestedAt != nil || cancelSnap.LatestAttempt == nil ||
		cancelSnap.LatestAttempt.AttemptNo != 1 || cancelSnap.LatestAttempt.Status != "failed" ||
		cancelSnap.LatestAttempt.ErrorCode == nil || *cancelSnap.LatestAttempt.ErrorCode != "timeout" {
		t.Fatalf("cancel retry_wait snapshot status=%s current_set=%t lease_set=%t cancel_at_set=%t latest=%+v",
			cancelSnap.Status, cancelSnap.CurrentAttempt != nil, cancelSnap.Lease != nil,
			cancelSnap.CancelRequestedAt != nil, cancelSnap.LatestAttempt)
	}
	cancelledTask := requireTaskStatus(t, dbB, taskB, "cancelled", "direct cancel retry_wait")
	if cancelledTask.CurrentAttemptID.Valid || cancelledTask.CancelRequestedAt.Valid {
		t.Fatalf("direct cancel task row = (current_set=%t cancel_at_set=%t)",
			cancelledTask.CurrentAttemptID.Valid, cancelledTask.CancelRequestedAt.Valid)
	}
	requireAttemptRowEqual(t, getAttemptRow(t, dbB, leaseB.AttemptID), attB,
		"attempt preserved after direct cancel")
	if countLeases(t, dbB) != 0 || countReservations(t, dbB) != 0 {
		t.Fatalf("after direct cancel leases=%d reservations=%d, want 0/0",
			countLeases(t, dbB), countReservations(t, dbB))
	}
	requireInUse(t, dbB, "global", 0, "after direct cancel")
	requireInUse(t, dbB, "provider:codex", 0, "after direct cancel")
	evsC := listEventsOK(t, apiB.URL, taskB, "")
	requireEventKinds(t, evsC, []events.Kind{
		events.KindTaskCreated,
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskRetryScheduled,
		events.KindTaskCancelled,
	}, "direct cancel events")
	requireEventSeqContiguous(t, evsC, "", "direct cancel events")
	requireAllEventsValid(t, evsC, taskB, "direct cancel events")
	cancelEv := evsC[4]
	if cancelEv.AttemptID != nil {
		t.Fatalf("direct cancel event carries attempt_id, want NULL")
	}
	cp := parseEventPayload(t, cancelEv)
	if v, _ := payloadString(cp, "from_status"); v != "retry_wait" {
		t.Fatalf("direct cancel from_status = %q, want retry_wait", v)
	}
	if v, _ := payloadString(cp, "to_status"); v != "cancelled" {
		t.Fatalf("direct cancel to_status = %q, want cancelled", v)
	}
	requirePayloadKeysAbsent(t, cp, taskLevelCancelAbsentKeys, "direct cancel payload")

	// A second cancel on a terminal task is an idempotent 200 no-op.
	baseTaskB := getTaskRow(t, dbB, taskB)
	cancelRes2 := cancelTaskRes(t, apiB.URL, taskB)
	requireStatus(t, cancelRes2, http.StatusOK, "second cancel retry_wait task")
	cancelSnap2 := decodeWire[taskSnapshotWire](t, cancelRes2, "second cancel snapshot")
	if cancelSnap2.Version != cancelSnap.Version || cancelSnap2.Status != "cancelled" {
		t.Fatalf("second cancel snapshot = (version=%d/%d status=%s), want unchanged cancelled",
			cancelSnap2.Version, cancelSnap.Version, cancelSnap2.Status)
	}
	requireTaskRowEqual(t, getTaskRow(t, dbB, taskB), baseTaskB, "second cancel task row")
	requireCounts(t, dbB, 1, 1, 0, 0, 5, "after second cancel")

	// Even with a due next_run_at the cancelled retry_wait task is never
	// requeued or claimable.
	if affected := dbExec(t, dbB,
		`UPDATE tasks SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1 AND status = 'cancelled'`,
		taskB); affected != 1 {
		t.Fatalf("backdate cancelled task next_run_at: affected %d rows, want 1", affected)
	}
	baseTaskB = getTaskRow(t, dbB, taskB)
	rec := reconcileOnce(t, apiB)
	if rec.ExpiredLeases != 0 || rec.Requeued != 0 {
		t.Fatalf("reconcile after direct cancel = (expired=%d requeued=%d), want (0,0)",
			rec.ExpiredLeases, rec.Requeued)
	}
	requireTaskRowEqual(t, getTaskRow(t, dbB, taskB), baseTaskB, "after reconcile direct cancel")
	if n := countEventsForTask(t, dbB, taskB); n != 5 {
		t.Fatalf("events after reconcile = %d, want 5", n)
	}
	requireDaemonNoContent(t, fd.Claim(), "claim after direct cancel")
	verifyQuotaInvariants(t, dbB)
	assertCurrentAttemptConsistency(t, dbB, "RH-018 part B")
}

// 8.16 RH-M1-019: transaction conflict classification. 40001/40P01 are retried
// up to 3 times inside the bounded retry loop and succeed with a single
// attempt; exhaustion returns 503 TX_CONFLICT_RETRY_EXHAUSTED and the same
// request_id later succeeds idempotently; injected unique violations on
// attempts(task_id, attempt_no) or events(task_id, task_seq) map to 500
// INTERNAL without blind retries and roll back the whole transaction.
func TestRH_M1_019_ClaimFaultInjection(t *testing.T) {
	c := compete.StartCase(t, "RH-019")
	c.Run(t, "claim_requests_40001_retried", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{})
		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
		inc := uuid.New()
		regRes, regErr := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
		}

		const faultName = "f_claim_req_40001"
		injectSequenceFault(t, db, sequenceFaultSpec{
			name: faultName, table: "claim_requests", code: "40001", failures: 2,
		})
		claimRes, cerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, uuid.NewString())
		if !wireStatusIs(claimRes, cerr, http.StatusOK) {
			t.Fatalf("claim after 40001 retries: %s", wireSummary(claimRes, cerr))
		}
		lease := decodeWire[wireClaimResponse](t, claimRes, "claim after 40001 retries")
		if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 ||
			lease.TaskStatus != "leased" || lease.Token == "" {
			t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d status=%s token_set=%t)",
				lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus, lease.Token != "")
		}
		if got := sequenceFaultCount(t, db, faultName); got != 3 {
			t.Fatalf("claim_requests inserts = %d, want 3 (initial + 2 retries)", got)
		}
		c.Assert("claim_requests 40001 retried within the bounded loop",
			sequenceFaultCount(t, db, faultName) == 3 && lease.TaskStatus == "leased" && lease.AttemptNo == 1,
			fmt.Sprintf("inserts=%d lease_status=%s attempt_no=%d", sequenceFaultCount(t, db, faultName), lease.TaskStatus, lease.AttemptNo), "RH-019")
		requireCounts(t, db, 1, 1, 1, 2, 1, "after 40001 retried claim")
		taskRow := requireTaskStatus(t, db, taskID, "leased", "after 40001 retried claim")
		if !taskRow.CurrentAttemptID.Valid || taskRow.CurrentAttemptID.UUID != lease.AttemptID ||
			taskRow.FencingEpoch != 1 {
			t.Fatalf("task row = (current_set=%t fencing_epoch=%d), want attempt %s epoch 1",
				taskRow.CurrentAttemptID.Valid, taskRow.FencingEpoch, lease.AttemptID)
		}
		requireQuota(t, db, "global", 10, 1, "after 40001 retried claim")
		requireQuota(t, db, "provider:codex", 10, 1, "after 40001 retried claim")
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "after 40001 retries")
	})

	c.Run(t, "claim_requests_40P01_retried", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{})
		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
		inc := uuid.New()
		regRes, regErr := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
		}

		const faultName = "f_claim_req_40p01"
		injectSequenceFault(t, db, sequenceFaultSpec{
			name: faultName, table: "claim_requests", code: "40P01", failures: 1,
		})
		claimRes, cerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, uuid.NewString())
		if !wireStatusIs(claimRes, cerr, http.StatusOK) {
			t.Fatalf("claim after 40P01 retry: %s", wireSummary(claimRes, cerr))
		}
		lease := decodeWire[wireClaimResponse](t, claimRes, "claim after 40P01 retry")
		if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 ||
			lease.TaskStatus != "leased" || lease.Token == "" {
			t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d status=%s token_set=%t)",
				lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus, lease.Token != "")
		}
		if got := sequenceFaultCount(t, db, faultName); got != 2 {
			t.Fatalf("claim_requests inserts = %d, want 2 (initial + 1 retry)", got)
		}
		c.Assert("claim_requests 40P01 retried within the bounded loop",
			sequenceFaultCount(t, db, faultName) == 2 && lease.TaskStatus == "leased" && lease.AttemptNo == 1,
			fmt.Sprintf("inserts=%d lease_status=%s attempt_no=%d", sequenceFaultCount(t, db, faultName), lease.TaskStatus, lease.AttemptNo), "RH-019")
		requireCounts(t, db, 1, 1, 1, 2, 1, "after 40P01 retried claim")
		taskRow := requireTaskStatus(t, db, taskID, "leased", "after 40P01 retried claim")
		if !taskRow.CurrentAttemptID.Valid || taskRow.CurrentAttemptID.UUID != lease.AttemptID ||
			taskRow.FencingEpoch != 1 {
			t.Fatalf("task row = (current_set=%t fencing_epoch=%d), want attempt %s epoch 1",
				taskRow.CurrentAttemptID.Valid, taskRow.FencingEpoch, lease.AttemptID)
		}
		requireQuota(t, db, "global", 10, 1, "after 40P01 retried claim")
		requireQuota(t, db, "provider:codex", 10, 1, "after 40P01 retried claim")
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "after 40P01 retry")
	})

	c.Run(t, "claim_requests_40001_exhausted", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{})
		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
		inc := uuid.New()
		regRes, regErr := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
		}

		const faultName = "f_claim_req_exhaust"
		injectSequenceFault(t, db, sequenceFaultSpec{
			name: faultName, table: "claim_requests", code: "40001", failures: 4,
		})
		reqID := uuid.NewString()
		failRes, cerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, reqID)
		if cerr != nil {
			t.Fatalf("exhausted claim transport error: %v", cerr)
		}
		env := requireError(t, failRes, http.StatusServiceUnavailable, "TX_CONFLICT_RETRY_EXHAUSTED",
			"claim with 40001 retry exhaustion")
		if env.Error.Message != "transaction conflict retry exhausted after 3 retries" {
			t.Fatalf("503 message = %q, want the bounded retry message", env.Error.Message)
		}
		requireNullDetails(t, failRes, "claim with 40001 retry exhaustion")
		if got := sequenceFaultCount(t, db, faultName); got != 4 {
			t.Fatalf("claim_requests inserts = %d, want 4 (initial + 3 retries)", got)
		}
		c.Assert("claim_requests 40001 exhaustion stops after 3 retries with 503",
			failRes.Status == http.StatusServiceUnavailable && sequenceFaultCount(t, db, faultName) == 4,
			fmt.Sprintf("status=%d inserts=%d", failRes.Status, sequenceFaultCount(t, db, faultName)), "RH-019")
		requireTaskUntouched(t, db, taskID, "queued", 0, 1, "after 503 exhaustion")
		requireQuota(t, db, "global", 10, 0, "after 503 exhaustion")
		requireQuota(t, db, "provider:codex", 10, 0, "after 503 exhaustion")
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "after 503 exhaustion")

		// The same request_id now succeeds (the failed attempts left no
		// claim_request row and the trigger stops firing once cleared).
		okRes, oerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, reqID)
		if !wireStatusIs(okRes, oerr, http.StatusOK) {
			t.Fatalf("claim after exhaustion cleared: %s", wireSummary(okRes, oerr))
		}
		lease := decodeWire[wireClaimResponse](t, okRes, "claim after exhaustion cleared")
		if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 ||
			lease.TaskStatus != "leased" || lease.Token == "" {
			t.Fatalf("lease after exhaustion = (task=%s attempt_no=%d epoch=%d status=%s token_set=%t)",
				lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus, lease.Token != "")
		}
		if got := sequenceFaultCount(t, db, faultName); got != 5 {
			t.Fatalf("claim_requests inserts after recovery = %d, want 5", got)
		}
		requireCounts(t, db, 1, 1, 1, 2, 1, "after exhausted-claim recovery")
		taskRow := requireTaskStatus(t, db, taskID, "leased", "after exhausted-claim recovery")
		if !taskRow.CurrentAttemptID.Valid || taskRow.CurrentAttemptID.UUID != lease.AttemptID ||
			taskRow.FencingEpoch != 1 {
			t.Fatalf("task row after recovery = (current_set=%t fencing_epoch=%d)",
				taskRow.CurrentAttemptID.Valid, taskRow.FencingEpoch)
		}
		requireQuota(t, db, "global", 10, 1, "after exhausted-claim recovery")
		requireQuota(t, db, "provider:codex", 10, 1, "after exhausted-claim recovery")
		baseTask := getTaskRow(t, db, taskID)

		// Replaying the same request_id afterwards is an idempotent 200 and
		// never inserts another claim_requests row.
		replayRes, rerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, reqID)
		if !wireStatusIs(replayRes, rerr, http.StatusOK) {
			t.Fatalf("replay after exhausted-claim recovery: %s", wireSummary(replayRes, rerr))
		}
		replayed := decodeWire[wireClaimResponse](t, replayRes, "replay after exhausted-claim recovery")
		if replayed.AttemptID != lease.AttemptID || replayed.Epoch != lease.Epoch ||
			!replayed.ExpiresAt.Equal(lease.ExpiresAt) || replayed.Token != lease.Token {
			t.Fatalf("replayed lease differs (attempt_equal=%t epoch=%d/%d expires_equal=%t token_equal=%t)",
				replayed.AttemptID == lease.AttemptID, replayed.Epoch, lease.Epoch,
				replayed.ExpiresAt.Equal(lease.ExpiresAt), replayed.Token == lease.Token)
		}
		if got := sequenceFaultCount(t, db, faultName); got != 5 {
			t.Fatalf("claim_requests inserts after replay = %d, want 5", got)
		}
		requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, "after exhausted-claim replay")
		requireCounts(t, db, 1, 1, 1, 2, 1, "after exhausted-claim replay")
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "after exhausted-claim replay")
	})

	c.Run(t, "attempts_unique_violation", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{})
		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
		inc := uuid.New()
		regRes, regErr := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
		}

		const faultName = "f_attempts_uq"
		injectSequenceFault(t, db, sequenceFaultSpec{
			name: faultName, table: "attempts", code: "23505",
			constraint: "attempts_task_id_attempt_no_key", failures: 1,
		})
		reqID := uuid.NewString()
		failRes, cerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, reqID)
		if cerr != nil {
			t.Fatalf("unique-violation claim transport error: %v", cerr)
		}
		env := requireError(t, failRes, http.StatusInternalServerError, "INTERNAL",
			"claim with attempts unique violation")
		if env.Error.Message != "internal error" {
			t.Fatalf("500 message = %q, want internal error", env.Error.Message)
		}
		requireNullDetails(t, failRes, "claim with attempts unique violation")
		if got := sequenceFaultCount(t, db, faultName); got != 1 {
			t.Fatalf("attempts inserts = %d, want 1 (no blind retry)", got)
		}
		c.Assert("attempts unique violation maps to 500 without blind retry",
			failRes.Status == http.StatusInternalServerError && sequenceFaultCount(t, db, faultName) == 1,
			fmt.Sprintf("status=%d inserts=%d", failRes.Status, sequenceFaultCount(t, db, faultName)), "RH-019")
		requireTaskUntouched(t, db, taskID, "queued", 0, 1, "after attempts unique violation")
		requireQuota(t, db, "global", 10, 0, "after attempts unique violation")
		requireQuota(t, db, "provider:codex", 10, 0, "after attempts unique violation")
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "after attempts unique violation")

		// The whole transaction rolled back; the same request_id can be
		// retried cleanly once the injected fault clears.
		okRes, oerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, reqID)
		if !wireStatusIs(okRes, oerr, http.StatusOK) {
			t.Fatalf("claim after attempts fault cleared: %s", wireSummary(okRes, oerr))
		}
		lease := decodeWire[wireClaimResponse](t, okRes, "claim after attempts fault cleared")
		if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 || lease.TaskStatus != "leased" {
			t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d status=%s)",
				lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus)
		}
		if got := sequenceFaultCount(t, db, faultName); got != 2 {
			t.Fatalf("attempts inserts after recovery = %d, want 2", got)
		}
		requireCounts(t, db, 1, 1, 1, 2, 1, "after attempts-fault recovery")
		taskRow := requireTaskStatus(t, db, taskID, "leased", "after attempts-fault recovery")
		if !taskRow.CurrentAttemptID.Valid || taskRow.CurrentAttemptID.UUID != lease.AttemptID ||
			taskRow.FencingEpoch != 1 {
			t.Fatalf("task row after recovery = (current_set=%t fencing_epoch=%d)",
				taskRow.CurrentAttemptID.Valid, taskRow.FencingEpoch)
		}
		requireQuota(t, db, "global", 10, 1, "after attempts-fault recovery")
		requireQuota(t, db, "provider:codex", 10, 1, "after attempts-fault recovery")
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "after attempts-fault recovery")
	})

	c.Run(t, "events_unique_violation", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{})
		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
		inc := uuid.New()
		regRes, regErr := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
		}

		const faultName = "f_events_uq"
		injectSequenceFault(t, db, sequenceFaultSpec{
			name: faultName, table: "events", when: "NEW.kind = 'task.leased'",
			code: "23505", constraint: "events_task_id_task_seq_key", failures: 1,
		})
		failRes, cerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, uuid.NewString())
		if cerr != nil {
			t.Fatalf("events unique-violation claim transport error: %v", cerr)
		}
		env := requireError(t, failRes, http.StatusInternalServerError, "INTERNAL",
			"claim with events unique violation")
		if env.Error.Message != "internal error" {
			t.Fatalf("500 message = %q, want internal error", env.Error.Message)
		}
		requireNullDetails(t, failRes, "claim with events unique violation")
		if got := sequenceFaultCount(t, db, faultName); got != 1 {
			t.Fatalf("events inserts = %d, want 1 (no blind retry)", got)
		}
		c.Assert("events unique violation maps to 500 without blind retry",
			failRes.Status == http.StatusInternalServerError && sequenceFaultCount(t, db, faultName) == 1,
			fmt.Sprintf("status=%d inserts=%d", failRes.Status, sequenceFaultCount(t, db, faultName)), "RH-019")
		requireTaskUntouched(t, db, taskID, "queued", 0, 1, "after events unique violation")
		requireQuota(t, db, "global", 10, 0, "after events unique violation")
		requireQuota(t, db, "provider:codex", 10, 0, "after events unique violation")
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "after events unique violation")
	})
}
