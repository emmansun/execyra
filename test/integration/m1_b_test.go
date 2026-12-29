package integration

import (
	"bytes"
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

// 8.17: a cancelling task whose lease expires is never auto-cancelled. The
// attempt becomes lease_expired (termination_confirmed=false, cleanup unknown,
// no result_fingerprint) and the task fails with cancel_unconfirmed.
func TestCancellingLeaseExpiryFailsCancelUnconfirmed(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 1 * time.Second,
	})
	snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 5})
	taskID := snap.ID

	fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")
	lease := claimOK(t, fd, "claim")
	if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 {
		t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d), want attempt 1 epoch 1",
			lease.TaskID, lease.AttemptNo, lease.Epoch)
	}
	startOK(t, fd, "start")

	cancelSnap, cancelStatus := cancelTaskOK(t, api.URL, taskID)
	if cancelStatus != http.StatusAccepted || cancelSnap.Status != "cancelling" ||
		cancelSnap.CancelRequestedAt == nil || cancelSnap.CurrentAttempt == nil ||
		cancelSnap.CurrentAttempt.ID != lease.AttemptID || cancelSnap.CurrentAttempt.Status != "running" ||
		cancelSnap.Lease == nil || cancelSnap.Lease.Epoch != 1 {
		t.Fatalf("cancel snapshot = (http=%d status=%s cancel_at_set=%t current_set=%t lease_set=%t)",
			cancelStatus, cancelSnap.Status, cancelSnap.CancelRequestedAt != nil,
			cancelSnap.CurrentAttempt != nil, cancelSnap.Lease != nil)
	}

	waitLeaseExpired(t, db, taskID)
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 {
		t.Fatalf("expire pass ExpiredLeases = %d, want 1", rec.ExpiredLeases)
	}

	taskRow := requireTaskStatus(t, db, taskID, "failed", "cancelling expiry task")
	if !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "cancel_unconfirmed" {
		t.Fatalf("task error_code = %q, want cancel_unconfirmed", taskRow.ErrorCode.String)
	}
	if taskRow.CurrentAttemptID.Valid {
		t.Fatalf("failed cancelling task still has current_attempt_id set")
	}
	if !taskRow.CancelRequestedAt.Valid {
		t.Fatalf("failed cancelling task lost cancel_requested_at")
	}

	att := getAttemptRow(t, db, lease.AttemptID)
	if att.Status != "lease_expired" ||
		!att.ErrorCode.Valid || att.ErrorCode.String != "cancel_unconfirmed" ||
		att.TerminationConfirmed || att.ExecutionCleanupStatus != "unknown" ||
		att.TerminationResult.Valid ||
		!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "failed" ||
		len(att.ResultFingerprint) != 0 ||
		!att.StartedAt.Valid || !att.FinishedAt.Valid {
		t.Fatalf("attempt = (status=%s error=%q confirmed=%t cleanup=%s committed=%q fingerprint_len=%d started=%t finished=%t)",
			att.Status, att.ErrorCode.String, att.TerminationConfirmed, att.ExecutionCleanupStatus,
			att.CommittedTaskStatus.String, len(att.ResultFingerprint), att.StartedAt.Valid, att.FinishedAt.Valid)
	}
	requireNoLeases(t, db, "cancelling expiry")
	requireNoReservations(t, db, "cancelling expiry")
	requireInUse(t, db, "global", 0, "cancelling expiry")
	requireInUse(t, db, "provider:codex", 0, "cancelling expiry")
	if n := countAttemptsForTask(t, db, taskID); n != 1 {
		t.Fatalf("attempts for task = %d, want 1", n)
	}
	requireCounts(t, db, 1, 1, 0, 0, 5, "cancelling expiry")

	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated,
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskCancelRequested,
		events.KindTaskFailed,
	}, "cancelling expiry events")
	requireEventSeqContiguous(t, evs, "", "cancelling expiry events")
	requireAllEventsValid(t, evs, taskID, "cancelling expiry events")
	failedEv := evs[4]
	if failedEv.AttemptID == nil || *failedEv.AttemptID != lease.AttemptID {
		t.Fatalf("task.failed event attempt_id not set to the expired attempt")
	}
	fp := parseEventPayload(t, failedEv)
	if v, _ := payloadString(fp, "from_status"); v != "cancelling" {
		t.Fatalf("task.failed from_status = %q, want cancelling", v)
	}
	if v, _ := payloadString(fp, "to_status"); v != "failed" {
		t.Fatalf("task.failed to_status = %q, want failed", v)
	}
	if v, _ := payloadString(fp, "attempt_status"); v != "lease_expired" {
		t.Fatalf("task.failed attempt_status = %q, want lease_expired", v)
	}
	if v, _ := payloadString(fp, "error_code"); v != "cancel_unconfirmed" {
		t.Fatalf("task.failed error_code = %q, want cancel_unconfirmed", v)
	}
	if v, _ := payloadString(fp, "daemon_id"); v != pg.DefaultDaemonID {
		t.Fatalf("task.failed daemon_id = %q, want %q", v, pg.DefaultDaemonID)
	}
	if v, ok := payloadInt64(fp, "max_attempts"); !ok || v != 5 {
		t.Fatalf("task.failed max_attempts = (%d, %t), want 5", v, ok)
	}
	if v, ok := payloadInt64(fp, "attempt_no"); !ok || v != 1 {
		t.Fatalf("task.failed attempt_no = (%d, %t), want 1", v, ok)
	}
	if v, ok := payloadBool(fp, "termination_confirmed"); !ok || v {
		t.Fatalf("task.failed termination_confirmed = (%t, %t), want present false", v, ok)
	}
	if v, _ := payloadString(fp, "execution_cleanup_status"); v != "unknown" {
		t.Fatalf("task.failed execution_cleanup_status = %q, want unknown", v)
	}
	requirePayloadKeysAbsent(t, fp, []string{"outcome", "termination_result", "retry_exhausted"},
		"cancelling expiry task.failed payload")

	// Never auto-cancelled: no task.cancelled event and no retry scheduling.
	if n := countEventKind(evs, events.KindTaskCancelled); n != 0 {
		t.Fatalf("task.cancelled events = %d, want 0", n)
	}
	if n := countEventKind(evs, events.KindTaskRetryScheduled); n != 0 {
		t.Fatalf("task.retry_scheduled events = %d, want 0", n)
	}
	if n := countEventKind(evs, events.KindTaskRequeued); n != 0 {
		t.Fatalf("task.requeued events = %d, want 0", n)
	}

	snapAfter := getTaskOK(t, api.URL, taskID)
	if snapAfter.Status != "failed" || snapAfter.ErrorCode == nil || *snapAfter.ErrorCode != "cancel_unconfirmed" ||
		snapAfter.CurrentAttempt != nil || snapAfter.Lease != nil || snapAfter.CancelRequestedAt == nil ||
		snapAfter.LatestAttempt == nil || snapAfter.LatestAttempt.AttemptNo != 1 ||
		snapAfter.LatestAttempt.Status != "lease_expired" ||
		snapAfter.LatestAttempt.ErrorCode == nil || *snapAfter.LatestAttempt.ErrorCode != "cancel_unconfirmed" ||
		snapAfter.LatestAttempt.TerminationResult != nil || snapAfter.LatestAttempt.TerminationConfirmed ||
		snapAfter.LatestAttempt.ExecutionCleanupStatus != "unknown" ||
		snapAfter.LatestAttempt.FinishedAt == nil {
		snapErr := "<nil>"
		if snapAfter.ErrorCode != nil {
			snapErr = *snapAfter.ErrorCode
		}
		t.Fatalf("snapshot after cancelling expiry = (status=%s error=%q current_set=%t lease_set=%t latest_set=%t)",
			snapAfter.Status, snapErr, snapAfter.CurrentAttempt != nil,
			snapAfter.Lease != nil, snapAfter.LatestAttempt != nil)
	}

	// A second reconcile pass and a backdated next_run_at change nothing: the
	// cancel_unconfirmed failure is non-retryable.
	baseTask := getTaskRow(t, db, taskID)
	baseAttempt := getAttemptRow(t, db, lease.AttemptID)
	rec2 := reconcileOnce(t, api)
	if rec2.ExpiredLeases != 0 || rec2.Requeued != 0 {
		t.Fatalf("second reconcile = (expired=%d requeued=%d), want (0,0)",
			rec2.ExpiredLeases, rec2.Requeued)
	}
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, "after second reconcile")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, "after second reconcile")
	if n := countEventsForTask(t, db, taskID); n != 5 {
		t.Fatalf("events after second reconcile = %d, want 5", n)
	}

	if affected := dbExec(t, db,
		`UPDATE tasks SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1 AND status = 'failed'`,
		taskID); affected != 1 {
		t.Fatalf("backdate failed task next_run_at: affected %d rows, want 1", affected)
	}
	baseTask = getTaskRow(t, db, taskID)
	rec3 := reconcileOnce(t, api)
	if rec3.ExpiredLeases != 0 || rec3.Requeued != 0 {
		t.Fatalf("reconcile after backdate = (expired=%d requeued=%d), want (0,0)",
			rec3.ExpiredLeases, rec3.Requeued)
	}
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, "after backdated failed reconcile")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, "after backdated failed reconcile")
	if n := countEventsForTask(t, db, taskID); n != 5 {
		t.Fatalf("events after backdated reconcile = %d, want 5", n)
	}

	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "8.17 cancelling lease expiry")
}

// 8.18: Complete on a cancelling task adjudicates by termination_result for
// both leased and running attempts: graceful/forced cancel with confirmed
// cleanup, already_exited cancels with not_required cleanup, kill_failed fails
// (kill_failed) and quarantines the daemon, and a missing termination_result is
// rejected with 422 TERMINATION_RESULT_REQUIRED without writes.
func TestCancelCompleteAdjudication(t *testing.T) {
	const daemonCount = 10
	daemonIDs := make([]string, daemonCount)
	daemonTokens := make([]pg.DaemonToken, daemonCount)
	for i := 0; i < daemonCount; i++ {
		daemonIDs[i] = fmt.Sprintf("daemon-%02d", i+1)
		daemonTokens[i] = pg.DaemonToken{
			DaemonID: daemonIDs[i],
			Token:    fmt.Sprintf("daemon-token-%02d-0123456789abcdef", i+1),
		}
	}
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL:              60 * time.Second,
		Quotas:                map[string]int{"global": 50, "provider:codex": 50},
		BootstrapDaemonTokens: daemonTokens,
	})

	type cancelCompleteCase struct {
		name          string
		start         bool
		firstMissing  bool
		termination   string
		wantTask      string
		wantErrorCode string
		wantCleanup   string
		wantConfirmed bool
		quarantine    bool
	}
	cases := []cancelCompleteCase{
		{name: "leased_graceful", start: false, termination: "graceful", wantTask: "cancelled", wantCleanup: "confirmed", wantConfirmed: true},
		{name: "leased_forced", start: false, termination: "forced", wantTask: "cancelled", wantCleanup: "confirmed", wantConfirmed: true},
		{name: "leased_already_exited", start: false, termination: "already_exited", wantTask: "cancelled", wantCleanup: "not_required", wantConfirmed: true},
		{name: "leased_kill_failed", start: false, termination: "kill_failed", wantTask: "failed", wantErrorCode: "kill_failed", wantCleanup: "failed", wantConfirmed: false, quarantine: true},
		{name: "leased_missing_termination", start: false, firstMissing: true, termination: "graceful", wantTask: "cancelled", wantCleanup: "confirmed", wantConfirmed: true},
		{name: "running_graceful", start: true, termination: "graceful", wantTask: "cancelled", wantCleanup: "confirmed", wantConfirmed: true},
		{name: "running_forced", start: true, termination: "forced", wantTask: "cancelled", wantCleanup: "confirmed", wantConfirmed: true},
		{name: "running_already_exited", start: true, termination: "already_exited", wantTask: "cancelled", wantCleanup: "not_required", wantConfirmed: true},
		{name: "running_kill_failed", start: true, termination: "kill_failed", wantTask: "failed", wantErrorCode: "kill_failed", wantCleanup: "failed", wantConfirmed: false, quarantine: true},
		{name: "running_missing_termination", start: true, firstMissing: true, termination: "graceful", wantTask: "cancelled", wantCleanup: "confirmed", wantConfirmed: true},
	}
	if len(cases) != daemonCount {
		t.Fatalf("test setup: %d cases, want %d daemons", len(cases), daemonCount)
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			daemonID := daemonIDs[idx]
			token := daemonTokens[idx].Token
			fd := mustFakeDaemon(t, fakedaemon.Config{
				BaseURL:   api.URL,
				DaemonID:  daemonID,
				Token:     token,
				Providers: []string{pg.DefaultProvider},
			})
			view := registerOK(t, fd, "register "+daemonID)
			if view.CurrentIncarnationID == nil {
				t.Fatalf("register response has no current_incarnation_id")
			}

			snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
			taskID := snap.ID
			lease := claimOK(t, fd, "claim")
			if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 || lease.TaskStatus != "leased" {
				t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d status=%s)",
					lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus)
			}
			attemptStatus := "leased"
			if tc.start {
				startOK(t, fd, "start")
				attemptStatus = "running"
			}

			cancelSnap, cancelStatus := cancelTaskOK(t, api.URL, taskID)
			if cancelStatus != http.StatusAccepted || cancelSnap.Status != "cancelling" ||
				cancelSnap.CancelRequestedAt == nil || cancelSnap.CurrentAttempt == nil ||
				cancelSnap.CurrentAttempt.ID != lease.AttemptID ||
				cancelSnap.CurrentAttempt.Status != attemptStatus ||
				cancelSnap.Lease == nil {
				t.Fatalf("cancel snapshot = (http=%d status=%s current_set=%t lease_set=%t)",
					cancelStatus, cancelSnap.Status, cancelSnap.CurrentAttempt != nil, cancelSnap.Lease != nil)
			}

			baseTask := getTaskRow(t, db, taskID)
			baseAttempt := getAttemptRow(t, db, lease.AttemptID)
			baseLease, ok := getLeaseRow(t, db, taskID)
			if !ok {
				t.Fatalf("lease row missing after cancel")
			}
			baseEvents := countEventsForTask(t, db, taskID)
			wantBaseEvents := 3
			if tc.start {
				wantBaseEvents = 4
			}
			if baseEvents != wantBaseEvents {
				t.Fatalf("events after cancel = %d, want %d", baseEvents, wantBaseEvents)
			}
			assertUnchanged := func(label string) {
				t.Helper()
				requireOwnedRowsEqual(t, db, taskID, lease.AttemptID, baseTask, baseAttempt, baseLease, label)
				if n := countEventsForTask(t, db, taskID); n != baseEvents {
					t.Fatalf("%s: events = %d, want %d", label, n, baseEvents)
				}
				if n := countAttemptsForTask(t, db, taskID); n != 1 {
					t.Fatalf("%s: attempts for task = %d, want 1", label, n)
				}
				requireInUse(t, db, "global", 1, label)
				requireInUse(t, db, "provider:codex", 1, label)
			}

			if tc.firstMissing {
				resp := fd.CompleteWith(fakedaemon.CompleteOptions{
					LeaseOptions: lease.Options(),
					Outcome:      "failed",
					ErrorCode:    "cancelled",
				})
				errBody := requireDaemonError(t, resp, http.StatusUnprocessableEntity,
					"TERMINATION_RESULT_REQUIRED", "complete without termination_result")
				if len(errBody.Details) != 0 {
					t.Fatalf("TERMINATION_RESULT_REQUIRED details = %v, want null", errBody.Details)
				}
				assertUnchanged("after missing termination_result")

				resp = fd.CompleteWith(fakedaemon.CompleteOptions{
					LeaseOptions:      lease.Options(),
					Outcome:           "failed",
					ErrorCode:         "cancelled",
					TerminationResult: "bogus",
				})
				errBody = requireDaemonError(t, resp, http.StatusUnprocessableEntity,
					"INVALID_TERMINATION_RESULT", "complete with bogus termination_result")
				if len(errBody.Details) != 0 {
					t.Fatalf("INVALID_TERMINATION_RESULT details = %v, want null", errBody.Details)
				}
				assertUnchanged("after bogus termination_result")

				resp = fd.CompleteWith(fakedaemon.CompleteOptions{
					LeaseOptions:      lease.Options(),
					Outcome:           "bogus",
					ErrorCode:         "cancelled",
					TerminationResult: "graceful",
				})
				errBody = requireDaemonError(t, resp, http.StatusUnprocessableEntity,
					"INVALID_OUTCOME", "complete with bogus outcome")
				if len(errBody.Details) != 0 {
					t.Fatalf("INVALID_OUTCOME details = %v, want null", errBody.Details)
				}
				assertUnchanged("after bogus outcome")
			}

			wantAttempt := tc.wantTask
			label := fmt.Sprintf("complete %s", tc.termination)
			env := completeOK(t, fd, fakedaemon.CompleteOptions{
				LeaseOptions:      lease.Options(),
				Outcome:           "failed",
				ErrorCode:         "cancelled",
				TerminationResult: tc.termination,
			}, label)
			if env.AttemptID != lease.AttemptID.String() || !env.CompletionAccepted || env.IdempotentReplay ||
				env.CommittedOutcome != "failed" || env.CommittedTaskStatus != tc.wantTask ||
				env.AttemptStatus != wantAttempt || env.ErrorCode != tc.wantErrorCode ||
				env.TerminationResult != tc.termination || env.TerminationConfirmed != tc.wantConfirmed ||
				env.ExecutionCleanupStatus != tc.wantCleanup || len(env.ResultFingerprint) == 0 ||
				env.FinishedAt.IsZero() || env.CurrentTaskStatus != tc.wantTask {
				t.Fatalf("%s: envelope = (committed=%s/%s attempt=%s error=%q term=%s confirmed=%t cleanup=%s current=%s)",
					label, env.CommittedTaskStatus, env.CommittedOutcome, env.AttemptStatus, env.ErrorCode,
					env.TerminationResult, env.TerminationConfirmed, env.ExecutionCleanupStatus, env.CurrentTaskStatus)
			}

			taskRow := requireTaskStatus(t, db, taskID, tc.wantTask, label)
			if tc.wantErrorCode == "" {
				if taskRow.ErrorCode.Valid {
					t.Fatalf("%s: task error_code = %q, want none", label, taskRow.ErrorCode.String)
				}
			} else if !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != tc.wantErrorCode {
				t.Fatalf("%s: task error_code = %q, want %q", label, taskRow.ErrorCode.String, tc.wantErrorCode)
			}
			if taskRow.CurrentAttemptID.Valid {
				t.Fatalf("%s: task still has current_attempt_id set", label)
			}
			if !taskRow.CancelRequestedAt.Valid {
				t.Fatalf("%s: task lost cancel_requested_at", label)
			}

			att := getAttemptRow(t, db, lease.AttemptID)
			if att.Status != wantAttempt ||
				!att.TerminationResult.Valid || att.TerminationResult.String != tc.termination ||
				att.TerminationConfirmed != tc.wantConfirmed ||
				att.ExecutionCleanupStatus != tc.wantCleanup ||
				!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != tc.wantTask ||
				!bytes.Equal(att.ResultFingerprint, env.ResultFingerprint) || len(att.ResultFingerprint) == 0 ||
				!att.FinishedAt.Valid || att.StartedAt.Valid != tc.start {
				t.Fatalf("%s: attempt = (status=%s term=%q confirmed=%t cleanup=%s committed=%q started=%t finished=%t)",
					label, att.Status, att.TerminationResult.String, att.TerminationConfirmed,
					att.ExecutionCleanupStatus, att.CommittedTaskStatus.String, att.StartedAt.Valid, att.FinishedAt.Valid)
			}
			if tc.wantErrorCode == "" {
				if att.ErrorCode.Valid {
					t.Fatalf("%s: attempt error_code = %q, want none", label, att.ErrorCode.String)
				}
			} else if !att.ErrorCode.Valid || att.ErrorCode.String != tc.wantErrorCode {
				t.Fatalf("%s: attempt error_code = %q, want %q", label, att.ErrorCode.String, tc.wantErrorCode)
			}

			if n := countAttemptsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: attempts for task = %d, want 1", label, n)
			}
			requireNoLease(t, db, taskID, label)
			if n := countReservationsForAttempt(t, db, lease.AttemptID); n != 0 {
				t.Fatalf("%s: quota_reservations for attempt = %d, want 0", label, n)
			}
			requireInUse(t, db, "global", 0, label)
			requireInUse(t, db, "provider:codex", 0, label)

			gotDaemonStatus := daemonStatus(t, db, daemonID)
			if tc.quarantine {
				if gotDaemonStatus != "quarantined" {
					t.Fatalf("%s: daemon status = %q, want quarantined", label, gotDaemonStatus)
				}
				requireDaemonError(t, fd.Register(), http.StatusConflict, "DAEMON_QUARANTINED", "register after kill_failed")
				requireDaemonError(t, fd.Claim(), http.StatusConflict, "DAEMON_QUARANTINED", "claim after kill_failed")
			} else if gotDaemonStatus != "active" {
				t.Fatalf("%s: daemon status = %q, want active", label, gotDaemonStatus)
			}

			evs := listEventsOK(t, api.URL, taskID, "")
			wantKinds := []events.Kind{events.KindTaskCreated, events.KindTaskLeased}
			if tc.start {
				wantKinds = append(wantKinds, events.KindTaskStarted)
			}
			wantKinds = append(wantKinds, events.KindTaskCancelRequested)
			if tc.wantTask == "cancelled" {
				wantKinds = append(wantKinds, events.KindTaskCancelled)
			} else {
				wantKinds = append(wantKinds, events.KindTaskFailed)
			}
			requireEventKinds(t, evs, wantKinds, label+" events")
			requireEventSeqContiguous(t, evs, "", label+" events")
			requireAllEventsValid(t, evs, taskID, label+" events")

			lastEv := evs[len(evs)-1]
			if lastEv.AttemptID == nil || *lastEv.AttemptID != lease.AttemptID {
				t.Fatalf("%s: final event attempt_id not set to the cancelled attempt", label)
			}
			ep := parseEventPayload(t, lastEv)
			if v, _ := payloadString(ep, "from_status"); v != "cancelling" {
				t.Fatalf("%s: final event from_status = %q, want cancelling", label, v)
			}
			if v, _ := payloadString(ep, "to_status"); v != tc.wantTask {
				t.Fatalf("%s: final event to_status = %q, want %q", label, v, tc.wantTask)
			}
			if v, _ := payloadString(ep, "attempt_status"); v != wantAttempt {
				t.Fatalf("%s: final event attempt_status = %q, want %q", label, v, wantAttempt)
			}
			if v, _ := payloadString(ep, "outcome"); v != "failed" {
				t.Fatalf("%s: final event outcome = %q, want failed", label, v)
			}
			if v, _ := payloadString(ep, "termination_result"); v != tc.termination {
				t.Fatalf("%s: final event termination_result = %q, want %q", label, v, tc.termination)
			}
			if v, ok := payloadBool(ep, "termination_confirmed"); !ok || v != tc.wantConfirmed {
				t.Fatalf("%s: final event termination_confirmed = (%t, %t), want %t", label, v, ok, tc.wantConfirmed)
			}
			if v, _ := payloadString(ep, "execution_cleanup_status"); v != tc.wantCleanup {
				t.Fatalf("%s: final event cleanup = %q, want %q", label, v, tc.wantCleanup)
			}
			if v, ok := payloadInt64(ep, "attempt_no"); !ok || v != 1 {
				t.Fatalf("%s: final event attempt_no = (%d, %t), want 1", label, v, ok)
			}
			if v, _ := payloadString(ep, "daemon_id"); v != daemonID {
				t.Fatalf("%s: final event daemon_id = %q, want %q", label, v, daemonID)
			}
			if tc.wantTask == "cancelled" {
				requirePayloadKeysAbsent(t, ep, []string{"error_code", "max_attempts", "retry_exhausted"},
					label+" task.cancelled payload")
			} else {
				if v, _ := payloadString(ep, "error_code"); v != "kill_failed" {
					t.Fatalf("%s: final event error_code = %q, want kill_failed", label, v)
				}
				if v, ok := payloadInt64(ep, "max_attempts"); !ok || v != 3 {
					t.Fatalf("%s: final event max_attempts = (%d, %t), want 3", label, v, ok)
				}
				requirePayloadKeysAbsent(t, ep, []string{"retry_exhausted"}, label+" task.failed payload")
			}

			verifyQuotaInvariants(t, db)
			assertCurrentAttemptConsistency(t, db, "8.18 "+tc.name)
		})
	}
}

// 8.19 RH-M1-020: a Claim committed without Start can be replayed idempotently
// (same lease, expires_at, epoch, token and no new attempt/reservations). Once
// the task becomes cancelling the replay still returns the same lease fields
// but with cancel_requested=true and task_status=cancelling, and Start is
// rejected with 409 CANCELLATION_REQUESTED.
func TestRH_M1_020_ClaimReplayWithoutStart(t *testing.T) {
	c := compete.StartCase(t, "RH-020")
	db, api := startTestAPI(t, pgapi.APIConfig{LeaseTTL: 60 * time.Second})
	snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
	taskID := snap.ID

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
	l0 := claimWithRequestIDOK(t, fd, reqID, "initial claim")
	if l0.TaskID != taskID || l0.AttemptNo != 1 || l0.Epoch != 1 ||
		l0.TaskStatus != "leased" || l0.CancelRequested || l0.Token == "" {
		t.Fatalf("initial lease = (task=%s attempt_no=%d epoch=%d status=%s cancel=%t token_set=%t)",
			l0.TaskID, l0.AttemptNo, l0.Epoch, l0.TaskStatus, l0.CancelRequested, l0.Token != "")
	}

	baseTask := getTaskRow(t, db, taskID)
	baseAttempt := getAttemptRow(t, db, l0.AttemptID)
	baseLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("lease row missing after initial claim")
	}
	assertLeasedReplay := func(label string, got *fakedaemon.Lease) {
		t.Helper()
		if got == nil {
			t.Fatalf("%s: daemon has no current lease", label)
		}
		if got.AttemptID != l0.AttemptID || got.Epoch != l0.Epoch ||
			!got.ExpiresAt.Equal(l0.ExpiresAt) || got.Token != l0.Token ||
			got.TaskStatus != "leased" || got.CancelRequested {
			t.Fatalf("%s: replayed lease differs (attempt_equal=%t epoch=%d/%d expires_equal=%t token_equal=%t status=%s cancel=%t)",
				label, got.AttemptID == l0.AttemptID, got.Epoch, l0.Epoch,
				got.ExpiresAt.Equal(l0.ExpiresAt), got.Token == l0.Token, got.TaskStatus, got.CancelRequested)
		}
		requireOwnedRowsEqual(t, db, taskID, l0.AttemptID, baseTask, baseAttempt, baseLease, label)
		requireCounts(t, db, 1, 1, 1, 2, 2, label)
		requireInUse(t, db, "global", 1, label)
		requireInUse(t, db, "provider:codex", 1, label)
	}

	// Two replays before any state change: identical lease, no new rows.
	for i := 0; i < 2; i++ {
		label := fmt.Sprintf("leased replay %d", i+1)
		resp := fd.ClaimWith(fakedaemon.ClaimOptions{RequestID: &reqID})
		requireDaemonOK(t, resp, label)
		assertLeasedReplay(label, fd.CurrentLease())
	}

	// Cancel turns the task cancelling while the attempt is still leased.
	cancelSnap, cancelStatus := cancelTaskOK(t, api.URL, taskID)
	if cancelStatus != http.StatusAccepted || cancelSnap.Status != "cancelling" ||
		cancelSnap.CancelRequestedAt == nil || cancelSnap.CurrentAttempt == nil ||
		cancelSnap.CurrentAttempt.ID != l0.AttemptID || cancelSnap.CurrentAttempt.Status != "leased" ||
		cancelSnap.Lease == nil || cancelSnap.Lease.Epoch != 1 {
		t.Fatalf("cancel snapshot = (http=%d status=%s current_set=%t lease_set=%t)",
			cancelStatus, cancelSnap.Status, cancelSnap.CurrentAttempt != nil, cancelSnap.Lease != nil)
	}
	afterCancelTask := getTaskRow(t, db, taskID)
	afterCancelAttempt := getAttemptRow(t, db, l0.AttemptID)
	afterCancelLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("lease row missing after cancel")
	}
	if !afterCancelLease.ExpiresAt.Equal(baseLease.ExpiresAt) {
		t.Fatalf("cancel changed lease expires_at")
	}
	if afterCancelAttempt.Status != "leased" || afterCancelAttempt.StartedAt.Valid {
		t.Fatalf("attempt after cancel = (status=%s started_set=%t), want leased/never started",
			afterCancelAttempt.Status, afterCancelAttempt.StartedAt.Valid)
	}
	requireCounts(t, db, 1, 1, 1, 2, 3, "after cancel")

	// Replay during cancelling: same lease fields, cancel_requested=true.
	resp := fd.ClaimWith(fakedaemon.ClaimOptions{RequestID: &reqID})
	requireDaemonOK(t, resp, "replay during cancelling")
	l3 := fd.CurrentLease()
	if l3 == nil || l3.AttemptID != l0.AttemptID || l3.Epoch != l0.Epoch ||
		!l3.ExpiresAt.Equal(l0.ExpiresAt) || l3.Token != l0.Token ||
		!l3.CancelRequested || l3.TaskStatus != "cancelling" {
		t.Fatalf("cancelling replay = (attempt_equal=%t epoch=%d/%d expires_equal=%t token_equal=%t status=%s cancel=%t)",
			l3 != nil && l3.AttemptID == l0.AttemptID, l3.Epoch, l0.Epoch,
			l3 != nil && l3.ExpiresAt.Equal(l0.ExpiresAt), l3 != nil && l3.Token == l0.Token,
			l3.TaskStatus, l3.CancelRequested)
	}
	requireOwnedRowsEqual(t, db, taskID, l0.AttemptID, afterCancelTask, afterCancelAttempt, afterCancelLease,
		"after cancelling replay")
	requireCounts(t, db, 1, 1, 1, 2, 3, "after cancelling replay")

	// Start is rejected on the cancelling task and writes nothing.
	startResp := fd.StartWith(l0.Options())
	startErr := requireDaemonError(t, startResp, http.StatusConflict, "CANCELLATION_REQUESTED", "start on cancelling task")
	if len(startErr.Details) != 0 {
		t.Fatalf("CANCELLATION_REQUESTED details = %v, want null", startErr.Details)
	}
	requireOwnedRowsEqual(t, db, taskID, l0.AttemptID, afterCancelTask, afterCancelAttempt, afterCancelLease,
		"after rejected start")
	requireCounts(t, db, 1, 1, 1, 2, 3, "after rejected start")

	// Complete with termination_result confirms the cancellation.
	env := completeOK(t, fd, fakedaemon.CompleteOptions{
		LeaseOptions:      l0.Options(),
		Outcome:           "failed",
		ErrorCode:         "timeout",
		TerminationResult: "graceful",
	}, "complete cancelling attempt")
	if env.AttemptID != l0.AttemptID.String() || !env.CompletionAccepted || env.IdempotentReplay ||
		env.CommittedOutcome != "failed" || env.CommittedTaskStatus != "cancelled" ||
		env.AttemptStatus != "cancelled" || env.ErrorCode != "" ||
		env.TerminationResult != "graceful" || !env.TerminationConfirmed ||
		env.ExecutionCleanupStatus != "confirmed" || len(env.ResultFingerprint) == 0 ||
		env.FinishedAt.IsZero() || env.CurrentTaskStatus != "cancelled" {
		t.Fatalf("cancelling complete envelope = (committed=%s/%s attempt=%s term=%s confirmed=%t cleanup=%s current=%s)",
			env.CommittedTaskStatus, env.CommittedOutcome, env.AttemptStatus,
			env.TerminationResult, env.TerminationConfirmed, env.ExecutionCleanupStatus, env.CurrentTaskStatus)
	}
	finalTask := requireTaskStatus(t, db, taskID, "cancelled", "final cancelled task")
	if finalTask.CurrentAttemptID.Valid || finalTask.ErrorCode.Valid || !finalTask.CancelRequestedAt.Valid {
		t.Fatalf("final task row = (current_set=%t error_set=%t cancel_at_set=%t)",
			finalTask.CurrentAttemptID.Valid, finalTask.ErrorCode.Valid, finalTask.CancelRequestedAt.Valid)
	}
	finalAttempt := getAttemptRow(t, db, l0.AttemptID)
	if finalAttempt.Status != "cancelled" || !finalAttempt.TerminationConfirmed ||
		!finalAttempt.TerminationResult.Valid || finalAttempt.TerminationResult.String != "graceful" ||
		finalAttempt.ExecutionCleanupStatus != "confirmed" || len(finalAttempt.ResultFingerprint) == 0 ||
		!finalAttempt.CommittedTaskStatus.Valid || finalAttempt.CommittedTaskStatus.String != "cancelled" {
		t.Fatalf("final attempt = (status=%s term=%q confirmed=%t cleanup=%s committed=%q)",
			finalAttempt.Status, finalAttempt.TerminationResult.String, finalAttempt.TerminationConfirmed,
			finalAttempt.ExecutionCleanupStatus, finalAttempt.CommittedTaskStatus.String)
	}
	requireCounts(t, db, 1, 1, 0, 0, 4, "after cancelling complete")
	requireInUse(t, db, "global", 0, "after cancelling complete")
	requireInUse(t, db, "provider:codex", 0, "after cancelling complete")

	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated,
		events.KindTaskLeased,
		events.KindTaskCancelRequested,
		events.KindTaskCancelled,
	}, "replay-without-start events")
	requireEventSeqContiguous(t, evs, "", "replay-without-start events")
	requireAllEventsValid(t, evs, taskID, "replay-without-start events")

	replayOK := finalTask.Status == "cancelled" && !finalTask.CurrentAttemptID.Valid &&
		finalAttempt.Status == "cancelled" && finalAttempt.TerminationConfirmed &&
		countAttemptsForTask(t, db, taskID) == 1 && countClaimRequestsForTask(t, db, taskID) == 1 &&
		countLeases(t, db) == 0 && countReservations(t, db) == 0 &&
		countEventsForTask(t, db, taskID) == 4
	c.Assert("RH-020 replay-without-start lifecycle", replayOK,
		fmt.Sprintf("task=%s attempt=%s confirmed=%t attempts=%d claims=%d leases=%d reservations=%d events=%d",
			finalTask.Status, finalAttempt.Status, finalAttempt.TerminationConfirmed,
			countAttemptsForTask(t, db, taskID), countClaimRequestsForTask(t, db, taskID),
			countLeases(t, db), countReservations(t, db), countEventsForTask(t, db, taskID)), "RH-020")

	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "RH-M1-020")
}

// 8.20 RH-M1-021: after a daemon restart registers incarnation I2, I1's
// heartbeat/start/complete and claim replay fail with 409 STALE_INCARNATION
// without writes; the old lease expires and is reclaimed by the reconciler, I2
// claims a fresh attempt (attempt 2, epoch 2) that does not inherit the old
// lease, I2 cannot complete the old attempt, and the task snapshot exposes the
// historical attempt through latest_attempt.
func TestRH_M1_021_DaemonRestartIncarnation(t *testing.T) {
	c := compete.StartCase(t, "RH-021")
	db, api := startTestAPI(t, pgapi.APIConfig{LeaseTTL: 1 * time.Second})
	snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
	taskID := snap.ID

	fd := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:   api.URL,
		DaemonID:  pg.DefaultDaemonID,
		Token:     pg.DefaultDaemonToken,
		Providers: []string{pg.DefaultProvider},
	})
	i1 := fd.IncarnationID()
	view1 := registerOK(t, fd, "register I1")
	if view1.CurrentIncarnationID == nil || *view1.CurrentIncarnationID != i1 {
		t.Fatalf("register I1 response current_incarnation mismatch")
	}
	reqID1 := uuid.NewString()
	lease1 := claimWithRequestIDOK(t, fd, reqID1, "claim I1")
	if lease1.TaskID != taskID || lease1.AttemptNo != 1 || lease1.Epoch != 1 ||
		lease1.TaskStatus != "leased" || lease1.Token == "" {
		t.Fatalf("lease1 = (task=%s attempt_no=%d epoch=%d status=%s token_set=%t)",
			lease1.TaskID, lease1.AttemptNo, lease1.Epoch, lease1.TaskStatus, lease1.Token != "")
	}
	oldLease := wireLeaseFromFake(lease1)

	i2 := fd.NewIncarnation()
	if i2 == uuid.Nil || i2 == i1 {
		t.Fatalf("NewIncarnation did not change the incarnation id")
	}
	view2 := registerOK(t, fd, "register I2")
	if view2.CurrentIncarnationID == nil || *view2.CurrentIncarnationID != i2 {
		t.Fatalf("register I2 response current_incarnation mismatch")
	}
	requireDaemonIncarnation(t, db, pg.DefaultDaemonID, i2, "after I2 register")

	baseTask := getTaskRow(t, db, taskID)
	baseAttempt := getAttemptRow(t, db, lease1.AttemptID)
	baseLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("lease row missing after I1 claim")
	}
	requireCounts(t, db, 1, 1, 1, 2, 2, "after I2 register")
	requireInUse(t, db, "global", 1, "after I2 register")
	requireInUse(t, db, "provider:codex", 1, "after I2 register")

	assertSupersededUnchanged := func(label string) {
		t.Helper()
		requireOwnedRowsEqual(t, db, taskID, lease1.AttemptID, baseTask, baseAttempt, baseLease, label)
		requireCounts(t, db, 1, 1, 1, 2, 2, label)
		requireInUse(t, db, "global", 1, label)
		requireInUse(t, db, "provider:codex", 1, label)
	}

	i1Opts := fakedaemon.LeaseOptions{IncarnationID: &i1}
	requireDaemonError(t, fd.HeartbeatWith(i1Opts), http.StatusConflict, "STALE_INCARNATION", "I1 heartbeat after I2")
	assertSupersededUnchanged("after I1 heartbeat")
	requireDaemonError(t, fd.StartWith(i1Opts), http.StatusConflict, "STALE_INCARNATION", "I1 start after I2")
	assertSupersededUnchanged("after I1 start")
	requireDaemonError(t, fd.CompleteWith(fakedaemon.CompleteOptions{
		LeaseOptions: i1Opts,
		Outcome:      "succeeded",
	}), http.StatusConflict, "STALE_INCARNATION", "I1 complete after I2")
	assertSupersededUnchanged("after I1 complete")
	requireDaemonError(t, fd.ReplayLastClaim(), http.StatusConflict, "STALE_INCARNATION", "I1 claim replay after I2")
	assertSupersededUnchanged("after I1 claim replay")

	// The old lease expires and the reconciler reclaims it for a retry.
	waitLeaseExpired(t, db, taskID)
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 {
		t.Fatalf("expire pass ExpiredLeases = %d, want 1", rec.ExpiredLeases)
	}
	att1 := getAttemptRow(t, db, lease1.AttemptID)
	if att1.Status != "lease_expired" ||
		!att1.ErrorCode.Valid || att1.ErrorCode.String != "lease_expired" ||
		att1.TerminationConfirmed || att1.ExecutionCleanupStatus != "unknown" ||
		att1.TerminationResult.Valid ||
		!att1.CommittedTaskStatus.Valid || att1.CommittedTaskStatus.String != "retry_wait" ||
		len(att1.ResultFingerprint) != 0 ||
		att1.StartedAt.Valid || !att1.FinishedAt.Valid {
		t.Fatalf("attempt1 after expiry = (status=%s error=%q confirmed=%t cleanup=%s committed=%q started=%t finished=%t)",
			att1.Status, att1.ErrorCode.String, att1.TerminationConfirmed, att1.ExecutionCleanupStatus,
			att1.CommittedTaskStatus.String, att1.StartedAt.Valid, att1.FinishedAt.Valid)
	}
	taskAfterExpiry := requireTaskStatus(t, db, taskID, "retry_wait", "after I2 lease expiry")
	if !taskAfterExpiry.ErrorCode.Valid || taskAfterExpiry.ErrorCode.String != "lease_expired" ||
		taskAfterExpiry.CurrentAttemptID.Valid {
		t.Fatalf("task after expiry = (error=%q current_set=%t)",
			taskAfterExpiry.ErrorCode.String, taskAfterExpiry.CurrentAttemptID.Valid)
	}
	requireNoLease(t, db, taskID, "after I2 lease expiry")
	requireNoReservations(t, db, "after I2 lease expiry")
	requireInUse(t, db, "global", 0, "after I2 lease expiry")
	requireInUse(t, db, "provider:codex", 0, "after I2 lease expiry")
	requireCounts(t, db, 1, 1, 0, 0, 3, "after I2 lease expiry")

	evs1 := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs1, []events.Kind{
		events.KindTaskCreated,
		events.KindTaskLeased,
		events.KindTaskRetryScheduled,
	}, "events after I2 lease expiry")
	requireEventSeqContiguous(t, evs1, "", "events after I2 lease expiry")
	requireAllEventsValid(t, evs1, taskID, "events after I2 lease expiry")
	rp := parseEventPayload(t, evs1[2])
	if v, _ := payloadString(rp, "from_status"); v != "leased" {
		t.Fatalf("retry_scheduled from_status = %q, want leased", v)
	}
	if v, _ := payloadString(rp, "attempt_status"); v != "lease_expired" {
		t.Fatalf("retry_scheduled attempt_status = %q, want lease_expired", v)
	}
	if v, _ := payloadString(rp, "error_code"); v != "lease_expired" {
		t.Fatalf("retry_scheduled error_code = %q, want lease_expired", v)
	}
	if v, ok := payloadBool(rp, "termination_confirmed"); !ok || v {
		t.Fatalf("retry_scheduled termination_confirmed = (%t, %t), want present false", v, ok)
	}
	if v, _ := payloadString(rp, "execution_cleanup_status"); v != "unknown" {
		t.Fatalf("retry_scheduled cleanup = %q, want unknown", v)
	}
	if v, ok := payloadInt64(rp, "max_attempts"); !ok || v != 3 {
		t.Fatalf("retry_scheduled max_attempts = (%d, %t), want 3", v, ok)
	}
	if v, ok := payloadInt64(rp, "base_delay_ms"); !ok || v <= 0 {
		t.Fatalf("retry_scheduled base_delay_ms = (%d, %t), want > 0", v, ok)
	}
	requirePayloadKeysAbsent(t, rp, []string{"outcome", "termination_result"}, "retry_scheduled payload")

	// I1 replay remains STALE_INCARNATION even after the attempt was reclaimed.
	postExpiryTask := getTaskRow(t, db, taskID)
	requireDaemonError(t, fd.ReplayLastClaim(), http.StatusConflict, "STALE_INCARNATION", "I1 replay after expiry")
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), postExpiryTask, "after I1 replay post-expiry")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease1.AttemptID), att1, "after I1 replay post-expiry")
	requireCounts(t, db, 1, 1, 0, 0, 3, "after I1 replay post-expiry")

	snapAfter := getTaskOK(t, api.URL, taskID)
	if snapAfter.Status != "retry_wait" || snapAfter.ErrorCode == nil || *snapAfter.ErrorCode != "lease_expired" ||
		snapAfter.CurrentAttempt != nil || snapAfter.Lease != nil ||
		snapAfter.LatestAttempt == nil || snapAfter.LatestAttempt.AttemptNo != 1 ||
		snapAfter.LatestAttempt.Status != "lease_expired" ||
		snapAfter.LatestAttempt.ErrorCode == nil || *snapAfter.LatestAttempt.ErrorCode != "lease_expired" ||
		snapAfter.LatestAttempt.TerminationResult != nil || snapAfter.LatestAttempt.TerminationConfirmed ||
		snapAfter.LatestAttempt.ExecutionCleanupStatus != "unknown" ||
		snapAfter.LatestAttempt.FinishedAt == nil {
		t.Fatalf("snapshot after expiry = (status=%s error_set=%t current_set=%t lease_set=%t latest_set=%t)",
			snapAfter.Status, snapAfter.ErrorCode != nil, snapAfter.CurrentAttempt != nil,
			snapAfter.Lease != nil, snapAfter.LatestAttempt != nil)
	}

	makeRetryDue(t, db, taskID)
	rec2 := reconcileOnce(t, api)
	if rec2.ExpiredLeases != 0 || rec2.Requeued != 1 {
		t.Fatalf("requeue pass = (expired=%d requeued=%d), want (0,1)",
			rec2.ExpiredLeases, rec2.Requeued)
	}
	requireTaskStatus(t, db, taskID, "queued", "requeued after expiry")
	requireCounts(t, db, 1, 1, 0, 0, 4, "after requeue")

	// I2 claims a fresh attempt (attempt 2, epoch 2) that does not inherit the
	// old lease.
	lease2 := claimOK(t, fd, "claim I2")
	if lease2.TaskID != taskID || lease2.AttemptNo != 2 || lease2.Epoch != 2 ||
		lease2.AttemptID == lease1.AttemptID || lease2.Token == lease1.Token ||
		lease2.TaskStatus != "leased" {
		t.Fatalf("lease2 = (task=%s attempt_no=%d epoch=%d new_attempt=%t new_token=%t status=%s)",
			lease2.TaskID, lease2.AttemptNo, lease2.Epoch,
			lease2.AttemptID != lease1.AttemptID, lease2.Token != lease1.Token, lease2.TaskStatus)
	}
	requireDaemonIncarnation(t, db, pg.DefaultDaemonID, i2, "after I2 claim")
	leaseRow2, ok := getLeaseRow(t, db, taskID)
	if !ok || leaseRow2.OwnerDaemonID != pg.DefaultDaemonID || leaseRow2.Epoch != 2 ||
		leaseRow2.AttemptID != lease2.AttemptID {
		t.Fatalf("lease row after I2 claim = (found=%t epoch=%d)", ok, leaseRow2.Epoch)
	}
	taskAfterI2Claim := requireTaskStatus(t, db, taskID, "leased", "after I2 claim")
	if !taskAfterI2Claim.CurrentAttemptID.Valid || taskAfterI2Claim.CurrentAttemptID.UUID != lease2.AttemptID {
		t.Fatalf("task after I2 claim does not point at attempt 2")
	}
	if n := countAttemptsForTask(t, db, taskID); n != 2 {
		t.Fatalf("attempts for task = %d, want 2", n)
	}
	if n := countReservationsForAttempt(t, db, lease2.AttemptID); n != 2 {
		t.Fatalf("reservations for attempt 2 = %d, want 2", n)
	}
	if n := countReservationsForAttempt(t, db, lease1.AttemptID); n != 0 {
		t.Fatalf("reservations for attempt 1 = %d, want 0", n)
	}
	requireCounts(t, db, 2, 2, 1, 2, 5, "after I2 claim")
	requireInUse(t, db, "global", 1, "after I2 claim")
	requireInUse(t, db, "provider:codex", 1, "after I2 claim")

	att2 := getAttemptRow(t, db, lease2.AttemptID)
	if att2.Status != "leased" || att2.AttemptNo != 2 || att2.IncarnationID != i2 {
		t.Fatalf("attempt2 = (status=%s attempt_no=%d)", att2.Status, att2.AttemptNo)
	}

	// I2 using the old attempt credentials is rejected with 409 STALE_LEASE and
	// receives no result envelope; nothing changes.
	oldRes, oerr := rawCompleteFor(api.URL, pg.DefaultDaemonToken, i2, oldLease, "succeeded", "", "")
	if oerr != nil {
		t.Fatalf("I2 complete with old attempt token transport error: %v", oerr)
	}
	envOld := requireError(t, oldRes, http.StatusConflict, "STALE_LEASE", "I2 complete with old attempt token")
	requireDetailString(t, envOld, "attempt_id", lease1.AttemptID.String(), "I2 complete with old attempt token")
	requireDetailString(t, envOld, "task_id", taskID.String(), "I2 complete with old attempt token")
	requireNoForbidden(t, string(oldRes.Body), map[string]string{
		"completion_accepted": "completion_accepted",
		"result_fingerprint":  "result_fingerprint",
		"committed_outcome":   "committed_outcome",
		"old lease token":     lease1.Token,
	}, "I2 old attempt complete body")
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), taskAfterI2Claim, "after old attempt complete: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease1.AttemptID), att1, "after old attempt complete: attempt1")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease2.AttemptID), att2, "after old attempt complete: attempt2")
	gotLease2, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("lease row missing after old attempt complete")
	}
	requireLeaseRowEqual(t, gotLease2, leaseRow2, "after old attempt complete: lease")
	requireCounts(t, db, 2, 2, 1, 2, 5, "after old attempt complete")
	requireInUse(t, db, "global", 1, "after old attempt complete")
	requireInUse(t, db, "provider:codex", 1, "after old attempt complete")

	// I2 finishes the new attempt normally.
	startOK(t, fd, "start I2 attempt")
	env := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "succeeded"}, "complete I2 attempt")
	if env.AttemptID != lease2.AttemptID.String() || !env.CompletionAccepted || env.IdempotentReplay ||
		env.CommittedOutcome != "succeeded" || env.CommittedTaskStatus != "succeeded" ||
		env.AttemptStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" ||
		len(env.ResultFingerprint) == 0 {
		t.Fatalf("I2 completion envelope = (committed=%s/%s attempt=%s current=%s)",
			env.CommittedTaskStatus, env.CommittedOutcome, env.AttemptStatus, env.CurrentTaskStatus)
	}
	finalTask := requireTaskStatus(t, db, taskID, "succeeded", "final task")
	if finalTask.CurrentAttemptID.Valid || finalTask.ErrorCode.Valid {
		t.Fatalf("final task row = (current_set=%t error_set=%t)",
			finalTask.CurrentAttemptID.Valid, finalTask.ErrorCode.Valid)
	}
	att2Final := getAttemptRow(t, db, lease2.AttemptID)
	if att2Final.Status != "succeeded" || len(att2Final.ResultFingerprint) == 0 ||
		!att2Final.TerminationConfirmed || att2Final.ExecutionCleanupStatus != "confirmed" ||
		!att2Final.CommittedTaskStatus.Valid || att2Final.CommittedTaskStatus.String != "succeeded" {
		t.Fatalf("attempt2 final = (status=%s confirmed=%t cleanup=%s committed=%q)",
			att2Final.Status, att2Final.TerminationConfirmed, att2Final.ExecutionCleanupStatus,
			att2Final.CommittedTaskStatus.String)
	}
	if n := countAttemptsForTask(t, db, taskID); n != 2 {
		t.Fatalf("attempts for task after completion = %d, want 2", n)
	}
	requireCounts(t, db, 2, 2, 0, 0, 7, "after I2 complete")
	requireInUse(t, db, "global", 0, "after I2 complete")
	requireInUse(t, db, "provider:codex", 0, "after I2 complete")

	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated,
		events.KindTaskLeased,
		events.KindTaskRetryScheduled,
		events.KindTaskRequeued,
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskSucceeded,
	}, "full event history")
	requireEventSeqContiguous(t, evs, "", "full event history")
	requireAllEventsValid(t, evs, taskID, "full event history")

	finalSnap := getTaskOK(t, api.URL, taskID)
	if finalSnap.Status != "succeeded" || finalSnap.CurrentAttempt != nil || finalSnap.Lease != nil ||
		finalSnap.LatestAttempt == nil || finalSnap.LatestAttempt.AttemptNo != 2 ||
		finalSnap.LatestAttempt.Status != "succeeded" || finalSnap.LatestAttempt.FinishedAt == nil {
		t.Fatalf("final snapshot = (status=%s current_set=%t lease_set=%t latest_set=%t)",
			finalSnap.Status, finalSnap.CurrentAttempt != nil, finalSnap.Lease != nil,
			finalSnap.LatestAttempt != nil)
	}

	recoveryOK := finalTask.Status == "succeeded" && !finalTask.CurrentAttemptID.Valid &&
		att2Final.Status == "succeeded" && len(att2Final.ResultFingerprint) > 0 &&
		countAttemptsForTask(t, db, taskID) == 2 && countClaimRequestsForTask(t, db, taskID) == 2 &&
		countLeases(t, db) == 0 && countReservations(t, db) == 0 &&
		countEventsForTask(t, db, taskID) == 7
	c.Assert("RH-021 incarnation restart recovery", recoveryOK,
		fmt.Sprintf("task=%s attempt2=%s attempts=%d claims=%d leases=%d reservations=%d events=%d",
			finalTask.Status, att2Final.Status, countAttemptsForTask(t, db, taskID),
			countClaimRequestsForTask(t, db, taskID), countLeases(t, db), countReservations(t, db),
			countEventsForTask(t, db, taskID)), "RH-021")

	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "RH-M1-021")
}

// 8.21 RH-M1-022: after the quota configuration changes during an active lease
// (new provider row, raised global limit), Complete releases quotas from the
// persisted quota_reservations scopes and in_use returns to zero.
func TestRH_M1_022_QuotaReleaseUsesOriginalReservationScopes(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 60 * time.Second,
		Quotas:   map[string]int{"global": 10, "provider:codex": 10},
	})
	snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
	taskID := snap.ID

	fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")
	lease := claimOK(t, fd, "claim")
	startOK(t, fd, "start")

	requireQuota(t, db, "global", 10, 1, "baseline")
	requireQuota(t, db, "provider:codex", 10, 1, "baseline")
	if n := countReservations(t, db); n != 2 {
		t.Fatalf("baseline reservations = %d, want 2", n)
	}
	if n := countReservationsForAttempt(t, db, lease.AttemptID); n != 2 {
		t.Fatalf("baseline reservations for attempt = %d, want 2", n)
	}
	verifyQuotaInvariants(t, db)

	// Reconfigure quotas while the lease is active: add a new provider scope
	// and raise the global limit.
	db.UpsertQuota(t, "provider:qoder", 5)
	db.SetQuotaLimit(t, "global", 25)

	requireQuota(t, db, "global", 25, 1, "after reconfigure")
	requireQuota(t, db, "provider:codex", 10, 1, "after reconfigure")
	requireQuota(t, db, "provider:qoder", 5, 0, "after reconfigure")
	if n := countReservations(t, db); n != 2 {
		t.Fatalf("reservations after reconfigure = %d, want 2", n)
	}
	if n := countReservationsForAttempt(t, db, lease.AttemptID); n != 2 {
		t.Fatalf("reservations for attempt after reconfigure = %d, want 2", n)
	}
	verifyQuotaInvariants(t, db)

	env := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "succeeded"}, "complete after reconfigure")
	if !env.CompletionAccepted || env.CommittedTaskStatus != "succeeded" ||
		env.AttemptStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" {
		t.Fatalf("completion envelope = (committed=%s attempt=%s current=%s)",
			env.CommittedTaskStatus, env.AttemptStatus, env.CurrentTaskStatus)
	}

	// Release must use the original reservation scopes (global + provider:codex)
	// and leave the new provider:qoder scope and the new limits untouched.
	requireCounts(t, db, 1, 1, 0, 0, 4, "after complete")
	requireQuota(t, db, "global", 25, 0, "after complete")
	requireQuota(t, db, "provider:codex", 10, 0, "after complete")
	requireQuota(t, db, "provider:qoder", 5, 0, "after complete")
	requireTaskStatus(t, db, taskID, "succeeded", "after complete")
	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "RH-M1-022")
}
