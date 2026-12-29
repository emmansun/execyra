package integration

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/compete"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// 8.28 RH-M1-029: whenever a Task moves to a non-active status through a
// retrying Complete, a confirmed cancellation or Reconciler reclaim, the Task
// releases its current attempt (current_attempt_id NULL) in the same
// transaction that deletes the lease, attempts keeps every historical row, and
// the snapshot exposes current_attempt=null with latest_attempt pointing at the
// most recent attempt.
func TestRH_M1_029_CurrentAttemptLifecycle(t *testing.T) {
	c := compete.StartCase(t, "RH-029")
	db, api := startTestAPI(t, pgapi.APIConfig{LeaseTTL: 60 * time.Second})

	fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")

	// checkLatest asserts the snapshot exposes no active attempt/lease and a
	// latest_attempt with the expected terminal fields.
	checkLatest := func(snap taskSnapshotWire, attemptNo int32, status, errorCode, terminationResult string, confirmed bool, cleanup, label string) {
		t.Helper()
		la := snap.LatestAttempt
		if snap.CurrentAttempt != nil || snap.Lease != nil || la == nil {
			t.Fatalf("%s: snapshot = (current_set=%t lease_set=%t latest_set=%t), want (false, false, true)",
				label, snap.CurrentAttempt != nil, snap.Lease != nil, la != nil)
		}
		if la.AttemptNo != attemptNo || la.Status != status || la.TerminationConfirmed != confirmed ||
			la.ExecutionCleanupStatus != cleanup || la.FinishedAt == nil {
			t.Fatalf("%s: latest_attempt = (no=%d status=%s confirmed=%t cleanup=%s finished_set=%t), want (no=%d status=%s confirmed=%t cleanup=%s finished set)",
				label, la.AttemptNo, la.Status, la.TerminationConfirmed, la.ExecutionCleanupStatus,
				la.FinishedAt != nil, attemptNo, status, confirmed, cleanup)
		}
		gotErr := ""
		if la.ErrorCode != nil {
			gotErr = *la.ErrorCode
		}
		if gotErr != errorCode {
			t.Fatalf("%s: latest_attempt.error_code = %q, want %q", label, gotErr, errorCode)
		}
		gotTR := ""
		if la.TerminationResult != nil {
			gotTR = *la.TerminationResult
		}
		if gotTR != terminationResult {
			t.Fatalf("%s: latest_attempt.termination_result = %q, want %q", label, gotTR, terminationResult)
		}
	}

	// --- Path 1: Complete retry (retry_wait -> queued) up to exhausted failed.
	snapA := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
	taskA := snapA.ID

	leaseA1 := claimOK(t, fd, "claim A attempt 1")
	if leaseA1.TaskID != taskA || leaseA1.AttemptNo != 1 || leaseA1.Epoch != 1 {
		t.Fatalf("lease A1 = (task=%s attempt_no=%d epoch=%d), want (task %s, 1, 1)",
			leaseA1.TaskID, leaseA1.AttemptNo, leaseA1.Epoch, taskA)
	}
	startOK(t, fd, "start A attempt 1")
	envA1 := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "failed", ErrorCode: "timeout"}, "complete A attempt 1")
	if envA1.CommittedOutcome != "failed" || envA1.CommittedTaskStatus != "retry_wait" ||
		envA1.AttemptStatus != "failed" || envA1.ErrorCode != "timeout" ||
		!envA1.TerminationConfirmed || envA1.ExecutionCleanupStatus != "confirmed" ||
		len(envA1.ResultFingerprint) == 0 || envA1.CurrentTaskStatus != "retry_wait" ||
		envA1.IdempotentReplay {
		t.Fatalf("envelope A1 = (outcome=%s committed=%s attempt=%s error=%q confirmed=%t cleanup=%s fingerprint_len=%d current=%s replay=%t)",
			envA1.CommittedOutcome, envA1.CommittedTaskStatus, envA1.AttemptStatus, envA1.ErrorCode,
			envA1.TerminationConfirmed, envA1.ExecutionCleanupStatus, len(envA1.ResultFingerprint),
			envA1.CurrentTaskStatus, envA1.IdempotentReplay)
	}
	now := dbNow(t, db)
	taskRow := requireTaskStatus(t, db, taskA, "retry_wait", "task A after attempt 1 complete")
	if taskRow.CurrentAttemptID.Valid || !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "timeout" ||
		!taskRow.NextRunAt.After(now) {
		t.Fatalf("task A after attempt 1 = (current_set=%t error=%q next_run_future=%t), want (false, timeout, true)",
			taskRow.CurrentAttemptID.Valid, taskRow.ErrorCode.String, taskRow.NextRunAt.After(now))
	}
	attA1 := getAttemptRow(t, db, leaseA1.AttemptID)
	if attA1.TaskID != taskA || attA1.AttemptNo != 1 || attA1.Status != "failed" ||
		!attA1.ErrorCode.Valid || attA1.ErrorCode.String != "timeout" ||
		!attA1.TerminationConfirmed || attA1.ExecutionCleanupStatus != "confirmed" ||
		!attA1.CommittedTaskStatus.Valid || attA1.CommittedTaskStatus.String != "retry_wait" ||
		len(attA1.ResultFingerprint) == 0 || !bytes.Equal(attA1.ResultFingerprint, envA1.ResultFingerprint) ||
		!attA1.StartedAt.Valid || !attA1.FinishedAt.Valid {
		t.Fatalf("attempt A1 = (status=%s error=%q confirmed=%t cleanup=%s committed=%q fingerprint_match=%t)",
			attA1.Status, attA1.ErrorCode.String, attA1.TerminationConfirmed, attA1.ExecutionCleanupStatus,
			attA1.CommittedTaskStatus.String, bytes.Equal(attA1.ResultFingerprint, envA1.ResultFingerprint))
	}
	requireNoLease(t, db, taskA, "task A after attempt 1 complete")
	snapAfter := getTaskOK(t, api.URL, taskA)
	if snapAfter.Status != "retry_wait" {
		t.Fatalf("task A snapshot status = %s, want retry_wait", snapAfter.Status)
	}
	checkLatest(snapAfter, 1, "failed", "timeout", "", true, "confirmed", "task A after attempt 1 snapshot")
	evs := listEventsOK(t, api.URL, taskA, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskRetryScheduled,
	}, "task A attempt 1 events")
	requireEventSeqContiguous(t, evs, "", "task A attempt 1 events")
	requireAllEventsValid(t, evs, taskA, "task A attempt 1 events")
	assertCurrentAttemptConsistency(t, db, "8.28 A attempt 1")

	makeRetryDue(t, db, taskA)
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 0 || rec.Requeued != 1 {
		t.Fatalf("reconcile A requeue = (expired=%d requeued=%d), want (0, 1)", rec.ExpiredLeases, rec.Requeued)
	}
	taskRow = requireTaskStatus(t, db, taskA, "queued", "task A after requeue")
	if taskRow.CurrentAttemptID.Valid {
		t.Fatalf("task A after requeue current_attempt = %s, want NULL", taskRow.CurrentAttemptID.UUID)
	}
	requireNoLease(t, db, taskA, "task A after requeue")
	if n := countAttemptsForTask(t, db, taskA); n != 1 {
		t.Fatalf("task A attempts after requeue = %d, want 1", n)
	}
	evs = listEventsOK(t, api.URL, taskA, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted,
		events.KindTaskRetryScheduled, events.KindTaskRequeued,
	}, "task A requeue events")
	requireEventSeqContiguous(t, evs, "", "task A requeue events")
	requireAllEventsValid(t, evs, taskA, "task A requeue events")
	if evs[4].AttemptID != nil {
		t.Fatalf("task.requeued event attempt_id = %s, want null", evs[4].AttemptID)
	}
	snapAfter = getTaskOK(t, api.URL, taskA)
	if snapAfter.Status != "queued" {
		t.Fatalf("task A snapshot after requeue = %s, want queued", snapAfter.Status)
	}
	checkLatest(snapAfter, 1, "failed", "timeout", "", true, "confirmed", "task A after requeue snapshot")
	assertCurrentAttemptConsistency(t, db, "8.28 A requeued")

	// Second attempt retries again.
	leaseA2 := claimOK(t, fd, "claim A attempt 2")
	if leaseA2.TaskID != taskA || leaseA2.AttemptNo != 2 || leaseA2.Epoch != 2 {
		t.Fatalf("lease A2 = (task=%s attempt_no=%d epoch=%d), want (task %s, 2, 2)",
			leaseA2.TaskID, leaseA2.AttemptNo, leaseA2.Epoch, taskA)
	}
	startOK(t, fd, "start A attempt 2")
	envA2 := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "failed", ErrorCode: "timeout"}, "complete A attempt 2")
	if envA2.CommittedTaskStatus != "retry_wait" || envA2.AttemptStatus != "failed" ||
		envA2.ErrorCode != "timeout" || !envA2.TerminationConfirmed ||
		envA2.ExecutionCleanupStatus != "confirmed" || len(envA2.ResultFingerprint) == 0 ||
		envA2.CurrentTaskStatus != "retry_wait" {
		t.Fatalf("envelope A2 = (committed=%s attempt=%s error=%q confirmed=%t cleanup=%s current=%s)",
			envA2.CommittedTaskStatus, envA2.AttemptStatus, envA2.ErrorCode,
			envA2.TerminationConfirmed, envA2.ExecutionCleanupStatus, envA2.CurrentTaskStatus)
	}
	taskRow = requireTaskStatus(t, db, taskA, "retry_wait", "task A after attempt 2 complete")
	if taskRow.CurrentAttemptID.Valid {
		t.Fatalf("task A after attempt 2 current_attempt = %s, want NULL", taskRow.CurrentAttemptID.UUID)
	}
	attA2 := getAttemptRow(t, db, leaseA2.AttemptID)
	if attA2.AttemptNo != 2 || attA2.Status != "failed" ||
		!attA2.CommittedTaskStatus.Valid || attA2.CommittedTaskStatus.String != "retry_wait" ||
		!bytes.Equal(attA2.ResultFingerprint, envA2.ResultFingerprint) {
		t.Fatalf("attempt A2 = (no=%d status=%s committed=%q fingerprint_match=%t)",
			attA2.AttemptNo, attA2.Status, attA2.CommittedTaskStatus.String,
			bytes.Equal(attA2.ResultFingerprint, envA2.ResultFingerprint))
	}
	requireNoLease(t, db, taskA, "task A after attempt 2 complete")
	if n := countAttemptsForTask(t, db, taskA); n != 2 {
		t.Fatalf("task A attempts after attempt 2 = %d, want 2", n)
	}
	evs = listEventsOK(t, api.URL, taskA, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted,
		events.KindTaskRetryScheduled, events.KindTaskRequeued,
		events.KindTaskLeased, events.KindTaskStarted, events.KindTaskRetryScheduled,
	}, "task A attempt 2 events")
	requireEventSeqContiguous(t, evs, "", "task A attempt 2 events")
	requireAllEventsValid(t, evs, taskA, "task A attempt 2 events")
	snapAfter = getTaskOK(t, api.URL, taskA)
	checkLatest(snapAfter, 2, "failed", "timeout", "", true, "confirmed", "task A after attempt 2 snapshot")
	assertCurrentAttemptConsistency(t, db, "8.28 A attempt 2")

	makeRetryDue(t, db, taskA)
	rec = reconcileOnce(t, api)
	if rec.ExpiredLeases != 0 || rec.Requeued != 1 {
		t.Fatalf("reconcile A second requeue = (expired=%d requeued=%d), want (0, 1)", rec.ExpiredLeases, rec.Requeued)
	}
	requireTaskStatus(t, db, taskA, "queued", "task A after second requeue")
	evs = listEventsOK(t, api.URL, taskA, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted,
		events.KindTaskRetryScheduled, events.KindTaskRequeued,
		events.KindTaskLeased, events.KindTaskStarted, events.KindTaskRetryScheduled,
		events.KindTaskRequeued,
	}, "task A second requeue events")
	if evs[8].AttemptID != nil {
		t.Fatalf("second task.requeued event attempt_id = %s, want null", evs[8].AttemptID)
	}
	requireEventSeqContiguous(t, evs, "", "task A second requeue events")
	requireAllEventsValid(t, evs, taskA, "task A second requeue events")
	snapAfter = getTaskOK(t, api.URL, taskA)
	if snapAfter.Status != "queued" {
		t.Fatalf("task A snapshot after second requeue = %s, want queued", snapAfter.Status)
	}
	checkLatest(snapAfter, 2, "failed", "timeout", "", true, "confirmed", "task A after second requeue snapshot")

	// Third attempt exhausts retries and fails permanently.
	leaseA3 := claimOK(t, fd, "claim A attempt 3")
	if leaseA3.TaskID != taskA || leaseA3.AttemptNo != 3 || leaseA3.Epoch != 3 {
		t.Fatalf("lease A3 = (task=%s attempt_no=%d epoch=%d), want (task %s, 3, 3)",
			leaseA3.TaskID, leaseA3.AttemptNo, leaseA3.Epoch, taskA)
	}
	startOK(t, fd, "start A attempt 3")
	envA3 := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "failed", ErrorCode: "timeout"}, "complete A attempt 3")
	if envA3.CommittedTaskStatus != "failed" || envA3.AttemptStatus != "failed" ||
		envA3.ErrorCode != "timeout" || !envA3.TerminationConfirmed ||
		envA3.ExecutionCleanupStatus != "confirmed" || len(envA3.ResultFingerprint) == 0 ||
		envA3.CurrentTaskStatus != "failed" {
		t.Fatalf("envelope A3 = (committed=%s attempt=%s error=%q confirmed=%t cleanup=%s current=%s)",
			envA3.CommittedTaskStatus, envA3.AttemptStatus, envA3.ErrorCode,
			envA3.TerminationConfirmed, envA3.ExecutionCleanupStatus, envA3.CurrentTaskStatus)
	}
	taskRow = requireTaskStatus(t, db, taskA, "failed", "task A final")
	if taskRow.CurrentAttemptID.Valid || !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "timeout" {
		t.Fatalf("task A final = (current_set=%t error=%q), want (false, timeout)",
			taskRow.CurrentAttemptID.Valid, taskRow.ErrorCode.String)
	}
	attA3 := getAttemptRow(t, db, leaseA3.AttemptID)
	if attA3.AttemptNo != 3 || attA3.Status != "failed" ||
		!attA3.ErrorCode.Valid || attA3.ErrorCode.String != "timeout" ||
		!attA3.CommittedTaskStatus.Valid || attA3.CommittedTaskStatus.String != "failed" ||
		!bytes.Equal(attA3.ResultFingerprint, envA3.ResultFingerprint) ||
		!attA3.StartedAt.Valid || !attA3.FinishedAt.Valid {
		t.Fatalf("attempt A3 = (no=%d status=%s error=%q committed=%q fingerprint_match=%t)",
			attA3.AttemptNo, attA3.Status, attA3.ErrorCode.String, attA3.CommittedTaskStatus.String,
			bytes.Equal(attA3.ResultFingerprint, envA3.ResultFingerprint))
	}
	requireNoLease(t, db, taskA, "task A final")
	requireNoReservations(t, db, "task A final")
	requireInUse(t, db, "global", 0, "task A final")
	requireInUse(t, db, "provider:codex", 0, "task A final")
	if n := countAttemptsForTask(t, db, taskA); n != 3 {
		t.Fatalf("task A attempts final = %d, want 3", n)
	}
	// Every historical attempt row is kept with its own committed outcome.
	histA := []struct {
		id        uuid.UUID
		committed string
	}{
		{leaseA1.AttemptID, "retry_wait"},
		{leaseA2.AttemptID, "retry_wait"},
		{leaseA3.AttemptID, "failed"},
	}
	for i, h := range histA {
		row := getAttemptRow(t, db, h.id)
		if row.Status != "failed" || !row.CommittedTaskStatus.Valid ||
			row.CommittedTaskStatus.String != h.committed {
			t.Fatalf("task A history attempt %d = (status=%s committed=%q), want (failed, %s)",
				i+1, row.Status, row.CommittedTaskStatus.String, h.committed)
		}
	}
	snapAfter = getTaskOK(t, api.URL, taskA)
	if snapAfter.Status != "failed" || snapAfter.ErrorCode == nil || *snapAfter.ErrorCode != "timeout" {
		t.Fatalf("task A final snapshot = (status=%s error_code=%v), want (failed, timeout)",
			snapAfter.Status, snapAfter.ErrorCode)
	}
	checkLatest(snapAfter, 3, "failed", "timeout", "", true, "confirmed", "task A final snapshot")
	evs = listEventsOK(t, api.URL, taskA, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted,
		events.KindTaskRetryScheduled, events.KindTaskRequeued,
		events.KindTaskLeased, events.KindTaskStarted, events.KindTaskRetryScheduled,
		events.KindTaskRequeued,
		events.KindTaskLeased, events.KindTaskStarted, events.KindTaskFailed,
	}, "task A final events")
	requireEventSeqContiguous(t, evs, "", "task A final events")
	requireAllEventsValid(t, evs, taskA, "task A final events")
	fp := parseEventPayload(t, evs[11])
	if from, _ := payloadString(fp, "from_status"); from != "running" {
		t.Fatalf("task A task.failed from_status = %q, want running", from)
	}
	if to, _ := payloadString(fp, "to_status"); to != "failed" {
		t.Fatalf("task A task.failed to_status = %q, want failed", to)
	}
	if st, _ := payloadString(fp, "attempt_status"); st != "failed" {
		t.Fatalf("task A task.failed attempt_status = %q, want failed", st)
	}
	if oc, _ := payloadString(fp, "outcome"); oc != "failed" {
		t.Fatalf("task A task.failed outcome = %q, want failed", oc)
	}
	if ec, _ := payloadString(fp, "error_code"); ec != "timeout" {
		t.Fatalf("task A task.failed error_code = %q, want timeout", ec)
	}
	if ex, ok := payloadBool(fp, "retry_exhausted"); !ok || !ex {
		t.Fatalf("task A task.failed retry_exhausted = (%t,%t), want true", ex, ok)
	}
	if conf, ok := payloadBool(fp, "termination_confirmed"); !ok || !conf {
		t.Fatalf("task A task.failed termination_confirmed = (%t,%t), want true", conf, ok)
	}
	if cl, _ := payloadString(fp, "execution_cleanup_status"); cl != "confirmed" {
		t.Fatalf("task A task.failed execution_cleanup_status = %q, want confirmed", cl)
	}
	assertCurrentAttemptConsistency(t, db, "8.28 A final")
	requireDaemonNoContent(t, fd.Claim(), "claim with no queued tasks")

	// --- Path 2: cancel confirmation on an active attempt.
	snapB := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
	taskB := snapB.ID
	leaseB := claimOK(t, fd, "claim B attempt 1")
	if leaseB.TaskID != taskB || leaseB.AttemptNo != 1 || leaseB.Epoch != 1 {
		t.Fatalf("lease B = (task=%s attempt_no=%d epoch=%d), want (task %s, 1, 1)",
			leaseB.TaskID, leaseB.AttemptNo, leaseB.Epoch, taskB)
	}
	startOK(t, fd, "start B attempt 1")
	snapCancel, cancelStatus := cancelTaskOK(t, api.URL, taskB)
	if cancelStatus != http.StatusAccepted || snapCancel.Status != "cancelling" ||
		snapCancel.CurrentAttempt == nil || snapCancel.CurrentAttempt.ID != leaseB.AttemptID ||
		snapCancel.Lease == nil || snapCancel.CancelRequestedAt == nil {
		t.Fatalf("cancel B snapshot = (status_code=%d status=%s current_set=%t lease_set=%t cancel_requested_set=%t), want (202, cancelling, true, true, true)",
			cancelStatus, snapCancel.Status, snapCancel.CurrentAttempt != nil,
			snapCancel.Lease != nil, snapCancel.CancelRequestedAt != nil)
	}
	taskRow = requireTaskStatus(t, db, taskB, "cancelling", "task B cancelling")
	if !taskRow.CurrentAttemptID.Valid || taskRow.CurrentAttemptID.UUID != leaseB.AttemptID {
		t.Fatalf("task B cancelling current_attempt = (set=%t id=%s), want %s",
			taskRow.CurrentAttemptID.Valid, taskRow.CurrentAttemptID.UUID, leaseB.AttemptID)
	}
	if _, ok := getLeaseRow(t, db, taskB); !ok {
		t.Fatal("task B cancelling has no lease row")
	}
	if n := countReservationsForAttempt(t, db, leaseB.AttemptID); n != 2 {
		t.Fatalf("task B cancelling reservations = %d, want 2", n)
	}
	requireInUse(t, db, "global", 1, "task B cancelling")
	requireInUse(t, db, "provider:codex", 1, "task B cancelling")
	evs = listEventsOK(t, api.URL, taskB, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskCancelRequested,
	}, "task B cancelling events")
	requireEventSeqContiguous(t, evs, "", "task B cancelling events")
	requireAllEventsValid(t, evs, taskB, "task B cancelling events")
	assertCurrentAttemptConsistency(t, db, "8.28 B cancelling")

	envB := completeOK(t, fd, fakedaemon.CompleteOptions{
		LeaseOptions:      leaseB.Options(),
		Outcome:           "failed",
		ErrorCode:         "cancelled",
		TerminationResult: "graceful",
	}, "complete B cancel confirmation")
	if envB.CommittedOutcome != "failed" || envB.CommittedTaskStatus != "cancelled" ||
		envB.AttemptStatus != "cancelled" || envB.ErrorCode != "" ||
		envB.TerminationResult != "graceful" || !envB.TerminationConfirmed ||
		envB.ExecutionCleanupStatus != "confirmed" || len(envB.ResultFingerprint) == 0 ||
		envB.CurrentTaskStatus != "cancelled" || envB.IdempotentReplay {
		t.Fatalf("envelope B = (outcome=%s committed=%s attempt=%s error=%q term=%q confirmed=%t cleanup=%s fingerprint_len=%d current=%s replay=%t)",
			envB.CommittedOutcome, envB.CommittedTaskStatus, envB.AttemptStatus, envB.ErrorCode,
			envB.TerminationResult, envB.TerminationConfirmed, envB.ExecutionCleanupStatus,
			len(envB.ResultFingerprint), envB.CurrentTaskStatus, envB.IdempotentReplay)
	}
	taskRow = requireTaskStatus(t, db, taskB, "cancelled", "task B cancelled")
	if taskRow.CurrentAttemptID.Valid || taskRow.ErrorCode.Valid {
		t.Fatalf("task B cancelled = (current_set=%t error_set=%t), want (false, false)",
			taskRow.CurrentAttemptID.Valid, taskRow.ErrorCode.Valid)
	}
	requireNoLease(t, db, taskB, "task B cancelled")
	if n := countReservationsForAttempt(t, db, leaseB.AttemptID); n != 0 {
		t.Fatalf("task B cancelled reservations = %d, want 0", n)
	}
	requireInUse(t, db, "global", 0, "task B cancelled")
	requireInUse(t, db, "provider:codex", 0, "task B cancelled")
	attB := getAttemptRow(t, db, leaseB.AttemptID)
	if attB.Status != "cancelled" || attB.ErrorCode.Valid ||
		!attB.TerminationResult.Valid || attB.TerminationResult.String != "graceful" ||
		!attB.TerminationConfirmed || attB.ExecutionCleanupStatus != "confirmed" ||
		!attB.CommittedTaskStatus.Valid || attB.CommittedTaskStatus.String != "cancelled" ||
		!bytes.Equal(attB.ResultFingerprint, envB.ResultFingerprint) || !attB.FinishedAt.Valid {
		t.Fatalf("attempt B = (status=%s error_valid=%t term=%q confirmed=%t cleanup=%s committed=%q fingerprint_match=%t finished_set=%t)",
			attB.Status, attB.ErrorCode.Valid, attB.TerminationResult.String, attB.TerminationConfirmed,
			attB.ExecutionCleanupStatus, attB.CommittedTaskStatus.String,
			bytes.Equal(attB.ResultFingerprint, envB.ResultFingerprint), attB.FinishedAt.Valid)
	}
	snapAfter = getTaskOK(t, api.URL, taskB)
	if snapAfter.Status != "cancelled" || snapAfter.ErrorCode != nil {
		t.Fatalf("task B snapshot = (status=%s error_code=%v), want (cancelled, nil)",
			snapAfter.Status, snapAfter.ErrorCode)
	}
	checkLatest(snapAfter, 1, "cancelled", "", "graceful", true, "confirmed", "task B cancelled snapshot")
	evs = listEventsOK(t, api.URL, taskB, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted,
		events.KindTaskCancelRequested, events.KindTaskCancelled,
	}, "task B cancelled events")
	requireEventSeqContiguous(t, evs, "", "task B cancelled events")
	requireAllEventsValid(t, evs, taskB, "task B cancelled events")
	if evs[4].AttemptID == nil || *evs[4].AttemptID != leaseB.AttemptID {
		t.Fatalf("task B task.cancelled attempt_id = %v, want %s", evs[4].AttemptID, leaseB.AttemptID)
	}
	cp := parseEventPayload(t, evs[4])
	if from, _ := payloadString(cp, "from_status"); from != "cancelling" {
		t.Fatalf("task B task.cancelled from_status = %q, want cancelling", from)
	}
	if to, _ := payloadString(cp, "to_status"); to != "cancelled" {
		t.Fatalf("task B task.cancelled to_status = %q, want cancelled", to)
	}
	if st, _ := payloadString(cp, "attempt_status"); st != "cancelled" {
		t.Fatalf("task B task.cancelled attempt_status = %q, want cancelled", st)
	}
	if oc, _ := payloadString(cp, "outcome"); oc != "failed" {
		t.Fatalf("task B task.cancelled outcome = %q, want failed", oc)
	}
	if tr, _ := payloadString(cp, "termination_result"); tr != "graceful" {
		t.Fatalf("task B task.cancelled termination_result = %q, want graceful", tr)
	}
	if conf, ok := payloadBool(cp, "termination_confirmed"); !ok || !conf {
		t.Fatalf("task B task.cancelled termination_confirmed = (%t,%t), want true", conf, ok)
	}
	if cl, _ := payloadString(cp, "execution_cleanup_status"); cl != "confirmed" {
		t.Fatalf("task B task.cancelled execution_cleanup_status = %q, want confirmed", cl)
	}
	assertCurrentAttemptConsistency(t, db, "8.28 B cancelled")

	// --- Path 3: Reconciler reclaim (retry_wait -> queued) and exhausted fail.
	snapC := createTaskWith(t, api.URL, map[string]any{"max_attempts": 2, "priority": 0})
	taskC := snapC.ID
	leaseC := claimOK(t, fd, "claim C attempt 1")
	if leaseC.TaskID != taskC || leaseC.AttemptNo != 1 || leaseC.Epoch != 1 {
		t.Fatalf("lease C = (task=%s attempt_no=%d epoch=%d), want (task %s, 1, 1)",
			leaseC.TaskID, leaseC.AttemptNo, leaseC.Epoch, taskC)
	}
	startOK(t, fd, "start C attempt 1")
	expireLeaseNow(t, db, taskC)
	rec = reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 || rec.Requeued != 0 {
		t.Fatalf("reconcile C expiry = (expired=%d requeued=%d), want (1, 0)", rec.ExpiredLeases, rec.Requeued)
	}
	taskRow = requireTaskStatus(t, db, taskC, "retry_wait", "task C after lease expiry")
	if taskRow.CurrentAttemptID.Valid || !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "lease_expired" {
		t.Fatalf("task C after lease expiry = (current_set=%t error=%q), want (false, lease_expired)",
			taskRow.CurrentAttemptID.Valid, taskRow.ErrorCode.String)
	}
	requireNoLease(t, db, taskC, "task C after lease expiry")
	if n := countReservationsForAttempt(t, db, leaseC.AttemptID); n != 0 {
		t.Fatalf("task C reservations after lease expiry = %d, want 0", n)
	}
	requireInUse(t, db, "global", 0, "task C after lease expiry")
	requireInUse(t, db, "provider:codex", 0, "task C after lease expiry")
	attC1 := getAttemptRow(t, db, leaseC.AttemptID)
	if attC1.Status != "lease_expired" ||
		!attC1.ErrorCode.Valid || attC1.ErrorCode.String != "lease_expired" ||
		!attC1.CommittedTaskStatus.Valid || attC1.CommittedTaskStatus.String != "retry_wait" ||
		len(attC1.ResultFingerprint) != 0 || attC1.TerminationConfirmed ||
		attC1.ExecutionCleanupStatus != "unknown" ||
		!attC1.StartedAt.Valid || !attC1.FinishedAt.Valid {
		t.Fatalf("attempt C1 = (status=%s error=%q committed=%q fingerprint_len=%d confirmed=%t cleanup=%s)",
			attC1.Status, attC1.ErrorCode.String, attC1.CommittedTaskStatus.String,
			len(attC1.ResultFingerprint), attC1.TerminationConfirmed, attC1.ExecutionCleanupStatus)
	}
	snapAfter = getTaskOK(t, api.URL, taskC)
	if snapAfter.Status != "retry_wait" {
		t.Fatalf("task C snapshot after lease expiry = %s, want retry_wait", snapAfter.Status)
	}
	checkLatest(snapAfter, 1, "lease_expired", "lease_expired", "", false, "unknown", "task C after lease expiry snapshot")
	evs = listEventsOK(t, api.URL, taskC, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskRetryScheduled,
	}, "task C lease expiry events")
	requireEventSeqContiguous(t, evs, "", "task C lease expiry events")
	requireAllEventsValid(t, evs, taskC, "task C lease expiry events")
	ep := parseEventPayload(t, evs[3])
	if st, _ := payloadString(ep, "attempt_status"); st != "lease_expired" {
		t.Fatalf("task C reclaim retry_scheduled attempt_status = %q, want lease_expired", st)
	}
	if ec, _ := payloadString(ep, "error_code"); ec != "lease_expired" {
		t.Fatalf("task C reclaim retry_scheduled error_code = %q, want lease_expired", ec)
	}
	if conf, ok := payloadBool(ep, "termination_confirmed"); !ok || conf {
		t.Fatalf("task C reclaim retry_scheduled termination_confirmed = (%t,%t), want false", conf, ok)
	}
	if cl, _ := payloadString(ep, "execution_cleanup_status"); cl != "unknown" {
		t.Fatalf("task C reclaim retry_scheduled execution_cleanup_status = %q, want unknown", cl)
	}
	assertCurrentAttemptConsistency(t, db, "8.28 C retry_wait")

	makeRetryDue(t, db, taskC)
	rec = reconcileOnce(t, api)
	if rec.ExpiredLeases != 0 || rec.Requeued != 1 {
		t.Fatalf("reconcile C requeue = (expired=%d requeued=%d), want (0, 1)", rec.ExpiredLeases, rec.Requeued)
	}
	taskRow = requireTaskStatus(t, db, taskC, "queued", "task C after requeue")
	if taskRow.CurrentAttemptID.Valid {
		t.Fatalf("task C after requeue current_attempt = %s, want NULL", taskRow.CurrentAttemptID.UUID)
	}
	requireNoLease(t, db, taskC, "task C after requeue")
	if n := countAttemptsForTask(t, db, taskC); n != 1 {
		t.Fatalf("task C attempts after requeue = %d, want 1", n)
	}
	evs = listEventsOK(t, api.URL, taskC, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted,
		events.KindTaskRetryScheduled, events.KindTaskRequeued,
	}, "task C requeue events")
	requireEventSeqContiguous(t, evs, "", "task C requeue events")
	requireAllEventsValid(t, evs, taskC, "task C requeue events")
	if evs[4].AttemptID != nil {
		t.Fatalf("task C task.requeued attempt_id = %s, want null", evs[4].AttemptID)
	}
	snapAfter = getTaskOK(t, api.URL, taskC)
	if snapAfter.Status != "queued" {
		t.Fatalf("task C snapshot after requeue = %s, want queued", snapAfter.Status)
	}
	checkLatest(snapAfter, 1, "lease_expired", "lease_expired", "", false, "unknown", "task C after requeue snapshot")
	assertCurrentAttemptConsistency(t, db, "8.28 C requeued")

	// Task D outranks queued task C and exhausts its single attempt via lease expiry.
	snapD := createTaskWith(t, api.URL, map[string]any{"max_attempts": 1, "priority": 10})
	taskD := snapD.ID
	leaseD := claimOK(t, fd, "claim D attempt 1")
	if leaseD.TaskID != taskD || leaseD.AttemptNo != 1 || leaseD.Epoch != 1 {
		t.Fatalf("lease D = (task=%s attempt_no=%d epoch=%d), want (task %s, 1, 1)",
			leaseD.TaskID, leaseD.AttemptNo, leaseD.Epoch, taskD)
	}
	startOK(t, fd, "start D attempt 1")
	expireLeaseNow(t, db, taskD)
	rec = reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 || rec.Requeued != 0 {
		t.Fatalf("reconcile D expiry = (expired=%d requeued=%d), want (1, 0)", rec.ExpiredLeases, rec.Requeued)
	}
	taskRow = requireTaskStatus(t, db, taskD, "failed", "task D after lease expiry")
	if taskRow.CurrentAttemptID.Valid || !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "lease_expired" {
		t.Fatalf("task D after lease expiry = (current_set=%t error=%q), want (false, lease_expired)",
			taskRow.CurrentAttemptID.Valid, taskRow.ErrorCode.String)
	}
	requireNoLease(t, db, taskD, "task D after lease expiry")
	if n := countReservationsForAttempt(t, db, leaseD.AttemptID); n != 0 {
		t.Fatalf("task D reservations after lease expiry = %d, want 0", n)
	}
	requireInUse(t, db, "global", 0, "task D after lease expiry")
	requireInUse(t, db, "provider:codex", 0, "task D after lease expiry")
	attD1 := getAttemptRow(t, db, leaseD.AttemptID)
	if attD1.Status != "lease_expired" ||
		!attD1.ErrorCode.Valid || attD1.ErrorCode.String != "lease_expired" ||
		!attD1.CommittedTaskStatus.Valid || attD1.CommittedTaskStatus.String != "failed" ||
		len(attD1.ResultFingerprint) != 0 || attD1.TerminationConfirmed ||
		attD1.ExecutionCleanupStatus != "unknown" ||
		!attD1.StartedAt.Valid || !attD1.FinishedAt.Valid {
		t.Fatalf("attempt D1 = (status=%s error=%q committed=%q fingerprint_len=%d confirmed=%t cleanup=%s)",
			attD1.Status, attD1.ErrorCode.String, attD1.CommittedTaskStatus.String,
			len(attD1.ResultFingerprint), attD1.TerminationConfirmed, attD1.ExecutionCleanupStatus)
	}
	snapAfter = getTaskOK(t, api.URL, taskD)
	if snapAfter.Status != "failed" || snapAfter.ErrorCode == nil || *snapAfter.ErrorCode != "lease_expired" {
		t.Fatalf("task D snapshot = (status=%s error_code=%v), want (failed, lease_expired)",
			snapAfter.Status, snapAfter.ErrorCode)
	}
	checkLatest(snapAfter, 1, "lease_expired", "lease_expired", "", false, "unknown", "task D failed snapshot")
	evs = listEventsOK(t, api.URL, taskD, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskFailed,
	}, "task D failed events")
	requireEventSeqContiguous(t, evs, "", "task D failed events")
	requireAllEventsValid(t, evs, taskD, "task D failed events")
	dp := parseEventPayload(t, evs[3])
	if st, _ := payloadString(dp, "attempt_status"); st != "lease_expired" {
		t.Fatalf("task D task.failed attempt_status = %q, want lease_expired", st)
	}
	if ec, _ := payloadString(dp, "error_code"); ec != "lease_expired" {
		t.Fatalf("task D task.failed error_code = %q, want lease_expired", ec)
	}
	if ex, ok := payloadBool(dp, "retry_exhausted"); !ok || !ex {
		t.Fatalf("task D task.failed retry_exhausted = (%t,%t), want true", ex, ok)
	}
	if conf, ok := payloadBool(dp, "termination_confirmed"); !ok || conf {
		t.Fatalf("task D task.failed termination_confirmed = (%t,%t), want false", conf, ok)
	}
	if cl, _ := payloadString(dp, "execution_cleanup_status"); cl != "unknown" {
		t.Fatalf("task D task.failed execution_cleanup_status = %q, want unknown", cl)
	}
	requirePayloadKeysAbsent(t, dp, []string{"outcome", "termination_result"}, "task D task.failed payload")

	// Reclaiming D left queued task C untouched.
	snapCAfter := getTaskOK(t, api.URL, taskC)
	if snapCAfter.Status != "queued" {
		t.Fatalf("task C snapshot after D failed = %s, want queued", snapCAfter.Status)
	}
	checkLatest(snapCAfter, 1, "lease_expired", "lease_expired", "", false, "unknown", "task C snapshot after D failed")

	requireNoLeases(t, db, "8.28 final")
	requireNoReservations(t, db, "8.28 final")
	requireInUse(t, db, "global", 0, "8.28 final")
	requireInUse(t, db, "provider:codex", 0, "8.28 final")
	requireCounts(t, db, 6, 6, 0, 0, 26, "8.28 final")
	rowA := getTaskRow(t, db, taskA)
	rowB := getTaskRow(t, db, taskB)
	rowC := getTaskRow(t, db, taskC)
	rowD := getTaskRow(t, db, taskD)
	lifecycleOK := rowA.Status == "failed" && !rowA.CurrentAttemptID.Valid &&
		rowB.Status == "cancelled" && !rowB.CurrentAttemptID.Valid &&
		rowC.Status == "queued" && !rowC.CurrentAttemptID.Valid &&
		rowD.Status == "failed" && !rowD.CurrentAttemptID.Valid &&
		snapCAfter.CurrentAttempt == nil && snapCAfter.Lease == nil &&
		snapCAfter.LatestAttempt != nil && snapCAfter.LatestAttempt.AttemptNo == 1 &&
		snapCAfter.LatestAttempt.Status == "lease_expired" &&
		countAttempts(t, db) == 6 && countClaimRequests(t, db) == 6 &&
		countLeases(t, db) == 0 && countReservations(t, db) == 0 && countEvents(t, db) == 26 &&
		quotaInUse(t, db, "global") == 0 && quotaInUse(t, db, "provider:codex") == 0
	c.Assert("RH-029 current_attempt released on every terminal path", lifecycleOK,
		fmt.Sprintf("A=(%s current_set=%t) B=(%s current_set=%t) C=(%s current_set=%t latest=%v) D=(%s current_set=%t) attempts=%d claims=%d leases=%d reservations=%d events=%d",
			rowA.Status, rowA.CurrentAttemptID.Valid, rowB.Status, rowB.CurrentAttemptID.Valid,
			rowC.Status, rowC.CurrentAttemptID.Valid, snapCAfter.LatestAttempt != nil,
			rowD.Status, rowD.CurrentAttemptID.Valid, countAttempts(t, db), countClaimRequests(t, db),
			countLeases(t, db), countReservations(t, db), countEvents(t, db)), "RH-029")
	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "8.28 final")
}

// 8.29 RH-M1-030: a lease issued under key_version=1 is settled, the k1
// secret is removed while only k2 remains (the startup self-check passes
// because no active lease references k1), and replaying the historical
// request_id returns 409 CLAIM_SETTLED without issuing a token or restoring
// ownership.
func TestRH_M1_030_SecretRotationAfterClaimSettlement(t *testing.T) {
	s1 := []byte(pg.DefaultLeaseSecret)
	s2 := []byte("fedcba9876543210fedcba9876543210")

	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseSecret:     s1,
		LeaseKeyVersion: 1,
	})
	taskID := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3}).ID

	inc := uuid.New()
	regRes, regErr := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
	if !wireStatusIs(regRes, regErr, http.StatusOK) {
		t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
	}
	reqID := uuid.NewString()
	claimRes, claimErr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, reqID)
	if !wireStatusIs(claimRes, claimErr, http.StatusOK) {
		t.Fatalf("claim with k1: %s", wireSummary(claimRes, claimErr))
	}
	lease := decodeWire[wireClaimResponse](t, claimRes, "claim with k1")
	if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 ||
		lease.TaskStatus != "leased" || lease.CancelRequested || lease.Token == "" {
		t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d status=%s cancel=%t token_set=%t)",
			lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus,
			lease.CancelRequested, lease.Token != "")
	}
	if v, ok := scheduler.ParseTokenVersion(lease.Token); !ok || v != 1 {
		t.Fatalf("lease token version = (%d, %t), want (1, true)", v, ok)
	}
	leaseRow, ok := getLeaseRow(t, db, taskID)
	if !ok || leaseRow.KeyVersion != 1 {
		t.Fatalf("lease row: exists=%t key_version=%d, want 1", ok, leaseRow.KeyVersion)
	}
	att := getAttemptRow(t, db, lease.AttemptID)
	if att.LeaseKeyVersion != 1 {
		t.Fatalf("attempt lease_key_version = %d, want 1", att.LeaseKeyVersion)
	}

	startRes, startErr := rawStartFor(api.URL, pg.DefaultDaemonToken, inc, lease)
	if !wireStatusIs(startRes, startErr, http.StatusOK) {
		t.Fatalf("start with k1: %s", wireSummary(startRes, startErr))
	}
	compRes, compErr := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, "succeeded", "", "")
	if !wireStatusIs(compRes, compErr, http.StatusOK) {
		t.Fatalf("complete with k1: %s", wireSummary(compRes, compErr))
	}
	env := decodeWire[fakedaemon.CompletionEnvelope](t, compRes, "complete with k1")
	if env.CommittedOutcome != "succeeded" || env.CommittedTaskStatus != "succeeded" ||
		env.AttemptStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" {
		t.Fatalf("completion envelope = (outcome=%s committed=%s attempt=%s current=%s)",
			env.CommittedOutcome, env.CommittedTaskStatus, env.AttemptStatus, env.CurrentTaskStatus)
	}
	requireTaskStatus(t, db, taskID, "succeeded", "task after k1 settlement")
	requireNoLease(t, db, taskID, "after k1 settlement")
	requireNoReservations(t, db, "after k1 settlement")
	requireInUse(t, db, "global", 0, "after k1 settlement")
	requireInUse(t, db, "provider:codex", 0, "after k1 settlement")
	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskSucceeded,
	}, "after k1 settlement events")
	requireEventSeqContiguous(t, evs, "", "after k1 settlement events")
	requireAllEventsValid(t, evs, taskID, "after k1 settlement events")
	requireCounts(t, db, 1, 1, 0, 0, 4, "after k1 settlement")
	baseTask := getTaskRow(t, db, taskID)
	baseAttempt := getAttemptRow(t, db, lease.AttemptID)

	// Rotate to k2 only: with no active lease referencing k1 the startup
	// self-check passes and the removed secret is never needed again.
	api2 := api.RestartWithConfig(t, pgapi.APIConfig{
		LeaseSecret:     s2,
		LeaseKeyVersion: 2,
	})
	onlyK2 := map[int][]byte{2: s2}
	if err := store.VerifyLeaseKeyInvariants(context.Background(), db.Pool, onlyK2); err != nil {
		t.Fatalf("VerifyLeaseKeyInvariants with k2 only after settlement: %v", err)
	}
	verifyLeaseKeyInvariants(t, db, api2.Config.LeaseSecrets())
	if snap := getTaskOK(t, api2.URL, taskID); snap.Status != "succeeded" ||
		snap.CurrentAttempt != nil || snap.Lease != nil {
		t.Fatalf("settled snapshot after rotation = (status=%s current_set=%t lease_set=%t), want (succeeded, false, false)",
			snap.Status, snap.CurrentAttempt != nil, snap.Lease != nil)
	}

	// Replaying the settled request_id must not issue a token or restore ownership.
	replayRes, replayErr := rawClaim(api2.URL, pg.DefaultDaemonToken, inc, reqID)
	if !wireErrorIs(replayRes, replayErr, http.StatusConflict, "CLAIM_SETTLED") {
		t.Fatalf("settled replay: %s, want 409 CLAIM_SETTLED", wireSummary(replayRes, replayErr))
	}
	errEnv := requireError(t, replayRes, http.StatusConflict, "CLAIM_SETTLED", "settled replay")
	requireDetailString(t, errEnv, "task_id", taskID.String(), "settled replay")
	requireDetailString(t, errEnv, "attempt_id", lease.AttemptID.String(), "settled replay")
	requireDetailString(t, errEnv, "attempt_status", "succeeded", "settled replay")
	requireDetailString(t, errEnv, "task_status", "succeeded", "settled replay")
	if payloadHasKey(errEnv.Error.Details, "error_code") {
		t.Fatal("settled replay details unexpectedly carry error_code")
	}
	requireNoForbidden(t, string(replayRes.Body), map[string]string{
		"old_lease_token":     lease.Token,
		"removed_secret_k1":   string(s1),
		"active_secret_k2":    string(s2),
		"completion_accepted": "completion_accepted",
		"result_fingerprint":  "result_fingerprint",
	}, "settled replay body")
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, "after settled replay: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, "after settled replay: attempt")
	requireCounts(t, db, 1, 1, 0, 0, 4, "after settled replay")
	requireNoLease(t, db, taskID, "after settled replay")
	requireNoReservations(t, db, "after settled replay")
	requireInUse(t, db, "global", 0, "after settled replay")
	requireInUse(t, db, "provider:codex", 0, "after settled replay")
	evsAfter := listEventsOK(t, api2.URL, taskID, "")
	requireEventKinds(t, evsAfter, []events.Kind{
		events.KindTaskCreated, events.KindTaskLeased, events.KindTaskStarted, events.KindTaskSucceeded,
	}, "after settled replay events")
	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "8.29 final")
}
