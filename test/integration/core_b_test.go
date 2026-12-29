package integration

import (
	"net/http"
	"testing"
	"time"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// 8.4 RH-004: an old executor's credentials stop working once its lease
// expires and the task is reclaimed; the new owner completes the task.
func TestRH004_FencingOldOwnerRejected(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 1 * time.Second,
		Quotas:   map[string]int{"global": 100, "provider:codex": 100},
	})
	taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)

	fdA := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:  api.URL,
		DaemonID: pg.DefaultDaemonID,
		Token:    pg.DefaultDaemonToken,
	})
	registerOK(t, fdA, "register daemon-1")
	leaseA := claimOK(t, fdA, "claim epoch 1")
	if leaseA.TaskID != taskID || leaseA.Epoch != 1 || leaseA.AttemptNo != 1 {
		t.Fatalf("leaseA = (task=%s, epoch=%d, attempt_no=%d), want (task=%s, epoch=1, attempt_no=1)",
			leaseA.TaskID, leaseA.Epoch, leaseA.AttemptNo, taskID)
	}

	// A holds the lease with no heartbeats until the short TTL expires.
	waitLeaseExpired(t, db, taskID)
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 {
		t.Fatalf("expire pass ExpiredLeases = %d, want 1", rec.ExpiredLeases)
	}

	attempt1 := getAttemptRow(t, db, leaseA.AttemptID)
	if attempt1.Status != "lease_expired" ||
		!attempt1.ErrorCode.Valid || attempt1.ErrorCode.String != "lease_expired" ||
		attempt1.TerminationConfirmed || attempt1.ExecutionCleanupStatus != "unknown" ||
		!attempt1.CommittedTaskStatus.Valid || attempt1.CommittedTaskStatus.String != "retry_wait" ||
		len(attempt1.ResultFingerprint) != 0 {
		t.Fatalf("attempt1 = (status=%s, confirmed=%t, cleanup=%s), want lease_expired/unknown/retry_wait",
			attempt1.Status, attempt1.TerminationConfirmed, attempt1.ExecutionCleanupStatus)
	}
	reclaimed := requireTaskStatus(t, db, taskID, "retry_wait", "reclaimed task")
	if !reclaimed.ErrorCode.Valid || reclaimed.ErrorCode.String != "lease_expired" {
		t.Fatalf("reclaimed task error_code = %q, want lease_expired", reclaimed.ErrorCode.String)
	}
	if reclaimed.CurrentAttemptID.Valid {
		t.Fatalf("reclaimed task current_attempt_id is still set")
	}
	requireNoLease(t, db, taskID, "reclaimed task")
	requireNoReservations(t, db, "reclaimed task")
	if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
		t.Fatalf("quota in_use after reclaim = (%d,%d), want (0,0)",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
	}

	// Due retry_wait task is promoted and claimed by B with epoch 2.
	makeRetryDue(t, db, taskID)
	rec2 := reconcileOnce(t, api)
	if rec2.Requeued != 1 {
		t.Fatalf("requeue pass Requeued = %d, want 1", rec2.Requeued)
	}
	requireTaskStatus(t, db, taskID, "queued", "requeued task")

	fdB := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:  api.URL,
		DaemonID: pg.DefaultDaemonID2,
		Token:    pg.DefaultDaemonToken2,
	})
	registerOK(t, fdB, "register daemon-2")
	leaseB := claimOK(t, fdB, "claim epoch 2")
	if leaseB.TaskID != taskID || leaseB.Epoch != 2 || leaseB.AttemptNo != 2 {
		t.Fatalf("leaseB = (task=%s, epoch=%d, attempt_no=%d), want (task=%s, epoch=2, attempt_no=2)",
			leaseB.TaskID, leaseB.Epoch, leaseB.AttemptNo, taskID)
	}
	if leaseB.AttemptID == leaseA.AttemptID {
		t.Fatalf("epoch 2 reused the old attempt id")
	}

	// Baseline for the "old owner writes nothing" assertions.
	baseTask := getTaskRow(t, db, taskID)
	baseAttemptA := getAttemptRow(t, db, leaseA.AttemptID)
	baseAttemptB := getAttemptRow(t, db, leaseB.AttemptID)
	baseLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("lease row missing after epoch 2 claim")
	}
	baseEvents := countEventsForTask(t, db, taskID)
	if baseEvents != 4 {
		t.Fatalf("events after epoch 2 claim = %d, want 4 (leased, retry_scheduled, requeued, leased)", baseEvents)
	}

	requireStaleOldOwner := func(resp *fakedaemon.Response, label string) {
		t.Helper()
		if resp == nil || resp.Err != nil {
			t.Fatalf("%s: %s", label, daemonSummary(resp))
		}
		if resp.StatusCode != http.StatusConflict || resp.Error == nil ||
			(resp.Error.Code != "STALE_LEASE" && resp.Error.Code != "STALE_INCARNATION") {
			t.Fatalf("%s: got %s, want 409 STALE_LEASE or STALE_INCARNATION", label, daemonSummary(resp))
		}
	}
	oldOpts := leaseA.Options()
	requireStaleOldOwner(fdA.HeartbeatWith(oldOpts), "old owner heartbeat")
	requireStaleOldOwner(fdA.StartWith(oldOpts), "old owner start")
	requireStaleOldOwner(fdA.CompleteWith(fakedaemon.CompleteOptions{
		LeaseOptions: oldOpts,
		Outcome:      "succeeded",
	}), "old owner complete")

	requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, "old owner rejected: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, leaseA.AttemptID), baseAttemptA, "old owner rejected: attempt A")
	requireAttemptRowEqual(t, getAttemptRow(t, db, leaseB.AttemptID), baseAttemptB, "old owner rejected: attempt B")
	curLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("lease row disappeared after old owner attempts")
	}
	requireLeaseRowEqual(t, curLease, baseLease, "old owner rejected: lease")
	if n := countEventsForTask(t, db, taskID); n != baseEvents {
		t.Fatalf("events after old owner attempts = %d, want %d", n, baseEvents)
	}
	if countReservations(t, db) != 2 || quotaInUse(t, db, "global") != 1 || quotaInUse(t, db, "provider:codex") != 1 {
		t.Fatalf("quota state changed by old owner attempts: reservations=%d global=%d provider:codex=%d",
			countReservations(t, db), quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
	}

	// B completes; the task reaches a consistent terminal state.
	startOK(t, fdB, "start epoch 2")
	env := completeOK(t, fdB, fakedaemon.CompleteOptions{Outcome: "succeeded"}, "complete epoch 2")
	if env.CommittedTaskStatus != "succeeded" || env.AttemptStatus != "succeeded" ||
		env.AttemptID != leaseB.AttemptID.String() || env.CurrentTaskStatus != "succeeded" {
		t.Fatalf("complete envelope = (committed=%s, attempt_status=%s, current=%s), want succeeded",
			env.CommittedTaskStatus, env.AttemptStatus, env.CurrentTaskStatus)
	}
	finalTask := requireTaskStatus(t, db, taskID, "succeeded", "final task")
	if finalTask.CurrentAttemptID.Valid {
		t.Fatalf("final task current_attempt_id is still set")
	}
	if n := countAttempts(t, db); n != 2 {
		t.Fatalf("attempts after final completion = %d, want 2", n)
	}
	requireNoLeases(t, db, "final")
	requireNoReservations(t, db, "final")
	if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
		t.Fatalf("quota in_use after final completion = (%d,%d), want (0,0)",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
	}

	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskLeased,
		events.KindTaskRetryScheduled,
		events.KindTaskRequeued,
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskSucceeded,
	}, "fencing task events")
	requireEventSeqContiguous(t, evs, "", "fencing task events")
	requireAllEventsValid(t, evs, taskID, "fencing task events")

	assertCurrentAttemptConsistency(t, db, "fencing final")
	verifyQuotaInvariants(t, db)
}

// 8.5 RH-003 (server side): a daemon that stops heartbeating loses its lease
// on expiry; the attempt becomes lease_expired, the task retries within
// max_attempts with the expected backoff, and fails once attempts are
// exhausted.
func TestRH003_LeaseExpiryRecovery(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 1 * time.Second,
		Quotas:   map[string]int{"global": 100, "provider:codex": 100},
	})
	taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 2, 0)

	fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")
	lease1 := claimOK(t, fd, "claim attempt 1")
	if lease1.TaskID != taskID || lease1.AttemptNo != 1 || lease1.Epoch != 1 {
		t.Fatalf("lease1 = (task=%s, attempt_no=%d, epoch=%d), want (task=%s, 1, 1)",
			lease1.TaskID, lease1.AttemptNo, lease1.Epoch, taskID)
	}
	startOK(t, fd, "start attempt 1")

	// Daemon stops heartbeating: short TTL expires and the reconciler recovers.
	waitLeaseExpired(t, db, taskID)
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 {
		t.Fatalf("expiry pass ExpiredLeases = %d, want 1", rec.ExpiredLeases)
	}

	attempt1 := getAttemptRow(t, db, lease1.AttemptID)
	if attempt1.Status != "lease_expired" {
		t.Fatalf("attempt1 status = %q, want lease_expired", attempt1.Status)
	}
	if !attempt1.ErrorCode.Valid || attempt1.ErrorCode.String != "lease_expired" {
		t.Fatalf("attempt1 error_code = %q, want lease_expired", attempt1.ErrorCode.String)
	}
	if attempt1.TerminationConfirmed || attempt1.ExecutionCleanupStatus != "unknown" {
		t.Fatalf("attempt1 = (confirmed=%t, cleanup=%s), want (false, unknown)",
			attempt1.TerminationConfirmed, attempt1.ExecutionCleanupStatus)
	}
	if len(attempt1.ResultFingerprint) != 0 {
		t.Fatalf("attempt1 has non-empty result_fingerprint")
	}
	if !attempt1.StartedAt.Valid || !attempt1.FinishedAt.Valid {
		t.Fatalf("attempt1 timestamps = (started=%t, finished=%t), want both set",
			attempt1.StartedAt.Valid, attempt1.FinishedAt.Valid)
	}
	if !attempt1.CommittedTaskStatus.Valid || attempt1.CommittedTaskStatus.String != "retry_wait" {
		t.Fatalf("attempt1 committed_task_status = %q, want retry_wait", attempt1.CommittedTaskStatus.String)
	}

	retryTask := requireTaskStatus(t, db, taskID, "retry_wait", "retry task after attempt1")
	if !retryTask.ErrorCode.Valid || retryTask.ErrorCode.String != "lease_expired" {
		t.Fatalf("retry task error_code = %q, want lease_expired", retryTask.ErrorCode.String)
	}
	if retryTask.CurrentAttemptID.Valid {
		t.Fatalf("retry task current_attempt_id is still set")
	}
	requireNoLeases(t, db, "attempt1 expiry")
	requireNoReservations(t, db, "attempt1 expiry")
	if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
		t.Fatalf("quota in_use after expiry = (%d,%d), want (0,0)",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
	}

	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskRetryScheduled,
	}, "attempt1 events")
	requireEventSeqContiguous(t, evs, "", "attempt1 events")
	requireAllEventsValid(t, evs, taskID, "attempt1 events")

	scheduled := evs[2]
	if scheduled.AttemptID == nil || *scheduled.AttemptID != lease1.AttemptID {
		t.Fatalf("task.retry_scheduled attempt_id does not match attempt1")
	}
	sp := parseEventPayload(t, scheduled)
	if base, ok := payloadInt64(sp, "base_delay_ms"); !ok || base != 30000 {
		t.Fatalf("retry_scheduled base_delay_ms = (%d,%t), want 30000", base, ok)
	}
	if jitter, ok := payloadInt64(sp, "jitter_ms"); !ok || jitter != 0 {
		t.Fatalf("retry_scheduled jitter_ms = (%d,%t), want 0 (zero jitter source)", jitter, ok)
	}
	ts := payloadTime(t, sp, "timestamp")
	nextRunAt := payloadTime(t, sp, "next_run_at")
	if diff := nextRunAt.Sub(ts) - 30*time.Second; diff < -5*time.Millisecond || diff > 5*time.Millisecond {
		t.Fatalf("retry_scheduled next_run_at - timestamp = %s, want 30s", nextRunAt.Sub(ts))
	}
	if diff := nextRunAt.Sub(retryTask.NextRunAt); diff < -5*time.Millisecond || diff > 5*time.Millisecond {
		t.Fatalf("retry_scheduled next_run_at differs from task.next_run_at by %s", diff)
	}
	if from, _ := payloadString(sp, "from_status"); from != "running" {
		t.Fatalf("retry_scheduled from_status = %q, want running", from)
	}
	if to, _ := payloadString(sp, "to_status"); to != "retry_wait" {
		t.Fatalf("retry_scheduled to_status = %q, want retry_wait", to)
	}
	if st, _ := payloadString(sp, "attempt_status"); st != "lease_expired" {
		t.Fatalf("retry_scheduled attempt_status = %q, want lease_expired", st)
	}
	if payloadHasKey(sp, "outcome") || payloadHasKey(sp, "termination_result") {
		t.Fatalf("retry_scheduled payload unexpectedly carries outcome/termination_result")
	}

	// Not claimable before the retry is due.
	requireDaemonNoContent(t, fd.Claim(), "claim before retry due")
	if rec2 := reconcileOnce(t, api); rec2.Requeued != 0 || rec2.ExpiredLeases != 0 {
		t.Fatalf("reconcile before retry due = (expired=%d, requeued=%d), want (0,0)",
			rec2.ExpiredLeases, rec2.Requeued)
	}

	// Promote the due retry and claim attempt 2 with an incremented epoch.
	makeRetryDue(t, db, taskID)
	rec3 := reconcileOnce(t, api)
	if rec3.Requeued != 1 {
		t.Fatalf("requeue pass Requeued = %d, want 1", rec3.Requeued)
	}
	requireTaskStatus(t, db, taskID, "queued", "requeued task")

	lease2 := claimOK(t, fd, "claim attempt 2")
	if lease2.TaskID != taskID || lease2.AttemptNo != 2 || lease2.Epoch != 2 {
		t.Fatalf("lease2 = (task=%s, attempt_no=%d, epoch=%d), want (task=%s, 2, 2)",
			lease2.TaskID, lease2.AttemptNo, lease2.Epoch, taskID)
	}
	if lease2.AttemptID == lease1.AttemptID {
		t.Fatalf("attempt 2 reused the attempt 1 id")
	}
	if n := countAttempts(t, db); n != 2 {
		t.Fatalf("attempts after second claim = %d, want 2", n)
	}
	startOK(t, fd, "start attempt 2")

	// Second expiry exhausts max_attempts=2: task fails instead of retrying.
	waitLeaseExpired(t, db, taskID)
	rec4 := reconcileOnce(t, api)
	if rec4.ExpiredLeases != 1 {
		t.Fatalf("expiry pass 2 ExpiredLeases = %d, want 1", rec4.ExpiredLeases)
	}
	attempt2 := getAttemptRow(t, db, lease2.AttemptID)
	if attempt2.Status != "lease_expired" ||
		!attempt2.CommittedTaskStatus.Valid || attempt2.CommittedTaskStatus.String != "failed" {
		t.Fatalf("attempt2 = (status=%s, committed=%s), want (lease_expired, failed)",
			attempt2.Status, attempt2.CommittedTaskStatus.String)
	}
	failedTask := requireTaskStatus(t, db, taskID, "failed", "exhausted task")
	if !failedTask.ErrorCode.Valid || failedTask.ErrorCode.String != "lease_expired" {
		t.Fatalf("exhausted task error_code = %q, want lease_expired", failedTask.ErrorCode.String)
	}
	if failedTask.CurrentAttemptID.Valid {
		t.Fatalf("exhausted task current_attempt_id is still set")
	}
	if n := countAttempts(t, db); n != 2 {
		t.Fatalf("attempts after exhaustion = %d, want 2 (history preserved)", n)
	}
	requireNoLeases(t, db, "exhaustion")
	requireNoReservations(t, db, "exhaustion")
	if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
		t.Fatalf("quota in_use after exhaustion = (%d,%d), want (0,0)",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
	}

	evs = listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskRetryScheduled,
		events.KindTaskRequeued,
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskFailed,
	}, "full task events")
	requireEventSeqContiguous(t, evs, "", "full task events")
	requireAllEventsValid(t, evs, taskID, "full task events")

	failedEv := evs[len(evs)-1]
	if failedEv.AttemptID == nil || *failedEv.AttemptID != lease2.AttemptID {
		t.Fatalf("task.failed attempt_id does not match attempt2")
	}
	fp := parseEventPayload(t, failedEv)
	if exhausted, ok := payloadBool(fp, "retry_exhausted"); !ok || !exhausted {
		t.Fatalf("task.failed retry_exhausted = (%t,%t), want true", exhausted, ok)
	}
	if st, _ := payloadString(fp, "attempt_status"); st != "lease_expired" {
		t.Fatalf("task.failed attempt_status = %q, want lease_expired", st)
	}
	if from, _ := payloadString(fp, "from_status"); from != "running" {
		t.Fatalf("task.failed from_status = %q, want running", from)
	}
	if to, _ := payloadString(fp, "to_status"); to != "failed" {
		t.Fatalf("task.failed to_status = %q, want failed", to)
	}
	if code, _ := payloadString(fp, "error_code"); code != "lease_expired" {
		t.Fatalf("task.failed error_code = %q, want lease_expired", code)
	}
	if no, ok := payloadInt64(fp, "attempt_no"); !ok || no != 2 {
		t.Fatalf("task.failed attempt_no = (%d,%t), want 2", no, ok)
	}
	if ma, ok := payloadInt64(fp, "max_attempts"); !ok || ma != 2 {
		t.Fatalf("task.failed max_attempts = (%d,%t), want 2", ma, ok)
	}
	if confirmed, ok := payloadBool(fp, "termination_confirmed"); !ok || confirmed {
		t.Fatalf("task.failed termination_confirmed = (%t,%t), want false", confirmed, ok)
	}
	if cleanup, _ := payloadString(fp, "execution_cleanup_status"); cleanup != "unknown" {
		t.Fatalf("task.failed execution_cleanup_status = %q, want unknown", cleanup)
	}

	requireDaemonNoContent(t, fd.Claim(), "claim after exhaustion")
	assertCurrentAttemptConsistency(t, db, "RH-003 final")
	verifyQuotaInvariants(t, db)
}
