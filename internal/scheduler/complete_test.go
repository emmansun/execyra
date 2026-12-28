package scheduler

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/task"
)

func equalInt32Ptr(a, b *int32) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// assertActiveAttemptUnchanged asserts that a rejected Complete (or one rolled
// back on validation) left a started running attempt untouched.
func assertActiveAttemptUnchanged(t *testing.T, f *claimedFixture, wantEvents int) {
	t.Helper()
	if n := countRows(t, f.ctx, f.db, "events"); n != wantEvents {
		t.Fatalf("events = %d, want %d", n, wantEvents)
	}
	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusRunning) || taskRow.Version != 3 {
		t.Fatalf("task = %s version %d, want unchanged running/3", taskRow.Status, taskRow.Version)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptRunning) || len(attemptRow.ResultFingerprint) != 0 {
		t.Fatalf("attempt = %s fingerprint=%x, want unchanged running without fingerprint",
			attemptRow.Status, attemptRow.ResultFingerprint)
	}
	if _, found := getLeaseRow(t, f.ctx, f.db, f.taskID); !found {
		t.Fatal("lease missing after rejected Complete")
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 2 {
		t.Fatalf("quota_reservations = %d, want 2", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 1, "provider:codex": 1})
}

func TestCompleteSucceededFinalizesTask(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	svc := newCompleteService(f.db.Pool, testJitter(0.5))
	exitZero := int32(0)
	req := completeRequestFromFixture(f, task.OutcomeSucceeded)
	req.ExitCode = &exitZero

	env, err := svc.Complete(f.ctx, req)
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantFingerprint := task.ResultFingerprint(task.ResultFingerprintInput{
		Outcome:  task.OutcomeSucceeded,
		ExitCode: &exitZero,
	})
	if env.AttemptID != f.lease.AttemptID.String() || !env.CompletionAccepted || env.IdempotentReplay {
		t.Fatalf("envelope identity/flags = %+v", env)
	}
	if env.CommittedOutcome != task.OutcomeSucceeded || env.CommittedTaskStatus != task.StatusSucceeded ||
		env.AttemptStatus != task.AttemptSucceeded || env.CurrentTaskStatus != task.StatusSucceeded {
		t.Fatalf("envelope statuses = %+v", env)
	}
	if env.ErrorCode != "" || env.TerminationResult != "" {
		t.Fatalf("envelope error/termination = %q/%q, want empty", env.ErrorCode, env.TerminationResult)
	}
	if env.ExitCode == nil || *env.ExitCode != 0 {
		t.Fatalf("envelope exit_code = %v, want 0", env.ExitCode)
	}
	if !env.TerminationConfirmed || env.ExecutionCleanupStatus != task.CleanupConfirmed {
		t.Fatalf("envelope termination/cleanup = %v/%s, want true/confirmed",
			env.TerminationConfirmed, env.ExecutionCleanupStatus)
	}
	if !bytes.Equal(env.ResultFingerprint, wantFingerprint) {
		t.Fatalf("envelope result_fingerprint = %x, want %x", env.ResultFingerprint, wantFingerprint)
	}
	if env.FinishedAt.IsZero() {
		t.Fatal("envelope finished_at is zero")
	}

	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusSucceeded) || taskRow.Version != 4 ||
		taskRow.CurrentAttemptID.Valid || taskRow.ErrorCode.Valid {
		t.Fatalf("task after Complete = status %s version %d current_attempt %+v error_code %+v",
			taskRow.Status, taskRow.Version, taskRow.CurrentAttemptID, taskRow.ErrorCode)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptSucceeded) ||
		!attemptRow.FinishedAt.Valid || !attemptRow.FinishedAt.Time.Equal(env.FinishedAt) ||
		!attemptRow.ExitCode.Valid || attemptRow.ExitCode.Int32 != 0 ||
		attemptRow.ErrorCode.Valid ||
		!attemptRow.TerminationConfirmed ||
		attemptRow.ExecutionCleanupStatus != string(task.CleanupConfirmed) ||
		!bytes.Equal(attemptRow.ResultFingerprint, wantFingerprint) ||
		!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(task.StatusSucceeded) {
		t.Fatalf("attempt after Complete = %+v", attemptRow)
	}
	if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
		t.Fatalf("leases = %d, want 0", n)
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
		t.Fatalf("quota_reservations = %d, want 0", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})
	if daemonRow := getDaemonRow(t, f.ctx, f.db, claimTestDaemonID); daemonRow.Status != "active" {
		t.Fatalf("daemon status = %s, want active", daemonRow.Status)
	}
	evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
	if len(evs) != 3 || evs[2].Kind != string(events.KindTaskSucceeded) {
		t.Fatalf("events = %d, want last task.succeeded", len(evs))
	}
	if !evs[2].AttemptID.Valid || evs[2].AttemptID.UUID != f.lease.AttemptID {
		t.Fatalf("task.succeeded attempt_id = %+v, want %s", evs[2].AttemptID, f.lease.AttemptID)
	}
	payload := eventPayloadMap(t, evs[2])
	requireDetailString(t, payload, "from_status", "running")
	requireDetailString(t, payload, "to_status", "succeeded")
	requireDetailString(t, payload, "attempt_status", "succeeded")
	requireDetailString(t, payload, "outcome", "succeeded")
	requireDetailString(t, payload, "execution_cleanup_status", "confirmed")
	requirePayloadBool(t, payload, "termination_confirmed", true)
	requirePayloadNumber(t, payload, "attempt_no", 1)
	requirePayloadNumber(t, payload, "exit_code", 0)
	f.db.AssertQuotaInvariants(t, f.ctx)
	f.db.AssertLeaseKeyInvariants(t, f.ctx, testLeaseSecrets())
}

func TestCompleteFailedRetryableMovesToRetryWait(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	svc := newCompleteService(f.db.Pool, testJitter(0.5))
	exitOne := int32(1)
	req := completeRequestFromFixture(f, task.OutcomeFailed)
	req.ErrorCode = task.ErrorCodeTimeout
	req.ExitCode = &exitOne

	env, err := svc.Complete(f.ctx, req)
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if env.CommittedOutcome != task.OutcomeFailed || env.CommittedTaskStatus != task.StatusRetryWait ||
		env.AttemptStatus != task.AttemptFailed || env.ErrorCode != task.ErrorCodeTimeout ||
		env.CurrentTaskStatus != task.StatusRetryWait {
		t.Fatalf("envelope = %+v", env)
	}
	if !env.TerminationConfirmed || env.ExecutionCleanupStatus != task.CleanupConfirmed {
		t.Fatalf("envelope termination/cleanup = %v/%s, want true/confirmed",
			env.TerminationConfirmed, env.ExecutionCleanupStatus)
	}
	if env.ExitCode == nil || *env.ExitCode != 1 {
		t.Fatalf("envelope exit_code = %v, want 1", env.ExitCode)
	}

	wantNextRun := env.FinishedAt.Add(30 * time.Second)
	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusRetryWait) || taskRow.Version != 4 ||
		taskRow.CurrentAttemptID.Valid ||
		!taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != task.ErrorCodeTimeout ||
		!taskRow.NextRunAt.Valid || !taskRow.NextRunAt.Time.Equal(wantNextRun) {
		t.Fatalf("task after Complete = %+v, want retry_wait timeout next_run_at=%v", taskRow, wantNextRun)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptFailed) ||
		attemptRow.ExecutionCleanupStatus != string(task.CleanupConfirmed) ||
		!attemptRow.ErrorCode.Valid || attemptRow.ErrorCode.String != task.ErrorCodeTimeout ||
		!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(task.StatusRetryWait) ||
		!bytes.Equal(attemptRow.ResultFingerprint, env.ResultFingerprint) {
		t.Fatalf("attempt after Complete = %+v", attemptRow)
	}
	if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
		t.Fatalf("leases = %d, want 0", n)
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
		t.Fatalf("quota_reservations = %d, want 0", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})
	evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
	if len(evs) != 3 || evs[2].Kind != string(events.KindTaskRetryScheduled) {
		t.Fatalf("events = %d, want last task.retry_scheduled", len(evs))
	}
	payload := eventPayloadMap(t, evs[2])
	requireDetailString(t, payload, "from_status", "running")
	requireDetailString(t, payload, "to_status", "retry_wait")
	requireDetailString(t, payload, "attempt_status", "failed")
	requireDetailString(t, payload, "outcome", "failed")
	requireDetailString(t, payload, "error_code", "timeout")
	requireDetailString(t, payload, "execution_cleanup_status", "confirmed")
	requirePayloadBool(t, payload, "termination_confirmed", true)
	requirePayloadNumber(t, payload, "attempt_no", 1)
	requirePayloadNumber(t, payload, "max_attempts", 3)
	requirePayloadNumber(t, payload, "base_delay_ms", 30000)
	requirePayloadNumber(t, payload, "jitter_ms", 0)
	requirePayloadNumber(t, payload, "exit_code", 1)
	requirePayloadTime(t, payload, "next_run_at", wantNextRun)
	requirePayloadAbsent(t, payload, "retry_exhausted")
	f.db.AssertQuotaInvariants(t, f.ctx)
}

func TestCompleteFailedRetryExhausted(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	if _, err := f.db.Pool.Exec(f.ctx, `UPDATE tasks SET max_attempts = 1 WHERE id = $1`, f.taskID); err != nil {
		t.Fatalf("set max_attempts: %v", err)
	}
	svc := newCompleteService(f.db.Pool, testJitter(0.5))
	req := completeRequestFromFixture(f, task.OutcomeFailed)
	req.ErrorCode = task.ErrorCodeTimeout

	env, err := svc.Complete(f.ctx, req)
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if env.CommittedTaskStatus != task.StatusFailed || env.AttemptStatus != task.AttemptFailed ||
		env.ErrorCode != task.ErrorCodeTimeout || !env.TerminationConfirmed ||
		env.ExecutionCleanupStatus != task.CleanupConfirmed {
		t.Fatalf("envelope = %+v", env)
	}
	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusFailed) || !taskRow.ErrorCode.Valid ||
		taskRow.ErrorCode.String != task.ErrorCodeTimeout || taskRow.CurrentAttemptID.Valid {
		t.Fatalf("task after Complete = %+v", taskRow)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptFailed) ||
		!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(task.StatusFailed) {
		t.Fatalf("attempt after Complete = %+v", attemptRow)
	}
	evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
	if len(evs) != 3 || evs[2].Kind != string(events.KindTaskFailed) {
		t.Fatalf("events = %d, want last task.failed", len(evs))
	}
	payload := eventPayloadMap(t, evs[2])
	requireDetailString(t, payload, "error_code", "timeout")
	requireDetailString(t, payload, "outcome", "failed")
	requireDetailString(t, payload, "from_status", "running")
	requirePayloadNumber(t, payload, "max_attempts", 1)
	requirePayloadBool(t, payload, "retry_exhausted", true)
	requirePayloadBool(t, payload, "termination_confirmed", true)
	requireDetailString(t, payload, "execution_cleanup_status", "confirmed")
	f.db.AssertQuotaInvariants(t, f.ctx)
}

func TestCompleteFailedClassification(t *testing.T) {
	cases := []struct {
		name                      string
		errorCode                 string
		disableRetryOnProcessExit bool
		wantTaskStatus            task.Status
	}{
		{"setup_error not retryable", task.ErrorCodeSetupError, false, task.StatusFailed},
		{"validation not retryable", task.ErrorCodeValidation, false, task.StatusFailed},
		{"unknown code not retryable", "weird_error", false, task.StatusFailed},
		{"process_exit disabled", task.ErrorCodeProcessExit, true, task.StatusFailed},
		{"process_exit enabled", task.ErrorCodeProcessExit, false, task.StatusRetryWait},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			startClaimedAttempt(t, f)
			svc := &CompleteService{DB: f.db.Pool, Jitter: testJitter(0.5), DisableRetryOnProcessExit: tc.disableRetryOnProcessExit}
			req := completeRequestFromFixture(f, task.OutcomeFailed)
			req.ErrorCode = tc.errorCode

			env, err := svc.Complete(f.ctx, req)
			if err != nil {
				t.Fatalf("Complete: %v", err)
			}
			if env.CommittedTaskStatus != tc.wantTaskStatus || env.AttemptStatus != task.AttemptFailed ||
				env.ErrorCode != tc.errorCode {
				t.Fatalf("envelope = %+v, want committed %s", env, tc.wantTaskStatus)
			}
			taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
			if taskRow.Status != string(tc.wantTaskStatus) ||
				!taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != tc.errorCode {
				t.Fatalf("task = status %s error_code %+v, want %s/%s",
					taskRow.Status, taskRow.ErrorCode, tc.wantTaskStatus, tc.errorCode)
			}
			if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
				t.Fatalf("leases = %d, want 0", n)
			}
			evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
			if len(evs) != 3 {
				t.Fatalf("events = %d, want 3", len(evs))
			}
			wantKind := events.KindTaskFailed
			if tc.wantTaskStatus == task.StatusRetryWait {
				wantKind = events.KindTaskRetryScheduled
			}
			if evs[2].Kind != string(wantKind) {
				t.Fatalf("event kind = %s, want %s", evs[2].Kind, wantKind)
			}
			payload := eventPayloadMap(t, evs[2])
			requireDetailString(t, payload, "error_code", tc.errorCode)
			requirePayloadAbsent(t, payload, "retry_exhausted")
			f.db.AssertQuotaInvariants(t, f.ctx)
		})
	}
}

func TestCompleteKillFailedQuarantinesDaemon(t *testing.T) {
	cases := []struct {
		name  string
		apply func(*CompleteRequest)
	}{
		{"error_code kill_failed", func(r *CompleteRequest) {
			r.ErrorCode = task.ErrorCodeKillFailed
		}},
		{"termination_result kill_failed", func(r *CompleteRequest) {
			r.ErrorCode = task.ErrorCodeTimeout
			r.TerminationResult = task.TerminationKillFailed
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			startClaimedAttempt(t, f)
			svc := newCompleteService(f.db.Pool, testJitter(0.5))
			req := completeRequestFromFixture(f, task.OutcomeFailed)
			tc.apply(&req)

			env, err := svc.Complete(f.ctx, req)
			if err != nil {
				t.Fatalf("Complete: %v", err)
			}
			if env.CommittedTaskStatus != task.StatusFailed || env.AttemptStatus != task.AttemptFailed ||
				env.ErrorCode != task.ErrorCodeKillFailed || env.TerminationConfirmed ||
				env.ExecutionCleanupStatus != task.CleanupFailed || env.CurrentTaskStatus != task.StatusFailed {
				t.Fatalf("envelope = %+v", env)
			}
			taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
			if taskRow.Status != string(task.StatusFailed) || !taskRow.ErrorCode.Valid ||
				taskRow.ErrorCode.String != task.ErrorCodeKillFailed || taskRow.CurrentAttemptID.Valid {
				t.Fatalf("task = %+v", taskRow)
			}
			attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
			if attemptRow.Status != string(task.AttemptFailed) ||
				!attemptRow.ErrorCode.Valid || attemptRow.ErrorCode.String != task.ErrorCodeKillFailed ||
				attemptRow.TerminationConfirmed ||
				attemptRow.ExecutionCleanupStatus != string(task.CleanupFailed) {
				t.Fatalf("attempt = %+v", attemptRow)
			}
			if daemonRow := getDaemonRow(t, f.ctx, f.db, claimTestDaemonID); daemonRow.Status != "quarantined" {
				t.Fatalf("daemon status = %s, want quarantined", daemonRow.Status)
			}
			evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
			if len(evs) != 3 || evs[2].Kind != string(events.KindTaskFailed) {
				t.Fatalf("events = %d, want last task.failed", len(evs))
			}
			payload := eventPayloadMap(t, evs[2])
			requireDetailString(t, payload, "from_status", "running")
			requireDetailString(t, payload, "to_status", "failed")
			requireDetailString(t, payload, "attempt_status", "failed")
			requireDetailString(t, payload, "outcome", "failed")
			requireDetailString(t, payload, "error_code", "kill_failed")
			requireDetailString(t, payload, "execution_cleanup_status", "failed")
			requirePayloadBool(t, payload, "termination_confirmed", false)
			requirePayloadAbsent(t, payload, "retry_exhausted")
			assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})
			f.db.AssertQuotaInvariants(t, f.ctx)
		})
	}
}

func TestCompleteCancelledOutcomeWithoutCancelIntent(t *testing.T) {
	cases := []struct {
		name      string
		errorCode string
		wantCode  string
	}{
		{"default error code", "", task.ErrorCodeCancelled},
		{"explicit error code", "runner_aborted", "runner_aborted"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			startClaimedAttempt(t, f)
			svc := newCompleteService(f.db.Pool, testJitter(0.5))
			req := completeRequestFromFixture(f, task.OutcomeCancelled)
			req.ErrorCode = tc.errorCode

			env, err := svc.Complete(f.ctx, req)
			if err != nil {
				t.Fatalf("Complete: %v", err)
			}
			if env.CommittedOutcome != task.OutcomeCancelled ||
				env.CommittedTaskStatus != task.StatusFailed || env.AttemptStatus != task.AttemptFailed ||
				env.ErrorCode != tc.wantCode || !env.TerminationConfirmed ||
				env.ExecutionCleanupStatus != task.CleanupConfirmed {
				t.Fatalf("envelope = %+v", env)
			}
			taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
			if taskRow.Status != string(task.StatusFailed) || !taskRow.ErrorCode.Valid ||
				taskRow.ErrorCode.String != tc.wantCode {
				t.Fatalf("task = %+v, want failed/%s (never cancelled)", taskRow, tc.wantCode)
			}
			evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
			if len(evs) != 3 || evs[2].Kind != string(events.KindTaskFailed) {
				t.Fatalf("events = %d, want last task.failed", len(evs))
			}
			payload := eventPayloadMap(t, evs[2])
			requireDetailString(t, payload, "outcome", "cancelled")
			requireDetailString(t, payload, "error_code", tc.wantCode)
			requirePayloadBool(t, payload, "termination_confirmed", true)
			requirePayloadAbsent(t, payload, "retry_exhausted")
		})
	}
}

func TestCompleteFailedRequiresErrorCode(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	svc := newCompleteService(f.db.Pool, testJitter(0.5))

	for _, code := range []string{"", "   "} {
		req := completeRequestFromFixture(f, task.OutcomeFailed)
		req.ErrorCode = code
		env, err := svc.Complete(f.ctx, req)
		if env != nil {
			t.Fatalf("Complete(%q) envelope = %+v, want nil", code, env)
		}
		requireSchedulerError(t, err, 422, CodeInvalidRequest)
	}
	assertActiveAttemptUnchanged(t, f, 2)
}

func TestCompleteValidationErrors(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	svc := newCompleteService(f.db.Pool, testJitter(0.5))

	invalidOutcome := completeRequestFromFixture(f, task.Outcome("bogus"))
	env, err := svc.Complete(f.ctx, invalidOutcome)
	if env != nil {
		t.Fatalf("invalid outcome envelope = %+v, want nil", env)
	}
	requireSchedulerError(t, err, 422, CodeInvalidOutcome)

	invalidTermination := completeRequestFromFixture(f, task.OutcomeSucceeded)
	invalidTermination.TerminationResult = task.TerminationResult("bogus")
	env, err = svc.Complete(f.ctx, invalidTermination)
	if env != nil {
		t.Fatalf("invalid termination envelope = %+v, want nil", env)
	}
	requireSchedulerError(t, err, 422, CodeInvalidTerminationResult)

	unknownAttempt := completeRequestFromFixture(f, task.OutcomeSucceeded)
	unknownAttempt.AttemptID = uuid.New()
	env, err = svc.Complete(f.ctx, unknownAttempt)
	if env != nil {
		t.Fatalf("unknown attempt envelope = %+v, want nil", env)
	}
	requireSchedulerError(t, err, 409, CodeStaleLease)

	assertActiveAttemptUnchanged(t, f, 2)
}

func TestCompleteRequiresRunningWithoutCancelIntent(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	svc := newCompleteService(f.db.Pool, testJitter(0.5))

	env, err := svc.Complete(f.ctx, completeRequestFromFixture(f, task.OutcomeSucceeded))
	if env != nil {
		t.Fatalf("Complete on leased attempt envelope = %+v, want nil", env)
	}
	requireSchedulerError(t, err, 409, CodeStaleLease)
	if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusLeased) || taskRow.Version != 2 {
		t.Fatalf("task = %s version %d, want unchanged leased/2", taskRow.Status, taskRow.Version)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptLeased) || len(attemptRow.ResultFingerprint) != 0 {
		t.Fatalf("attempt = %+v, want unchanged leased", attemptRow)
	}
	if _, found := getLeaseRow(t, f.ctx, f.db, f.taskID); !found {
		t.Fatal("lease missing after rejected Complete")
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 1, "provider:codex": 1})
}

func TestCompleteCancellationIntentMatrix(t *testing.T) {
	cases := []struct {
		name             string
		start            bool
		cancellingStatus bool
		outcome          task.Outcome
		errorCode        string
		termination      task.TerminationResult
		wantTaskStatus   task.Status
		wantAttempt      task.AttemptStatus
		wantErrorCode    string
		wantConfirmed    bool
		wantCleanup      task.CleanupStatus
		wantEventKind    events.Kind
		wantDaemonStatus string
	}{
		{
			name: "late success after cancel", start: true, cancellingStatus: true,
			outcome: task.OutcomeSucceeded, termination: task.TerminationGraceful,
			wantTaskStatus: task.StatusCancelled, wantAttempt: task.AttemptCancelled,
			wantConfirmed: true, wantCleanup: task.CleanupConfirmed,
			wantEventKind: events.KindTaskCancelled, wantDaemonStatus: "active",
		},
		{
			name: "forced failure after cancel", start: true, cancellingStatus: true,
			outcome: task.OutcomeFailed, errorCode: task.ErrorCodeTimeout, termination: task.TerminationForced,
			wantTaskStatus: task.StatusCancelled, wantAttempt: task.AttemptCancelled,
			wantConfirmed: true, wantCleanup: task.CleanupConfirmed,
			wantEventKind: events.KindTaskCancelled, wantDaemonStatus: "active",
		},
		{
			name: "leased attempt already exited", start: false, cancellingStatus: true,
			outcome: task.OutcomeFailed, errorCode: task.ErrorCodeTimeout, termination: task.TerminationAlreadyExited,
			wantTaskStatus: task.StatusCancelled, wantAttempt: task.AttemptCancelled,
			wantConfirmed: true, wantCleanup: task.CleanupNotRequired,
			wantEventKind: events.KindTaskCancelled, wantDaemonStatus: "active",
		},
		{
			name: "kill failed after cancel", start: true, cancellingStatus: true,
			outcome: task.OutcomeFailed, errorCode: task.ErrorCodeTimeout, termination: task.TerminationKillFailed,
			wantTaskStatus: task.StatusFailed, wantAttempt: task.AttemptFailed, wantErrorCode: task.ErrorCodeKillFailed,
			wantConfirmed: false, wantCleanup: task.CleanupFailed,
			wantEventKind: events.KindTaskFailed, wantDaemonStatus: "quarantined",
		},
		{
			name: "cancel_requested_at only", start: true, cancellingStatus: false,
			outcome: task.OutcomeSucceeded, termination: task.TerminationGraceful,
			wantTaskStatus: task.StatusCancelled, wantAttempt: task.AttemptCancelled,
			wantConfirmed: true, wantCleanup: task.CleanupConfirmed,
			wantEventKind: events.KindTaskCancelled, wantDaemonStatus: "active",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			if tc.start {
				startClaimedAttempt(t, f)
			}
			if tc.cancellingStatus {
				markTaskCancellingDirect(t, f.ctx, f.db, f.taskID)
			} else {
				if _, err := f.db.Pool.Exec(f.ctx,
					`UPDATE tasks SET cancel_requested_at = clock_timestamp() WHERE id = $1`, f.taskID); err != nil {
					t.Fatalf("set cancel_requested_at: %v", err)
				}
			}
			svc := newCompleteService(f.db.Pool, testJitter(0.5))
			req := completeRequestFromFixture(f, tc.outcome)
			req.ErrorCode = tc.errorCode
			req.TerminationResult = tc.termination

			env, err := svc.Complete(f.ctx, req)
			if err != nil {
				t.Fatalf("Complete: %v", err)
			}
			if env.CommittedOutcome != tc.outcome ||
				env.CommittedTaskStatus != tc.wantTaskStatus ||
				env.AttemptStatus != tc.wantAttempt ||
				env.ErrorCode != tc.wantErrorCode ||
				env.TerminationConfirmed != tc.wantConfirmed ||
				env.ExecutionCleanupStatus != tc.wantCleanup ||
				env.TerminationResult != string(tc.termination) ||
				env.CurrentTaskStatus != tc.wantTaskStatus {
				t.Fatalf("envelope = %+v", env)
			}
			taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
			if taskRow.Status != string(tc.wantTaskStatus) || taskRow.CurrentAttemptID.Valid {
				t.Fatalf("task = %+v, want %s with NULL current_attempt_id", taskRow, tc.wantTaskStatus)
			}
			if tc.wantErrorCode == "" {
				if taskRow.ErrorCode.Valid {
					t.Fatalf("task.error_code = %+v, want NULL", taskRow.ErrorCode)
				}
			} else if !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != tc.wantErrorCode {
				t.Fatalf("task.error_code = %+v, want %s", taskRow.ErrorCode, tc.wantErrorCode)
			}
			attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
			if attemptRow.Status != string(tc.wantAttempt) ||
				attemptRow.TerminationConfirmed != tc.wantConfirmed ||
				attemptRow.ExecutionCleanupStatus != string(tc.wantCleanup) ||
				!attemptRow.CommittedTaskStatus.Valid || attemptRow.CommittedTaskStatus.String != string(tc.wantTaskStatus) ||
				len(attemptRow.ResultFingerprint) != 32 {
				t.Fatalf("attempt = %+v", attemptRow)
			}
			if tc.wantErrorCode == "" {
				if attemptRow.ErrorCode.Valid {
					t.Fatalf("attempt.error_code = %+v, want NULL", attemptRow.ErrorCode)
				}
			} else if !attemptRow.ErrorCode.Valid || attemptRow.ErrorCode.String != tc.wantErrorCode {
				t.Fatalf("attempt.error_code = %+v, want %s", attemptRow.ErrorCode, tc.wantErrorCode)
			}
			if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
				t.Fatalf("leases = %d, want 0", n)
			}
			if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
				t.Fatalf("quota_reservations = %d, want 0", n)
			}
			assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})
			if daemonRow := getDaemonRow(t, f.ctx, f.db, claimTestDaemonID); daemonRow.Status != tc.wantDaemonStatus {
				t.Fatalf("daemon status = %s, want %s", daemonRow.Status, tc.wantDaemonStatus)
			}
			evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
			wantEvents := 2 // task.leased + the terminal event
			if tc.start {
				wantEvents++ // task.started
			}
			if len(evs) != wantEvents {
				t.Fatalf("events = %d, want %d", len(evs), wantEvents)
			}
			last := evs[len(evs)-1]
			if last.Kind != string(tc.wantEventKind) {
				t.Fatalf("last event kind = %s, want %s", last.Kind, tc.wantEventKind)
			}
			if !last.AttemptID.Valid || last.AttemptID.UUID != f.lease.AttemptID {
				t.Fatalf("event attempt_id = %+v, want %s", last.AttemptID, f.lease.AttemptID)
			}
			payload := eventPayloadMap(t, last)
			requireDetailString(t, payload, "from_status", "cancelling")
			requireDetailString(t, payload, "to_status", string(tc.wantTaskStatus))
			requireDetailString(t, payload, "attempt_status", string(tc.wantAttempt))
			requireDetailString(t, payload, "outcome", string(tc.outcome))
			requireDetailString(t, payload, "termination_result", string(tc.termination))
			requirePayloadBool(t, payload, "termination_confirmed", tc.wantConfirmed)
			requireDetailString(t, payload, "execution_cleanup_status", string(tc.wantCleanup))
			if tc.wantEventKind == events.KindTaskFailed {
				requireDetailString(t, payload, "error_code", tc.wantErrorCode)
			} else {
				requirePayloadAbsent(t, payload, "error_code")
			}
			f.db.AssertQuotaInvariants(t, f.ctx)
		})
	}

	t.Run("missing termination_result", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		markTaskCancellingDirect(t, f.ctx, f.db, f.taskID)
		svc := newCompleteService(f.db.Pool, testJitter(0.5))

		env, err := svc.Complete(f.ctx, completeRequestFromFixture(f, task.OutcomeSucceeded))
		if env != nil {
			t.Fatalf("Complete envelope = %+v, want nil", env)
		}
		requireSchedulerError(t, err, 422, CodeTerminationResultRequired)
		if n := countRows(t, f.ctx, f.db, "events"); n != 2 {
			t.Fatalf("events = %d, want 2", n)
		}
		taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
		if taskRow.Status != string(task.StatusCancelling) || taskRow.Version != 4 {
			t.Fatalf("task = %s version %d, want unchanged cancelling/4", taskRow.Status, taskRow.Version)
		}
		attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
		if attemptRow.Status != string(task.AttemptRunning) || len(attemptRow.ResultFingerprint) != 0 {
			t.Fatalf("attempt = %+v, want unchanged running", attemptRow)
		}
		if _, found := getLeaseRow(t, f.ctx, f.db, f.taskID); !found {
			t.Fatal("lease missing after rejected Complete")
		}
		if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 2 {
			t.Fatalf("quota_reservations = %d, want 2", n)
		}
	})
}

func TestCompleteReplayMatrix(t *testing.T) {
	t.Run("succeeded replay returns original envelope", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		svc := newCompleteService(f.db.Pool, testJitter(0.5))
		exitZero := int32(0)
		req := completeRequestFromFixture(f, task.OutcomeSucceeded)
		req.ExitCode = &exitZero
		first, err := svc.Complete(f.ctx, req)
		if err != nil {
			t.Fatalf("initial Complete: %v", err)
		}
		if first.IdempotentReplay {
			t.Fatal("initial Complete reported IdempotentReplay")
		}

		replay, err := svc.Complete(f.ctx, req)
		if err != nil {
			t.Fatalf("replay Complete: %v", err)
		}
		if !replay.CompletionAccepted || !replay.IdempotentReplay {
			t.Fatalf("replay envelope flags = %+v", replay)
		}
		if replay.AttemptID != first.AttemptID ||
			replay.CommittedOutcome != first.CommittedOutcome ||
			replay.CommittedTaskStatus != first.CommittedTaskStatus ||
			replay.AttemptStatus != first.AttemptStatus ||
			replay.ErrorCode != first.ErrorCode ||
			!equalInt32Ptr(replay.ExitCode, first.ExitCode) ||
			replay.TerminationResult != first.TerminationResult ||
			replay.TerminationConfirmed != first.TerminationConfirmed ||
			replay.ExecutionCleanupStatus != first.ExecutionCleanupStatus ||
			!bytes.Equal(replay.ResultFingerprint, first.ResultFingerprint) ||
			!replay.FinishedAt.Equal(first.FinishedAt) ||
			replay.CurrentTaskStatus != task.StatusSucceeded {
			t.Fatalf("replay envelope = %+v, want original %+v", replay, first)
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 3 {
			t.Fatalf("events = %d after replay, want 3", n)
		}
		if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Version != 4 {
			t.Fatalf("task version = %d after replay, want 4", taskRow.Version)
		}

		differentOutcome := req
		differentOutcome.Outcome = task.OutcomeFailed
		differentOutcome.ErrorCode = task.ErrorCodeTimeout
		env, err := svc.Complete(f.ctx, differentOutcome)
		if env != nil {
			t.Fatalf("different outcome replay envelope = %+v, want nil", env)
		}
		requireSchedulerError(t, err, 409, CodeAlreadyFinalized)

		otherExit := int32(1)
		differentExit := req
		differentExit.ExitCode = &otherExit
		env, err = svc.Complete(f.ctx, differentExit)
		if env != nil {
			t.Fatalf("different exit replay envelope = %+v, want nil", env)
		}
		requireSchedulerError(t, err, 409, CodeAlreadyFinalized)
		if n := countRows(t, f.ctx, f.db, "events"); n != 3 {
			t.Fatalf("events = %d after conflicts, want 3", n)
		}
		if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Version != 4 {
			t.Fatalf("task version = %d after conflicts, want 4", taskRow.Version)
		}
	})

	t.Run("old attempt replay after retry success", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		svc := newCompleteService(f.db.Pool, testJitter(0.5))

		exitOne := int32(1)
		req1 := completeRequestFromFixture(f, task.OutcomeFailed)
		req1.ErrorCode = task.ErrorCodeTimeout
		req1.ExitCode = &exitOne
		env1, err := svc.Complete(f.ctx, req1)
		if err != nil || env1.CommittedTaskStatus != task.StatusRetryWait {
			t.Fatalf("first Complete = %+v, %v", env1, err)
		}

		if _, err := f.db.Pool.Exec(f.ctx,
			`UPDATE tasks SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1`, f.taskID); err != nil {
			t.Fatalf("make retry_wait due: %v", err)
		}
		res, err := (&Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}).ReconcileOnce(f.ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if res.Requeued != 1 {
			t.Fatalf("ReconcileResult = %+v, want 1 requeued", res)
		}
		claim2, err := f.service.Claim(f.ctx, baseClaimRequest(claimTestDaemonID, f.incarnation, "req-2"))
		if err != nil {
			t.Fatalf("second Claim: %v", err)
		}
		if claim2.Status != 200 || claim2.Lease == nil {
			t.Fatalf("second Claim outcome = %+v, want 200", claim2)
		}
		lease2 := claim2.Lease
		if lease2.AttemptID == f.lease.AttemptID || lease2.AttemptNo != 2 || lease2.Epoch != 2 {
			t.Fatalf("second lease = %+v, want new attempt 2 epoch 2", lease2)
		}
		if _, err := (&StartService{DB: f.db.Pool}).Start(f.ctx, StartRequest{
			AttemptID:     lease2.AttemptID,
			DaemonID:      claimTestDaemonID,
			IncarnationID: f.incarnation,
			Epoch:         lease2.Epoch,
			Token:         lease2.Token,
		}); err != nil {
			t.Fatalf("Start attempt 2: %v", err)
		}
		exitZero := int32(0)
		req2 := CompleteRequest{
			AttemptID:     lease2.AttemptID,
			DaemonID:      claimTestDaemonID,
			IncarnationID: f.incarnation,
			Epoch:         lease2.Epoch,
			Token:         lease2.Token,
			Outcome:       task.OutcomeSucceeded,
			ExitCode:      &exitZero,
		}
		env2, err := svc.Complete(f.ctx, req2)
		if err != nil || env2.CommittedTaskStatus != task.StatusSucceeded {
			t.Fatalf("second Complete = %+v, %v", env2, err)
		}
		eventsBeforeReplay := len(listTaskEvents(t, f.ctx, f.db, f.taskID))
		if eventsBeforeReplay != 7 {
			t.Fatalf("events = %d before old-attempt replay, want 7", eventsBeforeReplay)
		}

		replay, err := svc.Complete(f.ctx, req1)
		if err != nil {
			t.Fatalf("old attempt replay: %v", err)
		}
		if !replay.CompletionAccepted || !replay.IdempotentReplay {
			t.Fatalf("old attempt replay envelope flags = %+v", replay)
		}
		if replay.AttemptID != f.lease.AttemptID.String() ||
			replay.CommittedOutcome != task.OutcomeFailed ||
			replay.CommittedTaskStatus != task.StatusRetryWait ||
			replay.AttemptStatus != task.AttemptFailed ||
			replay.ErrorCode != task.ErrorCodeTimeout ||
			!equalInt32Ptr(replay.ExitCode, &exitOne) ||
			!replay.TerminationConfirmed ||
			replay.ExecutionCleanupStatus != task.CleanupConfirmed ||
			!bytes.Equal(replay.ResultFingerprint, env1.ResultFingerprint) ||
			!replay.FinishedAt.Equal(env1.FinishedAt) ||
			replay.CurrentTaskStatus != task.StatusSucceeded {
			t.Fatalf("old attempt replay envelope = %+v, want original %+v with current status succeeded", replay, env1)
		}
		if n := len(listTaskEvents(t, f.ctx, f.db, f.taskID)); n != eventsBeforeReplay {
			t.Fatalf("events = %d after old-attempt replay, want %d", n, eventsBeforeReplay)
		}

		mismatch := req1
		mismatch.ErrorCode = task.ErrorCodeTransient
		env, err := svc.Complete(f.ctx, mismatch)
		if env != nil {
			t.Fatalf("mismatched old-attempt replay envelope = %+v, want nil", env)
		}
		requireSchedulerError(t, err, 409, CodeAlreadyFinalized)
		f.db.AssertQuotaInvariants(t, f.ctx)
	})
}

func TestCompleteTerminalReplayRejectsInvalidCredentials(t *testing.T) {
	cases := []struct {
		name       string
		wantStatus int
		wantCode   string
		arrange    func(t *testing.T, f *claimedFixture, req *CompleteRequest)
	}{
		{
			name: "stale incarnation", wantStatus: 409, wantCode: CodeStaleIncarnation,
			arrange: func(t *testing.T, f *claimedFixture, _ *CompleteRequest) {
				registerClaimDaemon(t, f.ctx, f.db, claimTestDaemonID, uuid.New())
			},
		},
		{
			name: "new incarnation reuses old token", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(t *testing.T, f *claimedFixture, req *CompleteRequest) {
				newIncarnation := uuid.New()
				registerClaimDaemon(t, f.ctx, f.db, claimTestDaemonID, newIncarnation)
				req.IncarnationID = newIncarnation
			},
		},
		{
			name: "wrong token", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *CompleteRequest) { req.Token = "k1.invalid" },
		},
		{
			name: "wrong epoch", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *CompleteRequest) { req.Epoch++ },
		},
		{
			name: "quarantined daemon", wantStatus: 409, wantCode: CodeDaemonQuarantined,
			arrange: func(t *testing.T, f *claimedFixture, _ *CompleteRequest) {
				if _, err := f.db.Pool.Exec(f.ctx,
					`UPDATE daemons SET status = 'quarantined' WHERE id = $1`, claimTestDaemonID); err != nil {
					t.Fatalf("quarantine daemon: %v", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			startClaimedAttempt(t, f)
			svc := newCompleteService(f.db.Pool, testJitter(0.5))
			exitZero := int32(0)
			original := completeRequestFromFixture(f, task.OutcomeSucceeded)
			original.ExitCode = &exitZero
			env, err := svc.Complete(f.ctx, original)
			if err != nil {
				t.Fatalf("initial Complete: %v", err)
			}
			req := original
			tc.arrange(t, f, &req)

			replayed, err := svc.Complete(f.ctx, req)
			if replayed != nil {
				t.Fatalf("replay envelope = %+v, want nil", replayed)
			}
			requireSchedulerError(t, err, tc.wantStatus, tc.wantCode)
			if n := countRows(t, f.ctx, f.db, "events"); n != 3 {
				t.Fatalf("events = %d, want 3", n)
			}
			if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusSucceeded) || taskRow.Version != 4 {
				t.Fatalf("task = %s version %d, want succeeded/4", taskRow.Status, taskRow.Version)
			}
			attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
			if attemptRow.Status != string(task.AttemptSucceeded) || !bytes.Equal(attemptRow.ResultFingerprint, env.ResultFingerprint) {
				t.Fatalf("attempt = %+v, want unchanged succeeded", attemptRow)
			}
		})
	}
}

func TestCompleteAfterReconcilerLeaseExpirationIsStale(t *testing.T) {
	f := setupClaimedFixture(t, 300*time.Millisecond)
	startClaimedAttempt(t, f)
	expireLeaseDirect(t, f.ctx, f.db, f.taskID)
	res, err := (&Reconciler{DB: f.db.Pool, Jitter: testJitter(0.5)}).ReconcileOnce(f.ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if res.ExpiredLeases != 1 {
		t.Fatalf("ReconcileResult = %+v, want 1 expired", res)
	}
	svc := newCompleteService(f.db.Pool, testJitter(0.5))

	env, err := svc.Complete(f.ctx, completeRequestFromFixture(f, task.OutcomeSucceeded))
	if env != nil {
		t.Fatalf("late Complete envelope = %+v, want nil", env)
	}
	requireSchedulerError(t, err, 409, CodeStaleLease)
	if n := countRows(t, f.ctx, f.db, "events"); n != 3 {
		t.Fatalf("events = %d, want unchanged 3", n)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptLeaseExpired) || len(attemptRow.ResultFingerprint) != 0 {
		t.Fatalf("attempt = %+v, want unchanged lease_expired with NULL fingerprint", attemptRow)
	}
	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusRetryWait) || taskRow.Version != 4 {
		t.Fatalf("task = %s version %d, want unchanged retry_wait/4", taskRow.Status, taskRow.Version)
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
		t.Fatalf("quota_reservations = %d, want 0", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})
}

func TestCompleteActiveRejectsInvalidOwnership(t *testing.T) {
	cases := []struct {
		name       string
		wantStatus int
		wantCode   string
		arrange    func(t *testing.T, f *claimedFixture, req *CompleteRequest)
	}{
		{
			name: "expired lease", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(t *testing.T, f *claimedFixture, _ *CompleteRequest) {
				expireLeaseDirect(t, f.ctx, f.db, f.taskID)
			},
		},
		{
			name: "wrong token", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *CompleteRequest) { req.Token = "k1.invalid" },
		},
		{
			name: "wrong epoch", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *CompleteRequest) { req.Epoch++ },
		},
		{
			name: "wrong incarnation", wantStatus: 409, wantCode: CodeStaleIncarnation,
			arrange: func(_ *testing.T, _ *claimedFixture, req *CompleteRequest) { req.IncarnationID = uuid.New() },
		},
		{
			name: "superseded incarnation", wantStatus: 409, wantCode: CodeStaleIncarnation,
			arrange: func(t *testing.T, f *claimedFixture, _ *CompleteRequest) {
				registerClaimDaemon(t, f.ctx, f.db, claimTestDaemonID, uuid.New())
			},
		},
		{
			name: "quarantined daemon", wantStatus: 409, wantCode: CodeDaemonQuarantined,
			arrange: func(t *testing.T, f *claimedFixture, _ *CompleteRequest) {
				if _, err := f.db.Pool.Exec(f.ctx,
					`UPDATE daemons SET status = 'quarantined' WHERE id = $1`, claimTestDaemonID); err != nil {
					t.Fatalf("quarantine daemon: %v", err)
				}
			},
		},
		{
			name: "unregistered daemon", wantStatus: 409, wantCode: CodeDaemonNotRegistered,
			arrange: func(_ *testing.T, _ *claimedFixture, req *CompleteRequest) { req.DaemonID = "ghost-daemon" },
		},
		{
			name: "unknown attempt", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *CompleteRequest) { req.AttemptID = uuid.New() },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			startClaimedAttempt(t, f)
			svc := newCompleteService(f.db.Pool, testJitter(0.5))
			req := completeRequestFromFixture(f, task.OutcomeSucceeded)
			tc.arrange(t, f, &req)

			env, err := svc.Complete(f.ctx, req)
			if env != nil {
				t.Fatalf("Complete envelope = %+v, want nil", env)
			}
			requireSchedulerError(t, err, tc.wantStatus, tc.wantCode)
			assertActiveAttemptUnchanged(t, f, 2)
		})
	}
}

func TestCompleteLockWaitCrossesExpiryRejected(t *testing.T) {
	const ttl = 500 * time.Millisecond
	f := setupClaimedFixture(t, ttl)
	startClaimedAttempt(t, f)
	svc := newCompleteService(f.db.Pool, testJitter(0.5))

	conn := f.db.Conn(t)
	lockTx, err := conn.Begin(f.ctx)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	defer func() { _ = lockTx.Rollback(f.ctx) }()
	var lockedID uuid.UUID
	if err := lockTx.QueryRow(f.ctx, `SELECT id FROM tasks WHERE id = $1 FOR UPDATE`, f.taskID).Scan(&lockedID); err != nil {
		t.Fatalf("lock task row: %v", err)
	}

	type result struct {
		env *CompletionEnvelope
		err error
	}
	done := make(chan result, 1)
	completeCtx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
	defer cancel()
	go func() {
		env, err := svc.Complete(completeCtx, completeRequestFromFixture(f, task.OutcomeSucceeded))
		done <- result{env: env, err: err}
	}()

	waitForBlockedLock(t, f.ctx, f.db, "tasks")
	time.Sleep(ttl + 200*time.Millisecond)
	if err := lockTx.Rollback(f.ctx); err != nil {
		t.Fatalf("release task row lock: %v", err)
	}
	select {
	case res := <-done:
		if res.env != nil {
			t.Fatalf("Complete envelope = %+v, want nil", res.env)
		}
		requireSchedulerError(t, res.err, 409, CodeStaleLease)
	case <-time.After(5 * time.Second):
		t.Fatal("Complete did not finish after releasing the task row lock")
	}
	assertActiveAttemptUnchanged(t, f, 2)
}

func TestCompleteConcurrentSameRequestReplaysOnce(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	startClaimedAttempt(t, f)
	exitZero := int32(0)
	req := completeRequestFromFixture(f, task.OutcomeSucceeded)
	req.ExitCode = &exitZero

	const concurrency = 4
	services := make([]*CompleteService, 0, concurrency)
	for i := 0; i < concurrency; i++ {
		services = append(services, newCompleteService(f.db.NewPool(t), testJitter(0.5)))
	}
	type result struct {
		env *CompletionEnvelope
		err error
	}
	results := make([]result, concurrency)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			env, err := services[idx].Complete(f.ctx, req)
			results[idx] = result{env: env, err: err}
		}(i)
	}
	close(start)
	wg.Wait()

	firsts := 0
	replays := 0
	var fingerprint []byte
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("concurrent Complete %d error = %v", i, res.err)
		}
		if res.env == nil || !res.env.CompletionAccepted {
			t.Fatalf("concurrent Complete %d envelope = %+v", i, res.env)
		}
		if res.env.CommittedTaskStatus != task.StatusSucceeded || res.env.AttemptStatus != task.AttemptSucceeded {
			t.Fatalf("concurrent Complete %d statuses = %s/%s, want succeeded/succeeded",
				i, res.env.CommittedTaskStatus, res.env.AttemptStatus)
		}
		if res.env.IdempotentReplay {
			replays++
		} else {
			firsts++
		}
		if fingerprint == nil {
			fingerprint = res.env.ResultFingerprint
		} else if !bytes.Equal(fingerprint, res.env.ResultFingerprint) {
			t.Fatalf("concurrent Complete %d fingerprint = %x, want %x", i, res.env.ResultFingerprint, fingerprint)
		}
	}
	if firsts != 1 || replays != concurrency-1 {
		t.Fatalf("concurrent Complete first=%d replay=%d, want 1/%d", firsts, replays, concurrency-1)
	}
	if n := countRows(t, f.ctx, f.db, "events"); n != 3 {
		t.Fatalf("events = %d, want 3", n)
	}
	if n := countRows(t, f.ctx, f.db, "leases"); n != 0 {
		t.Fatalf("leases = %d, want 0", n)
	}
	if n := countRows(t, f.ctx, f.db, "quota_reservations"); n != 0 {
		t.Fatalf("quota_reservations = %d, want 0", n)
	}
	assertQuotaInUse(t, f.ctx, f.db, map[string]int32{"global": 0, "provider:codex": 0})
	f.db.AssertQuotaInvariants(t, f.ctx)
}
