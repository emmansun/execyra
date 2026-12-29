package integration

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/internal/testkit/compete"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

const rh006Seed int64 = 424242

func nthEventOfKind(t *testing.T, api *pgapi.API, taskID uuid.UUID, kind events.Kind, idx int) taskEventWire {
	t.Helper()
	evs := eventsByKind(listEventsOK(t, api.URL, taskID, ""), kind)
	if idx >= len(evs) {
		t.Fatalf("%s events = %d, want more than index %d", kind, len(evs), idx)
	}
	return evs[idx]
}

// assertRetryScheduledPayload checks the retry_scheduled event's observable
// properties rather than mirroring the production jitter formula: the base
// tier, the signed jitter bound, next_run_at == timestamp + base + jitter, and
// agreement with tasks.next_run_at. It returns the observed jitter_ms so the
// caller can assert the seeded sequence is not degenerate.
func assertRetryScheduledPayload(t *testing.T, ev taskEventWire, lease *fakedaemon.Lease, attemptNo int,
	baseMs int64, taskRow taskDBRow, label string) int64 {
	t.Helper()
	if ev.AttemptID == nil || *ev.AttemptID != lease.AttemptID {
		t.Fatalf("%s: attempt_id does not match attempt %d", label, attemptNo)
	}
	p := parseEventPayload(t, ev)
	gotBase, ok := payloadInt64(p, "base_delay_ms")
	if !ok || gotBase != baseMs {
		t.Fatalf("%s: base_delay_ms = (%d,%t), want %d", label, gotBase, ok, baseMs)
	}
	gotJitter, ok := payloadInt64(p, "jitter_ms")
	if !ok {
		t.Fatalf("%s: jitter_ms missing from payload", label)
	}
	maxJitter := (baseMs + 4) / 5
	if gotJitter < -maxJitter || gotJitter > maxJitter {
		t.Fatalf("%s: jitter_ms = %d outside +-%d (20%% of base)", label, gotJitter, maxJitter)
	}
	ts := payloadTime(t, p, "timestamp")
	nextRunAt := payloadTime(t, p, "next_run_at")
	wantDelay := time.Duration(baseMs+gotJitter) * time.Millisecond
	if diff := nextRunAt.Sub(ts) - wantDelay; diff < -5*time.Millisecond || diff > 5*time.Millisecond {
		t.Fatalf("%s: next_run_at - timestamp = %s, want %s (base %d ms + jitter %d ms)",
			label, nextRunAt.Sub(ts), wantDelay, baseMs, gotJitter)
	}
	if diff := nextRunAt.Sub(taskRow.NextRunAt); diff < -5*time.Millisecond || diff > 5*time.Millisecond {
		t.Fatalf("%s: next_run_at differs from task.next_run_at by %s", label, diff)
	}
	if from, _ := payloadString(p, "from_status"); from != "running" {
		t.Fatalf("%s: from_status = %q, want running", label, from)
	}
	if to, _ := payloadString(p, "to_status"); to != "retry_wait" {
		t.Fatalf("%s: to_status = %q, want retry_wait", label, to)
	}
	if st, _ := payloadString(p, "attempt_status"); st != "failed" {
		t.Fatalf("%s: attempt_status = %q, want failed", label, st)
	}
	if code, _ := payloadString(p, "error_code"); code != "timeout" {
		t.Fatalf("%s: error_code = %q, want timeout", label, code)
	}
	if no, ok := payloadInt64(p, "attempt_no"); !ok || no != int64(attemptNo) {
		t.Fatalf("%s: attempt_no = (%d,%t), want %d", label, no, ok, attemptNo)
	}
	if outcome, _ := payloadString(p, "outcome"); outcome != "failed" {
		t.Fatalf("%s: outcome = %q, want failed", label, outcome)
	}
	if payloadHasKey(p, "termination_result") {
		t.Fatalf("%s: retry_scheduled payload unexpectedly carries termination_result", label)
	}
	return gotJitter
}

// requireNonDegenerateJitter asserts that a fixed seed produced at least one
// non-zero signed jitter sample, so the jitter path is actually exercised.
func requireNonDegenerateJitter(t *testing.T, jitters []int64, label string) {
	t.Helper()
	if len(jitters) < 2 {
		t.Fatalf("%s: observed jitter samples = %d, want >= 2", label, len(jitters))
	}
	for _, j := range jitters {
		if j != 0 {
			return
		}
	}
	t.Fatalf("%s: all jitter_ms samples are zero: %v", label, jitters)
}

// 8.6 RH-006: timeout failures follow the retry backoff schedule with signed
// jitter derived from the configured seed, bounded attempts, requeue
// promotion, and a capped 300s third tier.
func TestRH006_RetryPolicyBackoff(t *testing.T) {
	c := compete.StartCase(t, "RH-006")
	c.Run(t, "max_attempts_3_exhaustion", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{
			Quotas: map[string]int{"global": 1000, "provider:codex": 1000},
			Jitter: task.NewSeededJitter(rh006Seed),
		})
		snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
		taskID := snap.ID

		fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
		registerOK(t, fd, "register daemon-1")

		baseDelays := []int64{30000, 120000}
		observedJitters := make([]int64, 0, len(baseDelays))
		for n := 1; n <= 3; n++ {
			label := fmt.Sprintf("attempt %d", n)
			lease := claimOK(t, fd, "claim "+label)
			if lease.TaskID != taskID || lease.AttemptNo != int32(n) || lease.Epoch != int64(n) {
				t.Fatalf("%s: lease = (task=%s attempt_no=%d epoch=%d), want (task=%s %d %d)",
					label, lease.TaskID, lease.AttemptNo, lease.Epoch, taskID, n, n)
			}
			startOK(t, fd, "start "+label)
			env := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "failed", ErrorCode: "timeout"}, "complete "+label)
			if !env.CompletionAccepted || env.IdempotentReplay {
				t.Fatalf("%s: envelope = (accepted=%t replay=%t), want (true, false)",
					label, env.CompletionAccepted, env.IdempotentReplay)
			}
			if env.CommittedOutcome != "failed" || env.AttemptStatus != "failed" ||
				env.ErrorCode != "timeout" || !env.TerminationConfirmed ||
				env.ExecutionCleanupStatus != "confirmed" || len(env.ResultFingerprint) == 0 ||
				env.FinishedAt.IsZero() {
				t.Fatalf("%s: envelope = (outcome=%s attempt_status=%s error_code=%s confirmed=%t cleanup=%s)",
					label, env.CommittedOutcome, env.AttemptStatus, env.ErrorCode,
					env.TerminationConfirmed, env.ExecutionCleanupStatus)
			}
			att := getAttemptRow(t, db, lease.AttemptID)
			if att.Status != "failed" || !att.ErrorCode.Valid || att.ErrorCode.String != "timeout" ||
				!att.TerminationConfirmed || att.ExecutionCleanupStatus != "confirmed" ||
				len(att.ResultFingerprint) == 0 {
				t.Fatalf("%s: attempt row = (status=%s error_code=%s confirmed=%t cleanup=%s fingerprint=%d)",
					label, att.Status, att.ErrorCode.String, att.TerminationConfirmed,
					att.ExecutionCleanupStatus, len(att.ResultFingerprint))
			}

			if n < 3 {
				if env.CommittedTaskStatus != "retry_wait" || env.CurrentTaskStatus != "retry_wait" {
					t.Fatalf("%s: envelope task status = (%s,%s), want retry_wait",
						label, env.CommittedTaskStatus, env.CurrentTaskStatus)
				}
				if !att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "retry_wait" {
					t.Fatalf("%s: attempt committed_task_status = %q, want retry_wait", label, att.CommittedTaskStatus.String)
				}
				taskRow := requireTaskStatus(t, db, taskID, "retry_wait", label)
				if !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "timeout" {
					t.Fatalf("%s: task error_code = %q, want timeout", label, taskRow.ErrorCode.String)
				}
				if taskRow.CurrentAttemptID.Valid {
					t.Fatalf("%s: retry_wait task has current_attempt_id set", label)
				}
				baseMs := baseDelays[n-1]
				ev := nthEventOfKind(t, api, taskID, events.KindTaskRetryScheduled, n-1)
				gotJitter := assertRetryScheduledPayload(t, ev, lease, n, baseMs, taskRow, label)
				observedJitters = append(observedJitters, gotJitter)

				// Not claimable and not requeued before the backoff expires.
				if rec := reconcileOnce(t, api); rec.Requeued != 0 || rec.ExpiredLeases != 0 {
					t.Fatalf("%s: reconcile before due = (expired=%d requeued=%d), want (0,0)",
						label, rec.ExpiredLeases, rec.Requeued)
				}
				requireDaemonNoContent(t, fd.Claim(), "claim before due "+label)

				makeRetryDue(t, db, taskID)
				rec := reconcileOnce(t, api)
				if rec.Requeued != 1 {
					t.Fatalf("%s: reconcile requeued = %d, want 1", label, rec.Requeued)
				}
				requireTaskStatus(t, db, taskID, "queued", label+" requeued")
				requeuedEv := nthEventOfKind(t, api, taskID, events.KindTaskRequeued, n-1)
				if requeuedEv.AttemptID != nil {
					t.Fatalf("%s: task.requeued attempt_id = %s, want null", label, *requeuedEv.AttemptID)
				}
			} else {
				if env.CommittedTaskStatus != "failed" || env.CurrentTaskStatus != "failed" {
					t.Fatalf("%s: terminal envelope task status = (%s,%s), want failed",
						label, env.CommittedTaskStatus, env.CurrentTaskStatus)
				}
				if !att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "failed" {
					t.Fatalf("%s: attempt committed_task_status = %q, want failed", label, att.CommittedTaskStatus.String)
				}
				taskRow := requireTaskStatus(t, db, taskID, "failed", label)
				if !taskRow.ErrorCode.Valid || taskRow.ErrorCode.String != "timeout" {
					t.Fatalf("%s: task error_code = %q, want timeout", label, taskRow.ErrorCode.String)
				}
				if taskRow.CurrentAttemptID.Valid {
					t.Fatalf("%s: failed task still has current_attempt_id", label)
				}
				if got := countAttempts(t, db); got != 3 {
					t.Fatalf("%s: attempts = %d, want 3", label, got)
				}
				evs := listEventsOK(t, api.URL, taskID, "")
				last := evs[len(evs)-1]
				if last.Kind != string(events.KindTaskFailed) {
					t.Fatalf("%s: last event kind = %s, want task.failed", label, last.Kind)
				}
				if last.AttemptID == nil || *last.AttemptID != lease.AttemptID {
					t.Fatalf("%s: task.failed attempt_id does not match attempt 3", label)
				}
				fp := parseEventPayload(t, last)
				if exhausted, ok := payloadBool(fp, "retry_exhausted"); !ok || !exhausted {
					t.Fatalf("%s: retry_exhausted = (%t,%t), want true", label, exhausted, ok)
				}
				if st, _ := payloadString(fp, "attempt_status"); st != "failed" {
					t.Fatalf("%s: task.failed attempt_status = %q, want failed", label, st)
				}
				if from, _ := payloadString(fp, "from_status"); from != "running" {
					t.Fatalf("%s: task.failed from_status = %q, want running", label, from)
				}
				if to, _ := payloadString(fp, "to_status"); to != "failed" {
					t.Fatalf("%s: task.failed to_status = %q, want failed", label, to)
				}
				if code, _ := payloadString(fp, "error_code"); code != "timeout" {
					t.Fatalf("%s: task.failed error_code = %q, want timeout", label, code)
				}
				if payloadHasKey(fp, "base_delay_ms") || payloadHasKey(fp, "jitter_ms") {
					t.Fatalf("%s: task.failed payload unexpectedly carries backoff fields", label)
				}
			}

			if countLeases(t, db) != 0 || countReservations(t, db) != 0 ||
				quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
				t.Fatalf("%s: quota/lease leak: leases=%d reservations=%d global=%d provider:codex=%d",
					label, countLeases(t, db), countReservations(t, db),
					quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
			}
			verifyQuotaInvariants(t, db)
		}
		requireNonDegenerateJitter(t, observedJitters, "RH-006 max_attempts=3")
		requireDaemonNoContent(t, fd.Claim(), "claim after terminal failure")
		assertCurrentAttemptConsistency(t, db, "RH-006 max_attempts=3")

		finalRow := getTaskRow(t, db, taskID)
		exhaustedOK := finalRow.Status == "failed" && finalRow.ErrorCode.Valid &&
			finalRow.ErrorCode.String == "timeout" && !finalRow.CurrentAttemptID.Valid &&
			countAttempts(t, db) == 3 && countLeases(t, db) == 0 && countReservations(t, db) == 0
		c.Assert("max_attempts=3 terminal failure with no lease or quota leak", exhaustedOK,
			fmt.Sprintf("status=%s error_code=%q current_attempt_set=%t attempts=%d leases=%d reservations=%d",
				finalRow.Status, finalRow.ErrorCode.String, finalRow.CurrentAttemptID.Valid,
				countAttempts(t, db), countLeases(t, db), countReservations(t, db)), "RH-006")
		jitterNonZero := false
		for _, j := range observedJitters {
			if j != 0 {
				jitterNonZero = true
				break
			}
		}
		c.Assert("max_attempts=3 seeded jitter non-degenerate", len(observedJitters) == 2 && jitterNonZero,
			fmt.Sprintf("jitters=%v", observedJitters), "RH-006")
	})

	c.Run(t, "max_attempts_5_caps_third_tier_at_300s", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{
			Quotas: map[string]int{"global": 1000, "provider:codex": 1000},
			Jitter: task.NewSeededJitter(rh006Seed),
		})
		snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 5})
		taskID := snap.ID

		fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
		registerOK(t, fd, "register daemon-1")

		baseDelays := []int64{30000, 120000, 300000}
		observedJitters := make([]int64, 0, len(baseDelays))
		for n := 1; n <= 3; n++ {
			label := fmt.Sprintf("attempt %d", n)
			lease := claimOK(t, fd, "claim "+label)
			if lease.TaskID != taskID || lease.AttemptNo != int32(n) || lease.Epoch != int64(n) {
				t.Fatalf("%s: lease = (task=%s attempt_no=%d epoch=%d), want (task=%s %d %d)",
					label, lease.TaskID, lease.AttemptNo, lease.Epoch, taskID, n, n)
			}
			startOK(t, fd, "start "+label)
			env := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "failed", ErrorCode: "timeout"}, "complete "+label)
			if env.CommittedTaskStatus != "retry_wait" || env.CurrentTaskStatus != "retry_wait" {
				t.Fatalf("%s: envelope task status = (%s,%s), want retry_wait",
					label, env.CommittedTaskStatus, env.CurrentTaskStatus)
			}
			taskRow := requireTaskStatus(t, db, taskID, "retry_wait", label)
			baseMs := baseDelays[n-1]
			ev := nthEventOfKind(t, api, taskID, events.KindTaskRetryScheduled, n-1)
			if n == 3 && baseMs != 300000 {
				t.Fatalf("third tier base delay = %d, want 300000", baseMs)
			}
			gotJitter := assertRetryScheduledPayload(t, ev, lease, n, baseMs, taskRow, label)
			if n == 3 && (gotJitter < -60000 || gotJitter > 60000) {
				t.Fatalf("third tier jitter = %d outside +-60000 (20%% of 300s)", gotJitter)
			}
			observedJitters = append(observedJitters, gotJitter)
			if n < 3 {
				makeRetryDue(t, db, taskID)
				rec := reconcileOnce(t, api)
				if rec.Requeued != 1 {
					t.Fatalf("%s: reconcile requeued = %d, want 1", label, rec.Requeued)
				}
			}
			if countLeases(t, db) != 0 || countReservations(t, db) != 0 ||
				quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
				t.Fatalf("%s: quota/lease leak after failed completion", label)
			}
			verifyQuotaInvariants(t, db)
		}
		requireNonDegenerateJitter(t, observedJitters, "RH-006 max_attempts=5")
		// Third tier is capped: a fourth attempt would fail at 300s again, never
		// 1200s. Verify the base delay helper agrees with the observed cap.
		capDelay, err := task.RetryBaseDelay(4)
		if err != nil {
			t.Fatalf("RetryBaseDelay(4): %v", err)
		}
		if capDelay != 300*time.Second {
			t.Fatalf("RetryBaseDelay(4) = %s, want 300s", capDelay)
		}
		assertCurrentAttemptConsistency(t, db, "RH-006 max_attempts=5")
		jitterNonZero := false
		for _, j := range observedJitters {
			if j != 0 {
				jitterNonZero = true
				break
			}
		}
		c.Assert("max_attempts=5 third tier capped at 300s with non-degenerate jitter",
			capDelay == 300*time.Second && len(observedJitters) == 3 && jitterNonZero,
			fmt.Sprintf("RetryBaseDelay(4)=%s jitters=%v", capDelay, observedJitters), "RH-006")
	})
}

// 8.7 RH-010: a heartbeat before lease expiry extends the lease, concurrent
// heartbeats after expiry all fail with 409 STALE_LEASE, and a daemon whose
// local clock is skewed still obeys server-side time decisions.
func TestRH010_LeaseBoundaryAndClockOffset(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 2 * time.Second,
		Quotas:   map[string]int{"global": 1000, "provider:codex": 1000},
	})

	// Task 1: heartbeat before expiry succeeds and extends the lease.
	task1, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
	fd1 := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd1, "register daemon-1")
	lease1 := claimOK(t, fd1, "claim task 1")
	if lease1.TaskID != task1 {
		t.Fatalf("daemon-1 claimed task %s, want %s", lease1.TaskID, task1)
	}
	beforeRow, ok := getLeaseRow(t, db, task1)
	if !ok {
		t.Fatalf("lease row missing after claim")
	}
	hb := heartbeatOK(t, fd1, "heartbeat before expiry")
	if hb.CancelRequested || hb.TaskStatus != "leased" {
		t.Fatalf("heartbeat response = (cancel_requested=%t, task_status=%s), want (false, leased)",
			hb.CancelRequested, hb.TaskStatus)
	}
	afterRow, ok := getLeaseRow(t, db, task1)
	if !ok {
		t.Fatalf("lease row missing after heartbeat")
	}
	if diff := hb.ExpiresAt.Sub(afterRow.ExpiresAt); diff < -time.Millisecond || diff > time.Millisecond {
		t.Fatalf("heartbeat expires_at differs from persisted lease by %s", diff)
	}
	if !hb.ExpiresAt.After(lease1.ExpiresAt) {
		t.Fatalf("heartbeat did not extend expires_at beyond claim TTL")
	}
	if !afterRow.ExpiresAt.After(beforeRow.ExpiresAt) || !afterRow.HeartbeatAt.After(beforeRow.HeartbeatAt) {
		t.Fatalf("persisted lease was not renewed by heartbeat")
	}

	// Wait until the lease expires, then multiple concurrent heartbeats lose.
	waitLeaseExpired(t, db, task1)
	expiredLease, ok := getLeaseRow(t, db, task1)
	if !ok {
		t.Fatalf("lease row missing after expiry")
	}
	baseTask := getTaskRow(t, db, task1)
	baseAttempt := getAttemptRow(t, db, lease1.AttemptID)
	baseEvents := countEventsForTask(t, db, task1)
	wireLease1 := wireClaimResponse{
		TaskID:    lease1.TaskID,
		AttemptID: lease1.AttemptID,
		AttemptNo: lease1.AttemptNo,
		Epoch:     lease1.Epoch,
		Token:     lease1.Token,
		ExpiresAt: lease1.ExpiresAt,
	}

	const probes = 5
	type probeResult struct {
		res *wireResult
		err error
	}
	results := make([]probeResult, probes)
	barrier := pg.NewBarrier(probes)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	var wg sync.WaitGroup
	for i := 0; i < probes; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				results[idx] = probeResult{err: werr}
				return
			}
			r, rerr := rawHeartbeatFor(api.URL, pg.DefaultDaemonToken, lease1.IncarnationID, wireLease1)
			results[idx] = probeResult{res: r, err: rerr}
		}(i)
	}
	wg.Wait()
	cancel()
	for i, r := range results {
		if !wireErrorIs(r.res, r.err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("expired heartbeat probe %d: got %s, want 409 STALE_LEASE", i, wireSummary(r.res, r.err))
		}
	}
	requireTaskRowEqual(t, getTaskRow(t, db, task1), baseTask, "expired heartbeat: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease1.AttemptID), baseAttempt, "expired heartbeat: attempt")
	curLease, ok := getLeaseRow(t, db, task1)
	if !ok {
		t.Fatalf("lease row disappeared after expired heartbeats")
	}
	requireLeaseRowEqual(t, curLease, expiredLease, "expired heartbeat: lease")
	if n := countEventsForTask(t, db, task1); n != baseEvents {
		t.Fatalf("expired heartbeats produced events: got %d, want %d", n, baseEvents)
	}

	// Task 2: daemon-2 runs with a clock skewed +2h; server-side decisions still
	// use database time.
	task2, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
	fd2 := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:     api.URL,
		DaemonID:    pg.DefaultDaemonID2,
		Token:       pg.DefaultDaemonToken2,
		ClockOffset: 2 * time.Hour,
	})
	if fd2.ClockOffset() != 2*time.Hour {
		t.Fatalf("daemon-2 clock offset = %s, want 2h", fd2.ClockOffset())
	}
	if skew := fd2.Now().Sub(time.Now()); skew < 119*time.Minute || skew > 121*time.Minute {
		t.Fatalf("daemon-2 Now() skew = %s, want ~2h", skew)
	}
	registerOK(t, fd2, "register daemon-2")
	claimBefore := time.Now()
	lease2 := claimOK(t, fd2, "claim task 2")
	claimAfter := time.Now()
	if lease2.TaskID != task2 {
		t.Fatalf("daemon-2 claimed task %s, want %s", lease2.TaskID, task2)
	}
	// TTL granted from server time, not the daemon's +2h local clock.
	if lease2.ExpiresAt.Before(claimBefore.Add(-time.Second)) || lease2.ExpiresAt.After(claimAfter.Add(7*time.Second)) {
		t.Fatalf("lease2 expires_at = %s, want within ~2s of server now", lease2.ExpiresAt.Format(time.RFC3339Nano))
	}
	if !lease2.ExpiresAt.Before(fd2.Now()) {
		t.Fatalf("lease2 expires_at is not before daemon-2 skewed clock")
	}
	leaseRow2, ok := getLeaseRow(t, db, task2)
	if !ok {
		t.Fatalf("lease row missing for task 2")
	}
	if diff := lease2.ExpiresAt.Sub(leaseRow2.ExpiresAt); diff < -time.Millisecond || diff > time.Millisecond {
		t.Fatalf("lease2 wire expires_at differs from DB by %s", diff)
	}

	hb2 := heartbeatOK(t, fd2, "daemon-2 heartbeat")
	if hb2.CancelRequested || hb2.TaskStatus != "leased" {
		t.Fatalf("daemon-2 heartbeat = (cancel_requested=%t task_status=%s), want (false, leased)",
			hb2.CancelRequested, hb2.TaskStatus)
	}
	if !hb2.ExpiresAt.Before(fd2.Now()) {
		t.Fatalf("daemon-2 heartbeat expires_at is after its skewed clock, unexpected")
	}
	startOK(t, fd2, "daemon-2 start")
	hb3 := heartbeatOK(t, fd2, "daemon-2 heartbeat running")
	if hb3.TaskStatus != "running" || hb3.CancelRequested {
		t.Fatalf("daemon-2 running heartbeat = (task_status=%s cancel_requested=%t), want (running, false)",
			hb3.TaskStatus, hb3.CancelRequested)
	}
	env := completeOK(t, fd2, fakedaemon.CompleteOptions{Outcome: "succeeded"}, "daemon-2 complete")
	if env.CommittedTaskStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" {
		t.Fatalf("daemon-2 complete = (%s,%s), want succeeded",
			env.CommittedTaskStatus, env.CurrentTaskStatus)
	}
	requireTaskStatus(t, db, task2, "succeeded", "task 2")

	// The reconciler reclaims task 1 using DB time regardless of daemon skew.
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 {
		t.Fatalf("reconcile expired = %d, want 1 (task 1)", rec.ExpiredLeases)
	}
	task1Row := requireTaskStatus(t, db, task1, "retry_wait", "task 1 reclaimed")
	if !task1Row.ErrorCode.Valid || task1Row.ErrorCode.String != "lease_expired" {
		t.Fatalf("task 1 error_code = %q, want lease_expired", task1Row.ErrorCode.String)
	}
	requireNoLeases(t, db, "RH-010 final")
	requireNoReservations(t, db, "RH-010 final")
	if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
		t.Fatalf("quota in_use = (%d,%d), want (0,0)",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
	}
	evs1 := listEventsOK(t, api.URL, task1, "")
	requireAllEventsValid(t, evs1, task1, "task 1 events")
	evs2 := listEventsOK(t, api.URL, task2, "")
	requireAllEventsValid(t, evs2, task2, "task 2 events")
	assertCurrentAttemptConsistency(t, db, "RH-010 final")
	verifyQuotaInvariants(t, db)
}
