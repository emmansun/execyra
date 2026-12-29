package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/cluster"
	"github.com/emmansun/execyra/internal/testkit/compete"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// decodeWireQuiet is the goroutine-safe variant of decodeWire: it never calls
// t.Fatalf and never includes the response body in its error.
func decodeWireQuiet[T any](res *wireResult) (T, error) {
	var out T
	if res == nil {
		return out, errors.New("nil response")
	}
	if len(res.Body) == 0 {
		return out, errors.New("empty response body")
	}
	if err := json.Unmarshal(res.Body, &out); err != nil {
		return out, fmt.Errorf("decode failed (json error %v)", err)
	}
	return out, nil
}

func isTerminalTaskStatus(status string) bool {
	return status == "succeeded" || status == "failed" || status == "cancelled"
}

// 8.22 RH-M1-023: Claim, Start, Complete, Cancel and ReconcileOnce run
// concurrently across multiple API processes and rounds. No unhandled
// deadlock/serialization leftovers, no lock waits, no quota leaks, every task
// ends with at most one authoritative lease and a consistent event stream, and
// a concurrently running VerifyQuotaInvariants never reports a cross-statement
// false positive (a real mismatch still fails fast).
func TestRH_M1_023_ConcurrentClaimCompleteReconciler(t *testing.T) {
	c := compete.StartCase(t, "RH-023")

	db := pg.NewMigrated(t)
	const daemonCount = 4
	daemonTokens := make([]pg.DaemonToken, daemonCount)
	for i := 0; i < daemonCount; i++ {
		daemonTokens[i] = pg.DaemonToken{
			DaemonID: fmt.Sprintf("daemon-%02d", i+1),
			Token:    fmt.Sprintf("daemon-token-%02d-0123456789abcdef", i+1),
		}
	}
	cl := cluster.StartCluster(t, db, 2,
		cluster.WithQuotas(map[string]int{"global": 10000, "provider:codex": 10000}),
		cluster.WithLeaseTTL(60*time.Second),
		cluster.WithBootstrapTokens(pg.DefaultManagementToken, daemonTokens),
	)
	urls := cl.URLs()

	incs := make([]uuid.UUID, daemonCount)
	for i := 0; i < daemonCount; i++ {
		incs[i] = uuid.New()
		regRes, regErr := rawRegister(urls[0], daemonTokens[i].Token, incs[i])
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("register %s: %s", daemonTokens[i].DaemonID, wireSummary(regRes, regErr))
		}
	}

	// A verifier samples quota invariants continuously on its own snapshot
	// while all writer goroutines are active.
	stopVerify := make(chan struct{})
	var stopVerifyOnce sync.Once
	var verifyWG sync.WaitGroup
	var verifyMu sync.Mutex
	var verifyErrs []string
	verifyWG.Add(1)
	go func() {
		defer verifyWG.Done()
		for {
			select {
			case <-stopVerify:
				return
			default:
			}
			vctx, vcancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := store.VerifyQuotaInvariants(vctx, db.Pool)
			vcancel()
			if err != nil {
				verifyMu.Lock()
				if len(verifyErrs) < 5 {
					verifyErrs = append(verifyErrs, err.Error())
				}
				verifyMu.Unlock()
				return
			}
			select {
			case <-stopVerify:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	stopVerifier := func() {
		stopVerifyOnce.Do(func() { close(stopVerify) })
		verifyWG.Wait()
	}
	t.Cleanup(stopVerifier)

	type workerOutcome struct {
		ok      bool
		summary string
		claims  int
	}
	type simpleOutcome struct {
		ok      bool
		summary string
	}

	for round := 0; round < c.Rounds(); round++ {
		label := fmt.Sprintf("round %d", round+1)
		taskIDs := make([]uuid.UUID, daemonCount)
		for i := range taskIDs {
			snap := createTaskWith(t, urls[0], map[string]any{"max_attempts": 3})
			taskIDs[i] = snap.ID
		}

		barrier := compete.NewBarrier(daemonCount + 2)
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)

		workerOut := make([]workerOutcome, daemonCount)
		var workersWG sync.WaitGroup
		for i := 0; i < daemonCount; i++ {
			workersWG.Add(1)
			go func(idx int) {
				defer workersWG.Done()
				out := workerOutcome{ok: true}
				defer func() { workerOut[idx] = out }()
				if werr := barrier.Wait(ctx); werr != nil {
					out.ok = false
					out.summary = "barrier: " + werr.Error()
					return
				}
				tok := daemonTokens[idx].Token
				inc := incs[idx]
				base := urls[idx%len(urls)]
				for step := 0; step < 16; step++ {
					claimRes, cerr := rawClaimWith(base, tok, inc, uuid.NewString(), "1.0.0", []string{pg.DefaultProvider}, 1)
					if cerr != nil {
						out.ok = false
						out.summary = "claim transport error: " + cerr.Error()
						return
					}
					if claimRes.Status == http.StatusNoContent {
						return
					}
					if claimRes.Status != http.StatusOK {
						out.ok = false
						out.summary = "claim " + wireSummary(claimRes, cerr)
						return
					}
					lease, derr := decodeWireQuiet[wireClaimResponse](claimRes)
					if derr != nil {
						out.ok = false
						out.summary = "claim decode: " + derr.Error()
						return
					}
					out.claims++

					startRes, serr := rawStartFor(base, tok, inc, lease)
					if serr != nil {
						out.ok = false
						out.summary = "start transport error: " + serr.Error()
						return
					}
					var outcome, errCode, term string
					switch {
					case startRes.Status == http.StatusOK:
						if (idx+out.claims)%2 == 0 {
							outcome = "succeeded"
						} else {
							outcome = "failed"
							errCode = "timeout"
						}
					case wireErrorIs(startRes, serr, http.StatusConflict, "CANCELLATION_REQUESTED"):
						outcome, errCode, term = "failed", "cancelled", "graceful"
					default:
						out.ok = false
						out.summary = "start " + wireSummary(startRes, serr)
						return
					}

					compRes, comerr := rawCompleteFor(base, tok, inc, lease, outcome, errCode, term)
					if comerr == nil && wireErrorIs(compRes, comerr, http.StatusUnprocessableEntity, "TERMINATION_RESULT_REQUIRED") {
						compRes, comerr = rawCompleteFor(base, tok, inc, lease, outcome, errCode, "graceful")
					}
					if comerr != nil {
						out.ok = false
						out.summary = "complete transport error: " + comerr.Error()
						return
					}
					if compRes.Status != http.StatusOK {
						out.ok = false
						out.summary = "complete " + wireSummary(compRes, comerr)
						return
					}
				}
				out.ok = false
				out.summary = "claim loop did not drain after 16 steps"
			}(i)
		}

		var cancelerOut simpleOutcome
		workersWG.Add(1)
		go func() {
			defer workersWG.Done()
			out := simpleOutcome{ok: true}
			defer func() { cancelerOut = out }()
			if werr := barrier.Wait(ctx); werr != nil {
				out.ok = false
				out.summary = "barrier: " + werr.Error()
				return
			}
			for i, tid := range taskIDs {
				res, err := rawDo(urls[i%len(urls)], http.MethodPost,
					"/v1/tasks/"+tid.String()+"/cancel", pg.DefaultManagementToken, nil, nil)
				if err != nil {
					out.ok = false
					out.summary = "cancel transport error: " + err.Error()
					return
				}
				if res.Status != http.StatusOK && res.Status != http.StatusAccepted {
					out.ok = false
					out.summary = "cancel " + wireSummary(res, err)
					return
				}
			}
		}()

		stopRecon := make(chan struct{})
		var reconWG sync.WaitGroup
		var reconOut simpleOutcome
		reconWG.Add(1)
		go func() {
			defer reconWG.Done()
			out := simpleOutcome{ok: true}
			defer func() { reconOut = out }()
			if werr := barrier.Wait(ctx); werr != nil {
				out.ok = false
				out.summary = "barrier: " + werr.Error()
				return
			}
			for {
				select {
				case <-stopRecon:
					return
				default:
				}
				rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, rerr := newDirectReconciler(db).ReconcileOnce(rctx)
				rcancel()
				if rerr != nil {
					out.ok = false
					out.summary = "reconcile error: " + rerr.Error()
					return
				}
				select {
				case <-stopRecon:
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
		}()

		workersWG.Wait()
		close(stopRecon)
		reconWG.Wait()
		cancel()

		workersOK := true
		workerErrs := ""
		for i, wo := range workerOut {
			if !wo.ok {
				workersOK = false
				workerErrs += fmt.Sprintf("worker %d: %s; ", i+1, wo.summary)
			}
		}
		c.Assert(label+" workers no unexpected status", workersOK, workerErrs, "RH-023")
		c.Assert(label+" canceler ok", cancelerOut.ok, cancelerOut.summary, "RH-023")
		c.Assert(label+" reconciler ok", reconOut.ok, reconOut.summary, "RH-023")

		// Drain any residual non-terminal state so every round ends clean.
		dbExec(t, db, `UPDATE leases SET expires_at = clock_timestamp() - interval '1 second'`)
		dbExec(t, db, `UPDATE tasks SET next_run_at = clock_timestamp() - interval '1 second' WHERE status = 'retry_wait'`)
		reconcileOnceDB(t, db)
		for pass := 0; pass < 10; pass++ {
			pending := false
			for _, tid := range taskIDs {
				row := getTaskRow(t, db, tid)
				switch row.Status {
				case "queued", "retry_wait":
					res, err := rawDo(urls[0], http.MethodPost,
						"/v1/tasks/"+tid.String()+"/cancel", pg.DefaultManagementToken, nil, nil)
					if !wireStatusIs(res, err, http.StatusOK) && !wireStatusIs(res, err, http.StatusAccepted) {
						t.Fatalf("%s cleanup cancel: %s", label, wireSummary(res, err))
					}
					pending = true
				case "leased", "running", "cancelling":
					dbExec(t, db, `UPDATE leases SET expires_at = clock_timestamp() - interval '1 second' WHERE task_id = $1`, tid)
					pending = true
				case "succeeded", "failed", "cancelled":
				default:
					t.Fatalf("%s: unexpected task status %q", label, row.Status)
				}
			}
			if !pending {
				break
			}
			reconcileOnceDB(t, db)
		}

		for _, tid := range taskIDs {
			row := getTaskRow(t, db, tid)
			if !isTerminalTaskStatus(row.Status) {
				t.Fatalf("%s: task %s status = %q, want terminal", label, tid, row.Status)
			}
			if row.CurrentAttemptID.Valid {
				t.Fatalf("%s: terminal task %s still has current_attempt_id", label, tid)
			}
			requireNoLease(t, db, tid, label)
			evs := listEventsOK(t, urls[0], tid, "")
			requireEventSeqContiguous(t, evs, "", label)
			requireAllEventsValid(t, evs, tid, label)
			if countEventKind(evs, events.KindTaskCreated) != 1 {
				t.Fatalf("%s: task %s task.created events = %d, want 1", label, tid, countEventKind(evs, events.KindTaskCreated))
			}
			attempts := countAttemptsForTask(t, db, tid)
			leased := countEventKind(evs, events.KindTaskLeased)
			if leased != attempts {
				t.Fatalf("%s: task %s leased events = %d, attempts = %d", label, tid, leased, attempts)
			}
			if attempts > 0 {
				maxAttemptNo := dbCount(t, db, `SELECT COALESCE(max(attempt_no), 0) FROM attempts WHERE task_id = $1`, tid)
				if attempts != maxAttemptNo {
					t.Fatalf("%s: task %s attempt numbers not contiguous (count=%d max=%d)", label, tid, attempts, maxAttemptNo)
				}
			}
			snap := getTaskOK(t, urls[0], tid)
			if snap.CurrentAttempt != nil || snap.Lease != nil {
				t.Fatalf("%s: terminal task %s snapshot still exposes current_attempt/lease", label, tid)
			}
		}

		if n := countLeases(t, db); n != 0 {
			t.Fatalf("%s: leases = %d, want 0", label, n)
		}
		if n := countReservations(t, db); n != 0 {
			t.Fatalf("%s: quota_reservations = %d, want 0", label, n)
		}
		requireInUse(t, db, "global", 0, label)
		requireInUse(t, db, "provider:codex", 0, label)
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, label)
		if n := lockWaitCount(t, db); n != 0 {
			t.Fatalf("%s: pg_stat_activity lock waiters = %d, want 0", label, n)
		}
	}

	stopVerifier()
	verifyMu.Lock()
	verifierSeen := append([]string(nil), verifyErrs...)
	verifyMu.Unlock()
	c.Assert("concurrent VerifyQuotaInvariants saw no violation", len(verifierSeen) == 0,
		strings.Join(verifierSeen, " | "), "RH-023")

	assertCurrentAttemptConsistency(t, db, "8.22 final")

	// A real quota mismatch must still fail fast in VerifyQuotaInvariants.
	c.Run(t, "true_mismatch_fail_fast", func(t *testing.T) {
		db2, _ := startTestAPI(t, pgapi.APIConfig{})
		if affected := dbExec(t, db2,
			`UPDATE quotas SET in_use = in_use + 1 WHERE scope_key = 'global'`); affected != 1 {
			t.Fatalf("inject quota mismatch: affected %d rows, want 1", affected)
		}
		if err := store.VerifyQuotaInvariants(context.Background(), db2.Pool); err == nil {
			t.Fatal("VerifyQuotaInvariants returned nil despite injected in_use mismatch")
		} else if !store.IsQuotaInvariantError(err) {
			t.Fatalf("VerifyQuotaInvariants error type = %T, want *store.QuotaInvariantError", err)
		} else {
			var qerr *store.QuotaInvariantError
			if !errors.As(err, &qerr) {
				t.Fatalf("errors.As(*store.QuotaInvariantError) failed")
			}
			found := false
			for _, m := range qerr.Mismatches {
				if m.ScopeKey == "global" && m.InUse == 1 && m.ReservationCount == 0 {
					found = true
				}
			}
			if !found {
				t.Fatalf("mismatches = %+v, want global in_use=1 reservations=0", qerr.Mismatches)
			}
		}
	})
}

// 8.23 RH-M1-024: heartbeat/start/complete waiting on a Task row lock that is
// released after the lease expires must judge expiry with clock_timestamp() and
// return 409 STALE_LEASE without modifying any row or event.
func TestRH_M1_024_LeaseExpiryBoundaryLockWait(t *testing.T) {
	c := compete.StartCase(t, "RH-024")
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 2 * time.Second,
	})
	snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
	taskID := snap.ID

	fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")
	lease := claimOK(t, fd, "claim")
	if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 {
		t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d), want task %s attempt 1 epoch 1",
			lease.TaskID, lease.AttemptNo, lease.Epoch, taskID)
	}
	startOK(t, fd, "start")

	inc := fd.IncarnationID()
	leaseWire := wireLeaseFromFake(lease)
	baseTask := getTaskRow(t, db, taskID)
	baseAttempt := getAttemptRow(t, db, lease.AttemptID)
	baseLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatal("lease row missing after start")
	}
	if n := countEventsForTask(t, db, taskID); n != 3 {
		t.Fatalf("events after start = %d, want 3", n)
	}
	if n := countReservationsForAttempt(t, db, lease.AttemptID); n != 2 {
		t.Fatalf("reservations after start = %d, want 2", n)
	}
	requireInUse(t, db, "global", 1, "before lock wait")
	requireInUse(t, db, "provider:codex", 1, "before lock wait")

	lock := db.LockTaskRow(t, taskID)

	type controlOutcome struct {
		res    *wireResult
		err    error
		action string
	}
	outcomes := make([]controlOutcome, 3)
	barrier := compete.NewBarrier(3)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		if werr := barrier.Wait(ctx); werr != nil {
			outcomes[0] = controlOutcome{err: werr, action: "heartbeat"}
			return
		}
		res, err := rawHeartbeatFor(api.URL, pg.DefaultDaemonToken, inc, leaseWire)
		outcomes[0] = controlOutcome{res: res, err: err, action: "heartbeat"}
	}()
	go func() {
		defer wg.Done()
		if werr := barrier.Wait(ctx); werr != nil {
			outcomes[1] = controlOutcome{err: werr, action: "start"}
			return
		}
		res, err := rawStartFor(api.URL, pg.DefaultDaemonToken, inc, leaseWire)
		outcomes[1] = controlOutcome{res: res, err: err, action: "start"}
	}()
	go func() {
		defer wg.Done()
		if werr := barrier.Wait(ctx); werr != nil {
			outcomes[2] = controlOutcome{err: werr, action: "complete"}
			return
		}
		res, err := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, leaseWire, "succeeded", "", "")
		outcomes[2] = controlOutcome{res: res, err: err, action: "complete"}
	}()

	waitUntil(t, 10*time.Second, "3 requests waiting on task row lock", func(ctx context.Context) (bool, error) {
		var n int
		if err := db.Pool.QueryRow(ctx, lockWaitersSQL).Scan(&n); err != nil {
			return false, err
		}
		return n >= 3, nil
	})

	now := waitPastLeaseExpiry(t, db, taskID)
	if !now.After(baseLease.ExpiresAt) {
		t.Fatalf("database clock %s did not pass lease expires_at %s", now, baseLease.ExpiresAt)
	}

	if err := lock.Release(context.Background()); err != nil {
		t.Fatalf("release task row lock: %v", err)
	}
	wg.Wait()

	rejectedOK := true
	for _, out := range outcomes {
		if out.err != nil {
			rejectedOK = false
			t.Fatalf("%s transport error: %v", out.action, out.err)
		}
		if !wireErrorIs(out.res, out.err, http.StatusConflict, "STALE_LEASE") {
			rejectedOK = false
		}
		env := requireError(t, out.res, http.StatusConflict, "STALE_LEASE", out.action+" after lease expiry")
		requireDetailString(t, env, "attempt_id", lease.AttemptID.String(), out.action+" after lease expiry")
		requireDetailString(t, env, "task_id", taskID.String(), out.action+" after lease expiry")
	}

	requireOwnedRowsEqual(t, db, taskID, lease.AttemptID, baseTask, baseAttempt, baseLease, "after expiry boundary rejections")
	if n := countEventsForTask(t, db, taskID); n != 3 {
		t.Fatalf("events after rejections = %d, want 3", n)
	}
	if n := countReservationsForAttempt(t, db, lease.AttemptID); n != 2 {
		t.Fatalf("reservations after rejections = %d, want 2", n)
	}
	requireInUse(t, db, "global", 1, "after expiry boundary rejections")
	requireInUse(t, db, "provider:codex", 1, "after expiry boundary rejections")
	recoveredTask := getTaskRow(t, db, taskID)
	stateUnchanged := countEventsForTask(t, db, taskID) == 3 &&
		countReservationsForAttempt(t, db, lease.AttemptID) == 2 && countLeases(t, db) == 1 &&
		quotaInUse(t, db, "global") == 1 && quotaInUse(t, db, "provider:codex") == 1 &&
		recoveredTask.Version == baseTask.Version && recoveredTask.EventSeq == baseTask.EventSeq
	c.Assert("RH-024 lock-wait expiry boundary rejections", rejectedOK && stateUnchanged,
		fmt.Sprintf("rejected=%t events=%d reservations=%d leases=%d global=%d provider:codex=%d version=%d/%d event_seq=%d/%d",
			rejectedOK, countEventsForTask(t, db, taskID), countReservationsForAttempt(t, db, lease.AttemptID),
			countLeases(t, db), quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"),
			recoveredTask.Version, baseTask.Version, recoveredTask.EventSeq, baseTask.EventSeq), "RH-024")
	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "8.23 lease expiry boundary")
}
