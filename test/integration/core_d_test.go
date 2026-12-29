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

func wireLeaseFromFake(l *fakedaemon.Lease) wireClaimResponse {
	return wireClaimResponse{
		TaskID:            l.TaskID,
		AttemptID:         l.AttemptID,
		AttemptNo:         l.AttemptNo,
		Epoch:             l.Epoch,
		Token:             l.Token,
		ExpiresAt:         l.ExpiresAt,
		Provider:          l.Provider,
		RepoURL:           l.RepoURL,
		Ref:               l.Ref,
		InstructionSHA256: l.InstructionSHA256,
		CancelRequested:   l.CancelRequested,
		TaskStatus:        l.TaskStatus,
	}
}

func countAttemptsForTask(t *testing.T, db *pg.DB, taskID uuid.UUID) int {
	t.Helper()
	return dbCount(t, db, `SELECT count(*) FROM attempts WHERE task_id = $1`, taskID)
}

func flipTokenChar(token string) string {
	raw := []byte(token)
	if len(raw) == 0 {
		return "x"
	}
	if raw[len(raw)-1] == 'A' {
		raw[len(raw)-1] = 'B'
	} else {
		raw[len(raw)-1] = 'A'
	}
	return string(raw)
}

func eventSeqs(evs []taskEventWire) []int64 {
	out := make([]int64, len(evs))
	for i, ev := range evs {
		out[i] = ev.TaskSeq
	}
	return out
}

// 8.8 RH-011: Complete and Cancel race on the same running attempt. Each
// round must commit exactly one terminal state, release quota exactly once,
// and a late same-attempt Complete must never override committed cancellation.
func TestRH011_CompleteVsCancelRace(t *testing.T) {
	c := compete.StartCase(t, "RH-011")
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 60 * time.Second,
		Quotas:   map[string]int{"global": 1000, "provider:codex": 1000},
	})
	inc, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("new incarnation id: %v", err)
	}
	regRes, regErr := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
	if regErr != nil || regRes == nil || regRes.Status != http.StatusOK {
		t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
	}

	barrier := compete.NewBarrier(2)
	completeWins, cancelWins := 0, 0
	for round := 0; round < c.Rounds(); round++ {
		label := fmt.Sprintf("round %d", round+1)
		snap := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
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

		type outcome struct {
			res *wireResult
			err error
		}
		var comp, cancel outcome
		ctx, stop := context.WithTimeout(context.Background(), 60*time.Second)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				comp.err = werr
				return
			}
			comp.res, comp.err = rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, "succeeded", "", "")
		}()
		go func() {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				cancel.err = werr
				return
			}
			cancel.res, cancel.err = rawDo(api.URL, http.MethodPost, "/v1/tasks/"+taskID.String()+"/cancel",
				pg.DefaultManagementToken, nil, nil)
		}()
		wg.Wait()
		stop()

		noTransport := comp.err == nil && cancel.err == nil
		no5xx := noTransport &&
			comp.res.Status < http.StatusInternalServerError && cancel.res.Status < http.StatusInternalServerError
		c.Assert(label+" no transport/5xx error", no5xx,
			wireSummary(comp.res, comp.err)+" / "+wireSummary(cancel.res, cancel.err), "RH-011")
		if !noTransport || !no5xx {
			t.Fatalf("%s: transport error or 5xx: %s / %s",
				label, wireSummary(comp.res, comp.err), wireSummary(cancel.res, cancel.err))
		}

		var taskStatus string
		switch {
		case comp.res.Status == http.StatusOK:
			completeWins++
			// Complete committed first: Cancel must observe the terminal task
			// and answer 200 with the succeeded snapshot (not 202).
			if cancel.res.Status != http.StatusOK {
				t.Fatalf("%s: complete won but cancel status = %d, want 200 snapshot", label, cancel.res.Status)
			}
			cancelSnap := decodeWire[taskSnapshotWire](t, cancel.res, label+" cancel snapshot")
			if cancelSnap.Status != "succeeded" {
				t.Fatalf("%s: complete won but cancel snapshot status = %q, want succeeded", label, cancelSnap.Status)
			}
			taskRow := requireTaskStatus(t, db, taskID, "succeeded", label+" complete-wins")
			if taskRow.CurrentAttemptID.Valid {
				t.Fatalf("%s: succeeded task still has current_attempt_id", label)
			}
			if !taskRow.ErrorCode.Valid {
				// fine: succeeded tasks have no error_code
			} else if taskRow.ErrorCode.String != "" {
				t.Fatalf("%s: succeeded task error_code = %q, want null", label, taskRow.ErrorCode.String)
			}
			att := getAttemptRow(t, db, lease.AttemptID)
			if att.Status != "succeeded" || len(att.ResultFingerprint) == 0 ||
				!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "succeeded" {
				t.Fatalf("%s: attempt = (status=%s committed=%s fingerprint=%d), want succeeded",
					label, att.Status, att.CommittedTaskStatus.String, len(att.ResultFingerprint))
			}
			taskStatus = "succeeded"
			evs := listEventsOK(t, api.URL, taskID, "")
			requireEventKinds(t, evs, []events.Kind{
				events.KindTaskCreated,
				events.KindTaskLeased,
				events.KindTaskStarted,
				events.KindTaskSucceeded,
			}, label+" complete-wins events")
			requireEventSeqContiguous(t, evs, "", label+" complete-wins events")
			requireAllEventsValid(t, evs, taskID, label+" complete-wins events")
		case cancel.res.Status == http.StatusAccepted:
			cancelWins++
			cancelSnap := decodeWire[taskSnapshotWire](t, cancel.res, label+" cancel snapshot")
			if cancelSnap.Status != "cancelling" || cancelSnap.CancelRequestedAt == nil {
				t.Fatalf("%s: cancel snapshot = (status=%s cancel_requested_at set=%t), want cancelling",
					label, cancelSnap.Status, cancelSnap.CancelRequestedAt != nil)
			}
			// The bare Complete without termination_result must be rejected 422
			// and must not write anything.
			requireError(t, comp.res, http.StatusUnprocessableEntity, "TERMINATION_RESULT_REQUIRED",
				label+" complete during cancelling without termination_result")
			requireNullDetails(t, comp.res, label+" complete 422 details")
			if got := getAttemptRow(t, db, lease.AttemptID).Status; got != "running" {
				t.Fatalf("%s: rejected complete changed attempt status to %q, want running", label, got)
			}
			if n := countEventsForTask(t, db, taskID); n != 4 {
				t.Fatalf("%s: rejected complete produced events: got %d, want 4", label, n)
			}

			// Confirm termination with graceful; the cancellation intent wins
			// regardless of the reported succeeded outcome.
			confirmRes, cerr2 := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, "succeeded", "", "graceful")
			if !wireStatusIs(confirmRes, cerr2, http.StatusOK) {
				t.Fatalf("%s: confirming complete: %s", label, wireSummary(confirmRes, cerr2))
			}
			env := decodeWire[fakedaemon.CompletionEnvelope](t, confirmRes, label+" confirming complete")
			if env.AttemptID != lease.AttemptID.String() || !env.CompletionAccepted || env.IdempotentReplay ||
				env.CommittedOutcome != "succeeded" || env.CommittedTaskStatus != "cancelled" ||
				env.AttemptStatus != "cancelled" || !env.TerminationConfirmed ||
				env.ExecutionCleanupStatus != "confirmed" || len(env.ResultFingerprint) == 0 ||
				env.FinishedAt.IsZero() || env.CurrentTaskStatus != "cancelled" {
				t.Fatalf("%s: confirming envelope = (committed=%s attempt=%s outcome=%s confirmed=%t cleanup=%s current=%s)",
					label, env.CommittedTaskStatus, env.AttemptStatus, env.CommittedOutcome,
					env.TerminationConfirmed, env.ExecutionCleanupStatus, env.CurrentTaskStatus)
			}
			cancelTask := requireTaskStatus(t, db, taskID, "cancelled", label+" cancelled task")
			if cancelTask.CurrentAttemptID.Valid || cancelTask.ErrorCode.Valid {
				t.Fatalf("%s: cancelled task = (current set=%t error_code set=%t), want NULL/NULL",
					label, cancelTask.CurrentAttemptID.Valid, cancelTask.ErrorCode.Valid)
			}
			att := getAttemptRow(t, db, lease.AttemptID)
			if att.Status != "cancelled" || !att.TerminationResult.Valid || att.TerminationResult.String != "graceful" ||
				!att.TerminationConfirmed || att.ExecutionCleanupStatus != "confirmed" ||
				!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "cancelled" ||
				!bytes.Equal(att.ResultFingerprint, env.ResultFingerprint) || len(att.ResultFingerprint) == 0 {
				t.Fatalf("%s: cancelled attempt row = (status=%s termination=%s confirmed=%t cleanup=%s committed=%s)",
					label, att.Status, att.TerminationResult.String, att.TerminationConfirmed,
					att.ExecutionCleanupStatus, att.CommittedTaskStatus.String)
			}
			taskStatus = "cancelled"

			evs := listEventsOK(t, api.URL, taskID, "")
			requireEventKinds(t, evs, []events.Kind{
				events.KindTaskCreated,
				events.KindTaskLeased,
				events.KindTaskStarted,
				events.KindTaskCancelRequested,
				events.KindTaskCancelled,
			}, label+" cancel-wins events")
			requireEventSeqContiguous(t, evs, "", label+" cancel-wins events")
			requireAllEventsValid(t, evs, taskID, label+" cancel-wins events")
			if countEventKind(evs, events.KindTaskSucceeded) != 0 {
				t.Fatalf("%s: cancel-wins produced a task.succeeded event", label)
			}
			cancelledEv := evs[4]
			if cancelledEv.AttemptID == nil || *cancelledEv.AttemptID != lease.AttemptID {
				t.Fatalf("%s: task.cancelled attempt_id does not match the cancelled attempt", label)
			}
			cp := parseEventPayload(t, cancelledEv)
			if from, _ := payloadString(cp, "from_status"); from != "cancelling" {
				t.Fatalf("%s: task.cancelled from_status = %q, want cancelling", label, from)
			}
			if to, _ := payloadString(cp, "to_status"); to != "cancelled" {
				t.Fatalf("%s: task.cancelled to_status = %q, want cancelled", label, to)
			}
			if st, _ := payloadString(cp, "attempt_status"); st != "cancelled" {
				t.Fatalf("%s: task.cancelled attempt_status = %q, want cancelled", label, st)
			}
			if outcome, _ := payloadString(cp, "outcome"); outcome != "succeeded" {
				t.Fatalf("%s: task.cancelled outcome = %q, want succeeded", label, outcome)
			}
			if tr, _ := payloadString(cp, "termination_result"); tr != "graceful" {
				t.Fatalf("%s: task.cancelled termination_result = %q, want graceful", label, tr)
			}
			if conf, ok := payloadBool(cp, "termination_confirmed"); !ok || !conf {
				t.Fatalf("%s: task.cancelled termination_confirmed = (%t,%t), want true", label, conf, ok)
			}
			if cl, _ := payloadString(cp, "execution_cleanup_status"); cl != "confirmed" {
				t.Fatalf("%s: task.cancelled execution_cleanup_status = %q, want confirmed", label, cl)
			}

			baseTask := getTaskRow(t, db, taskID)
			baseAttempt := getAttemptRow(t, db, lease.AttemptID)
			baseEvents := countEventsForTask(t, db, taskID)

			// Late same-attempt success without termination_result must not
			// overwrite the committed cancellation: 409 ALREADY_FINALIZED and
			// no row/event changes.
			lateRes, lerr := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, "succeeded", "", "")
			if !wireStatusIs(lateRes, lerr, http.StatusConflict) {
				t.Fatalf("%s: late complete: %s, want 409 ALREADY_FINALIZED", label, wireSummary(lateRes, lerr))
			}
			requireError(t, lateRes, http.StatusConflict, "ALREADY_FINALIZED", label+" late complete")
			requireNullDetails(t, lateRes, label+" late complete details")
			requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, label+" late complete: task")
			requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, label+" late complete: attempt")
			if n := countEventsForTask(t, db, taskID); n != baseEvents {
				t.Fatalf("%s: late complete produced events: got %d, want %d", label, n, baseEvents)
			}

			// Identical replay of the committed result returns the original
			// envelope (cancelled) without writing.
			replayRes, rerr := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, lease, "succeeded", "", "graceful")
			if !wireStatusIs(replayRes, rerr, http.StatusOK) {
				t.Fatalf("%s: idempotent replay: %s", label, wireSummary(replayRes, rerr))
			}
			replayEnv := decodeWire[fakedaemon.CompletionEnvelope](t, replayRes, label+" idempotent replay")
			if !replayEnv.CompletionAccepted || !replayEnv.IdempotentReplay ||
				replayEnv.CommittedOutcome != "succeeded" || replayEnv.CommittedTaskStatus != "cancelled" ||
				replayEnv.AttemptStatus != "cancelled" || !replayEnv.TerminationConfirmed ||
				replayEnv.ExecutionCleanupStatus != "confirmed" ||
				!bytes.Equal(replayEnv.ResultFingerprint, env.ResultFingerprint) ||
				!replayEnv.FinishedAt.Equal(env.FinishedAt) || replayEnv.CurrentTaskStatus != "cancelled" {
				t.Fatalf("%s: replay envelope = (accepted=%t replay=%t committed=%s attempt=%s fingerprint_equal=%t)",
					label, replayEnv.CompletionAccepted, replayEnv.IdempotentReplay,
					replayEnv.CommittedTaskStatus, replayEnv.AttemptStatus,
					bytes.Equal(replayEnv.ResultFingerprint, env.ResultFingerprint))
			}
			requireTaskRowEqual(t, getTaskRow(t, db, taskID), baseTask, label+" replay: task")
			requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), baseAttempt, label+" replay: attempt")
			if n := countEventsForTask(t, db, taskID); n != baseEvents {
				t.Fatalf("%s: replay produced events: got %d, want %d", label, n, baseEvents)
			}
		default:
			c.Assert(label+" legal complete/cancel outcomes", false,
				wireSummary(comp.res, comp.err)+" / "+wireSummary(cancel.res, cancel.err), "RH-011")
			t.Fatalf("%s: unexpected outcome pair: complete=%s cancel=%s",
				label, wireSummary(comp.res, comp.err), wireSummary(cancel.res, cancel.err))
		}

		// Unique terminal state, single attempt, quota released exactly once.
		if taskStatus != "succeeded" && taskStatus != "cancelled" {
			t.Fatalf("%s: terminal status = %q, want succeeded or cancelled", label, taskStatus)
		}
		if n := countAttemptsForTask(t, db, taskID); n != 1 {
			t.Fatalf("%s: attempts for task = %d, want 1", label, n)
		}
		requireNoLeases(t, db, label+" quota check")
		requireNoReservations(t, db, label+" quota check")
		if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
			t.Fatalf("%s: quota in_use = (%d,%d), want (0,0)",
				label, quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
		}
		finalEvs := listEventsOK(t, api.URL, taskID, "")
		terminalEvents := countEventKind(finalEvs, events.KindTaskSucceeded) + countEventKind(finalEvs, events.KindTaskCancelled)
		c.Assert(label+" unique terminal event", terminalEvents == 1,
			fmt.Sprintf("terminal events=%d", terminalEvents), "RH-011")
		if terminalEvents != 1 {
			t.Fatalf("%s: terminal events = %d, want exactly 1", label, terminalEvents)
		}
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, label+" RH-011")
	}
	c.Assert("all rounds exercised", completeWins+cancelWins == c.Rounds(),
		fmt.Sprintf("complete_wins=%d cancel_wins=%d rounds=%d", completeWins, cancelWins, c.Rounds()), "RH-011")
}

// 8.9 RH-013: audit events persist with contiguous task_seq, cursor recovery
// is gapless and duplicate-free, invalid transitions/forged ownership write
// nothing, concurrent claim/complete allocates unique task_seq, and payloads
// carry only whitelisted keys (never instruction/token).
func TestRH013_EventPersistenceAndCursorRecovery(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{})

	marker := "rh013-secret-instruction-" + uuid.NewString()
	body := taskBodyWith(map[string]any{"instruction": marker, "max_attempts": 3})
	createRes := createTaskRes(t, api.URL, body, "")
	requireStatus(t, createRes, http.StatusCreated, "create task with instruction marker")
	requireNoForbidden(t, string(createRes.Body), map[string]string{
		"instruction marker": marker,
		"instruction field":  `"instruction"`,
	}, "create task response")
	snap := decodeWire[taskSnapshotWire](t, createRes, "create task")
	taskID := snap.ID
	if snap.InstructionSHA256 != sha256Hex(marker) {
		t.Fatalf("instruction_sha256 mismatch: got %q, want sha256 of marker", snap.InstructionSHA256)
	}

	fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")
	lease := claimOK(t, fd, "claim")
	startResp := startOK(t, fd, "start")
	if startResp.TaskStatus != "running" || startResp.AttemptStatus != "running" ||
		startResp.Idempotent || startResp.AttemptID != lease.AttemptID || startResp.Epoch != lease.Epoch {
		t.Fatalf("start response = (task=%s attempt=%s epoch=%d idempotent=%t)",
			startResp.TaskStatus, startResp.AttemptStatus, startResp.Epoch, startResp.Idempotent)
	}

	// Repeated Start is idempotent and writes no extra event.
	startAgain := startOK(t, fd, "repeat start")
	if !startAgain.Idempotent || startAgain.AttemptStatus != "running" {
		t.Fatalf("repeat start = (idempotent=%t attempt_status=%s), want (true, running)",
			startAgain.Idempotent, startAgain.AttemptStatus)
	}
	if n := countEventsForTask(t, db, taskID); n != 3 {
		t.Fatalf("events after repeated start = %d, want 3", n)
	}

	// Forged ownership credentials are rejected without any state or event write.
	taskBefore := getTaskRow(t, db, taskID)
	attemptBefore := getAttemptRow(t, db, lease.AttemptID)
	leaseBefore, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("lease row missing after start")
	}
	wireLease := wireLeaseFromFake(lease)
	forged := wireLease
	forged.Token = flipTokenChar(lease.Token)
	if hbRes, hbErr := rawHeartbeatFor(api.URL, pg.DefaultDaemonToken, lease.IncarnationID, forged); !wireErrorIs(hbRes, hbErr, http.StatusConflict, "STALE_LEASE") {
		t.Fatalf("forged heartbeat: %s, want 409 STALE_LEASE", wireSummary(hbRes, hbErr))
	}
	if stRes, stErr := rawStartFor(api.URL, pg.DefaultDaemonToken, lease.IncarnationID, forged); !wireErrorIs(stRes, stErr, http.StatusConflict, "STALE_LEASE") {
		t.Fatalf("forged start: %s, want 409 STALE_LEASE", wireSummary(stRes, stErr))
	}
	if cpRes, cpErr := rawCompleteFor(api.URL, pg.DefaultDaemonToken, lease.IncarnationID, forged, "succeeded", "", ""); !wireErrorIs(cpRes, cpErr, http.StatusConflict, "STALE_LEASE") {
		t.Fatalf("forged complete: %s, want 409 STALE_LEASE", wireSummary(cpRes, cpErr))
	}
	wrongEpoch := wireLease
	wrongEpoch.Epoch = lease.Epoch + 1
	if stRes, stErr := rawStartFor(api.URL, pg.DefaultDaemonToken, lease.IncarnationID, wrongEpoch); !wireErrorIs(stRes, stErr, http.StatusConflict, "STALE_LEASE") {
		t.Fatalf("wrong epoch start: %s, want 409 STALE_LEASE", wireSummary(stRes, stErr))
	}
	requireTaskRowEqual(t, getTaskRow(t, db, taskID), taskBefore, "forged ownership: task")
	requireAttemptRowEqual(t, getAttemptRow(t, db, lease.AttemptID), attemptBefore, "forged ownership: attempt")
	curLease, ok := getLeaseRow(t, db, taskID)
	if !ok {
		t.Fatalf("lease row disappeared after forged requests")
	}
	requireLeaseRowEqual(t, curLease, leaseBefore, "forged ownership: lease")
	if n := countEventsForTask(t, db, taskID); n != 3 {
		t.Fatalf("events after forged requests = %d, want 3", n)
	}

	env := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "succeeded"}, "complete")
	if env.CommittedTaskStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" {
		t.Fatalf("complete envelope = (%s,%s), want succeeded", env.CommittedTaskStatus, env.CurrentTaskStatus)
	}
	requireTaskStatus(t, db, taskID, "succeeded", "task after complete")

	evs := listEventsOK(t, api.URL, taskID, "")
	requireEventKinds(t, evs, []events.Kind{
		events.KindTaskCreated,
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskSucceeded,
	}, "task lifecycle events")
	requireEventSeqContiguous(t, evs, "", "task lifecycle events")
	requireAllEventsValid(t, evs, taskID, "task lifecycle events")
	if evs[0].AttemptID != nil {
		t.Fatalf("task.created event has non-null attempt_id")
	}
	for i := 1; i < len(evs); i++ {
		if evs[i].AttemptID == nil || *evs[i].AttemptID != lease.AttemptID {
			t.Fatalf("event[%d] (%s) attempt_id does not match the leased attempt", i, evs[i].Kind)
		}
	}

	// Payload whitelist and desensitization on raw payload and response bytes.
	forbidden := map[string]string{
		"instruction marker": marker,
		"lease token":        lease.Token,
		"management token":   pg.DefaultManagementToken,
		"daemon token":       pg.DefaultDaemonToken,
		"instruction field":  `"instruction"`,
		"Authorization":      "Authorization",
		"Bearer":             "Bearer",
	}
	for _, ev := range evs {
		requireNoForbidden(t, string(ev.Payload), forbidden, "event "+ev.Kind+" payload")
		allowed, err := events.AllowedKeys(events.Kind(ev.Kind))
		if err != nil {
			t.Fatalf("allowed keys for %s: %v", ev.Kind, err)
		}
		payload := parseEventPayload(t, ev)
		for k := range payload {
			found := false
			for _, a := range allowed {
				if k == a {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("event %s carries non-whitelisted key %q", ev.Kind, k)
			}
		}
	}
	eventsRes := listEventsQuery(t, api.URL, taskID, "")
	requireStatus(t, eventsRes, http.StatusOK, "list events raw")
	requireNoForbidden(t, string(eventsRes.Body), forbidden, "events response")

	// Terminal task: Cancel is a 200 snapshot no-op; no state/event writes.
	beforeCancel := getTaskOK(t, api.URL, taskID)
	cancelRes := cancelTaskRes(t, api.URL, taskID)
	requireStatus(t, cancelRes, http.StatusOK, "cancel terminal task")
	cancelSnap := decodeWire[taskSnapshotWire](t, cancelRes, "cancel terminal snapshot")
	if cancelSnap.Status != "succeeded" || cancelSnap.Version != beforeCancel.Version {
		t.Fatalf("cancel terminal snapshot = (status=%s version=%d), want (succeeded, %d)",
			cancelSnap.Status, cancelSnap.Version, beforeCancel.Version)
	}
	if n := countEventsForTask(t, db, taskID); n != 4 {
		t.Fatalf("events after terminal cancel = %d, want 4", n)
	}

	// Duplicate identical Complete replays without new events; a conflicting
	// result is ALREADY_FINALIZED and also writes nothing.
	replayEnv := completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "succeeded"}, "idempotent complete replay")
	if !replayEnv.IdempotentReplay || !replayEnv.CompletionAccepted ||
		replayEnv.CommittedTaskStatus != "succeeded" ||
		!bytes.Equal(replayEnv.ResultFingerprint, env.ResultFingerprint) ||
		!replayEnv.FinishedAt.Equal(env.FinishedAt) {
		t.Fatalf("replay envelope = (accepted=%t replay=%t committed=%s fingerprint_equal=%t)",
			replayEnv.CompletionAccepted, replayEnv.IdempotentReplay, replayEnv.CommittedTaskStatus,
			bytes.Equal(replayEnv.ResultFingerprint, env.ResultFingerprint))
	}
	if n := countEventsForTask(t, db, taskID); n != 4 {
		t.Fatalf("events after idempotent complete replay = %d, want 4", n)
	}
	requireDaemonError(t, fd.CompleteWith(fakedaemon.CompleteOptions{
		Outcome: "failed", ErrorCode: "timeout",
	}), http.StatusConflict, "ALREADY_FINALIZED", "conflicting complete after terminal")
	if n := countEventsForTask(t, db, taskID); n != 4 {
		t.Fatalf("events after conflicting complete = %d, want 4", n)
	}

	// Cursor pagination: gapless recovery and out-of-range empty results.
	listSeqs := func(query, label string) []int64 {
		t.Helper()
		res := listEventsQuery(t, api.URL, taskID, query)
		requireStatus(t, res, http.StatusOK, label)
		return eventSeqs(decodeWire[taskEventsWire](t, res, label).Events)
	}
	if got := listSeqs("limit=1", "limit=1"); len(got) != 1 || got[0] != 1 {
		t.Fatalf("limit=1 seqs = %v, want [1]", got)
	}
	if got := listSeqs("after_seq=1&limit=1", "after_seq=1&limit=1"); len(got) != 1 || got[0] != 2 {
		t.Fatalf("after_seq=1&limit=1 seqs = %v, want [2]", got)
	}
	if got := listSeqs("after_seq=2&limit=2", "after_seq=2&limit=2"); len(got) != 2 || got[0] != 3 || got[1] != 4 {
		t.Fatalf("after_seq=2&limit=2 seqs = %v, want [3 4]", got)
	}
	for _, query := range []string{"after_seq=4", "after_seq=100"} {
		res := listEventsQuery(t, api.URL, taskID, query)
		requireStatus(t, res, http.StatusOK, query)
		if string(res.Body) != `{"events":[]}` {
			t.Fatalf("%s body = %s, want {\"events\":[]}", query, string(res.Body))
		}
	}
	for _, tc := range []struct{ query, field string }{
		{"after_seq=-1", "after_seq"},
		{"after_seq=abc", "after_seq"},
		{"limit=0", "limit"},
		{"limit=201", "limit"},
	} {
		res := listEventsQuery(t, api.URL, taskID, tc.query)
		envErr := requireError(t, res, http.StatusUnprocessableEntity, "INVALID_REQUEST", tc.query)
		requireFieldDetail(t, envErr, tc.field, tc.query)
	}
	requireError(t, listEventsQuery(t, api.URL, uuid.New(), ""), http.StatusNotFound, "TASK_NOT_FOUND", "unknown task events")
	badIDRes := doJSON(t, api.URL, http.MethodGet, "/v1/tasks/not-a-uuid/events", pg.DefaultManagementToken, nil)
	badEnv := requireError(t, badIDRes, http.StatusUnprocessableEntity, "INVALID_REQUEST", "invalid task id events")
	requireFieldDetail(t, badEnv, "id", "invalid task id events")

	// Concurrent Claim/Start/Complete across five fresh tasks: task_seq is
	// allocated from the row counter with no duplicates and no gaps.
	const parallelTasks = 5
	taskIDs := make([]uuid.UUID, parallelTasks)
	markers := make([]string, parallelTasks)
	needles := map[string]string{"management token": pg.DefaultManagementToken}
	for i := 0; i < parallelTasks; i++ {
		m := fmt.Sprintf("rh013-parallel-%d-%s", i, uuid.NewString())
		markers[i] = m
		needles[fmt.Sprintf("marker-%d", i)] = m
		res := createTaskRes(t, api.URL, taskBodyWith(map[string]any{"instruction": m, "max_attempts": 3}), "")
		requireStatus(t, res, http.StatusCreated, fmt.Sprintf("create parallel task %d", i))
		taskIDs[i] = decodeWire[taskSnapshotWire](t, res, "create parallel task").ID
	}
	inc2 := uuid.New()
	reg2Res, reg2Err := rawRegister(api.URL, pg.DefaultDaemonToken2, inc2)
	if !wireStatusIs(reg2Res, reg2Err, http.StatusOK) {
		t.Fatalf("register daemon-2: %s", wireSummary(reg2Res, reg2Err))
	}
	inc1 := fd.IncarnationID()

	type workerOutcome struct {
		claimRes, startRes, completeRes *wireResult
		claimErr, startErr, completeErr error
		lease                           wireClaimResponse
	}
	outcomes := make([]workerOutcome, parallelTasks)
	b1 := pg.NewBarrier(parallelTasks)
	b2 := pg.NewBarrier(parallelTasks)
	b3 := pg.NewBarrier(parallelTasks)
	ctx, stop := context.WithTimeout(context.Background(), 60*time.Second)
	var wg sync.WaitGroup
	for i := 0; i < parallelTasks; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var token string
			var inc uuid.UUID
			if idx%2 == 0 {
				token, inc = pg.DefaultDaemonToken, inc1
			} else {
				token, inc = pg.DefaultDaemonToken2, inc2
			}
			out := &outcomes[idx]
			if werr := b1.Wait(ctx); werr != nil {
				out.claimErr = werr
				return
			}
			out.claimRes, out.claimErr = rawClaim(api.URL, token, inc, uuid.NewString())
			if out.claimErr != nil || out.claimRes == nil || out.claimRes.Status != http.StatusOK {
				return
			}
			if err := json.Unmarshal(out.claimRes.Body, &out.lease); err != nil {
				out.claimErr = err
				return
			}
			if werr := b2.Wait(ctx); werr != nil {
				out.startErr = werr
				return
			}
			out.startRes, out.startErr = rawStartFor(api.URL, token, inc, out.lease)
			if out.startErr != nil || out.startRes == nil || out.startRes.Status != http.StatusOK {
				return
			}
			if werr := b3.Wait(ctx); werr != nil {
				out.completeErr = werr
				return
			}
			out.completeRes, out.completeErr = rawCompleteFor(api.URL, token, inc, out.lease, "succeeded", "", "")
		}(i)
	}
	wg.Wait()
	stop()

	claimed := map[uuid.UUID]int{}
	for i, out := range outcomes {
		if !wireStatusIs(out.claimRes, out.claimErr, http.StatusOK) {
			t.Fatalf("worker %d claim: %s", i, wireSummary(out.claimRes, out.claimErr))
		}
		if !wireStatusIs(out.startRes, out.startErr, http.StatusOK) {
			t.Fatalf("worker %d start: %s", i, wireSummary(out.startRes, out.startErr))
		}
		if !wireStatusIs(out.completeRes, out.completeErr, http.StatusOK) {
			t.Fatalf("worker %d complete: %s", i, wireSummary(out.completeRes, out.completeErr))
		}
		claimed[out.lease.TaskID]++
	}
	for _, id := range taskIDs {
		if claimed[id] != 1 {
			t.Fatalf("parallel task %s claimed %d times, want 1", id, claimed[id])
		}
	}

	const perTaskEvents = 4
	totalEvents := 4 + parallelTasks*perTaskEvents
	if n := countEvents(t, db); n != totalEvents {
		t.Fatalf("total events = %d, want %d", n, totalEvents)
	}
	if n := dbCount(t, db, `SELECT count(*) FROM (SELECT DISTINCT task_id, task_seq FROM events) d`); n != totalEvents {
		t.Fatalf("distinct (task_id, task_seq) = %d, want %d", n, totalEvents)
	}
	if n := dbCount(t, db, `SELECT count(*) FROM tasks WHERE event_seq <> 4`); n != 0 {
		t.Fatalf("tasks with event_seq <> 4 = %d, want 0", n)
	}
	for _, id := range taskIDs {
		pEvs := listEventsOK(t, api.URL, id, "")
		requireEventKinds(t, pEvs, []events.Kind{
			events.KindTaskCreated,
			events.KindTaskLeased,
			events.KindTaskStarted,
			events.KindTaskSucceeded,
		}, "parallel task events")
		requireEventSeqContiguous(t, pEvs, "", "parallel task events")
		requireAllEventsValid(t, pEvs, id, "parallel task events")
		for _, ev := range pEvs {
			requireNoForbidden(t, string(ev.Payload), needles, "parallel task event payload")
		}
		pSnapRes := getTaskRes(t, api.URL, id)
		requireStatus(t, pSnapRes, http.StatusOK, "parallel task snapshot")
		requireNoForbidden(t, string(pSnapRes.Body), map[string]string{
			"instruction field": `"instruction"`,
		}, "parallel task snapshot")
	}
	for i, m := range markers {
		snapRes := getTaskRes(t, api.URL, taskIDs[i])
		requireStatus(t, snapRes, http.StatusOK, "parallel task marker snapshot")
		requireNoForbidden(t, string(snapRes.Body), map[string]string{
			"parallel marker": m,
		}, "parallel task marker snapshot")
	}

	// List endpoint and server logs carry no instruction/instruction body/token.
	listRes := doJSON(t, api.URL, http.MethodGet, "/v1/tasks?limit=200", pg.DefaultManagementToken, nil)
	requireStatus(t, listRes, http.StatusOK, "list tasks")
	listNeedles := map[string]string{
		"instruction marker": marker,
		"instruction field":  `"instruction"`,
	}
	for k, v := range needles {
		listNeedles[k] = v
	}
	listNeedles["daemon token"] = pg.DefaultDaemonToken
	listNeedles["daemon token 2"] = pg.DefaultDaemonToken2
	listNeedles["lease token"] = lease.Token
	requireNoForbidden(t, string(listRes.Body), listNeedles, "list tasks response")
	requireNoForbidden(t, api.Logs.String(), map[string]string{
		"instruction marker": marker,
		"management token":   pg.DefaultManagementToken,
		"daemon token":       pg.DefaultDaemonToken,
		"daemon token 2":     pg.DefaultDaemonToken2,
		"lease token":        lease.Token,
		"Authorization":      "Authorization",
		"Bearer":             "Bearer",
	}, "server logs")

	if n := countTasks(t, db); n != 1+parallelTasks {
		t.Fatalf("tasks = %d, want %d", n, 1+parallelTasks)
	}
	requireNoLeases(t, db, "RH-013 final")
	requireNoReservations(t, db, "RH-013 final")
	assertCurrentAttemptConsistency(t, db, "RH-013 final")
	verifyQuotaInvariants(t, db)

	// Illegal state transitions are rejected with STALE_LEASE and write nothing.
	t.Run("illegal_state_transitions", func(t *testing.T) {
		tdb, tapi := startTestAPI(t, pgapi.APIConfig{})
		tfd := newFakeDaemon(t, tapi.URL, pg.DefaultDaemonToken)
		registerOK(t, tfd, "register daemon-1")
		inc := tfd.IncarnationID()

		// (a) Queued task with no attempt yet: Start/Heartbeat/Complete carrying
		// a nonexistent attempt id are rejected as 409 STALE_LEASE.
		queuedID, _ := seedQueuedTask(t, tdb, pg.DefaultProvider, 3, 0)
		queuedRow := getTaskRow(t, tdb, queuedID)
		ghost := wireClaimResponse{
			TaskID:    queuedID,
			AttemptID: uuid.New(),
			AttemptNo: 1,
			Epoch:     1,
			Token:     "v1.ghost",
		}
		if res, err := rawHeartbeatFor(tapi.URL, pg.DefaultDaemonToken, inc, ghost); !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("queued task heartbeat: %s, want 409 STALE_LEASE", wireSummary(res, err))
		}
		if res, err := rawStartFor(tapi.URL, pg.DefaultDaemonToken, inc, ghost); !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("queued task start: %s, want 409 STALE_LEASE", wireSummary(res, err))
		}
		if res, err := rawCompleteFor(tapi.URL, pg.DefaultDaemonToken, inc, ghost, "succeeded", "", ""); !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("queued task complete: %s, want 409 STALE_LEASE", wireSummary(res, err))
		}
		requireTaskRowEqual(t, getTaskRow(t, tdb, queuedID), queuedRow, "illegal transition: queued task unchanged")
		// seedQueuedTask inserts the row directly, so no events exist yet.
		if n := countEventsForTask(t, tdb, queuedID); n != 0 {
			t.Fatalf("events for queued task = %d, want 0", n)
		}
		requireNoLeases(t, tdb, "after queued illegal transitions")
		requireNoReservations(t, tdb, "after queued illegal transitions")
		requireInUse(t, tdb, "global", 0, "after queued illegal transitions")
		requireInUse(t, tdb, "provider:codex", 0, "after queued illegal transitions")
		// Retire the untouched queued task so the next Claim deterministically
		// picks the terminal-scenario task.
		cancelQueued := cancelTaskRes(t, tapi.URL, queuedID)
		requireStatus(t, cancelQueued, http.StatusOK, "cancel queued task after illegal transitions")

		// (b) Terminal task: Heartbeat/Start carrying the real, once-valid lease
		// credentials after succeeded are rejected as STALE_LEASE.
		doneID, _ := seedQueuedTask(t, tdb, pg.DefaultProvider, 3, 0)
		terminalLease := claimOK(t, tfd, "claim terminal task")
		if terminalLease.TaskID != doneID {
			t.Fatalf("claimed task %s, want %s", terminalLease.TaskID, doneID)
		}
		startOK(t, tfd, "start terminal task")
		completeOK(t, tfd, fakedaemon.CompleteOptions{Outcome: "succeeded"}, "complete terminal task")
		doneRow := getTaskRow(t, tdb, doneID)
		doneAttempt := getAttemptRow(t, tdb, terminalLease.AttemptID)
		doneEvents := countEventsForTask(t, tdb, doneID)
		wireLease := wireClaimResponse{
			TaskID:    terminalLease.TaskID,
			AttemptID: terminalLease.AttemptID,
			AttemptNo: terminalLease.AttemptNo,
			Epoch:     terminalLease.Epoch,
			Token:     terminalLease.Token,
		}
		if res, err := rawHeartbeatFor(tapi.URL, pg.DefaultDaemonToken, inc, wireLease); !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("succeeded task heartbeat: %s, want 409 STALE_LEASE", wireSummary(res, err))
		}
		if res, err := rawStartFor(tapi.URL, pg.DefaultDaemonToken, inc, wireLease); !wireErrorIs(res, err, http.StatusConflict, "STALE_LEASE") {
			t.Fatalf("succeeded task start: %s, want 409 STALE_LEASE", wireSummary(res, err))
		}
		requireTaskRowEqual(t, getTaskRow(t, tdb, doneID), doneRow, "illegal transition: terminal task unchanged")
		requireAttemptRowEqual(t, getAttemptRow(t, tdb, terminalLease.AttemptID), doneAttempt, "illegal transition: terminal attempt unchanged")
		if n := countEventsForTask(t, tdb, doneID); n != doneEvents {
			t.Fatalf("events for terminal task = %d, want %d", n, doneEvents)
		}
		requireNoLeases(t, tdb, "after terminal illegal transitions")
		requireNoReservations(t, tdb, "after terminal illegal transitions")
		verifyQuotaInvariants(t, tdb)
		assertCurrentAttemptConsistency(t, tdb, "RH-013 illegal transitions")
	})
}
