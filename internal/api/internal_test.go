package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/task"
)

type heartbeatResponseBody struct {
	ExpiresAt       time.Time   `json:"expires_at"`
	CancelRequested bool        `json:"cancel_requested"`
	TaskStatus      task.Status `json:"task_status"`
}

type completionEnvelopeBody struct {
	AttemptID              string             `json:"attempt_id"`
	CompletionAccepted     bool               `json:"completion_accepted"`
	IdempotentReplay       bool               `json:"idempotent_replay"`
	CommittedOutcome       task.Outcome       `json:"committed_outcome"`
	CommittedTaskStatus    task.Status        `json:"committed_task_status"`
	AttemptStatus          task.AttemptStatus `json:"attempt_status"`
	ErrorCode              string             `json:"error_code"`
	TerminationResult      string             `json:"termination_result"`
	TerminationConfirmed   bool               `json:"termination_confirmed"`
	ExecutionCleanupStatus task.CleanupStatus `json:"execution_cleanup_status"`
	ResultFingerprint      string             `json:"result_fingerprint"`
	FinishedAt             time.Time          `json:"finished_at"`
	CurrentTaskStatus      task.Status        `json:"current_task_status"`
}

func TestRegisterDaemonEndpoint(t *testing.T) {
	env := newTestEnv(t)
	inc1 := newUUIDv4(t)

	rec := env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken, map[string]any{
		"daemon_id":      testDaemonID,
		"incarnation_id": inc1.String(),
		"version":        "1.0.0",
		"capabilities":   map[string]any{"providers": []string{testProvider}},
		"providers":      []string{testProvider},
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("register status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var view scheduler.DaemonView
	decodeBody(t, rec, &view)
	if view.ID != testDaemonID || view.Status != "active" || view.Version != "1.0.0" {
		t.Fatalf("registered view = %+v", view)
	}
	if view.CurrentIncarnationID == nil || *view.CurrentIncarnationID != inc1 {
		t.Fatalf("current_incarnation_id = %v, want %s", view.CurrentIncarnationID, inc1)
	}
	if view.RegisteredAt == nil || view.LastSeenAt == nil {
		t.Fatalf("registered_at/last_seen_at = %v/%v, want set", view.RegisteredAt, view.LastSeenAt)
	}
	if len(view.Capabilities) == 0 {
		t.Fatal("capabilities is empty")
	}

	// Same incarnation re-registration is idempotent.
	rec = env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken, map[string]any{
		"incarnation_id": inc1.String(),
		"version":        "2.0.0",
		"capabilities":   map[string]any{"x": true},
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("re-register status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var reView scheduler.DaemonView
	decodeBody(t, rec, &reView)
	if reView.Version != "2.0.0" || reView.CurrentIncarnationID == nil || *reView.CurrentIncarnationID != inc1 {
		t.Fatalf("re-register view = %+v", reView)
	}

	// A new incarnation takes over.
	inc2 := newUUIDv4(t)
	rec = env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken, map[string]any{
		"incarnation_id": inc2.String(),
		"version":        "3.0.0",
		"capabilities":   map[string]any{"y": 1},
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("takeover status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var takeover scheduler.DaemonView
	decodeBody(t, rec, &takeover)
	if takeover.CurrentIncarnationID == nil || *takeover.CurrentIncarnationID != inc2 || takeover.Version != "3.0.0" {
		t.Fatalf("takeover view = %+v", takeover)
	}

	// Input validation.
	rec = env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken, map[string]any{
		"version": "1.0.0",
	}, nil)
	details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireFieldDetail(t, details, "incarnation_id")

	rec = env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken, map[string]any{
		"incarnation_id": "not-a-uuid",
	}, nil)
	details = requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireFieldDetail(t, details, "incarnation_id")

	rec = env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken,
		`{"incarnation_id":"`+inc2.String()+`","capabilities":[1,2]}`, nil)
	requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")

	// A quarantined daemon is rejected with the service error mapping.
	if _, err := env.db.Pool.Exec(context.Background(), `UPDATE daemons SET status = 'quarantined' WHERE id = $1`, testDaemonID); err != nil {
		t.Fatalf("quarantine daemon: %v", err)
	}
	rec = env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken, map[string]any{
		"incarnation_id": newUUIDv4(t).String(),
		"version":        "4.0.0",
	}, nil)
	requireErrorBody(t, rec, http.StatusConflict, "DAEMON_QUARANTINED")
}

func TestClaimsEndpointMatrix(t *testing.T) {
	env := newTestEnv(t)
	inc := newUUIDv4(t)

	// 409 DAEMON_NOT_REGISTERED before registration.
	rec := env.claim(testDaemonToken, uuid.NewString(), inc, 1)
	requireErrorBody(t, rec, http.StatusConflict, "DAEMON_NOT_REGISTERED")

	env.registerDaemon(testDaemonID, testDaemonToken, inc)

	// 409 STALE_INCARNATION for a different incarnation.
	rec = env.claim(testDaemonToken, uuid.NewString(), newUUIDv4(t), 1)
	requireErrorBody(t, rec, http.StatusConflict, "STALE_INCARNATION")

	// 204 when there are no matching tasks (empty body).
	rec = env.claim(testDaemonToken, uuid.NewString(), inc, 2)
	if rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("no-task claim = %d body %q, want 204 empty", rec.Code, rec.Body.String())
	}

	// 204 when available_slots is zero even with a queued task.
	created := env.createTask("claim matrix instruction")
	rec = env.claim(testDaemonToken, uuid.NewString(), inc, 0)
	if rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("zero-slot claim = %d body %q, want 204 empty", rec.Code, rec.Body.String())
	}
	if got := countRows(t, env, "attempts"); got != 0 {
		t.Fatalf("attempts rows after 204 = %d, want 0", got)
	}

	// Parameter validation.
	for _, tc := range []struct {
		name  string
		body  map[string]any
		field string
	}{
		{name: "missing request_id", body: map[string]any{"incarnation_id": inc.String(), "available_slots": 1}, field: "request_id"},
		{name: "invalid request_id", body: map[string]any{"request_id": "nope", "incarnation_id": inc.String(), "available_slots": 1}, field: "request_id"},
		{name: "missing incarnation_id", body: map[string]any{"request_id": uuid.NewString(), "available_slots": 1}, field: "incarnation_id"},
		{name: "missing available_slots", body: map[string]any{"request_id": uuid.NewString(), "incarnation_id": inc.String()}, field: "available_slots"},
		{name: "negative available_slots", body: map[string]any{"request_id": uuid.NewString(), "incarnation_id": inc.String(), "available_slots": -1}, field: "available_slots"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := env.do(http.MethodPost, "/internal/claims", testDaemonToken, tc.body, nil)
			details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
			requireFieldDetail(t, details, tc.field)
		})
	}

	// Successful claim returns the lease payload without the instruction body.
	requestID := uuid.NewString()
	rec = env.claim(testDaemonToken, requestID, inc, 1)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "claim matrix instruction") {
		t.Fatalf("claim response leaked instruction: %s", rec.Body.String())
	}
	var lease claimResponseBody
	decodeBody(t, rec, &lease)
	if lease.TaskID != created.ID || lease.AttemptID == uuid.Nil {
		t.Fatalf("claim lease = %+v, want task %s", lease, created.ID)
	}
	if lease.AttemptNo != 1 || lease.Epoch != 1 {
		t.Fatalf("attempt_no/epoch = %d/%d, want 1/1", lease.AttemptNo, lease.Epoch)
	}
	if !strings.HasPrefix(lease.Token, "k1.") {
		t.Fatalf("lease token = %q, want k1. prefix", lease.Token)
	}
	if !lease.ExpiresAt.After(time.Now()) {
		t.Fatalf("lease expires_at = %v, want in the future", lease.ExpiresAt)
	}
	if lease.Provider != testProvider || lease.RepoURL != testRepoURL || lease.Ref != "main" {
		t.Fatalf("lease metadata = %+v", lease)
	}
	if lease.InstructionSHA256 != instructionSHA256Hex("claim matrix instruction") {
		t.Fatalf("instruction_sha256 = %q, want %q", lease.InstructionSHA256, instructionSHA256Hex("claim matrix instruction"))
	}
	if lease.CancelRequested || lease.TaskStatus != task.StatusLeased {
		t.Fatalf("cancel_requested/task_status = %v/%s, want false/leased", lease.CancelRequested, lease.TaskStatus)
	}

	// Replaying the identical claim request returns the same lease with no new
	// attempt or lease rows.
	rec = env.claim(testDaemonToken, requestID, inc, 1)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim replay status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var replay claimResponseBody
	decodeBody(t, rec, &replay)
	if replay.AttemptID != lease.AttemptID || replay.Token != lease.Token {
		t.Fatalf("claim replay = %+v, want same attempt/token as %+v", replay, lease)
	}
	if got := countRows(t, env, "attempts"); got != 1 {
		t.Fatalf("attempts rows after replay = %d, want 1", got)
	}
	if got := countRows(t, env, "leases"); got != 1 {
		t.Fatalf("leases rows after replay = %d, want 1", got)
	}

	// Same request_id with a different payload is 409 CLAIM_REQUEST_CONFLICT.
	rec = env.claim(testDaemonToken, requestID, inc, 2)
	requireErrorBody(t, rec, http.StatusConflict, "CLAIM_REQUEST_CONFLICT")

	// A fresh request_id with the task already leased yields 204.
	rec = env.claim(testDaemonToken, uuid.NewString(), inc, 1)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("second claim status = %d, want 204 (body %s)", rec.Code, rec.Body.String())
	}

	// After the task is cancelled, replaying the original claim reports
	// cancel_requested=true and task_status=cancelling.
	rec = env.do(http.MethodPost, "/v1/tasks/"+created.ID.String()+"/cancel", testManagementToken, `{}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("cancel status = %d, body = %s", rec.Code, rec.Body.String())
	}
	rec = env.claim(testDaemonToken, requestID, inc, 1)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim replay after cancel status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var cancelledReplay claimResponseBody
	decodeBody(t, rec, &cancelledReplay)
	if !cancelledReplay.CancelRequested || cancelledReplay.TaskStatus != task.StatusCancelling {
		t.Fatalf("claim replay after cancel = %+v, want cancel_requested=true task_status=cancelling", cancelledReplay)
	}
}

func TestHeartbeatStartCompleteLifecycle(t *testing.T) {
	env := newTestEnv(t)
	inc := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, inc)
	created := env.createTask("lifecycle instruction")
	lease := env.claimTask(testDaemonToken, testDaemonID, inc, 1)
	if lease.TaskID != created.ID {
		t.Fatalf("claim picked %s, want %s", lease.TaskID, created.ID)
	}

	// Heartbeat succeeds and renews the lease.
	rec := env.heartbeat(testDaemonToken, lease.AttemptID, inc, lease.Epoch, lease.Token)
	if rec.Code != http.StatusOK {
		t.Fatalf("heartbeat status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var hb heartbeatResponseBody
	decodeBody(t, rec, &hb)
	if hb.ExpiresAt.IsZero() || hb.CancelRequested || hb.TaskStatus != task.StatusLeased {
		t.Fatalf("heartbeat response = %+v", hb)
	}
	// Wrong lease token is 409 STALE_LEASE.
	rec = env.heartbeat(testDaemonToken, lease.AttemptID, inc, lease.Epoch, "k1.invalid")
	requireErrorBody(t, rec, http.StatusConflict, "STALE_LEASE")

	// Start transitions to running.
	rec = env.do(http.MethodPost, "/internal/attempts/"+lease.AttemptID.String()+"/start", testDaemonToken, map[string]any{
		"incarnation_id": inc.String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("start status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var started startResponseBody
	decodeBody(t, rec, &started)
	if started.TaskID != created.ID || started.AttemptID != lease.AttemptID || started.AttemptNo != 1 ||
		started.TaskStatus != task.StatusRunning || started.AttemptStatus != task.AttemptRunning ||
		started.Epoch != lease.Epoch || started.StartedAt.IsZero() || started.Idempotent {
		t.Fatalf("start response = %+v", started)
	}

	// Replaying Start is an idempotent 200.
	rec = env.do(http.MethodPost, "/internal/attempts/"+lease.AttemptID.String()+"/start", testDaemonToken, map[string]any{
		"incarnation_id": inc.String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("start replay status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var replayStart startResponseBody
	decodeBody(t, rec, &replayStart)
	if !replayStart.Idempotent {
		t.Fatalf("start replay idempotent = false, want true (%+v)", replayStart)
	}

	// Complete returns the committed envelope.
	body := completeBody(inc, lease.Epoch, lease.Token, "succeeded", "", nil)
	rec = env.completeAttempt(testDaemonToken, lease.AttemptID, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var envelope completionEnvelopeBody
	decodeBody(t, rec, &envelope)
	if envelope.AttemptID != lease.AttemptID.String() || !envelope.CompletionAccepted || envelope.IdempotentReplay {
		t.Fatalf("completion envelope flags = %+v", envelope)
	}
	if envelope.CommittedOutcome != task.OutcomeSucceeded || envelope.CommittedTaskStatus != task.StatusSucceeded ||
		envelope.AttemptStatus != task.AttemptSucceeded || envelope.CurrentTaskStatus != task.StatusSucceeded {
		t.Fatalf("completion envelope statuses = %+v", envelope)
	}
	if envelope.ResultFingerprint == "" || envelope.FinishedAt.IsZero() {
		t.Fatalf("completion envelope fingerprint/finished_at = %+v", envelope)
	}

	// Identical retry replays the envelope.
	rec = env.completeAttempt(testDaemonToken, lease.AttemptID, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete replay status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var replayEnvelope completionEnvelopeBody
	decodeBody(t, rec, &replayEnvelope)
	if !replayEnvelope.IdempotentReplay || !replayEnvelope.CompletionAccepted ||
		replayEnvelope.CommittedOutcome != task.OutcomeSucceeded || replayEnvelope.ResultFingerprint != envelope.ResultFingerprint {
		t.Fatalf("completion replay envelope = %+v", replayEnvelope)
	}

	// A different result on a finalized attempt is 409 ALREADY_FINALIZED.
	rec = env.completeAttempt(testDaemonToken, lease.AttemptID,
		completeBody(inc, lease.Epoch, lease.Token, "failed", "", nil))
	requireErrorBody(t, rec, http.StatusConflict, "ALREADY_FINALIZED")
}

func TestCompleteAdjudicationAndValidationErrors(t *testing.T) {
	env := newTestEnv(t)
	inc := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, inc)
	env.createTask("adjudication instruction")
	lease := env.claimTask(testDaemonToken, testDaemonID, inc, 1)

	// Invalid outcome.
	rec := env.completeAttempt(testDaemonToken, lease.AttemptID,
		completeBody(inc, lease.Epoch, lease.Token, "bogus", "", nil))
	requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_OUTCOME")

	// Missing required control fields and invalid path UUID.
	base := completeBody(inc, lease.Epoch, lease.Token, "succeeded", "", nil)
	for _, field := range []string{"incarnation_id", "epoch", "token"} {
		body := map[string]any{}
		for k, v := range base {
			if k != field {
				body[k] = v
			}
		}
		rec = env.completeAttempt(testDaemonToken, lease.AttemptID, body)
		details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
		requireFieldDetail(t, details, field)
	}
	for _, path := range []string{"not-a-uuid", uuid.NewString()} {
		rec = env.do(http.MethodPost, "/internal/attempts/"+path+"/complete", testDaemonToken, base, nil)
		if path == "not-a-uuid" {
			details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
			requireFieldDetail(t, details, "attempt_id")
		} else {
			requireErrorBody(t, rec, http.StatusConflict, "STALE_LEASE")
		}
	}

	// Cancelling task requires termination_result on Complete.
	env.startAttempt(lease.AttemptID, inc, lease.Epoch, lease.Token)
	rec = env.do(http.MethodPost, "/v1/tasks/"+lease.TaskID.String()+"/cancel", testManagementToken, `{}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("cancel status = %d, body = %s", rec.Code, rec.Body.String())
	}
	rec = env.completeAttempt(testDaemonToken, lease.AttemptID,
		completeBody(inc, lease.Epoch, lease.Token, "cancelled", "", nil))
	requireErrorBody(t, rec, http.StatusUnprocessableEntity, "TERMINATION_RESULT_REQUIRED")

	// With termination_result the cancellation is confirmed.
	cancelBody := completeBody(inc, lease.Epoch, lease.Token, "cancelled", "graceful", nil)
	rec = env.completeAttempt(testDaemonToken, lease.AttemptID, cancelBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel complete status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var envelope completionEnvelopeBody
	decodeBody(t, rec, &envelope)
	if envelope.CommittedTaskStatus != task.StatusCancelled || envelope.AttemptStatus != task.AttemptCancelled ||
		envelope.TerminationResult != "graceful" || !envelope.TerminationConfirmed ||
		envelope.ExecutionCleanupStatus != task.CleanupConfirmed {
		t.Fatalf("cancel completion envelope = %+v", envelope)
	}
}

func TestCompleteAfterReconcilerLeaseExpirationIsStale(t *testing.T) {
	env := newTestEnv(t)
	inc := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, inc)
	created := env.createTask("reconciler stale instruction")
	lease := env.claimTask(testDaemonToken, testDaemonID, inc, 1)
	if lease.TaskID != created.ID {
		t.Fatalf("claim picked %s, want %s", lease.TaskID, created.ID)
	}
	env.startAttempt(lease.AttemptID, inc, lease.Epoch, lease.Token)

	if _, err := env.db.Pool.Exec(context.Background(), `
		UPDATE leases
		SET expires_at = clock_timestamp() - interval '1 second',
		    heartbeat_at = clock_timestamp() - interval '1 minute'
		WHERE task_id = $1
	`, lease.TaskID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	reconciler := &scheduler.Reconciler{DB: env.db.Pool, Jitter: zeroJitter{}}
	res, err := reconciler.ReconcileOnce(context.Background())
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if res.ExpiredLeases != 1 {
		t.Fatalf("ReconcileResult = %+v, want 1 expired lease", res)
	}

	rec := env.completeAttempt(testDaemonToken, lease.AttemptID,
		completeBody(inc, lease.Epoch, lease.Token, "succeeded", "", nil))
	requireErrorBody(t, rec, http.StatusConflict, "STALE_LEASE")

	var fingerprint []byte
	var attemptStatus string
	if err := env.db.Pool.QueryRow(context.Background(),
		`SELECT result_fingerprint, status FROM attempts WHERE id = $1`, lease.AttemptID).
		Scan(&fingerprint, &attemptStatus); err != nil {
		t.Fatalf("load attempt row: %v", err)
	}
	if len(fingerprint) != 0 {
		t.Fatalf("result_fingerprint = %x, want NULL/empty after stale complete", fingerprint)
	}
	if attemptStatus != string(task.AttemptLeaseExpired) {
		t.Fatalf("attempt status = %q, want lease_expired", attemptStatus)
	}
}

func TestStaleIncarnationErrorMapping(t *testing.T) {
	env := newTestEnv(t)
	inc1 := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, inc1)
	env.createTask("stale incarnation instruction")
	lease := env.claimTask(testDaemonToken, testDaemonID, inc1, 1)

	// A new incarnation takes over the daemon registration.
	inc2 := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, inc2)

	rec := env.heartbeat(testDaemonToken, lease.AttemptID, inc1, lease.Epoch, lease.Token)
	requireErrorBody(t, rec, http.StatusConflict, "STALE_INCARNATION")

	rec = env.do(http.MethodPost, "/internal/attempts/"+lease.AttemptID.String()+"/start", testDaemonToken, map[string]any{
		"incarnation_id": inc1.String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	}, nil)
	requireErrorBody(t, rec, http.StatusConflict, "STALE_INCARNATION")

	rec = env.completeAttempt(testDaemonToken, lease.AttemptID,
		completeBody(inc1, lease.Epoch, lease.Token, "succeeded", "", nil))
	requireErrorBody(t, rec, http.StatusConflict, "STALE_INCARNATION")
}

func TestHeartbeatStartValidation(t *testing.T) {
	env := newTestEnv(t)
	inc := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, inc)
	attemptID := uuid.NewString()

	rec := env.do(http.MethodPost, "/internal/attempts/not-a-uuid/heartbeat", testDaemonToken, map[string]any{
		"incarnation_id": inc.String(),
		"epoch":          1,
		"token":          "k1.x",
	}, nil)
	details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireFieldDetail(t, details, "attempt_id")

	rec = env.do(http.MethodPost, "/internal/attempts/"+attemptID+"/heartbeat", testDaemonToken, map[string]any{}, nil)
	details = requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireFieldDetail(t, details, "incarnation_id")

	rec = env.do(http.MethodPost, "/internal/attempts/"+attemptID+"/heartbeat", testDaemonToken, map[string]any{
		"incarnation_id": inc.String(),
	}, nil)
	details = requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireFieldDetail(t, details, "epoch")

	rec = env.do(http.MethodPost, "/internal/attempts/"+attemptID+"/heartbeat", testDaemonToken, map[string]any{
		"incarnation_id": inc.String(),
		"epoch":          -1,
	}, nil)
	details = requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireFieldDetail(t, details, "epoch")

	rec = env.do(http.MethodPost, "/internal/attempts/"+attemptID+"/heartbeat", testDaemonToken, map[string]any{
		"incarnation_id": inc.String(),
		"epoch":          1,
	}, nil)
	details = requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireFieldDetail(t, details, "token")

	// Unknown attempt on heartbeat/start maps to 409 STALE_LEASE.
	rec = env.heartbeat(testDaemonToken, uuid.New(), inc, 1, "k1.x")
	requireErrorBody(t, rec, http.StatusConflict, "STALE_LEASE")
	rec = env.do(http.MethodPost, "/internal/attempts/"+uuid.NewString()+"/start", testDaemonToken, map[string]any{
		"incarnation_id": inc.String(),
		"epoch":          1,
		"token":          "k1.x",
	}, nil)
	requireErrorBody(t, rec, http.StatusConflict, "STALE_LEASE")
}

func TestInternalEndpointsRejectOversizedBody(t *testing.T) {
	env := newTestEnv(t)
	oversized := `{"incarnation_id":"` + strings.Repeat("a", 1<<20) + `"}`
	for _, path := range []string{"/internal/daemons/register", "/internal/claims"} {
		rec := env.do(http.MethodPost, path, testDaemonToken, oversized, nil)
		requireErrorBody(t, rec, http.StatusRequestEntityTooLarge, CodePayloadTooLarge)
	}
	if got := countRows(t, env, "daemons"); got != 0 {
		t.Fatalf("daemons rows after oversized requests = %d, want 0", got)
	}
	if got := countRows(t, env, "attempts"); got != 0 {
		t.Fatalf("attempts rows after oversized requests = %d, want 0", got)
	}
}

func TestUploadEventsPlaceholderReturns501WithoutWrites(t *testing.T) {
	env := newTestEnv(t)
	env.createTask("events placeholder instruction")
	beforeEvents := countRows(t, env, "events")
	beforeAttempts := countRows(t, env, "attempts")

	path := "/internal/attempts/" + uuid.NewString() + "/events"
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"events":[{"kind":"log","payload":{"message":"x"}}]}`))
	req.Header.Set("Authorization", "Bearer "+testDaemonToken)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	env.srv.ServeHTTP(rec, req)
	requireErrorBody(t, rec, http.StatusNotImplemented, CodeNotImplemented)

	// Management tokens are out of scope on internal routes.
	rec = env.do(http.MethodPost, path, testManagementToken, `{}`, nil)
	requireErrorBody(t, rec, http.StatusForbidden, CodeForbidden)

	// Missing token is 401.
	rec = env.do(http.MethodPost, path, "", `{}`, nil)
	requireErrorBody(t, rec, http.StatusUnauthorized, CodeUnauthorized)

	if got := countRows(t, env, "events"); got != beforeEvents {
		t.Fatalf("events rows changed from %d to %d after 501 upload", beforeEvents, got)
	}
	if got := countRows(t, env, "attempts"); got != beforeAttempts {
		t.Fatalf("attempts rows changed from %d to %d after 501 upload", beforeAttempts, got)
	}
}
