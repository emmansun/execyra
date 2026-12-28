package api

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/task"
)

func TestGetTaskSnapshotAcrossLifecycle(t *testing.T) {
	env := newTestEnv(t)
	snap := env.createTask("snapshot lifecycle instruction")
	taskID := snap.ID

	getSnapshot := func() scheduler.TaskSnapshot {
		t.Helper()
		rec := env.do(http.MethodGet, "/v1/tasks/"+taskID.String(), testManagementToken, nil, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("get snapshot status = %d, body = %s", rec.Code, rec.Body.String())
		}
		var out scheduler.TaskSnapshot
		decodeBody(t, rec, &out)
		return out
	}

	// queued: no current/latest attempt, no lease.
	got := getSnapshot()
	if got.Status != task.StatusQueued || got.CurrentAttempt != nil || got.LatestAttempt != nil || got.Lease != nil {
		t.Fatalf("queued snapshot = %+v", got)
	}

	// leased: current_attempt + lease are populated.
	daemonInc := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, daemonInc)
	lease := env.claimTask(testDaemonToken, testDaemonID, daemonInc, 1)
	if lease.TaskID != taskID {
		t.Fatalf("claimed task = %s, want %s", lease.TaskID, taskID)
	}
	got = getSnapshot()
	if got.Status != task.StatusLeased {
		t.Fatalf("leased snapshot status = %s, want leased", got.Status)
	}
	if got.CurrentAttempt == nil || got.CurrentAttempt.ID != lease.AttemptID ||
		got.CurrentAttempt.Status != task.AttemptLeased || got.CurrentAttempt.Epoch != lease.Epoch {
		t.Fatalf("leased current_attempt = %+v", got.CurrentAttempt)
	}
	if got.Lease == nil || got.Lease.Epoch != lease.Epoch || got.Lease.OwnerDaemonID != testDaemonID {
		t.Fatalf("leased lease = %+v", got.Lease)
	}
	if got.LatestAttempt == nil || got.LatestAttempt.AttemptNo != lease.AttemptNo || got.LatestAttempt.Status != task.AttemptLeased {
		t.Fatalf("leased latest_attempt = %+v", got.LatestAttempt)
	}

	// running.
	env.startAttempt(lease.AttemptID, daemonInc, lease.Epoch, lease.Token)
	got = getSnapshot()
	if got.Status != task.StatusRunning || got.CurrentAttempt == nil || got.CurrentAttempt.Status != task.AttemptRunning ||
		got.CurrentAttempt.StartedAt == nil {
		t.Fatalf("running snapshot = %+v (current %+v)", got, got.CurrentAttempt)
	}

	// retry_wait after a failed attempt (max_attempts 3 so a retry is scheduled).
	exitCode := int32(1)
	body := completeBody(daemonInc, lease.Epoch, lease.Token, "failed", "", &exitCode)
	body["error_code"] = "transient"
	rec := env.completeAttempt(testDaemonToken, lease.AttemptID, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete failed status = %d, body = %s", rec.Code, rec.Body.String())
	}
	got = getSnapshot()
	if got.Status != task.StatusRetryWait {
		t.Fatalf("retry_wait snapshot status = %s, want retry_wait", got.Status)
	}
	if got.CurrentAttempt != nil || got.Lease != nil {
		t.Fatalf("retry_wait current/lease = %+v/%+v, want nil", got.CurrentAttempt, got.Lease)
	}
	if got.LatestAttempt == nil || got.LatestAttempt.AttemptNo != 1 || got.LatestAttempt.Status != task.AttemptFailed ||
		got.LatestAttempt.ErrorCode == nil || *got.LatestAttempt.ErrorCode != "transient" || got.LatestAttempt.FinishedAt == nil {
		t.Fatalf("retry_wait latest_attempt = %+v", got.LatestAttempt)
	}
	if got.ErrorCode == nil || *got.ErrorCode != "transient" {
		t.Fatalf("retry_wait task error_code = %v, want transient", got.ErrorCode)
	}

	// The management plane never returns the instruction body.
	rawRec := env.do(http.MethodGet, "/v1/tasks/"+taskID.String(), testManagementToken, nil, nil)
	if strings.Contains(rawRec.Body.String(), "snapshot lifecycle instruction") {
		t.Fatalf("snapshot leaked instruction: %s", rawRec.Body.String())
	}
}

func TestGetTaskNotFoundAndInvalidUUID(t *testing.T) {
	env := newTestEnv(t)

	rec := env.do(http.MethodGet, "/v1/tasks/"+uuid.NewString(), testManagementToken, nil, nil)
	requireErrorBody(t, rec, http.StatusNotFound, "TASK_NOT_FOUND")

	rec = env.do(http.MethodGet, "/v1/tasks/not-a-uuid", testManagementToken, nil, nil)
	details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireFieldDetail(t, details, "id")
}

func TestListTasksFiltersAndKeysetPagination(t *testing.T) {
	env := newTestEnv(t)
	now := time.Now().UTC()

	// Create tasks with explicit providers and created_at values; two share the
	// same created_at to exercise the id DESC tie-breaker.
	var tasks []scheduler.TaskSnapshot
	for i := 0; i < 4; i++ {
		body := createTaskBody("list task " + string(rune('a'+i)))
		provider := testProvider
		if i == 3 {
			provider = "claude"
		}
		body["provider"] = provider
		rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, nil)
		if rec.Code != http.StatusCreated {
			t.Fatalf("create list task %d status = %d, body = %s", i, rec.Code, rec.Body.String())
		}
		var snap scheduler.TaskSnapshot
		decodeBody(t, rec, &snap)
		tasks = append(tasks, snap)
	}
	oldest := now.Add(-3 * time.Hour)
	shared := now.Add(-2 * time.Hour)
	env.setTaskCreatedAt(tasks[0].ID, oldest)
	env.setTaskCreatedAt(tasks[1].ID, shared)
	env.setTaskCreatedAt(tasks[2].ID, shared)
	env.setTaskCreatedAt(tasks[3].ID, now.Add(-time.Hour))

	// Paginate with limit=1 over all tasks; expect created_at DESC, id DESC.
	var order []uuid.UUID
	cursor := ""
	for page := 0; page < 10; page++ {
		query := url.Values{}
		query.Set("limit", "1")
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		rec := env.do(http.MethodGet, "/v1/tasks?"+query.Encode(), testManagementToken, nil, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("list page %d status = %d, body = %s", page, rec.Code, rec.Body.String())
		}
		var result scheduler.TaskListResult
		decodeBody(t, rec, &result)
		for _, item := range result.Tasks {
			order = append(order, item.ID)
		}
		if result.NextCursor == nil {
			break
		}
		cursor = *result.NextCursor
	}
	if len(order) != len(tasks) {
		t.Fatalf("paginated task count = %d, want %d", len(order), len(tasks))
	}
	want := []uuid.UUID{tasks[3].ID}
	if strings.Compare(tasks[1].ID.String(), tasks[2].ID.String()) > 0 {
		want = append(want, tasks[1].ID, tasks[2].ID, tasks[0].ID)
	} else {
		want = append(want, tasks[2].ID, tasks[1].ID, tasks[0].ID)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("page order[%d] = %s, want %s (order %v)", i, order[i], want[i], order)
		}
	}

	// Filter by provider.
	rec := env.do(http.MethodGet, "/v1/tasks?provider=claude", testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("provider filter status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var filtered scheduler.TaskListResult
	decodeBody(t, rec, &filtered)
	if len(filtered.Tasks) != 1 || filtered.Tasks[0].ID != tasks[3].ID {
		t.Fatalf("provider filter tasks = %+v, want only %s", filtered.Tasks, tasks[3].ID)
	}

	// Filter by status.
	rec = env.do(http.MethodGet, "/v1/tasks?status=queued&limit=50", testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status filter status = %d", rec.Code)
	}
	var queued scheduler.TaskListResult
	decodeBody(t, rec, &queued)
	if len(queued.Tasks) != 4 {
		t.Fatalf("queued filter count = %d, want 4", len(queued.Tasks))
	}
	rec = env.do(http.MethodGet, "/v1/tasks?status=cancelled", testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("cancelled filter status = %d", rec.Code)
	}
	var none scheduler.TaskListResult
	decodeBody(t, rec, &none)
	if len(none.Tasks) != 0 || none.Tasks == nil {
		t.Fatalf("cancelled filter tasks = %#v, want empty non-nil slice", none.Tasks)
	}

	// Filter by created_after.
	since := shared.Add(-time.Minute).Format(time.RFC3339Nano)
	rec = env.do(http.MethodGet, "/v1/tasks?created_after="+url.QueryEscape(since), testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("created_after filter status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var recent scheduler.TaskListResult
	decodeBody(t, rec, &recent)
	if len(recent.Tasks) != 3 {
		t.Fatalf("created_after filter count = %d, want 3", len(recent.Tasks))
	}
	for _, item := range recent.Tasks {
		if item.CreatedAt.Before(shared.Add(-time.Minute)) {
			t.Fatalf("created_after returned older task created_at %v", item.CreatedAt)
		}
	}
}

func TestListTasksParameterValidation(t *testing.T) {
	env := newTestEnv(t)
	cases := []struct {
		name  string
		query string
		field string
	}{
		{name: "invalid status", query: "status=bogus", field: "status"},
		{name: "limit zero", query: "limit=0", field: "limit"},
		{name: "limit too high", query: "limit=201", field: "limit"},
		{name: "limit not a number", query: "limit=abc", field: "limit"},
		{name: "invalid created_after", query: "created_after=yesterday", field: "created_after"},
		{name: "invalid cursor", query: "cursor=not-a-valid-cursor", field: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := env.do(http.MethodGet, "/v1/tasks?"+tc.query, testManagementToken, nil, nil)
			details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
			if tc.field != "" {
				requireFieldDetail(t, details, tc.field)
			}
		})
	}
	// Default limit is 50 and explicit upper bound 200 is accepted.
	for _, query := range []string{"", "?limit=200"} {
		rec := env.do(http.MethodGet, "/v1/tasks"+query, testManagementToken, nil, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("list%s status = %d, body = %s", query, rec.Code, rec.Body.String())
		}
	}
}

func TestListDaemons(t *testing.T) {
	env := newTestEnv(t)
	if rec := env.do(http.MethodGet, "/v1/daemons", testManagementToken, nil, nil); rec.Code != http.StatusOK {
		t.Fatalf("empty daemons status = %d, body = %s", rec.Code, rec.Body.String())
	} else {
		var empty struct {
			Daemons []scheduler.DaemonView `json:"daemons"`
		}
		decodeBody(t, rec, &empty)
		if len(empty.Daemons) != 0 || empty.Daemons == nil {
			t.Fatalf("empty daemons = %#v, want empty non-nil slice", empty.Daemons)
		}
	}

	inc1 := newUUIDv4(t)
	inc2 := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, inc1)
	env.registerDaemon(testDaemonID2, testDaemonToken2, inc2)
	// Pin timestamps so ordering by last_seen_at DESC is deterministic.
	older := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	newer := older.Add(5 * time.Second)
	for id, ts := range map[string]time.Time{testDaemonID: older, testDaemonID2: newer} {
		if _, err := env.db.Pool.Exec(t.Context(),
			`UPDATE daemons SET registered_at = $2, last_seen_at = $2 WHERE id = $1`, id, ts); err != nil {
			t.Fatalf("pin daemon %s timestamps: %v", id, err)
		}
	}

	rec := env.do(http.MethodGet, "/v1/daemons", testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("daemons status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Daemons []scheduler.DaemonView `json:"daemons"`
	}
	decodeBody(t, rec, &body)
	if len(body.Daemons) != 2 {
		t.Fatalf("daemons len = %d, want 2", len(body.Daemons))
	}
	// Most recently seen daemon first.
	first, second := body.Daemons[0], body.Daemons[1]
	if first.ID != testDaemonID2 || second.ID != testDaemonID {
		t.Fatalf("daemon order = %s, %s; want %s, %s", first.ID, second.ID, testDaemonID2, testDaemonID)
	}
	if first.CurrentIncarnationID == nil || *first.CurrentIncarnationID != inc2 {
		t.Fatalf("daemon2 incarnation = %v, want %s", first.CurrentIncarnationID, inc2)
	}
	if first.RegisteredAt == nil || first.LastSeenAt == nil || first.LastSeenAt.Before(*first.RegisteredAt) {
		t.Fatalf("daemon2 timestamps = registered %v last_seen %v", first.RegisteredAt, first.LastSeenAt)
	}
	if first.Status != "active" || first.Version != "1.0.0" || len(first.Capabilities) == 0 {
		t.Fatalf("daemon2 view = %+v", first)
	}
}

func TestCancelMatrix(t *testing.T) {
	env := newTestEnv(t)

	cancel := func(taskID uuid.UUID) (*httpResult, scheduler.TaskSnapshot) {
		t.Helper()
		rec := env.do(http.MethodPost, "/v1/tasks/"+taskID.String()+"/cancel", testManagementToken, `{}`, nil)
		var snap scheduler.TaskSnapshot
		decodeBody(t, rec, &snap)
		return &httpResult{status: rec.Code}, snap
	}

	// queued -> 200 cancelled directly without any attempt.
	queued := env.createTask("cancel queued")
	_, snap := cancel(queued.ID)
	if snap.Status != task.StatusCancelled {
		t.Fatalf("queued cancel status = %s, want cancelled", snap.Status)
	}
	if snap.CurrentAttempt != nil || snap.LatestAttempt != nil {
		t.Fatalf("direct cancel produced attempt data: %+v / %+v", snap.CurrentAttempt, snap.LatestAttempt)
	}
	if got := countRows(t, env, "attempts"); got != 0 {
		t.Fatalf("attempts rows after queued cancel = %d, want 0", got)
	}

	// Terminal task cancel is an idempotent 200 snapshot.
	rec := env.do(http.MethodPost, "/v1/tasks/"+queued.ID.String()+"/cancel", testManagementToken, `{}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("terminal cancel status = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	var again scheduler.TaskSnapshot
	decodeBody(t, rec, &again)
	if again.Status != task.StatusCancelled || again.Version != snap.Version {
		t.Fatalf("terminal cancel snapshot = status %s version %d, want cancelled/%d", again.Status, again.Version, snap.Version)
	}

	// leased -> 202 cancelling with cancel_requested_at, idempotent repeat,
	// start is rejected with 409 CANCELLATION_REQUESTED, complete confirms.
	daemonInc := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, daemonInc)
	active := env.createTask("cancel leased")
	lease := env.claimTask(testDaemonToken, testDaemonID, daemonInc, 1)
	if lease.TaskID != active.ID {
		t.Fatalf("claim picked task %s, want %s", lease.TaskID, active.ID)
	}

	res, cancelling := cancel(active.ID)
	if res.status != http.StatusAccepted {
		t.Fatalf("leased cancel status = %d, want 202", res.status)
	}
	if cancelling.Status != task.StatusCancelling || cancelling.CancelRequestedAt == nil {
		t.Fatalf("cancelling snapshot = status %s cancel_requested_at %v", cancelling.Status, cancelling.CancelRequestedAt)
	}
	if cancelling.CurrentAttempt == nil || cancelling.CurrentAttempt.Status != task.AttemptLeased {
		t.Fatalf("cancelling current_attempt = %+v, want leased", cancelling.CurrentAttempt)
	}

	// Repeat cancel is an idempotent 202 that does not rewrite the timestamp.
	res, repeat := cancel(active.ID)
	if res.status != http.StatusAccepted {
		t.Fatalf("repeat cancel status = %d, want 202", res.status)
	}
	if repeat.CancelRequestedAt == nil || !repeat.CancelRequestedAt.Equal(*cancelling.CancelRequestedAt) {
		t.Fatalf("repeat cancel changed cancel_requested_at: %v -> %v", cancelling.CancelRequestedAt, repeat.CancelRequestedAt)
	}

	// Start is revoked once cancellation intent is committed.
	rec = env.do(http.MethodPost, "/internal/attempts/"+lease.AttemptID.String()+"/start", testDaemonToken, map[string]any{
		"incarnation_id": daemonInc.String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	}, nil)
	requireErrorBody(t, rec, http.StatusConflict, "CANCELLATION_REQUESTED")

	// A cancelling task must not be handed out to another claim.
	daemonInc2 := newUUIDv4(t)
	env.registerDaemon(testDaemonID2, testDaemonToken2, daemonInc2)
	rec = env.claim(testDaemonToken2, uuid.NewString(), daemonInc2, 1)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("claim during cancelling status = %d, want 204", rec.Code)
	}

	// Complete with termination_result confirms the cancellation.
	rec = env.completeAttempt(testDaemonToken, lease.AttemptID,
		completeBody(daemonInc, lease.Epoch, lease.Token, "cancelled", "graceful", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("complete cancelling status = %d, body = %s", rec.Code, rec.Body.String())
	}
	rec = env.do(http.MethodGet, "/v1/tasks/"+active.ID.String(), testManagementToken, nil, nil)
	var final scheduler.TaskSnapshot
	decodeBody(t, rec, &final)
	if final.Status != task.StatusCancelled {
		t.Fatalf("final status = %s, want cancelled", final.Status)
	}
	if final.CurrentAttempt != nil || final.Lease != nil {
		t.Fatalf("final current/lease = %+v/%+v, want nil", final.CurrentAttempt, final.Lease)
	}
	if final.LatestAttempt == nil || final.LatestAttempt.Status != task.AttemptCancelled ||
		final.LatestAttempt.TerminationResult == nil || *final.LatestAttempt.TerminationResult != "graceful" ||
		!final.LatestAttempt.TerminationConfirmed || final.LatestAttempt.ExecutionCleanupStatus != task.CleanupConfirmed {
		t.Fatalf("final latest_attempt = %+v", final.LatestAttempt)
	}

	// running -> 202 cancelling (start first).
	running := env.createTask("cancel running")
	lease2 := env.claimTask(testDaemonToken, testDaemonID, daemonInc, 1)
	if lease2.TaskID != running.ID {
		t.Fatalf("claim picked task %s, want %s", lease2.TaskID, running.ID)
	}
	env.startAttempt(lease2.AttemptID, daemonInc, lease2.Epoch, lease2.Token)
	res, runningSnap := cancel(running.ID)
	if res.status != http.StatusAccepted || runningSnap.Status != task.StatusCancelling || runningSnap.CancelRequestedAt == nil {
		t.Fatalf("running cancel = status %d task %+v", res.status, runningSnap)
	}
	if runningSnap.CurrentAttempt == nil || runningSnap.CurrentAttempt.Status != task.AttemptRunning {
		t.Fatalf("running cancel current_attempt = %+v, want running", runningSnap.CurrentAttempt)
	}

	// retry_wait -> 200 cancelled directly.
	retryTask := env.createTask("cancel retry_wait")
	lease3 := env.claimTask(testDaemonToken, testDaemonID, daemonInc, 1)
	if lease3.TaskID != retryTask.ID {
		t.Fatalf("claim picked task %s, want %s", lease3.TaskID, retryTask.ID)
	}
	env.startAttempt(lease3.AttemptID, daemonInc, lease3.Epoch, lease3.Token)
	exitCode := int32(1)
	retryBody := completeBody(daemonInc, lease3.Epoch, lease3.Token, "failed", "", &exitCode)
	retryBody["error_code"] = "transient"
	rec = env.completeAttempt(testDaemonToken, lease3.AttemptID, retryBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete to retry_wait status = %d, body = %s", rec.Code, rec.Body.String())
	}
	rec = env.do(http.MethodGet, "/v1/tasks/"+retryTask.ID.String(), testManagementToken, nil, nil)
	var retrySnap scheduler.TaskSnapshot
	decodeBody(t, rec, &retrySnap)
	if retrySnap.Status != task.StatusRetryWait {
		t.Fatalf("task status before cancel = %s, want retry_wait", retrySnap.Status)
	}
	res, retryCancelled := cancel(retryTask.ID)
	if res.status != http.StatusOK || retryCancelled.Status != task.StatusCancelled {
		t.Fatalf("retry_wait cancel = status %d task %s, want 200 cancelled", res.status, retryCancelled.Status)
	}
	if retryCancelled.LatestAttempt == nil || retryCancelled.LatestAttempt.AttemptNo != 1 {
		t.Fatalf("retry_wait cancelled latest_attempt = %+v, want preserved attempt 1", retryCancelled.LatestAttempt)
	}
}

func TestListTaskEvents(t *testing.T) {
	env := newTestEnv(t)
	taskSnap := env.createTask("event listing instruction")
	daemonInc := newUUIDv4(t)
	env.registerDaemon(testDaemonID, testDaemonToken, daemonInc)
	lease := env.claimTask(testDaemonToken, testDaemonID, daemonInc, 1)
	env.startAttempt(lease.AttemptID, daemonInc, lease.Epoch, lease.Token)
	rec := env.completeAttempt(testDaemonToken, lease.AttemptID,
		completeBody(daemonInc, lease.Epoch, lease.Token, "succeeded", "", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("complete status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// Full ordered event list.
	rec = env.do(http.MethodGet, "/v1/tasks/"+taskSnap.ID.String()+"/events", testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("events status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "event listing instruction") || strings.Contains(rec.Body.String(), lease.Token) {
		t.Fatalf("events response leaked sensitive content: %s", rec.Body.String())
	}
	var all struct {
		Events []scheduler.TaskEvent `json:"events"`
	}
	decodeBody(t, rec, &all)
	if len(all.Events) < 4 {
		t.Fatalf("events len = %d, want >= 4", len(all.Events))
	}
	wantKinds := []string{"task.created", "task.leased", "task.started", "task.succeeded"}
	for i, kind := range wantKinds {
		if all.Events[i].Kind != kind {
			t.Fatalf("events[%d].kind = %q, want %q", i, all.Events[i].Kind, kind)
		}
		if all.Events[i].TaskSeq != int64(i+1) {
			t.Fatalf("events[%d].task_seq = %d, want %d", i, all.Events[i].TaskSeq, i+1)
		}
		if all.Events[i].CreatedAt.IsZero() {
			t.Fatalf("events[%d].created_at is zero", i)
		}
	}

	// after_seq cursor and limit.
	rec = env.do(http.MethodGet, "/v1/tasks/"+taskSnap.ID.String()+"/events?after_seq=1&limit=2", testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("events page status = %d", rec.Code)
	}
	var page struct {
		Events []scheduler.TaskEvent `json:"events"`
	}
	decodeBody(t, rec, &page)
	if len(page.Events) != 2 || page.Events[0].TaskSeq != 2 || page.Events[1].TaskSeq != 3 {
		t.Fatalf("events page = %+v, want seq 2 and 3", page.Events)
	}

	// Beyond the last sequence returns 200 with an empty array.
	rec = env.do(http.MethodGet, "/v1/tasks/"+taskSnap.ID.String()+"/events?after_seq=1000", testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("events beyond status = %d", rec.Code)
	}
	var empty struct {
		Events []scheduler.TaskEvent `json:"events"`
	}
	decodeBody(t, rec, &empty)
	if len(empty.Events) != 0 || empty.Events == nil {
		t.Fatalf("events beyond = %#v, want empty non-nil slice", empty.Events)
	}
	if !strings.Contains(rec.Body.String(), `"events":[]`) {
		t.Fatalf("events beyond body = %s, want empty array", rec.Body.String())
	}

	// Validation and lookup errors.
	for _, query := range []string{"after_seq=-1", "after_seq=abc", "limit=0", "limit=201"} {
		rec = env.do(http.MethodGet, "/v1/tasks/"+taskSnap.ID.String()+"/events?"+query, testManagementToken, nil, nil)
		requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	}
	rec = env.do(http.MethodGet, "/v1/tasks/not-a-uuid/events", testManagementToken, nil, nil)
	requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	rec = env.do(http.MethodGet, "/v1/tasks/"+uuid.NewString()+"/events", testManagementToken, nil, nil)
	requireErrorBody(t, rec, http.StatusNotFound, "TASK_NOT_FOUND")
}

type httpResult struct {
	status int
}
