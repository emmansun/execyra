package integration

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/cluster"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// 8.10 security and authentication integration: missing/wrong/expired/revoked
// tokens are 401 with WWW-Authenticate, role violations are 403, forged
// daemon_id assertions are 403 DAEMON_IDENTITY_MISMATCH, unregistered Claim is
// 409 DAEMON_NOT_REGISTERED, malicious create-task payloads are 422/413,
// tokens never appear in logs and snapshots never carry the instruction body.
func TestSecurityAndAuthIntegration(t *testing.T) {
	db, api := startTestAPI(t, pgapi.APIConfig{})

	expiredToken := "expired-mgmt-token-" + uuid.NewString()
	revokedToken := "revoked-mgmt-token-" + uuid.NewString()
	now := time.Now()
	insertToken := `INSERT INTO api_tokens (id, principal, role, daemon_id, token_hash, expires_at, revoked_at)
		VALUES ($1, $2, $3, NULL, $4, $5, $6)`
	dbExec(t, db, insertToken, uuid.New(), "expired-principal", "management", store.TokenHash(expiredToken), now.Add(-time.Hour), nil)
	dbExec(t, db, insertToken, uuid.New(), "revoked-principal", "management", store.TokenHash(revokedToken), nil, now.Add(-time.Minute))

	// --- 401 unauthorized ---
	check401 := func(label string, res *wireResult) {
		t.Helper()
		requireError(t, res, http.StatusUnauthorized, "UNAUTHORIZED", label)
		if got := res.Header.Get("WWW-Authenticate"); got != "Bearer" {
			t.Fatalf("%s: WWW-Authenticate = %q, want Bearer", label, got)
		}
		requireNullDetails(t, res, label)
	}
	check401("no token", doJSON(t, api.URL, http.MethodGet, "/v1/tasks", "", nil))
	check401("wrong token", doJSON(t, api.URL, http.MethodGet, "/v1/tasks", "unknown-token-"+uuid.NewString(), nil))
	check401("expired token", doJSON(t, api.URL, http.MethodGet, "/v1/tasks", expiredToken, nil))
	check401("revoked token", doJSON(t, api.URL, http.MethodGet, "/v1/tasks", revokedToken, nil))
	for _, header := range []string{"Basic dXNlcjpwYXNz", "Bearer", "Bearer   ", "Bearer a b"} {
		res := doJSON(t, api.URL, http.MethodGet, "/v1/tasks", "", nil, map[string]string{"Authorization": header})
		check401("malformed authorization "+header, res)
	}
	check401("register without token", doJSON(t, api.URL, http.MethodPost, "/internal/daemons/register", "", map[string]any{
		"incarnation_id": uuid.NewString(),
	}))

	// --- 403 role scope violations ---
	mgmtInternal := doJSON(t, api.URL, http.MethodPost, "/internal/claims", pg.DefaultManagementToken, map[string]any{})
	requireError(t, mgmtInternal, http.StatusForbidden, "FORBIDDEN", "management token on internal route")
	if h := mgmtInternal.Header.Get("WWW-Authenticate"); h != "" {
		t.Fatalf("403 response carries WWW-Authenticate %q, want none", h)
	}
	requireNullDetails(t, mgmtInternal, "management token on internal route")
	daemonV1 := doJSON(t, api.URL, http.MethodGet, "/v1/tasks", pg.DefaultDaemonToken, nil)
	requireError(t, daemonV1, http.StatusForbidden, "FORBIDDEN", "daemon token on management route")
	if h := daemonV1.Header.Get("WWW-Authenticate"); h != "" {
		t.Fatalf("403 response carries WWW-Authenticate %q, want none", h)
	}

	// --- M1 event upload placeholder: authenticated daemon gets 501, no writes ---
	uploadRes := doJSON(t, api.URL, http.MethodPost, "/internal/attempts/"+uuid.NewString()+"/events", pg.DefaultDaemonToken,
		map[string]any{"events": []map[string]any{{"kind": "log", "payload": map[string]any{"message": "x"}}}})
	requireError(t, uploadRes, http.StatusNotImplemented, "NOT_IMPLEMENTED", "events upload placeholder")
	requireNullDetails(t, uploadRes, "events upload placeholder details")
	if n := countEvents(t, db); n != 0 {
		t.Fatalf("events rows after 501 placeholder = %d, want 0", n)
	}
	mgmtUpload := doJSON(t, api.URL, http.MethodPost, "/internal/attempts/"+uuid.NewString()+"/events", pg.DefaultManagementToken, map[string]any{})
	requireError(t, mgmtUpload, http.StatusForbidden, "FORBIDDEN", "management token on events upload")

	// --- forged daemon_id assertion: 403 DAEMON_IDENTITY_MISMATCH everywhere ---
	forgedPaths := map[string]string{
		"register":  "/internal/daemons/register",
		"claims":    "/internal/claims",
		"heartbeat": "/internal/attempts/" + uuid.NewString() + "/heartbeat",
		"start":     "/internal/attempts/" + uuid.NewString() + "/start",
		"complete":  "/internal/attempts/" + uuid.NewString() + "/complete",
	}
	for name, path := range forgedPaths {
		res := doJSON(t, api.URL, http.MethodPost, path, pg.DefaultDaemonToken, map[string]any{
			"daemon_id": pg.DefaultDaemonID2,
		})
		requireError(t, res, http.StatusForbidden, "DAEMON_IDENTITY_MISMATCH", "forged daemon_id on "+name)
		requireNullDetails(t, res, "forged daemon_id on "+name)
	}
	if n := dbCount(t, db, `SELECT count(*) FROM daemons`); n != 0 {
		t.Fatalf("daemons rows after forged requests = %d, want 0", n)
	}

	// --- unregistered daemon Claim: 409 DAEMON_NOT_REGISTERED ---
	unregRes := doJSON(t, api.URL, http.MethodPost, "/internal/claims", pg.DefaultDaemonToken2, map[string]any{
		"request_id":      uuid.NewString(),
		"incarnation_id":  uuid.NewString(),
		"version":         "1.0.0",
		"providers":       []string{pg.DefaultProvider},
		"available_slots": 1,
	})
	requireError(t, unregRes, http.StatusConflict, "DAEMON_NOT_REGISTERED", "unregistered daemon claim")
	requireNullDetails(t, unregRes, "unregistered daemon claim")

	// --- 422 field validation matrix ---
	fieldCases := []struct {
		name      string
		overrides map[string]any
		field     string
	}{
		{"provider missing", map[string]any{"provider": nil}, "provider"},
		{"provider empty", map[string]any{"provider": ""}, "provider"},
		{"provider not enabled", map[string]any{"provider": "unknown-provider"}, "provider"},
		{"repo_url missing", map[string]any{"repo_url": nil}, "repo_url"},
		{"repo_url http scheme", map[string]any{"repo_url": "http://github.com/example/repo.git"}, "repo_url"},
		{"repo_url loopback ip", map[string]any{"repo_url": "https://127.0.0.1/example/repo.git"}, "repo_url"},
		{"repo_url localhost", map[string]any{"repo_url": "https://localhost/example/repo.git"}, "repo_url"},
		{"repo_url host not allowlisted", map[string]any{"repo_url": "https://evil.example.com/example/repo.git"}, "repo_url"},
		{"repo_url query", map[string]any{"repo_url": "https://github.com/example/repo.git?token=x"}, "repo_url"},
		{"repo_url traversal", map[string]any{"repo_url": "https://github.com/example/../repo.git"}, "repo_url"},
		{"repo_url percent escape", map[string]any{"repo_url": "https://github.com/example/repo%00.git"}, "repo_url"},
		{"repo_url ssh non git user", map[string]any{"repo_url": "ssh://root@github.com/example/repo.git"}, "repo_url"},
		{"ref missing", map[string]any{"ref": nil}, "ref"},
		{"ref lock suffix", map[string]any{"ref": "refs/heads/main.lock"}, "ref"},
		{"ref traversal", map[string]any{"ref": "../escape"}, "ref"},
		{"ref with space", map[string]any{"ref": "main branch"}, "ref"},
		{"ref double slash", map[string]any{"ref": "refs//heads/main"}, "ref"},
		{"instruction missing", map[string]any{"instruction": nil}, "instruction"},
		{"instruction whitespace", map[string]any{"instruction": "   \t\n"}, "instruction"},
		{"instruction NUL", map[string]any{"instruction": "bad\x00instruction"}, "instruction"},
		{"instruction too long", map[string]any{"instruction": strings.Repeat("a", 65537)}, "instruction"},
		{"priority above range", map[string]any{"priority": 101}, "priority"},
		{"priority below range", map[string]any{"priority": -101}, "priority"},
		{"max_attempts zero", map[string]any{"max_attempts": 0}, "max_attempts"},
		{"max_attempts above range", map[string]any{"max_attempts": 11}, "max_attempts"},
	}
	for _, tc := range fieldCases {
		res := createTaskRes(t, api.URL, taskBodyWith(tc.overrides), "")
		env := requireError(t, res, http.StatusUnprocessableEntity, "INVALID_REQUEST", tc.name)
		requireFieldDetail(t, env, tc.field, tc.name)
	}

	// --- 422 strict JSON decode matrix (details always null) ---
	decodeCases := []struct {
		name    string
		body    []byte
		message string
	}{
		{"empty body", []byte{}, "request body is required"},
		{"array root", []byte(`[]`), "request body must be a JSON object"},
		{"syntax error", []byte(`{"provider":"codex",`), "request body is not valid JSON"},
		{"trailing json", []byte(`{}{}`), "request body is not valid JSON"},
		{"duplicate keys", []byte(`{"provider":"codex","provider":"claude"}`), "request body contains duplicate JSON keys"},
		{"unknown field", []byte(`{"provider":"codex","unexpected":true}`), "request body contains unknown fields"},
		{"invalid field type", []byte(`{"provider":123}`), "request body has an invalid field type"},
	}
	for _, tc := range decodeCases {
		res := doJSON(t, api.URL, http.MethodPost, "/v1/tasks", pg.DefaultManagementToken, tc.body)
		env := requireError(t, res, http.StatusUnprocessableEntity, "INVALID_REQUEST", tc.name)
		requireErrorMessageContains(t, env, tc.message, tc.name)
		requireNullDetails(t, res, tc.name)
	}

	// --- 413 oversized request body ---
	oversized := createTaskRes(t, api.URL, taskBodyWith(map[string]any{
		"instruction": strings.Repeat("a", 1_100_000),
	}), "")
	requireError(t, oversized, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "oversized create task body")
	requireNullDetails(t, oversized, "oversized create task body")

	if n := countTasks(t, db); n != 0 {
		t.Fatalf("tasks rows after rejected create requests = %d, want 0", n)
	}

	// --- valid create task: snapshots/events never leak the instruction body ---
	marker := "rh-security-instruction-" + uuid.NewString()
	createRes := createTaskRes(t, api.URL, taskBodyWith(map[string]any{"instruction": marker}), "")
	requireStatus(t, createRes, http.StatusCreated, "create valid task")
	noInstructionLeak := map[string]string{
		"instruction marker": marker,
		"instruction field":  `"instruction"`,
	}
	requireNoForbidden(t, string(createRes.Body), noInstructionLeak, "create task response")
	snap := decodeWire[taskSnapshotWire](t, createRes, "create task")
	if snap.InstructionSHA256 != sha256Hex(marker) {
		t.Fatalf("instruction_sha256 = %q, want sha256 of the instruction", snap.InstructionSHA256)
	}

	getRes := getTaskRes(t, api.URL, snap.ID)
	requireStatus(t, getRes, http.StatusOK, "get task")
	requireNoForbidden(t, string(getRes.Body), noInstructionLeak, "get task response")
	listRes := doJSON(t, api.URL, http.MethodGet, "/v1/tasks?limit=200", pg.DefaultManagementToken, nil)
	requireStatus(t, listRes, http.StatusOK, "list tasks")
	requireNoForbidden(t, string(listRes.Body), noInstructionLeak, "list tasks response")

	eventsRes := listEventsQuery(t, api.URL, snap.ID, "")
	requireStatus(t, eventsRes, http.StatusOK, "list task events")
	requireNoForbidden(t, string(eventsRes.Body), noInstructionLeak, "events response")
	createdEvs := decodeWire[taskEventsWire](t, eventsRes, "list task events").Events
	requireEventKinds(t, createdEvs, []events.Kind{events.KindTaskCreated}, "created event")
	requireAllEventsValid(t, createdEvs, snap.ID, "created event")

	// Register daemon-1 and claim: the claim response carries only the
	// instruction hash, never the instruction body or credentials.
	fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
	registerOK(t, fd, "register daemon-1")
	lease, claimRes := claimOKResp(t, fd, "claim")
	if lease.TaskID != snap.ID {
		t.Fatalf("claimed task = %s, want %s", lease.TaskID, snap.ID)
	}
	if lease.InstructionSHA256 != sha256Hex(marker) {
		t.Fatalf("claim instruction_sha256 = %q, want sha256 of the instruction", lease.InstructionSHA256)
	}
	requireNoForbidden(t, string(claimRes.Body), map[string]string{
		"instruction marker": marker,
		"instruction field":  `"instruction"`,
		"management token":   pg.DefaultManagementToken,
		"daemon token":       pg.DefaultDaemonToken,
	}, "claim response")

	if len(api.Logs.String()) == 0 {
		t.Fatal("expected access logs from the API fixture")
	}
	requireNoForbidden(t, api.Logs.String(), map[string]string{
		"instruction marker": marker,
		"management token":   pg.DefaultManagementToken,
		"daemon token":       pg.DefaultDaemonToken,
		"daemon token 2":     pg.DefaultDaemonToken2,
		"expired token":      expiredToken,
		"revoked token":      revokedToken,
		"lease token":        lease.Token,
		"Authorization":      "Authorization",
		"Bearer":             "Bearer",
	}, "server logs")
}

// 8.11 API restart must not lose tasks: after the whole cluster restarts with
// new processes and ports, unfinished tasks keep their status/attempt/lease and
// can still be driven to completion and reconciled.
func TestAPIClusterRestartPreservesTasks(t *testing.T) {
	db := pg.NewMigrated(t)
	cl := cluster.StartCluster(t, db, 2)
	oldNodes := cl.Nodes()
	if len(oldNodes) != 2 {
		t.Fatalf("cluster size = %d, want 2", len(oldNodes))
	}
	oldURL0, oldURL1 := oldNodes[0].URL, oldNodes[1].URL

	created := make([]taskSnapshotWire, 0, 3)
	for i := 0; i < 3; i++ {
		created = append(created, createDefaultTask(t, oldURL0))
	}

	inc1 := uuid.New()
	inc2 := uuid.New()
	fd1 := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:       oldURL0,
		DaemonID:      pg.DefaultDaemonID,
		Token:         pg.DefaultDaemonToken,
		Providers:     []string{pg.DefaultProvider},
		IncarnationID: inc1,
	})
	view1 := registerOK(t, fd1, "register daemon-1")
	if view1.CurrentIncarnationID == nil || *view1.CurrentIncarnationID != inc1 {
		t.Fatalf("daemon-1 registered incarnation = %v, want %s", view1.CurrentIncarnationID, inc1)
	}
	lease1 := claimOK(t, fd1, "claim daemon-1")

	fd2 := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:       oldURL1,
		DaemonID:      pg.DefaultDaemonID2,
		Token:         pg.DefaultDaemonToken2,
		Providers:     []string{pg.DefaultProvider},
		IncarnationID: inc2,
	})
	registerOK(t, fd2, "register daemon-2")
	lease2 := claimOK(t, fd2, "claim daemon-2")
	startOK(t, fd2, "start daemon-2")

	if lease1.TaskID == lease2.TaskID {
		t.Fatalf("both daemons claimed the same task %s", lease1.TaskID)
	}
	claimed := map[uuid.UUID]bool{lease1.TaskID: true, lease2.TaskID: true}
	var queuedID uuid.UUID
	for _, snap := range created {
		if claimed[snap.ID] {
			continue
		}
		if queuedID != uuid.Nil {
			t.Fatalf("more than one unclaimed task remained after two claims")
		}
		queuedID = snap.ID
	}
	if queuedID == uuid.Nil {
		t.Fatalf("no queued task remained after two claims")
	}

	oldLogs := oldNodes[0].Logs() + oldNodes[1].Logs()

	// Restart the whole cluster: every node is a fresh process on a fresh port
	// over the same database and the same lease secret.
	cl.Restart(t)
	newNodes := cl.Nodes()
	if len(newNodes) != 2 {
		t.Fatalf("cluster size after restart = %d, want 2", len(newNodes))
	}
	for i, oldNode := range oldNodes {
		fresh := newNodes[i]
		if !oldNode.Exited() {
			t.Fatalf("old node %d still running after cluster restart", i)
		}
		if fresh.PID == oldNode.PID || fresh.URL == oldNode.URL || fresh.Index != i {
			t.Fatalf("restarted node %d identity: old pid=%d url=%s, new pid=%d url=%s",
				i, oldNode.PID, oldNode.URL, fresh.PID, fresh.URL)
		}
	}
	newURL0, newURL1 := newNodes[0].URL, newNodes[1].URL
	if newURL0 == oldURL0 || newURL1 == oldURL1 || newURL0 == newURL1 {
		t.Fatalf("restarted URLs collide with old or each other: old=%s,%s new=%s,%s",
			oldURL0, oldURL1, newURL0, newURL1)
	}

	// Unfinished task state, attempt and lease survive the restart.
	snap1 := getTaskOK(t, newURL0, lease1.TaskID)
	if snap1.Status != "leased" || snap1.CurrentAttempt == nil ||
		snap1.CurrentAttempt.AttemptNo != 1 || snap1.CurrentAttempt.Epoch != 1 ||
		snap1.CurrentAttempt.DaemonID != pg.DefaultDaemonID || snap1.CurrentAttempt.Status != "leased" ||
		snap1.Lease == nil || snap1.Lease.Epoch != 1 || snap1.Lease.OwnerDaemonID != pg.DefaultDaemonID ||
		snap1.LatestAttempt == nil || snap1.LatestAttempt.AttemptNo != 1 || snap1.LatestAttempt.Status != "leased" {
		t.Fatalf("post-restart leased task snapshot status = %q", snap1.Status)
	}
	snap2 := getTaskOK(t, newURL1, lease2.TaskID)
	if snap2.Status != "running" || snap2.CurrentAttempt == nil ||
		snap2.CurrentAttempt.AttemptNo != 1 || snap2.CurrentAttempt.DaemonID != pg.DefaultDaemonID2 ||
		snap2.CurrentAttempt.Status != "running" ||
		snap2.Lease == nil || snap2.Lease.Epoch != 1 || snap2.Lease.OwnerDaemonID != pg.DefaultDaemonID2 {
		t.Fatalf("post-restart running task snapshot status = %q", snap2.Status)
	}
	snap3 := getTaskOK(t, newURL0, queuedID)
	if snap3.Status != "queued" || snap3.CurrentAttempt != nil || snap3.LatestAttempt != nil || snap3.Lease != nil {
		t.Fatalf("post-restart queued task snapshot status = %q", snap3.Status)
	}

	// Daemons re-register with their old incarnation on the new processes and
	// continue the leases captured before the restart.
	fd1b := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:       newURL0,
		DaemonID:      pg.DefaultDaemonID,
		Token:         pg.DefaultDaemonToken,
		Providers:     []string{pg.DefaultProvider},
		IncarnationID: inc1,
	})
	view1b := registerOK(t, fd1b, "re-register daemon-1")
	if view1b.CurrentIncarnationID == nil || *view1b.CurrentIncarnationID != inc1 {
		t.Fatalf("daemon-1 re-registered incarnation = %v, want %s", view1b.CurrentIncarnationID, inc1)
	}
	fd2b := mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:       newURL1,
		DaemonID:      pg.DefaultDaemonID2,
		Token:         pg.DefaultDaemonToken2,
		Providers:     []string{pg.DefaultProvider},
		IncarnationID: inc2,
	})
	view2b := registerOK(t, fd2b, "re-register daemon-2")
	if view2b.CurrentIncarnationID == nil || *view2b.CurrentIncarnationID != inc2 {
		t.Fatalf("daemon-2 re-registered incarnation = %v, want %s", view2b.CurrentIncarnationID, inc2)
	}

	if resp := fd1b.HeartbeatWith(lease1.Options()); !daemonStatusIs(resp, http.StatusOK) {
		t.Fatalf("post-restart heartbeat daemon-1: %s", daemonSummary(resp))
	}
	if resp := fd1b.StartWith(lease1.Options()); !daemonStatusIs(resp, http.StatusOK) {
		t.Fatalf("post-restart start daemon-1: %s", daemonSummary(resp))
	}
	env1 := completeOK(t, fd1b, fakedaemon.CompleteOptions{
		LeaseOptions: lease1.Options(),
		Outcome:      "succeeded",
	}, "post-restart complete daemon-1")
	if !env1.CompletionAccepted || env1.IdempotentReplay || env1.CommittedTaskStatus != "succeeded" ||
		env1.CurrentTaskStatus != "succeeded" {
		t.Fatalf("post-restart daemon-1 envelope: committed=%s current=%s",
			env1.CommittedTaskStatus, env1.CurrentTaskStatus)
	}
	env2 := completeOK(t, fd2b, fakedaemon.CompleteOptions{
		LeaseOptions: lease2.Options(),
		Outcome:      "failed",
		ErrorCode:    "timeout",
	}, "post-restart complete daemon-2")
	if !env2.CompletionAccepted || env2.IdempotentReplay || env2.CommittedTaskStatus != "retry_wait" ||
		env2.CurrentTaskStatus != "retry_wait" {
		t.Fatalf("post-restart daemon-2 envelope: committed=%s current=%s",
			env2.CommittedTaskStatus, env2.CurrentTaskStatus)
	}

	// The queued task is claimable on the restarted cluster.
	lease3 := claimOK(t, fd2b, "post-restart claim queued task")
	if lease3.TaskID != queuedID || lease3.AttemptNo != 1 || lease3.Epoch != 1 {
		t.Fatalf("post-restart claim: task=%s attempt_no=%d epoch=%d, want %s/1/1",
			lease3.TaskID, lease3.AttemptNo, lease3.Epoch, queuedID)
	}
	startOK(t, fd2b, "post-restart start queued task")

	// Reconciler on the restarted cluster expires the abandoned third lease.
	expireLeaseNow(t, db, queuedID)
	expRes := reconcileOnceDB(t, db)
	if expRes.ExpiredLeases != 1 {
		t.Fatalf("reconcile expired leases = %d, want 1", expRes.ExpiredLeases)
	}
	requeueRes := reconcileOnceDB(t, db) // no-op pass; due retries handled below
	_ = requeueRes
	t3Task := requireTaskStatus(t, db, queuedID, "retry_wait", "post-restart lease expiry")
	if !t3Task.ErrorCode.Valid || t3Task.ErrorCode.String != "lease_expired" || t3Task.CurrentAttemptID.Valid {
		t.Fatalf("expired task row: status=%s error_code=%q current_set=%t",
			t3Task.Status, t3Task.ErrorCode.String, t3Task.CurrentAttemptID.Valid)
	}
	t2Task := requireTaskStatus(t, db, lease2.TaskID, "retry_wait", "post-restart failed timeout")
	if !t2Task.ErrorCode.Valid || t2Task.ErrorCode.String != "timeout" || t2Task.CurrentAttemptID.Valid {
		t.Fatalf("retry_wait task row: status=%s error_code=%q current_set=%t",
			t2Task.Status, t2Task.ErrorCode.String, t2Task.CurrentAttemptID.Valid)
	}

	// Both retry_wait tasks are requeued by the reconciler once due and
	// reclaimed as attempt 2 / epoch 2.
	makeRetryDue(t, db, lease2.TaskID)
	makeRetryDue(t, db, queuedID)
	rqRes := reconcileOnceDB(t, db)
	if rqRes.Requeued != 2 {
		t.Fatalf("reconcile requeued = %d, want 2", rqRes.Requeued)
	}
	regained := map[uuid.UUID]uuid.UUID{}
	for i := 0; i < 2; i++ {
		label := fmt.Sprintf("post-restart reclaim %d", i+1)
		lease := claimOK(t, fd2b, label)
		if lease.AttemptNo != 2 || lease.Epoch != 2 {
			t.Fatalf("%s: attempt_no=%d epoch=%d, want 2/2", label, lease.AttemptNo, lease.Epoch)
		}
		if lease.TaskID != lease2.TaskID && lease.TaskID != queuedID {
			t.Fatalf("%s: claimed unexpected task %s", label, lease.TaskID)
		}
		regained[lease.TaskID] = lease.AttemptID
		startOK(t, fd2b, label+" start")
		env := completeOK(t, fd2b, fakedaemon.CompleteOptions{Outcome: "succeeded"}, label+" complete")
		if env.CommittedTaskStatus != "succeeded" || env.CurrentTaskStatus != "succeeded" {
			t.Fatalf("%s: envelope committed=%s current=%s", label, env.CommittedTaskStatus, env.CurrentTaskStatus)
		}
	}
	if len(regained) != 2 || regained[lease2.TaskID] == uuid.Nil || regained[queuedID] == uuid.Nil {
		t.Fatalf("reclaimed tasks = %d, want both retry tasks", len(regained))
	}

	// Terminal state and resources after all recoveries.
	if n := countTasks(t, db); n != 3 {
		t.Fatalf("tasks = %d, want 3", n)
	}
	for _, id := range []uuid.UUID{lease1.TaskID, lease2.TaskID, queuedID} {
		row := requireTaskStatus(t, db, id, "succeeded", "final task")
		if row.CurrentAttemptID.Valid || row.ErrorCode.Valid {
			t.Fatalf("final succeeded task %s: current_set=%t error_code_set=%t",
				id, row.CurrentAttemptID.Valid, row.ErrorCode.Valid)
		}
		finalSnap := getTaskOK(t, newURL0, id)
		if finalSnap.Status != "succeeded" || finalSnap.CurrentAttempt != nil || finalSnap.Lease != nil ||
			finalSnap.LatestAttempt == nil || finalSnap.LatestAttempt.Status != "succeeded" {
			t.Fatalf("final snapshot for %s: status=%s", id, finalSnap.Status)
		}
	}
	if n := countAttempts(t, db); n != 5 {
		t.Fatalf("attempts = %d, want 5 (1 + 2 + 2)", n)
	}
	requireNoLeases(t, db, "post-restart final")
	requireNoReservations(t, db, "post-restart final")
	if quotaInUse(t, db, "global") != 0 || quotaInUse(t, db, "provider:codex") != 0 {
		t.Fatalf("quota in_use = (%d,%d), want (0,0)",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
	}

	// Audit events: t1 has 4 events, t2/t3 each have 8 across both attempts.
	evs1 := listEventsOK(t, newURL0, lease1.TaskID, "")
	requireEventKinds(t, evs1, []events.Kind{
		events.KindTaskCreated,
		events.KindTaskLeased,
		events.KindTaskStarted,
		events.KindTaskSucceeded,
	}, "post-restart task1 events")
	requireEventSeqContiguous(t, evs1, "", "post-restart task1 events")
	requireAllEventsValid(t, evs1, lease1.TaskID, "post-restart task1 events")
	for _, id := range []uuid.UUID{lease2.TaskID, queuedID} {
		evs := listEventsOK(t, newURL1, id, "")
		requireEventKinds(t, evs, []events.Kind{
			events.KindTaskCreated,
			events.KindTaskLeased,
			events.KindTaskStarted,
			events.KindTaskRetryScheduled,
			events.KindTaskRequeued,
			events.KindTaskLeased,
			events.KindTaskStarted,
			events.KindTaskSucceeded,
		}, "post-restart retry task events")
		requireEventSeqContiguous(t, evs, "", "post-restart retry task events")
		requireAllEventsValid(t, evs, id, "post-restart retry task events")
	}

	assertCurrentAttemptConsistency(t, db, "post-restart final")
	verifyQuotaInvariants(t, db)

	allLogs := oldLogs + newNodes[0].Logs() + newNodes[1].Logs()
	requireNoForbidden(t, allLogs, map[string]string{
		"management token": pg.DefaultManagementToken,
		"daemon token":     pg.DefaultDaemonToken,
		"daemon token 2":   pg.DefaultDaemonToken2,
		"lease token 1":    lease1.Token,
		"lease token 2":    lease2.Token,
		"lease token 3":    lease3.Token,
		"Authorization":    "Authorization",
		"Bearer":           "Bearer",
	}, "cluster node logs")
}
