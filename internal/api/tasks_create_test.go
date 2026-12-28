package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
)

func TestCreateTaskSnapshotAndPersistence(t *testing.T) {
	env := newTestEnv(t)
	instruction := "secret instruction body that must never be echoed"
	body := createTaskBody(instruction)
	body["priority"] = 7
	body["max_attempts"] = 2

	rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body = %s", rec.Code, rec.Body.String())
	}
	requireJSONContentType(t, rec)
	if strings.Contains(rec.Body.String(), instruction) {
		t.Fatalf("response body leaked instruction: %s", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), `"instruction":`) {
		t.Fatalf("response body contains instruction key: %s", rec.Body.String())
	}

	var snap scheduler.TaskSnapshot
	decodeBody(t, rec, &snap)
	if snap.ID == uuid.Nil || snap.ID.Version() != 7 {
		t.Fatalf("task id = %s, want UUIDv7", snap.ID)
	}
	if snap.Status != "queued" || snap.Version != 1 {
		t.Fatalf("status/version = %s/%d, want queued/1", snap.Status, snap.Version)
	}
	if snap.Provider != testProvider || snap.RepoURL != testRepoURL || snap.Ref != "main" {
		t.Fatalf("provider/repo_url/ref = %s/%s/%s", snap.Provider, snap.RepoURL, snap.Ref)
	}
	if snap.Priority != 7 || snap.MaxAttempts != 2 {
		t.Fatalf("priority/max_attempts = %d/%d, want 7/2", snap.Priority, snap.MaxAttempts)
	}
	if snap.InstructionSHA256 != instructionSHA256Hex(instruction) {
		t.Fatalf("instruction_sha256 = %q, want %q", snap.InstructionSHA256, instructionSHA256Hex(instruction))
	}
	if snap.CurrentAttempt != nil || snap.LatestAttempt != nil || snap.Lease != nil {
		t.Fatalf("current/latest/lease = %+v/%+v/%+v, want all nil", snap.CurrentAttempt, snap.LatestAttempt, snap.Lease)
	}
	if snap.CancelRequestedAt != nil || snap.ErrorCode != nil {
		t.Fatalf("cancel_requested_at/error_code = %v/%v, want nil", snap.CancelRequestedAt, snap.ErrorCode)
	}
	if snap.CreatedAt.IsZero() || snap.UpdatedAt.IsZero() || snap.NextRunAt.IsZero() {
		t.Fatalf("timestamps = created %v updated %v next_run %v, want non-zero", snap.CreatedAt, snap.UpdatedAt, snap.NextRunAt)
	}

	// The instruction persists verbatim in the tasks row.
	var storedInstruction string
	if err := env.db.Pool.QueryRow(context.Background(), `SELECT instruction FROM tasks WHERE id = $1`, snap.ID).Scan(&storedInstruction); err != nil {
		t.Fatalf("load stored instruction: %v", err)
	}
	if storedInstruction != instruction {
		t.Fatalf("stored instruction = %q, want verbatim %q", storedInstruction, instruction)
	}

	// A single task.created audit event carries no instruction content.
	var (
		eventCount int
		taskSeq    int64
		kind       string
		payload    []byte
	)
	if err := env.db.Pool.QueryRow(context.Background(), `
		SELECT COUNT(*) OVER (), task_seq, kind, payload
		FROM events WHERE task_id = $1
	`, snap.ID).Scan(&eventCount, &taskSeq, &kind, &payload); err != nil {
		t.Fatalf("load task.created event: %v", err)
	}
	if eventCount != 1 || taskSeq != 1 || kind != "task.created" {
		t.Fatalf("events = count %d seq %d kind %q, want 1/1/task.created", eventCount, taskSeq, kind)
	}
	var eventPayload map[string]any
	if err := json.Unmarshal(payload, &eventPayload); err != nil {
		t.Fatalf("decode event payload: %v", err)
	}
	if got, _ := eventPayload["to_status"].(string); got != "queued" {
		t.Fatalf("event to_status = %v, want queued", eventPayload["to_status"])
	}
	if got, _ := eventPayload["max_attempts"].(float64); got != 2 {
		t.Fatalf("event max_attempts = %v, want 2", eventPayload["max_attempts"])
	}
	if strings.Contains(string(payload), instruction) || strings.Contains(string(payload), "instruction") {
		t.Fatalf("event payload leaked instruction: %s", payload)
	}
	env.requireLogNotContains(instruction)
}

func TestCreateTaskDefaults(t *testing.T) {
	env := newTestEnv(t)
	snap := env.createTask(testInstruction)
	if snap.Priority != 0 {
		t.Fatalf("default priority = %d, want 0", snap.Priority)
	}
	if snap.MaxAttempts != 3 {
		t.Fatalf("default max_attempts = %d, want 3", snap.MaxAttempts)
	}
}

func TestCreateTaskValidationMatrix(t *testing.T) {
	env := newTestEnv(t)
	base := func() map[string]any { return createTaskBody(testInstruction) }

	cases := []struct {
		name  string
		field string
		edit  func(map[string]any)
	}{
		{name: "missing provider", field: "provider", edit: func(b map[string]any) { delete(b, "provider") }},
		{name: "empty provider", field: "provider", edit: func(b map[string]any) { b["provider"] = "" }},
		{name: "unknown provider", field: "provider", edit: func(b map[string]any) { b["provider"] = "unknown" }},
		{name: "uppercase provider", field: "provider", edit: func(b map[string]any) { b["provider"] = "Codex" }},
		{name: "missing repo_url", field: "repo_url", edit: func(b map[string]any) { delete(b, "repo_url") }},
		{name: "http repo_url", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "http://github.com/example/repo.git" }},
		{name: "https userinfo", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://user:pass@github.com/example/repo.git" }},
		{name: "localhost host", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://localhost/example/repo.git" }},
		{name: "subdomain localhost", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://x.localhost/example/repo.git" }},
		{name: "loopback ipv4", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://127.0.0.1/example/repo.git" }},
		{name: "private 10", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://10.0.0.1/example/repo.git" }},
		{name: "private 192.168", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://192.168.1.1/example/repo.git" }},
		{name: "private 172.16", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://172.16.0.1/example/repo.git" }},
		{name: "link local 169.254", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://169.254.1.1/example/repo.git" }},
		{name: "cgnat 100.64", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://100.64.0.1/example/repo.git" }},
		{name: "ipv6 loopback", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://[::1]/example/repo.git" }},
		{name: "ipv6 unique local", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://[fc00::1]/example/repo.git" }},
		{name: "host not allowlisted", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://evil.example.com/example/repo.git" }},
		{name: "ssh non git user", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "ssh://root@github.com/example/repo.git" }},
		{name: "ssh with password", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "ssh://git:pass@github.com/example/repo.git" }},
		{name: "https non-default port", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://github.com:9999/example/repo.git" }},
		{name: "ssh non-default port", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "ssh://git@github.com:2222/example/repo.git" }},
		{name: "dotdot path segment", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://github.com/example/../repo.git" }},
		{name: "query string", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://github.com/example/repo.git?x=1" }},
		{name: "fragment", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://github.com/example/repo.git#frag" }},
		{name: "empty path", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://github.com/" }},
		{name: "double slash path", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://github.com/example//repo.git" }},
		{name: "trailing slash path", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://github.com/example/repo/" }},
		{name: "space in url", field: "repo_url", edit: func(b map[string]any) { b["repo_url"] = "https://github.com/exa mple/repo.git" }},
		{name: "missing ref", field: "ref", edit: func(b map[string]any) { delete(b, "ref") }},
		{name: "ref dotdot", field: "ref", edit: func(b map[string]any) { b["ref"] = "../main" }},
		{name: "ref lock suffix", field: "ref", edit: func(b map[string]any) { b["ref"] = "refs/heads/main.lock" }},
		{name: "ref leading slash", field: "ref", edit: func(b map[string]any) { b["ref"] = "/main" }},
		{name: "ref trailing slash", field: "ref", edit: func(b map[string]any) { b["ref"] = "main/" }},
		{name: "ref double slash", field: "ref", edit: func(b map[string]any) { b["ref"] = "feature//x" }},
		{name: "ref invalid char", field: "ref", edit: func(b map[string]any) { b["ref"] = "feat$ure" }},
		{name: "ref too long", field: "ref", edit: func(b map[string]any) { b["ref"] = strings.Repeat("a", 201) }},
		{name: "ref dot segment", field: "ref", edit: func(b map[string]any) { b["ref"] = "refs/./main" }},
		{name: "missing instruction", field: "instruction", edit: func(b map[string]any) { delete(b, "instruction") }},
		{name: "empty instruction", field: "instruction", edit: func(b map[string]any) { b["instruction"] = "" }},
		{name: "whitespace instruction", field: "instruction", edit: func(b map[string]any) { b["instruction"] = "   \n\t" }},
		{name: "instruction too large", field: "instruction", edit: func(b map[string]any) { b["instruction"] = strings.Repeat("a", 65537) }},
		{name: "instruction nul byte", field: "instruction", edit: func(b map[string]any) { b["instruction"] = "abc\x00def" }},
		{name: "priority too low", field: "priority", edit: func(b map[string]any) { b["priority"] = -101 }},
		{name: "priority too high", field: "priority", edit: func(b map[string]any) { b["priority"] = 101 }},
		{name: "max_attempts zero", field: "max_attempts", edit: func(b map[string]any) { b["max_attempts"] = 0 }},
		{name: "max_attempts too high", field: "max_attempts", edit: func(b map[string]any) { b["max_attempts"] = 11 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := base()
			tc.edit(body)
			rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, nil)
			details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
			requireFieldDetail(t, details, tc.field)
		})
	}
	if got := countRows(t, env, "tasks"); got != 0 {
		t.Fatalf("tasks rows = %d, want 0 after validation failures", got)
	}
}

func TestCreateTaskAcceptsSSHAndBoundaryValues(t *testing.T) {
	env := newTestEnv(t)
	body := map[string]any{
		"provider":     testProvider,
		"repo_url":     "ssh://git@github.com:22/example/repo.git",
		"ref":          "refs/heads/release/v1.0",
		"instruction":  "ssh task",
		"priority":     -100,
		"max_attempts": 10,
	}
	rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("ssh create status = %d, body = %s", rec.Code, rec.Body.String())
	}

	body = map[string]any{
		"provider":     testProvider,
		"repo_url":     "https://gitlab.example.com:443/group/project.git",
		"ref":          "v1.2.3",
		"instruction":  strings.Repeat("a", 65536),
		"priority":     100,
		"max_attempts": 1,
	}
	rec = env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("boundary create status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

func TestCreateTaskIdempotency(t *testing.T) {
	env := newTestEnv(t)
	keyHeader := map[string]string{"Idempotency-Key": "key-1"}
	body := createTaskBody("idempotent work")

	rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, keyHeader)
	if rec.Code != http.StatusCreated {
		t.Fatalf("first create status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var first scheduler.TaskSnapshot
	decodeBody(t, rec, &first)

	// Same key + same payload replays the original task with 200.
	rec = env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, keyHeader)
	if rec.Code != http.StatusOK {
		t.Fatalf("replay status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var replay scheduler.TaskSnapshot
	decodeBody(t, rec, &replay)
	if replay.ID != first.ID {
		t.Fatalf("replay task id = %s, want %s", replay.ID, first.ID)
	}
	if got := countRows(t, env, "tasks"); got != 1 {
		t.Fatalf("tasks rows = %d, want 1", got)
	}

	// Same key + different payload is 409 IDEMPOTENCY_CONFLICT.
	other := createTaskBody("different work")
	rec = env.do(http.MethodPost, "/v1/tasks", testManagementToken, other, keyHeader)
	requireErrorBody(t, rec, http.StatusConflict, "IDEMPOTENCY_CONFLICT")
	if got := countRows(t, env, "tasks"); got != 1 {
		t.Fatalf("tasks rows after conflict = %d, want 1", got)
	}

	// No key: every call creates a new task.
	rec = env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("no-key create 1 status = %d", rec.Code)
	}
	rec = env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("no-key create 2 status = %d", rec.Code)
	}
	if got := countRows(t, env, "tasks"); got != 3 {
		t.Fatalf("tasks rows after no-key creates = %d, want 3", got)
	}

	// Different key with the same payload creates a new task.
	rec = env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, map[string]string{"Idempotency-Key": "key-2"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("different-key create status = %d", rec.Code)
	}
	if got := countRows(t, env, "tasks"); got != 4 {
		t.Fatalf("tasks rows after second key = %d, want 4", got)
	}

	// An expired idempotency record allows creating a brand new task.
	if _, err := env.db.Pool.Exec(context.Background(),
		`UPDATE idempotency_keys SET expires_at = clock_timestamp() - interval '1 hour' WHERE key = 'key-1'`); err != nil {
		t.Fatalf("expire idempotency key: %v", err)
	}
	rec = env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, keyHeader)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expired key create status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var recreated scheduler.TaskSnapshot
	decodeBody(t, rec, &recreated)
	if recreated.ID == first.ID {
		t.Fatalf("expired key replayed old task %s, want new task", first.ID)
	}
	if got := countRows(t, env, "tasks"); got != 5 {
		t.Fatalf("tasks rows after expired key recreate = %d, want 5", got)
	}
	if got := countRows(t, env, "attempts"); got != 0 {
		t.Fatalf("attempts rows = %d, want 0", got)
	}
	if got := countRows(t, env, "idempotency_keys"); got != 2 {
		t.Fatalf("idempotency_keys rows = %d, want 2", got)
	}
}

func TestCreateTaskIdempotencyKeyValidation(t *testing.T) {
	env := newTestEnv(t)
	body := createTaskBody("idempotency key validation")
	cases := []struct {
		name string
		key  string
	}{
		{name: "too long", key: strings.Repeat("a", 256)},
		{name: "control character", key: "key-\x01-bad"},
		{name: "delete character", key: "key-\x7f-bad"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, map[string]string{"Idempotency-Key": tc.key})
			details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
			requireFieldDetail(t, details, "Idempotency-Key")
		})
	}
	if got := countRows(t, env, "tasks"); got != 0 {
		t.Fatalf("tasks rows after invalid Idempotency-Key = %d, want 0", got)
	}

	// A 255-character key is accepted.
	rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, body, map[string]string{"Idempotency-Key": strings.Repeat("a", 255)})
	if rec.Code != http.StatusCreated {
		t.Fatalf("max-length key status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

func TestCreateTaskIdempotencyConcurrent(t *testing.T) {
	env := newTestEnv(t)
	const workers = 20
	encoded, err := json.Marshal(createTaskBody("concurrent work"))
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}

	type result struct {
		status int
		taskID string
	}
	results := make(chan result, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			req, err := http.NewRequest(http.MethodPost, "/v1/tasks", strings.NewReader(string(encoded)))
			if err != nil {
				results <- result{status: -1}
				return
			}
			req.Header.Set("Authorization", "Bearer "+testManagementToken)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "concurrent-key")
			rec := httptest.NewRecorder()
			env.srv.ServeHTTP(rec, req)
			var body struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(rec.Body.Bytes(), &body)
			results <- result{status: rec.Code, taskID: body.ID}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	created := 0
	replayed := 0
	seenID := ""
	for res := range results {
		switch res.status {
		case http.StatusCreated:
			created++
		case http.StatusOK:
			replayed++
		default:
			t.Fatalf("concurrent create status = %d", res.status)
		}
		if res.taskID == "" {
			t.Fatalf("concurrent create returned empty task id (status %d)", res.status)
		}
		if seenID == "" {
			seenID = res.taskID
		} else if seenID != res.taskID {
			t.Fatalf("concurrent creates returned different task ids: %s vs %s", seenID, res.taskID)
		}
	}
	if created != 1 || replayed != workers-1 {
		t.Fatalf("created/replayed = %d/%d, want 1/%d", created, replayed, workers-1)
	}
	if got := countRows(t, env, "tasks"); got != 1 {
		t.Fatalf("tasks rows = %d, want 1", got)
	}
	if got := countRows(t, env, "attempts"); got != 0 {
		t.Fatalf("attempts rows = %d, want 0", got)
	}
	if got := countRows(t, env, "idempotency_keys"); got != 1 {
		t.Fatalf("idempotency_keys rows = %d, want 1", got)
	}
}
