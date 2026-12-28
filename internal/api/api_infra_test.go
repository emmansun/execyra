package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func requireErrorMessageContains(t *testing.T, rec *httptest.ResponseRecorder, substr string) {
	t.Helper()
	var env struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	decodeBody(t, rec, &env)
	if !strings.Contains(env.Error.Message, substr) {
		t.Fatalf("error.message = %q, want containing %q", env.Error.Message, substr)
	}
}

func TestStrictJSONDecoding(t *testing.T) {
	env := newTestEnv(t)
	valid := `{"provider":"codex","repo_url":"https://github.com/example/repo.git","ref":"main","instruction":"hello"}`

	cases := []struct {
		name        string
		body        string
		wantMessage string
	}{
		{
			name:        "unknown field",
			body:        `{"provider":"codex","repo_url":"https://github.com/example/repo.git","ref":"main","instruction":"hello","bogus":1}`,
			wantMessage: "unknown fields",
		},
		{
			name:        "duplicate top-level key",
			body:        `{"provider":"codex","provider":"claude","repo_url":"https://github.com/example/repo.git","ref":"main","instruction":"hello"}`,
			wantMessage: "duplicate JSON keys",
		},
		{
			name:        "invalid JSON",
			body:        `{"provider":`,
			wantMessage: "not valid JSON",
		},
		{
			name:        "trailing data",
			body:        valid + `{"extra":1}`,
			wantMessage: "not valid JSON",
		},
		{
			name:        "non-object root",
			body:        `[1,2,3]`,
			wantMessage: "must be a JSON object",
		},
		{
			name:        "empty body",
			body:        "",
			wantMessage: "request body is required",
		},
		{
			name:        "whitespace body",
			body:        "   \n\t",
			wantMessage: "request body is required",
		},
		{
			name:        "invalid field type",
			body:        `{"provider":"codex","repo_url":"https://github.com/example/repo.git","ref":"main","instruction":"hello","priority":"high"}`,
			wantMessage: "invalid field type",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, tc.body, nil)
			details := requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
			if details != nil {
				t.Fatalf("details = %v, want null", details)
			}
			requireErrorMessageContains(t, rec, tc.wantMessage)
		})
	}

	// Duplicate keys nested inside an object are rejected as well.
	incarnation := "11111111-1111-4111-8111-111111111111"
	rec := env.do(http.MethodPost, "/internal/daemons/register", testDaemonToken,
		`{"incarnation_id":"`+incarnation+`","capabilities":{"a":1,"a":2}}`, nil)
	requireErrorBody(t, rec, http.StatusUnprocessableEntity, "INVALID_REQUEST")
	requireErrorMessageContains(t, rec, "duplicate JSON keys")

	if got := countRows(t, env, "tasks"); got != 0 {
		t.Fatalf("tasks rows = %d, want 0 after rejected requests", got)
	}

	// A valid body still succeeds.
	rec = env.do(http.MethodPost, "/v1/tasks", testManagementToken, valid, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("valid create status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

func TestRequestBodyTooLarge(t *testing.T) {
	env := newTestEnv(t)
	big := `{"provider":"codex","repo_url":"https://github.com/example/repo.git","ref":"main","instruction":"` +
		strings.Repeat("a", 1<<20+100) + `"}`

	// Known Content-Length.
	rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken, big, nil)
	requireErrorBody(t, rec, http.StatusRequestEntityTooLarge, CodePayloadTooLarge)

	// Unknown Content-Length (streaming reader) also enforces the limit.
	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", io.NopCloser(strings.NewReader(big)))
	req.ContentLength = -1
	req.Header.Set("Authorization", "Bearer "+testManagementToken)
	rec = httptest.NewRecorder()
	env.srv.ServeHTTP(rec, req)
	requireErrorBody(t, rec, http.StatusRequestEntityTooLarge, CodePayloadTooLarge)

	if got := countRows(t, env, "tasks"); got != 0 {
		t.Fatalf("tasks rows = %d, want 0 after 413 responses", got)
	}
}

func TestRequestIDAndAccessLogRedaction(t *testing.T) {
	env := newTestEnv(t)
	const instructionSecret = "ultra-secret-instruction-body"
	const querySecret = "supersecretqueryvalue"

	rec := env.do(http.MethodPost, "/v1/tasks", testManagementToken,
		createTaskBody(instructionSecret), map[string]string{"X-Request-ID": "req-abc.123"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Request-ID"); got != "req-abc.123" {
		t.Fatalf("response X-Request-ID = %q, want req-abc.123", got)
	}

	// Invalid client request IDs are replaced by a generated one.
	rec = env.do(http.MethodGet, "/v1/tasks?status=queued&q="+querySecret, testManagementToken, nil,
		map[string]string{"X-Request-ID": "bad id with spaces"})
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, body = %s", rec.Code, rec.Body.String())
	}
	generated := rec.Header().Get("X-Request-ID")
	if generated == "" || generated == "bad id with spaces" || !validRequestIDRe.MatchString(generated) {
		t.Fatalf("generated X-Request-ID = %q, want valid generated id", generated)
	}

	env.requireLogContains(
		`"request_id":"req-abc.123"`,
		`"method":"POST"`,
		`"path":"/v1/tasks"`,
		`"status":201`,
	)
	env.requireLogNotContains(
		testManagementToken,
		"Bearer",
		testLeaseSecret,
		instructionSecret,
		querySecret,
	)
}

func TestUnknownRouteMethodAndAuthPrecedence(t *testing.T) {
	env := newTestEnv(t)

	// Unknown path outside protected prefixes returns 404 JSON without auth.
	rec := env.do(http.MethodGet, "/nope", "", nil, nil)
	requireErrorBody(t, rec, http.StatusNotFound, CodeNotFound)

	// Protected prefix without a token is 401, not 404.
	rec = env.do(http.MethodPost, "/v1/tasks", "", nil, nil)
	requireErrorBody(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
		t.Fatalf("WWW-Authenticate = %q, want Bearer", got)
	}

	// Wrong method on a known path returns JSON 405 and keeps the Allow header.
	rec = env.do(http.MethodPut, "/v1/tasks", testManagementToken, `{}`, nil)
	requireErrorBody(t, rec, http.StatusMethodNotAllowed, CodeMethodNotAllowed)
	allow := rec.Header().Get("Allow")
	if !strings.Contains(allow, "GET") || !strings.Contains(allow, "POST") {
		t.Fatalf("Allow = %q, want GET and POST", allow)
	}
}

func TestConcurrencyLimitReturns429(t *testing.T) {
	env := newTestEnvWith(t, func(opts *Options) {
		opts.MaxConcurrentRequests = 1
	})
	env.srv.sem <- struct{}{}

	rec := env.do(http.MethodGet, "/v1/tasks", testManagementToken, nil, nil)
	requireErrorBody(t, rec, http.StatusTooManyRequests, CodeTooManyRequests)
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}

	<-env.srv.sem
	rec = env.do(http.MethodGet, "/v1/tasks", testManagementToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status after releasing slot = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
}

func TestPanicRecoveryReturnsUnified500(t *testing.T) {
	env := newTestEnv(t)
	env.srv.mux.HandleFunc("GET /v1/panic-test", func(http.ResponseWriter, *http.Request) {
		panic("boom")
	})

	rec := env.do(http.MethodGet, "/v1/panic-test", testManagementToken, nil, nil)
	requireErrorBody(t, rec, http.StatusInternalServerError, "INTERNAL")
	requireErrorMessageContains(t, rec, "internal error")
	env.requireLogContains("panic while serving request", `"panic_type":"string"`)
	env.requireLogNotContains("boom")
}
