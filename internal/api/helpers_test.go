package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

const (
	testLeaseSecret      = "0123456789abcdef0123456789abcdef"
	testManagementToken  = "mgmt-test-token-0123456789"
	testDaemonToken      = "daemon-test-token-0123456789"
	testDaemonToken2     = "daemon-test-token2-0123456789"
	testDaemonID         = "daemon-1"
	testDaemonID2        = "daemon-2"
	testProvider         = "codex"
	testRepoURL          = "https://github.com/example/repo.git"
	testInstruction      = "do the thing"
	testAPIRequestBudget = 60 * time.Second
)

// zeroJitter is a deterministic JitterSource: 0.5 yields zero jitter.
type zeroJitter struct{}

func (zeroJitter) Float64() float64 { return 0.5 }

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type testEnv struct {
	t          *testing.T
	db         *pg.DB
	srv        *Server
	logs       *syncBuffer
	tokens     *scheduler.LeaseTokenManager
	daemons    *scheduler.DaemonService
	claims     *scheduler.ClaimService
	heartbeats *scheduler.HeartbeatService
	starts     *scheduler.StartService
	completes  *scheduler.CompleteService
	admin      *scheduler.AdminService
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	return newTestEnvWith(t, nil)
}

func newTestEnvWith(t *testing.T, mutate func(*Options)) *testEnv {
	t.Helper()
	db := pg.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), testAPIRequestBudget)
	t.Cleanup(cancel)

	if err := store.BootstrapTokens(ctx, db.Pool, store.BootstrapTokensParams{
		ManagementToken: testManagementToken,
		DaemonTokens: []store.BootstrapDaemonToken{
			{DaemonID: testDaemonID, Token: testDaemonToken},
			{DaemonID: testDaemonID2, Token: testDaemonToken2},
		},
	}); err != nil {
		t.Fatalf("bootstrap tokens: %v", err)
	}
	if err := store.InitQuotas(ctx, db.Pool, map[string]int{
		"global":                   10,
		"provider:" + testProvider: 10,
	}, false); err != nil {
		t.Fatalf("init quotas: %v", err)
	}

	tokens, err := scheduler.NewLeaseTokenManager(map[int][]byte{1: []byte(testLeaseSecret)}, 1)
	if err != nil {
		t.Fatalf("NewLeaseTokenManager: %v", err)
	}
	daemons := &scheduler.DaemonService{DB: db.Pool}
	claims := &scheduler.ClaimService{DB: db.Pool, Tokens: tokens, LeaseTTL: time.Minute}
	heartbeats := &scheduler.HeartbeatService{DB: db.Pool, LeaseTTL: time.Minute}
	starts := &scheduler.StartService{DB: db.Pool}
	completes := &scheduler.CompleteService{DB: db.Pool, Jitter: zeroJitter{}}
	admin := &scheduler.AdminService{DB: db.Pool, IdempotencyRetention: 24 * time.Hour}

	logs := &syncBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	opts := Options{
		Logger:             logger,
		DB:                 db.Pool,
		Daemons:            daemons,
		Claims:             claims,
		Heartbeats:         heartbeats,
		Starts:             starts,
		Completes:          completes,
		Admin:              admin,
		EnabledProviders:   map[string]struct{}{testProvider: {}, "claude": {}},
		RepoAllowlist:      []string{"github.com", "gitlab.example.com"},
		DefaultMaxAttempts: 3,
	}
	if mutate != nil {
		mutate(&opts)
	}
	srv, err := NewServer(opts)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return &testEnv{
		t:          t,
		db:         db,
		srv:        srv,
		logs:       logs,
		tokens:     tokens,
		daemons:    daemons,
		claims:     claims,
		heartbeats: heartbeats,
		starts:     starts,
		completes:  completes,
		admin:      admin,
	}
}

// do performs a request through the full server middleware chain. body may be
// nil, a string/[]byte raw payload or any value marshaled as JSON.
func (e *testEnv) do(method, path, token string, body any, headers map[string]string) *httptest.ResponseRecorder {
	raw, hasBody := encodeRequestBody(e.t, body)
	req := httptest.NewRequest(method, path, raw)
	if hasBody {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	return rec
}

func encodeRequestBody(t *testing.T, body any) (io.Reader, bool) {
	t.Helper()
	switch v := body.(type) {
	case nil:
		return nil, false
	case string:
		return strings.NewReader(v), true
	case []byte:
		return bytes.NewReader(v), true
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		return bytes.NewReader(encoded), true
	}
}

func decodeBody(t *testing.T, rec *httptest.ResponseRecorder, dst any) {
	t.Helper()
	if err := json.Unmarshal(rec.Body.Bytes(), dst); err != nil {
		t.Fatalf("decode response body %q: %v", rec.Body.String(), err)
	}
}

func requireJSONContentType(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
}

// requireErrorBody asserts the HTTP status and unified error envelope shape
// {"error":{code,message,details}} and returns details.
func requireErrorBody(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantCode string) map[string]any {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body %s)", rec.Code, wantStatus, rec.Body.String())
	}
	requireJSONContentType(t, rec)
	var rawEnvelope struct {
		Error map[string]json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &rawEnvelope); err != nil {
		t.Fatalf("decode error envelope %q: %v", rec.Body.String(), err)
	}
	for _, key := range []string{"code", "message", "details"} {
		if _, ok := rawEnvelope.Error[key]; !ok {
			t.Fatalf("error envelope missing %q: %s", key, rec.Body.String())
		}
	}
	var env struct {
		Error struct {
			Code    string         `json:"code"`
			Message string         `json:"message"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope %q: %v", rec.Body.String(), err)
	}
	if env.Error.Code != wantCode {
		t.Fatalf("error.code = %q, want %q (message %q)", env.Error.Code, wantCode, env.Error.Message)
	}
	return env.Error.Details
}

func requireFieldDetail(t *testing.T, details map[string]any, wantField string) {
	t.Helper()
	if details == nil {
		t.Fatalf("details = nil, want field %q", wantField)
	}
	if got, _ := details["field"].(string); got != wantField {
		t.Fatalf("details.field = %v, want %q", details["field"], wantField)
	}
}

func countRows(t *testing.T, e *testEnv, table string) int {
	t.Helper()
	var n int
	if err := e.db.Pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func createTaskBody(instruction string) map[string]any {
	return map[string]any{
		"provider":    testProvider,
		"repo_url":    testRepoURL,
		"ref":         "main",
		"instruction": instruction,
	}
}

func (e *testEnv) createTask(instruction string) *scheduler.TaskSnapshot {
	e.t.Helper()
	rec := e.do(http.MethodPost, "/v1/tasks", testManagementToken, createTaskBody(instruction), nil)
	if rec.Code != http.StatusCreated {
		e.t.Fatalf("createTask status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var snap scheduler.TaskSnapshot
	decodeBody(e.t, rec, &snap)
	return &snap
}

func instructionSHA256Hex(instruction string) string {
	sum := sha256.Sum256([]byte(instruction))
	return hex.EncodeToString(sum[:])
}

// registerDaemon registers daemonID using its bootstrap token over HTTP.
func (e *testEnv) registerDaemon(daemonID, token string, incarnation uuid.UUID) {
	e.t.Helper()
	rec := e.do(http.MethodPost, "/internal/daemons/register", token, map[string]any{
		"incarnation_id": incarnation.String(),
		"version":        "1.0.0",
		"capabilities":   map[string]any{"providers": []string{testProvider}},
	}, nil)
	if rec.Code != http.StatusOK {
		e.t.Fatalf("register daemon status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

type claimResponseBody struct {
	TaskID            uuid.UUID   `json:"task_id"`
	AttemptID         uuid.UUID   `json:"attempt_id"`
	AttemptNo         int32       `json:"attempt_no"`
	Epoch             int64       `json:"epoch"`
	Token             string      `json:"token"`
	ExpiresAt         time.Time   `json:"expires_at"`
	Provider          string      `json:"provider"`
	RepoURL           string      `json:"repo_url"`
	Ref               string      `json:"ref"`
	InstructionSHA256 string      `json:"instruction_sha256"`
	CancelRequested   bool        `json:"cancel_requested"`
	TaskStatus        task.Status `json:"task_status"`
}

func (e *testEnv) claim(token, requestID string, incarnation uuid.UUID, slots int) *httptest.ResponseRecorder {
	return e.do(http.MethodPost, "/internal/claims", token, map[string]any{
		"request_id":      requestID,
		"incarnation_id":  incarnation.String(),
		"capabilities":    map[string]any{"providers": []string{testProvider}},
		"version":         "1.0.0",
		"providers":       []string{testProvider},
		"available_slots": slots,
	}, nil)
}

func (e *testEnv) claimTask(token, daemonID string, incarnation uuid.UUID, slots int) *claimResponseBody {
	e.t.Helper()
	rec := e.claim(token, uuid.NewString(), incarnation, slots)
	if rec.Code != http.StatusOK {
		e.t.Fatalf("claim status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var out claimResponseBody
	decodeBody(e.t, rec, &out)
	if out.TaskID == uuid.Nil || out.AttemptID == uuid.Nil {
		e.t.Fatalf("claim response missing IDs: %+v", out)
	}
	return &out
}

type startResponseBody struct {
	TaskID        uuid.UUID          `json:"task_id"`
	AttemptID     uuid.UUID          `json:"attempt_id"`
	AttemptNo     int32              `json:"attempt_no"`
	TaskStatus    task.Status        `json:"task_status"`
	AttemptStatus task.AttemptStatus `json:"attempt_status"`
	Epoch         int64              `json:"epoch"`
	StartedAt     time.Time          `json:"started_at"`
	Idempotent    bool               `json:"idempotent"`
}

func (e *testEnv) startAttempt(attemptID uuid.UUID, incarnation uuid.UUID, epoch int64, token string) *startResponseBody {
	e.t.Helper()
	rec := e.do(http.MethodPost, "/internal/attempts/"+attemptID.String()+"/start", testDaemonToken, map[string]any{
		"incarnation_id": incarnation.String(),
		"epoch":          epoch,
		"token":          token,
	}, nil)
	if rec.Code != http.StatusOK {
		e.t.Fatalf("start status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var out startResponseBody
	decodeBody(e.t, rec, &out)
	return &out
}

func completeBody(incarnation uuid.UUID, epoch int64, token, outcome string, terminationResult string, exitCode *int32) map[string]any {
	body := map[string]any{
		"incarnation_id": incarnation.String(),
		"epoch":          epoch,
		"token":          token,
		"outcome":        outcome,
	}
	if terminationResult != "" {
		body["termination_result"] = terminationResult
	}
	if exitCode != nil {
		body["exit_code"] = *exitCode
	}
	return body
}

func (e *testEnv) completeAttempt(token string, attemptID uuid.UUID, body map[string]any) *httptest.ResponseRecorder {
	return e.do(http.MethodPost, "/internal/attempts/"+attemptID.String()+"/complete", token, body, nil)
}

func (e *testEnv) heartbeat(token string, attemptID uuid.UUID, incarnation uuid.UUID, epoch int64, leaseToken string) *httptest.ResponseRecorder {
	return e.do(http.MethodPost, "/internal/attempts/"+attemptID.String()+"/heartbeat", token, map[string]any{
		"incarnation_id": incarnation.String(),
		"epoch":          epoch,
		"token":          leaseToken,
	}, nil)
}

// insertExpiredOrRevokedToken inserts an api_tokens row directly for expiry and
// revocation tests.
func (e *testEnv) insertAPIToken(principal, role, daemonID, token string, expiresAt, revokedAt *time.Time) {
	e.t.Helper()
	var daemon any
	if daemonID != "" {
		daemon = daemonID
	}
	if _, err := e.db.Pool.Exec(context.Background(), `
		INSERT INTO api_tokens (id, principal, role, daemon_id, token_hash, expires_at, revoked_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, uuid.New(), principal, role, daemon, store.TokenHash(token), expiresAt, revokedAt); err != nil {
		e.t.Fatalf("insert api token: %v", err)
	}
}

// setTaskCreatedAt forces created_at of tasks to deterministic values.
func (e *testEnv) setTaskCreatedAt(taskID uuid.UUID, ts time.Time) {
	e.t.Helper()
	if _, err := e.db.Pool.Exec(context.Background(),
		`UPDATE tasks SET created_at = $2, updated_at = $2 WHERE id = $1`, taskID, ts); err != nil {
		e.t.Fatalf("set task created_at: %v", err)
	}
}

// requireLogContains asserts the access/service logs contain every marker.
func (e *testEnv) requireLogContains(markers ...string) {
	e.t.Helper()
	logs := e.logs.String()
	for _, marker := range markers {
		if !strings.Contains(logs, marker) {
			e.t.Fatalf("logs missing %q: %s", marker, logs)
		}
	}
}

func (e *testEnv) requireLogNotContains(markers ...string) {
	e.t.Helper()
	logs := e.logs.String()
	for _, marker := range markers {
		if strings.Contains(logs, marker) {
			e.t.Fatalf("logs unexpectedly contain %q: %s", marker, logs)
		}
	}
}
