package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// integrationHTTPClient is shared by all raw HTTP helpers. It has a generous
// timeout so lock-wait tests and multi-process cluster flows do not fail on
// client timeouts.
var integrationHTTPClient = &http.Client{Timeout: 90 * time.Second}

// wireResult is a captured raw HTTP response. Its body may contain a lease
// token; never print Body in failure messages.
type wireResult struct {
	Status int
	Header http.Header
	Body   []byte
}

type apiErrorBody struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details"`
}

type apiErrorEnvelope struct {
	Error apiErrorBody `json:"error"`
}

func (r *wireResult) errorEnvelope() (apiErrorEnvelope, bool) {
	if r == nil {
		return apiErrorEnvelope{}, false
	}
	var env apiErrorEnvelope
	if err := json.Unmarshal(r.Body, &env); err != nil || env.Error.Code == "" {
		return apiErrorEnvelope{}, false
	}
	return env, true
}

// ErrorCode extracts error.code from a unified error envelope, or "".
func (r *wireResult) ErrorCode() string {
	env, ok := r.errorEnvelope()
	if !ok {
		return ""
	}
	return env.Error.Code
}

// rawDo performs one raw HTTP request. token is sent as a Bearer token when
// non-empty; headers are applied afterwards and may override Authorization.
// It is safe to call from worker goroutines.
func rawDo(baseURL, method, path, token string, body []byte, headers map[string]string) (*wireResult, error) {
	full := strings.TrimRight(baseURL, "/") + path
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, full, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := integrationHTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return &wireResult{Status: resp.StatusCode, Header: resp.Header.Clone(), Body: raw}, nil
}

// tryJSON converts a test-friendly body value into raw JSON bytes: nil, []byte,
// json.RawMessage and string are passed through verbatim; anything else is
// json.Marshal'ed.
func tryJSON(body any) ([]byte, error) {
	switch v := body.(type) {
	case nil:
		return nil, nil
	case []byte:
		return v, nil
	case json.RawMessage:
		return []byte(v), nil
	case string:
		return []byte(v), nil
	default:
		return json.Marshal(v)
	}
}

// doJSON performs one HTTP request and fails the test on transport errors. It
// is for the main test goroutine only; failure messages never print bodies.
func doJSON(t *testing.T, baseURL, method, path, token string, body any, headers ...map[string]string) *wireResult {
	t.Helper()
	payload, err := tryJSON(body)
	if err != nil {
		t.Fatalf("%s %s: marshal request body: %v", method, path, err)
	}
	var h map[string]string
	if len(headers) > 0 {
		h = headers[0]
	}
	res, err := rawDo(baseURL, method, path, token, payload, h)
	if err != nil {
		t.Fatalf("%s %s: transport error: %v", method, path, err)
	}
	return res
}

// decodeWire unmarshals a response body into T without echoing the body in
// failure messages (bodies may carry tokens or instructions).
func decodeWire[T any](t *testing.T, res *wireResult, label string) T {
	t.Helper()
	var out T
	if res == nil {
		t.Fatalf("%s: nil response", label)
	}
	if err := json.Unmarshal(res.Body, &out); err != nil {
		t.Fatalf("%s: decode response failed (status %d, %d bytes, json error %v)",
			label, res.Status, len(res.Body), err)
	}
	return out
}

func requireStatus(t *testing.T, res *wireResult, want int, label string) {
	t.Helper()
	if res == nil {
		t.Fatalf("%s: nil response", label)
	}
	if res.Status != want {
		t.Fatalf("%s: status = %d, want %d (error code %q)", label, res.Status, want, res.ErrorCode())
	}
}

func requireError(t *testing.T, res *wireResult, wantStatus int, wantCode, label string) apiErrorEnvelope {
	t.Helper()
	requireStatus(t, res, wantStatus, label)
	env, ok := res.errorEnvelope()
	if !ok {
		t.Fatalf("%s: response is not a unified error envelope (status %d)", label, res.Status)
	}
	if env.Error.Code != wantCode {
		t.Fatalf("%s: error code = %q, want %q", label, env.Error.Code, wantCode)
	}
	if strings.TrimSpace(env.Error.Message) == "" {
		t.Fatalf("%s: error message is empty", label)
	}
	return env
}

// requireNullDetails asserts that the unified error body serializes
// "details": null explicitly.
func requireNullDetails(t *testing.T, res *wireResult, label string) {
	t.Helper()
	var outer struct {
		Error map[string]json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(res.Body, &outer); err != nil || outer.Error == nil {
		t.Fatalf("%s: response is not a unified error envelope", label)
	}
	raw, ok := outer.Error["details"]
	if !ok {
		t.Fatalf("%s: error details field is absent, want explicit null", label)
	}
	if strings.TrimSpace(string(raw)) != "null" {
		t.Fatalf("%s: error details = %s, want null", label, strings.TrimSpace(string(raw)))
	}
}

func requireFieldDetail(t *testing.T, env apiErrorEnvelope, wantField, label string) {
	t.Helper()
	got, _ := env.Error.Details["field"].(string)
	if got != wantField {
		t.Fatalf("%s: validation error field = %q, want %q", label, got, wantField)
	}
}

func requireErrorMessageContains(t *testing.T, env apiErrorEnvelope, wantSubstr, label string) {
	t.Helper()
	if !strings.Contains(env.Error.Message, wantSubstr) {
		t.Fatalf("%s: error message = %q, want substring %q", label, env.Error.Message, wantSubstr)
	}
}

func requireHeaderContains(t *testing.T, res *wireResult, header, wantSubstr, label string) {
	t.Helper()
	got := res.Header.Get(header)
	if !strings.Contains(strings.ToLower(got), strings.ToLower(wantSubstr)) {
		t.Fatalf("%s: header %s = %q, want substring %q", label, header, got, wantSubstr)
	}
}

// wireClaimResponse mirrors the 200 Claim response body.
type wireClaimResponse struct {
	TaskID            uuid.UUID `json:"task_id"`
	AttemptID         uuid.UUID `json:"attempt_id"`
	AttemptNo         int32     `json:"attempt_no"`
	Epoch             int64     `json:"epoch"`
	Token             string    `json:"token"`
	ExpiresAt         time.Time `json:"expires_at"`
	Provider          string    `json:"provider"`
	RepoURL           string    `json:"repo_url"`
	Ref               string    `json:"ref"`
	InstructionSHA256 string    `json:"instruction_sha256"`
	CancelRequested   bool      `json:"cancel_requested"`
	TaskStatus        string    `json:"task_status"`
}

type attemptSnapshotWire struct {
	ID                     uuid.UUID  `json:"id"`
	AttemptNo              int32      `json:"attempt_no"`
	Status                 string     `json:"status"`
	Epoch                  int64      `json:"epoch"`
	DaemonID               string     `json:"daemon_id"`
	StartedAt              *time.Time `json:"started_at"`
	FinishedAt             *time.Time `json:"finished_at"`
	ErrorCode              *string    `json:"error_code"`
	TerminationResult      *string    `json:"termination_result"`
	TerminationConfirmed   bool       `json:"termination_confirmed"`
	ExecutionCleanupStatus string     `json:"execution_cleanup_status"`
}

type latestAttemptSnapshotWire struct {
	AttemptNo              int32      `json:"attempt_no"`
	Status                 string     `json:"status"`
	ErrorCode              *string    `json:"error_code"`
	TerminationResult      *string    `json:"termination_result"`
	TerminationConfirmed   bool       `json:"termination_confirmed"`
	ExecutionCleanupStatus string     `json:"execution_cleanup_status"`
	FinishedAt             *time.Time `json:"finished_at"`
}

type leaseSnapshotWire struct {
	Epoch         int64     `json:"epoch"`
	ExpiresAt     time.Time `json:"expires_at"`
	HeartbeatAt   time.Time `json:"heartbeat_at"`
	OwnerDaemonID string    `json:"owner_daemon_id"`
}

type taskSnapshotWire struct {
	ID                uuid.UUID                  `json:"id"`
	Status            string                     `json:"status"`
	Version           int64                      `json:"version"`
	Provider          string                     `json:"provider"`
	RepoURL           string                     `json:"repo_url"`
	Ref               string                     `json:"ref"`
	Priority          int32                      `json:"priority"`
	MaxAttempts       int32                      `json:"max_attempts"`
	InstructionSHA256 string                     `json:"instruction_sha256"`
	NextRunAt         time.Time                  `json:"next_run_at"`
	CurrentAttempt    *attemptSnapshotWire       `json:"current_attempt"`
	LatestAttempt     *latestAttemptSnapshotWire `json:"latest_attempt"`
	Lease             *leaseSnapshotWire         `json:"lease"`
	CancelRequestedAt *time.Time                 `json:"cancel_requested_at"`
	ErrorCode         *string                    `json:"error_code"`
	CreatedAt         time.Time                  `json:"created_at"`
	UpdatedAt         time.Time                  `json:"updated_at"`
}

type taskEventWire struct {
	TaskSeq   int64           `json:"task_seq"`
	AttemptID *uuid.UUID      `json:"attempt_id"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

type taskEventsWire struct {
	Events []taskEventWire `json:"events"`
}

func defaultTaskBody() map[string]any {
	return map[string]any{
		"provider":    pg.DefaultProvider,
		"repo_url":    pg.DefaultRepoURL,
		"ref":         pg.DefaultRef,
		"instruction": pg.DefaultInstruction,
	}
}

// taskBodyWith returns defaultTaskBody with overrides applied; a nil override
// value removes the key.
func taskBodyWith(overrides map[string]any) map[string]any {
	body := defaultTaskBody()
	for k, v := range overrides {
		if v == nil {
			delete(body, k)
			continue
		}
		body[k] = v
	}
	return body
}

func createTaskResAs(t *testing.T, baseURL, token string, body any, idempotencyKey string) *wireResult {
	t.Helper()
	var headers map[string]string
	if idempotencyKey != "" {
		headers = map[string]string{"Idempotency-Key": idempotencyKey}
	}
	return doJSON(t, baseURL, http.MethodPost, "/v1/tasks", token, body, headers)
}

func createTaskRes(t *testing.T, baseURL string, body any, idempotencyKey string) *wireResult {
	t.Helper()
	return createTaskResAs(t, baseURL, pg.DefaultManagementToken, body, idempotencyKey)
}

func createTaskOK(t *testing.T, baseURL string, body any) taskSnapshotWire {
	t.Helper()
	res := createTaskRes(t, baseURL, body, "")
	requireStatus(t, res, http.StatusCreated, "create task")
	return decodeWire[taskSnapshotWire](t, res, "create task")
}

func createDefaultTask(t *testing.T, baseURL string) taskSnapshotWire {
	t.Helper()
	return createTaskOK(t, baseURL, defaultTaskBody())
}

func createTaskWith(t *testing.T, baseURL string, overrides map[string]any) taskSnapshotWire {
	t.Helper()
	return createTaskOK(t, baseURL, taskBodyWith(overrides))
}

func getTaskRes(t *testing.T, baseURL string, taskID uuid.UUID) *wireResult {
	t.Helper()
	return doJSON(t, baseURL, http.MethodGet, "/v1/tasks/"+taskID.String(), pg.DefaultManagementToken, nil)
}

func getTaskOK(t *testing.T, baseURL string, taskID uuid.UUID) taskSnapshotWire {
	t.Helper()
	res := getTaskRes(t, baseURL, taskID)
	requireStatus(t, res, http.StatusOK, "get task")
	return decodeWire[taskSnapshotWire](t, res, "get task")
}

func cancelTaskRes(t *testing.T, baseURL string, taskID uuid.UUID) *wireResult {
	t.Helper()
	return doJSON(t, baseURL, http.MethodPost, "/v1/tasks/"+taskID.String()+"/cancel", pg.DefaultManagementToken, nil)
}

func cancelTaskOK(t *testing.T, baseURL string, taskID uuid.UUID) (taskSnapshotWire, int) {
	t.Helper()
	res := cancelTaskRes(t, baseURL, taskID)
	if res.Status != http.StatusOK && res.Status != http.StatusAccepted {
		t.Fatalf("cancel task: status = %d, want 200 or 202 (error code %q)", res.Status, res.ErrorCode())
	}
	return decodeWire[taskSnapshotWire](t, res, "cancel task"), res.Status
}

func listEventsQuery(t *testing.T, baseURL string, taskID uuid.UUID, query string) *wireResult {
	t.Helper()
	path := "/v1/tasks/" + taskID.String() + "/events"
	if query != "" {
		path += "?" + query
	}
	return doJSON(t, baseURL, http.MethodGet, path, pg.DefaultManagementToken, nil)
}

func listEventsOK(t *testing.T, baseURL string, taskID uuid.UUID, query string) []taskEventWire {
	t.Helper()
	res := listEventsQuery(t, baseURL, taskID, query)
	requireStatus(t, res, http.StatusOK, "list task events")
	return decodeWire[taskEventsWire](t, res, "list task events").Events
}

func newFakeDaemon(t *testing.T, baseURL, token string) *fakedaemon.Daemon {
	t.Helper()
	return mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:  baseURL,
		DaemonID: pg.DefaultDaemonID,
		Token:    token,
	})
}

func newFakeDaemonFor(t *testing.T, baseURL, daemonID, token string) *fakedaemon.Daemon {
	t.Helper()
	return mustFakeDaemon(t, fakedaemon.Config{
		BaseURL:  baseURL,
		DaemonID: daemonID,
		Token:    token,
	})
}

func mustFakeDaemon(t *testing.T, cfg fakedaemon.Config) *fakedaemon.Daemon {
	t.Helper()
	d, err := fakedaemon.New(cfg)
	if err != nil {
		t.Fatalf("new fake daemon: %v", err)
	}
	return d
}

// requireDaemonStatus checks a fakedaemon response without printing its body
// (bodies may contain lease tokens or instruction hashes).
func requireDaemonStatus(t *testing.T, resp *fakedaemon.Response, want int, label string) {
	t.Helper()
	if resp == nil {
		t.Fatalf("%s: nil response", label)
	}
	if resp.Err != nil {
		t.Fatalf("%s: transport error: %v", label, resp.Err)
	}
	if resp.StatusCode != want {
		t.Fatalf("%s: status = %d, want %d (error code %q)", label, resp.StatusCode, want, resp.ErrorCode())
	}
}

func requireDaemonOK(t *testing.T, resp *fakedaemon.Response, label string) {
	t.Helper()
	requireDaemonStatus(t, resp, http.StatusOK, label)
}

func requireDaemonNoContent(t *testing.T, resp *fakedaemon.Response, label string) {
	t.Helper()
	requireDaemonStatus(t, resp, http.StatusNoContent, label)
}

func requireDaemonError(t *testing.T, resp *fakedaemon.Response, wantStatus int, wantCode, label string) *fakedaemon.ErrorBody {
	t.Helper()
	requireDaemonStatus(t, resp, wantStatus, label)
	if resp.Error == nil || resp.Error.Code != wantCode {
		t.Fatalf("%s: error code = %q, want %q", label, resp.ErrorCode(), wantCode)
	}
	return resp.Error
}

func decodeDaemonBody[T any](t *testing.T, resp *fakedaemon.Response, label string) T {
	t.Helper()
	var out T
	if resp == nil || resp.Err != nil {
		t.Fatalf("%s: no usable response", label)
	}
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		t.Fatalf("%s: decode response failed (status %d, %d bytes, json error %v)",
			label, resp.StatusCode, len(resp.Body), err)
	}
	return out
}

func registerOK(t *testing.T, d *fakedaemon.Daemon, label string) fakedaemon.DaemonView {
	t.Helper()
	resp := d.Register()
	requireDaemonOK(t, resp, label)
	return decodeDaemonBody[fakedaemon.DaemonView](t, resp, label)
}

func claimOKResp(t *testing.T, d *fakedaemon.Daemon, label string) (*fakedaemon.Lease, *wireResult) {
	t.Helper()
	resp := d.Claim()
	requireDaemonOK(t, resp, label)
	lease := d.CurrentLease()
	if lease == nil {
		t.Fatalf("%s: claim 200 but daemon has no current lease", label)
	}
	return lease, &wireResult{Status: resp.StatusCode, Header: resp.Header, Body: resp.Body}
}

func claimOK(t *testing.T, d *fakedaemon.Daemon, label string) *fakedaemon.Lease {
	t.Helper()
	lease, _ := claimOKResp(t, d, label)
	return lease
}

func claimWithRequestIDOK(t *testing.T, d *fakedaemon.Daemon, requestID, label string) *fakedaemon.Lease {
	t.Helper()
	resp := d.ClaimWithRequestID(requestID)
	requireDaemonOK(t, resp, label)
	lease := d.CurrentLease()
	if lease == nil {
		t.Fatalf("%s: claim 200 but daemon has no current lease", label)
	}
	return lease
}

func startOK(t *testing.T, d *fakedaemon.Daemon, label string) fakedaemon.StartResponse {
	t.Helper()
	resp := d.Start()
	requireDaemonOK(t, resp, label)
	return decodeDaemonBody[fakedaemon.StartResponse](t, resp, label)
}

func startWithOK(t *testing.T, d *fakedaemon.Daemon, opts fakedaemon.LeaseOptions, label string) fakedaemon.StartResponse {
	t.Helper()
	resp := d.StartWith(opts)
	requireDaemonOK(t, resp, label)
	return decodeDaemonBody[fakedaemon.StartResponse](t, resp, label)
}

func heartbeatOK(t *testing.T, d *fakedaemon.Daemon, label string) fakedaemon.HeartbeatResponse {
	t.Helper()
	resp := d.Heartbeat()
	requireDaemonOK(t, resp, label)
	return decodeDaemonBody[fakedaemon.HeartbeatResponse](t, resp, label)
}

func completeOK(t *testing.T, d *fakedaemon.Daemon, opts fakedaemon.CompleteOptions, label string) fakedaemon.CompletionEnvelope {
	t.Helper()
	resp := d.CompleteWith(opts)
	requireDaemonOK(t, resp, label)
	return decodeDaemonBody[fakedaemon.CompletionEnvelope](t, resp, label)
}

// --- Raw (goroutine-safe) wire helpers ---

func rawRegister(baseURL, token string, incarnationID uuid.UUID) (*wireResult, error) {
	return rawRegisterFull(baseURL, token, map[string]any{
		"incarnation_id": incarnationID.String(),
		"version":        "1.0.0",
		"providers":      []string{pg.DefaultProvider},
	})
}

func rawRegisterFull(baseURL, token string, body map[string]any) (*wireResult, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return rawDo(baseURL, http.MethodPost, "/internal/daemons/register", token, payload, nil)
}

func rawClaim(baseURL, token string, incarnationID uuid.UUID, requestID string) (*wireResult, error) {
	return rawClaimWith(baseURL, token, incarnationID, requestID, "1.0.0", []string{pg.DefaultProvider}, 1)
}

func rawClaimWith(baseURL, token string, incarnationID uuid.UUID, requestID, version string, providers []string, slots int) (*wireResult, error) {
	return rawClaimFull(baseURL, token, map[string]any{
		"request_id":      requestID,
		"incarnation_id":  incarnationID.String(),
		"version":         version,
		"providers":       providers,
		"available_slots": slots,
	})
}

func rawClaimFull(baseURL, token string, body map[string]any) (*wireResult, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return rawDo(baseURL, http.MethodPost, "/internal/claims", token, payload, nil)
}

func rawControl(baseURL, token, action string, attemptID, incarnationID uuid.UUID, epoch int64, leaseToken string, extra map[string]any) (*wireResult, error) {
	body := map[string]any{
		"incarnation_id": incarnationID.String(),
		"epoch":          epoch,
		"token":          leaseToken,
	}
	for k, v := range extra {
		body[k] = v
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return rawDo(baseURL, http.MethodPost, "/internal/attempts/"+attemptID.String()+"/"+action, token, payload, nil)
}

func rawHeartbeatFor(baseURL, token string, incarnationID uuid.UUID, lease wireClaimResponse) (*wireResult, error) {
	return rawControl(baseURL, token, "heartbeat", lease.AttemptID, incarnationID, lease.Epoch, lease.Token, nil)
}

func rawStartFor(baseURL, token string, incarnationID uuid.UUID, lease wireClaimResponse) (*wireResult, error) {
	return rawControl(baseURL, token, "start", lease.AttemptID, incarnationID, lease.Epoch, lease.Token, nil)
}

func rawCompleteFor(baseURL, token string, incarnationID uuid.UUID, lease wireClaimResponse, outcome, errorCode, terminationResult string) (*wireResult, error) {
	extra := map[string]any{"outcome": outcome}
	if errorCode != "" {
		extra["error_code"] = errorCode
	}
	if terminationResult != "" {
		extra["termination_result"] = terminationResult
	}
	return rawControl(baseURL, token, "complete", lease.AttemptID, incarnationID, lease.Epoch, lease.Token, extra)
}

// --- Goroutine-safe summaries for compete assertions ---

func wireSummary(res *wireResult, err error) string {
	if err != nil {
		return "transport error: " + err.Error()
	}
	if res == nil {
		return "nil response"
	}
	if code := res.ErrorCode(); code != "" {
		return fmt.Sprintf("status=%d code=%s", res.Status, code)
	}
	return fmt.Sprintf("status=%d", res.Status)
}

func wireStatusIs(res *wireResult, err error, want int) bool {
	return err == nil && res != nil && res.Status == want
}

func wireErrorIs(res *wireResult, err error, wantStatus int, wantCode string) bool {
	if err != nil || res == nil || res.Status != wantStatus {
		return false
	}
	env, ok := res.errorEnvelope()
	return ok && env.Error.Code == wantCode
}

func daemonSummary(resp *fakedaemon.Response) string {
	if resp == nil {
		return "nil response"
	}
	if resp.Err != nil {
		return "transport error: " + resp.Err.Error()
	}
	if resp.Error != nil {
		return fmt.Sprintf("status=%d code=%s", resp.StatusCode, resp.Error.Code)
	}
	return fmt.Sprintf("status=%d", resp.StatusCode)
}

func daemonStatusIs(resp *fakedaemon.Response, want int) bool {
	return resp != nil && resp.Err == nil && resp.StatusCode == want
}

func daemonErrorIs(resp *fakedaemon.Response, wantStatus int, wantCode string) bool {
	return resp != nil && resp.Err == nil && resp.StatusCode == wantStatus &&
		resp.Error != nil && resp.Error.Code == wantCode
}

// --- Event payload helpers ---

func parseEventPayload(t *testing.T, ev taskEventWire) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(ev.Payload))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("event seq %d (%s): payload is not a JSON object: %v", ev.TaskSeq, ev.Kind, err)
	}
	return m
}

func payloadHasKey(m map[string]any, key string) bool {
	_, ok := m[key]
	return ok
}

func numberToInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i, true
		}
		f, err := n.Float64()
		if err != nil {
			return 0, false
		}
		return int64(f), true
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	default:
		return 0, false
	}
}

func payloadInt64(m map[string]any, key string) (int64, bool) {
	v, ok := m[key]
	if !ok {
		return 0, false
	}
	return numberToInt64(v)
}

func payloadString(m map[string]any, key string) (string, bool) {
	v, ok := m[key]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}

func payloadBool(m map[string]any, key string) (bool, bool) {
	v, ok := m[key]
	if !ok {
		return false, false
	}
	b, ok := v.(bool)
	return b, ok
}

func payloadTime(t *testing.T, m map[string]any, key string) time.Time {
	t.Helper()
	s, ok := payloadString(m, key)
	if !ok {
		t.Fatalf("payload field %q is missing or not a string", key)
	}
	ts, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatalf("payload field %q: parse timestamp: %v", key, err)
	}
	return ts
}

// eventViolations checks one persisted event against the event envelope,
// attempt-id requirement, per-kind key whitelist and scalar-only payload rules.
func eventViolations(ev taskEventWire, taskID uuid.UUID) []string {
	var violations []string
	kind := events.Kind(ev.Kind)
	req, err := kind.AttemptRequirement()
	if err != nil {
		return []string{fmt.Sprintf("seq %d: unknown kind %q", ev.TaskSeq, ev.Kind)}
	}
	switch req {
	case events.AttemptForbidden:
		if ev.AttemptID != nil {
			violations = append(violations, fmt.Sprintf("seq %d kind %s: attempt_id must be null", ev.TaskSeq, ev.Kind))
		}
	case events.AttemptRequired:
		if ev.AttemptID == nil {
			violations = append(violations, fmt.Sprintf("seq %d kind %s: attempt_id is required", ev.TaskSeq, ev.Kind))
		}
	}
	allowed, err := events.AllowedKeys(kind)
	if err != nil {
		violations = append(violations, fmt.Sprintf("seq %d kind %s: allowed keys: %v", ev.TaskSeq, ev.Kind, err))
		return violations
	}
	allowedSet := make(map[string]bool, len(allowed))
	for _, k := range allowed {
		allowedSet[k] = true
	}
	dec := json.NewDecoder(bytes.NewReader(ev.Payload))
	dec.UseNumber()
	var payload map[string]any
	if err := dec.Decode(&payload); err != nil {
		violations = append(violations, fmt.Sprintf("seq %d kind %s: payload is not a JSON object", ev.TaskSeq, ev.Kind))
		return violations
	}
	for k, v := range payload {
		if !allowedSet[k] {
			violations = append(violations, fmt.Sprintf("seq %d kind %s: key %q is not allowed for this kind", ev.TaskSeq, ev.Kind, k))
		}
		if !events.IsWhitelistedKey(k) {
			violations = append(violations, fmt.Sprintf("seq %d kind %s: key %q is not whitelisted", ev.TaskSeq, ev.Kind, k))
		}
		switch v.(type) {
		case map[string]any, []any:
			violations = append(violations, fmt.Sprintf("seq %d kind %s: key %q has a non-scalar value", ev.TaskSeq, ev.Kind, k))
		case nil:
			violations = append(violations, fmt.Sprintf("seq %d kind %s: key %q is null", ev.TaskSeq, ev.Kind, k))
		}
	}
	if sv, ok := payloadInt64(payload, "schema_version"); !ok || sv != int64(events.SchemaVersion) {
		violations = append(violations, fmt.Sprintf("seq %d kind %s: schema_version invalid", ev.TaskSeq, ev.Kind))
	}
	if tid, ok := payloadString(payload, "task_id"); !ok || tid != taskID.String() {
		violations = append(violations, fmt.Sprintf("seq %d kind %s: task_id mismatch", ev.TaskSeq, ev.Kind))
	}
	if ts, ok := payloadString(payload, "timestamp"); !ok || ts == "" {
		violations = append(violations, fmt.Sprintf("seq %d kind %s: timestamp missing", ev.TaskSeq, ev.Kind))
	}
	return violations
}

func requireEventValid(t *testing.T, ev taskEventWire, taskID uuid.UUID, label string) {
	t.Helper()
	for _, v := range eventViolations(ev, taskID) {
		t.Errorf("%s: %s", label, v)
	}
}

func requireAllEventsValid(t *testing.T, evs []taskEventWire, taskID uuid.UUID, label string) {
	t.Helper()
	for _, ev := range evs {
		requireEventValid(t, ev, taskID, label)
	}
}

// requireEventSeqContiguous asserts that evs has contiguous task_seq values
// starting at first, or at 1 when first is empty.
func requireEventSeqContiguous(t *testing.T, evs []taskEventWire, first, label string) {
	t.Helper()
	start := int64(1)
	if first != "" {
		parsed, err := strconv.ParseInt(first, 10, 64)
		if err != nil || parsed < 1 {
			t.Fatalf("%s: invalid first task_seq %q", label, first)
		}
		start = parsed
	}
	if len(evs) == 0 {
		if start != 1 {
			t.Fatalf("%s: no events, want task_seq starting at %d", label, start)
		}
		return
	}
	for i, ev := range evs {
		want := start + int64(i)
		if ev.TaskSeq != want {
			t.Fatalf("%s: event[%d].task_seq = %d, want %d", label, i, ev.TaskSeq, want)
		}
	}
}

func countEventKind(evs []taskEventWire, kind events.Kind) int {
	n := 0
	for _, ev := range evs {
		if ev.Kind == string(kind) {
			n++
		}
	}
	return n
}

func eventsByKind(evs []taskEventWire, kind events.Kind) []taskEventWire {
	var out []taskEventWire
	for _, ev := range evs {
		if ev.Kind == string(kind) {
			out = append(out, ev)
		}
	}
	return out
}

func eventKinds(evs []taskEventWire) []string {
	out := make([]string, len(evs))
	for i, ev := range evs {
		out[i] = ev.Kind
	}
	return out
}

func requireEventKinds(t *testing.T, evs []taskEventWire, want []events.Kind, label string) {
	t.Helper()
	got := eventKinds(evs)
	if len(got) != len(want) {
		t.Fatalf("%s: event kinds = %v, want %v", label, got, want)
	}
	for i := range want {
		if got[i] != string(want[i]) {
			t.Fatalf("%s: event kinds = %v, want %v", label, got, want)
		}
	}
}

// --- Desensitization helpers ---

// findForbidden returns the labels whose value appears in text. Only labels are
// returned so failure messages never echo secrets.
func findForbidden(text string, needles map[string]string) []string {
	labels := make([]string, 0, len(needles))
	for label := range needles {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	var hits []string
	for _, label := range labels {
		if needle := needles[label]; needle != "" && strings.Contains(text, needle) {
			hits = append(hits, label)
		}
	}
	return hits
}

func requireNoForbidden(t *testing.T, text string, needles map[string]string, label string) {
	t.Helper()
	if hits := findForbidden(text, needles); len(hits) > 0 {
		t.Errorf("%s: leaked sensitive markers: %v", label, hits)
	}
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func startTestAPI(t *testing.T, cfg pgapi.APIConfig) (*pg.DB, *pgapi.API) {
	t.Helper()
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, cfg)
	return db, api
}

// --- Sequence-backed fault injection triggers ---

type sequenceFaultSpec struct {
	name       string
	table      string
	when       string
	code       string
	constraint string
	failures   int
}

func quoteSQLIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func quoteSQLString(s string) string {
	return `'` + strings.ReplaceAll(s, `'`, `''`) + `'`
}

// injectSequenceFault creates a per-schema sequence, a BEFORE INSERT trigger
// function and a trigger on spec.table. The first spec.failures inserts raise
// an exception with spec.code (and optional constraint name), so transaction
// conflicts and unique violations can be injected deterministically.
func injectSequenceFault(t *testing.T, db *pg.DB, spec sequenceFaultSpec) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	schema := quoteSQLIdent(db.Schema)
	seq := schema + "." + quoteSQLIdent(spec.name+"_seq")
	fn := schema + "." + quoteSQLIdent(spec.name+"_fn")
	if _, err := db.Pool.Exec(ctx, "CREATE SEQUENCE "+seq); err != nil {
		t.Fatalf("create fault sequence %s: %v", spec.name, err)
	}
	body := fmt.Sprintf("BEGIN IF nextval(%s) <= %d THEN RAISE EXCEPTION 'injected fault %s' USING ERRCODE = %s",
		quoteSQLString(seq), spec.failures, spec.name, quoteSQLString(spec.code))
	if spec.constraint != "" {
		body += fmt.Sprintf(", CONSTRAINT = %s", quoteSQLString(spec.constraint))
	}
	body += "; END IF; RETURN NEW; END"
	createFn := "CREATE FUNCTION " + fn + "() RETURNS trigger LANGUAGE plpgsql AS $fn$ " + body + " $fn$"
	if _, err := db.Pool.Exec(ctx, createFn); err != nil {
		t.Fatalf("create fault function %s: %v", spec.name, err)
	}
	trg := "CREATE TRIGGER " + quoteSQLIdent(spec.name+"_trg") + " BEFORE INSERT ON " +
		schema + "." + quoteSQLIdent(spec.table) + " FOR EACH ROW"
	if strings.TrimSpace(spec.when) != "" {
		trg += " WHEN (" + spec.when + ")"
	}
	trg += " EXECUTE FUNCTION " + fn + "()"
	if _, err := db.Pool.Exec(ctx, trg); err != nil {
		t.Fatalf("create fault trigger %s: %v", spec.name, err)
	}
}

func sequenceFaultCount(t *testing.T, db *pg.DB, name string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var n int64
	query := "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM " +
		quoteSQLIdent(db.Schema) + "." + quoteSQLIdent(name+"_seq")
	if err := db.Pool.QueryRow(ctx, query).Scan(&n); err != nil {
		t.Fatalf("read fault sequence %s: %v", name, err)
	}
	return n
}
