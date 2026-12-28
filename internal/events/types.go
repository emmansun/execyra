package events

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/task"
)

// SchemaVersion is the fixed payload schema version (design D13).
const SchemaVersion = 1

// Kind identifies a server-generated task state audit event.
type Kind string

const (
	KindTaskCreated         Kind = "task.created"
	KindTaskLeased          Kind = "task.leased"
	KindTaskStarted         Kind = "task.started"
	KindTaskSucceeded       Kind = "task.succeeded"
	KindTaskFailed          Kind = "task.failed"
	KindTaskCancelled       Kind = "task.cancelled"
	KindTaskCancelRequested Kind = "task.cancel_requested"
	KindTaskRetryScheduled  Kind = "task.retry_scheduled"
	KindTaskRequeued        Kind = "task.requeued"
)

var allKinds = []Kind{
	KindTaskCreated,
	KindTaskLeased,
	KindTaskStarted,
	KindTaskSucceeded,
	KindTaskFailed,
	KindTaskCancelled,
	KindTaskCancelRequested,
	KindTaskRetryScheduled,
	KindTaskRequeued,
}

// AllKinds returns every valid event kind in documentation order.
func AllKinds() []Kind {
	return slices.Clone(allKinds)
}

// Valid reports whether k is a known event kind.
func (k Kind) Valid() bool {
	_, err := k.AttemptRequirement()
	return err == nil
}

// AttemptRequirement describes whether events.attempt_id must be present for
// a kind.
type AttemptRequirement int

const (
	// AttemptForbidden means events.attempt_id MUST be NULL (task-level event).
	AttemptForbidden AttemptRequirement = iota
	// AttemptOptional means events.attempt_id may be NULL or set.
	AttemptOptional
	// AttemptRequired means events.attempt_id MUST be set (attempt-level event).
	AttemptRequired
)

// AttemptRequirement returns the attempt_id requirement for kind.
func (k Kind) AttemptRequirement() (AttemptRequirement, error) {
	switch k {
	case KindTaskCreated, KindTaskRequeued:
		return AttemptForbidden, nil
	case KindTaskCancelled:
		return AttemptOptional, nil
	case KindTaskLeased, KindTaskStarted, KindTaskSucceeded, KindTaskFailed,
		KindTaskCancelRequested, KindTaskRetryScheduled:
		return AttemptRequired, nil
	default:
		return AttemptForbidden, fmt.Errorf("events: unknown kind %q", k)
	}
}

// Payload is a typed audit event payload. Every concrete payload has a fixed
// Kind and validates its own fields before serialization.
type Payload interface {
	Kind() Kind
	Validate() error
}

// BasePayload contains the fields common to every audit payload.
type BasePayload struct {
	SchemaVersion int       `json:"schema_version"`
	TaskID        string    `json:"task_id"`
	Timestamp     time.Time `json:"timestamp"`
}

// NewBasePayload builds the common payload fields for taskID at timestamp
// (normalized to UTC).
func NewBasePayload(taskID uuid.UUID, timestamp time.Time) BasePayload {
	return BasePayload{
		SchemaVersion: SchemaVersion,
		TaskID:        taskID.String(),
		Timestamp:     timestamp.UTC(),
	}
}

func validateBase(b BasePayload) error {
	if b.SchemaVersion != SchemaVersion {
		return fmt.Errorf("schema_version must be %d, got %d", SchemaVersion, b.SchemaVersion)
	}
	if err := validateUUIDField("task_id", b.TaskID); err != nil {
		return err
	}
	if b.Timestamp.IsZero() {
		return fmt.Errorf("timestamp is required")
	}
	return nil
}

func validateUUIDField(field, value string) error {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return fmt.Errorf("%s must be a non-nil UUID", field)
	}
	return nil
}

func validateRequired(field, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s is required", field)
	}
	return nil
}

func validateTaskStatus(field, raw string) error {
	if !task.Status(raw).Valid() {
		return fmt.Errorf("%s %q is not a valid task status", field, raw)
	}
	return nil
}

func validateAttemptStatus(field, raw string) error {
	if !task.AttemptStatus(raw).Valid() {
		return fmt.Errorf("%s %q is not a valid attempt status", field, raw)
	}
	return nil
}

func validateCleanupStatus(field, raw string) error {
	if !task.CleanupStatus(raw).Valid() {
		return fmt.Errorf("%s %q is not a valid execution cleanup status", field, raw)
	}
	return nil
}

func validateOptionalOutcome(field, raw string) error {
	if raw != "" && !task.Outcome(raw).Valid() {
		return fmt.Errorf("%s %q is not a valid outcome", field, raw)
	}
	return nil
}

func validateOptionalTerminationResult(field, raw string) error {
	if raw != "" && !task.TerminationResult(raw).Valid() {
		return fmt.Errorf("%s %q is not a valid termination result", field, raw)
	}
	return nil
}

func validateAttemptNo(field string, attemptNo int32) error {
	if attemptNo < 1 {
		return fmt.Errorf("%s must be >= 1, got %d", field, attemptNo)
	}
	return nil
}

func validateMaxAttempts(field string, maxAttempts int32) error {
	if maxAttempts < 1 || maxAttempts > 10 {
		return fmt.Errorf("%s must be between 1 and 10, got %d", field, maxAttempts)
	}
	return nil
}

func validateAttemptReference(attemptID string, attemptNo int32) error {
	if err := validateUUIDField("attempt_id", attemptID); err != nil {
		return err
	}
	return validateAttemptNo("attempt_no", attemptNo)
}

// TaskCreatedPayload audits Task creation.
type TaskCreatedPayload struct {
	BasePayload
	ToStatus    string `json:"to_status"`
	MaxAttempts int32  `json:"max_attempts"`
}

func (p TaskCreatedPayload) Kind() Kind { return KindTaskCreated }

func (p TaskCreatedPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	if p.ToStatus != string(task.StatusQueued) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusQueued, p.ToStatus)
	}
	return validateMaxAttempts("max_attempts", p.MaxAttempts)
}

// TaskLeasedPayload audits a successful Claim creating a new Attempt and Lease.
type TaskLeasedPayload struct {
	BasePayload
	AttemptID     string `json:"attempt_id"`
	AttemptNo     int32  `json:"attempt_no"`
	DaemonID      string `json:"daemon_id"`
	RequestID     string `json:"request_id"`
	FromStatus    string `json:"from_status"`
	ToStatus      string `json:"to_status"`
	AttemptStatus string `json:"attempt_status"`
}

func (p TaskLeasedPayload) Kind() Kind { return KindTaskLeased }

func (p TaskLeasedPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	if err := validateAttemptReference(p.AttemptID, p.AttemptNo); err != nil {
		return err
	}
	if err := validateRequired("daemon_id", p.DaemonID); err != nil {
		return err
	}
	if err := validateRequired("request_id", p.RequestID); err != nil {
		return err
	}
	if p.FromStatus != string(task.StatusQueued) {
		return fmt.Errorf("from_status must be %q, got %q", task.StatusQueued, p.FromStatus)
	}
	if p.ToStatus != string(task.StatusLeased) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusLeased, p.ToStatus)
	}
	if p.AttemptStatus != string(task.AttemptLeased) {
		return fmt.Errorf("attempt_status must be %q, got %q", task.AttemptLeased, p.AttemptStatus)
	}
	return nil
}

// TaskStartedPayload audits Start marking an Attempt running.
type TaskStartedPayload struct {
	BasePayload
	AttemptID     string `json:"attempt_id"`
	AttemptNo     int32  `json:"attempt_no"`
	DaemonID      string `json:"daemon_id"`
	FromStatus    string `json:"from_status"`
	ToStatus      string `json:"to_status"`
	AttemptStatus string `json:"attempt_status"`
}

func (p TaskStartedPayload) Kind() Kind { return KindTaskStarted }

func (p TaskStartedPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	if err := validateAttemptReference(p.AttemptID, p.AttemptNo); err != nil {
		return err
	}
	if err := validateRequired("daemon_id", p.DaemonID); err != nil {
		return err
	}
	if p.FromStatus != string(task.StatusLeased) {
		return fmt.Errorf("from_status must be %q, got %q", task.StatusLeased, p.FromStatus)
	}
	if p.ToStatus != string(task.StatusRunning) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusRunning, p.ToStatus)
	}
	if p.AttemptStatus != string(task.AttemptRunning) {
		return fmt.Errorf("attempt_status must be %q, got %q", task.AttemptRunning, p.AttemptStatus)
	}
	return nil
}

// TaskSucceededPayload audits a terminal succeeded Task.
type TaskSucceededPayload struct {
	BasePayload
	AttemptID              string `json:"attempt_id"`
	AttemptNo              int32  `json:"attempt_no"`
	DaemonID               string `json:"daemon_id,omitempty"`
	FromStatus             string `json:"from_status"`
	ToStatus               string `json:"to_status"`
	AttemptStatus          string `json:"attempt_status"`
	Outcome                string `json:"outcome"`
	ExitCode               *int32 `json:"exit_code,omitempty"`
	TerminationResult      string `json:"termination_result,omitempty"`
	TerminationConfirmed   bool   `json:"termination_confirmed"`
	ExecutionCleanupStatus string `json:"execution_cleanup_status"`
}

func (p TaskSucceededPayload) Kind() Kind { return KindTaskSucceeded }

func (p TaskSucceededPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	if err := validateAttemptReference(p.AttemptID, p.AttemptNo); err != nil {
		return err
	}
	if p.FromStatus != string(task.StatusLeased) && p.FromStatus != string(task.StatusRunning) {
		return fmt.Errorf("from_status must be leased or running, got %q", p.FromStatus)
	}
	if p.ToStatus != string(task.StatusSucceeded) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusSucceeded, p.ToStatus)
	}
	if p.AttemptStatus != string(task.AttemptSucceeded) {
		return fmt.Errorf("attempt_status must be %q, got %q", task.AttemptSucceeded, p.AttemptStatus)
	}
	if p.Outcome != string(task.OutcomeSucceeded) {
		return fmt.Errorf("outcome must be %q, got %q", task.OutcomeSucceeded, p.Outcome)
	}
	if err := validateOptionalTerminationResult("termination_result", p.TerminationResult); err != nil {
		return err
	}
	return validateCleanupStatus("execution_cleanup_status", p.ExecutionCleanupStatus)
}

// TaskFailedPayload audits a terminal failed Task (including kill_failed,
// cancel_unconfirmed and exhausted retries).
type TaskFailedPayload struct {
	BasePayload
	AttemptID              string `json:"attempt_id"`
	AttemptNo              int32  `json:"attempt_no"`
	MaxAttempts            int32  `json:"max_attempts"`
	DaemonID               string `json:"daemon_id,omitempty"`
	FromStatus             string `json:"from_status"`
	ToStatus               string `json:"to_status"`
	AttemptStatus          string `json:"attempt_status"`
	Outcome                string `json:"outcome,omitempty"`
	ErrorCode              string `json:"error_code"`
	ExitCode               *int32 `json:"exit_code,omitempty"`
	TerminationResult      string `json:"termination_result,omitempty"`
	TerminationConfirmed   bool   `json:"termination_confirmed"`
	ExecutionCleanupStatus string `json:"execution_cleanup_status"`
	RetryExhausted         bool   `json:"retry_exhausted,omitempty"`
}

func (p TaskFailedPayload) Kind() Kind { return KindTaskFailed }

func (p TaskFailedPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	if err := validateAttemptReference(p.AttemptID, p.AttemptNo); err != nil {
		return err
	}
	if err := validateMaxAttempts("max_attempts", p.MaxAttempts); err != nil {
		return err
	}
	switch p.FromStatus {
	case string(task.StatusLeased), string(task.StatusRunning), string(task.StatusCancelling):
	default:
		return fmt.Errorf("from_status must be leased, running or cancelling, got %q", p.FromStatus)
	}
	if p.ToStatus != string(task.StatusFailed) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusFailed, p.ToStatus)
	}
	if p.AttemptStatus != string(task.AttemptFailed) && p.AttemptStatus != string(task.AttemptLeaseExpired) {
		return fmt.Errorf("attempt_status must be failed or lease_expired, got %q", p.AttemptStatus)
	}
	if err := validateOptionalOutcome("outcome", p.Outcome); err != nil {
		return err
	}
	if err := validateRequired("error_code", p.ErrorCode); err != nil {
		return err
	}
	if err := validateOptionalTerminationResult("termination_result", p.TerminationResult); err != nil {
		return err
	}
	return validateCleanupStatus("execution_cleanup_status", p.ExecutionCleanupStatus)
}

// TaskCancelledPayload audits a terminal cancelled Task. attempt fields are
// present only when cancellation was confirmed on an active Attempt; direct
// cancellation of queued/retry_wait Tasks is task-level only.
type TaskCancelledPayload struct {
	BasePayload
	AttemptID              string `json:"attempt_id,omitempty"`
	AttemptNo              int32  `json:"attempt_no,omitempty"`
	DaemonID               string `json:"daemon_id,omitempty"`
	FromStatus             string `json:"from_status"`
	ToStatus               string `json:"to_status"`
	AttemptStatus          string `json:"attempt_status,omitempty"`
	Outcome                string `json:"outcome,omitempty"`
	TerminationResult      string `json:"termination_result,omitempty"`
	TerminationConfirmed   *bool  `json:"termination_confirmed,omitempty"`
	ExecutionCleanupStatus string `json:"execution_cleanup_status,omitempty"`
}

func (p TaskCancelledPayload) Kind() Kind { return KindTaskCancelled }

// Validate enforces two distinct cancelled shapes (design D1/D8):
//
//   - from_status queued/retry_wait: task-level direct cancellation with no
//     attempt, so every attempt/termination field must be absent;
//   - from_status cancelling: a confirmed cancellation of an active Attempt
//     with attempt_status cancelled, a terminating result of graceful/forced/
//     already_exited, termination_confirmed true and a matching cleanup status
//     (graceful/forced -> confirmed, already_exited -> not_required).
func (p TaskCancelledPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	switch p.FromStatus {
	case string(task.StatusQueued), string(task.StatusRetryWait), string(task.StatusCancelling):
	default:
		return fmt.Errorf("from_status must be queued, retry_wait or cancelling, got %q", p.FromStatus)
	}
	if p.ToStatus != string(task.StatusCancelled) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusCancelled, p.ToStatus)
	}

	if p.FromStatus != string(task.StatusCancelling) {
		// Task-level cancellation: no Attempt exists for this cancellation.
		if p.AttemptID != "" {
			return fmt.Errorf("attempt_id must be omitted when from_status is %q", p.FromStatus)
		}
		if p.AttemptNo != 0 {
			return fmt.Errorf("attempt_no must be omitted when attempt_id is absent")
		}
		if p.AttemptStatus != "" {
			return fmt.Errorf("attempt_status must be omitted when attempt_id is absent")
		}
		if p.DaemonID != "" {
			return fmt.Errorf("daemon_id must be omitted when from_status is %q", p.FromStatus)
		}
		if p.Outcome != "" {
			return fmt.Errorf("outcome must be omitted when from_status is %q", p.FromStatus)
		}
		if p.TerminationResult != "" {
			return fmt.Errorf("termination_result must be omitted when from_status is %q", p.FromStatus)
		}
		if p.TerminationConfirmed != nil {
			return fmt.Errorf("termination_confirmed must be omitted when from_status is %q", p.FromStatus)
		}
		if p.ExecutionCleanupStatus != "" {
			return fmt.Errorf("execution_cleanup_status must be omitted when from_status is %q", p.FromStatus)
		}
		return nil
	}

	// Confirmed cancellation on an active Attempt (from_status=cancelling).
	if err := validateAttemptReference(p.AttemptID, p.AttemptNo); err != nil {
		return err
	}
	if err := validateAttemptStatus("attempt_status", p.AttemptStatus); err != nil {
		return err
	}
	if p.AttemptStatus != string(task.AttemptCancelled) {
		return fmt.Errorf("attempt_status must be %q, got %q", task.AttemptCancelled, p.AttemptStatus)
	}
	// outcome records the originally reported outcome even when cancellation
	// intent overrides it (e.g. succeeded reported on a cancelling task), so
	// only its enum validity is required.
	if err := validateOptionalOutcome("outcome", p.Outcome); err != nil {
		return err
	}
	// Cleanup syntax is checked before the cross-field requirements so a bad
	// enum value is always reported as such.
	if p.ExecutionCleanupStatus != "" {
		if err := validateCleanupStatus("execution_cleanup_status", p.ExecutionCleanupStatus); err != nil {
			return err
		}
	}
	if err := validateOptionalTerminationResult("termination_result", p.TerminationResult); err != nil {
		return err
	}
	switch task.TerminationResult(p.TerminationResult) {
	case task.TerminationGraceful, task.TerminationForced, task.TerminationAlreadyExited:
	case "":
		return fmt.Errorf("termination_result is required when from_status is %q", task.StatusCancelling)
	default:
		return fmt.Errorf("termination_result %q cannot confirm a cancelled task; must be graceful, forced or already_exited", p.TerminationResult)
	}
	if p.TerminationConfirmed == nil {
		return fmt.Errorf("termination_confirmed is required when from_status is %q", task.StatusCancelling)
	}
	if !*p.TerminationConfirmed {
		return fmt.Errorf("termination_confirmed must be true for a confirmed cancellation")
	}
	if p.ExecutionCleanupStatus == "" {
		return fmt.Errorf("execution_cleanup_status is required when from_status is %q", task.StatusCancelling)
	}
	wantCleanup := task.CleanupConfirmed
	if task.TerminationResult(p.TerminationResult) == task.TerminationAlreadyExited {
		wantCleanup = task.CleanupNotRequired
	}
	if task.CleanupStatus(p.ExecutionCleanupStatus) != wantCleanup {
		return fmt.Errorf("execution_cleanup_status must be %q for termination_result %q, got %q", wantCleanup, p.TerminationResult, p.ExecutionCleanupStatus)
	}
	return nil
}

// TaskCancelRequestedPayload audits cancellation intent recorded on an active
// Task (leased/running -> cancelling).
type TaskCancelRequestedPayload struct {
	BasePayload
	AttemptID     string `json:"attempt_id"`
	AttemptNo     int32  `json:"attempt_no"`
	DaemonID      string `json:"daemon_id,omitempty"`
	FromStatus    string `json:"from_status"`
	ToStatus      string `json:"to_status"`
	AttemptStatus string `json:"attempt_status"`
}

func (p TaskCancelRequestedPayload) Kind() Kind { return KindTaskCancelRequested }

func (p TaskCancelRequestedPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	if err := validateAttemptReference(p.AttemptID, p.AttemptNo); err != nil {
		return err
	}
	if p.FromStatus != string(task.StatusLeased) && p.FromStatus != string(task.StatusRunning) {
		return fmt.Errorf("from_status must be leased or running, got %q", p.FromStatus)
	}
	if p.ToStatus != string(task.StatusCancelling) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusCancelling, p.ToStatus)
	}
	if p.AttemptStatus != string(task.AttemptLeased) && p.AttemptStatus != string(task.AttemptRunning) {
		return fmt.Errorf("attempt_status must be leased or running, got %q", p.AttemptStatus)
	}
	return nil
}

// TaskRetryScheduledPayload audits a failed Attempt that moves the Task to
// retry_wait with computed backoff.
type TaskRetryScheduledPayload struct {
	BasePayload
	AttemptID              string    `json:"attempt_id"`
	AttemptNo              int32     `json:"attempt_no"`
	MaxAttempts            int32     `json:"max_attempts"`
	DaemonID               string    `json:"daemon_id,omitempty"`
	FromStatus             string    `json:"from_status"`
	ToStatus               string    `json:"to_status"`
	AttemptStatus          string    `json:"attempt_status"`
	Outcome                string    `json:"outcome,omitempty"`
	ErrorCode              string    `json:"error_code"`
	ExitCode               *int32    `json:"exit_code,omitempty"`
	TerminationResult      string    `json:"termination_result,omitempty"`
	TerminationConfirmed   bool      `json:"termination_confirmed"`
	ExecutionCleanupStatus string    `json:"execution_cleanup_status"`
	BaseDelayMs            int64     `json:"base_delay_ms"`
	JitterMs               int64     `json:"jitter_ms"`
	NextRunAt              time.Time `json:"next_run_at"`
	RetryExhausted         bool      `json:"retry_exhausted,omitempty"`
}

func (p TaskRetryScheduledPayload) Kind() Kind { return KindTaskRetryScheduled }

func (p TaskRetryScheduledPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	if err := validateAttemptReference(p.AttemptID, p.AttemptNo); err != nil {
		return err
	}
	if err := validateMaxAttempts("max_attempts", p.MaxAttempts); err != nil {
		return err
	}
	if p.AttemptNo >= p.MaxAttempts {
		return fmt.Errorf("attempt_no %d must be less than max_attempts %d for a scheduled retry", p.AttemptNo, p.MaxAttempts)
	}
	if p.FromStatus != string(task.StatusLeased) && p.FromStatus != string(task.StatusRunning) {
		return fmt.Errorf("from_status must be leased or running, got %q", p.FromStatus)
	}
	if p.ToStatus != string(task.StatusRetryWait) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusRetryWait, p.ToStatus)
	}
	if p.AttemptStatus != string(task.AttemptFailed) && p.AttemptStatus != string(task.AttemptLeaseExpired) {
		return fmt.Errorf("attempt_status must be failed or lease_expired, got %q", p.AttemptStatus)
	}
	if err := validateOptionalOutcome("outcome", p.Outcome); err != nil {
		return err
	}
	if err := validateRequired("error_code", p.ErrorCode); err != nil {
		return err
	}
	if err := validateOptionalTerminationResult("termination_result", p.TerminationResult); err != nil {
		return err
	}
	if err := validateCleanupStatus("execution_cleanup_status", p.ExecutionCleanupStatus); err != nil {
		return err
	}
	if p.BaseDelayMs <= 0 {
		return fmt.Errorf("base_delay_ms must be > 0, got %d", p.BaseDelayMs)
	}
	if p.NextRunAt.IsZero() {
		return fmt.Errorf("next_run_at is required")
	}
	// jitter_ms is intentionally signed (u in [-0.2, +0.2]).
	if p.RetryExhausted {
		return fmt.Errorf("retry_exhausted must be false when a retry is scheduled")
	}
	return nil
}

// TaskRequeuedPayload audits the Reconciler promoting a retry_wait Task back
// to queued.
type TaskRequeuedPayload struct {
	BasePayload
	FromStatus string `json:"from_status"`
	ToStatus   string `json:"to_status"`
}

func (p TaskRequeuedPayload) Kind() Kind { return KindTaskRequeued }

func (p TaskRequeuedPayload) Validate() error {
	if err := validateBase(p.BasePayload); err != nil {
		return err
	}
	if p.FromStatus != string(task.StatusRetryWait) {
		return fmt.Errorf("from_status must be %q, got %q", task.StatusRetryWait, p.FromStatus)
	}
	if p.ToStatus != string(task.StatusQueued) {
		return fmt.Errorf("to_status must be %q, got %q", task.StatusQueued, p.ToStatus)
	}
	return nil
}

// payloadTypes maps every kind to its fixed payload struct type.
var payloadTypes = map[Kind]reflect.Type{
	KindTaskCreated:         reflect.TypeOf(TaskCreatedPayload{}),
	KindTaskLeased:          reflect.TypeOf(TaskLeasedPayload{}),
	KindTaskStarted:         reflect.TypeOf(TaskStartedPayload{}),
	KindTaskSucceeded:       reflect.TypeOf(TaskSucceededPayload{}),
	KindTaskFailed:          reflect.TypeOf(TaskFailedPayload{}),
	KindTaskCancelled:       reflect.TypeOf(TaskCancelledPayload{}),
	KindTaskCancelRequested: reflect.TypeOf(TaskCancelRequestedPayload{}),
	KindTaskRetryScheduled:  reflect.TypeOf(TaskRetryScheduledPayload{}),
	KindTaskRequeued:        reflect.TypeOf(TaskRequeuedPayload{}),
}

var (
	allowedKeysByKind = buildAllowedKeys()
	whitelistedKeys   = buildWhitelistedKeys()
)

func buildAllowedKeys() map[Kind][]string {
	out := make(map[Kind][]string, len(payloadTypes))
	for kind, t := range payloadTypes {
		out[kind] = sortedJSONKeys(t)
	}
	return out
}

func buildWhitelistedKeys() []string {
	set := map[string]struct{}{}
	for _, keys := range allowedKeysByKind {
		for _, key := range keys {
			set[key] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for key := range set {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// sortedJSONKeys derives the JSON field names of a payload struct (including
// promoted fields of embedded structs) in sorted order.
func sortedJSONKeys(t reflect.Type) []string {
	var keys []string
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() && !f.Anonymous {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				keys = append(keys, sortedJSONKeys(ft)...)
				continue
			}
		}
		if name == "" {
			name = f.Name
		}
		keys = append(keys, name)
	}
	sort.Strings(keys)
	return keys
}

// AllowedKeys returns the fixed JSON payload keys allowed for kind.
func AllowedKeys(kind Kind) ([]string, error) {
	keys, ok := allowedKeysByKind[kind]
	if !ok {
		return nil, fmt.Errorf("events: unknown kind %q", kind)
	}
	return slices.Clone(keys), nil
}

// WhitelistedKeys returns the union of every kind's allowed payload keys
// (design D13 field whitelist).
func WhitelistedKeys() []string {
	return slices.Clone(whitelistedKeys)
}

// IsWhitelistedKey reports whether key appears in the global payload
// whitelist.
func IsWhitelistedKey(key string) bool {
	return slices.Contains(whitelistedKeys, key)
}

// Marshal validates payload for kind and serializes it to canonical JSON bytes
// suitable for events.payload. It enforces:
//
//   - payload is the fixed concrete payload struct for kind (or a non-nil
//     pointer to it); custom Payload implementations are rejected even when
//     their Kind/Validate methods agree with kind;
//   - payload.Kind() equals kind, kind is known, payload.Validate() passes;
//   - the encoded JSON object carries only keys in AllowedKeys(kind) — even a
//     custom MarshalJSON cannot smuggle forbidden fields such as instruction,
//     token, Authorization, secrets, env or raw output — and every value is a
//     scalar (no nested objects/arrays);
//   - schema_version is SchemaVersion and task_id/timestamp are well-formed.
func Marshal(kind Kind, payload Payload) ([]byte, error) {
	if payload == nil {
		return nil, fmt.Errorf("events: nil payload for kind %q", kind)
	}
	if !kind.Valid() {
		return nil, fmt.Errorf("events: unknown kind %q", kind)
	}
	expected := payloadTypes[kind]
	got := reflect.TypeOf(payload)
	if got != expected {
		if got != reflect.PointerTo(expected) {
			return nil, fmt.Errorf("events: %s payload must be concrete %s, got %T", kind, expected, payload)
		}
		if reflect.ValueOf(payload).IsNil() {
			return nil, fmt.Errorf("events: %s payload must be concrete %s, got nil pointer", kind, expected)
		}
	}
	if payload.Kind() != kind {
		return nil, fmt.Errorf("events: payload kind %q does not match %q", payload.Kind(), kind)
	}
	if err := payload.Validate(); err != nil {
		return nil, fmt.Errorf("events: invalid %s payload: %w", kind, err)
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("events: marshal %s payload: %w", kind, err)
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("events: %s payload must encode a JSON object", kind)
	}
	allowed := allowedKeysByKind[kind]
	for key, raw := range obj {
		if !slices.Contains(allowed, key) {
			return nil, fmt.Errorf("events: %s payload contains non-whitelisted key %q", kind, key)
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
			return nil, fmt.Errorf("events: %s payload key %q must be a scalar value, got nested object/array", kind, key)
		}
	}

	// Defense in depth for custom Payload implementations whose Validate may
	// be incomplete: enforce the common envelope fields generically.
	var common struct {
		SchemaVersion int        `json:"schema_version"`
		TaskID        string     `json:"task_id"`
		Timestamp     *time.Time `json:"timestamp"`
	}
	if err := json.Unmarshal(data, &common); err != nil {
		return nil, fmt.Errorf("events: decode %s payload envelope: %w", kind, err)
	}
	if common.SchemaVersion != SchemaVersion {
		return nil, fmt.Errorf("events: %s payload schema_version must be %d, got %d", kind, SchemaVersion, common.SchemaVersion)
	}
	if err := validateUUIDField("task_id", common.TaskID); err != nil {
		return nil, fmt.Errorf("events: %s payload: %w", kind, err)
	}
	if common.Timestamp == nil || common.Timestamp.IsZero() {
		return nil, fmt.Errorf("events: %s payload timestamp is required", kind)
	}
	return data, nil
}
