package events_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
)

var forbiddenKeys = []string{
	"instruction", "instruction_sha256", "token", "lease_token", "lease_token_hash",
	"token_hash", "authorization", "secret", "env", "environment", "output",
	"stdout", "stderr", "argv", "command", "payload",
}

func samplePayloads(taskID, attemptID uuid.UUID, now time.Time) []struct {
	kind    events.Kind
	payload events.Payload
} {
	base := events.NewBasePayload(taskID, now)
	exitZero := int32(0)
	confirmed := true
	attempt := attemptID.String()
	return []struct {
		kind    events.Kind
		payload events.Payload
	}{
		{
			events.KindTaskCreated,
			events.TaskCreatedPayload{BasePayload: base, ToStatus: "queued", MaxAttempts: 3},
		},
		{
			events.KindTaskLeased,
			events.TaskLeasedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
				FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
			},
		},
		{
			events.KindTaskStarted,
			events.TaskStartedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1",
				FromStatus: "leased", ToStatus: "running", AttemptStatus: "running",
			},
		},
		{
			events.KindTaskSucceeded,
			events.TaskSucceededPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1",
				FromStatus: "running", ToStatus: "succeeded", AttemptStatus: "succeeded",
				Outcome: "succeeded", ExitCode: &exitZero, TerminationConfirmed: true,
				ExecutionCleanupStatus: "not_required",
			},
		},
		{
			events.KindTaskFailed,
			events.TaskFailedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 3, MaxAttempts: 3, DaemonID: "daemon-1",
				FromStatus: "cancelling", ToStatus: "failed", AttemptStatus: "failed",
				Outcome: "failed", ErrorCode: "kill_failed", TerminationResult: "kill_failed",
				TerminationConfirmed: false, ExecutionCleanupStatus: "failed", RetryExhausted: true,
			},
		},
		{
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1",
				FromStatus: "cancelling", ToStatus: "cancelled", AttemptStatus: "cancelled",
				Outcome: "cancelled", TerminationResult: "graceful", TerminationConfirmed: &confirmed,
				ExecutionCleanupStatus: "confirmed",
			},
		},
		{
			// Direct cancellation of a queued Task is task-level only.
			events.KindTaskCancelled,
			events.TaskCancelledPayload{BasePayload: base, FromStatus: "queued", ToStatus: "cancelled"},
		},
		{
			// Cancellation confirmed after the process had already exited.
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1",
				FromStatus: "cancelling", ToStatus: "cancelled", AttemptStatus: "cancelled",
				Outcome: "cancelled", TerminationResult: "already_exited", TerminationConfirmed: &confirmed,
				ExecutionCleanupStatus: "not_required",
			},
		},
		{
			events.KindTaskCancelRequested,
			events.TaskCancelRequestedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1",
				FromStatus: "running", ToStatus: "cancelling", AttemptStatus: "running",
			},
		},
		{
			events.KindTaskRetryScheduled,
			events.TaskRetryScheduledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3, DaemonID: "daemon-1",
				FromStatus: "running", ToStatus: "retry_wait", AttemptStatus: "failed",
				Outcome: "failed", ErrorCode: "timeout", TerminationConfirmed: false,
				ExecutionCleanupStatus: "not_required", BaseDelayMs: 30000, JitterMs: -6000,
				NextRunAt: now.Add(24 * time.Second),
			},
		},
		{
			events.KindTaskRequeued,
			events.TaskRequeuedPayload{BasePayload: base, FromStatus: "retry_wait", ToStatus: "queued"},
		},
	}
}

func TestKindValidityAndAttemptRequirement(t *testing.T) {
	t.Parallel()

	want := map[events.Kind]events.AttemptRequirement{
		events.KindTaskCreated:         events.AttemptForbidden,
		events.KindTaskLeased:          events.AttemptRequired,
		events.KindTaskStarted:         events.AttemptRequired,
		events.KindTaskSucceeded:       events.AttemptRequired,
		events.KindTaskFailed:          events.AttemptRequired,
		events.KindTaskCancelled:       events.AttemptOptional,
		events.KindTaskCancelRequested: events.AttemptRequired,
		events.KindTaskRetryScheduled:  events.AttemptRequired,
		events.KindTaskRequeued:        events.AttemptForbidden,
	}
	if len(events.AllKinds()) != len(want) {
		t.Fatalf("AllKinds() = %v, want %d kinds", events.AllKinds(), len(want))
	}
	seen := map[events.Kind]bool{}
	for _, kind := range events.AllKinds() {
		if seen[kind] {
			t.Errorf("duplicate kind %q", kind)
		}
		seen[kind] = true
		expected, ok := want[kind]
		if !ok {
			t.Fatalf("unexpected kind %q", kind)
		}
		if !kind.Valid() {
			t.Errorf("%s.Valid() = false", kind)
		}
		got, err := kind.AttemptRequirement()
		if err != nil || got != expected {
			t.Errorf("%s.AttemptRequirement() = %v, %v; want %v, nil", kind, got, err, expected)
		}
	}
	for kind := range want {
		if !seen[kind] {
			t.Errorf("AllKinds() missing %q", kind)
		}
	}
	if events.Kind("task.bogus").Valid() {
		t.Error("unknown kind must be invalid")
	}
	if _, err := events.Kind("task.bogus").AttemptRequirement(); err == nil {
		t.Error("unknown kind AttemptRequirement error = nil")
	}
}

func TestGlobalWhitelist(t *testing.T) {
	t.Parallel()

	expected := []string{
		"attempt_id", "attempt_no", "attempt_status", "base_delay_ms", "daemon_id",
		"error_code", "execution_cleanup_status", "exit_code", "from_status", "jitter_ms",
		"max_attempts", "next_run_at", "outcome", "request_id", "retry_exhausted",
		"schema_version", "task_id", "termination_confirmed", "termination_result",
		"timestamp", "to_status",
	}
	got := events.WhitelistedKeys()
	if !slices.Equal(got, expected) {
		t.Fatalf("WhitelistedKeys() = %v\nwant %v", got, expected)
	}
	for _, key := range forbiddenKeys {
		if events.IsWhitelistedKey(key) {
			t.Errorf("forbidden key %q is whitelisted", key)
		}
	}
	for _, kind := range events.AllKinds() {
		keys, err := events.AllowedKeys(kind)
		if err != nil {
			t.Fatalf("AllowedKeys(%s): %v", kind, err)
		}
		for _, key := range keys {
			if !slices.Contains(expected, key) {
				t.Errorf("AllowedKeys(%s) key %q is not in the global whitelist", kind, key)
			}
			if slices.Contains(forbiddenKeys, key) {
				t.Errorf("AllowedKeys(%s) contains forbidden key %q", kind, key)
			}
		}
	}
	if _, err := events.AllowedKeys("task.bogus"); err == nil {
		t.Error("AllowedKeys(unknown) error = nil")
	}
}

func TestMarshalWhitelistPerKind(t *testing.T) {
	t.Parallel()

	taskID := uuid.New()
	attemptID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	covered := map[events.Kind]bool{}
	validAttempts := 0
	for _, sample := range samplePayloads(taskID, attemptID, now) {
		if sample.payload.Kind() != sample.kind {
			t.Fatalf("sample payload Kind() = %s, want %s", sample.payload.Kind(), sample.kind)
		}
		data, err := events.Marshal(sample.kind, sample.payload)
		if err != nil {
			t.Errorf("Marshal(%s) error = %v", sample.kind, err)
			continue
		}
		covered[sample.kind] = true
		validAttempts++

		var obj map[string]json.RawMessage
		if err := json.Unmarshal(data, &obj); err != nil {
			t.Errorf("Marshal(%s) produced invalid JSON: %v", sample.kind, err)
			continue
		}
		allowed, err := events.AllowedKeys(sample.kind)
		if err != nil {
			t.Fatalf("AllowedKeys(%s): %v", sample.kind, err)
		}
		for key := range obj {
			if !slices.Contains(allowed, key) {
				t.Errorf("Marshal(%s) key %q is not in per-kind whitelist %v", sample.kind, key, allowed)
			}
			if slices.Contains(forbiddenKeys, key) {
				t.Errorf("Marshal(%s) emitted forbidden key %q", sample.kind, key)
			}
		}
		for _, required := range []string{"schema_version", "task_id", "timestamp", "to_status"} {
			if _, ok := obj[required]; !ok {
				t.Errorf("Marshal(%s) missing required key %q", sample.kind, required)
			}
		}
		var schema int
		if err := json.Unmarshal(obj["schema_version"], &schema); err != nil || schema != events.SchemaVersion {
			t.Errorf("Marshal(%s) schema_version = %s, err=%v", sample.kind, obj["schema_version"], err)
		}
		var gotTaskID string
		if err := json.Unmarshal(obj["task_id"], &gotTaskID); err != nil || gotTaskID != taskID.String() {
			t.Errorf("Marshal(%s) task_id = %q, err=%v", sample.kind, gotTaskID, err)
		}
	}
	for _, kind := range events.AllKinds() {
		if !covered[kind] {
			t.Errorf("kind %s has no covered valid sample", kind)
		}
	}
	if validAttempts < len(events.AllKinds()) {
		t.Fatalf("valid Marshal samples = %d", validAttempts)
	}
}

func TestMarshalSignedJitterAndRetryFields(t *testing.T) {
	t.Parallel()

	taskID := uuid.New()
	attemptID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	data, err := events.Marshal(events.KindTaskRetryScheduled, events.TaskRetryScheduledPayload{
		BasePayload: events.NewBasePayload(taskID, now),
		AttemptID:   attemptID.String(), AttemptNo: 1, MaxAttempts: 3,
		FromStatus: "running", ToStatus: "retry_wait", AttemptStatus: "failed",
		Outcome: "failed", ErrorCode: "timeout", ExecutionCleanupStatus: "not_required",
		BaseDelayMs: 30000, JitterMs: -6000, NextRunAt: now.Add(24 * time.Second),
	})
	if err != nil {
		t.Fatalf("Marshal retry scheduled: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		t.Fatalf("decode retry payload: %v", err)
	}
	if got := obj["jitter_ms"]; got != float64(-6000) {
		t.Errorf("jitter_ms = %v, want -6000", got)
	}
	if got := obj["base_delay_ms"]; got != float64(30000) {
		t.Errorf("base_delay_ms = %v, want 30000", got)
	}
	if got := obj["next_run_at"]; got != now.Add(24*time.Second).Format(time.RFC3339Nano) {
		t.Errorf("next_run_at = %v, want RFC3339 timestamp", got)
	}
	if got := obj["timestamp"]; got != now.Format(time.RFC3339Nano) {
		t.Errorf("timestamp = %v, want %s", got, now.Format(time.RFC3339Nano))
	}
	// Optional keys omitted when empty, present when set.
	if _, ok := obj["termination_result"]; ok {
		t.Error("termination_result should be omitted when empty")
	}
	if _, ok := obj["exit_code"]; ok {
		t.Error("exit_code should be omitted when nil")
	}
}

type instructionSmuggler struct {
	events.BasePayload
	ToStatus    string `json:"to_status"`
	MaxAttempts int32  `json:"max_attempts"`
	Instruction string `json:"instruction"`
}

func (instructionSmuggler) Kind() events.Kind { return events.KindTaskCreated }
func (instructionSmuggler) Validate() error   { return nil }

func TestMarshalRejectsCustomPayloadSmuggling(t *testing.T) {
	t.Parallel()

	taskID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	// Even if a custom payload lies about validation, Marshal rejects it
	// because only the fixed concrete payload struct for kind is accepted.
	smuggler := instructionSmuggler{
		BasePayload: events.NewBasePayload(taskID, now),
		ToStatus:    "queued",
		MaxAttempts: 3,
		Instruction: "rm -rf /; export API_TOKEN=secret",
	}
	if _, err := events.Marshal(events.KindTaskCreated, smuggler); err == nil {
		t.Fatal("Marshal accepted custom payload with instruction key")
	} else if !strings.Contains(err.Error(), "concrete") {
		t.Fatalf("error = %q, want mention of concrete payload requirement", err)
	}
}

type lyingEnvelopePayload struct {
	SchemaVersion int       `json:"schema_version"`
	TaskID        string    `json:"task_id"`
	Timestamp     time.Time `json:"timestamp"`
	ToStatus      string    `json:"to_status"`
	MaxAttempts   int32     `json:"max_attempts"`
}

func (lyingEnvelopePayload) Kind() events.Kind { return events.KindTaskCreated }
func (lyingEnvelopePayload) Validate() error   { return nil }

func TestMarshalRejectsNonConcretePayloadTypes(t *testing.T) {
	t.Parallel()

	taskID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	// A custom payload that mimics the allowed keys and a valid envelope is
	// still rejected: only the registered concrete payload type is accepted.
	mimic := lyingEnvelopePayload{
		SchemaVersion: events.SchemaVersion,
		TaskID:        taskID.String(),
		Timestamp:     now,
		ToStatus:      "queued",
		MaxAttempts:   3,
	}
	if _, err := events.Marshal(events.KindTaskCreated, mimic); err == nil {
		t.Fatal("Marshal accepted custom payload type")
	} else if !strings.Contains(err.Error(), "concrete") {
		t.Fatalf("error = %q, want mention of concrete payload requirement", err)
	}

	// Pointer to the registered concrete type is accepted.
	created := events.TaskCreatedPayload{
		BasePayload: events.NewBasePayload(taskID, now), ToStatus: "queued", MaxAttempts: 3,
	}
	if _, err := events.Marshal(events.KindTaskCreated, &created); err != nil {
		t.Fatalf("Marshal(concrete pointer) error = %v", err)
	}

	// Typed nil pointer is rejected without dereferencing.
	var nilCreated *events.TaskCreatedPayload
	if _, err := events.Marshal(events.KindTaskCreated, nilCreated); err == nil {
		t.Fatal("Marshal accepted typed nil concrete pointer")
	}
}

func TestMarshalKindAndNilErrors(t *testing.T) {
	t.Parallel()

	taskID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	created := events.TaskCreatedPayload{
		BasePayload: events.NewBasePayload(taskID, now), ToStatus: "queued", MaxAttempts: 3,
	}
	if _, err := events.Marshal(events.KindTaskCreated, nil); err == nil {
		t.Error("Marshal(nil payload) error = nil")
	}
	if _, err := events.Marshal("task.bogus", created); err == nil {
		t.Error("Marshal(unknown kind) error = nil")
	}
	if _, err := events.Marshal(events.KindTaskLeased, created); err == nil {
		t.Error("Marshal(mismatched payload kind) error = nil")
	}
}

func TestPayloadValidationRejectsInvalidFields(t *testing.T) {
	t.Parallel()

	taskID := uuid.New()
	attemptID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	base := events.NewBasePayload(taskID, now)
	attempt := attemptID.String()
	confirmed := true
	unconfirmed := false

	cases := []struct {
		name    string
		kind    events.Kind
		payload events.Payload
		want    string
	}{
		{
			"created zero schema",
			events.KindTaskCreated,
			events.TaskCreatedPayload{
				BasePayload: events.BasePayload{TaskID: taskID.String(), Timestamp: now},
				ToStatus:    "queued", MaxAttempts: 3,
			},
			"schema_version",
		},
		{
			"created bad task id",
			events.KindTaskCreated,
			events.TaskCreatedPayload{
				BasePayload: events.BasePayload{SchemaVersion: 1, TaskID: "bogus", Timestamp: now},
				ToStatus:    "queued", MaxAttempts: 3,
			},
			"task_id",
		},
		{
			"created zero timestamp",
			events.KindTaskCreated,
			events.TaskCreatedPayload{
				BasePayload: events.BasePayload{SchemaVersion: 1, TaskID: taskID.String()},
				ToStatus:    "queued", MaxAttempts: 3,
			},
			"timestamp",
		},
		{
			"created wrong to_status",
			events.KindTaskCreated,
			events.TaskCreatedPayload{BasePayload: base, ToStatus: "leased", MaxAttempts: 3},
			"to_status",
		},
		{
			"created zero max_attempts",
			events.KindTaskCreated,
			events.TaskCreatedPayload{BasePayload: base, ToStatus: "queued", MaxAttempts: 0},
			"max_attempts",
		},
		{
			"created max_attempts too high",
			events.KindTaskCreated,
			events.TaskCreatedPayload{BasePayload: base, ToStatus: "queued", MaxAttempts: 11},
			"max_attempts",
		},
		{
			"leased missing request_id",
			events.KindTaskLeased,
			events.TaskLeasedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1",
				FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
			},
			"request_id",
		},
		{
			"leased bad attempt_id",
			events.KindTaskLeased,
			events.TaskLeasedPayload{
				BasePayload: base, AttemptID: "bogus", AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
				FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
			},
			"attempt_id",
		},
		{
			"leased zero attempt_no",
			events.KindTaskLeased,
			events.TaskLeasedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 0, DaemonID: "daemon-1", RequestID: "req-1",
				FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
			},
			"attempt_no",
		},
		{
			"leased missing daemon_id",
			events.KindTaskLeased,
			events.TaskLeasedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, RequestID: "req-1",
				FromStatus: "queued", ToStatus: "leased", AttemptStatus: "leased",
			},
			"daemon_id",
		},
		{
			"leased wrong from_status",
			events.KindTaskLeased,
			events.TaskLeasedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
				FromStatus: "retry_wait", ToStatus: "leased", AttemptStatus: "leased",
			},
			"from_status",
		},
		{
			"leased wrong to_status",
			events.KindTaskLeased,
			events.TaskLeasedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
				FromStatus: "queued", ToStatus: "running", AttemptStatus: "leased",
			},
			"to_status",
		},
		{
			"leased wrong attempt_status",
			events.KindTaskLeased,
			events.TaskLeasedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1", RequestID: "req-1",
				FromStatus: "queued", ToStatus: "leased", AttemptStatus: "running",
			},
			"attempt_status",
		},
		{
			"started wrong from_status",
			events.KindTaskStarted,
			events.TaskStartedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, DaemonID: "daemon-1",
				FromStatus: "queued", ToStatus: "running", AttemptStatus: "running",
			},
			"from_status",
		},
		{
			"succeeded wrong outcome",
			events.KindTaskSucceeded,
			events.TaskSucceededPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1,
				FromStatus: "running", ToStatus: "succeeded", AttemptStatus: "succeeded",
				Outcome: "failed", ExecutionCleanupStatus: "not_required",
			},
			"outcome",
		},
		{
			"succeeded invalid cleanup",
			events.KindTaskSucceeded,
			events.TaskSucceededPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1,
				FromStatus: "running", ToStatus: "succeeded", AttemptStatus: "succeeded",
				Outcome: "succeeded", ExecutionCleanupStatus: "done",
			},
			"execution_cleanup_status",
		},
		{
			"succeeded invalid termination result",
			events.KindTaskSucceeded,
			events.TaskSucceededPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1,
				FromStatus: "running", ToStatus: "succeeded", AttemptStatus: "succeeded",
				Outcome: "succeeded", TerminationResult: "bogus", ExecutionCleanupStatus: "not_required",
			},
			"termination_result",
		},
		{
			"failed empty error_code",
			events.KindTaskFailed,
			events.TaskFailedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3,
				FromStatus: "running", ToStatus: "failed", AttemptStatus: "failed",
				ExecutionCleanupStatus: "unknown",
			},
			"error_code",
		},
		{
			"failed bad attempt_status",
			events.KindTaskFailed,
			events.TaskFailedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3,
				FromStatus: "running", ToStatus: "failed", AttemptStatus: "succeeded",
				ErrorCode: "x", ExecutionCleanupStatus: "unknown",
			},
			"attempt_status",
		},
		{
			"failed wrong from_status",
			events.KindTaskFailed,
			events.TaskFailedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3,
				FromStatus: "queued", ToStatus: "failed", AttemptStatus: "failed",
				ErrorCode: "x", ExecutionCleanupStatus: "unknown",
			},
			"from_status",
		},
		{
			"failed invalid outcome",
			events.KindTaskFailed,
			events.TaskFailedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3,
				FromStatus: "running", ToStatus: "failed", AttemptStatus: "failed",
				Outcome: "bogus", ErrorCode: "x", ExecutionCleanupStatus: "unknown",
			},
			"outcome",
		},
		{
			"cancelled attempt_no without attempt_id",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptNo: 1, FromStatus: "queued", ToStatus: "cancelled",
			},
			"attempt_no",
		},
		{
			"cancelled attempt_id without attempt_status",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, FromStatus: "cancelling", ToStatus: "cancelled",
			},
			"attempt_status",
		},
		{
			"cancelled wrong from_status",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{BasePayload: base, FromStatus: "leased", ToStatus: "cancelled"},
			"from_status",
		},
		{
			"cancelled bad cleanup",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, FromStatus: "cancelling", ToStatus: "cancelled",
				AttemptStatus: "cancelled", ExecutionCleanupStatus: "done",
			},
			"execution_cleanup_status",
		},
		{
			"cancelled queued with attempt_id",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, FromStatus: "queued", ToStatus: "cancelled",
			},
			"attempt_id",
		},
		{
			"cancelled retry_wait with daemon_id",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, DaemonID: "daemon-1", FromStatus: "retry_wait", ToStatus: "cancelled",
			},
			"daemon_id",
		},
		{
			"cancelled queued with outcome",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, Outcome: "cancelled", FromStatus: "queued", ToStatus: "cancelled",
			},
			"outcome",
		},
		{
			"cancelled queued with termination_result",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, TerminationResult: "graceful", FromStatus: "queued", ToStatus: "cancelled",
			},
			"termination_result",
		},
		{
			"cancelled queued with termination_confirmed",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, TerminationConfirmed: &confirmed, FromStatus: "queued", ToStatus: "cancelled",
			},
			"termination_confirmed",
		},
		{
			"cancelled queued with cleanup",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, ExecutionCleanupStatus: "confirmed", FromStatus: "queued", ToStatus: "cancelled",
			},
			"execution_cleanup_status",
		},
		{
			"cancelled cancelling missing attempt_id",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptStatus: "cancelled", FromStatus: "cancelling", ToStatus: "cancelled",
			},
			"attempt_id",
		},
		{
			"cancelled cancelling attempt_status not cancelled",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "failed",
				FromStatus: "cancelling", ToStatus: "cancelled",
			},
			"attempt_status",
		},
		{
			"cancelled cancelling missing termination_result",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "cancelled",
				FromStatus: "cancelling", ToStatus: "cancelled",
				ExecutionCleanupStatus: "confirmed", TerminationConfirmed: &confirmed,
			},
			"termination_result",
		},
		{
			"cancelled cancelling kill_failed termination",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "cancelled",
				FromStatus: "cancelling", ToStatus: "cancelled",
				TerminationResult: "kill_failed", TerminationConfirmed: &confirmed,
				ExecutionCleanupStatus: "confirmed",
			},
			"termination_result",
		},
		{
			"cancelled cancelling missing termination_confirmed",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "cancelled",
				FromStatus: "cancelling", ToStatus: "cancelled",
				TerminationResult: "graceful", ExecutionCleanupStatus: "confirmed",
			},
			"termination_confirmed",
		},
		{
			"cancelled cancelling termination not confirmed",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "cancelled",
				FromStatus: "cancelling", ToStatus: "cancelled",
				TerminationResult: "graceful", TerminationConfirmed: &unconfirmed,
				ExecutionCleanupStatus: "confirmed",
			},
			"termination_confirmed",
		},
		{
			"cancelled cancelling missing cleanup",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "cancelled",
				FromStatus: "cancelling", ToStatus: "cancelled",
				TerminationResult: "graceful", TerminationConfirmed: &confirmed,
			},
			"execution_cleanup_status",
		},
		{
			"cancelled cancelling graceful with not_required cleanup",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "cancelled",
				FromStatus: "cancelling", ToStatus: "cancelled",
				TerminationResult: "graceful", TerminationConfirmed: &confirmed,
				ExecutionCleanupStatus: "not_required",
			},
			"execution_cleanup_status",
		},
		{
			"cancelled cancelling already_exited with confirmed cleanup",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "cancelled",
				FromStatus: "cancelling", ToStatus: "cancelled",
				TerminationResult: "already_exited", TerminationConfirmed: &confirmed,
				ExecutionCleanupStatus: "confirmed",
			},
			"execution_cleanup_status",
		},
		{
			"cancelled cancelling invalid outcome",
			events.KindTaskCancelled,
			events.TaskCancelledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, AttemptStatus: "cancelled",
				FromStatus: "cancelling", ToStatus: "cancelled", Outcome: "bogus",
				TerminationResult: "graceful", TerminationConfirmed: &confirmed,
				ExecutionCleanupStatus: "confirmed",
			},
			"outcome",
		},
		{
			"cancel_requested wrong from_status",
			events.KindTaskCancelRequested,
			events.TaskCancelRequestedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1,
				FromStatus: "cancelling", ToStatus: "cancelling", AttemptStatus: "leased",
			},
			"from_status",
		},
		{
			"cancel_requested bad attempt_status",
			events.KindTaskCancelRequested,
			events.TaskCancelRequestedPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1,
				FromStatus: "leased", ToStatus: "cancelling", AttemptStatus: "failed",
			},
			"attempt_status",
		},
		{
			"retry base_delay zero",
			events.KindTaskRetryScheduled,
			events.TaskRetryScheduledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3,
				FromStatus: "running", ToStatus: "retry_wait", AttemptStatus: "failed",
				ErrorCode: "timeout", ExecutionCleanupStatus: "not_required",
				BaseDelayMs: 0, JitterMs: 100, NextRunAt: now,
			},
			"base_delay_ms",
		},
		{
			"retry zero next_run_at",
			events.KindTaskRetryScheduled,
			events.TaskRetryScheduledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3,
				FromStatus: "running", ToStatus: "retry_wait", AttemptStatus: "failed",
				ErrorCode: "timeout", ExecutionCleanupStatus: "not_required",
				BaseDelayMs: 30000, JitterMs: 100,
			},
			"next_run_at",
		},
		{
			"retry exhausted flag true",
			events.KindTaskRetryScheduled,
			events.TaskRetryScheduledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3,
				FromStatus: "running", ToStatus: "retry_wait", AttemptStatus: "failed",
				ErrorCode: "timeout", ExecutionCleanupStatus: "not_required",
				BaseDelayMs: 30000, JitterMs: 100, NextRunAt: now, RetryExhausted: true,
			},
			"retry_exhausted",
		},
		{
			"retry attempt_no not below max_attempts",
			events.KindTaskRetryScheduled,
			events.TaskRetryScheduledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 3, MaxAttempts: 3,
				FromStatus: "running", ToStatus: "retry_wait", AttemptStatus: "failed",
				ErrorCode: "timeout", ExecutionCleanupStatus: "not_required",
				BaseDelayMs: 30000, JitterMs: 100, NextRunAt: now,
			},
			"attempt_no",
		},
		{
			"retry empty error_code",
			events.KindTaskRetryScheduled,
			events.TaskRetryScheduledPayload{
				BasePayload: base, AttemptID: attempt, AttemptNo: 1, MaxAttempts: 3,
				FromStatus: "running", ToStatus: "retry_wait", AttemptStatus: "failed",
				ExecutionCleanupStatus: "not_required",
				BaseDelayMs:            30000, JitterMs: 100, NextRunAt: now,
			},
			"error_code",
		},
		{
			"requeued wrong from_status",
			events.KindTaskRequeued,
			events.TaskRequeuedPayload{BasePayload: base, FromStatus: "queued", ToStatus: "queued"},
			"from_status",
		},
		{
			"requeued wrong to_status",
			events.KindTaskRequeued,
			events.TaskRequeuedPayload{BasePayload: base, FromStatus: "retry_wait", ToStatus: "retry_wait"},
			"to_status",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.payload.Validate(); err == nil {
				t.Fatalf("Validate() = nil, want error mentioning %q", tc.want)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() error = %q, want mention of %q", err, tc.want)
			}
			if _, err := events.Marshal(tc.kind, tc.payload); err == nil {
				t.Fatalf("Marshal() accepted invalid payload")
			}
		})
	}
}

func TestMarshalAcceptsPositiveJitter(t *testing.T) {
	t.Parallel()

	taskID := uuid.New()
	attemptID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	exit := int32(1)
	payload := events.TaskRetryScheduledPayload{
		BasePayload: events.NewBasePayload(taskID, now),
		AttemptID:   attemptID.String(), AttemptNo: 2, MaxAttempts: 5, DaemonID: "daemon-1",
		FromStatus: "leased", ToStatus: "retry_wait", AttemptStatus: "lease_expired",
		ErrorCode: "lease_expired", ExitCode: &exit, TerminationConfirmed: false,
		ExecutionCleanupStatus: "unknown", BaseDelayMs: 120000, JitterMs: 24000,
		NextRunAt: now.Add(144 * time.Second),
	}
	data, err := events.Marshal(events.KindTaskRetryScheduled, payload)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if obj["jitter_ms"] != float64(24000) {
		t.Errorf("jitter_ms = %v, want 24000", obj["jitter_ms"])
	}
	if obj["termination_confirmed"] != false {
		t.Errorf("termination_confirmed = %v, want false", obj["termination_confirmed"])
	}
}

func TestMarshalCancelledPayloadRecordsOriginalOutcome(t *testing.T) {
	t.Parallel()

	taskID := uuid.New()
	attemptID := uuid.New()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	confirmed := true
	payload := events.TaskCancelledPayload{
		BasePayload: events.NewBasePayload(taskID, now),
		AttemptID:   attemptID.String(), AttemptNo: 1, DaemonID: "daemon-1",
		FromStatus: "cancelling", ToStatus: "cancelled", AttemptStatus: "cancelled",
		Outcome: "succeeded", TerminationResult: "forced", TerminationConfirmed: &confirmed,
		ExecutionCleanupStatus: "confirmed",
	}
	data, err := events.Marshal(events.KindTaskCancelled, payload)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if obj["outcome"] != "succeeded" {
		t.Errorf("outcome = %v, want succeeded", obj["outcome"])
	}
}
