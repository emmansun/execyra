package task_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/task"
)

func TestStatusClassification(t *testing.T) {
	t.Parallel()

	type want struct {
		terminal bool
		active   bool
	}
	wantTask := map[task.Status]want{
		task.StatusQueued:     {false, false},
		task.StatusLeased:     {false, true},
		task.StatusRunning:    {false, true},
		task.StatusRetryWait:  {false, false},
		task.StatusCancelling: {false, true},
		task.StatusSucceeded:  {true, false},
		task.StatusFailed:     {true, false},
		task.StatusCancelled:  {true, false},
	}
	if len(task.AllStatuses()) != len(wantTask) {
		t.Fatalf("AllStatuses() has %d entries, want %d", len(task.AllStatuses()), len(wantTask))
	}
	for _, status := range task.AllStatuses() {
		expected, ok := wantTask[status]
		if !ok {
			t.Fatalf("unexpected status %q in AllStatuses", status)
		}
		if !status.Valid() {
			t.Errorf("%s.Valid() = false, want true", status)
		}
		if status.Terminal() != expected.terminal {
			t.Errorf("%s.Terminal() = %v, want %v", status, status.Terminal(), expected.terminal)
		}
		if status.Active() != expected.active {
			t.Errorf("%s.Active() = %v, want %v", status, status.Active(), expected.active)
		}
		parsed, err := task.ParseStatus(string(status))
		if err != nil || parsed != status {
			t.Errorf("ParseStatus(%q) = %q, %v; want %q, nil", status, parsed, err, status)
		}
	}
	if task.Status("bogus").Valid() || task.Status("").Terminal() || task.Status("bogus").Active() {
		t.Error("unknown task status must be invalid/non-terminal/inactive")
	}
	if _, err := task.ParseStatus("bogus"); err == nil {
		t.Error("ParseStatus(bogus) = nil error, want error")
	}

	wantAttempt := map[task.AttemptStatus]bool{
		task.AttemptLeased:       false,
		task.AttemptRunning:      false,
		task.AttemptSucceeded:    true,
		task.AttemptFailed:       true,
		task.AttemptCancelled:    true,
		task.AttemptLeaseExpired: true,
	}
	if len(task.AllAttemptStatuses()) != len(wantAttempt) {
		t.Fatalf("AllAttemptStatuses() has %d entries, want %d", len(task.AllAttemptStatuses()), len(wantAttempt))
	}
	for _, status := range task.AllAttemptStatuses() {
		expected, ok := wantAttempt[status]
		if !ok {
			t.Fatalf("unexpected attempt status %q", status)
		}
		if !status.Valid() {
			t.Errorf("attempt %s.Valid() = false", status)
		}
		if status.Terminal() != expected {
			t.Errorf("attempt %s.Terminal() = %v, want %v", status, status.Terminal(), expected)
		}
		parsed, err := task.ParseAttemptStatus(string(status))
		if err != nil || parsed != status {
			t.Errorf("ParseAttemptStatus(%q) = %q, %v", status, parsed, err)
		}
	}
	if task.AttemptStatus("bogus").Valid() || task.AttemptStatus("bogus").Terminal() {
		t.Error("unknown attempt status must be invalid/non-terminal")
	}
	if _, err := task.ParseAttemptStatus("bogus"); err == nil {
		t.Error("ParseAttemptStatus(bogus) = nil error, want error")
	}
}

func TestTaskTransitionFullMatrix(t *testing.T) {
	t.Parallel()

	allowed := map[task.Status]map[task.Status]bool{
		task.StatusQueued: {task.StatusLeased: true, task.StatusCancelled: true},
		task.StatusLeased: {
			task.StatusRunning: true, task.StatusSucceeded: true, task.StatusFailed: true,
			task.StatusRetryWait: true, task.StatusCancelling: true,
		},
		task.StatusRunning: {
			task.StatusSucceeded: true, task.StatusFailed: true,
			task.StatusRetryWait: true, task.StatusCancelling: true,
		},
		task.StatusRetryWait:  {task.StatusQueued: true, task.StatusCancelled: true},
		task.StatusCancelling: {task.StatusCancelled: true, task.StatusFailed: true},
		task.StatusSucceeded:  {},
		task.StatusFailed:     {},
		task.StatusCancelled:  {},
	}

	for _, from := range task.AllStatuses() {
		for _, to := range task.AllStatuses() {
			want := allowed[from][to]
			if got := task.CanTransition(from, to); got != want {
				t.Errorf("CanTransition(%s, %s) = %v, want %v", from, to, got, want)
			}
			err := task.ValidateTransition(from, to)
			if want {
				if err != nil {
					t.Errorf("ValidateTransition(%s, %s) = %v, want nil", from, to, err)
				}
				continue
			}
			var invalid *task.InvalidTransitionError
			if !errors.As(err, &invalid) {
				t.Errorf("ValidateTransition(%s, %s) = %v, want *InvalidTransitionError", from, to, err)
				continue
			}
			if invalid.Entity != "task" || invalid.From != string(from) || invalid.To != string(to) {
				t.Errorf("InvalidTransitionError = %+v, want entity=task from=%s to=%s", invalid, from, to)
			}
		}
	}

	// Unknown statuses are never transitionable.
	if task.CanTransition("bogus", task.StatusQueued) || task.CanTransition(task.StatusQueued, "bogus") {
		t.Error("unknown status must not be transitionable")
	}
	var invalid *task.InvalidTransitionError
	if err := task.ValidateTransition("bogus", task.StatusQueued); !errors.As(err, &invalid) {
		t.Errorf("ValidateTransition(bogus, queued) = %v, want *InvalidTransitionError", err)
	}
}

func TestCanTransitionWithVersion(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name            string
		current         task.Status
		currentVersion  int64
		expected        task.Status
		expectedVersion int64
		next            task.Status
		want            bool
	}{
		{"matching legal", task.StatusQueued, 1, task.StatusQueued, 1, task.StatusLeased, true},
		{"status mismatch", task.StatusLeased, 2, task.StatusQueued, 2, task.StatusLeased, false},
		{"version mismatch", task.StatusQueued, 2, task.StatusQueued, 1, task.StatusLeased, false},
		{"both mismatch", task.StatusRunning, 3, task.StatusQueued, 1, task.StatusLeased, false},
		{"legal statuses but stale expected version", task.StatusLeased, 2, task.StatusLeased, 1, task.StatusRunning, false},
		{"matching but illegal transition", task.StatusQueued, 1, task.StatusQueued, 1, task.StatusRunning, false},
		{"terminal transition rejected", task.StatusSucceeded, 4, task.StatusSucceeded, 4, task.StatusFailed, false},
		{"unknown status", "bogus", 1, "bogus", 1, task.StatusLeased, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := task.CanTransitionWithVersion(tc.current, tc.currentVersion, tc.expected, tc.expectedVersion, tc.next)
			if got != tc.want {
				t.Fatalf("CanTransitionWithVersion = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAttemptTransitionFullMatrix(t *testing.T) {
	t.Parallel()

	allowed := map[task.AttemptStatus]map[task.AttemptStatus]bool{
		task.AttemptLeased: {
			task.AttemptRunning: true, task.AttemptSucceeded: true, task.AttemptFailed: true,
			task.AttemptCancelled: true, task.AttemptLeaseExpired: true,
		},
		task.AttemptRunning: {
			task.AttemptSucceeded: true, task.AttemptFailed: true,
			task.AttemptCancelled: true, task.AttemptLeaseExpired: true,
		},
		task.AttemptSucceeded:    {},
		task.AttemptFailed:       {},
		task.AttemptCancelled:    {},
		task.AttemptLeaseExpired: {},
	}
	for _, from := range task.AllAttemptStatuses() {
		for _, to := range task.AllAttemptStatuses() {
			want := allowed[from][to]
			if got := task.CanTransitionAttempt(from, to); got != want {
				t.Errorf("CanTransitionAttempt(%s, %s) = %v, want %v", from, to, got, want)
			}
			err := task.ValidateAttemptTransition(from, to)
			if want {
				if err != nil {
					t.Errorf("ValidateAttemptTransition(%s, %s) = %v, want nil", from, to, err)
				}
				continue
			}
			var invalid *task.InvalidTransitionError
			if !errors.As(err, &invalid) {
				t.Errorf("ValidateAttemptTransition(%s, %s) = %v, want *InvalidTransitionError", from, to, err)
			}
		}
	}
}

func TestAttemptOperationMatrix(t *testing.T) {
	t.Parallel()

	type key struct {
		op           task.AttemptOperation
		cancelIntent bool
	}
	allowed := map[key]map[task.AttemptStatus]bool{
		{task.OperationHeartbeat, false}: {task.AttemptLeased: true, task.AttemptRunning: true},
		{task.OperationHeartbeat, true}:  {task.AttemptLeased: true, task.AttemptRunning: true},
		{task.OperationStart, false}:     {task.AttemptLeased: true},
		{task.OperationStart, true}:      {task.AttemptLeased: true},
		{task.OperationComplete, false}:  {task.AttemptRunning: true},
		{task.OperationComplete, true}:   {task.AttemptLeased: true, task.AttemptRunning: true},
		{task.OperationReconcile, false}: {task.AttemptLeased: true, task.AttemptRunning: true},
		{task.OperationReconcile, true}:  {task.AttemptLeased: true, task.AttemptRunning: true},
	}
	ops := []task.AttemptOperation{
		task.OperationHeartbeat, task.OperationStart, task.OperationComplete, task.OperationReconcile,
	}
	for _, op := range ops {
		for _, cancelIntent := range []bool{false, true} {
			for _, status := range task.AllAttemptStatuses() {
				want := allowed[key{op, cancelIntent}][status]
				if got := task.AttemptAllows(op, status, cancelIntent); got != want {
					t.Errorf("AttemptAllows(%s, %s, cancel=%v) = %v, want %v", op, status, cancelIntent, got, want)
				}
				err := task.ValidateAttemptOperation(op, status, cancelIntent)
				if want {
					if err != nil {
						t.Errorf("ValidateAttemptOperation(%s, %s, cancel=%v) = %v, want nil", op, status, cancelIntent, err)
					}
					continue
				}
				var invalid *task.InvalidTransitionError
				if !errors.As(err, &invalid) {
					t.Errorf("ValidateAttemptOperation(%s, %s, cancel=%v) = %v, want *InvalidTransitionError", op, status, cancelIntent, err)
				}
			}
		}
	}

	// AllowedAttemptStatuses returns exactly the documented sets.
	if got := task.AllowedAttemptStatuses(task.OperationComplete, false); !reflect.DeepEqual(got, []task.AttemptStatus{task.AttemptRunning}) {
		t.Errorf("AllowedAttemptStatuses(complete, false) = %v, want [running]", got)
	}
	if got := task.AllowedAttemptStatuses(task.OperationComplete, true); !reflect.DeepEqual(got, []task.AttemptStatus{task.AttemptLeased, task.AttemptRunning}) {
		t.Errorf("AllowedAttemptStatuses(complete, true) = %v, want [leased running]", got)
	}
	if got := task.AllowedAttemptStatuses("bogus", true); got != nil {
		t.Errorf("AllowedAttemptStatuses(bogus) = %v, want nil", got)
	}
	var invalid *task.InvalidTransitionError
	if err := task.ValidateAttemptOperation("bogus", task.AttemptRunning, false); !errors.As(err, &invalid) {
		t.Errorf("ValidateAttemptOperation(bogus) = %v, want *InvalidTransitionError", err)
	}
	if err := task.ValidateAttemptOperation(task.OperationStart, "bogus", false); !errors.As(err, &invalid) {
		t.Errorf("ValidateAttemptOperation(start, bogus) = %v, want *InvalidTransitionError", err)
	}
}

func TestCancelMatrix(t *testing.T) {
	t.Parallel()

	decisionTime := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	type expectation struct {
		mode       task.CancelMode
		httpStatus int
		next       task.Status
		cancelAt   time.Time
	}
	want := map[task.Status]expectation{
		task.StatusQueued:     {task.CancelModeDirect, 200, task.StatusCancelled, time.Time{}},
		task.StatusRetryWait:  {task.CancelModeDirect, 200, task.StatusCancelled, time.Time{}},
		task.StatusLeased:     {task.CancelModeRequest, 202, task.StatusCancelling, decisionTime},
		task.StatusRunning:    {task.CancelModeRequest, 202, task.StatusCancelling, decisionTime},
		task.StatusCancelling: {task.CancelModeNoop, 202, "", time.Time{}},
		task.StatusSucceeded:  {task.CancelModeTerminal, 200, "", time.Time{}},
		task.StatusFailed:     {task.CancelModeTerminal, 200, "", time.Time{}},
		task.StatusCancelled:  {task.CancelModeTerminal, 200, "", time.Time{}},
	}
	for _, status := range task.AllStatuses() {
		exp := want[status]
		plan, err := task.PlanCancel(status, decisionTime)
		if err != nil {
			t.Fatalf("PlanCancel(%s) error = %v", status, err)
		}
		if plan.Mode != exp.mode || plan.HTTPStatus != exp.httpStatus || plan.NextStatus != exp.next || !plan.CancelRequestedAt.Equal(exp.cancelAt) {
			t.Errorf("PlanCancel(%s) = %+v, want %+v", status, plan, exp)
		}
	}

	intent := task.MarkCancelling(decisionTime)
	if intent.NextStatus != task.StatusCancelling {
		t.Errorf("MarkCancelling NextStatus = %q, want cancelling", intent.NextStatus)
	}
	if !intent.CancelRequestedAt.Equal(decisionTime) {
		t.Errorf("MarkCancelling CancelRequestedAt = %v, want %v (caller's sampled decision_time)", intent.CancelRequestedAt, decisionTime)
	}

	// Leased/running cancel requires a sampled decision_time.
	if _, err := task.PlanCancel(task.StatusRunning, time.Time{}); err == nil {
		t.Error("PlanCancel(running, zero time) = nil error, want error")
	}

	var invalid *task.InvalidTransitionError
	if _, err := task.PlanCancel("bogus", decisionTime); !errors.As(err, &invalid) {
		t.Errorf("PlanCancel(bogus) = %v, want *InvalidTransitionError", err)
	}
}

func TestAdjudicateCancelComplete(t *testing.T) {
	t.Parallel()

	type expectation struct {
		taskStatus   task.Status
		attemptState task.AttemptStatus
		errorCode    string
		confirmed    bool
		cleanup      task.CleanupStatus
		committed    task.Status
		quarantine   bool
	}
	want := map[task.TerminationResult]expectation{
		task.TerminationGraceful: {
			task.StatusCancelled, task.AttemptCancelled, "", true, task.CleanupConfirmed, task.StatusCancelled, false,
		},
		task.TerminationForced: {
			task.StatusCancelled, task.AttemptCancelled, "", true, task.CleanupConfirmed, task.StatusCancelled, false,
		},
		task.TerminationAlreadyExited: {
			task.StatusCancelled, task.AttemptCancelled, "", true, task.CleanupNotRequired, task.StatusCancelled, false,
		},
		task.TerminationKillFailed: {
			task.StatusFailed, task.AttemptFailed, task.ErrorCodeKillFailed, false, task.CleanupFailed, task.StatusFailed, true,
		},
	}
	outcomes := []task.Outcome{task.OutcomeSucceeded, task.OutcomeFailed, task.OutcomeCancelled}
	for result, exp := range want {
		for _, outcome := range outcomes {
			adj, err := task.AdjudicateCancelComplete(task.CompleteInput{
				Outcome:           outcome,
				ErrorCode:         "some_error",
				ExitCode:          ptrInt32(7),
				TerminationResult: result,
			})
			if err != nil {
				t.Fatalf("AdjudicateCancelComplete(%s, %s) error = %v", result, outcome, err)
			}
			if adj.TaskStatus != exp.taskStatus || adj.AttemptStatus != exp.attemptState ||
				adj.ErrorCode != exp.errorCode || adj.TerminationConfirmed != exp.confirmed ||
				adj.ExecutionCleanupStatus != exp.cleanup || adj.CommittedTaskStatus != exp.committed ||
				adj.QuarantineDaemon != exp.quarantine {
				t.Errorf("AdjudicateCancelComplete(%s, %s) = %+v, want %+v", result, outcome, adj, exp)
			}
		}
	}

	// Missing termination_result is 422 TERMINATION_RESULT_REQUIRED.
	_, err := task.AdjudicateCancelComplete(task.CompleteInput{Outcome: task.OutcomeSucceeded})
	if !errors.Is(err, task.ErrTerminationResultRequired) {
		t.Fatalf("missing termination_result error = %v, want ErrTerminationResultRequired", err)
	}
	adjErr, ok := task.AsAdjudicationError(err)
	if !ok || adjErr.Code != task.CodeTerminationResultRequired || adjErr.HTTPStatus != 422 {
		t.Errorf("AdjudicationError = %+v ok=%v, want code=%s status=422", adjErr, ok, task.CodeTerminationResultRequired)
	}

	// Unknown termination_result value.
	_, err = task.AdjudicateCancelComplete(task.CompleteInput{
		Outcome:           task.OutcomeSucceeded,
		TerminationResult: task.TerminationResult("aborted"),
	})
	if !errors.Is(err, task.ErrInvalidTerminationResult) {
		t.Errorf("unknown termination_result error = %v, want ErrInvalidTerminationResult", err)
	}

	// Invalid or missing outcome.
	for _, outcome := range []task.Outcome{"", "bogus"} {
		_, err = task.AdjudicateCancelComplete(task.CompleteInput{
			Outcome:           outcome,
			TerminationResult: task.TerminationGraceful,
		})
		if !errors.Is(err, task.ErrInvalidOutcome) {
			t.Errorf("outcome %q error = %v, want ErrInvalidOutcome", outcome, err)
		}
	}
}

func ptrInt32(v int32) *int32 { return &v }

func sha256HexLiteral(t *testing.T, literal string) []byte {
	t.Helper()
	sum := sha256.Sum256([]byte(literal))
	return sum[:]
}

func TestResultFingerprint(t *testing.T) {
	t.Parallel()

	// Canonical JSON: fixed sorted keys, no whitespace, missing optional
	// fields encoded as null.
	cases := []struct {
		name    string
		in      task.ResultFingerprintInput
		literal string
	}{
		{
			name:    "succeeded with absent optionals",
			in:      task.ResultFingerprintInput{Outcome: task.OutcomeSucceeded},
			literal: `{"error_code":null,"exit_code":null,"outcome":"succeeded","termination_result":null}`,
		},
		{
			name: "failed with all fields",
			in: task.ResultFingerprintInput{
				Outcome:           task.OutcomeFailed,
				ErrorCode:         "timeout",
				ExitCode:          ptrInt32(1),
				TerminationResult: task.TerminationForced,
			},
			literal: `{"error_code":"timeout","exit_code":1,"outcome":"failed","termination_result":"forced"}`,
		},
		{
			name: "round-trip equal",
			in: task.ResultFingerprintInput{
				Outcome:           task.OutcomeCancelled,
				ErrorCode:         "kill_failed",
				ExitCode:          ptrInt32(-9),
				TerminationResult: task.TerminationKillFailed,
			},
			literal: `{"error_code":"kill_failed","exit_code":-9,"outcome":"cancelled","termination_result":"kill_failed"}`,
		},
	}
	fps := make(map[string][]byte, len(cases))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := task.ResultFingerprint(tc.in)
			want := sha256HexLiteral(t, tc.literal)
			if !bytes.Equal(got, want) {
				t.Errorf("ResultFingerprint = %x, want SHA-256(%s) = %x", got, tc.literal, want)
			}
			if len(got) != sha256.Size {
				t.Errorf("fingerprint length = %d, want %d", len(got), sha256.Size)
			}
			if !task.VerifyResultFingerprint(got, tc.in) {
				t.Error("VerifyResultFingerprint = false for matching input")
			}
			fps[tc.name] = got
		})
	}

	// Empty strings normalize to absent/null.
	empty := task.ResultFingerprint(task.ResultFingerprintInput{Outcome: task.OutcomeSucceeded})
	if !bytes.Equal(empty, task.ResultFingerprint(task.ResultFingerprintInput{
		Outcome: task.OutcomeSucceeded, ErrorCode: "", TerminationResult: "",
	})) {
		t.Error("empty optional strings must normalize to null")
	}

	// Every input dimension changes the fingerprint.
	base := task.ResultFingerprintInput{
		Outcome: task.OutcomeFailed, ErrorCode: "timeout", ExitCode: ptrInt32(1), TerminationResult: task.TerminationForced,
	}
	baseFP := task.ResultFingerprint(base)
	variants := []task.ResultFingerprintInput{
		{Outcome: task.OutcomeSucceeded, ErrorCode: base.ErrorCode, ExitCode: base.ExitCode, TerminationResult: base.TerminationResult},
		{Outcome: base.Outcome, ErrorCode: "provider_error", ExitCode: base.ExitCode, TerminationResult: base.TerminationResult},
		{Outcome: base.Outcome, ErrorCode: base.ErrorCode, ExitCode: ptrInt32(2), TerminationResult: base.TerminationResult},
		{Outcome: base.Outcome, ErrorCode: base.ErrorCode, ExitCode: nil, TerminationResult: base.TerminationResult},
		{Outcome: base.Outcome, ErrorCode: base.ErrorCode, ExitCode: base.ExitCode, TerminationResult: task.TerminationGraceful},
		{Outcome: base.Outcome, ErrorCode: base.ErrorCode, ExitCode: base.ExitCode, TerminationResult: ""},
	}
	for i, v := range variants {
		if bytes.Equal(baseFP, task.ResultFingerprint(v)) {
			t.Errorf("variant %d produced same fingerprint as base: %+v", i, v)
		}
	}

	// Comparison rejects nil/empty, mismatched and truncated fingerprints.
	if task.VerifyResultFingerprint(nil, base) {
		t.Error("VerifyResultFingerprint(nil) = true, want false")
	}
	if task.SameResultFingerprint(nil, nil) {
		t.Error("SameResultFingerprint(nil, nil) = true, want false")
	}
	if task.VerifyResultFingerprint(baseFP[:16], base) {
		t.Error("truncated fingerprint verified")
	}
	other := append([]byte(nil), baseFP...)
	other[0] ^= 0xff
	if task.VerifyResultFingerprint(other, base) {
		t.Error("corrupted fingerprint verified")
	}
	// JSON serialization of a different canonical object must not match.
	raw, err := json.Marshal(base)
	if err != nil {
		t.Fatalf("marshal input: %v", err)
	}
	if task.VerifyResultFingerprint(raw, base) {
		t.Error("non-hash bytes verified")
	}
}

func TestCurrentAttemptLifecycleMapping(t *testing.T) {
	t.Parallel()

	attemptID := uuid.New()
	for _, status := range task.AllStatuses() {
		val, err := task.CurrentAttemptIDForStatus(status, attemptID)
		if err != nil {
			t.Fatalf("CurrentAttemptIDForStatus(%s) error = %v", status, err)
		}
		if status.Active() {
			if !val.Valid || val.UUID != attemptID {
				t.Errorf("CurrentAttemptIDForStatus(%s) = %+v, want valid %s", status, val, attemptID)
			}
			if err := task.ValidateCurrentAttemptInvariant(status, val); err != nil {
				t.Errorf("ValidateCurrentAttemptInvariant(%s, valid) = %v, want nil", status, err)
			}
			if err := task.ValidateCurrentAttemptInvariant(status, uuid.NullUUID{}); err == nil {
				t.Errorf("ValidateCurrentAttemptInvariant(%s, null) = nil, want error", status)
			}
			if _, err := task.CurrentAttemptIDForStatus(status, uuid.Nil); err == nil {
				t.Errorf("CurrentAttemptIDForStatus(%s, uuid.Nil) = nil error, want error", status)
			}
		} else {
			if val.Valid {
				t.Errorf("CurrentAttemptIDForStatus(%s) = %+v, want NULL", status, val)
			}
			if err := task.ValidateCurrentAttemptInvariant(status, val); err != nil {
				t.Errorf("ValidateCurrentAttemptInvariant(%s, null) = %v, want nil", status, err)
			}
			if err := task.ValidateCurrentAttemptInvariant(status, uuid.NullUUID{UUID: attemptID, Valid: true}); err == nil {
				t.Errorf("ValidateCurrentAttemptInvariant(%s, non-null) = nil, want error", status)
			}
		}
	}

	if _, err := task.CurrentAttemptIDForStatus("bogus", attemptID); err == nil {
		t.Error("CurrentAttemptIDForStatus(bogus) = nil error, want error")
	}
	if err := task.ValidateCurrentAttemptInvariant("bogus", uuid.NullUUID{}); err == nil {
		t.Error("ValidateCurrentAttemptInvariant(bogus) = nil error, want error")
	}
}
