package scheduler

import (
	"testing"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/task"
)

func validControlRequest() attemptControlRequest {
	return attemptControlRequest{
		AttemptID:     uuid.New(),
		DaemonID:      "daemon-1",
		IncarnationID: uuid.New(),
		Epoch:         1,
		Token:         "k1.signature",
	}
}

func TestAttemptControlRequestValidate(t *testing.T) {
	t.Parallel()

	if err := validControlRequest().validate(); err != nil {
		t.Fatalf("valid validate() = %v, want nil", err)
	}
	zeroEpoch := validControlRequest()
	zeroEpoch.Epoch = 0
	if err := zeroEpoch.validate(); err != nil {
		t.Fatalf("epoch 0 validate() = %v, want nil (ownership check rejects it)", err)
	}
	cases := []struct {
		name   string
		mutate func(*attemptControlRequest)
	}{
		{"nil attempt id", func(r *attemptControlRequest) { r.AttemptID = uuid.Nil }},
		{"blank daemon id", func(r *attemptControlRequest) { r.DaemonID = "  " }},
		{"nil incarnation", func(r *attemptControlRequest) { r.IncarnationID = uuid.Nil }},
		{"blank token", func(r *attemptControlRequest) { r.Token = " " }},
		{"negative epoch", func(r *attemptControlRequest) { r.Epoch = -1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := validControlRequest()
			tc.mutate(&req)
			err := req.validate()
			if err == nil {
				t.Fatal("validate() = nil, want 422 INVALID_REQUEST")
			}
			domainErr, ok := AsError(err)
			if !ok || domainErr.HTTPStatus != 422 || domainErr.Code != CodeInvalidRequest {
				t.Fatalf("validate() = %v, want 422 %s", err, CodeInvalidRequest)
			}
		})
	}
}

func TestStaleLeaseErrorDetails(t *testing.T) {
	t.Parallel()

	attemptID := uuid.New()
	taskID := uuid.New()
	err := staleLeaseError(attemptID, taskID, "stale")
	if err.HTTPStatus != 409 || err.Code != CodeStaleLease {
		t.Fatalf("staleLeaseError = %d %s, want 409 %s", err.HTTPStatus, err.Code, CodeStaleLease)
	}
	requireDetailString(t, err.Details, "attempt_id", attemptID.String())
	requireDetailString(t, err.Details, "task_id", taskID.String())

	noIDs := staleLeaseError(uuid.Nil, uuid.Nil, "stale")
	if noIDs.Details != nil {
		t.Fatalf("staleLeaseError(nil ids).Details = %v, want nil", noIDs.Details)
	}
	onlyAttempt := staleLeaseError(attemptID, uuid.Nil, "stale")
	requireDetailString(t, onlyAttempt.Details, "attempt_id", attemptID.String())
	if _, ok := onlyAttempt.Details["task_id"]; ok {
		t.Fatalf("staleLeaseError(nil task).Details has task_id: %v", onlyAttempt.Details)
	}
}

// Compile-time guard that the scheduler error codes match the task
// adjudication protocol codes.
func TestAdjudicationErrorCodesAligned(t *testing.T) {
	t.Parallel()

	if CodeTerminationResultRequired != task.CodeTerminationResultRequired {
		t.Errorf("CodeTerminationResultRequired = %q, want %q", CodeTerminationResultRequired, task.CodeTerminationResultRequired)
	}
	if CodeInvalidTerminationResult != task.CodeInvalidTerminationResult {
		t.Errorf("CodeInvalidTerminationResult = %q, want %q", CodeInvalidTerminationResult, task.CodeInvalidTerminationResult)
	}
	if CodeInvalidOutcome != task.CodeInvalidOutcome {
		t.Errorf("CodeInvalidOutcome = %q, want %q", CodeInvalidOutcome, task.CodeInvalidOutcome)
	}
}
