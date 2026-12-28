package scheduler

import (
	"errors"
	"strings"
	"testing"
)

func TestInternalErrorDoesNotExposeCause(t *testing.T) {
	cause := errors.New(`ERROR: duplicate key value violates unique constraint "leases_task_id_pkey" (SQLSTATE 23505)`)
	err := InternalError(cause)
	if err.HTTPStatus != 500 || err.Code != CodeInternal {
		t.Fatalf("InternalError = %d %s, want 500 %s", err.HTTPStatus, err.Code, CodeInternal)
	}
	if err.Message != "internal error" {
		t.Fatalf("Message = %q, want %q", err.Message, "internal error")
	}
	if strings.Contains(err.Error(), cause.Error()) || strings.Contains(err.Error(), "leases_task_id_pkey") {
		t.Fatalf("Error() leaked the underlying cause: %q", err.Error())
	}
	if err.Details != nil {
		t.Fatalf("Details = %v, want nil", err.Details)
	}
	if err.Cause() != cause {
		t.Fatalf("Cause() = %v, want the original cause", err.Cause())
	}
}
