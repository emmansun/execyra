package task

import (
	"fmt"

	"github.com/google/uuid"
)

// CurrentAttemptIDForStatus maps a Task status to the value that
// tasks.current_attempt_id MUST hold (design D1/D2):
//
//   - leased, running, cancelling: the current Attempt ID (non-nil)
//   - queued, retry_wait, succeeded, failed, cancelled: NULL
//
// attemptID is ignored for non-active statuses.
func CurrentAttemptIDForStatus(status Status, attemptID uuid.UUID) (uuid.NullUUID, error) {
	if !status.Valid() {
		return uuid.NullUUID{}, fmt.Errorf("current_attempt_id: invalid task status %q", status)
	}
	if status.Active() {
		if attemptID == uuid.Nil {
			return uuid.NullUUID{}, fmt.Errorf("current_attempt_id: task status %q requires a non-nil attempt id", status)
		}
		return uuid.NullUUID{UUID: attemptID, Valid: true}, nil
	}
	return uuid.NullUUID{}, nil
}

// ValidateCurrentAttemptInvariant verifies the committed-state invariant:
// active Task statuses must carry a current_attempt_id, and every other status
// (queued, retry_wait, terminal) must carry NULL.
func ValidateCurrentAttemptInvariant(status Status, currentAttemptID uuid.NullUUID) error {
	if !status.Valid() {
		return fmt.Errorf("current_attempt_id invariant: invalid task status %q", status)
	}
	if status.Active() {
		if !currentAttemptID.Valid || currentAttemptID.UUID == uuid.Nil {
			return fmt.Errorf("current_attempt_id invariant: task status %q requires a non-null current_attempt_id", status)
		}
		return nil
	}
	if currentAttemptID.Valid {
		return fmt.Errorf("current_attempt_id invariant: task status %q requires NULL current_attempt_id, got %s", status, currentAttemptID.UUID)
	}
	return nil
}
