package task

import "fmt"

// InvalidTransitionError reports a status transition or operation that the
// state machine does not allow.
type InvalidTransitionError struct {
	// Entity is "task", "attempt", "attempt_operation" or "cancel".
	Entity string
	From   string
	To     string
	Detail string
}

func (e *InvalidTransitionError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("invalid %s transition %q -> %q: %s", e.Entity, e.From, e.To, e.Detail)
	}
	return fmt.Sprintf("invalid %s transition %q -> %q", e.Entity, e.From, e.To)
}

var taskTransitions = map[Status]map[Status]struct{}{
	StatusQueued: {
		StatusLeased:    {},
		StatusCancelled: {},
	},
	StatusLeased: {
		StatusRunning:    {},
		StatusSucceeded:  {},
		StatusFailed:     {},
		StatusRetryWait:  {},
		StatusCancelling: {},
	},
	StatusRunning: {
		StatusSucceeded:  {},
		StatusFailed:     {},
		StatusRetryWait:  {},
		StatusCancelling: {},
	},
	StatusRetryWait: {
		StatusQueued:    {},
		StatusCancelled: {},
	},
	StatusCancelling: {
		StatusCancelled: {},
		StatusFailed:    {},
	},
	StatusSucceeded: {},
	StatusFailed:    {},
	StatusCancelled: {},
}

// CanTransition reports whether Task status from may legally transition to to
// according to the state machine (design D1). Terminal statuses have no
// outgoing transitions.
func CanTransition(from, to Status) bool {
	if !from.Valid() || !to.Valid() {
		return false
	}
	_, ok := taskTransitions[from][to]
	return ok
}

// ValidateTransition returns *InvalidTransitionError when from -> to is not a
// legal Task transition.
func ValidateTransition(from, to Status) error {
	if !from.Valid() {
		return &InvalidTransitionError{Entity: "task", From: string(from), To: string(to), Detail: "unknown source status"}
	}
	if !to.Valid() {
		return &InvalidTransitionError{Entity: "task", From: string(from), To: string(to), Detail: "unknown target status"}
	}
	if !CanTransition(from, to) {
		return &InvalidTransitionError{Entity: "task", From: string(from), To: string(to)}
	}
	return nil
}

// CanTransitionWithVersion reports whether a CAS update is allowed: the
// caller's expected status and version must match the observed row, and the
// status transition itself must be legal.
func CanTransitionWithVersion(current Status, currentVersion int64, expected Status, expectedVersion int64, next Status) bool {
	if current != expected || currentVersion != expectedVersion {
		return false
	}
	return CanTransition(current, next)
}

var attemptTransitions = map[AttemptStatus]map[AttemptStatus]struct{}{
	AttemptLeased: {
		AttemptRunning:      {},
		AttemptSucceeded:    {},
		AttemptFailed:       {},
		AttemptCancelled:    {},
		AttemptLeaseExpired: {},
	},
	AttemptRunning: {
		AttemptSucceeded:    {},
		AttemptFailed:       {},
		AttemptCancelled:    {},
		AttemptLeaseExpired: {},
	},
	AttemptSucceeded:    {},
	AttemptFailed:       {},
	AttemptCancelled:    {},
	AttemptLeaseExpired: {},
}

// CanTransitionAttempt reports whether Attempt status from may transition to to.
func CanTransitionAttempt(from, to AttemptStatus) bool {
	if !from.Valid() || !to.Valid() {
		return false
	}
	_, ok := attemptTransitions[from][to]
	return ok
}

// ValidateAttemptTransition returns *InvalidTransitionError for illegal
// Attempt status transitions.
func ValidateAttemptTransition(from, to AttemptStatus) error {
	if !from.Valid() {
		return &InvalidTransitionError{Entity: "attempt", From: string(from), To: string(to), Detail: "unknown source status"}
	}
	if !to.Valid() {
		return &InvalidTransitionError{Entity: "attempt", From: string(from), To: string(to), Detail: "unknown target status"}
	}
	if !CanTransitionAttempt(from, to) {
		return &InvalidTransitionError{Entity: "attempt", From: string(from), To: string(to)}
	}
	return nil
}

// AttemptOperation identifies an ownership-controlled operation that checks
// which Attempt statuses are allowed (design D1 table).
type AttemptOperation string

const (
	OperationHeartbeat AttemptOperation = "heartbeat"
	OperationStart     AttemptOperation = "start"
	OperationComplete  AttemptOperation = "complete"
	OperationReconcile AttemptOperation = "reconcile"
)

// Valid reports whether op is a known Attempt operation.
func (op AttemptOperation) Valid() bool {
	switch op {
	case OperationHeartbeat, OperationStart, OperationComplete, OperationReconcile:
		return true
	default:
		return false
	}
}

// AllowedAttemptStatuses returns the Attempt statuses accepted by op.
// cancelIntent is only meaningful for OperationComplete: a Task with a
// committed cancellation intent may be completed from the leased state as
// well as from running (design D1/D8).
func AllowedAttemptStatuses(op AttemptOperation, cancelIntent bool) []AttemptStatus {
	switch op {
	case OperationHeartbeat:
		return []AttemptStatus{AttemptLeased, AttemptRunning}
	case OperationStart:
		return []AttemptStatus{AttemptLeased}
	case OperationComplete:
		if cancelIntent {
			return []AttemptStatus{AttemptLeased, AttemptRunning}
		}
		return []AttemptStatus{AttemptRunning}
	case OperationReconcile:
		return []AttemptStatus{AttemptLeased, AttemptRunning}
	default:
		return nil
	}
}

// AttemptAllows reports whether an operation may act on an Attempt in status.
func AttemptAllows(op AttemptOperation, status AttemptStatus, cancelIntent bool) bool {
	for _, allowed := range AllowedAttemptStatuses(op, cancelIntent) {
		if allowed == status {
			return true
		}
	}
	return false
}

// ValidateAttemptOperation returns *InvalidTransitionError when an operation is
// unknown or the Attempt status is not allowed for it.
func ValidateAttemptOperation(op AttemptOperation, status AttemptStatus, cancelIntent bool) error {
	if !op.Valid() {
		return &InvalidTransitionError{Entity: "attempt_operation", From: string(op), To: string(status), Detail: "unknown operation"}
	}
	if !status.Valid() {
		return &InvalidTransitionError{Entity: "attempt_operation", From: string(op), To: string(status), Detail: "unknown attempt status"}
	}
	if !AttemptAllows(op, status, cancelIntent) {
		return &InvalidTransitionError{Entity: "attempt_operation", From: string(op), To: string(status), Detail: "attempt status not allowed"}
	}
	return nil
}
