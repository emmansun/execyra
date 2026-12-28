package task

import "fmt"

// Status is the lifecycle state of a Task (design D1).
type Status string

const (
	StatusQueued     Status = "queued"
	StatusLeased     Status = "leased"
	StatusRunning    Status = "running"
	StatusRetryWait  Status = "retry_wait"
	StatusCancelling Status = "cancelling"
	StatusSucceeded  Status = "succeeded"
	StatusFailed     Status = "failed"
	StatusCancelled  Status = "cancelled"
)

// Valid reports whether s is one of the Task statuses enforced by the schema.
func (s Status) Valid() bool {
	switch s {
	case StatusQueued, StatusLeased, StatusRunning, StatusRetryWait,
		StatusCancelling, StatusSucceeded, StatusFailed, StatusCancelled:
		return true
	default:
		return false
	}
}

// Terminal reports whether s is a terminal Task status (INV-04).
func (s Status) Terminal() bool {
	switch s {
	case StatusSucceeded, StatusFailed, StatusCancelled:
		return true
	default:
		return false
	}
}

// Active reports whether a Task in status s owns a current attempt and lease
// (design D1/D2: leased, running, cancelling). All other statuses MUST keep
// tasks.current_attempt_id NULL.
func (s Status) Active() bool {
	switch s {
	case StatusLeased, StatusRunning, StatusCancelling:
		return true
	default:
		return false
	}
}

// ParseStatus converts a database/API string into a validated Status.
func ParseStatus(raw string) (Status, error) {
	s := Status(raw)
	if !s.Valid() {
		return "", fmt.Errorf("invalid task status %q", raw)
	}
	return s, nil
}

// AttemptStatus is the lifecycle state of an Attempt (design D1).
type AttemptStatus string

const (
	AttemptLeased       AttemptStatus = "leased"
	AttemptRunning      AttemptStatus = "running"
	AttemptSucceeded    AttemptStatus = "succeeded"
	AttemptFailed       AttemptStatus = "failed"
	AttemptCancelled    AttemptStatus = "cancelled"
	AttemptLeaseExpired AttemptStatus = "lease_expired"
)

// Valid reports whether s is one of the Attempt statuses enforced by the schema.
func (s AttemptStatus) Valid() bool {
	switch s {
	case AttemptLeased, AttemptRunning, AttemptSucceeded, AttemptFailed,
		AttemptCancelled, AttemptLeaseExpired:
		return true
	default:
		return false
	}
}

// Terminal reports whether s is a terminal Attempt status.
func (s AttemptStatus) Terminal() bool {
	switch s {
	case AttemptSucceeded, AttemptFailed, AttemptCancelled, AttemptLeaseExpired:
		return true
	default:
		return false
	}
}

// ParseAttemptStatus converts a database/API string into a validated AttemptStatus.
func ParseAttemptStatus(raw string) (AttemptStatus, error) {
	s := AttemptStatus(raw)
	if !s.Valid() {
		return "", fmt.Errorf("invalid attempt status %q", raw)
	}
	return s, nil
}

// AllStatuses returns every valid Task status in documentation order.
func AllStatuses() []Status {
	return []Status{
		StatusQueued, StatusLeased, StatusRunning, StatusRetryWait,
		StatusCancelling, StatusSucceeded, StatusFailed, StatusCancelled,
	}
}

// AllAttemptStatuses returns every valid Attempt status in documentation order.
func AllAttemptStatuses() []AttemptStatus {
	return []AttemptStatus{
		AttemptLeased, AttemptRunning, AttemptSucceeded, AttemptFailed,
		AttemptCancelled, AttemptLeaseExpired,
	}
}
