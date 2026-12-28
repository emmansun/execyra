// Package task defines Task/Attempt status constants, legal transitions and
// cancellation matrix rules (design D1).
//
// It also contains the pure completion adjudication and result fingerprint
// helpers (design D5/D8/D11) and the status → current_attempt_id lifecycle
// mapping. The package has no database dependency; transaction helpers live
// in internal/store and internal/events.
package task
