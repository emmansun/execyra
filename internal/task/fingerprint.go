package task

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
)

// ResultFingerprintInput contains the fields that define a Complete result
// fingerprint (design D11).
type ResultFingerprintInput struct {
	Outcome           Outcome
	ErrorCode         string
	ExitCode          *int32
	TerminationResult TerminationResult
}

// canonicalResultFingerprint uses the exact canonical JSON schema for
// result_fingerprint: keys are fixed in lexicographic order
// (error_code, exit_code, outcome, termination_result), there is no
// insignificant whitespace, and absent optional strings are encoded as null.
type canonicalResultFingerprint struct {
	ErrorCode         *string `json:"error_code"`
	ExitCode          *int32  `json:"exit_code"`
	Outcome           string  `json:"outcome"`
	TerminationResult *string `json:"termination_result"`
}

// ResultFingerprint returns
// SHA-256(canonicalJSON(outcome, error_code, exit_code, termination_result)).
// Empty error_code/termination_result strings are normalized to JSON null so an
// omitted value and an empty value produce the same fingerprint.
func ResultFingerprint(in ResultFingerprintInput) []byte {
	var errorCode *string
	if in.ErrorCode != "" {
		v := in.ErrorCode
		errorCode = &v
	}
	var termination *string
	if in.TerminationResult != "" {
		v := string(in.TerminationResult)
		termination = &v
	}
	var exitCode *int32
	if in.ExitCode != nil {
		v := *in.ExitCode
		exitCode = &v
	}
	canonical := canonicalResultFingerprint{
		ErrorCode:         errorCode,
		ExitCode:          exitCode,
		Outcome:           string(in.Outcome),
		TerminationResult: termination,
	}
	// Marshal of strings/pointers cannot fail.
	data, _ := json.Marshal(canonical)
	sum := sha256.Sum256(data)
	return sum[:]
}

// SameResultFingerprint compares a persisted fingerprint with a computed one,
// treating a nil/empty stored value as never matching.
func SameResultFingerprint(stored, computed []byte) bool {
	if len(stored) == 0 || len(stored) != len(computed) {
		return false
	}
	return subtle.ConstantTimeCompare(stored, computed) == 1
}

// VerifyResultFingerprint checks a stored fingerprint against a Complete input.
// A nil stored fingerprint (e.g. Reconciler lease_expired) never verifies.
func VerifyResultFingerprint(stored []byte, in ResultFingerprintInput) bool {
	return SameResultFingerprint(stored, ResultFingerprint(in))
}
