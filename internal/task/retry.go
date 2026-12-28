package task

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"
)

// Failure error codes classified by the retry policy (design D5). The codes
// are stored verbatim in attempts.error_code / tasks.error_code and recorded
// in audit event payloads.
const (
	ErrorCodeTransient     = "transient"
	ErrorCodeProviderError = "provider_error"
	ErrorCodeTimeout       = "timeout"
	ErrorCodeProcessExit   = "process_exit"
	ErrorCodeSetupError    = "setup_error"
	ErrorCodeValidation    = "validation"
	ErrorCodeInvalidConfig = "invalid_config"
	ErrorCodeAuthFailed    = "auth_failed"
	ErrorCodeCancelled     = "cancelled"
)

// Retry backoff parameters (design D5):
//
//	base(n) = min(30s * 4^(n-1), 300s)
//	delay   = base(n) * (1 + u), u in [-0.2, +0.2]
const (
	RetryInitialDelay    = 30 * time.Second
	RetryDelayMultiplier = 4
	RetryMaxDelay        = 300 * time.Second
	RetryJitterFraction  = 0.2
)

// IsRetryableErrorCode reports whether a failed Attempt with errorCode may be
// retried (design D5). process_exit is retryable only when retryOnProcessExit
// is enabled. Unknown error codes are never retried.
func IsRetryableErrorCode(errorCode string, retryOnProcessExit bool) bool {
	switch errorCode {
	case ErrorCodeLeaseExpired, ErrorCodeTransient, ErrorCodeProviderError, ErrorCodeTimeout:
		// lease_expired retries are allowed in M1 by default; M2 execution
		// safety policy may restrict them further.
		return true
	case ErrorCodeProcessExit:
		return retryOnProcessExit
	default:
		// setup_error, validation, invalid_config, auth_failed, cancelled,
		// kill_failed, cancel_unconfirmed and any unknown code.
		return false
	}
}

// RetryBaseDelay returns base(attemptNo) = min(30s * 4^(attemptNo-1), 300s).
// attemptNo is the failed Attempt's 1-based number, so attempt 1 maps to 30s
// and attempt 2 to 120s; the 300s cap only takes effect when max_attempts > 3.
func RetryBaseDelay(attemptNo int32) (time.Duration, error) {
	if attemptNo < 1 {
		return 0, fmt.Errorf("retry base delay: attempt_no %d must be >= 1", attemptNo)
	}
	base := RetryInitialDelay
	for n := int32(1); n < attemptNo; n++ {
		if base >= RetryMaxDelay {
			return RetryMaxDelay, nil
		}
		next := base * RetryDelayMultiplier
		if next > RetryMaxDelay {
			return RetryMaxDelay, nil
		}
		base = next
	}
	return base, nil
}

// JitterSource supplies uniform values in [0, 1) for backoff jitter. Tests
// inject deterministic sources; production uses SeededJitter.
type JitterSource interface {
	Float64() float64
}

// SeededJitter is a concurrency-safe JitterSource backed by math/rand with a
// fixed seed, making retry delays reproducible from the seed.
type SeededJitter struct {
	mu  sync.Mutex
	rng *rand.Rand
}

// NewSeededJitter returns a SeededJitter that yields a deterministic sequence
// for seed.
func NewSeededJitter(seed int64) *SeededJitter {
	return &SeededJitter{rng: rand.New(rand.NewSource(seed))}
}

// Float64 returns the next pseudo-random value in [0, 1).
func (j *SeededJitter) Float64() float64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.rng.Float64()
}

// RetryBackoff is the computed retry schedule for one failed Attempt.
type RetryBackoff struct {
	// BaseDelay is base(attempt_no) before jitter.
	BaseDelay time.Duration
	// Delay is base delayed by the signed jitter (1 + u).
	Delay time.Duration
	// BaseDelayMs and JitterMs are the integer millisecond values written to
	// the task.retry_scheduled event payload; jitter_ms is signed.
	BaseDelayMs int64
	JitterMs    int64
	// NextRunAt is decisionTime + Delay (UTC).
	NextRunAt time.Time
}

// ComputeRetryBackoff computes the backoff for a failed Attempt with 1-based
// attemptNo at the single sampled decision_time (design D5/D10):
//
//	u = -0.2 + 0.4 * jitter.Float64()
//	delay = base(attemptNo) * (1 + u)
//
// jitter_ms is rounded to the nearest millisecond and carries the sign of u.
func ComputeRetryBackoff(attemptNo int32, decisionTime time.Time, jitter JitterSource) (RetryBackoff, error) {
	if jitter == nil {
		return RetryBackoff{}, errors.New("retry backoff: jitter source is required")
	}
	if decisionTime.IsZero() {
		return RetryBackoff{}, errors.New("retry backoff: decision_time must not be zero")
	}
	base, err := RetryBaseDelay(attemptNo)
	if err != nil {
		return RetryBackoff{}, err
	}
	f := jitter.Float64()
	if math.IsNaN(f) || f < 0 {
		f = 0
	} else if f > 1 {
		f = 1
	}
	u := -RetryJitterFraction + 2*RetryJitterFraction*f
	baseMs := base.Milliseconds()
	jitterMs := int64(math.Round(u * float64(baseMs)))
	delay := time.Duration(baseMs+jitterMs) * time.Millisecond
	if delay < 0 {
		delay = 0
	}
	return RetryBackoff{
		BaseDelay:   base,
		Delay:       delay,
		BaseDelayMs: baseMs,
		JitterMs:    jitterMs,
		NextRunAt:   decisionTime.Add(delay).UTC(),
	}, nil
}

// FailureDecision is the retry outcome for a failed Attempt.
type FailureDecision struct {
	// Retry is true when the Task moves to retry_wait.
	Retry bool
	// RetryExhausted is true when the error code is retryable but the Attempt
	// number has reached max_attempts; the Task fails with the original
	// error_code and events record retry_exhausted=true.
	RetryExhausted bool
}

// DecideFailure applies the failure classification and retry boundary
// (design D5): only retryable codes retry, and only while
// attempt_no < maxAttempts.
func DecideFailure(errorCode string, attemptNo, maxAttempts int32, retryOnProcessExit bool) FailureDecision {
	if !IsRetryableErrorCode(errorCode, retryOnProcessExit) {
		return FailureDecision{}
	}
	if attemptNo >= maxAttempts {
		return FailureDecision{RetryExhausted: true}
	}
	return FailureDecision{Retry: true}
}
