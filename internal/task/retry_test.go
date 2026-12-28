package task_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/emmansun/execyra/internal/task"
)

type fixedJitter float64

func (f fixedJitter) Float64() float64 { return float64(f) }

func TestIsRetryableErrorCode(t *testing.T) {
	t.Parallel()

	cases := []struct {
		code               string
		retryOnProcessExit bool
		want               bool
	}{
		{task.ErrorCodeLeaseExpired, false, true},
		{task.ErrorCodeLeaseExpired, true, true},
		{task.ErrorCodeTransient, false, true},
		{task.ErrorCodeProviderError, false, true},
		{task.ErrorCodeTimeout, false, true},
		{task.ErrorCodeProcessExit, true, true},
		{task.ErrorCodeProcessExit, false, false},
		{task.ErrorCodeSetupError, true, false},
		{task.ErrorCodeValidation, true, false},
		{task.ErrorCodeInvalidConfig, true, false},
		{task.ErrorCodeAuthFailed, true, false},
		{task.ErrorCodeCancelled, true, false},
		{task.ErrorCodeKillFailed, true, false},
		{task.ErrorCodeCancelUnconfirmed, true, false},
		{"", true, false},
		{"unknown_code", true, false},
	}
	for _, tc := range cases {
		if got := task.IsRetryableErrorCode(tc.code, tc.retryOnProcessExit); got != tc.want {
			t.Errorf("IsRetryableErrorCode(%q, %v) = %v, want %v", tc.code, tc.retryOnProcessExit, got, tc.want)
		}
	}
}

func TestRetryBaseDelay(t *testing.T) {
	t.Parallel()

	for _, bad := range []int32{0, -1} {
		if _, err := task.RetryBaseDelay(bad); err == nil {
			t.Errorf("RetryBaseDelay(%d) error = nil, want error", bad)
		}
	}
	cases := []struct {
		attemptNo int32
		want      time.Duration
	}{
		{1, 30 * time.Second},
		{2, 120 * time.Second},
		{3, 300 * time.Second}, // 480s capped to 300s
		{4, 300 * time.Second},
		{5, 300 * time.Second},
	}
	for _, tc := range cases {
		got, err := task.RetryBaseDelay(tc.attemptNo)
		if err != nil {
			t.Fatalf("RetryBaseDelay(%d): %v", tc.attemptNo, err)
		}
		if got != tc.want {
			t.Errorf("RetryBaseDelay(%d) = %v, want %v", tc.attemptNo, got, tc.want)
		}
	}
}

func TestComputeRetryBackoffEndpoints(t *testing.T) {
	t.Parallel()

	decisionTime := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		attemptNo  int32
		jitter     float64
		wantBase   time.Duration
		wantJitter int64
		wantDelay  time.Duration
	}{
		{"n=1 u=-0.2", 1, 0, 30 * time.Second, -6000, 24 * time.Second},
		{"n=1 u=0", 1, 0.5, 30 * time.Second, 0, 30 * time.Second},
		{"n=1 u=+0.2", 1, 1, 30 * time.Second, 6000, 36 * time.Second},
		{"n=2 u=-0.2", 2, 0, 120 * time.Second, -24000, 96 * time.Second},
		{"n=2 u=+0.2", 2, 1, 120 * time.Second, 24000, 144 * time.Second},
		{"n=3 u=-0.2 capped", 3, 0, 300 * time.Second, -60000, 240 * time.Second},
		{"n=3 u=+0.2 capped", 3, 1, 300 * time.Second, 60000, 360 * time.Second},
		{"n=4 u=0 capped", 4, 0.5, 300 * time.Second, 0, 300 * time.Second},
		{"jitter below range clamped", 1, -1, 30 * time.Second, -6000, 24 * time.Second},
		{"jitter above range clamped", 1, 2, 30 * time.Second, 6000, 36 * time.Second},
		{"jitter NaN clamped", 1, math.NaN(), 30 * time.Second, -6000, 24 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := task.ComputeRetryBackoff(tc.attemptNo, decisionTime, fixedJitter(tc.jitter))
			if err != nil {
				t.Fatalf("ComputeRetryBackoff: %v", err)
			}
			if got.BaseDelay != tc.wantBase || got.BaseDelayMs != tc.wantBase.Milliseconds() {
				t.Errorf("base = %v/%dms, want %v", got.BaseDelay, got.BaseDelayMs, tc.wantBase)
			}
			if got.JitterMs != tc.wantJitter {
				t.Errorf("jitter_ms = %d, want %d", got.JitterMs, tc.wantJitter)
			}
			if got.Delay != tc.wantDelay {
				t.Errorf("delay = %v, want %v", got.Delay, tc.wantDelay)
			}
			wantNext := decisionTime.Add(tc.wantDelay)
			if !got.NextRunAt.Equal(wantNext) || got.NextRunAt.Location() != time.UTC {
				t.Errorf("next_run_at = %v, want %v UTC", got.NextRunAt, wantNext)
			}
		})
	}
}

func TestComputeRetryBackoffRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	decisionTime := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	if _, err := task.ComputeRetryBackoff(1, decisionTime, nil); err == nil {
		t.Error("nil jitter: error = nil, want error")
	}
	if _, err := task.ComputeRetryBackoff(1, time.Time{}, fixedJitter(0.5)); err == nil {
		t.Error("zero decision time: error = nil, want error")
	}
	if _, err := task.ComputeRetryBackoff(0, decisionTime, fixedJitter(0.5)); err == nil {
		t.Error("attempt_no=0: error = nil, want error")
	}
}

func TestSeededJitterReproducible(t *testing.T) {
	t.Parallel()

	decisionTime := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	first, err := task.ComputeRetryBackoff(1, decisionTime, task.NewSeededJitter(42))
	if err != nil {
		t.Fatalf("first ComputeRetryBackoff: %v", err)
	}
	second, err := task.ComputeRetryBackoff(1, decisionTime, task.NewSeededJitter(42))
	if err != nil {
		t.Fatalf("second ComputeRetryBackoff: %v", err)
	}
	if first != second {
		t.Fatalf("same seed produced different backoff: %+v vs %+v", first, second)
	}
	if first.JitterMs < -6000 || first.JitterMs > 6000 {
		t.Fatalf("jitter_ms = %d, want within [-6000, 6000]", first.JitterMs)
	}
	if first.Delay < 24*time.Second || first.Delay > 36*time.Second {
		t.Fatalf("delay = %v, want within [24s, 36s]", first.Delay)
	}
}

func TestDecideFailure(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name               string
		errorCode          string
		attemptNo          int32
		maxAttempts        int32
		retryOnProcessExit bool
		want               task.FailureDecision
	}{
		{"retryable below max", task.ErrorCodeTimeout, 1, 3, false, task.FailureDecision{Retry: true}},
		{"retryable at max", task.ErrorCodeTimeout, 3, 3, false, task.FailureDecision{RetryExhausted: true}},
		{"retryable above max", task.ErrorCodeTimeout, 4, 3, false, task.FailureDecision{RetryExhausted: true}},
		{"non-retryable below max", task.ErrorCodeSetupError, 1, 3, true, task.FailureDecision{}},
		{"auth failed", task.ErrorCodeAuthFailed, 1, 3, true, task.FailureDecision{}},
		{"kill failed never retries", task.ErrorCodeKillFailed, 1, 3, true, task.FailureDecision{}},
		{"cancel unconfirmed never retries", task.ErrorCodeCancelUnconfirmed, 1, 3, true, task.FailureDecision{}},
		{"cancelled never retries", task.ErrorCodeCancelled, 1, 3, true, task.FailureDecision{}},
		{"unknown code never retries", "bogus", 1, 3, true, task.FailureDecision{}},
		{"empty code never retries", "", 1, 3, true, task.FailureDecision{}},
		{"process_exit enabled", task.ErrorCodeProcessExit, 1, 3, true, task.FailureDecision{Retry: true}},
		{"process_exit disabled", task.ErrorCodeProcessExit, 1, 3, false, task.FailureDecision{}},
		{"lease_expired retryable", task.ErrorCodeLeaseExpired, 1, 3, false, task.FailureDecision{Retry: true}},
		{"max_attempts 5 third failure retries", task.ErrorCodeTimeout, 3, 5, false, task.FailureDecision{Retry: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := task.DecideFailure(tc.errorCode, tc.attemptNo, tc.maxAttempts, tc.retryOnProcessExit)
			if got != tc.want {
				t.Errorf("DecideFailure = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// Compile-time guard that the documented sentinel error codes stay exported as
// strings usable by scheduler error mapping.
func TestErrorCodeConstants(t *testing.T) {
	t.Parallel()

	want := map[string]string{
		"kill_failed":        task.ErrorCodeKillFailed,
		"cancel_unconfirmed": task.ErrorCodeCancelUnconfirmed,
		"lease_expired":      task.ErrorCodeLeaseExpired,
		"cancelled":          task.ErrorCodeCancelled,
	}
	for expected, got := range want {
		if got != expected {
			t.Errorf("error code constant = %q, want %q", got, expected)
		}
	}
	if errors.Is(nil, errors.New("x")) {
		t.Fatal("unreachable")
	}
}
