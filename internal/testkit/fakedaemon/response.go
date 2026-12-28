package fakedaemon

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
)

// ErrorBody is the unified error envelope payload.
type ErrorBody struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details"`
}

type errorEnvelope struct {
	Error ErrorBody `json:"error"`
}

// Response is the recorded result of one FakeDaemon HTTP call. Err is set only
// for transport/marshal failures; HTTP error statuses populate StatusCode and
// Error.
type Response struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	Error      *ErrorBody
	Err        error
	At         time.Time
}

// ErrorCode returns the unified error code when the response is an error
// envelope, otherwise "".
func (r *Response) ErrorCode() string {
	if r == nil || r.Error == nil {
		return ""
	}
	return r.Error.Code
}

// RequireStatus asserts the HTTP status code (and no transport error).
func (r *Response) RequireStatus(t *testing.T, want int) *Response {
	t.Helper()
	if r == nil {
		t.Fatalf("fakedaemon: nil response")
	}
	if r.Err != nil {
		t.Fatalf("fakedaemon: request failed: %v", r.Err)
	}
	if r.StatusCode != want {
		t.Fatalf("fakedaemon: status = %d, want %d (body %s)", r.StatusCode, want, string(r.Body))
	}
	return r
}

// RequireOK asserts HTTP 200.
func (r *Response) RequireOK(t *testing.T) *Response {
	t.Helper()
	return r.RequireStatus(t, http.StatusOK)
}

// RequireNoContent asserts HTTP 204.
func (r *Response) RequireNoContent(t *testing.T) *Response {
	t.Helper()
	return r.RequireStatus(t, http.StatusNoContent)
}

// RequireErrorCode asserts the unified error envelope carries wantCode,
// regardless of status.
func (r *Response) RequireErrorCode(t *testing.T, wantCode string) *Response {
	t.Helper()
	if r == nil {
		t.Fatalf("fakedaemon: nil response")
	}
	if r.Err != nil {
		t.Fatalf("fakedaemon: request failed: %v", r.Err)
	}
	if r.Error == nil || r.Error.Code != wantCode {
		t.Fatalf("fakedaemon: error code = %q, want %q (status %d, body %s)",
			r.ErrorCode(), wantCode, r.StatusCode, string(r.Body))
	}
	return r
}

// RequireError asserts both the HTTP status and the unified error code.
func (r *Response) RequireError(t *testing.T, wantStatus int, wantCode string) *Response {
	t.Helper()
	r.RequireStatus(t, wantStatus)
	return r.RequireErrorCode(t, wantCode)
}

// RequireConflict asserts HTTP 409 with wantCode (replay/conflict class).
func (r *Response) RequireConflict(t *testing.T, wantCode string) *Response {
	t.Helper()
	return r.RequireError(t, http.StatusConflict, wantCode)
}

// RequireStaleLease asserts HTTP 409 STALE_LEASE.
func (r *Response) RequireStaleLease(t *testing.T) *Response {
	t.Helper()
	return r.RequireConflict(t, CodeStaleLease)
}

// RequireStaleIncarnation asserts HTTP 409 STALE_INCARNATION.
func (r *Response) RequireStaleIncarnation(t *testing.T) *Response {
	t.Helper()
	return r.RequireConflict(t, CodeStaleIncarnation)
}

// Decode unmarshals the response body into dst.
func (r *Response) Decode(t *testing.T, dst any) *Response {
	t.Helper()
	if r == nil {
		t.Fatalf("fakedaemon: nil response")
	}
	if r.Err != nil {
		t.Fatalf("fakedaemon: request failed: %v", r.Err)
	}
	if err := json.Unmarshal(r.Body, dst); err != nil {
		t.Fatalf("fakedaemon: decode body %q: %v", string(r.Body), err)
	}
	return r
}

// DecodeLease decodes a 200 Claim response as a Lease.
func (r *Response) DecodeLease(t *testing.T) *Lease {
	t.Helper()
	var out Lease
	r.Decode(t, &out)
	return &out
}

// DecodeDaemonView decodes a 200 Register response.
func (r *Response) DecodeDaemonView(t *testing.T) *DaemonView {
	t.Helper()
	var out DaemonView
	r.Decode(t, &out)
	return &out
}

// DecodeHeartbeat decodes a 200 Heartbeat response.
func (r *Response) DecodeHeartbeat(t *testing.T) *HeartbeatResponse {
	t.Helper()
	var out HeartbeatResponse
	r.Decode(t, &out)
	return &out
}

// DecodeStart decodes a 200 Start response.
func (r *Response) DecodeStart(t *testing.T) *StartResponse {
	t.Helper()
	var out StartResponse
	r.Decode(t, &out)
	return &out
}

// DecodeCompletion decodes a 200 Complete response (committed or replayed
// result envelope).
func (r *Response) DecodeCompletion(t *testing.T) *CompletionEnvelope {
	t.Helper()
	var out CompletionEnvelope
	r.Decode(t, &out)
	return &out
}

// LeaseFrom decodes a 200 Claim response and attaches the client-side
// request_id/incarnation bookkeeping carried by the caller.
func (r *Response) LeaseFrom(t *testing.T, requestID, incarnationID uuid.UUID) *Lease {
	t.Helper()
	lease := r.DecodeLease(t)
	lease.RequestID = requestID
	lease.IncarnationID = incarnationID
	return lease
}
