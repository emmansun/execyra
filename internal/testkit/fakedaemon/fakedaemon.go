package fakedaemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	defaultVersion        = "1.0.0"
	defaultProvider       = "codex"
	defaultAvailableSlots = 1
	defaultHTTPTimeout    = 30 * time.Second
)

// Config configures a FakeDaemon. Zero values take sensible defaults: Version
// "1.0.0", Providers ["codex"], AvailableSlots 1 and a 30s HTTP timeout. When
// IncarnationID is zero a fresh UUIDv7 is generated. An empty DaemonID omits
// daemon_id from request bodies (the token-bound identity is used); an empty
// Token omits the Authorization header.
type Config struct {
	BaseURL        string
	DaemonID       string
	Token          string
	Version        string
	Capabilities   json.RawMessage
	Providers      []string
	AvailableSlots int
	IncarnationID  uuid.UUID
	HTTPClient     *http.Client
	// ClockOffset is a purely local clock skew reported by Now(). It is never
	// sent to the server and never affects token issuance or expiry decisions.
	ClockOffset time.Duration
}

// Daemon is a pure HTTP client that behaves like a daemon agent: every
// interaction is an HTTP call to the real internal API. It never writes
// business tables directly and never spawns external processes.
type Daemon struct {
	cfg     Config
	baseURL string
	client  *http.Client

	mu            sync.Mutex
	incarnationID uuid.UUID
	previous      []uuid.UUID
	lease         *Lease
	lastClaim     *claimSnapshot
	exchanges     []Exchange
	clockOffset   time.Duration

	hbMu     sync.Mutex
	hbPaused bool
	hbCancel context.CancelFunc
	hbDone   chan struct{}
}

type claimSnapshot struct {
	request   claimWireRequest
	authToken string
}

// New validates cfg, applies defaults and returns a new Daemon. It does not
// contact the API; call Register and Claim explicitly.
func New(cfg Config) (*Daemon, error) {
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if cfg.BaseURL == "" {
		return nil, errors.New("fakedaemon: BaseURL is required")
	}
	if cfg.Version == "" {
		cfg.Version = defaultVersion
	}
	if cfg.Providers == nil {
		cfg.Providers = []string{defaultProvider}
	}
	cfg.Providers = cloneStrings(cfg.Providers)
	cfg.Capabilities = cloneCapabilities(cfg.Capabilities)
	if cfg.AvailableSlots == 0 {
		cfg.AvailableSlots = defaultAvailableSlots
	}
	if cfg.AvailableSlots < 0 {
		return nil, fmt.Errorf("fakedaemon: AvailableSlots must be >= 0, got %d", cfg.AvailableSlots)
	}
	if cfg.IncarnationID == uuid.Nil {
		cfg.IncarnationID = newUUIDv7()
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: defaultHTTPTimeout}
	}
	return &Daemon{
		cfg:           cfg,
		baseURL:       cfg.BaseURL,
		client:        client,
		incarnationID: cfg.IncarnationID,
		clockOffset:   cfg.ClockOffset,
	}, nil
}

// MustNew is New that panics on invalid configuration.
func MustNew(cfg Config) *Daemon {
	d, err := New(cfg)
	if err != nil {
		panic(err)
	}
	return d
}

func newUUIDv7() uuid.UUID {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.New()
	}
	return id
}

// IncarnationID returns the current incarnation id.
func (d *Daemon) IncarnationID() uuid.UUID {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.incarnationID
}

// PreviousIncarnations returns a copy of the retired incarnations recorded by
// SetIncarnationID/NewIncarnation/successful RegisterWith calls, oldest first.
func (d *Daemon) PreviousIncarnations() []uuid.UUID {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]uuid.UUID(nil), d.previous...)
}

// SetIncarnationID switches the current incarnation, recording the previous
// one as retired. It performs no HTTP call; the new incarnation must still
// Register (or present the id via options) to act on the service.
func (d *Daemon) SetIncarnationID(id uuid.UUID) {
	d.activateIncarnation(id)
}

// NewIncarnation generates a fresh UUIDv7, makes it the current incarnation
// and returns it. The previous incarnation is recorded for stale-incarnation
// requests. It performs no HTTP call.
func (d *Daemon) NewIncarnation() uuid.UUID {
	id := newUUIDv7()
	d.activateIncarnation(id)
	return id
}

func (d *Daemon) activateIncarnation(id uuid.UUID) {
	if id == uuid.Nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.incarnationID == id {
		return
	}
	if d.incarnationID != uuid.Nil && !containsUUID(d.previous, d.incarnationID) {
		d.previous = append(d.previous, d.incarnationID)
	}
	if containsUUID(d.previous, id) {
		filtered := make([]uuid.UUID, 0, len(d.previous)-1)
		for _, prev := range d.previous {
			if prev != id {
				filtered = append(filtered, prev)
			}
		}
		d.previous = filtered
	}
	d.incarnationID = id
}

func containsUUID(ids []uuid.UUID, id uuid.UUID) bool {
	for _, candidate := range ids {
		if candidate == id {
			return true
		}
	}
	return false
}

// Register sends POST /internal/daemons/register using the current incarnation
// and default metadata.
func (d *Daemon) Register() *Response {
	return d.RegisterWith(RegisterOptions{})
}

// RegisterWith sends a register request with overrides. On 200 the responding
// incarnation becomes the current one (the previous current moves to
// PreviousIncarnations). On any error the current incarnation is unchanged.
func (d *Daemon) RegisterWith(opts RegisterOptions) *Response {
	incarnationID := d.IncarnationID()
	if opts.IncarnationID != nil {
		incarnationID = *opts.IncarnationID
	}
	version := d.cfg.Version
	if opts.Version != nil {
		version = *opts.Version
	}
	capabilities := d.cfg.Capabilities
	if opts.Capabilities != nil {
		capabilities = opts.Capabilities
	}
	providers := d.cfg.Providers
	if opts.Providers != nil {
		providers = opts.Providers
	}
	authToken := d.cfg.Token
	if opts.AuthToken != nil {
		authToken = *opts.AuthToken
	}
	req := registerWireRequest{
		DaemonID:      cloneStringPtr(opts.DaemonID),
		IncarnationID: incarnationID.String(),
		Version:       version,
		Capabilities:  cloneCapabilities(capabilities),
		Providers:     cloneStrings(providers),
	}
	resp := d.doJSON(http.MethodPost, "/internal/daemons/register", authToken, req)
	if resp.Err == nil && resp.StatusCode == http.StatusOK {
		d.activateIncarnation(incarnationID)
	}
	return resp
}

// Claim sends a claim request with a fresh UUIDv7 request_id using current
// defaults.
func (d *Daemon) Claim() *Response {
	return d.ClaimWith(ClaimOptions{})
}

// ClaimWithRequestID sends a claim request with an explicit request_id.
func (d *Daemon) ClaimWithRequestID(requestID string) *Response {
	return d.ClaimWith(ClaimOptions{RequestID: &requestID})
}

// ClaimWith sends a claim request with overrides. The full wire request is
// remembered so ReplayLastClaim can resend it byte-for-byte. On 200 the
// returned lease is stored as the current lease; on 204 or any error the
// current lease is left untouched.
func (d *Daemon) ClaimWith(opts ClaimOptions) *Response {
	incarnationID := d.IncarnationID()
	if opts.IncarnationID != nil {
		incarnationID = *opts.IncarnationID
	}
	requestID := newUUIDv7().String()
	if opts.RequestID != nil {
		requestID = *opts.RequestID
	}
	version := d.cfg.Version
	if opts.Version != nil {
		version = *opts.Version
	}
	capabilities := d.cfg.Capabilities
	if opts.Capabilities != nil {
		capabilities = opts.Capabilities
	}
	providers := d.cfg.Providers
	if opts.Providers != nil {
		providers = opts.Providers
	}
	slots := d.cfg.AvailableSlots
	if opts.AvailableSlots != nil {
		slots = *opts.AvailableSlots
	}
	authToken := d.cfg.Token
	if opts.AuthToken != nil {
		authToken = *opts.AuthToken
	}
	req := claimWireRequest{
		DaemonID:       cloneStringPtr(opts.DaemonID),
		RequestID:      requestID,
		IncarnationID:  incarnationID.String(),
		Version:        version,
		Capabilities:   cloneCapabilities(capabilities),
		Providers:      cloneStrings(providers),
		AvailableSlots: slots,
	}
	return d.sendClaim(req, authToken, true)
}

// ReplayLastClaim resends the last Claim wire request (same request_id,
// incarnation_id, metadata and bearer token) without generating a new
// request_id. Useful for replaying a claim before Start (200 identical lease)
// or after settlement/reassignment (409 CLAIM_SETTLED/CLAIM_EXPIRED or
// conflict codes).
func (d *Daemon) ReplayLastClaim() *Response {
	d.mu.Lock()
	snap := d.lastClaim
	var req claimWireRequest
	var authToken string
	if snap != nil {
		req = cloneClaimWire(snap.request)
		authToken = snap.authToken
	}
	d.mu.Unlock()
	if snap == nil {
		return &Response{Err: errors.New("fakedaemon: no claim request to replay")}
	}
	return d.sendClaim(req, authToken, false)
}

// LastClaimRequestID returns the request_id of the last Claim (or replay), if
// any was sent.
func (d *Daemon) LastClaimRequestID() (uuid.UUID, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lastClaim == nil {
		return uuid.Nil, false
	}
	id, err := uuid.Parse(d.lastClaim.request.RequestID)
	if err != nil {
		return uuid.Nil, true
	}
	return id, true
}

func (d *Daemon) sendClaim(req claimWireRequest, authToken string, remember bool) *Response {
	if remember {
		d.mu.Lock()
		d.lastClaim = &claimSnapshot{request: cloneClaimWire(req), authToken: authToken}
		d.mu.Unlock()
	}
	resp := d.doJSON(http.MethodPost, "/internal/claims", authToken, req)
	if resp.Err == nil && resp.StatusCode == http.StatusOK {
		var lease Lease
		if err := json.Unmarshal(resp.Body, &lease); err != nil {
			// The previous lease is left untouched; surface the decode
			// failure on the Response so callers do not mistake an
			// unreadable 200 for a successful claim.
			resp.Err = fmt.Errorf("fakedaemon: decode claim response: %w", err)
		} else {
			if id, err := uuid.Parse(req.RequestID); err == nil {
				lease.RequestID = id
			}
			if id, err := uuid.Parse(req.IncarnationID); err == nil {
				lease.IncarnationID = id
			}
			d.mu.Lock()
			d.lease = &lease
			d.mu.Unlock()
		}
	}
	return resp
}

// CurrentLease returns a copy of the most recently acquired lease, or nil when
// none was acquired. The lease is kept after Complete so repeated and late
// Complete calls can replay the same credentials.
func (d *Daemon) CurrentLease() *Lease {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lease == nil {
		return nil
	}
	lease := *d.lease
	return &lease
}

// ClearLease forgets the current lease without any HTTP call.
func (d *Daemon) ClearLease() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lease = nil
}

type resolvedLease struct {
	attemptID     uuid.UUID
	incarnationID uuid.UUID
	epoch         int64
	token         string
	daemonID      *string
	authToken     string
}

func (d *Daemon) resolveLease(opts LeaseOptions) (resolvedLease, *Response) {
	d.mu.Lock()
	var lease Lease
	hasLease := d.lease != nil
	if hasLease {
		lease = *d.lease
	}
	currentIncarnation := d.incarnationID
	d.mu.Unlock()

	var r resolvedLease
	if hasLease {
		r.attemptID = lease.AttemptID
		r.incarnationID = lease.IncarnationID
		r.epoch = lease.Epoch
		r.token = lease.Token
	}
	if opts.AttemptID != nil {
		r.attemptID = *opts.AttemptID
	}
	if opts.IncarnationID != nil {
		r.incarnationID = *opts.IncarnationID
	}
	if r.incarnationID == uuid.Nil {
		r.incarnationID = currentIncarnation
	}
	if opts.Epoch != nil {
		r.epoch = *opts.Epoch
	}
	if opts.LeaseToken != nil {
		r.token = *opts.LeaseToken
	}
	r.daemonID = cloneStringPtr(opts.DaemonID)
	r.authToken = d.cfg.Token
	if opts.AuthToken != nil {
		r.authToken = *opts.AuthToken
	}
	if r.attemptID == uuid.Nil {
		return resolvedLease{}, &Response{Err: errors.New("fakedaemon: no current lease; provide AttemptID in LeaseOptions")}
	}
	if r.incarnationID == uuid.Nil {
		return resolvedLease{}, &Response{Err: errors.New("fakedaemon: incarnation_id is required")}
	}
	if r.token == "" {
		return resolvedLease{}, &Response{Err: errors.New("fakedaemon: lease token is required; claim first or provide LeaseToken")}
	}
	return r, nil
}

func attemptPath(attemptID uuid.UUID, action string) string {
	return "/internal/attempts/" + attemptID.String() + "/" + action
}

// Heartbeat sends a heartbeat for the current lease.
func (d *Daemon) Heartbeat() *Response {
	return d.HeartbeatWith(LeaseOptions{})
}

// HeartbeatWith sends a heartbeat with credential overrides (for example to
// present an old incarnation or stale token).
func (d *Daemon) HeartbeatWith(opts LeaseOptions) *Response {
	resolved, errResp := d.resolveLease(opts)
	if errResp != nil {
		return errResp
	}
	body := attemptControlWireRequest{
		DaemonID:      resolved.daemonID,
		IncarnationID: resolved.incarnationID.String(),
		Epoch:         resolved.epoch,
		Token:         resolved.token,
	}
	resp := d.doJSON(http.MethodPost, attemptPath(resolved.attemptID, "heartbeat"), resolved.authToken, body)
	if resp.Err == nil && resp.StatusCode == http.StatusOK {
		var hb HeartbeatResponse
		if err := json.Unmarshal(resp.Body, &hb); err != nil {
			resp.Err = fmt.Errorf("fakedaemon: decode heartbeat response: %w", err)
		} else {
			d.applyToCurrentLease(resolved, func(l *Lease) {
				l.ExpiresAt = hb.ExpiresAt
				l.CancelRequested = hb.CancelRequested
				l.TaskStatus = hb.TaskStatus
			})
		}
	}
	return resp
}

// Start sends a start for the current lease.
func (d *Daemon) Start() *Response {
	return d.StartWith(LeaseOptions{})
}

// StartWith sends a start with credential overrides.
func (d *Daemon) StartWith(opts LeaseOptions) *Response {
	resolved, errResp := d.resolveLease(opts)
	if errResp != nil {
		return errResp
	}
	body := attemptControlWireRequest{
		DaemonID:      resolved.daemonID,
		IncarnationID: resolved.incarnationID.String(),
		Epoch:         resolved.epoch,
		Token:         resolved.token,
	}
	resp := d.doJSON(http.MethodPost, attemptPath(resolved.attemptID, "start"), resolved.authToken, body)
	if resp.Err == nil && resp.StatusCode == http.StatusOK {
		var started StartResponse
		if err := json.Unmarshal(resp.Body, &started); err != nil {
			resp.Err = fmt.Errorf("fakedaemon: decode start response: %w", err)
		} else {
			d.applyToCurrentLease(resolved, func(l *Lease) {
				l.TaskStatus = started.TaskStatus
			})
		}
	}
	return resp
}

// Complete sends Complete with the given outcome for the current lease.
func (d *Daemon) Complete(outcome string) *Response {
	return d.CompleteWith(CompleteOptions{Outcome: outcome})
}

// CompleteWith sends a Complete request with overrides. The current lease is
// retained after completion so the caller can issue repeated, out-of-order, or
// late Complete calls with the same or overridden credentials. A 200 response
// body can be decoded with Response.DecodeCompletion.
func (d *Daemon) CompleteWith(opts CompleteOptions) *Response {
	resolved, errResp := d.resolveLease(opts.LeaseOptions)
	if errResp != nil {
		return errResp
	}
	body := completeWireRequest{
		DaemonID:          resolved.daemonID,
		IncarnationID:     resolved.incarnationID.String(),
		Epoch:             resolved.epoch,
		Token:             resolved.token,
		Outcome:           opts.Outcome,
		ErrorCode:         opts.ErrorCode,
		ExitCode:          opts.ExitCode,
		TerminationResult: opts.TerminationResult,
	}
	resp := d.doJSON(http.MethodPost, attemptPath(resolved.attemptID, "complete"), resolved.authToken, body)
	if resp.Err == nil && resp.StatusCode == http.StatusOK {
		var envelope CompletionEnvelope
		if err := json.Unmarshal(resp.Body, &envelope); err != nil {
			resp.Err = fmt.Errorf("fakedaemon: decode complete response: %w", err)
		} else if envelope.CurrentTaskStatus != "" {
			d.applyToCurrentLease(resolved, func(l *Lease) {
				l.TaskStatus = envelope.CurrentTaskStatus
			})
		}
	}
	return resp
}

func (d *Daemon) applyToCurrentLease(resolved resolvedLease, fn func(*Lease)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lease == nil {
		return
	}
	if d.lease.AttemptID != resolved.attemptID ||
		d.lease.IncarnationID != resolved.incarnationID ||
		d.lease.Epoch != resolved.epoch ||
		d.lease.Token != resolved.token {
		return
	}
	fn(d.lease)
}

// StartHeartbeat starts a background loop that sends a heartbeat every
// interval while a lease is held and heartbeats are not paused. Any previous
// loop is stopped first; concurrent calls leave exactly one loop running. The
// loop records exchanges like explicit calls.
func (d *Daemon) StartHeartbeat(interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	// Stop any existing loop and retry if a concurrent StartHeartbeat installed
	// a newer loop while we were waiting for the previous one to exit.
	for {
		d.hbMu.Lock()
		prevCancel, prevDone := d.hbCancel, d.hbDone
		if prevCancel == nil {
			break
		}
		d.hbCancel = nil
		d.hbDone = nil
		d.hbMu.Unlock()
		prevCancel()
		<-prevDone
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	d.hbCancel = cancel
	d.hbDone = done
	d.hbMu.Unlock()
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if d.HeartbeatPaused() {
					continue
				}
				if d.CurrentLease() == nil {
					continue
				}
				_ = d.Heartbeat()
			}
		}
	}()
}

// PauseHeartbeat suspends the background heartbeat loop without stopping it.
func (d *Daemon) PauseHeartbeat() {
	d.hbMu.Lock()
	defer d.hbMu.Unlock()
	d.hbPaused = true
}

// ResumeHeartbeat resumes a paused background heartbeat loop.
func (d *Daemon) ResumeHeartbeat() {
	d.hbMu.Lock()
	defer d.hbMu.Unlock()
	d.hbPaused = false
}

// HeartbeatPaused reports whether the background loop is currently paused.
func (d *Daemon) HeartbeatPaused() bool {
	d.hbMu.Lock()
	defer d.hbMu.Unlock()
	return d.hbPaused
}

// StopHeartbeat stops the background heartbeat loop and waits for it to exit.
// It is a no-op when no loop is running. If a heartbeat request is in flight,
// the wait is bounded by the daemon's HTTP client timeout.
func (d *Daemon) StopHeartbeat() {
	d.hbMu.Lock()
	cancel := d.hbCancel
	done := d.hbDone
	d.hbCancel = nil
	d.hbDone = nil
	d.hbMu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// SetClockOffset sets the purely local clock offset reported by Now(). It has
// no effect on requests, tokens, or any server decision.
func (d *Daemon) SetClockOffset(offset time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.clockOffset = offset
}

// ClockOffset returns the local clock offset.
func (d *Daemon) ClockOffset() time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.clockOffset
}

// Now returns the daemon's local view of the current time (wall clock plus
// local offset). It is never used for protocol decisions.
func (d *Daemon) Now() time.Time {
	return time.Now().UTC().Add(d.ClockOffset())
}

// Exchanges returns a deep copy of all recorded request/response pairs in
// call order.
func (d *Daemon) Exchanges() []Exchange {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]Exchange, len(d.exchanges))
	for i, ex := range d.exchanges {
		ex.RequestBody = cloneRaw(ex.RequestBody)
		ex.ResponseBody = cloneRaw(ex.ResponseBody)
		out[i] = ex
	}
	return out
}

// ExchangeCount returns the number of recorded exchanges.
func (d *Daemon) ExchangeCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.exchanges)
}

// LastExchange returns a copy of the most recent exchange, if any.
func (d *Daemon) LastExchange() (Exchange, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.exchanges) == 0 {
		return Exchange{}, false
	}
	ex := d.exchanges[len(d.exchanges)-1]
	ex.RequestBody = cloneRaw(ex.RequestBody)
	ex.ResponseBody = cloneRaw(ex.ResponseBody)
	return ex, true
}

// ClearExchanges clears the recorded exchanges.
func (d *Daemon) ClearExchanges() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.exchanges = nil
}

func (d *Daemon) recordExchange(ex Exchange) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.exchanges = append(d.exchanges, ex)
}

func (d *Daemon) doJSON(method, path, authToken string, body any) *Response {
	var payload []byte
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return &Response{
				Err: fmt.Errorf("fakedaemon: marshal %s %s request: %w", method, path, err),
				At:  time.Now().UTC(),
			}
		}
		payload = encoded
	}
	var reader io.Reader
	if payload != nil {
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequest(method, d.baseURL+path, reader)
	if err != nil {
		return &Response{
			Err: fmt.Errorf("fakedaemon: build %s %s request: %w", method, path, err),
			At:  time.Now().UTC(),
		}
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if authToken != "" {
		req.Header.Set("Authorization", "Bearer "+authToken)
	}
	at := time.Now().UTC()
	httpResp, err := d.client.Do(req)
	if err != nil {
		d.recordExchange(Exchange{
			At:          at,
			Method:      method,
			Path:        path,
			RequestBody: cloneRaw(payload),
		})
		return &Response{
			Err: fmt.Errorf("fakedaemon: %s %s: %w", method, path, err),
			At:  at,
		}
	}
	defer httpResp.Body.Close()
	raw, readErr := io.ReadAll(httpResp.Body)
	out := &Response{
		StatusCode: httpResp.StatusCode,
		Header:     httpResp.Header.Clone(),
		Body:       raw,
		At:         time.Now().UTC(),
	}
	if readErr != nil {
		out.Err = fmt.Errorf("fakedaemon: read %s %s response: %w", method, path, readErr)
	}
	if httpResp.StatusCode >= http.StatusBadRequest {
		out.Error = parseErrorBody(raw)
	}
	d.recordExchange(Exchange{
		At:           at,
		Method:       method,
		Path:         path,
		RequestBody:  cloneRaw(payload),
		StatusCode:   httpResp.StatusCode,
		ResponseBody: cloneRaw(raw),
		ErrorCode:    out.ErrorCode(),
	})
	return out
}

func parseErrorBody(raw []byte) *ErrorBody {
	var env errorEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil
	}
	if env.Error.Code == "" && env.Error.Message == "" {
		return nil
	}
	body := env.Error
	return &body
}
