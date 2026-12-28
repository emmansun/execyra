// Package pgapi provides an in-process execyra-api fixture wired to a real
// PostgreSQL schema from internal/testkit/pg. It lives in its own package so
// pg does not import internal/api or internal/scheduler (whose white-box test
// suites import pg).
package pgapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/emmansun/execyra/internal/api"
	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

const (
	minLeaseSecretBytes     = 32
	defaultAPIRequestBudget = 60 * time.Second
)

// APIConfig configures the in-process API fixture. Zero-valued fields take the
// defaults described in normalizeAPIConfig. A nil Quotas map selects default
// quotas (global=10, provider:codex=10); an empty non-nil map disables quota
// initialization. A nil BootstrapDaemonTokens slice seeds the two default
// daemons; an empty non-nil slice seeds none.
type APIConfig struct {
	LeaseSecret             []byte
	LeaseSecretPrevious     []byte
	LeaseKeyVersion         int
	LeasePreviousKeyVersion int
	LeaseTTL                time.Duration

	MaxAttemptsDefault        int
	DisableRetryOnProcessExit bool
	IdempotencyRetention      time.Duration

	EnabledProviders []string
	RepoAllowlist    []string

	Quotas    map[string]int
	QuotaSync bool

	BootstrapManagementToken string
	BootstrapDaemonTokens    []pg.DaemonToken

	// Jitter is injected into CompleteService and Reconciler. Nil selects a
	// deterministic zero-jitter source (Float64 returns 0.5).
	Jitter task.JitterSource

	ReconcilerBatchSize   int
	MaxConcurrentRequests int
	MaxBodyBytes          int64

	// MutateServerOptions, when set, may adjust api.Options before NewServer.
	MutateServerOptions func(*api.Options)
}

// LeaseSecrets returns the configured key_version -> secret map. Call on a
// normalized config (StartAPI normalizes its copy).
func (cfg APIConfig) LeaseSecrets() map[int][]byte {
	secrets := map[int][]byte{
		cfg.LeaseKeyVersion: append([]byte(nil), cfg.LeaseSecret...),
	}
	if len(cfg.LeaseSecretPrevious) > 0 {
		secrets[cfg.LeasePreviousKeyVersion] = append([]byte(nil), cfg.LeaseSecretPrevious...)
	}
	return secrets
}

type zeroJitter struct{}

func (zeroJitter) Float64() float64 { return 0.5 }

// API is an in-process execyra-api fixture wired to a real PostgreSQL schema.
// It runs the same startup checks as cmd/execyra-api (D16): quota
// initialization, quota/lease-key invariant verification, and token
// bootstrapping. Requests are served over a real local HTTP listener so the
// fixture can back FakeDaemon and concurrent HTTP race tests.
type API struct {
	DB     *pg.DB
	Config APIConfig
	// URL is the stable base URL of the fixture. It does not change on Restart.
	URL  string
	Logs *pg.LogBuffer

	client     *http.Client
	delegating *delegatingHandler
	httpServer *httptest.Server

	mu    sync.RWMutex
	state *apiState
}

type delegatingHandler struct {
	mu       sync.RWMutex
	next     http.Handler
	inflight sync.RWMutex
}

// set swaps the active handler after draining all in-flight requests, so the
// caller can safely close the resources (connection pool) backing the old
// handler once set returns.
func (h *delegatingHandler) set(next http.Handler) {
	h.inflight.Lock()
	defer h.inflight.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.next = next
}

func (h *delegatingHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.inflight.RLock()
	defer h.inflight.RUnlock()
	h.mu.RLock()
	next := h.next
	h.mu.RUnlock()
	next.ServeHTTP(w, r)
}

type apiState struct {
	pool         *pgxpool.Pool
	server       *api.Server
	tokenManager *scheduler.LeaseTokenManager
	daemons      *scheduler.DaemonService
	claims       *scheduler.ClaimService
	heartbeats   *scheduler.HeartbeatService
	starts       *scheduler.StartService
	completes    *scheduler.CompleteService
	admin        *scheduler.AdminService
	reconciler   *scheduler.Reconciler
}

// StartAPI builds an in-process API fixture over db, runs the D16 startup
// checks, and serves it on a random local HTTP port. The server, its database
// pool and listener are cleaned up automatically at test end.
func StartAPI(t *testing.T, db *pg.DB, cfg APIConfig) *API {
	t.Helper()
	if db == nil {
		t.Fatalf("pgapi.StartAPI: db is required")
	}
	cfg = normalizeAPIConfig(cfg)
	validateAPIConfig(t, cfg)

	a := &API{
		DB:         db,
		Config:     cfg,
		Logs:       &pg.LogBuffer{},
		client:     &http.Client{Timeout: defaultAPIRequestBudget},
		delegating: &delegatingHandler{},
	}
	state := a.buildState(t)
	a.state = state
	a.delegating.set(state.server)
	a.httpServer = httptest.NewServer(a.delegating)
	a.URL = a.httpServer.URL
	t.Cleanup(func() {
		a.httpServer.Close()
		a.mu.RLock()
		current := a.state
		a.mu.RUnlock()
		if current != nil && current.pool != nil {
			current.pool.Close()
		}
	})
	return a
}

func normalizeAPIConfig(cfg APIConfig) APIConfig {
	if len(cfg.LeaseSecret) == 0 {
		cfg.LeaseSecret = []byte(pg.DefaultLeaseSecret)
	}
	cfg.LeaseSecret = append([]byte(nil), cfg.LeaseSecret...)
	if len(cfg.LeaseSecretPrevious) > 0 {
		cfg.LeaseSecretPrevious = append([]byte(nil), cfg.LeaseSecretPrevious...)
	}
	if cfg.LeaseKeyVersion <= 0 {
		cfg.LeaseKeyVersion = 1
	}
	if len(cfg.LeaseSecretPrevious) > 0 && cfg.LeasePreviousKeyVersion == 0 {
		cfg.LeasePreviousKeyVersion = cfg.LeaseKeyVersion - 1
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 60 * time.Second
	}
	if cfg.MaxAttemptsDefault <= 0 {
		cfg.MaxAttemptsDefault = 3
	}
	if cfg.IdempotencyRetention <= 0 {
		cfg.IdempotencyRetention = 24 * time.Hour
	}
	if cfg.EnabledProviders == nil {
		cfg.EnabledProviders = []string{"qoder", "claude", "codex"}
	}
	cfg.EnabledProviders = append([]string(nil), cfg.EnabledProviders...)
	if cfg.RepoAllowlist == nil {
		cfg.RepoAllowlist = []string{"github.com", "gitlab.example.com"}
	}
	cfg.RepoAllowlist = append([]string(nil), cfg.RepoAllowlist...)
	if cfg.Quotas == nil {
		cfg.Quotas = map[string]int{
			"global":                         10,
			"provider:" + pg.DefaultProvider: 10,
		}
	}
	quotas := make(map[string]int, len(cfg.Quotas))
	for k, v := range cfg.Quotas {
		quotas[k] = v
	}
	cfg.Quotas = quotas
	if cfg.BootstrapManagementToken == "" {
		cfg.BootstrapManagementToken = pg.DefaultManagementToken
	}
	if cfg.BootstrapDaemonTokens == nil {
		cfg.BootstrapDaemonTokens = []pg.DaemonToken{
			{DaemonID: pg.DefaultDaemonID, Token: pg.DefaultDaemonToken},
			{DaemonID: pg.DefaultDaemonID2, Token: pg.DefaultDaemonToken2},
		}
	}
	cfg.BootstrapDaemonTokens = append([]pg.DaemonToken(nil), cfg.BootstrapDaemonTokens...)
	if cfg.ReconcilerBatchSize <= 0 {
		cfg.ReconcilerBatchSize = scheduler.DefaultReconcileBatchSize
	}
	return cfg
}

func validateAPIConfig(t *testing.T, cfg APIConfig) {
	t.Helper()
	if len(cfg.LeaseSecret) < minLeaseSecretBytes {
		t.Fatalf("pgapi.StartAPI: LeaseSecret must be at least %d bytes", minLeaseSecretBytes)
	}
	if cfg.LeaseKeyVersion < 1 {
		t.Fatalf("pgapi.StartAPI: LeaseKeyVersion must be >= 1")
	}
	if len(cfg.LeaseSecretPrevious) > 0 {
		if len(cfg.LeaseSecretPrevious) < minLeaseSecretBytes {
			t.Fatalf("pgapi.StartAPI: LeaseSecretPrevious must be at least %d bytes", minLeaseSecretBytes)
		}
		if cfg.LeasePreviousKeyVersion < 1 ||
			cfg.LeasePreviousKeyVersion == cfg.LeaseKeyVersion ||
			cfg.LeasePreviousKeyVersion > cfg.LeaseKeyVersion {
			t.Fatalf("pgapi.StartAPI: LeasePreviousKeyVersion (%d) must be >= 1, lower than LeaseKeyVersion (%d) and different from it",
				cfg.LeasePreviousKeyVersion, cfg.LeaseKeyVersion)
		}
	}
}

func (a *API) buildState(t *testing.T) *apiState {
	t.Helper()
	cfg := a.Config
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool := a.DB.NewPool(t)

	// D16 startup check order.
	if err := store.InitQuotas(ctx, pool, cfg.Quotas, cfg.QuotaSync); err != nil {
		t.Fatalf("pgapi.StartAPI: init quotas: %v", err)
	}
	if err := store.VerifyQuotaInvariants(ctx, pool); err != nil {
		t.Fatalf("pgapi.StartAPI: verify quota invariants: %v", err)
	}
	secrets := cfg.LeaseSecrets()
	if err := store.VerifyLeaseKeyInvariants(ctx, pool, secrets); err != nil {
		t.Fatalf("pgapi.StartAPI: verify lease key invariants: %v", err)
	}
	daemonTokens := make([]store.BootstrapDaemonToken, len(cfg.BootstrapDaemonTokens))
	for i, tok := range cfg.BootstrapDaemonTokens {
		daemonTokens[i] = store.BootstrapDaemonToken{DaemonID: tok.DaemonID, Token: tok.Token}
	}
	if err := store.BootstrapTokens(ctx, pool, store.BootstrapTokensParams{
		ManagementToken: cfg.BootstrapManagementToken,
		DaemonTokens:    daemonTokens,
	}); err != nil {
		t.Fatalf("pgapi.StartAPI: bootstrap tokens: %v", err)
	}

	tokenManager, err := scheduler.NewLeaseTokenManager(secrets, cfg.LeaseKeyVersion)
	if err != nil {
		t.Fatalf("pgapi.StartAPI: init lease token manager: %v", err)
	}
	jitter := cfg.Jitter
	if jitter == nil {
		jitter = zeroJitter{}
	}

	daemons := &scheduler.DaemonService{DB: pool}
	claims := &scheduler.ClaimService{DB: pool, Tokens: tokenManager, LeaseTTL: cfg.LeaseTTL}
	heartbeats := &scheduler.HeartbeatService{DB: pool, LeaseTTL: cfg.LeaseTTL}
	starts := &scheduler.StartService{DB: pool}
	completes := &scheduler.CompleteService{
		DB:                        pool,
		DisableRetryOnProcessExit: cfg.DisableRetryOnProcessExit,
		Jitter:                    jitter,
	}
	admin := &scheduler.AdminService{DB: pool, IdempotencyRetention: cfg.IdempotencyRetention}
	reconciler := &scheduler.Reconciler{DB: pool, Jitter: jitter, BatchSize: cfg.ReconcilerBatchSize}

	enabled := make(map[string]struct{}, len(cfg.EnabledProviders))
	for _, provider := range cfg.EnabledProviders {
		enabled[provider] = struct{}{}
	}
	logger := slog.New(slog.NewJSONHandler(a.Logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	opts := api.Options{
		Logger:                logger,
		DB:                    pool,
		Daemons:               daemons,
		Claims:                claims,
		Heartbeats:            heartbeats,
		Starts:                starts,
		Completes:             completes,
		Admin:                 admin,
		EnabledProviders:      enabled,
		RepoAllowlist:         cfg.RepoAllowlist,
		DefaultMaxAttempts:    cfg.MaxAttemptsDefault,
		MaxConcurrentRequests: cfg.MaxConcurrentRequests,
		MaxBodyBytes:          cfg.MaxBodyBytes,
	}
	if cfg.MutateServerOptions != nil {
		cfg.MutateServerOptions(&opts)
	}
	server, err := api.NewServer(opts)
	if err != nil {
		t.Fatalf("pgapi.StartAPI: build API server: %v", err)
	}
	return &apiState{
		pool:         pool,
		server:       server,
		tokenManager: tokenManager,
		daemons:      daemons,
		claims:       claims,
		heartbeats:   heartbeats,
		starts:       starts,
		completes:    completes,
		admin:        admin,
		reconciler:   reconciler,
	}
}

// Restart simulates an API process restart against the same schema: a new
// connection pool is opened, the D16 startup checks run again, new service
// instances and a new HTTP handler are built, and the old pool is closed. The
// externally visible URL stays the same because the listener delegates to the
// current handler. In-flight HTTP requests are drained before the handler is
// swapped, so Restart may be called concurrently with request traffic.
func (a *API) Restart(t *testing.T) *API {
	t.Helper()
	return a.RestartWithConfig(t, a.Config)
}

// RestartWithConfig is Restart with a new configuration (for example a lease
// key rotation): the same URL keeps serving with the new config, secrets and
// handler after draining in-flight requests.
func (a *API) RestartWithConfig(t *testing.T, cfg APIConfig) *API {
	t.Helper()
	cfg = normalizeAPIConfig(cfg)
	validateAPIConfig(t, cfg)
	a.Config = cfg
	state := a.buildState(t)
	a.mu.Lock()
	old := a.state
	a.state = state
	a.mu.Unlock()
	a.delegating.set(state.server)
	if old != nil && old.pool != nil {
		old.pool.Close()
	}
	return a
}

func (a *API) current() *apiState {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.state
}

// Reconciler returns the current Reconciler instance for direct ReconcileOnce
// calls.
func (a *API) Reconciler() *scheduler.Reconciler { return a.current().reconciler }

// ReconcileOnce runs one deterministic reconciliation pass on the current
// Reconciler instance.
func (a *API) ReconcileOnce(ctx context.Context) (scheduler.ReconcileResult, error) {
	return a.current().reconciler.ReconcileOnce(ctx)
}

// DaemonService returns the current DaemonService instance.
func (a *API) DaemonService() *scheduler.DaemonService { return a.current().daemons }

// ClaimService returns the current ClaimService instance.
func (a *API) ClaimService() *scheduler.ClaimService { return a.current().claims }

// HeartbeatService returns the current HeartbeatService instance.
func (a *API) HeartbeatService() *scheduler.HeartbeatService { return a.current().heartbeats }

// StartService returns the current StartService instance.
func (a *API) StartService() *scheduler.StartService { return a.current().starts }

// CompleteService returns the current CompleteService instance.
func (a *API) CompleteService() *scheduler.CompleteService { return a.current().completes }

// AdminService returns the current AdminService instance.
func (a *API) AdminService() *scheduler.AdminService { return a.current().admin }

// TokenManager returns the current lease token manager.
func (a *API) TokenManager() *scheduler.LeaseTokenManager { return a.current().tokenManager }

// HTTPResult is a captured HTTP response from API.Do.
type HTTPResult struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

// DecodeJSON unmarshals the response body into dst.
func (r *HTTPResult) DecodeJSON(t *testing.T, dst any) *HTTPResult {
	t.Helper()
	if err := json.Unmarshal(r.Body, dst); err != nil {
		t.Fatalf("decode response body %q: %v", string(r.Body), err)
	}
	return r
}

// ErrorCode extracts error.code from a unified error envelope, or "" when the
// body is not an error envelope.
func (r *HTTPResult) ErrorCode() string {
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(r.Body, &env)
	return env.Error.Code
}

// Do sends an HTTP request to the fixture and returns the full response. body
// may be nil or any value marshaled as JSON. token is sent as a Bearer token.
func (a *API) Do(t *testing.T, method, path, token string, body any) *HTTPResult {
	t.Helper()
	return a.DoWithHeaders(t, method, path, token, body, nil)
}

// DoWithHeaders is Do with extra request headers.
func (a *API) DoWithHeaders(t *testing.T, method, path, token string, body any, headers map[string]string) *HTTPResult {
	t.Helper()
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequest(method, a.URL+path, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := a.client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return &HTTPResult{
		StatusCode: resp.StatusCode,
		Header:     resp.Header.Clone(),
		Body:       raw,
	}
}
