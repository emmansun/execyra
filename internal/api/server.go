package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
)

const (
	defaultMaxBodyBytes      int64 = 1 << 20
	defaultMaxConcurrentReqs       = 256
	defaultTaskListLimit           = scheduler.DefaultAdminListLimit
	defaultEventListLimit          = scheduler.DefaultAdminEventListLimit
	maxListLimit                   = scheduler.MaxAdminListLimit
)

// Options configures the HTTP API server. All services and the DB handle are
// required; they are wired to the same PostgreSQL pool in production.
type Options struct {
	Logger     *slog.Logger
	DB         store.Beginner
	Daemons    *scheduler.DaemonService
	Claims     *scheduler.ClaimService
	Heartbeats *scheduler.HeartbeatService
	Starts     *scheduler.StartService
	Completes  *scheduler.CompleteService
	Admin      *scheduler.AdminService

	EnabledProviders   map[string]struct{}
	RepoAllowlist      []string
	DefaultMaxAttempts int

	// MaxConcurrentRequests bounds in-flight requests (429 when full).
	// Zero selects the default (256).
	MaxConcurrentRequests int
	// MaxBodyBytes bounds every JSON request body (413 when exceeded).
	// Zero selects the default (1 MiB).
	MaxBodyBytes int64
}

// Server is the execyra-api HTTP handler implementing the management plane
// (/v1/*) and the daemon internal plane (/internal/*), tasks 6.1-6.8.
type Server struct {
	logger             *slog.Logger
	db                 store.Beginner
	daemons            *scheduler.DaemonService
	claims             *scheduler.ClaimService
	heartbeats         *scheduler.HeartbeatService
	starts             *scheduler.StartService
	completes          *scheduler.CompleteService
	admin              *scheduler.AdminService
	enabledProviders   map[string]struct{}
	repoAllowlist      map[string]struct{}
	defaultMaxAttempts int
	sem                chan struct{}
	maxBodyBytes       int64
	mux                *http.ServeMux
}

// NewServer validates opts and registers all routes.
func NewServer(opts Options) (*Server, error) {
	if opts.DB == nil {
		return nil, errors.New("api: DB is required")
	}
	if opts.Daemons == nil {
		return nil, errors.New("api: Daemons service is required")
	}
	if opts.Claims == nil {
		return nil, errors.New("api: Claims service is required")
	}
	if opts.Heartbeats == nil {
		return nil, errors.New("api: Heartbeats service is required")
	}
	if opts.Starts == nil {
		return nil, errors.New("api: Starts service is required")
	}
	if opts.Completes == nil {
		return nil, errors.New("api: Completes service is required")
	}
	if opts.Admin == nil {
		return nil, errors.New("api: Admin service is required")
	}
	if len(opts.EnabledProviders) == 0 {
		return nil, errors.New("api: at least one enabled provider is required")
	}
	enabled := make(map[string]struct{}, len(opts.EnabledProviders))
	for p := range opts.EnabledProviders {
		if p == "" {
			return nil, errors.New("api: enabled provider must not be empty")
		}
		enabled[p] = struct{}{}
	}
	allowlist := make(map[string]struct{}, len(opts.RepoAllowlist))
	for _, entry := range opts.RepoAllowlist {
		host := strings.ToLower(strings.TrimSpace(entry))
		if host == "" {
			continue
		}
		allowlist[host] = struct{}{}
	}
	if len(allowlist) == 0 {
		return nil, errors.New("api: repo allowlist must not be empty")
	}
	maxAttempts := opts.DefaultMaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 3
	}
	if maxAttempts < 1 || maxAttempts > 10 {
		return nil, errors.New("api: DefaultMaxAttempts must be between 1 and 10")
	}
	maxConcurrent := opts.MaxConcurrentRequests
	if maxConcurrent <= 0 {
		maxConcurrent = defaultMaxConcurrentReqs
	}
	maxBody := opts.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultMaxBodyBytes
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	s := &Server{
		logger:             logger,
		db:                 opts.DB,
		daemons:            opts.Daemons,
		claims:             opts.Claims,
		heartbeats:         opts.Heartbeats,
		starts:             opts.Starts,
		completes:          opts.Completes,
		admin:              opts.Admin,
		enabledProviders:   enabled,
		repoAllowlist:      allowlist,
		defaultMaxAttempts: maxAttempts,
		sem:                make(chan struct{}, maxConcurrent),
		maxBodyBytes:       maxBody,
		mux:                http.NewServeMux(),
	}

	s.mux.HandleFunc("POST /v1/tasks", s.handleCreateTask)
	s.mux.HandleFunc("GET /v1/tasks", s.handleListTasks)
	s.mux.HandleFunc("GET /v1/tasks/{id}", s.handleGetTask)
	s.mux.HandleFunc("POST /v1/tasks/{id}/cancel", s.handleCancelTask)
	s.mux.HandleFunc("GET /v1/tasks/{id}/events", s.handleListTaskEvents)
	s.mux.HandleFunc("GET /v1/daemons", s.handleListDaemons)

	s.mux.HandleFunc("POST /internal/daemons/register", s.handleRegisterDaemon)
	s.mux.HandleFunc("POST /internal/claims", s.handleClaim)
	s.mux.HandleFunc("POST /internal/attempts/{id}/heartbeat", s.handleHeartbeat)
	s.mux.HandleFunc("POST /internal/attempts/{id}/start", s.handleStart)
	s.mux.HandleFunc("POST /internal/attempts/{id}/complete", s.handleComplete)
	s.mux.HandleFunc("POST /internal/attempts/{id}/events", s.handleUploadEvents)

	return s, nil
}

// ServeHTTP applies the request ID, panic recovery, access logging, body-free
// concurrency limiting and Bearer authentication/role scope before dispatch.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	requestID := normalizeRequestID(r.Header.Get("X-Request-ID"))
	r = r.WithContext(context.WithValue(r.Context(), requestIDContextKey{}, requestID))

	sw := newStatusWriter(w)
	sw.Header().Set("X-Request-ID", requestID)

	defer func() {
		if rec := recover(); rec != nil {
			s.logger.Error("panic while serving request",
				"request_id", requestID,
				"method", r.Method,
				"path", r.URL.Path,
				"panic_type", fmt.Sprintf("%T", rec),
			)
			if !sw.wroteHeader {
				writeError(sw, http.StatusInternalServerError, scheduler.CodeInternal, "internal error", nil)
			}
		}
		// Access log carries no headers, query string, token or body.
		s.logger.Info("http request",
			"request_id", requestID,
			"method", r.Method,
			"path", r.URL.Path,
			"status", sw.statusCode(),
			"duration_ms", time.Since(started).Milliseconds(),
		)
	}()

	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	default:
		sw.Header().Set("Retry-After", "1")
		writeError(sw, http.StatusTooManyRequests, CodeTooManyRequests, "too many concurrent requests", nil)
		return
	}

	scope := pathScopeFor(r.URL.Path)
	if scope != scopeNone {
		ident, authErr := s.authenticate(r)
		if authErr != nil {
			if authErr.HTTPStatus == http.StatusUnauthorized {
				sw.Header().Set("WWW-Authenticate", "Bearer")
			}
			s.writeServiceError(sw, r, authErr)
			return
		}
		requiredRole := "management"
		if scope == scopeDaemon {
			requiredRole = "daemon"
		}
		if ident.Role != requiredRole {
			writeError(sw, http.StatusForbidden, CodeForbidden, "token role is not allowed to access this endpoint", nil)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), identityContextKey{}, ident))
	}

	s.mux.ServeHTTP(sw, r)
}
