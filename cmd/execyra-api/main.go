// Command execyra-api is the M1 API server entrypoint (design D16).
//
// Startup order:
//  1. parse EXECYRA_* config + flags
//  2. validate listen security (non-local requires TLS) and load the TLS config
//  3. bind the HTTP listener (fail fast before any database side effects)
//  4. connect pgxpool
//  5. optional migrations (--migrate)
//  6. quota initialization (default: only insert missing scopes; QUOTA_SYNC
//     updates existing limits without touching in_use)
//  7. VerifyQuotaInvariants (REPEATABLE READ READ ONLY snapshot, fail fast)
//  8. VerifyLeaseKeyInvariants (fail fast)
//  9. bootstrap tokens (hash-only)
//
// 10. reconciler goroutine (ReconcileOnce loop when enabled)
// 11. HTTP server (management + daemon internal API)
//
// Logs are JSON via log/slog and never contain tokens, secrets, instructions
// or database credentials.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/emmansun/execyra/internal/api"
	"github.com/emmansun/execyra/internal/config"
	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/migrations"
)

const (
	connectTimeout = 15 * time.Second
	migrateTimeout = 2 * time.Minute
	checkTimeout   = 30 * time.Second
	// shutdownTimeout is the graceful drain window. In-flight requests may
	// outlive it (ReadTimeout+WriteTimeout is longer); shutting down past the
	// window force-closes the remaining connections and logs a warning rather
	// than failing the process.
	shutdownTimeout = 15 * time.Second

	// HTTP server timeouts bound slow clients so they cannot hold the global
	// concurrency semaphore indefinitely. Every endpoint is a short DB-backed
	// operation, so a 30s read/write budget is generous.
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = 30 * time.Second
	httpWriteTimeout      = 30 * time.Second
	httpIdleTimeout       = 120 * time.Second
)

func main() {
	errLogger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(context.Background(), os.Args[1:], os.Environ(), os.Stdout); err != nil {
		errLogger.Error("execyra-api failed", "error", err.Error())
		os.Exit(1)
	}
}

// run parses configuration, performs startup checks and serves until ctx is
// cancelled (SIGINT/SIGTERM in production). All JSON logs go to logOut.
func run(ctx context.Context, args, environ []string, logOut io.Writer) error {
	cfg, err := config.Load(args, environ)
	if err != nil {
		return err
	}
	if logOut == nil {
		logOut = io.Discard
	}
	logger := slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", "execyra-api")

	if err := api.RegisterMetrics(prometheus.DefaultRegisterer); err != nil {
		var already prometheus.AlreadyRegisteredError
		if !errors.As(err, &already) {
			return fmt.Errorf("register metrics: %w", err)
		}
	}

	// Reject insecure non-local listeners and load the certificate before
	// touching the database so bad TLS config fails fast.
	if err := api.ValidateListenSecurity(cfg.ListenAddr, cfg.TLSCertFile, cfg.TLSKeyFile); err != nil {
		return redactError(err, cfg)
	}
	tlsConfig, err := api.LoadTLSConfig(cfg.TLSCertFile, cfg.TLSKeyFile)
	if err != nil {
		return redactError(err, cfg)
	}

	// Bind the listener before touching the database so an invalid or busy
	// address fails fast without running migrations or bootstrap side effects.
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return redactError(fmt.Errorf("listen on %s: %w", cfg.ListenAddr, err), cfg)
	}
	if tlsConfig != nil {
		ln = tls.NewListener(ln, tlsConfig)
	}
	defer func() { _ = ln.Close() }()

	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger.Info("starting execyra-api",
		"listen_addr", cfg.ListenAddr,
		"tls_enabled", tlsConfig != nil,
		"lease_key_version", cfg.LeaseCurrentKeyVersion,
		"lease_key_versions_configured", configuredKeyVersions(cfg.LeaseSecrets),
		"lease_ttl", cfg.LeaseTTL.String(),
		"reconciler_interval", cfg.ReconcilerInterval.String(),
		"reconciler_enabled", cfg.ReconcilerEnabled,
		"enabled_providers", cfg.EnabledProviders,
		"quota_sync", cfg.QuotaSync,
		"migrate", cfg.Migrate,
	)

	connectCtx, cancelConnect := context.WithTimeout(ctx, connectTimeout)
	pool, err := pgxpool.New(connectCtx, cfg.DatabaseURL)
	if err != nil {
		cancelConnect()
		return redactError(fmt.Errorf("create database pool: %w", err), cfg)
	}
	defer pool.Close()
	if err := pool.Ping(connectCtx); err != nil {
		cancelConnect()
		return redactError(fmt.Errorf("ping database: %w", err), cfg)
	}
	cancelConnect()

	if cfg.Migrate {
		var appliedCount int
		err := withTimeout(ctx, migrateTimeout, func(c context.Context) error {
			applied, migrateErr := migrations.Up(c, pool)
			if migrateErr != nil {
				return migrateErr
			}
			appliedCount = len(applied)
			return nil
		})
		if err != nil {
			return redactError(fmt.Errorf("apply migrations: %w", err), cfg)
		}
		logger.Info("migrations applied", "count", appliedCount)
	}

	if err := withTimeout(ctx, checkTimeout, func(c context.Context) error {
		return store.InitQuotas(c, pool, cfg.Quotas, cfg.QuotaSync)
	}); err != nil {
		return redactError(fmt.Errorf("init quotas: %w", err), cfg)
	}
	if err := withTimeout(ctx, checkTimeout, func(c context.Context) error {
		return store.VerifyQuotaInvariants(c, pool)
	}); err != nil {
		return redactError(fmt.Errorf("verify quota invariants: %w", err), cfg)
	}
	if err := withTimeout(ctx, checkTimeout, func(c context.Context) error {
		return store.VerifyLeaseKeyInvariants(c, pool, cfg.LeaseSecrets)
	}); err != nil {
		return redactError(fmt.Errorf("verify lease key invariants: %w", err), cfg)
	}

	daemonTokens := make([]store.BootstrapDaemonToken, 0, len(cfg.BootstrapDaemonTokens))
	for _, tok := range cfg.BootstrapDaemonTokens {
		daemonTokens = append(daemonTokens, store.BootstrapDaemonToken{DaemonID: tok.DaemonID, Token: tok.Token})
	}
	if err := withTimeout(ctx, checkTimeout, func(c context.Context) error {
		return store.BootstrapTokens(c, pool, store.BootstrapTokensParams{
			ManagementToken: cfg.BootstrapManagementToken,
			DaemonTokens:    daemonTokens,
		})
	}); err != nil {
		return redactError(fmt.Errorf("bootstrap tokens: %w", err), cfg)
	}
	logger.Info("startup checks passed", "bootstrap_daemon_tokens", len(daemonTokens))

	tokenManager, err := scheduler.NewLeaseTokenManager(cfg.LeaseSecrets, cfg.LeaseCurrentKeyVersion)
	if err != nil {
		return redactError(fmt.Errorf("init lease token manager: %w", err), cfg)
	}
	jitter := task.NewSeededJitter(time.Now().UnixNano())

	daemonService := &scheduler.DaemonService{DB: pool}
	claimService := &scheduler.ClaimService{
		DB:       pool,
		Tokens:   tokenManager,
		LeaseTTL: cfg.LeaseTTL,
	}
	heartbeatService := &scheduler.HeartbeatService{
		DB:       pool,
		LeaseTTL: cfg.LeaseTTL,
	}
	startService := &scheduler.StartService{DB: pool}
	completeService := &scheduler.CompleteService{
		DB:                        pool,
		DisableRetryOnProcessExit: !cfg.RetryOnProcessExit,
		Jitter:                    jitter,
	}
	adminService := &scheduler.AdminService{
		DB:                   pool,
		IdempotencyRetention: cfg.IdempotencyRetention,
	}

	if cfg.ReconcilerEnabled {
		reconciler := &scheduler.Reconciler{
			DB:        pool,
			Jitter:    jitter,
			BatchSize: scheduler.DefaultReconcileBatchSize,
		}
		scheduler.StartReconcilerLoop(ctx, reconciler, cfg.ReconcilerInterval, logger)
	}

	handler, err := api.NewServer(api.Options{
		Logger:             logger,
		DB:                 pool,
		Daemons:            daemonService,
		Claims:             claimService,
		Heartbeats:         heartbeatService,
		Starts:             startService,
		Completes:          completeService,
		Admin:              adminService,
		EnabledProviders:   cfg.EnabledProviderSet(),
		RepoAllowlist:      cfg.RepoAllowlist,
		DefaultMaxAttempts: cfg.MaxAttemptsDefault,
	})
	if err != nil {
		return redactError(fmt.Errorf("build API server: %w", err), cfg)
	}
	server := newHTTPServer(handler)
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(ln)
	}()
	logger.Info("http server listening", "addr", ln.Addr().String())

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return redactError(fmt.Errorf("http server: %w", err), cfg)
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	if err := shutdownHTTPServer(server, shutdownTimeout, logger); err != nil {
		return redactError(err, cfg)
	}
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return redactError(fmt.Errorf("http server: %w", err), cfg)
	}
	logger.Info("shutdown complete")
	return nil
}

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}
}

// shutdownHTTPServer drains active connections within timeout. A slow in-flight
// request can outlive the grace window, so an expired window force-closes the
// remaining connections and is logged as a warning instead of returning an
// error: a rolling restart must not report a crash (exit code 1).
func shutdownHTTPServer(server *http.Server, timeout time.Duration, logger *slog.Logger) error {
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), timeout)
	defer cancelShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		if !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("shutdown http server: %w", err)
		}
		logger.Warn("shutdown grace period expired; closing remaining connections",
			"shutdown_timeout", timeout.String())
		_ = server.Close()
	}
	return nil
}

func configuredKeyVersions(secrets map[int][]byte) []int {
	out := make([]int, 0, len(secrets))
	for v := range secrets {
		out = append(out, v)
	}
	sort.Ints(out)
	return out
}

// withTimeout runs fn with its own timeout budget so a slow startup phase
// cannot consume the budget of later phases.
func withTimeout(ctx context.Context, timeout time.Duration, fn func(context.Context) error) error {
	c, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return fn(c)
}

// redactError strips database credentials, lease secrets and bootstrap tokens
// from an error string before it can reach logs or stderr.
func redactError(err error, cfg *config.Config) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	secrets := []string{cfg.DatabaseURL, cfg.BootstrapManagementToken}
	if u, parseErr := url.Parse(cfg.DatabaseURL); parseErr == nil {
		if pw, ok := u.User.Password(); ok && pw != "" {
			secrets = append(secrets, pw)
		}
	}
	for _, secret := range cfg.LeaseSecrets {
		secrets = append(secrets, string(secret))
	}
	for _, tok := range cfg.BootstrapDaemonTokens {
		secrets = append(secrets, tok.Token)
	}
	for _, secret := range secrets {
		if secret != "" {
			msg = strings.ReplaceAll(msg, secret, "[REDACTED]")
		}
	}
	return errors.New(msg)
}
