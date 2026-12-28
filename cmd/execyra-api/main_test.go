package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/emmansun/execyra/internal/config"
)

func TestRedactError(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		DatabaseURL:              "postgres://user:db-password-123@localhost:5432/execyra?sslmode=disable",
		LeaseSecrets:             map[int][]byte{1: []byte("0123456789abcdef0123456789abcdef")},
		BootstrapManagementToken: "mgmt-token-secret",
		BootstrapDaemonTokens:    []config.DaemonBootstrapToken{{DaemonID: "d1", Token: "daemon-token-secret"}},
	}
	err := errors.New(strings.Join([]string{
		cfg.DatabaseURL,
		"db-password-123",
		string(cfg.LeaseSecrets[1]),
		cfg.BootstrapManagementToken,
		cfg.BootstrapDaemonTokens[0].Token,
	}, " | "))

	got := redactError(err, cfg).Error()
	for _, secret := range []string{
		cfg.DatabaseURL,
		"db-password-123",
		string(cfg.LeaseSecrets[1]),
		cfg.BootstrapManagementToken,
		cfg.BootstrapDaemonTokens[0].Token,
	} {
		if strings.Contains(got, secret) {
			t.Errorf("redacted error still contains secret %q: %s", secret, got)
		}
	}
	if !strings.Contains(got, "[REDACTED]") {
		t.Errorf("redacted error = %q, want [REDACTED] marker", got)
	}
	if redactError(nil, cfg) != nil {
		t.Error("redactError(nil) != nil")
	}
}

func TestConfiguredKeyVersionsSorted(t *testing.T) {
	t.Parallel()
	got := configuredKeyVersions(map[int][]byte{3: []byte("c"), 1: []byte("a"), 2: []byte("b")})
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("configuredKeyVersions = %v, want [1 2 3]", got)
	}
}

func TestNewHTTPServerSetsTimeouts(t *testing.T) {
	t.Parallel()
	handler := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	srv := newHTTPServer(handler)
	if srv.Handler == nil {
		t.Fatal("server handler is nil")
	}
	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 {
		t.Fatalf("server timeouts = header %v read %v write %v idle %v, want all positive",
			srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
	if srv.ReadTimeout < time.Second || srv.WriteTimeout < time.Second {
		t.Fatalf("read/write timeout = %v/%v, want at least 1s", srv.ReadTimeout, srv.WriteTimeout)
	}
}

func TestShutdownHTTPServer(t *testing.T) {
	t.Parallel()

	t.Run("idle server shuts down cleanly", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		srv := newHTTPServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		serveErr := make(chan error, 1)
		go func() { serveErr <- srv.Serve(ln) }()
		var logs bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logs, nil))
		if err := shutdownHTTPServer(srv, time.Second, logger); err != nil {
			t.Fatalf("shutdownHTTPServer: %v", err)
		}
		select {
		case err := <-serveErr:
			if !errors.Is(err, http.ErrServerClosed) {
				t.Fatalf("Serve error = %v, want ErrServerClosed", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Serve did not return after shutdown")
		}
		if strings.Contains(logs.String(), "shutdown grace period expired") {
			t.Fatalf("unexpected grace-period warning: %s", logs.String())
		}
	})

	t.Run("expired grace period warns instead of failing", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		entered := make(chan struct{})
		release := make(chan struct{})
		srv := newHTTPServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(entered)
			<-release
			n, _ := w.Write([]byte("ok"))
			_ = n
		}))
		serveErr := make(chan error, 1)
		go func() { serveErr <- srv.Serve(ln) }()

		requestDone := make(chan error, 1)
		go func() {
			client := &http.Client{Timeout: 5 * time.Second}
			resp, err := client.Get("http://" + ln.Addr().String() + "/")
			if resp != nil {
				_ = resp.Body.Close()
			}
			requestDone <- err
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("handler was never entered")
		}

		var logs bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logs, nil))
		if err := shutdownHTTPServer(srv, 100*time.Millisecond, logger); err != nil {
			t.Fatalf("shutdownHTTPServer with slow request = %v, want nil", err)
		}
		if !strings.Contains(logs.String(), "shutdown grace period expired") {
			t.Fatalf("missing grace-period warning: %s", logs.String())
		}
		close(release)
		select {
		case <-requestDone:
		case <-time.After(2 * time.Second):
			t.Fatal("client request did not finish after force close")
		}
		select {
		case err := <-serveErr:
			if !errors.Is(err, http.ErrServerClosed) {
				t.Fatalf("Serve error = %v, want ErrServerClosed", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Serve did not return after shutdown")
		}
	})
}

func TestRunFailsFastWhenListenAddrIsBusy(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	environ := []string{
		"EXECYRA_DATABASE_URL=postgres://user:secretpw@127.0.0.1:1/db?sslmode=disable",
		"EXECYRA_LEASE_SECRET=0123456789abcdef0123456789abcdef",
		"EXECYRA_REPO_ALLOWLIST=github.com",
	}
	err = run(context.Background(), []string{"--listen-addr", ln.Addr().String()}, environ, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "listen") {
		t.Fatalf("run() error = %v, want listen error before any database access", err)
	}
	if strings.Contains(err.Error(), "secretpw") {
		t.Fatalf("run() error leaked database password: %v", err)
	}
}

func TestRunFailsFastWhenNonLocalListenLacksTLS(t *testing.T) {
	t.Parallel()
	environ := []string{
		"EXECYRA_DATABASE_URL=postgres://user:secretpw@127.0.0.1:1/db?sslmode=disable",
		"EXECYRA_LEASE_SECRET=0123456789abcdef0123456789abcdef",
		"EXECYRA_REPO_ALLOWLIST=github.com",
	}
	err := run(context.Background(), []string{"--listen-addr", "0.0.0.0:8080"}, environ, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "TLS") {
		t.Fatalf("run() error = %v, want TLS requirement error before any database access", err)
	}
	if strings.Contains(err.Error(), "secretpw") {
		t.Fatalf("run() error leaked database password: %v", err)
	}
}
