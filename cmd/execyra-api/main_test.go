package main

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"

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
