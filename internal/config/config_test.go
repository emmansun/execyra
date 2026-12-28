package config

import (
	"strings"
	"testing"
	"time"
)

func baseEnv() []string {
	return []string{
		"EXECYRA_DATABASE_URL=postgres://user:pass@localhost:5432/execyra?sslmode=disable",
		"EXECYRA_LEASE_SECRET=0123456789abcdef0123456789abcdef",
		"EXECYRA_REPO_ALLOWLIST=github.com,gitlab.example.com",
	}
}

func TestLoadDefaults(t *testing.T) {
	t.Parallel()
	cfg, err := Load(nil, baseEnv())
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ListenAddr != DefaultListenAddr {
		t.Errorf("ListenAddr = %q, want %q", cfg.ListenAddr, DefaultListenAddr)
	}
	if cfg.LeaseCurrentKeyVersion != 1 {
		t.Errorf("LeaseCurrentKeyVersion = %d, want 1", cfg.LeaseCurrentKeyVersion)
	}
	if len(cfg.LeaseSecrets) != 1 || string(cfg.LeaseSecrets[1]) != "0123456789abcdef0123456789abcdef" {
		t.Errorf("LeaseSecrets = %v, want only version 1", cfg.LeaseSecrets)
	}
	if cfg.LeaseTTL != DefaultLeaseTTL {
		t.Errorf("LeaseTTL = %s, want %s", cfg.LeaseTTL, DefaultLeaseTTL)
	}
	if cfg.ReconcilerInterval != DefaultReconcilerInterval {
		t.Errorf("ReconcilerInterval = %s, want %s", cfg.ReconcilerInterval, DefaultReconcilerInterval)
	}
	if !cfg.ReconcilerEnabled {
		t.Error("ReconcilerEnabled = false, want true")
	}
	if cfg.MaxAttemptsDefault != DefaultMaxAttempts {
		t.Errorf("MaxAttemptsDefault = %d, want %d", cfg.MaxAttemptsDefault, DefaultMaxAttempts)
	}
	if !cfg.RetryOnProcessExit {
		t.Error("RetryOnProcessExit = false, want true")
	}
	if cfg.IdempotencyRetention != DefaultIdempotencyTTL {
		t.Errorf("IdempotencyRetention = %s, want %s", cfg.IdempotencyRetention, DefaultIdempotencyTTL)
	}
	if cfg.QuotaSync {
		t.Error("QuotaSync = true, want false")
	}
	if len(cfg.Quotas) != 0 {
		t.Errorf("Quotas = %v, want empty", cfg.Quotas)
	}
	if got, want := strings.Join(cfg.EnabledProviders, ","), "qoder,claude,codex"; got != want {
		t.Errorf("EnabledProviders = %q, want %q", got, want)
	}
	if got, want := strings.Join(cfg.RepoAllowlist, ","), "github.com,gitlab.example.com"; got != want {
		t.Errorf("RepoAllowlist = %q, want %q", got, want)
	}
	if cfg.Migrate {
		t.Error("Migrate = true, want false")
	}
	if len(cfg.BootstrapDaemonTokens) != 0 || cfg.BootstrapManagementToken != "" {
		t.Errorf("unexpected bootstrap tokens: %+v", cfg.BootstrapDaemonTokens)
	}
	if cfg.TLSCertFile != "" || cfg.TLSKeyFile != "" {
		t.Errorf("TLS files = %q/%q, want empty", cfg.TLSCertFile, cfg.TLSKeyFile)
	}
}

func TestLoadLeaseSecretValidation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		env     []string
		wantErr string
	}{
		{
			name:    "missing secret",
			env:     []string{"EXECYRA_DATABASE_URL=postgres://x", "EXECYRA_REPO_ALLOWLIST=github.com"},
			wantErr: "EXECYRA_LEASE_SECRET is required",
		},
		{
			name:    "too short",
			env:     []string{"EXECYRA_DATABASE_URL=postgres://x", "EXECYRA_REPO_ALLOWLIST=github.com", "EXECYRA_LEASE_SECRET=short"},
			wantErr: "at least 32 bytes",
		},
		{
			name:    "key version zero",
			env:     append(baseEnv(), "EXECYRA_LEASE_KEY_VERSION=0"),
			wantErr: "EXECYRA_LEASE_KEY_VERSION must be >= 1",
		},
		{
			name:    "key version not integer",
			env:     append(baseEnv(), "EXECYRA_LEASE_KEY_VERSION=abc"),
			wantErr: "EXECYRA_LEASE_KEY_VERSION must be an integer",
		},
		{
			name:    "previous secret too short",
			env:     append(baseEnv(), "EXECYRA_LEASE_KEY_VERSION=2", "EXECYRA_LEASE_SECRET_PREVIOUS=short"),
			wantErr: "EXECYRA_LEASE_SECRET_PREVIOUS must be at least 32 bytes",
		},
		{
			name:    "previous secret at current 1 defaults to version 0",
			env:     append(baseEnv(), "EXECYRA_LEASE_SECRET_PREVIOUS=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
			wantErr: "previous lease key version must be >= 1",
		},
		{
			name:    "previous version without secret",
			env:     append(baseEnv(), "EXECYRA_LEASE_KEY_VERSION=2", "EXECYRA_LEASE_PREVIOUS_KEY_VERSION=1"),
			wantErr: "requires EXECYRA_LEASE_SECRET_PREVIOUS",
		},
		{
			name:    "previous version equals current",
			env:     append(baseEnv(), "EXECYRA_LEASE_KEY_VERSION=2", "EXECYRA_LEASE_SECRET_PREVIOUS=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "EXECYRA_LEASE_PREVIOUS_KEY_VERSION=2"),
			wantErr: "must differ",
		},
		{
			name:    "previous version higher than current",
			env:     append(baseEnv(), "EXECYRA_LEASE_KEY_VERSION=2", "EXECYRA_LEASE_SECRET_PREVIOUS=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "EXECYRA_LEASE_PREVIOUS_KEY_VERSION=3"),
			wantErr: "must be lower",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := Load(nil, tc.env)
			if err == nil {
				t.Fatalf("Load() error = nil, want containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Load() error = %q, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadLeaseSecretVersionMapping(t *testing.T) {
	t.Parallel()

	// Default previous version is current-1.
	cfg, err := Load(nil, append(baseEnv(),
		"EXECYRA_LEASE_KEY_VERSION=5",
		"EXECYRA_LEASE_SECRET_PREVIOUS=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.LeaseCurrentKeyVersion != 5 {
		t.Errorf("current version = %d, want 5", cfg.LeaseCurrentKeyVersion)
	}
	if len(cfg.LeaseSecrets) != 2 {
		t.Fatalf("len(LeaseSecrets) = %d, want 2", len(cfg.LeaseSecrets))
	}
	if got := string(cfg.LeaseSecrets[5]); got != "0123456789abcdef0123456789abcdef" {
		t.Errorf("secret[5] = %q", got)
	}
	if got := string(cfg.LeaseSecrets[4]); got != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Errorf("secret[4] = %q", got)
	}

	// Explicit previous version below current is honored.
	cfg, err = Load(nil, append(baseEnv(),
		"EXECYRA_LEASE_KEY_VERSION=5",
		"EXECYRA_LEASE_SECRET_PREVIOUS=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		"EXECYRA_LEASE_PREVIOUS_KEY_VERSION=2",
	))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got := string(cfg.LeaseSecrets[2]); got != "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" {
		t.Errorf("secret[2] = %q", got)
	}
	if _, ok := cfg.LeaseSecrets[4]; ok {
		t.Error("unexpected default previous version 4 when explicit version 2 was set")
	}
}

func TestLoadDurationsAndFlags(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		env     []string
		args    []string
		wantErr string
	}{
		{name: "ttl below minimum", env: append(baseEnv(), "EXECYRA_LEASE_TTL=500ms"), wantErr: "must be >= 1s"},
		{name: "ttl invalid", env: append(baseEnv(), "EXECYRA_LEASE_TTL=soon"), wantErr: "must be a duration"},
		{name: "reconciler interval zero", env: append(baseEnv(), "EXECYRA_RECONCILER_INTERVAL=0s"), wantErr: "must be > 0"},
		{name: "reconciler interval invalid", env: append(baseEnv(), "EXECYRA_RECONCILER_INTERVAL=xyz"), wantErr: "must be a duration"},
		{name: "max attempts zero", env: append(baseEnv(), "EXECYRA_MAX_ATTEMPTS_DEFAULT=0"), wantErr: "between 1 and 10"},
		{name: "max attempts eleven", env: append(baseEnv(), "EXECYRA_MAX_ATTEMPTS_DEFAULT=11"), wantErr: "between 1 and 10"},
		{name: "max attempts invalid", env: append(baseEnv(), "EXECYRA_MAX_ATTEMPTS_DEFAULT=x"), wantErr: "must be an integer"},
		{name: "retry bool invalid", env: append(baseEnv(), "EXECYRA_RETRY_ON_PROCESS_EXIT=maybe"), wantErr: "must be a boolean"},
		{name: "idempotency retention zero", env: append(baseEnv(), "EXECYRA_IDEMPOTENCY_RETENTION=0s"), wantErr: "must be > 0"},
		{name: "idempotency retention invalid", env: append(baseEnv(), "EXECYRA_IDEMPOTENCY_RETENTION=forever"), wantErr: "must be a duration"},
		{name: "quota sync invalid", env: append(baseEnv(), "EXECYRA_QUOTA_SYNC=maybe"), wantErr: "must be a boolean"},
		{name: "flag ttl below minimum", env: baseEnv(), args: []string{"--lease-ttl=100ms"}, wantErr: "must be >= 1s"},
		{name: "flag reconciler interval zero", env: baseEnv(), args: []string{"--reconciler-interval=0s"}, wantErr: "must be > 0"},
		{name: "unknown flag", env: baseEnv(), args: []string{"--nope"}, wantErr: "flag provided but not defined"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := Load(tc.args, tc.env)
			if err == nil {
				t.Fatalf("Load() error = nil, want containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Load() error = %q, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadFlagOverrides(t *testing.T) {
	t.Parallel()
	env := append(baseEnv(),
		"EXECYRA_LISTEN_ADDR=127.0.0.1:9000",
		"EXECYRA_LEASE_TTL=30s",
		"EXECYRA_RECONCILER_INTERVAL=5s",
	)
	cfg, err := Load([]string{
		"--database-url=postgres://override:secret@db:5432/execyra",
		"--listen-addr=127.0.0.1:9100",
		"--lease-ttl=45s",
		"--reconciler-interval=7s",
		"--migrate",
		"--reconciler=false",
	}, env)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.DatabaseURL != "postgres://override:secret@db:5432/execyra" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.ListenAddr != "127.0.0.1:9100" {
		t.Errorf("ListenAddr = %q", cfg.ListenAddr)
	}
	if cfg.LeaseTTL != 45*time.Second {
		t.Errorf("LeaseTTL = %s", cfg.LeaseTTL)
	}
	if cfg.ReconcilerInterval != 7*time.Second {
		t.Errorf("ReconcilerInterval = %s", cfg.ReconcilerInterval)
	}
	if !cfg.Migrate {
		t.Error("Migrate = false, want true")
	}
	if cfg.ReconcilerEnabled {
		t.Error("ReconcilerEnabled = true, want false")
	}
}

func TestLoadDatabaseURLAndListenAddr(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		env     []string
		wantErr string
	}{
		{name: "missing database url", env: []string{"EXECYRA_LEASE_SECRET=0123456789abcdef0123456789abcdef", "EXECYRA_REPO_ALLOWLIST=github.com"}, wantErr: "EXECYRA_DATABASE_URL"},
		{name: "bad listen addr", env: append(baseEnv(), "EXECYRA_LISTEN_ADDR=not-an-addr"), wantErr: "host:port"},
		{name: "non-numeric listen port", env: append(baseEnv(), "EXECYRA_LISTEN_ADDR=:abc"), wantErr: "port"},
		{name: "out of range listen port", env: append(baseEnv(), "EXECYRA_LISTEN_ADDR=:99999"), wantErr: "port"},
		{name: "zero listen port", env: append(baseEnv(), "EXECYRA_LISTEN_ADDR=:0"), wantErr: "port"},
		{name: "empty listen addr", env: append(baseEnv(), "EXECYRA_LISTEN_ADDR=   "), wantErr: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := Load(nil, tc.env)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("Load() error = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Load() error = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadProvidersAndAllowlist(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		env     []string
		wantErr string
	}{
		{name: "providers custom trimmed deduped", env: append(baseEnv(), "EXECYRA_ENABLED_PROVIDERS= Qoder , claude ,qoder"), wantErr: ""},
		{name: "providers empty entry", env: append(baseEnv(), "EXECYRA_ENABLED_PROVIDERS=qoder,,claude"), wantErr: "empty entry"},
		{name: "providers invalid name", env: append(baseEnv(), "EXECYRA_ENABLED_PROVIDERS=bad name"), wantErr: "invalid provider name"},
		{name: "allowlist missing", env: []string{"EXECYRA_DATABASE_URL=postgres://x", "EXECYRA_LEASE_SECRET=0123456789abcdef0123456789abcdef"}, wantErr: "EXECYRA_REPO_ALLOWLIST is required"},
		{name: "allowlist with scheme", env: append(baseEnv(), "EXECYRA_REPO_ALLOWLIST=https://github.com"), wantErr: "invalid host entry"},
		{name: "allowlist with path", env: append(baseEnv(), "EXECYRA_REPO_ALLOWLIST=github.com/foo"), wantErr: "invalid host entry"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := Load(nil, tc.env)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("Load() error = %v, want nil", err)
				}
				if tc.name == "providers custom trimmed deduped" {
					if got, want := strings.Join(cfg.EnabledProviders, ","), "qoder,claude"; got != want {
						t.Errorf("EnabledProviders = %q, want %q", got, want)
					}
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Load() error = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadQuotas(t *testing.T) {
	t.Parallel()
	cfg, err := Load(nil, append(baseEnv(),
		"EXECYRA_QUOTA_GLOBAL=10",
		"EXECYRA_QUOTA_PROVIDER_CODEX=3",
		"EXECYRA_QUOTA_PROVIDER_Claude=2",
		"EXECYRA_QUOTA_SYNC=true",
	))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !cfg.QuotaSync {
		t.Error("QuotaSync = false, want true")
	}
	want := map[string]int{"global": 10, "provider:codex": 3, "provider:claude": 2}
	if len(cfg.Quotas) != len(want) {
		t.Fatalf("Quotas = %v, want %v", cfg.Quotas, want)
	}
	for k, v := range want {
		if cfg.Quotas[k] != v {
			t.Errorf("Quotas[%q] = %d, want %d", k, cfg.Quotas[k], v)
		}
	}

	for _, env := range [][]string{
		append(baseEnv(), "EXECYRA_QUOTA_GLOBAL=-1"),
		append(baseEnv(), "EXECYRA_QUOTA_GLOBAL=abc"),
		append(baseEnv(), "EXECYRA_QUOTA_PROVIDER_CODEX=-2"),
		append(baseEnv(), "EXECYRA_QUOTA_PROVIDER_CODEX=xyz"),
	} {
		if _, err := Load(nil, env); err == nil {
			t.Errorf("Load(%v) error = nil, want error", env)
		}
	}
}

func TestLoadBootstrapTokens(t *testing.T) {
	t.Parallel()
	cfg, err := Load(nil, append(baseEnv(),
		"EXECYRA_BOOTSTRAP_MANAGEMENT_TOKEN=mgmt-secret-token",
		"EXECYRA_BOOTSTRAP_DAEMON_TOKENS=daemon-1:tok-one:with-colon,daemon-2:tok-two",
	))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.BootstrapManagementToken != "mgmt-secret-token" {
		t.Errorf("BootstrapManagementToken = %q", cfg.BootstrapManagementToken)
	}
	if len(cfg.BootstrapDaemonTokens) != 2 {
		t.Fatalf("len(BootstrapDaemonTokens) = %d, want 2", len(cfg.BootstrapDaemonTokens))
	}
	if cfg.BootstrapDaemonTokens[0].DaemonID != "daemon-1" || cfg.BootstrapDaemonTokens[0].Token != "tok-one:with-colon" {
		t.Errorf("first token = %+v", cfg.BootstrapDaemonTokens[0])
	}
	if cfg.BootstrapDaemonTokens[1].DaemonID != "daemon-2" || cfg.BootstrapDaemonTokens[1].Token != "tok-two" {
		t.Errorf("second token = %+v", cfg.BootstrapDaemonTokens[1])
	}

	bad := []string{
		"daemon-1",
		"daemon-1:",
		":token",
		"daemon-1:tok,daemon-1:tok2",
		"daemon-1:tok,",
		"bad id:tok",
	}
	for _, v := range bad {
		if _, err := Load(nil, append(baseEnv(), "EXECYRA_BOOTSTRAP_DAEMON_TOKENS="+v)); err == nil {
			t.Errorf("Load with tokens %q error = nil, want error", v)
		}
	}
}

func TestLoadTLSFiles(t *testing.T) {
	t.Parallel()
	cfg, err := Load(nil, append(baseEnv(),
		"EXECYRA_TLS_CERT_FILE=/etc/execyra/cert.pem",
		"EXECYRA_TLS_KEY_FILE=/etc/execyra/key.pem",
	))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.TLSCertFile != "/etc/execyra/cert.pem" || cfg.TLSKeyFile != "/etc/execyra/key.pem" {
		t.Errorf("TLS files = %q/%q", cfg.TLSCertFile, cfg.TLSKeyFile)
	}

	for _, env := range [][]string{
		append(baseEnv(), "EXECYRA_TLS_CERT_FILE=/etc/execyra/cert.pem"),
		append(baseEnv(), "EXECYRA_TLS_KEY_FILE=/etc/execyra/key.pem"),
	} {
		if _, err := Load(nil, env); err == nil || !strings.Contains(err.Error(), "must be set together") {
			t.Errorf("Load(%v) error = %v, want must be set together", env, err)
		}
	}
}

func TestErrorsDoNotLeakSecrets(t *testing.T) {
	t.Parallel()
	const secret = "super-secret-lease-key-value-xxxxxxxx"
	env := []string{
		"EXECYRA_DATABASE_URL=postgres://x",
		"EXECYRA_REPO_ALLOWLIST=github.com",
		"EXECYRA_LEASE_SECRET=" + secret,
		"EXECYRA_LEASE_TTL=0s",
	}
	_, err := Load(nil, env)
	if err == nil {
		t.Fatal("Load() error = nil, want error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked lease secret: %v", err)
	}
}
