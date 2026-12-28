// Package config parses EXECYRA_* environment variables and CLI flag overrides
// for execyra-api (design D16).
//
// All environment variables use the EXECYRA_ prefix (e.g. EXECYRA_DATABASE_URL).
// Explicit flags take precedence over environment variables. Error messages
// MUST never contain secret values (lease secrets, bootstrap tokens).
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	EnvPrefix = "EXECYRA_"

	DefaultListenAddr         = ":8080"
	DefaultLeaseKeyVersion    = 1
	DefaultLeaseTTL           = 60 * time.Second
	DefaultReconcilerInterval = 10 * time.Second
	DefaultMaxAttempts        = 3
	DefaultIdempotencyTTL     = 24 * time.Hour
	DefaultEnabledProviders   = "qoder,claude,codex"

	// MinLeaseSecretBytes is the minimum length of a lease HMAC secret.
	MinLeaseSecretBytes = 32
	// MinLeaseTTL is the minimum lease TTL (tasks 1.3).
	MinLeaseTTL = time.Second
)

var (
	providerNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	daemonIDRe     = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	hostEntryRe    = regexp.MustCompile(`^[A-Za-z0-9.-]+$`)
)

// DaemonBootstrapToken binds a bootstrap daemon token to its stable daemon_id.
// Token is the plaintext supplied by the operator; it must never be logged.
type DaemonBootstrapToken struct {
	DaemonID string
	Token    string
}

// Config is the validated runtime configuration for execyra-api.
type Config struct {
	DatabaseURL string
	ListenAddr  string

	// TLSCertFile and TLSKeyFile enable TLS on the HTTP listener. They must
	// be configured together; non-local listen addresses require TLS.
	TLSCertFile string
	TLSKeyFile  string

	// LeaseSecrets maps key_version to the HMAC secret bytes. It contains the
	// current version and, when configured, the previous version for rotation.
	LeaseSecrets           map[int][]byte
	LeaseCurrentKeyVersion int
	LeaseTTL               time.Duration

	ReconcilerInterval time.Duration
	ReconcilerEnabled  bool

	MaxAttemptsDefault   int
	RetryOnProcessExit   bool
	IdempotencyRetention time.Duration

	// Quotas is the configured desired state keyed by scope_key
	// ("global" or "provider:<name>"). It is only used to seed missing rows
	// at startup, or to update existing limits when QuotaSync is true.
	Quotas    map[string]int
	QuotaSync bool

	RepoAllowlist    []string
	EnabledProviders []string

	BootstrapManagementToken string
	BootstrapDaemonTokens    []DaemonBootstrapToken

	// Migrate requests applying pending migrations at startup.
	Migrate bool
}

// Load parses args (without the program name) and environ (KEY=VALUE pairs).
func Load(args []string, environ []string) (*Config, error) {
	env := envMap(environ)

	fs := flag.NewFlagSet("execyra-api", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	databaseURLFlag := fs.String("database-url", "", "PostgreSQL connection URL (overrides EXECYRA_DATABASE_URL)")
	listenAddrFlag := fs.String("listen-addr", "", "HTTP listen address (overrides EXECYRA_LISTEN_ADDR)")
	leaseTTLFlag := fs.Duration("lease-ttl", 0, "Lease TTL (overrides EXECYRA_LEASE_TTL)")
	reconcilerIntervalFlag := fs.Duration("reconciler-interval", 0, "Reconciler interval (overrides EXECYRA_RECONCILER_INTERVAL)")
	migrateFlag := fs.Bool("migrate", false, "Apply pending database migrations on startup")
	reconcilerFlag := fs.Bool("reconciler", true, "Run the background reconciler (use --reconciler=false to disable)")
	if err := fs.Parse(args); err != nil {
		return nil, fmt.Errorf("parse flags: %w", err)
	}
	changed := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { changed[f.Name] = true })

	cfg := &Config{}
	var err error

	// DatabaseURL.
	cfg.DatabaseURL = strings.TrimSpace(env["EXECYRA_DATABASE_URL"])
	if changed["database-url"] {
		cfg.DatabaseURL = strings.TrimSpace(*databaseURLFlag)
	}
	if cfg.DatabaseURL == "" {
		return nil, errors.New("EXECYRA_DATABASE_URL (or --database-url) is required")
	}

	// ListenAddr.
	cfg.ListenAddr = DefaultListenAddr
	if v, ok := envString(env, "EXECYRA_LISTEN_ADDR"); ok {
		cfg.ListenAddr = v
	}
	if changed["listen-addr"] {
		cfg.ListenAddr = strings.TrimSpace(*listenAddrFlag)
	}
	if err := validateListenAddr(cfg.ListenAddr); err != nil {
		return nil, err
	}

	// TLS certificate/key files.
	cfg.TLSCertFile, _ = envString(env, "EXECYRA_TLS_CERT_FILE")
	cfg.TLSKeyFile, _ = envString(env, "EXECYRA_TLS_KEY_FILE")
	if (cfg.TLSCertFile == "") != (cfg.TLSKeyFile == "") {
		return nil, errors.New("EXECYRA_TLS_CERT_FILE and EXECYRA_TLS_KEY_FILE must be set together")
	}

	// Lease secrets and key versions.
	if err := loadLeaseSecrets(cfg, env); err != nil {
		return nil, err
	}

	// LeaseTTL.
	cfg.LeaseTTL = DefaultLeaseTTL
	if v, ok := envString(env, "EXECYRA_LEASE_TTL"); ok {
		cfg.LeaseTTL, err = parseDurationValue("EXECYRA_LEASE_TTL", v)
		if err != nil {
			return nil, err
		}
	}
	if changed["lease-ttl"] {
		cfg.LeaseTTL = *leaseTTLFlag
	}
	if cfg.LeaseTTL < MinLeaseTTL {
		return nil, fmt.Errorf("EXECYRA_LEASE_TTL must be >= %s", MinLeaseTTL)
	}

	// Reconciler interval.
	cfg.ReconcilerInterval = DefaultReconcilerInterval
	if v, ok := envString(env, "EXECYRA_RECONCILER_INTERVAL"); ok {
		cfg.ReconcilerInterval, err = parseDurationValue("EXECYRA_RECONCILER_INTERVAL", v)
		if err != nil {
			return nil, err
		}
	}
	if changed["reconciler-interval"] {
		cfg.ReconcilerInterval = *reconcilerIntervalFlag
	}
	if cfg.ReconcilerInterval <= 0 {
		return nil, errors.New("EXECYRA_RECONCILER_INTERVAL must be > 0")
	}
	cfg.ReconcilerEnabled = true
	if changed["reconciler"] {
		cfg.ReconcilerEnabled = *reconcilerFlag
	}

	// Max attempts default.
	cfg.MaxAttemptsDefault = DefaultMaxAttempts
	if v, ok := envString(env, "EXECYRA_MAX_ATTEMPTS_DEFAULT"); ok {
		cfg.MaxAttemptsDefault, err = parseIntValue("EXECYRA_MAX_ATTEMPTS_DEFAULT", v)
		if err != nil {
			return nil, err
		}
	}
	if cfg.MaxAttemptsDefault < 1 || cfg.MaxAttemptsDefault > 10 {
		return nil, errors.New("EXECYRA_MAX_ATTEMPTS_DEFAULT must be between 1 and 10")
	}

	// Retry on process exit.
	cfg.RetryOnProcessExit = true
	if v, ok := envString(env, "EXECYRA_RETRY_ON_PROCESS_EXIT"); ok {
		cfg.RetryOnProcessExit, err = parseBoolValue("EXECYRA_RETRY_ON_PROCESS_EXIT", v)
		if err != nil {
			return nil, err
		}
	}

	// Idempotency retention.
	cfg.IdempotencyRetention = DefaultIdempotencyTTL
	if v, ok := envString(env, "EXECYRA_IDEMPOTENCY_RETENTION"); ok {
		cfg.IdempotencyRetention, err = parseDurationValue("EXECYRA_IDEMPOTENCY_RETENTION", v)
		if err != nil {
			return nil, err
		}
	}
	if cfg.IdempotencyRetention <= 0 {
		return nil, errors.New("EXECYRA_IDEMPOTENCY_RETENTION must be > 0")
	}

	// Enabled providers.
	rawProviders := DefaultEnabledProviders
	if v, ok := envString(env, "EXECYRA_ENABLED_PROVIDERS"); ok {
		rawProviders = v
	}
	cfg.EnabledProviders, err = parseEnabledProviders(rawProviders)
	if err != nil {
		return nil, err
	}

	// Repo allowlist (fail closed: required).
	rawAllowlist := strings.TrimSpace(env["EXECYRA_REPO_ALLOWLIST"])
	if rawAllowlist == "" {
		return nil, errors.New("EXECYRA_REPO_ALLOWLIST is required")
	}
	cfg.RepoAllowlist, err = parseRepoAllowlist(rawAllowlist)
	if err != nil {
		return nil, err
	}

	// Quotas.
	if err := loadQuotas(cfg, env); err != nil {
		return nil, err
	}
	cfg.QuotaSync = false
	if v, ok := envString(env, "EXECYRA_QUOTA_SYNC"); ok {
		cfg.QuotaSync, err = parseBoolValue("EXECYRA_QUOTA_SYNC", v)
		if err != nil {
			return nil, err
		}
	}

	// Bootstrap tokens.
	cfg.BootstrapManagementToken = env["EXECYRA_BOOTSTRAP_MANAGEMENT_TOKEN"]
	cfg.BootstrapDaemonTokens, err = parseDaemonBootstrapTokens(env["EXECYRA_BOOTSTRAP_DAEMON_TOKENS"])
	if err != nil {
		return nil, err
	}

	cfg.Migrate = *migrateFlag
	return cfg, nil
}

// LoadFromOS loads configuration from os.Args[1:] and the process environment.
func LoadFromOS() (*Config, error) {
	return Load(os.Args[1:], os.Environ())
}

// EnabledProviderSet returns a set view of EnabledProviders.
func (c *Config) EnabledProviderSet() map[string]struct{} {
	set := make(map[string]struct{}, len(c.EnabledProviders))
	for _, p := range c.EnabledProviders {
		set[p] = struct{}{}
	}
	return set
}

func loadLeaseSecrets(cfg *Config, env map[string]string) error {
	currentVersion := DefaultLeaseKeyVersion
	if v, ok := envString(env, "EXECYRA_LEASE_KEY_VERSION"); ok {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("EXECYRA_LEASE_KEY_VERSION must be an integer: %w", err)
		}
		currentVersion = parsed
	}
	if currentVersion < 1 {
		return errors.New("EXECYRA_LEASE_KEY_VERSION must be >= 1")
	}

	currentSecret := env["EXECYRA_LEASE_SECRET"]
	if len(currentSecret) == 0 {
		return errors.New("EXECYRA_LEASE_SECRET is required")
	}
	if len(currentSecret) < MinLeaseSecretBytes {
		return fmt.Errorf("EXECYRA_LEASE_SECRET must be at least %d bytes", MinLeaseSecretBytes)
	}

	secrets := map[int][]byte{
		currentVersion: []byte(currentSecret),
	}

	prevSecret := env["EXECYRA_LEASE_SECRET_PREVIOUS"]
	prevVersionRaw, hasPrevVersion := envString(env, "EXECYRA_LEASE_PREVIOUS_KEY_VERSION")
	if len(prevSecret) == 0 {
		if hasPrevVersion {
			return errors.New("EXECYRA_LEASE_PREVIOUS_KEY_VERSION requires EXECYRA_LEASE_SECRET_PREVIOUS")
		}
	} else {
		if len(prevSecret) < MinLeaseSecretBytes {
			return fmt.Errorf("EXECYRA_LEASE_SECRET_PREVIOUS must be at least %d bytes", MinLeaseSecretBytes)
		}
		prevVersion := currentVersion - 1
		if hasPrevVersion {
			parsed, err := strconv.Atoi(prevVersionRaw)
			if err != nil {
				return fmt.Errorf("EXECYRA_LEASE_PREVIOUS_KEY_VERSION must be an integer: %w", err)
			}
			prevVersion = parsed
		}
		if prevVersion < 1 {
			return errors.New("previous lease key version must be >= 1 (set EXECYRA_LEASE_PREVIOUS_KEY_VERSION explicitly when current version is 1)")
		}
		if prevVersion == currentVersion {
			return errors.New("EXECYRA_LEASE_PREVIOUS_KEY_VERSION must differ from EXECYRA_LEASE_KEY_VERSION")
		}
		if prevVersion > currentVersion {
			return errors.New("EXECYRA_LEASE_PREVIOUS_KEY_VERSION must be lower than EXECYRA_LEASE_KEY_VERSION")
		}
		secrets[prevVersion] = []byte(prevSecret)
	}

	cfg.LeaseSecrets = secrets
	cfg.LeaseCurrentKeyVersion = currentVersion
	return nil
}

func loadQuotas(cfg *Config, env map[string]string) error {
	cfg.Quotas = make(map[string]int)
	if v, ok := envString(env, "EXECYRA_QUOTA_GLOBAL"); ok {
		limit, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("EXECYRA_QUOTA_GLOBAL must be an integer: %w", err)
		}
		if limit < 0 {
			return errors.New("EXECYRA_QUOTA_GLOBAL must be >= 0")
		}
		cfg.Quotas["global"] = limit
	}
	for key, raw := range env {
		if !strings.HasPrefix(key, "EXECYRA_QUOTA_PROVIDER_") {
			continue
		}
		name := strings.ToLower(strings.TrimPrefix(key, "EXECYRA_QUOTA_PROVIDER_"))
		if !providerNameRe.MatchString(name) {
			return fmt.Errorf("%s: invalid provider name in quota env var", key)
		}
		limit, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil {
			return fmt.Errorf("%s must be an integer: %w", key, err)
		}
		if limit < 0 {
			return fmt.Errorf("%s must be >= 0", key)
		}
		cfg.Quotas["provider:"+name] = limit
	}
	return nil
}

func parseEnabledProviders(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	seen := make(map[string]bool, len(parts))
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		name := strings.ToLower(strings.TrimSpace(p))
		if name == "" {
			return nil, errors.New("EXECYRA_ENABLED_PROVIDERS contains an empty entry")
		}
		if !providerNameRe.MatchString(name) {
			return nil, fmt.Errorf("EXECYRA_ENABLED_PROVIDERS contains invalid provider name %q", name)
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	if len(out) == 0 {
		return nil, errors.New("EXECYRA_ENABLED_PROVIDERS must not be empty")
	}
	return out, nil
}

func parseRepoAllowlist(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	seen := make(map[string]bool, len(parts))
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		host := strings.ToLower(strings.TrimSpace(p))
		if host == "" {
			return nil, errors.New("EXECYRA_REPO_ALLOWLIST contains an empty entry")
		}
		if strings.ContainsAny(host, ":/?#@ ") || !hostEntryRe.MatchString(host) {
			return nil, fmt.Errorf("EXECYRA_REPO_ALLOWLIST contains invalid host entry %q", host)
		}
		if seen[host] {
			continue
		}
		seen[host] = true
		out = append(out, host)
	}
	if len(out) == 0 {
		return nil, errors.New("EXECYRA_REPO_ALLOWLIST must not be empty")
	}
	return out, nil
}

func parseDaemonBootstrapTokens(raw string) ([]DaemonBootstrapToken, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	seen := make(map[string]bool, len(parts))
	out := make([]DaemonBootstrapToken, 0, len(parts))
	for _, entry := range parts {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil, errors.New("EXECYRA_BOOTSTRAP_DAEMON_TOKENS contains an empty entry")
		}
		daemonID, token, ok := strings.Cut(entry, ":")
		if !ok {
			return nil, errors.New("EXECYRA_BOOTSTRAP_DAEMON_TOKENS entries must be daemon_id:token")
		}
		daemonID = strings.TrimSpace(daemonID)
		if daemonID == "" || token == "" {
			return nil, errors.New("EXECYRA_BOOTSTRAP_DAEMON_TOKENS entries must have non-empty daemon_id and token")
		}
		if !daemonIDRe.MatchString(daemonID) {
			return nil, fmt.Errorf("EXECYRA_BOOTSTRAP_DAEMON_TOKENS contains invalid daemon_id %q", daemonID)
		}
		if seen[daemonID] {
			return nil, fmt.Errorf("EXECYRA_BOOTSTRAP_DAEMON_TOKENS contains duplicate daemon_id %q", daemonID)
		}
		seen[daemonID] = true
		out = append(out, DaemonBootstrapToken{DaemonID: daemonID, Token: token})
	}
	return out, nil
}

func validateListenAddr(addr string) error {
	if strings.TrimSpace(addr) == "" {
		return errors.New("EXECYRA_LISTEN_ADDR must not be empty")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("EXECYRA_LISTEN_ADDR must be host:port: %w", err)
	}
	if port == "" {
		return errors.New("EXECYRA_LISTEN_ADDR must include a port")
	}
	portNum, err := strconv.Atoi(port)
	if err != nil || portNum < 1 || portNum > 65535 {
		return fmt.Errorf("EXECYRA_LISTEN_ADDR port %q must be an integer between 1 and 65535", port)
	}
	return nil
}

func envMap(environ []string) map[string]string {
	out := make(map[string]string, len(environ))
	for _, kv := range environ {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		out[k] = v
	}
	return out
}

func envString(env map[string]string, key string) (string, bool) {
	v, ok := env[key]
	if !ok {
		return "", false
	}
	v = strings.TrimSpace(v)
	if v == "" {
		return "", false
	}
	return v, true
}

func parseDurationValue(key, raw string) (time.Duration, error) {
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration (e.g. 60s): %w", key, err)
	}
	return d, nil
}

func parseIntValue(key, raw string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", key, err)
	}
	return n, nil
}

func parseBoolValue(key, raw string) (bool, error) {
	b, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", key, err)
	}
	return b, nil
}
