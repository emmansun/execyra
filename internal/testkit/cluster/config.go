package cluster

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/emmansun/execyra/internal/testkit/pg"
)

const (
	defaultLeaseTTL             = 60 * time.Second
	defaultReconcilerInterval   = 10 * time.Second
	defaultMaxAttempts          = 3
	defaultIdempotencyRetention = 24 * time.Hour
	defaultStartTimeout         = 30 * time.Second
	defaultStopTimeout          = 5 * time.Second
	minLeaseSecretBytes         = 32
	minLeaseTTL                 = time.Second
)

var (
	providerNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	daemonIDRe     = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	hostEntryRe    = regexp.MustCompile(`^[A-Za-z0-9.-]+$`)
)

// Config configures a multi-process execyra-api cluster. Zero values take the
// defaults used by the test fixtures: the shared pg.DefaultLeaseSecret and key
// version 1, a 60s lease TTL, the background reconciler disabled, default
// bootstrap tokens and default quotas (global=10, provider:codex=10). A nil
// Quotas map selects the default quotas while an empty non-nil map sends no
// quota environment variables. A nil BootstrapDaemonTokens slice seeds the two
// default daemons; an empty non-nil slice seeds none.
type Config struct {
	BinaryPath string

	LeaseSecret             []byte
	LeaseSecretPrevious     []byte
	LeaseKeyVersion         int
	LeasePreviousKeyVersion int
	LeaseTTL                time.Duration

	ReconcilerEnabled  bool
	ReconcilerInterval time.Duration

	MaxAttemptsDefault        int
	DisableRetryOnProcessExit bool
	IdempotencyRetention      time.Duration

	EnabledProviders []string
	RepoAllowlist    []string

	Quotas    map[string]int
	QuotaSync bool

	BootstrapManagementToken string
	BootstrapDaemonTokens    []pg.DaemonToken

	// ExtraEnv adds or overrides environment variables for every node after
	// the computed EXECYRA_* values. EXECYRA_DATABASE_URL and
	// EXECYRA_LISTEN_ADDR are always pinned by the cluster harness.
	ExtraEnv map[string]string
	// Args are appended after the harness flags (so a caller can override
	// --reconciler if needed).
	Args []string

	StartTimeout time.Duration
	StopTimeout  time.Duration
}

// Option mutates a Config.
type Option func(*Config)

func WithBinary(path string) Option {
	return func(c *Config) { c.BinaryPath = path }
}

func WithLeaseSecret(secret []byte, keyVersion int) Option {
	return func(c *Config) {
		c.LeaseSecret = append([]byte(nil), secret...)
		c.LeaseKeyVersion = keyVersion
	}
}

func WithLeaseRotation(secret []byte, keyVersion int, previousSecret []byte, previousKeyVersion int) Option {
	return func(c *Config) {
		c.LeaseSecret = append([]byte(nil), secret...)
		c.LeaseKeyVersion = keyVersion
		c.LeaseSecretPrevious = append([]byte(nil), previousSecret...)
		c.LeasePreviousKeyVersion = previousKeyVersion
	}
}

func WithLeasePrevious(secret []byte, previousKeyVersion int) Option {
	return func(c *Config) {
		c.LeaseSecretPrevious = append([]byte(nil), secret...)
		c.LeasePreviousKeyVersion = previousKeyVersion
	}
}

func WithLeaseTTL(ttl time.Duration) Option {
	return func(c *Config) { c.LeaseTTL = ttl }
}

func WithReconciler(enabled bool) Option {
	return func(c *Config) { c.ReconcilerEnabled = enabled }
}

func WithReconcilerInterval(interval time.Duration) Option {
	return func(c *Config) { c.ReconcilerInterval = interval }
}

func WithMaxAttemptsDefault(n int) Option {
	return func(c *Config) { c.MaxAttemptsDefault = n }
}

func WithDisableRetryOnProcessExit(disable bool) Option {
	return func(c *Config) { c.DisableRetryOnProcessExit = disable }
}

func WithIdempotencyRetention(d time.Duration) Option {
	return func(c *Config) { c.IdempotencyRetention = d }
}

func WithEnabledProviders(providers ...string) Option {
	return func(c *Config) { c.EnabledProviders = append([]string(nil), providers...) }
}

func WithRepoAllowlist(hosts ...string) Option {
	return func(c *Config) { c.RepoAllowlist = append([]string(nil), hosts...) }
}

func WithQuotas(quotas map[string]int) Option {
	return func(c *Config) {
		if quotas == nil {
			c.Quotas = nil
			return
		}
		c.Quotas = make(map[string]int, len(quotas))
		for k, v := range quotas {
			c.Quotas[k] = v
		}
	}
}

func WithQuotaSync(enabled bool) Option {
	return func(c *Config) { c.QuotaSync = enabled }
}

func WithBootstrapTokens(managementToken string, daemons []pg.DaemonToken) Option {
	return func(c *Config) {
		c.BootstrapManagementToken = managementToken
		c.BootstrapDaemonTokens = append([]pg.DaemonToken(nil), daemons...)
	}
}

func WithExtraEnv(env map[string]string) Option {
	return func(c *Config) {
		if env == nil {
			c.ExtraEnv = nil
			return
		}
		c.ExtraEnv = make(map[string]string, len(env))
		for k, v := range env {
			c.ExtraEnv[k] = v
		}
	}
}

func WithArgs(args ...string) Option {
	return func(c *Config) { c.Args = append([]string(nil), args...) }
}

func WithStartTimeout(d time.Duration) Option {
	return func(c *Config) { c.StartTimeout = d }
}

func WithStopTimeout(d time.Duration) Option {
	return func(c *Config) { c.StopTimeout = d }
}

func normalizeConfig(cfg Config) (Config, error) {
	cfg.BinaryPath = strings.TrimSpace(cfg.BinaryPath)

	if len(cfg.LeaseSecret) == 0 {
		cfg.LeaseSecret = []byte(pg.DefaultLeaseSecret)
	}
	cfg.LeaseSecret = append([]byte(nil), cfg.LeaseSecret...)
	if len(cfg.LeaseSecret) < minLeaseSecretBytes {
		return Config{}, fmt.Errorf("LeaseSecret must be at least %d bytes", minLeaseSecretBytes)
	}
	if cfg.LeaseKeyVersion == 0 {
		cfg.LeaseKeyVersion = 1
	}
	if cfg.LeaseKeyVersion < 1 {
		return Config{}, errors.New("LeaseKeyVersion must be >= 1")
	}
	if len(cfg.LeaseSecretPrevious) > 0 {
		cfg.LeaseSecretPrevious = append([]byte(nil), cfg.LeaseSecretPrevious...)
		if len(cfg.LeaseSecretPrevious) < minLeaseSecretBytes {
			return Config{}, fmt.Errorf("LeaseSecretPrevious must be at least %d bytes", minLeaseSecretBytes)
		}
		if cfg.LeasePreviousKeyVersion == 0 {
			cfg.LeasePreviousKeyVersion = cfg.LeaseKeyVersion - 1
		}
		if cfg.LeasePreviousKeyVersion < 1 {
			return Config{}, errors.New("LeasePreviousKeyVersion must be >= 1 (set it explicitly when the current version is 1)")
		}
		if cfg.LeasePreviousKeyVersion == cfg.LeaseKeyVersion {
			return Config{}, errors.New("LeasePreviousKeyVersion must differ from LeaseKeyVersion")
		}
		if cfg.LeasePreviousKeyVersion > cfg.LeaseKeyVersion {
			return Config{}, errors.New("LeasePreviousKeyVersion must be lower than LeaseKeyVersion")
		}
	} else if cfg.LeasePreviousKeyVersion != 0 {
		return Config{}, errors.New("LeasePreviousKeyVersion requires LeaseSecretPrevious")
	}

	if cfg.LeaseTTL == 0 {
		cfg.LeaseTTL = defaultLeaseTTL
	}
	if cfg.LeaseTTL < minLeaseTTL {
		return Config{}, fmt.Errorf("LeaseTTL must be >= %s", minLeaseTTL)
	}

	if cfg.ReconcilerInterval == 0 {
		cfg.ReconcilerInterval = defaultReconcilerInterval
	}
	if cfg.ReconcilerInterval <= 0 {
		return Config{}, errors.New("ReconcilerInterval must be > 0")
	}

	if cfg.MaxAttemptsDefault == 0 {
		cfg.MaxAttemptsDefault = defaultMaxAttempts
	}
	if cfg.MaxAttemptsDefault < 1 || cfg.MaxAttemptsDefault > 10 {
		return Config{}, errors.New("MaxAttemptsDefault must be between 1 and 10")
	}

	if cfg.IdempotencyRetention == 0 {
		cfg.IdempotencyRetention = defaultIdempotencyRetention
	}
	if cfg.IdempotencyRetention <= 0 {
		return Config{}, errors.New("IdempotencyRetention must be > 0")
	}

	if cfg.EnabledProviders == nil {
		cfg.EnabledProviders = []string{"qoder", "claude", "codex"}
	}
	providers := make([]string, 0, len(cfg.EnabledProviders))
	seenProviders := make(map[string]bool, len(cfg.EnabledProviders))
	for _, raw := range cfg.EnabledProviders {
		name := strings.ToLower(strings.TrimSpace(raw))
		if name == "" {
			return Config{}, errors.New("EnabledProviders contains an empty entry")
		}
		if !providerNameRe.MatchString(name) {
			return Config{}, fmt.Errorf("EnabledProviders contains invalid provider name %q", raw)
		}
		if seenProviders[name] {
			continue
		}
		seenProviders[name] = true
		providers = append(providers, name)
	}
	if len(providers) == 0 {
		return Config{}, errors.New("EnabledProviders must not be empty")
	}
	cfg.EnabledProviders = providers

	if cfg.RepoAllowlist == nil {
		cfg.RepoAllowlist = []string{"github.com", "gitlab.example.com"}
	}
	hosts := make([]string, 0, len(cfg.RepoAllowlist))
	seenHosts := make(map[string]bool, len(cfg.RepoAllowlist))
	for _, raw := range cfg.RepoAllowlist {
		host := strings.ToLower(strings.TrimSpace(raw))
		if host == "" {
			return Config{}, errors.New("RepoAllowlist contains an empty entry")
		}
		if strings.ContainsAny(host, ":/?#@ ") || !hostEntryRe.MatchString(host) {
			return Config{}, fmt.Errorf("RepoAllowlist contains invalid host entry %q", raw)
		}
		if seenHosts[host] {
			continue
		}
		seenHosts[host] = true
		hosts = append(hosts, host)
	}
	if len(hosts) == 0 {
		return Config{}, errors.New("RepoAllowlist must not be empty")
	}
	cfg.RepoAllowlist = hosts

	if cfg.Quotas == nil {
		cfg.Quotas = map[string]int{
			"global":                         10,
			"provider:" + pg.DefaultProvider: 10,
		}
	}
	quotas := make(map[string]int, len(cfg.Quotas))
	for scope, limit := range cfg.Quotas {
		if limit < 0 {
			return Config{}, fmt.Errorf("quota %q limit must be >= 0", scope)
		}
		switch {
		case scope == "global":
		case strings.HasPrefix(scope, "provider:"):
			name := strings.TrimPrefix(scope, "provider:")
			if !providerNameRe.MatchString(name) {
				return Config{}, fmt.Errorf("quota scope %q has invalid provider name", scope)
			}
		default:
			return Config{}, fmt.Errorf("quota scope %q must be \"global\" or \"provider:<name>\"", scope)
		}
		quotas[scope] = limit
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
	daemonTokens := make([]pg.DaemonToken, len(cfg.BootstrapDaemonTokens))
	seenDaemons := make(map[string]bool, len(cfg.BootstrapDaemonTokens))
	for i, tok := range cfg.BootstrapDaemonTokens {
		if strings.TrimSpace(tok.DaemonID) == "" || tok.Token == "" {
			return Config{}, errors.New("BootstrapDaemonTokens entries need a non-empty daemon_id and token")
		}
		if !daemonIDRe.MatchString(tok.DaemonID) {
			return Config{}, fmt.Errorf("BootstrapDaemonTokens contains invalid daemon_id %q", tok.DaemonID)
		}
		if seenDaemons[tok.DaemonID] {
			return Config{}, fmt.Errorf("BootstrapDaemonTokens contains duplicate daemon_id %q", tok.DaemonID)
		}
		seenDaemons[tok.DaemonID] = true
		daemonTokens[i] = tok
	}
	cfg.BootstrapDaemonTokens = daemonTokens

	if cfg.ExtraEnv != nil {
		extra := make(map[string]string, len(cfg.ExtraEnv))
		for k, v := range cfg.ExtraEnv {
			extra[k] = v
		}
		cfg.ExtraEnv = extra
	}
	cfg.Args = append([]string(nil), cfg.Args...)

	if cfg.StartTimeout == 0 {
		cfg.StartTimeout = defaultStartTimeout
	}
	if cfg.StartTimeout <= 0 {
		return Config{}, errors.New("StartTimeout must be > 0")
	}
	if cfg.StopTimeout == 0 {
		cfg.StopTimeout = defaultStopTimeout
	}
	if cfg.StopTimeout <= 0 {
		return Config{}, errors.New("StopTimeout must be > 0")
	}

	return cfg, nil
}

// nodeEnv builds the complete environment for one node process: host
// EXECYRA_* variables are stripped, the cluster's computed values are applied,
// ExtraEnv may override them, and the database URL plus per-node listen address
// are pinned last.
func (c *Cluster) nodeEnv(listenAddr string) []string {
	env := make(map[string]string)
	for _, kv := range os.Environ() {
		key, value, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if strings.HasPrefix(key, "EXECYRA_") {
			continue
		}
		env[key] = value
	}

	cfg := c.cfg
	env["EXECYRA_LEASE_SECRET"] = string(cfg.LeaseSecret)
	env["EXECYRA_LEASE_KEY_VERSION"] = strconv.Itoa(cfg.LeaseKeyVersion)
	if len(cfg.LeaseSecretPrevious) > 0 {
		env["EXECYRA_LEASE_SECRET_PREVIOUS"] = string(cfg.LeaseSecretPrevious)
		env["EXECYRA_LEASE_PREVIOUS_KEY_VERSION"] = strconv.Itoa(cfg.LeasePreviousKeyVersion)
	}
	env["EXECYRA_LEASE_TTL"] = cfg.LeaseTTL.String()
	env["EXECYRA_RECONCILER_INTERVAL"] = cfg.ReconcilerInterval.String()
	env["EXECYRA_MAX_ATTEMPTS_DEFAULT"] = strconv.Itoa(cfg.MaxAttemptsDefault)
	env["EXECYRA_RETRY_ON_PROCESS_EXIT"] = strconv.FormatBool(!cfg.DisableRetryOnProcessExit)
	env["EXECYRA_IDEMPOTENCY_RETENTION"] = cfg.IdempotencyRetention.String()
	env["EXECYRA_ENABLED_PROVIDERS"] = strings.Join(cfg.EnabledProviders, ",")
	env["EXECYRA_REPO_ALLOWLIST"] = strings.Join(cfg.RepoAllowlist, ",")
	env["EXECYRA_QUOTA_SYNC"] = strconv.FormatBool(cfg.QuotaSync)

	for scope, limit := range cfg.Quotas {
		switch {
		case scope == "global":
			env["EXECYRA_QUOTA_GLOBAL"] = strconv.Itoa(limit)
		case strings.HasPrefix(scope, "provider:"):
			name := strings.TrimPrefix(scope, "provider:")
			env["EXECYRA_QUOTA_PROVIDER_"+strings.ToUpper(name)] = strconv.Itoa(limit)
		}
	}

	if cfg.BootstrapManagementToken != "" {
		env["EXECYRA_BOOTSTRAP_MANAGEMENT_TOKEN"] = cfg.BootstrapManagementToken
	}
	if len(cfg.BootstrapDaemonTokens) > 0 {
		entries := make([]string, len(cfg.BootstrapDaemonTokens))
		for i, tok := range cfg.BootstrapDaemonTokens {
			entries[i] = tok.DaemonID + ":" + tok.Token
		}
		env["EXECYRA_BOOTSTRAP_DAEMON_TOKENS"] = strings.Join(entries, ",")
	}

	for k, v := range cfg.ExtraEnv {
		env[k] = v
	}
	env["EXECYRA_DATABASE_URL"] = c.DB.DSN
	env["EXECYRA_LISTEN_ADDR"] = listenAddr

	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}

func (c *Cluster) nodeArgs() []string {
	args := []string{fmt.Sprintf("--reconciler=%t", c.cfg.ReconcilerEnabled)}
	args = append(args, c.cfg.Args...)
	return args
}
