// Package compete provides drivers for competition/race test cases
// (task 7.4): a reusable barrier for synchronising rounds, environment-driven
// round/seed configuration, and structured result output.
//
// Environment variables:
//   - EXECYRA_TEST_ROUNDS: explicit positive round count; overrides the mode.
//   - EXECYRA_TEST_SEED: explicit int64 seed; when unset a random seed is
//     generated and recorded in the structured result.
//   - EXECYRA_TEST_MODE: "default" (20 rounds), "heavy" (100 rounds) or
//     "stress" (1000 rounds). Heavy/stress modes are explicit opt-ins; the
//     default keeps pull-request runs short.
//
// Every structured result carries two separate guarantee annotations:
//   - "至多一个权威 Lease = M1 已验证" (verified by M1 authority Lease cases)
//   - "至多一个运行中 Agent 进程 = M2 目标" (an M2 target not verified by M1)
package compete

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Environment variables read by ConfigFromEnv / LoadConfig.
const (
	EnvRounds = "EXECYRA_TEST_ROUNDS"
	EnvSeed   = "EXECYRA_TEST_SEED"
	EnvMode   = "EXECYRA_TEST_MODE"
)

// Round counts and modes.
const (
	DefaultRounds = 20
	HeavyRounds   = 100
	StressRounds  = 1000

	ModeDefault = "default"
	ModeHeavy   = "heavy"
	ModeStress  = "stress"
)

// Structured result constants. ResultSkip marks a bound test that was skipped
// (for example when no database is available); it must never masquerade as a
// passing Release Gate result.
const (
	ResultPass     = "pass"
	ResultFail     = "fail"
	ResultSkip     = "skip"
	ResultPrefix   = "EXECYRA_CASE_RESULT "
	TargetM1       = "M1"
	TargetM2       = "M2"
	guaranteeM1Lab = "至多一个权威 Lease = M1 已验证"
	guaranteeM2Lab = "至多一个运行中 Agent 进程 = M2 目标"
)

// Config is the resolved competition case configuration.
type Config struct {
	CaseID       string
	Rounds       int
	Seed         int64
	SeedExplicit bool
	Mode         string
}

// ConfigFromEnv resolves Config from environ (KEY=VALUE pairs).
func ConfigFromEnv(caseID string, environ []string) (Config, error) {
	caseID = strings.TrimSpace(caseID)
	if caseID == "" {
		return Config{}, errors.New("compete: case_id is required")
	}
	env := envMap(environ)

	mode := ModeDefault
	rounds := DefaultRounds
	if rawMode := strings.ToLower(strings.TrimSpace(env[EnvMode])); rawMode != "" {
		switch rawMode {
		case ModeDefault, "normal":
			mode = ModeDefault
			rounds = DefaultRounds
		case ModeHeavy:
			mode = ModeHeavy
			rounds = HeavyRounds
		case ModeStress:
			mode = ModeStress
			rounds = StressRounds
		default:
			return Config{}, fmt.Errorf("compete: %s must be default, heavy or stress, got %q", EnvMode, rawMode)
		}
	}

	if rawRounds := strings.TrimSpace(env[EnvRounds]); rawRounds != "" {
		n, err := strconv.Atoi(rawRounds)
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("compete: %s must be a positive integer, got %q", EnvRounds, rawRounds)
		}
		rounds = n
	}

	var (
		seed         int64
		seedExplicit bool
	)
	if rawSeed := strings.TrimSpace(env[EnvSeed]); rawSeed != "" {
		parsed, err := strconv.ParseInt(rawSeed, 10, 64)
		if err != nil {
			return Config{}, fmt.Errorf("compete: %s must be an int64, got %q", EnvSeed, rawSeed)
		}
		seed = parsed
		seedExplicit = true
	} else {
		seed = randomSeed()
	}

	return Config{
		CaseID:       caseID,
		Rounds:       rounds,
		Seed:         seed,
		SeedExplicit: seedExplicit,
		Mode:         mode,
	}, nil
}

// LoadConfig resolves Config from the current process environment.
func LoadConfig(caseID string) (Config, error) {
	return ConfigFromEnv(caseID, os.Environ())
}

// RoundSeed derives a deterministic per-round seed (0-based round) from the
// case seed so each round's randomized inputs are reproducible from the
// recorded seed.
func (cfg Config) RoundSeed(round int) int64 {
	x := uint64(cfg.Seed) + uint64(round+1)*0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	return int64(x & (1<<63 - 1))
}

func randomSeed() int64 {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return int64(binary.BigEndian.Uint64(buf[:]) & (1<<63 - 1))
	}
	return time.Now().UnixNano() & (1<<63 - 1)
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

// ErrBarrierPoisoned is returned when Wait is called on a barrier that was
// poisoned by a prior cancelled/timed-out Wait. Once poisoned the barrier is
// never reusable, so a later round cannot silently pass on a mismatched
// generation.
var ErrBarrierPoisoned = errors.New("compete: barrier poisoned by a cancelled wait")

// Barrier is a reusable (cyclic) barrier for synchronising goroutines across
// multiple rounds. Each Wait blocks until all parties have arrived, then the
// barrier resets for the next round. If a waiter's ctx is done before the
// generation releases, that generation is not released: the barrier becomes
// permanently poisoned, all current waiters wake with ErrBarrierPoisoned
// (their own ctx error for the waiter that triggered poisoning), and every
// later Wait also returns ErrBarrierPoisoned. Callers must fail the case.
type Barrier struct {
	parties int

	mu        sync.Mutex
	arrived   int
	ch        chan struct{}
	abort     chan struct{}
	broken    bool
	brokenErr error
}

// NewBarrier creates a reusable barrier for parties goroutines.
func NewBarrier(parties int) *Barrier {
	if parties < 1 {
		panic(fmt.Sprintf("compete: NewBarrier parties must be >= 1, got %d", parties))
	}
	return &Barrier{parties: parties}
}

// Parties returns the configured party count.
func (b *Barrier) Parties() int { return b.parties }

// Broken reports whether the barrier has been poisoned by a cancelled Wait.
func (b *Barrier) Broken() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.broken
}

// PoisonError returns the context error that poisoned the barrier, or nil.
func (b *Barrier) PoisonError() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.brokenErr
}

// Wait blocks until all parties arrive or ctx is done.
func (b *Barrier) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.Lock()
	if b.broken {
		b.mu.Unlock()
		return ErrBarrierPoisoned
	}
	if b.parties == 1 {
		select {
		case <-ctx.Done():
			b.poisonLocked(ctx.Err())
			b.mu.Unlock()
			return ctx.Err()
		default:
			b.mu.Unlock()
			return nil
		}
	}
	if b.ch == nil {
		b.ch = make(chan struct{})
	}
	if b.abort == nil {
		b.abort = make(chan struct{})
	}
	b.arrived++
	ch := b.ch
	abort := b.abort
	if b.arrived == b.parties {
		b.arrived = 0
		b.ch = nil
		b.abort = nil
		close(ch)
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-abort:
		return ErrBarrierPoisoned
	case <-ctx.Done():
		b.mu.Lock()
		// A successful release (or a concurrent poison by another waiter)
		// may already be ready when select picks ctx.Done(). Prefer those
		// outcomes so an already-released generation is never poisoned by a
		// lucky ctx cancellation.
		select {
		case <-ch:
			b.mu.Unlock()
			return nil
		default:
		}
		if b.broken {
			b.mu.Unlock()
			return ErrBarrierPoisoned
		}
		b.poisonLocked(ctx.Err())
		b.mu.Unlock()
		return ctx.Err()
	}
}

// poisonLocked marks the barrier broken and wakes current waiters with an
// abort. The caller must hold b.mu.
func (b *Barrier) poisonLocked(cause error) {
	if b.broken {
		return
	}
	b.broken = true
	b.brokenErr = cause
	if b.abort != nil {
		close(b.abort)
		b.abort = nil
	}
	b.ch = nil
	b.arrived = 0
}

// Assertion is one key assertion recorded by a competition case.
type Assertion struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
	// Ref optionally anchors the assertion to an invariant (INV-01..07) or a
	// design decision (D1..D17) so failures can be located quickly.
	Ref string `json:"ref,omitempty"`
}

// Guarantee records one of the dual test targets. M1 verifies at most one
// authoritative Lease; at most one running Agent process is an M2 target not
// verified in this phase.
type Guarantee struct {
	Name         string `json:"name"`
	Target       string `json:"target"`
	VerifiedInM1 bool   `json:"verified_in_m1"`
	Label        string `json:"label"`
}

// DefaultGuarantees returns the two guarantee annotations every result carries.
func DefaultGuarantees() []Guarantee {
	return []Guarantee{
		{
			Name:         "至多一个权威 Lease",
			Target:       TargetM1,
			VerifiedInM1: true,
			Label:        guaranteeM1Lab,
		},
		{
			Name:         "至多一个运行中 Agent 进程",
			Target:       TargetM2,
			VerifiedInM1: false,
			Label:        guaranteeM2Lab,
		},
	}
}

// CaseResult is the structured result emitted for a competition case.
type CaseResult struct {
	CaseID     string      `json:"case_id"`
	Seed       int64       `json:"seed"`
	Rounds     int         `json:"rounds"`
	Result     string      `json:"result"`
	Assertions []Assertion `json:"assertions"`
	Guarantees []Guarantee `json:"guarantees"`
	DurationMs int64       `json:"duration_ms,omitempty"`
}

// Case accumulates assertions for one competition case and emits its
// structured result.
type Case struct {
	t   *testing.T
	cfg Config

	mu         sync.Mutex
	assertions []Assertion
	skipped    bool
	started    time.Time
	output     io.Writer
	emitted    bool
}

// NewCase creates a Case for cfg. Zero Rounds/Mode fall back to the default
// configuration. Results are written to os.Stdout unless SetOutput changes it.
func NewCase(cfg Config) *Case {
	if cfg.Rounds <= 0 {
		cfg.Rounds = DefaultRounds
	}
	if strings.TrimSpace(cfg.Mode) == "" {
		cfg.Mode = ModeDefault
	}
	return &Case{
		cfg:     cfg,
		started: time.Now(),
		output:  os.Stdout,
	}
}

// StartCase loads the case configuration from the process environment, creates
// a Case bound to t, and registers cleanup that emits the structured result
// (including result "skip" when t was skipped without failing).
func StartCase(t *testing.T, caseID string) *Case {
	t.Helper()
	cfg, err := LoadConfig(caseID)
	if err != nil {
		t.Fatalf("compete: load config for case %q: %v", caseID, err)
	}
	c := NewCase(cfg)
	c.t = t
	t.Cleanup(func() { c.Emit() })
	return c
}

// Config returns the case configuration.
func (c *Case) Config() Config { return c.cfg }

// Seed returns the case seed.
func (c *Case) Seed() int64 { return c.cfg.Seed }

// Rounds returns the configured round count.
func (c *Case) Rounds() int { return c.cfg.Rounds }

// Run executes fn as a subtest of t and records the subtest's skip state on
// the Case. t.Skipped() is not visible on the parent test, so a case whose
// subtests own the fixture setup must use Case.Run instead of t.Run; otherwise
// a run where every subtest skips would emit result "pass".
//
// Only the direct subtest's skip state is observed: a t.Skip inside a nested
// t.Run is not propagated to this subtest. Subtests that nest further must use
// Case.Run at every level so the inner skip is recorded on the Case.
func (c *Case) Run(t *testing.T, name string, fn func(t *testing.T)) bool {
	return t.Run(name, func(t *testing.T) {
		defer func() {
			if t.Skipped() {
				c.mu.Lock()
				c.skipped = true
				c.mu.Unlock()
			}
		}()
		fn(t)
	})
}

// SetOutput redirects structured result output (nil restores os.Stdout).
func (c *Case) SetOutput(w io.Writer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w == nil {
		c.output = os.Stdout
		return
	}
	c.output = w
}

// Assert records one assertion. When the Case was created by StartCase a failed
// assertion also marks the test failed via t.Errorf (safe from worker
// goroutines). refs optionally anchors the assertion to INV-xx or Dxx.
func (c *Case) Assert(name string, passed bool, detail string, refs ...string) {
	ref := ""
	if len(refs) > 0 {
		parts := make([]string, 0, len(refs))
		for _, r := range refs {
			if trimmed := strings.TrimSpace(r); trimmed != "" {
				parts = append(parts, trimmed)
			}
		}
		ref = strings.Join(parts, ",")
	}
	c.mu.Lock()
	c.assertions = append(c.assertions, Assertion{
		Name:   name,
		Passed: passed,
		Detail: detail,
		Ref:    ref,
	})
	c.mu.Unlock()

	if !passed && c.t != nil {
		c.t.Helper()
		if ref != "" {
			c.t.Errorf("compete assertion failed [%s]: %s: %s", ref, name, detail)
		} else {
			c.t.Errorf("compete assertion failed: %s: %s", name, detail)
		}
	}
}

// Fail records a failed assertion.
func (c *Case) Fail(name, detail string, refs ...string) {
	c.Assert(name, false, detail, refs...)
}

// Result returns the current structured result without emitting it. The result
// is "fail" when any recorded assertion failed or the bound test has failed,
// "skip" when the bound test was skipped without failing, and "pass" otherwise.
func (c *Case) Result() CaseResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buildResultLocked()
}

func (c *Case) buildResultLocked() CaseResult {
	passed := true
	for _, a := range c.assertions {
		if !a.Passed {
			passed = false
			break
		}
	}
	if c.t != nil && c.t.Failed() {
		passed = false
	}
	assertions := make([]Assertion, len(c.assertions))
	copy(assertions, c.assertions)
	result := ResultPass
	switch {
	case !passed:
		result = ResultFail
	case (c.t != nil && c.t.Skipped()) || c.skipped:
		// A skipped test or skipped subtest (for example no database
		// available) must not emit a passing gate result: fail wins over skip,
		// matching how the testing package accounts for a test that fails and
		// is then skipped.
		result = ResultSkip
	}
	return CaseResult{
		CaseID:     c.cfg.CaseID,
		Seed:       c.cfg.Seed,
		Rounds:     c.cfg.Rounds,
		Result:     result,
		Assertions: assertions,
		Guarantees: DefaultGuarantees(),
		DurationMs: time.Since(c.started).Milliseconds(),
	}
}

// WriteResultLine writes the current structured result as
// "EXECYRA_CASE_RESULT <json>" to w without marking the case emitted.
func (c *Case) WriteResultLine(w io.Writer) error {
	if w == nil {
		return errors.New("compete: output writer is nil")
	}
	res := c.Result()
	line, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("compete: marshal result: %w", err)
	}
	if _, err := fmt.Fprintf(w, "%s%s\n", ResultPrefix, line); err != nil {
		return fmt.Errorf("compete: write result: %w", err)
	}
	return nil
}

// Emit writes the structured result line once to the configured output and
// returns the result. Subsequent calls are no-ops that return the current
// result. StartCase calls Emit automatically during test cleanup.
func (c *Case) Emit() CaseResult {
	c.mu.Lock()
	already := c.emitted
	c.emitted = true
	out := c.output
	res := c.buildResultLocked()
	c.mu.Unlock()
	if already {
		return res
	}
	if out == nil {
		out = os.Stdout
	}
	line, err := json.Marshal(res)
	if err != nil {
		c.reportEmitError(fmt.Errorf("compete: marshal result: %w", err))
		return res
	}
	if _, err := fmt.Fprintf(out, "%s%s\n", ResultPrefix, line); err != nil {
		c.reportEmitError(fmt.Errorf("compete: write result: %w", err))
	}
	return res
}

// reportEmitError surfaces a structured-result output failure instead of
// silently dropping the result line: a bound test is failed via t.Errorf,
// otherwise the error goes to stderr.
func (c *Case) reportEmitError(err error) {
	if c.t != nil {
		c.t.Helper()
		c.t.Errorf("%v", err)
		return
	}
	_, _ = fmt.Fprintf(os.Stderr, "%v\n", err)
}
