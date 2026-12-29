package compete_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emmansun/execyra/internal/testkit/compete"
)

func TestConfigDefaultsAndEnvironment(t *testing.T) {
	cfg, err := compete.ConfigFromEnv("RH-M1-CASE-1", nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv defaults: %v", err)
	}
	if cfg.CaseID != "RH-M1-CASE-1" || cfg.Rounds != compete.DefaultRounds || cfg.Mode != compete.ModeDefault {
		t.Fatalf("default config = %+v, want case RH-M1-CASE-1 rounds 20 mode default", cfg)
	}
	if cfg.SeedExplicit {
		t.Fatalf("SeedExplicit = true for generated seed")
	}

	cfg, err = compete.ConfigFromEnv("CASE-EXPLICIT", []string{
		compete.EnvRounds + "=35",
		compete.EnvSeed + "=123456789",
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv explicit: %v", err)
	}
	if cfg.Rounds != 35 || cfg.Seed != 123456789 || !cfg.SeedExplicit {
		t.Fatalf("explicit config = %+v, want rounds 35 seed 123456789 explicit", cfg)
	}
	if cfg.Mode != compete.ModeDefault {
		t.Fatalf("mode without %s = %q, want default", compete.EnvMode, cfg.Mode)
	}

	heavy, err := compete.ConfigFromEnv("CASE-HEAVY", []string{compete.EnvMode + "=HEAVY"})
	if err != nil {
		t.Fatalf("ConfigFromEnv heavy: %v", err)
	}
	if heavy.Rounds != compete.HeavyRounds || heavy.Mode != compete.ModeHeavy {
		t.Fatalf("heavy config = %+v, want rounds 100 mode heavy", heavy)
	}
	stress, err := compete.ConfigFromEnv("CASE-STRESS", []string{compete.EnvMode + "=stress"})
	if err != nil {
		t.Fatalf("ConfigFromEnv stress: %v", err)
	}
	if stress.Rounds != compete.StressRounds || stress.Mode != compete.ModeStress {
		t.Fatalf("stress config = %+v, want rounds 1000 mode stress", stress)
	}

	// Explicit rounds override the mode's round count.
	override, err := compete.ConfigFromEnv("CASE-OVERRIDE", []string{
		compete.EnvMode + "=heavy",
		compete.EnvRounds + "=7",
		compete.EnvSeed + "=-42",
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv override: %v", err)
	}
	if override.Rounds != 7 || override.Mode != compete.ModeHeavy || override.Seed != -42 || !override.SeedExplicit {
		t.Fatalf("override config = %+v, want rounds 7 mode heavy seed -42", override)
	}

	badCases := []struct {
		name string
		id   string
		env  []string
	}{
		{"empty case id", "   ", nil},
		{"zero rounds", "CASE", []string{compete.EnvRounds + "=0"}},
		{"negative rounds", "CASE", []string{compete.EnvRounds + "=-3"}},
		{"non numeric rounds", "CASE", []string{compete.EnvRounds + "=abc"}},
		{"bad seed", "CASE", []string{compete.EnvSeed + "=not-a-number"}},
		{"unknown mode", "CASE", []string{compete.EnvMode + "=turbo"}},
	}
	for _, tc := range badCases {
		if _, err := compete.ConfigFromEnv(tc.id, tc.env); err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
	}

	// LoadConfig reads the process environment.
	t.Setenv(compete.EnvRounds, "3")
	t.Setenv(compete.EnvSeed, "987654321")
	t.Setenv(compete.EnvMode, "")
	loaded, err := compete.LoadConfig("CASE-LOAD")
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if loaded.Rounds != 3 || loaded.Seed != 987654321 || !loaded.SeedExplicit || loaded.Mode != compete.ModeDefault {
		t.Fatalf("LoadConfig = %+v, want rounds 3 seed 987654321 mode default", loaded)
	}
}

func TestRoundSeedDeterministicAndDistinct(t *testing.T) {
	a := compete.Config{Seed: 42}
	b := compete.Config{Seed: 42}
	c := compete.Config{Seed: 43}
	seen := map[int64]bool{}
	for round := 0; round < 20; round++ {
		sa := a.RoundSeed(round)
		if sa != b.RoundSeed(round) {
			t.Fatalf("RoundSeed(%d) not deterministic: %d vs %d", round, sa, b.RoundSeed(round))
		}
		if sa == c.RoundSeed(round) {
			t.Fatalf("RoundSeed(%d) ignores base seed: %d", round, sa)
		}
		if sa < 0 {
			t.Fatalf("RoundSeed(%d) = %d, want non-negative", round, sa)
		}
		if seen[sa] {
			t.Fatalf("RoundSeed(%d) repeated value %d", round, sa)
		}
		seen[sa] = true
	}
	if a.RoundSeed(0) == a.RoundSeed(1) {
		t.Fatalf("RoundSeed(0) == RoundSeed(1) = %d", a.RoundSeed(0))
	}
}

func TestBarrierBlocksUntilAllPartiesAndReuses(t *testing.T) {
	b := compete.NewBarrier(2)
	if b.Parties() != 2 {
		t.Fatalf("Parties() = %d, want 2", b.Parties())
	}

	// First party blocks until the second arrives.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		close(entered)
		firstDone <- b.Wait(ctx)
	}()
	<-entered
	select {
	case err := <-firstDone:
		t.Fatalf("barrier released before all parties arrived: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := b.Wait(ctx); err != nil {
		t.Fatalf("second Wait: %v", err)
	}
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first Wait after release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("first Wait did not return after release")
	}

	// Reuse the same barrier across many rounds: every party must observe
	// every round-synchronised completion.
	const parties = 3
	const rounds = 50
	cyclic := compete.NewBarrier(parties)
	roundCtx, roundCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer roundCancel()
	var wg sync.WaitGroup
	errCh := make(chan error, parties)
	for p := 0; p < parties; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for round := 0; round < rounds; round++ {
				if err := cyclic.Wait(roundCtx); err != nil {
					errCh <- err
					return
				}
			}
		}(p)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("cyclic barrier wait failed: %v", err)
	}
}

func TestBarrierContextCancellation(t *testing.T) {
	b := compete.NewBarrier(2)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := b.Wait(ctx); err != context.DeadlineExceeded {
		t.Fatalf("Wait with expired ctx = %v, want context.DeadlineExceeded", err)
	}
	// The cancelled wait poisons the barrier: later rounds must fail loudly
	// instead of reusing a mismatched generation.
	if !b.Broken() {
		t.Fatalf("Broken() = false after a timed-out Wait")
	}
	if err := b.PoisonError(); err != context.DeadlineExceeded {
		t.Fatalf("PoisonError() = %v, want context.DeadlineExceeded", err)
	}
	if err := b.Wait(context.Background()); err != compete.ErrBarrierPoisoned {
		t.Fatalf("Wait on poisoned barrier = %v, want ErrBarrierPoisoned", err)
	}

	single := compete.NewBarrier(1)
	if err := single.Wait(context.Background()); err != nil {
		t.Fatalf("single-party barrier Wait: %v", err)
	}
	expired, cancelExpired := context.WithCancel(context.Background())
	cancelExpired()
	if err := single.Wait(expired); err != context.Canceled {
		t.Fatalf("single-party barrier with canceled ctx = %v, want context.Canceled", err)
	}
	if err := single.Wait(context.Background()); err != compete.ErrBarrierPoisoned {
		t.Fatalf("single-party poisoned barrier Wait = %v, want ErrBarrierPoisoned", err)
	}
}

func TestBarrierPoisonWakesPeersAndNeverReleases(t *testing.T) {
	b := compete.NewBarrier(3)
	peerDone := make(chan error, 1)
	go func() { peerDone <- b.Wait(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if err := b.Wait(ctx); err != context.DeadlineExceeded {
		t.Fatalf("timed-out Wait = %v, want context.DeadlineExceeded", err)
	}
	select {
	case err := <-peerDone:
		if err != compete.ErrBarrierPoisoned {
			t.Fatalf("blocked peer Wait = %v, want ErrBarrierPoisoned", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("blocked peer was not woken by barrier poisoning")
	}
	if err := b.Wait(context.Background()); err != compete.ErrBarrierPoisoned {
		t.Fatalf("reused poisoned barrier Wait = %v, want ErrBarrierPoisoned", err)
	}
}

func TestEmitSurfacesWriteErrors(t *testing.T) {
	c := compete.NewCase(compete.Config{CaseID: "CASE-WRITE-ERR", Rounds: 1, Seed: 1})
	c.SetOutput(failingWriter{})
	// Emit must not panic and must return the structured result even when the
	// output fails; with no bound test the error goes to stderr.
	res := c.Emit()
	if res.CaseID != "CASE-WRITE-ERR" || res.Result != compete.ResultPass {
		t.Fatalf("Emit result = %+v", res)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestStructuredResultPassAndGuaranteeLabels(t *testing.T) {
	c := compete.NewCase(compete.Config{CaseID: "RH-M1-COMPETE-001", Rounds: 2, Seed: 12345})
	var buf bytes.Buffer
	c.SetOutput(&buf)

	c.Assert("at most one authoritative lease", true, "exactly one lease per round", "INV-01")
	c.Assert("lease owner is unique", true, "no split brain across 2 rounds", "D4")
	res := c.Emit()
	if res.CaseID != "RH-M1-COMPETE-001" || res.Seed != 12345 || res.Rounds != 2 || res.Result != compete.ResultPass {
		t.Fatalf("result = %+v, want pass for RH-M1-COMPETE-001 seed 12345", res)
	}
	if len(res.Assertions) != 2 {
		t.Fatalf("assertions len = %d, want 2", len(res.Assertions))
	}
	if res.Assertions[0].Name != "at most one authoritative lease" ||
		!res.Assertions[0].Passed || res.Assertions[0].Ref != "INV-01" ||
		res.Assertions[0].Detail != "exactly one lease per round" {
		t.Fatalf("assertion[0] = %+v", res.Assertions[0])
	}
	if res.Assertions[1].Ref != "D4" || !res.Assertions[1].Passed {
		t.Fatalf("assertion[1] = %+v", res.Assertions[1])
	}

	if len(res.Guarantees) != 2 {
		t.Fatalf("guarantees len = %d, want 2", len(res.Guarantees))
	}
	g1, g2 := res.Guarantees[0], res.Guarantees[1]
	if g1.Label != "至多一个权威 Lease = M1 已验证" || g1.Target != compete.TargetM1 || !g1.VerifiedInM1 {
		t.Fatalf("guarantee[0] = %+v, want M1 verified label", g1)
	}
	if g2.Label != "至多一个运行中 Agent 进程 = M2 目标" || g2.Target != compete.TargetM2 || g2.VerifiedInM1 {
		t.Fatalf("guarantee[1] = %+v, want M2 target label", g2)
	}

	// Emit is idempotent: a second call must not append another line.
	lineCount := strings.Count(buf.String(), compete.ResultPrefix)
	if lineCount != 1 {
		t.Fatalf("emitted result lines = %d, want 1", lineCount)
	}
	_ = c.Emit()
	if got := strings.Count(buf.String(), compete.ResultPrefix); got != 1 {
		t.Fatalf("second Emit produced %d lines, want 1", got)
	}

	// The output line is valid structured JSON with the required fields.
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 || !strings.HasPrefix(lines[0], compete.ResultPrefix) {
		t.Fatalf("output = %q, want single prefixed line", buf.String())
	}
	payload := strings.TrimPrefix(lines[0], compete.ResultPrefix)
	var raw map[string]any
	if err := json.Unmarshal([]byte(payload), &raw); err != nil {
		t.Fatalf("result line is not valid JSON: %v: %s", err, payload)
	}
	for _, key := range []string{"case_id", "seed", "result", "assertions", "guarantees"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("result JSON missing key %q: %s", key, payload)
		}
	}
	var decoded compete.CaseResult
	if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
		t.Fatalf("decode structured result: %v", err)
	}
	if decoded.CaseID != res.CaseID || decoded.Seed != res.Seed || decoded.Result != compete.ResultPass ||
		len(decoded.Assertions) != 2 || len(decoded.Guarantees) != 2 ||
		decoded.Guarantees[0].Label != "至多一个权威 Lease = M1 已验证" ||
		decoded.Guarantees[1].Label != "至多一个运行中 Agent 进程 = M2 目标" {
		t.Fatalf("decoded structured result = %+v", decoded)
	}

	// WriteResultLine also writes the same prefixed JSON line.
	var buf2 bytes.Buffer
	if err := c.WriteResultLine(&buf2); err != nil {
		t.Fatalf("WriteResultLine: %v", err)
	}
	if !strings.HasPrefix(buf2.String(), compete.ResultPrefix) {
		t.Fatalf("WriteResultLine output = %q", buf2.String())
	}
}

func TestStructuredResultFailureAnchorsInvariantOrDecision(t *testing.T) {
	c := compete.NewCase(compete.Config{CaseID: "RH-M1-COMPETE-002", Rounds: 5, Seed: 77})
	var buf bytes.Buffer
	c.SetOutput(&buf)

	c.Assert("single lease invariant", false, "observed two active leases in round 3", "INV-02")
	c.Fail("daemon identity single owner", "two daemons reported complete", "D5")
	res := c.Emit()
	if res.Result != compete.ResultFail {
		t.Fatalf("result = %q, want fail", res.Result)
	}
	if len(res.Assertions) != 2 {
		t.Fatalf("assertions len = %d, want 2", len(res.Assertions))
	}
	if res.Assertions[0].Passed || res.Assertions[0].Ref != "INV-02" ||
		!strings.Contains(res.Assertions[0].Detail, "two active leases") {
		t.Fatalf("assertion[0] = %+v", res.Assertions[0])
	}
	if res.Assertions[1].Passed || res.Assertions[1].Ref != "D5" {
		t.Fatalf("assertion[1] = %+v", res.Assertions[1])
	}

	var decoded compete.CaseResult
	payload := strings.TrimPrefix(strings.TrimSpace(buf.String()), compete.ResultPrefix)
	if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
		t.Fatalf("decode structured result: %v", err)
	}
	if decoded.Result != compete.ResultFail || decoded.Seed != 77 || decoded.Rounds != 5 ||
		len(decoded.Assertions) != 2 || decoded.Assertions[0].Ref != "INV-02" ||
		!strings.Contains(decoded.Assertions[0].Detail, "two active leases") ||
		decoded.Assertions[1].Ref != "D5" {
		t.Fatalf("decoded failure result = %+v", decoded)
	}
}

func TestResultWithoutAssertionsHasEmptyArrayAndGuarantees(t *testing.T) {
	c := compete.NewCase(compete.Config{CaseID: "CASE-EMPTY", Rounds: 0, Seed: 1})
	var buf bytes.Buffer
	c.SetOutput(&buf)
	if c.Rounds() != compete.DefaultRounds {
		t.Fatalf("Rounds() = %d, want default %d", c.Rounds(), compete.DefaultRounds)
	}
	if c.Config().Mode != compete.ModeDefault {
		t.Fatalf("Mode = %q, want default", c.Config().Mode)
	}
	if c.Result().Result != compete.ResultPass {
		t.Fatalf("empty case result = %q, want pass", c.Result().Result)
	}
	if err := c.WriteResultLine(&buf); err != nil {
		t.Fatalf("WriteResultLine: %v", err)
	}
	payload := strings.TrimSpace(strings.TrimPrefix(buf.String(), compete.ResultPrefix))
	if !strings.Contains(payload, `"assertions":[]`) {
		t.Fatalf("empty assertions should marshal as []: %s", payload)
	}
	var decoded compete.CaseResult
	if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(decoded.Assertions) != 0 || len(decoded.Guarantees) != 2 {
		t.Fatalf("decoded = %+v, want 0 assertions and 2 guarantees", decoded)
	}
}

func TestStartCaseSkipEmitsSkipResult(t *testing.T) {
	t.Setenv(compete.EnvRounds, "2")
	t.Setenv(compete.EnvSeed, "99")
	t.Setenv(compete.EnvMode, "")

	var (
		buf     bytes.Buffer
		started *compete.Case
	)
	t.Run("skipped", func(t *testing.T) {
		c := compete.StartCase(t, "CASE-SKIP")
		c.SetOutput(&buf)
		c.Assert("setup assertion", true, "ok", "D1")
		started = c
		t.Skip("no database available")
	})
	if started == nil {
		t.Fatalf("subtest did not run")
	}
	// A skipped test must never emit result "pass": Release Gate evidence is
	// built from these structured lines.
	res := started.Result()
	if res.Result != compete.ResultSkip {
		t.Fatalf("result after skipped subtest = %q, want %q", res.Result, compete.ResultSkip)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 || !strings.HasPrefix(lines[0], compete.ResultPrefix) {
		t.Fatalf("output = %q, want single prefixed result line", buf.String())
	}
	if strings.Contains(buf.String(), `"result":"pass"`) {
		t.Fatalf("skipped test emitted result pass: %s", buf.String())
	}
	var decoded compete.CaseResult
	if err := json.Unmarshal([]byte(strings.TrimPrefix(lines[0], compete.ResultPrefix)), &decoded); err != nil {
		t.Fatalf("decode skip result: %v", err)
	}
	if decoded.Result != compete.ResultSkip || decoded.CaseID != "CASE-SKIP" ||
		decoded.Rounds != 2 || decoded.Seed != 99 || len(decoded.Assertions) != 1 {
		t.Fatalf("decoded skip result = %+v", decoded)
	}
}

func TestCaseRunPropagatesSubtestSkip(t *testing.T) {
	c := compete.NewCase(compete.Config{CaseID: "CASE-SUBTEST-SKIP", Rounds: 1, Seed: 7})
	var buf bytes.Buffer
	c.SetOutput(&buf)
	c.Run(t, "skipped", func(t *testing.T) {
		c.Assert("subtest setup", true, "ok", "D1")
		t.Skip("dependency unavailable")
	})
	if res := c.Result(); res.Result != compete.ResultSkip {
		t.Fatalf("result after skipped subtest = %q, want %q", res.Result, compete.ResultSkip)
	}
	if res := c.Emit(); res.Result != compete.ResultSkip || !strings.Contains(buf.String(), `"result":"skip"`) {
		t.Fatalf("emitted result = %+v, output = %q", res, buf.String())
	}

	// A passing subtest must not mark the case skipped.
	ok := compete.NewCase(compete.Config{CaseID: "CASE-SUBTEST-PASS", Rounds: 1, Seed: 8})
	ok.Run(t, "passing", func(t *testing.T) {
		ok.Assert("subtest assertion", true, "ok", "INV-01")
	})
	if res := ok.Result(); res.Result != compete.ResultPass {
		t.Fatalf("result after passing subtest = %q, want %q", res.Result, compete.ResultPass)
	}
}

func TestStartCaseLoadsConfigAndAutoEmits(t *testing.T) {
	t.Setenv(compete.EnvRounds, "2")
	t.Setenv(compete.EnvSeed, "99")
	t.Setenv(compete.EnvMode, "")

	var started *compete.Case
	t.Run("case", func(t *testing.T) {
		c := compete.StartCase(t, "CASE-START")
		c.SetOutput(io.Discard)
		if c.Config().CaseID != "CASE-START" || c.Rounds() != 2 || c.Seed() != 99 {
			t.Fatalf("StartCase config = %+v", c.Config())
		}
		c.Assert("first assertion", true, "ok", "D1")
		started = c
	})
	if started == nil {
		t.Fatalf("subtest did not run")
	}
	res := started.Result()
	if res.Result != compete.ResultPass || res.CaseID != "CASE-START" ||
		res.Seed != 99 || len(res.Assertions) != 1 {
		t.Fatalf("result after StartCase cleanup = %+v", res)
	}
}

// TestStartCaseFailWinsOverSkip runs itself as a helper process so a genuinely
// failed-and-skipped test does not fail the outer test binary. The structured
// result must be "fail": fail takes precedence over skip, matching the testing
// package's accounting for a test that fails and is then skipped.
func TestStartCaseFailWinsOverSkip(t *testing.T) {
	const helperEnv = "EXECYRA_COMPETE_FAIL_SKIP_HELPER"
	if os.Getenv(helperEnv) == "1" {
		c := compete.StartCase(t, "CASE-FAIL-SKIP")
		c.Assert("failing assertion", false, "boom", "INV-01")
		t.Skip("dependency unavailable after failure")
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestStartCaseFailWinsOverSkip$", "-test.v")
	cmd.Env = append(os.Environ(), helperEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("helper process exited cleanly, want failed test exit\n%s", out)
	}
	var got *compete.CaseResult
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.HasPrefix(line, compete.ResultPrefix) {
			continue
		}
		var res compete.CaseResult
		if jerr := json.Unmarshal([]byte(strings.TrimPrefix(line, compete.ResultPrefix)), &res); jerr != nil {
			t.Fatalf("decode helper result: %v\n%s", jerr, out)
		}
		got = &res
	}
	if got == nil {
		t.Fatalf("helper process emitted no structured result:\n%s", out)
	}
	if got.Result != compete.ResultFail {
		t.Fatalf("fail+skip result = %q, want %q", got.Result, compete.ResultFail)
	}
	if strings.Contains(string(out), `"result":"skip"`) || strings.Contains(string(out), `"result":"pass"`) {
		t.Fatalf("fail+skip emitted a non-fail gate result:\n%s", out)
	}
}
