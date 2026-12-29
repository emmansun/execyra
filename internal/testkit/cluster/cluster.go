// Package cluster provides a multi-process execyra-api test harness (task
// 7.3). Each node is a separately executed execyra-api binary listening on its
// own random local port with its own connection pool, all sharing the same
// PostgreSQL schema and identical LEASE_SECRET*/LEASE_KEY_VERSION settings so
// lease tokens are verifiable across processes.
//
// The harness deliberately does not use the test-binary re-exec trick: it
// builds ./cmd/execyra-api once at runtime (or uses the prebuilt binary named
// by the EXECYRA_API_BIN environment variable) and execs K independent
// processes. CI should pin EXECYRA_API_BIN to avoid a runtime `go build` and
// any shared-cache contention.
package cluster

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/emmansun/execyra/internal/testkit/pg"
)

// Cluster is a set of independent execyra-api processes over one pg.DB schema.
type Cluster struct {
	DB *pg.DB

	cfg        Config
	binaryPath string

	mu    sync.Mutex
	nodes []*Node
}

// StartCluster starts n execyra-api processes sharing db and the same lease
// secrets/key versions, and registers cleanup on test completion.
func StartCluster(t *testing.T, db *pg.DB, n int, opts ...Option) *Cluster {
	t.Helper()
	cfg := Config{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return StartClusterWithConfig(t, db, n, cfg)
}

// StartClusterWithConfig is StartCluster using an explicit Config.
func StartClusterWithConfig(t *testing.T, db *pg.DB, n int, cfg Config) *Cluster {
	t.Helper()
	if db == nil {
		t.Fatalf("cluster: db is required")
	}
	if db.DSN == "" {
		t.Fatalf("cluster: db.DSN is required")
	}
	if n < 1 {
		t.Fatalf("cluster: n must be >= 1, got %d", n)
	}
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		t.Fatalf("cluster: invalid config: %v", err)
	}
	binaryPath, err := ensureBinary(normalized.BinaryPath)
	if err != nil {
		t.Fatalf("cluster: %v", err)
	}
	if _, err := os.Stat(binaryPath); err != nil {
		t.Fatalf("cluster: binary %q is not usable: %v", binaryPath, err)
	}

	c := &Cluster{DB: db, cfg: normalized, binaryPath: binaryPath}
	for i := 0; i < n; i++ {
		node, err := c.spawn(i)
		if err != nil {
			if stopErr := c.Stop(); stopErr != nil {
				t.Logf("cluster: cleanup after failed start: %v", stopErr)
			}
			t.Fatalf("cluster: start node %d: %v", i, err)
		}
		c.mu.Lock()
		c.nodes = append(c.nodes, node)
		c.mu.Unlock()
	}
	t.Cleanup(func() {
		if err := c.Stop(); err != nil {
			t.Logf("cluster: cleanup stop: %v", err)
		}
	})
	return c
}

// StartClusterExpectStartupFailure launches one execyra-api process with cfg
// and waits for it to exit on its own. It is meant for startup self-check
// failures (for example VerifyLeaseKeyInvariants rejecting an active lease
// signed with a removed key version): the returned string is the combined
// stdout/stderr logs and the error is the cmd.Wait result (non-nil for a
// non-zero exit). If the process is still running after StartTimeout it is
// killed and the test fails, because a node that stays up means the expected
// startup failure did not happen. A cleanup safety net kills the process if
// the test panics or fails before the wait completes.
func StartClusterExpectStartupFailure(t *testing.T, db *pg.DB, cfg Config) (string, error) {
	t.Helper()
	if db == nil {
		t.Fatalf("cluster: db is required")
	}
	if db.DSN == "" {
		t.Fatalf("cluster: db.DSN is required")
	}
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		t.Fatalf("cluster: invalid config: %v", err)
	}
	binaryPath, err := ensureBinary(normalized.BinaryPath)
	if err != nil {
		t.Fatalf("cluster: %v", err)
	}
	if _, err := os.Stat(binaryPath); err != nil {
		t.Fatalf("cluster: binary %q is not usable: %v", binaryPath, err)
	}

	c := &Cluster{DB: db, cfg: normalized, binaryPath: binaryPath}
	addr, err := allocateListenAddr(nil)
	if err != nil {
		t.Fatalf("cluster: %v", err)
	}
	cmd := exec.Command(binaryPath, c.nodeArgs()...)
	cmd.Env = c.nodeEnv(addr)
	logs := &pg.LogBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("cluster: start process: %v", err)
	}
	done := make(chan error, 1)
	exited := make(chan struct{})
	go func() {
		err := cmd.Wait()
		done <- err
		close(exited)
	}()
	t.Cleanup(func() {
		select {
		case <-exited:
			return
		default:
		}
		if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Logf("cluster: cleanup kill startup-failure process: %v", err)
		}
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			t.Logf("cluster: startup-failure process did not exit after cleanup kill")
		}
	})

	timer := time.NewTimer(normalized.StartTimeout)
	defer timer.Stop()
	select {
	case waitErr := <-done:
		return logs.String(), waitErr
	case <-timer.C:
		killErr := cmd.Process.Kill()
		var waitErr error
		waitTimer := time.NewTimer(10 * time.Second)
		defer waitTimer.Stop()
		select {
		case waitErr = <-done:
		case <-waitTimer.C:
			t.Fatalf("cluster: process did not exit within %s or after kill (expected startup failure); kill=%v; logs: %s",
				normalized.StartTimeout, killErr, logs.String())
			return "", nil
		}
		if killErr != nil || !terminatedByKill(waitErr) {
			// The process exited on its own right at the timeout boundary
			// (Kill found it already gone, or the wait status shows a natural
			// exit): report that real exit instead of a misleading "still
			// running" failure.
			return logs.String(), waitErr
		}
		t.Fatalf("cluster: process did not exit within %s (expected startup failure); kill=%v wait=%v; logs: %s",
			normalized.StartTimeout, killErr, waitErr, logs.String())
		return "", nil
	}
}

// terminatedByKill reports whether waitErr indicates the process ended because
// of our Kill call. On Unix SIGKILL surfaces as exit code -1; on Windows
// TerminateProcess reports a non-negative code and a successful Kill already
// proves the process was still alive at the deadline.
func terminatedByKill(waitErr error) bool {
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		return false
	}
	if runtime.GOOS == "windows" {
		return true
	}
	return exitErr.ExitCode() == -1
}

// Size returns the number of nodes in the cluster.
func (c *Cluster) Size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.nodes)
}

// Nodes returns a snapshot slice of the current node handles.
func (c *Cluster) Nodes() []*Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*Node, len(c.nodes))
	copy(out, c.nodes)
	return out
}

// Node returns the current node at index, or nil when index is out of range.
func (c *Cluster) Node(index int) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	if index < 0 || index >= len(c.nodes) {
		return nil
	}
	return c.nodes[index]
}

// URLs returns the base URLs of all current nodes in index order.
func (c *Cluster) URLs() []string {
	nodes := c.Nodes()
	urls := make([]string, len(nodes))
	for i, node := range nodes {
		urls[i] = node.URL
	}
	return urls
}

// Stop terminates all node processes and waits for them to exit. It is
// idempotent.
func (c *Cluster) Stop() error {
	nodes := c.Nodes()
	var errs []error
	for _, node := range nodes {
		if node == nil {
			continue
		}
		if err := node.Stop(); err != nil {
			errs = append(errs, fmt.Errorf("node %d: %w", node.Index, err))
		}
	}
	return errors.Join(errs...)
}

// StopNode stops one node process without replacing it.
func (c *Cluster) StopNode(t *testing.T, index int) {
	t.Helper()
	node := c.Node(index)
	if node == nil {
		t.Fatalf("cluster: node index %d out of range (size %d)", index, c.Size())
	}
	if err := node.Stop(); err != nil {
		t.Fatalf("cluster: stop node %d: %v", index, err)
	}
}

// RestartNode stops the node at index and starts a fresh process for the same
// index with a new PID and a newly allocated random port (never the previous
// port), keeping the same shared database and lease secrets. It returns the
// new node handle.
func (c *Cluster) RestartNode(t *testing.T, index int) *Node {
	t.Helper()
	c.mu.Lock()
	if index < 0 || index >= len(c.nodes) {
		size := len(c.nodes)
		c.mu.Unlock()
		t.Fatalf("cluster: node index %d out of range (size %d)", index, size)
	}
	old := c.nodes[index]
	c.mu.Unlock()

	if old != nil {
		if err := old.Stop(); err != nil {
			t.Fatalf("cluster: stop node %d for restart: %v", index, err)
		}
	}
	var avoid []string
	if old != nil {
		avoid = append(avoid, old.ListenAddr)
	}
	fresh, err := c.spawn(index, avoid...)
	if err != nil {
		t.Fatalf("cluster: restart node %d: %v", index, err)
	}
	c.mu.Lock()
	c.nodes[index] = fresh
	c.mu.Unlock()
	return fresh
}

// Restart stops every node and starts a fresh process per index (new PIDs,
// new random ports that never reuse the pre-restart ports) with the same
// shared configuration and database.
func (c *Cluster) Restart(t *testing.T) {
	t.Helper()
	old := c.Nodes()
	size := len(old)
	oldAddrs := make([]string, 0, size)
	for _, node := range old {
		if node == nil {
			continue
		}
		if node.ListenAddr != "" {
			oldAddrs = append(oldAddrs, node.ListenAddr)
		}
		if err := node.Stop(); err != nil {
			t.Fatalf("cluster: stop node %d for restart: %v", node.Index, err)
		}
	}
	fresh := make([]*Node, size)
	avoid := append([]string(nil), oldAddrs...)
	for i := 0; i < size; i++ {
		node, err := c.spawn(i, avoid...)
		if err != nil {
			for j := 0; j < i; j++ {
				if fresh[j] != nil {
					_ = fresh[j].Stop()
				}
			}
			t.Fatalf("cluster: restart node %d: %v", i, err)
		}
		fresh[i] = node
		// c.nodes is only replaced after every node spawned, so accumulate
		// the addresses of the nodes already started in this round.
		if node.ListenAddr != "" {
			avoid = append(avoid, node.ListenAddr)
		}
	}
	c.mu.Lock()
	c.nodes = fresh
	c.mu.Unlock()
}
