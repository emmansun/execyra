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
	"sync"
	"testing"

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
