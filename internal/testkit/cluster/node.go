package cluster

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/emmansun/execyra/internal/testkit/pg"
)

// Node is one independent execyra-api process started by the cluster harness.
type Node struct {
	Index      int
	URL        string
	ListenAddr string
	PID        int

	cmd         *exec.Cmd
	logs        *pg.LogBuffer
	done        chan struct{}
	waitErr     error
	stopTimeout time.Duration
	stopMu      sync.Mutex
}

// Logs returns a snapshot of the combined stdout/stderr JSON logs.
func (n *Node) Logs() string {
	return n.logs.String()
}

// Exited reports whether the process has exited.
func (n *Node) Exited() bool {
	select {
	case <-n.done:
		return true
	default:
		return false
	}
}

// Wait blocks until the process exits and returns the cmd.Wait error.
func (n *Node) Wait() error {
	<-n.done
	return n.waitErr
}

// Stop terminates the process immediately and waits for it to exit. It is
// idempotent. Use StopGraceful when the D16 graceful shutdown path must be
// observed.
func (n *Node) Stop() error {
	n.stopMu.Lock()
	defer n.stopMu.Unlock()
	return n.stopLocked()
}

// StopGraceful asks the process to shut down gracefully (SIGTERM, which the
// API drains within its shutdown window), waits up to timeout for the exit,
// and force-kills the process if it does not exit. On Windows Go cannot
// deliver SIGTERM to another process, so it falls back to a hard kill.
func (n *Node) StopGraceful(timeout time.Duration) error {
	n.stopMu.Lock()
	defer n.stopMu.Unlock()
	if n.Exited() {
		return nil
	}
	if runtime.GOOS == "windows" || timeout <= 0 {
		return n.stopLocked()
	}
	if err := n.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return n.stopLocked()
	}
	if err := n.waitForExit(timeout); err != nil {
		_ = n.cmd.Process.Kill()
		_ = n.waitForExit(n.stopTimeout)
		return fmt.Errorf("cluster: node %d (pid %d) did not shut down gracefully within %s: %w",
			n.Index, n.PID, timeout, err)
	}
	return nil
}

func (n *Node) stopLocked() error {
	if n.Exited() {
		return nil
	}
	killErr := n.cmd.Process.Kill()
	if err := n.waitForExit(n.stopTimeout); err != nil {
		if killErr != nil && !n.Exited() {
			return fmt.Errorf("cluster: kill node %d (pid %d): %v: %w", n.Index, n.PID, killErr, err)
		}
		return fmt.Errorf("cluster: node %d (pid %d): %w", n.Index, n.PID, err)
	}
	return nil
}

func (n *Node) waitForExit(timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-n.done:
		return nil
	case <-timer.C:
		return fmt.Errorf("did not exit within %s", timeout)
	}
}

func freeListenAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("cluster: allocate listen port: %w", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		return "", fmt.Errorf("cluster: release listen port %s: %w", addr, err)
	}
	return addr, nil
}

// allocateListenAddr allocates a free loopback address that is not in avoid.
func allocateListenAddr(avoid map[string]struct{}) (string, error) {
	for tries := 0; tries < 32; tries++ {
		addr, err := freeListenAddr()
		if err != nil {
			return "", err
		}
		if _, taken := avoid[addr]; !taken {
			return addr, nil
		}
	}
	return "", fmt.Errorf("cluster: could not allocate a listen port outside the %d avoided addresses", len(avoid))
}

// spawn starts a node process for index. The newly allocated listen address
// never reuses any address in avoid or on an existing node handle: ephemeral
// port allocation is not guaranteed to differ after a close, so restarted
// nodes would otherwise be able to race back onto their previous port.
func (c *Cluster) spawn(index int, avoid ...string) (*Node, error) {
	avoidAddrs := make(map[string]struct{}, len(avoid)+len(c.Nodes()))
	for _, addr := range avoid {
		if addr != "" {
			avoidAddrs[addr] = struct{}{}
		}
	}
	for _, node := range c.Nodes() {
		if node != nil && node.ListenAddr != "" {
			avoidAddrs[node.ListenAddr] = struct{}{}
		}
	}
	const maxAttempts = 3
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		addr, err := allocateListenAddr(avoidAddrs)
		if err != nil {
			return nil, err
		}
		cmd := exec.Command(c.binaryPath, c.nodeArgs()...)
		cmd.Env = c.nodeEnv(addr)
		logs := &pg.LogBuffer{}
		cmd.Stdout = logs
		cmd.Stderr = logs
		if err := cmd.Start(); err != nil {
			return nil, fmt.Errorf("start node %d process: %w", index, err)
		}
		node := &Node{
			Index:       index,
			URL:         "http://" + addr,
			ListenAddr:  addr,
			PID:         cmd.Process.Pid,
			cmd:         cmd,
			logs:        logs,
			done:        make(chan struct{}),
			stopTimeout: c.cfg.StopTimeout,
		}
		go func() {
			node.waitErr = cmd.Wait()
			close(node.done)
		}()
		if err := c.waitReady(node); err != nil {
			logText := logs.String()
			_ = node.Stop()
			lastErr = fmt.Errorf("node %d (%s) not ready: %w", index, addr, err)
			if attempt < maxAttempts && isBindRetry(logText) {
				// Never retry onto an address that just failed to bind.
				avoidAddrs[addr] = struct{}{}
				continue
			}
			return nil, lastErr
		}
		return node, nil
	}
	return nil, lastErr
}

func isBindRetry(logs string) bool {
	lower := strings.ToLower(logs)
	return strings.Contains(lower, "address already in use") ||
		strings.Contains(lower, "only one usage of each socket address") ||
		strings.Contains(lower, "listen on ")
}

func (c *Cluster) waitReady(node *Node) error {
	deadline := time.Now().Add(c.cfg.StartTimeout)
	client := &http.Client{Timeout: 750 * time.Millisecond}
	var lastProbeErr error
	for {
		select {
		case <-node.done:
			return fmt.Errorf("process exited before ready (wait error: %v): %s",
				node.waitErr, strings.TrimSpace(node.logs.String()))
		default:
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("not ready within %s (last probe error: %v): %s",
				c.cfg.StartTimeout, lastProbeErr, strings.TrimSpace(node.logs.String()))
		}
		probeCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		req, reqErr := http.NewRequestWithContext(probeCtx, http.MethodGet, node.URL+"/v1/tasks", nil)
		if reqErr != nil {
			lastProbeErr = reqErr
		} else if resp, doErr := client.Do(req); doErr != nil {
			lastProbeErr = doErr
		} else {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			cancel()
			if resp.StatusCode > 0 {
				return nil
			}
		}
		cancel()
		select {
		case <-node.done:
			return fmt.Errorf("process exited before ready (wait error: %v): %s",
				node.waitErr, strings.TrimSpace(node.logs.String()))
		case <-time.After(50 * time.Millisecond):
		}
	}
}
