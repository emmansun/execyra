package pg

import (
	"bytes"
	"sync"
)

// Default fixture values used by the testkit fixtures and their callers.
const (
	DefaultLeaseSecret     = "0123456789abcdef0123456789abcdef"
	DefaultManagementToken = "mgmt-test-token-0123456789"
	DefaultDaemonToken     = "daemon-test-token-0123456789"
	DefaultDaemonToken2    = "daemon-test-token2-0123456789"
	DefaultDaemonID        = "daemon-1"
	DefaultDaemonID2       = "daemon-2"
	DefaultProvider        = "codex"
	DefaultRepoURL         = "https://github.com/example/repo.git"
	DefaultRef             = "main"
	DefaultInstruction     = "do the thing"
)

// DaemonToken binds a bootstrap daemon token to its stable daemon_id.
type DaemonToken struct {
	DaemonID string
	Token    string
}

// LogBuffer is a concurrency-safe bytes.Buffer used to capture API or process
// logs in tests.
type LogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p to the buffer.
func (b *LogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String returns a snapshot of the buffer.
func (b *LogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Reset clears the buffer.
func (b *LogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}
