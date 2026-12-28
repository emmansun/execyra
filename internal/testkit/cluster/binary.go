package cluster

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// ApiBinaryEnv overrides the execyra-api binary used by the cluster harness.
// It is checked when Config.BinaryPath is empty.
const ApiBinaryEnv = "EXECYRA_API_BIN"

var (
	binaryMu   sync.Mutex
	binaryOnce sync.Once
	builtPath  string
	builtDir   string
	buildErr   error
)

// ensureBinary resolves the execyra-api binary path: explicit override first,
// then EXECYRA_API_BIN, otherwise it builds ./cmd/execyra-api once into a
// temporary directory that CleanupBuiltBinary removes.
func ensureBinary(override string) (string, error) {
	override = strings.TrimSpace(override)
	if override != "" {
		return override, nil
	}
	if env := strings.TrimSpace(os.Getenv(ApiBinaryEnv)); env != "" {
		return env, nil
	}
	binaryOnce.Do(buildDefaultBinary)
	binaryMu.Lock()
	defer binaryMu.Unlock()
	if buildErr != nil {
		return "", buildErr
	}
	if builtPath == "" {
		return "", errors.New("cluster: execyra-api binary was not built")
	}
	return builtPath, nil
}

func buildDefaultBinary() {
	root, err := moduleRoot()
	if err != nil {
		binaryMu.Lock()
		buildErr = err
		binaryMu.Unlock()
		return
	}
	dir, err := os.MkdirTemp("", "execyra-api-bin-*")
	if err != nil {
		binaryMu.Lock()
		buildErr = fmt.Errorf("cluster: create binary dir: %w", err)
		binaryMu.Unlock()
		return
	}
	name := "execyra-api"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	out := filepath.Join(dir, name)
	var lastErr error
	// Transient Windows file locks on the shared go-build cache output (and
	// antivirus scans) occasionally fail a build; retry a few times before
	// giving up.
	for attempt := 1; attempt <= 3; attempt++ {
		cmd := exec.Command("go", "build", "-o", out, "./cmd/execyra-api")
		cmd.Dir = root
		output, err := cmd.CombinedOutput()
		if err == nil {
			binaryMu.Lock()
			builtDir = dir
			builtPath = out
			binaryMu.Unlock()
			return
		}
		lastErr = fmt.Errorf("cluster: build execyra-api (attempt %d): %w: %s", attempt, err, strings.TrimSpace(string(output)))
		time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
	}
	_ = os.RemoveAll(dir)
	binaryMu.Lock()
	buildErr = lastErr
	binaryMu.Unlock()
}

// CleanupBuiltBinary removes the temporary directory holding the binary built
// by the harness. Test packages using the cluster harness should call it from
// TestMain after m.Run().
func CleanupBuiltBinary() {
	binaryMu.Lock()
	defer binaryMu.Unlock()
	if builtDir == "" {
		return
	}
	_ = os.RemoveAll(builtDir)
	builtDir = ""
	builtPath = ""
}

func moduleRoot() (string, error) {
	if _, file, _, ok := runtime.Caller(0); ok {
		if root, found := findModuleRoot(filepath.Dir(file)); found {
			return root, nil
		}
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("cluster: locate module root: %w", err)
	}
	if root, found := findModuleRoot(wd); found {
		return root, nil
	}
	return "", errors.New("cluster: locate module root: go.mod not found")
}

func findModuleRoot(start string) (string, bool) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", false
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}
