package cluster_test

import (
	"os"
	"testing"

	"github.com/emmansun/execyra/internal/testkit/cluster"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

func TestMain(m *testing.M) {
	code := m.Run()
	cluster.CleanupBuiltBinary()
	pg.TerminateShared()
	os.Exit(code)
}
