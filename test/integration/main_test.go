package integration

import (
	"os"
	"testing"

	"github.com/emmansun/execyra/internal/testkit/cluster"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

func TestMain(m *testing.M) {
	code := m.Run()
	pg.TerminateShared()
	cluster.CleanupBuiltBinary()
	os.Exit(code)
}
