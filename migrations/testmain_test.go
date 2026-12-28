package migrations_test

import (
	"os"
	"testing"

	"github.com/emmansun/execyra/internal/testkit/pg"
)

func TestMain(m *testing.M) {
	code := m.Run()
	pg.TerminateShared()
	os.Exit(code)
}
