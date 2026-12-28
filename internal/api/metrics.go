package api

import (
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// buildInfo is a minimal Prometheus integration placeholder. Full RED/USE
// metrics are planned for M4; the dependency is wired here from M1 (tasks 1.2).
var buildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "execyra_build_info",
	Help: "Execyra build information.",
}, []string{"service"})

// RegisterMetrics registers the api package metrics with reg. Registration is
// explicit (no package-level init side effects) so tests and embedders can use
// a custom registry. Registering more than once returns
// prometheus.AlreadyRegisteredError.
func RegisterMetrics(reg prometheus.Registerer) error {
	if reg == nil {
		return errors.New("metrics registerer must not be nil")
	}
	if err := reg.Register(buildInfo); err != nil {
		return fmt.Errorf("register api metrics: %w", err)
	}
	return nil
}
