package api

import (
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestRegisterMetrics(t *testing.T) {
	t.Parallel()

	if err := RegisterMetrics(nil); err == nil {
		t.Fatal("RegisterMetrics(nil) error = nil, want error")
	}

	reg := prometheus.NewRegistry()
	if err := RegisterMetrics(reg); err != nil {
		t.Fatalf("RegisterMetrics first error = %v", err)
	}
	err := RegisterMetrics(reg)
	if err == nil {
		t.Fatal("RegisterMetrics duplicate error = nil, want error")
	}
	var already prometheus.AlreadyRegisteredError
	if !errors.As(err, &already) {
		t.Fatalf("RegisterMetrics duplicate error = %T (%v), want AlreadyRegisteredError", err, err)
	}

	// Package init must not register metrics on the default registry.
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather default registry: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "execyra_build_info" {
			t.Fatal("execyra_build_info registered on default registry during package init")
		}
	}
}
