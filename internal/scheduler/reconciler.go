package scheduler

import (
	"context"
	"log/slog"
	"time"
)

// StartPlaceholderLoop starts the background reconciler goroutine placeholder.
// It only wakes on the configured interval and logs at debug level; batch 5
// replaces it with the real Reconciler loop (ReconcileOnce driven by
// EXECYRA_RECONCILER_INTERVAL, stopped via context cancellation).
func StartPlaceholderLoop(ctx context.Context, interval time.Duration, log *slog.Logger) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				log.Debug("reconciler tick (placeholder)", "interval", interval.String())
			}
		}
	}()
}
