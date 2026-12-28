package compete

import (
	"context"
	"testing"
)

// TestBarrierReleaseWinsOverContextCancel exercises the race where the
// generation has already been released (ch closed) while the waiter's ctx is
// also done. Go's select picks randomly when both cases are ready, so the
// ctx branch must re-check ch under the lock and return nil instead of
// poisoning an already released barrier.
func TestBarrierReleaseWinsOverContextCancel(t *testing.T) {
	for i := 0; i < 100; i++ {
		b := NewBarrier(3)
		// Simulate a generation that has already released: one peer arrived
		// earlier and this waiter's local ch is closed.
		b.mu.Lock()
		b.arrived = 1
		b.ch = make(chan struct{})
		b.abort = make(chan struct{})
		released := b.ch
		b.mu.Unlock()
		close(released)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := b.Wait(ctx); err != nil {
			t.Fatalf("iteration %d: Wait on already released generation = %v, want nil", i, err)
		}
		if b.Broken() {
			t.Fatalf("iteration %d: released barrier was poisoned: %v", i, b.PoisonError())
		}
	}
}
