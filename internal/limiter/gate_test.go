package limiter

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// TestGateReacquireTakesOnlyTheSlot pins what a retry is allowed to cost: the
// weighted slot is taken again, but no second request-start token is spent
// (RESEARCH.md sections 5.4 and 5.5).
func TestGateReacquireTakesOnlyTheSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// One start token: a second Acquire must queue, so the test would hang
		// if Reacquire waited for the bucket.
		bucket, err := New(1, 1)
		if err != nil {
			t.Fatalf("New(1, 1): %v", err)
		}
		pool, err := NewPool(4)
		if err != nil {
			t.Fatalf("NewPool(4): %v", err)
		}
		g := NewGate(bucket, pool)

		release, _, err := g.Acquire(context.Background(), 2, PriorityPrimary)
		if err != nil {
			t.Fatalf("Acquire(2): %v", err)
		}
		if got := pool.InUse(); got != 2 {
			t.Fatalf("InUse after Acquire = %d, want 2", got)
		}

		// A retry gives the slot back for the backoff, then takes it again.
		release()
		if got := pool.InUse(); got != 0 {
			t.Fatalf("InUse after release = %d, want 0", got)
		}

		again, err := g.Reacquire(context.Background(), 2, PriorityPrimary)
		if err != nil {
			t.Fatalf("Reacquire(2): %v", err)
		}
		if got := pool.InUse(); got != 2 {
			t.Errorf("InUse after Reacquire = %d, want 2", got)
		}
		again()
		if got := pool.InUse(); got != 0 {
			t.Errorf("InUse after the re-acquired release = %d, want 0", got)
		}

		// The start budget is untouched: a first Acquire still fits, which it
		// would not if Reacquire had spent the token.
		release2, _, err := g.Acquire(context.Background(), 0, PriorityPrimary)
		if err != nil {
			t.Fatalf("Acquire after Reacquire: %v", err)
		}
		release2()
	})
}

// TestGateReacquireHonoursCancellation keeps a retry from outliving its request.
func TestGateReacquireHonoursCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bucket, err := New(100, 100)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		pool, err := NewPool(2)
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		g := NewGate(bucket, pool)

		hold, err := g.Reacquire(context.Background(), 2, PriorityPrimary)
		if err != nil {
			t.Fatalf("Reacquire whole capacity: %v", err)
		}
		defer hold()

		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() { _, err := g.Reacquire(ctx, 2, PriorityPrimary); errc <- err }()

		synctest.Wait()
		cancel()

		select {
		case err := <-errc:
			if err == nil {
				t.Fatal("Reacquire on a saturated budget returned no error")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("cancelled Reacquire did not return")
		}
		if got := pool.InUse(); got != 2 {
			t.Errorf("InUse after the cancelled Reacquire = %d, want 2", got)
		}
	})
}
