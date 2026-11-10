package limiter

import (
	"context"
	"errors"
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

// TestGateAcquireCancelledWhileWaitingForSlot covers the second wait of
// Acquire: the start token is already spent, and the request gives up while
// queued for its slot. It must return context.Canceled, leave the queue and
// hold no capacity (RESEARCH.md section 5.4).
func TestGateAcquireCancelledWhileWaitingForSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A generous start budget, so the start-token wait is not what blocks.
		bucket, err := New(100, 100)
		if err != nil {
			t.Fatalf("New(100, 100) = %v, want no error", err)
		}
		pool, err := NewPool(4)
		if err != nil {
			t.Fatalf("NewPool(4) = %v, want no error", err)
		}
		g := NewGate(bucket, pool)

		holder, _, err := g.Acquire(context.Background(), 4, PriorityPrimary)
		if err != nil {
			t.Fatalf("Acquire whole capacity = %v, want admitted", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() { _, _, err := g.Acquire(ctx, 4, PriorityPrimary); errc <- err }()
		synctest.Wait()
		if got := pool.Waiting(); got != 1 {
			t.Fatalf("Waiting with the budget held = %d, want 1", got)
		}

		cancel()
		synctest.Wait()
		select {
		case err := <-errc:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled Acquire = %v, want context.Canceled", err)
			}
		default:
			t.Fatal("cancelled Acquire is still queued, want it to return")
		}
		if got := pool.Waiting(); got != 0 {
			t.Errorf("Waiting after the cancellation = %d, want 0", got)
		}
		if got := pool.InUse(); got != 4 {
			t.Errorf("InUse after the cancellation = %d, want the held 4", got)
		}

		holder()
		if got := pool.InUse(); got != 0 {
			t.Errorf("InUse after the holder released = %d, want 0", got)
		}
	})
}

// TestGateCancelledSlotWaitSpendsNoCapacity is the concurrency form of the same
// rule: a cancelled Acquire racing a release must never end up holding weight,
// whichever side of the race the scheduler picks. The budget is checked after
// every attempt, so a leaked grant fails the test instead of passing quietly.
func TestGateCancelledSlotWaitSpendsNoCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const attempts = 50
		bucket, err := New(1000, 1000)
		if err != nil {
			t.Fatalf("New(1000, 1000) = %v, want no error", err)
		}
		pool, err := NewPool(2)
		if err != nil {
			t.Fatalf("NewPool(2) = %v, want no error", err)
		}
		g := NewGate(bucket, pool)

		for i := range attempts {
			holder, _, err := g.Acquire(context.Background(), 2, PriorityPrimary)
			if err != nil {
				t.Fatalf("attempt %d: Acquire whole capacity = %v, want admitted", i, err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			errc := make(chan error, 1)
			go func() { _, _, err := g.Acquire(ctx, 2, PriorityPrimary); errc <- err }()
			synctest.Wait()

			// Cancel and release together: either the grant or the
			// cancellation wins, and neither may leak capacity.
			cancel()
			holder()
			synctest.Wait()

			if err := <-errc; err != nil && !errors.Is(err, context.Canceled) {
				t.Fatalf("attempt %d: Acquire = %v, want admitted or context.Canceled", i, err)
			}
			if got := pool.InUse(); got != 0 {
				t.Fatalf("attempt %d: InUse = %d, want 0: a cancelled wait must not hold capacity", i, got)
			}
			if got := pool.Waiting(); got != 0 {
				t.Fatalf("attempt %d: Waiting = %d, want 0", i, got)
			}
		}
	})
}
