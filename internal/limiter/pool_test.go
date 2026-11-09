package limiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func newTestPool(t *testing.T, capacity int64) *Pool {
	t.Helper()
	p, err := NewPool(capacity)
	if err != nil {
		t.Fatalf("NewPool(%d): %v", capacity, err)
	}
	return p
}

func TestNewPoolRejectsInvalidCapacity(t *testing.T) {
	for _, capacity := range []int64{0, -1} {
		if _, err := NewPool(capacity); err == nil {
			t.Errorf("NewPool(%d) = nil error, want error", capacity)
		}
	}
}

func TestPoolRejectsImpossibleWeight(t *testing.T) {
	p := newTestPool(t, 10)
	if err := p.Acquire(context.Background(), -2); err == nil {
		t.Error("Acquire(-2) = nil error, want error")
	}
	if err := p.Acquire(context.Background(), 11); err == nil {
		t.Error("Acquire(11) with capacity 10 = nil error, want error")
	}
	if got := p.InUse(); got != 0 {
		t.Errorf("InUse after rejected acquires = %d, want 0", got)
	}
	if got := p.Waiting(); got != 0 {
		t.Errorf("Waiting after rejected acquires = %d, want 0", got)
	}
}

func TestPoolZeroWeightDoesNotQueue(t *testing.T) {
	p := newTestPool(t, 10)
	if err := p.Acquire(context.Background(), 0); err != nil {
		t.Fatalf("Acquire(0): %v", err)
	}
	if got := p.InUse(); got != 0 {
		t.Errorf("InUse after Acquire(0) = %d, want 0", got)
	}
	if got := p.Waiting(); got != 0 {
		t.Errorf("Waiting after Acquire(0) = %d, want 0", got)
	}
	p.Release(0) // must be a no-op, not a panic
}

// TestPoolPeakWeightNeverExceedsCapacity is the issue's first acceptance
// criterion: 20 concurrent requests, five at a time, and the observed in-use
// weight never rises above the capacity.
func TestPoolPeakWeightNeverExceedsCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		const workers = 20
		const weight = 2

		hold := make(chan struct{})
		started := make(chan int64, workers)
		var peak atomic.Int64
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := p.Acquire(context.Background(), weight); err != nil {
					t.Errorf("Acquire: %v", err)
					return
				}
				inUse := p.InUse()
				for {
					old := peak.Load()
					if inUse <= old || peak.CompareAndSwap(old, inUse) {
						break
					}
				}
				started <- inUse
				<-hold
				p.Release(weight)
			}()
		}

		// With every goroutine durably blocked, exactly capacity/weight
		// requests can be in flight and the rest must be queued.
		synctest.Wait()
		if got := len(started); got != 5 {
			t.Fatalf("requests in flight = %d, want 5", got)
		}
		if got := p.InUse(); got != 10 {
			t.Errorf("InUse with the budget saturated = %d, want 10", got)
		}
		if got := p.Waiting(); got != workers-5 {
			t.Errorf("Waiting with the budget saturated = %d, want %d", got, workers-5)
		}

		close(hold)
		wg.Wait()
		if got := peak.Load(); got > p.Capacity() {
			t.Errorf("peak in-flight weight = %d, want <= capacity %d", got, p.Capacity())
		}
		if got := p.InUse(); got != 0 {
			t.Errorf("InUse after every request finished = %d, want 0", got)
		}
		if got := p.Waiting(); got != 0 {
			t.Errorf("Waiting after every request finished = %d, want 0", got)
		}
	})
}

// TestPoolHandlerReturnWithoutDrainReleases covers the second acceptance
// criterion: a handler that returns without consuming a response body still
// releases its slot, because the release is deferred at the acquire site.
func TestPoolHandlerReturnWithoutDrainReleases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 4)

		serve := func() { // returns without touching a response body
			if err := p.Acquire(context.Background(), 4); err != nil {
				t.Errorf("Acquire: %v", err)
				return
			}
			defer p.Release(4)
		}
		serve()

		if got := p.InUse(); got != 0 {
			t.Fatalf("InUse after the handler returned = %d, want 0", got)
		}
		errc := make(chan error, 1)
		go func() { errc <- p.Acquire(context.Background(), 4) }()
		synctest.Wait()
		select {
		case err := <-errc:
			if err != nil {
				t.Fatalf("Acquire after the handler returned: %v", err)
			}
		default:
			t.Fatal("slot was not released when the handler returned without draining")
		}
	})
}

// TestPoolCancelledWaitLeaksNoCapacity is the issue's third acceptance
// criterion: cancelling a queued acquire aborts it and leaves the budget intact.
func TestPoolCancelledWaitLeaksNoCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		if err := p.Acquire(context.Background(), 10); err != nil {
			t.Fatalf("Acquire whole capacity: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() { errc <- p.Acquire(ctx, 2) }()

		synctest.Wait()
		if got := p.Waiting(); got != 1 {
			t.Fatalf("Waiting while blocked = %d, want 1", got)
		}

		cancel()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire after cancel = %v, want context.Canceled", err)
		}
		if got := p.Waiting(); got != 0 {
			t.Errorf("Waiting after cancel = %d, want 0", got)
		}
		if got := p.InUse(); got != 10 {
			t.Errorf("InUse after a cancelled wait = %d, want the held 10", got)
		}

		// The cancelled waiter must not have consumed capacity: once the
		// holder releases, the full budget is available again.
		p.Release(10)
		if got := p.InUse(); got != 0 {
			t.Fatalf("InUse after release = %d, want 0", got)
		}
		if err := p.Acquire(context.Background(), 10); err != nil {
			t.Fatalf("Acquire the full budget after a cancelled wait: %v", err)
		}
		p.Release(10)
	})
}

// TestPoolOldestWaitForgetsCancelledWait keeps a cancelled wait out of the
// report: it is no longer waiting, so it must not inflate the latency signal.
func TestPoolOldestWaitForgetsCancelledWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 2)
		if err := p.Acquire(context.Background(), 2); err != nil {
			t.Fatalf("Acquire whole capacity: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() { errc <- p.Acquire(ctx, 2) }()
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if got := p.OldestWait(); got == 0 {
			t.Fatal("OldestWait while a request is queued = 0, want > 0")
		}

		cancel()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire after cancel = %v, want context.Canceled", err)
		}
		if got := p.OldestWait(); got != 0 {
			t.Errorf("OldestWait after the only wait was cancelled = %v, want 0", got)
		}
		p.Release(2)
	})
}
