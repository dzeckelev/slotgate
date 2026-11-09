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

// acquireAsyncWith is acquireAsync for a named priority.
func acquireAsyncWith(ctx context.Context, p *Pool, weight int64, priority Priority, errc chan<- error) {
	go func() { errc <- p.AcquireWith(ctx, weight, priority) }()
}

// TestPoolBackgroundWaitsBehindPrimary is issue #15's first acceptance
// criterion: with the budget held by primary work, a queued background request
// does not jump ahead of a primary request that is queued behind it, even when
// the freed capacity would fit either.
func TestPoolBackgroundWaitsBehindPrimary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity = 4
		p := newTestPool(t, capacity)
		ctx := context.Background()

		// A primary request holds half the budget, so neither weight-4
		// waiter below can fit yet.
		if err := p.Acquire(ctx, 2); err != nil {
			t.Fatalf("holding primary Acquire(2) = %v, want no error", err)
		}

		// The background request queues first, so only priority can keep it
		// behind the primary request that follows it.
		background := make(chan error, 1)
		acquireAsyncWith(ctx, p, 4, PriorityBackground, background)
		synctest.Wait()
		expectBlocks(t, background, "background head weight 4")

		primary := make(chan error, 1)
		acquireAsyncWith(ctx, p, 4, PriorityPrimary, primary)
		synctest.Wait()
		expectBlocks(t, primary, "primary weight 4 behind a background head")

		// Freeing the held weight fits the background head exactly, but a
		// primary is waiting, so the primary is admitted first.
		p.Release(2)
		synctest.Wait()
		expectAdmitted(t, primary, "primary weight 4 with a background head queued")
		expectBlocks(t, background, "background head after the primary was admitted")
		if got, want := p.InUse(), int64(capacity); got != want {
			t.Errorf("InUse after the primary was admitted = %d, want %d", got, want)
		}

		// With no primary left waiting the background head is admitted.
		p.Release(4)
		synctest.Wait()
		expectAdmitted(t, background, "background head once no primary waits")
		p.Release(4)
	})
}

// TestPoolDefaultAcquireIsPrimary is issue #15's second acceptance criterion:
// an Acquire that names no priority queues exactly like an explicit primary
// request, so a request without the optional header sees no change in order.
func TestPoolDefaultAcquireIsPrimary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity = 4
		p := newTestPool(t, capacity)
		ctx := context.Background()
		if err := p.Acquire(ctx, capacity); err != nil {
			t.Fatalf("holding Acquire(%d) = %v, want no error", capacity, err)
		}

		// An unnamed Acquire is the head; an explicit primary follows it.
		// Were the default treated as background, the explicit primary would
		// overtake the head on the release below.
		unnamed := make(chan error, 1)
		acquireAsync(ctx, p, capacity, unnamed)
		synctest.Wait()
		explicit := make(chan error, 1)
		acquireAsyncWith(ctx, p, capacity, PriorityPrimary, explicit)
		synctest.Wait()
		expectBlocks(t, unnamed, "unnamed Acquire at the head")
		expectBlocks(t, explicit, "explicit primary behind it")

		p.Release(capacity)
		synctest.Wait()
		expectAdmitted(t, unnamed, "unnamed Acquire at the head after a release")
		expectBlocks(t, explicit, "explicit primary behind the unnamed head")

		p.Release(capacity)
		synctest.Wait()
		expectAdmitted(t, explicit, "explicit primary once the head finished")
		p.Release(capacity)
	})
}

// TestPoolBackgroundAdmittedWithoutPrimary keeps background work usable: with
// no primary waiter, it takes the free capacity like any other request.
func TestPoolBackgroundAdmittedWithoutPrimary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 4)
		ctx := context.Background()
		if err := p.Acquire(ctx, 2); err != nil {
			t.Fatalf("holding primary Acquire(2) = %v, want no error", err)
		}

		errc := make(chan error, 1)
		acquireAsyncWith(ctx, p, 2, PriorityBackground, errc)
		synctest.Wait()
		expectAdmitted(t, errc, "background weight 2 with no primary waiting")
		if got, want := p.InUse(), int64(4); got != want {
			t.Errorf("InUse after the background request was admitted = %d, want %d", got, want)
		}
		p.Release(2)
		p.Release(2)
	})
}

// TestPoolBackgroundNotStarvedPastDeadline is the "must never starve" half of
// the priority rule: once a background head passes the starvation deadline it
// wins the next free capacity, even with primary work queued behind it.
func TestPoolBackgroundNotStarvedPastDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity = 4
		p := newTestPool(t, capacity)
		ctx := context.Background()
		if err := p.Acquire(ctx, capacity); err != nil {
			t.Fatalf("holding Acquire(%d) = %v, want no error", capacity, err)
		}

		background := make(chan error, 1)
		acquireAsyncWith(ctx, p, 2, PriorityBackground, background)
		synctest.Wait()
		primary := make(chan error, 1)
		acquireAsyncWith(ctx, p, 2, PriorityPrimary, primary)
		synctest.Wait()
		expectBlocks(t, background, "background head before the deadline")
		expectBlocks(t, primary, "primary behind the background head")

		// Past the deadline the background head is no longer passed over.
		time.Sleep(DefaultStarvation)
		synctest.Wait()
		expectBlocks(t, background, "background head with the budget still full")

		p.Release(capacity)
		synctest.Wait()
		expectAdmitted(t, background, "overdue background head once capacity was free")
		expectAdmitted(t, primary, "primary admitted after the overdue background head")
		p.Release(2)
		p.Release(2)
	})
}

// TestPoolCancelledPrimaryReleasesBackgroundWait is the cancellation corner
// priority makes reachable: dropping a queued primary relaxes the queue for a
// background waiter behind it whose weight already fits. The background waiter
// must be admitted by the cancellation itself, not by a later Release.
func TestPoolCancelledPrimaryReleasesBackgroundWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity = 4
		p := newTestPool(t, capacity)
		// Hold half the budget: a weight-4 primary cannot fit, while a
		// weight-2 background request would fit the free remainder.
		if err := p.Acquire(context.Background(), 2); err != nil {
			t.Fatalf("holding Acquire(2) = %v, want no error", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		primary := make(chan error, 1)
		acquireAsync(ctx, p, 4, primary)
		synctest.Wait()
		expectBlocks(t, primary, "primary weight 4 with 2 held")

		// The background request fits the free 2 but is passed over while a
		// primary waits.
		background := make(chan error, 1)
		acquireAsyncWith(context.Background(), p, 2, PriorityBackground, background)
		synctest.Wait()
		expectBlocks(t, background, "background weight 2 behind a queued primary")

		// Cancelling the queued primary removes the only reason the
		// background request was passed over, so the cancellation itself
		// admits it. No Release follows before the assertion.
		cancel()
		if err := <-primary; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled primary Acquire = %v, want context.Canceled", err)
		}
		if err := <-background; err != nil {
			t.Fatalf("background Acquire after the primary cancelled = %v, want admitted", err)
		}
		if got, want := p.InUse(), int64(capacity); got != want {
			t.Errorf("InUse after the background request was admitted = %d, want %d", got, want)
		}
		if got := p.Waiting(); got != 0 {
			t.Errorf("Waiting after the queue drained = %d, want 0", got)
		}
		p.Release(2) // the holder
		p.Release(2) // the background request
	})
}

// TestPoolBackgroundBehindOverduePrimaryStaysQueued pins the documented limit
// of the guard: the starvation threshold only promotes the head of the queue, so
// a background waiter behind queued primaries stays queued past the deadline
// while those primaries are still there, even when its weight would fit. Its
// wait is bounded by those primaries clearing, not by the deadline alone.
func TestPoolBackgroundBehindOverduePrimaryStaysQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity = 10
		p := newTestPool(t, capacity)
		ctx := context.Background()
		if err := p.Acquire(ctx, 6); err != nil {
			t.Fatalf("holding Acquire(6) = %v, want no error", err)
		}

		// primary(6) then primary(6): neither fits the free remainder of 4,
		// and the backlog is what the review's corner case describes.
		first := make(chan error, 1)
		acquireAsyncWith(ctx, p, 6, PriorityPrimary, first)
		synctest.Wait()
		second := make(chan error, 1)
		acquireAsyncWith(ctx, p, 6, PriorityPrimary, second)
		synctest.Wait()
		// background(2) fits the free 4, but two primaries are queued.
		background := make(chan error, 1)
		acquireAsyncWith(ctx, p, 2, PriorityBackground, background)
		synctest.Wait()
		expectBlocks(t, background, "background weight 2 fitting the remainder behind two primaries")

		// Past the deadline the head is overdue, but the head is a primary
		// that does not fit, so nothing behind it is admitted.
		time.Sleep(DefaultStarvation)
		synctest.Wait()
		expectBlocks(t, background, "background weight 2 past the deadline")
		if got, want := p.InUse(), int64(6); got != want {
			t.Errorf("InUse with the backlog queued = %d, want the held %d", got, want)
		}

		// The primaries clearing is what admits it.
		p.Release(6)
		synctest.Wait()
		expectAdmitted(t, first, "overdue primary head")
		expectBlocks(t, background, "background weight 2 with one primary still queued")
		p.Release(6)
		synctest.Wait()
		expectAdmitted(t, second, "second overdue primary head")
		p.Release(6)
		synctest.Wait()
		expectAdmitted(t, background, "background weight 2 once no primary is queued")
		p.Release(2)
	})
}

// TestPoolMixedPriorityNeverExceedsCapacity is issue #15's third acceptance
// criterion: priority changes admission order, never the budget. Every admitted
// request must still be accounted for, so the observed in-use weight never
// rises above the capacity.
func TestPoolMixedPriorityNeverExceedsCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		const workers = 40

		hold := make(chan struct{})
		var peak atomic.Int64
		var wg sync.WaitGroup
		for i := range workers {
			weight := int64(i%4 + 1)
			priority := PriorityPrimary
			if i%2 == 1 {
				priority = PriorityBackground
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := p.AcquireWith(context.Background(), weight, priority); err != nil {
					t.Errorf("AcquireWith(%d, %v) = %v, want no error", weight, priority, err)
					return
				}
				inUse := p.InUse()
				for {
					old := peak.Load()
					if inUse <= old || peak.CompareAndSwap(old, inUse) {
						break
					}
				}
				<-hold
				p.Release(weight)
			}()
		}

		synctest.Wait()
		if got := p.InUse(); got > p.Capacity() {
			t.Fatalf("InUse with mixed priorities queued = %d, want <= capacity %d", got, p.Capacity())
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
