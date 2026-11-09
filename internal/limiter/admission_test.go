package limiter

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// acquireAsync runs Acquire in its own goroutine and reports the result on errc
// once it returns, so a test can observe admission as a channel event.
func acquireAsync(ctx context.Context, p *Pool, weight int64, errc chan<- error) {
	go func() { errc <- p.Acquire(ctx, weight) }()
}

// expectBlocks asserts that errc has produced nothing yet. It is only valid
// after synctest.Wait, with every bubble goroutine durably blocked.
func expectBlocks(t *testing.T, errc <-chan error, what string) {
	t.Helper()
	select {
	case err := <-errc:
		t.Fatalf("%s returned (%v), want still queued", what, err)
	default:
	}
}

// expectAdmitted waits for one admission and reports an error result as fatal.
func expectAdmitted(t *testing.T, errc <-chan error, what string) {
	t.Helper()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("%s: Acquire = %v, want admitted", what, err)
		}
	default:
		t.Fatalf("%s: not admitted, want admitted", what)
	}
}

// TestPoolAdmitsHeadThatFitsTheWholeBudget keeps plain head priority: a head
// whose own weight fits the free remainder is admitted at once and never waits
// for the deadline.
func TestPoolAdmitsHeadThatFitsTheWholeBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		ctx := context.Background()
		if err := p.Acquire(ctx, 6); err != nil {
			t.Fatalf("Acquire(6) = %v, want no error", err)
		}

		heavy := make(chan error, 1)
		acquireAsync(ctx, p, 4, heavy) // 4 <= the free remainder of 4
		synctest.Wait()
		expectAdmitted(t, heavy, "head weight 4 with 4 free")
		if got, want := p.InUse(), int64(10); got != want {
			t.Errorf("InUse = %d, want %d", got, want)
		}
	})
}

// TestPoolAdmitsLaterRequestIntoFreeRemainder is the issue's first acceptance
// criterion: a heavy head that cannot fit is held while the weight-2 requests
// behind it take the free remainder, instead of leaving those slots idle.
func TestPoolAdmitsLaterRequestIntoFreeRemainder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		ctx := context.Background()
		if err := p.Acquire(ctx, 6); err != nil { // occupied by another request
			t.Fatalf("Acquire(6) = %v, want no error", err)
		}

		var heavy, light1, light2 chan error
		heavy = make(chan error, 1)
		light1 = make(chan error, 1)
		light2 = make(chan error, 1)
		acquireAsync(ctx, p, 6, heavy) // head: needs the whole free budget plus
		synctest.Wait()
		expectBlocks(t, heavy, "head weight 6 with 4 free")
		acquireAsync(ctx, p, 2, light1)
		acquireAsync(ctx, p, 2, light2)

		// The two light requests fit the free remainder (10-6 = 4) and are
		// admitted ahead of the queued head.
		synctest.Wait()
		expectAdmitted(t, light1, "queued weight 2")
		expectAdmitted(t, light2, "second queued weight 2")
		expectBlocks(t, heavy, "head weight 6")
		if got, want := p.InUse(), int64(10); got != want {
			t.Fatalf("InUse with the remainder filled = %d, want %d", got, want)
		}

		// Once the holder returns its weight, the head gets its whole weight.
		p.Release(6)
		synctest.Wait()
		expectAdmitted(t, heavy, "head weight 6 after the holder released")
		if got, want := p.InUse(), int64(10); got != want {
			t.Errorf("InUse after the head was admitted = %d, want %d", got, want)
		}
		if got := p.Waiting(); got != 0 {
			t.Errorf("Waiting after every waiter was admitted = %d, want 0", got)
		}
	})
}

// TestPoolHeadNotStarvedPastThreshold covers the second half of the first
// criterion: lighter requests may use the remainder, but the head is admitted
// as soon as its full weight is free once the deadline has passed.
func TestPoolHeadNotStarvedPastThreshold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		ctx := context.Background()
		if err := p.Acquire(ctx, 6); err != nil {
			t.Fatalf("Acquire(6) = %v, want no error", err)
		}

		heavy := make(chan error, 1)
		acquireAsync(ctx, p, 6, heavy) // head: 6 > the free remainder of 4
		synctest.Wait()
		light := make(chan error, 1)
		acquireAsync(ctx, p, 2, light) // fits the remainder before the deadline
		synctest.Wait()
		expectAdmitted(t, light, "queued weight 2 before the deadline")
		expectBlocks(t, heavy, "head weight 6 before the deadline")

		// Let the head's deadline pass. No release happens, so nothing is
		// admitted: the wait is event-driven, not a poll.
		time.Sleep(DefaultStarvation)
		synctest.Wait()
		expectBlocks(t, heavy, "head weight 6 at the deadline with the budget full")
		if got, want := p.InUse(), int64(8); got != want {
			t.Fatalf("InUse at the deadline = %d, want the held %d", got, want)
		}

		// The overdue head wins as soon as its whole weight is free.
		p.Release(6)
		synctest.Wait()
		expectAdmitted(t, heavy, "overdue head once 6 slots were free")
		if got, want := p.InUse(), int64(8); got != want {
			t.Errorf("InUse after the overdue head was admitted = %d, want %d", got, want)
		}
	})
}

// TestPoolNoRequestOvertakesOverdueHead is the issue's second criterion: after
// the starvation deadline no request is admitted before the head, even when it
// would fit the free remainder.
func TestPoolNoRequestOvertakesOverdueHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		ctx := context.Background()
		// 8 of the 10 slots are held, so the remainder is 2: exactly a light
		// request, never the heavy head.
		if err := p.Acquire(ctx, 6); err != nil {
			t.Fatalf("Acquire(6) = %v, want no error", err)
		}
		if err := p.Acquire(ctx, 2); err != nil {
			t.Fatalf("Acquire(2) = %v, want no error", err)
		}

		heavy := make(chan error, 1)
		acquireAsync(ctx, p, 4, heavy)
		synctest.Wait()

		time.Sleep(DefaultStarvation + time.Millisecond)
		synctest.Wait()

		light := make(chan error, 1)
		acquireAsync(ctx, p, 2, light) // fits the remainder of 2 exactly
		synctest.Wait()
		expectBlocks(t, light, "weight 2 queued behind an overdue head")
		if got := p.InUse(); got != 8 {
			t.Fatalf("InUse with an overdue head queued = %d, want the held 8", got)
		}

		// Freeing the light request's weight is not enough on its own: the
		// overdue head wins the freed slots ahead of it.
		p.Release(2)
		synctest.Wait()
		expectAdmitted(t, heavy, "overdue head after 4 slots were free")
		expectBlocks(t, light, "weight 2 after the overdue head was admitted")

		p.Release(6)
		synctest.Wait()
		expectAdmitted(t, light, "weight 2 once the last holder released")
	})
}

// TestPoolAdmissionOrderOutOfOrder proves the order directly: a heavy head, then
// light requests admitted into the free remainder, then the head once the
// holder returns its weight. A light request is admitted ahead of the head while
// the head is not overdue, which is the utilisation RESEARCH.md section 5.3
// asks for.
func TestPoolAdmissionOrderOutOfOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		ctx := context.Background()
		if err := p.Acquire(ctx, 6); err != nil {
			t.Fatalf("Acquire(6) = %v, want no error", err)
		}

		var mu sync.Mutex
		var order []string
		start := func(name string, weight int64, wg *sync.WaitGroup) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := p.Acquire(ctx, weight); err != nil {
					t.Errorf("%s: Acquire = %v, want admitted", name, err)
					return
				}
				mu.Lock()
				order = append(order, name)
				mu.Unlock()
				p.Release(weight)
			}()
		}
		admitted := func() []string {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(order)
		}

		var wg sync.WaitGroup
		start("head", 6, &wg) // 6 > the free remainder of 4
		synctest.Wait()
		// Stagger the two light requests: they both fit the remainder, so the
		// only thing deciding their order is FIFO position.
		start("light-a", 2, &wg)
		synctest.Wait()
		start("light-b", 2, &wg)
		synctest.Wait()
		want := []string{"light-a", "light-b"}
		if got := admitted(); !slices.Equal(got, want) {
			t.Fatalf("admission order before the holder released = %v, want %v", got, want)
		}

		p.Release(6)
		wg.Wait()
		want = []string{"light-a", "light-b", "head"}
		if got := admitted(); !slices.Equal(got, want) {
			t.Errorf("admission order = %v, want %v", got, want)
		}
	})
}

// TestPoolZeroWeightDoesNotQueue waits for no capacity and never appears in the
// queue.
func TestPoolZeroWeightNeverQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 4)
		if err := p.Acquire(context.Background(), 4); err != nil {
			t.Fatalf("Acquire(4) = %v, want no error", err)
		}
		errc := make(chan error, 1)
		acquireAsync(context.Background(), p, 0, errc)
		synctest.Wait()
		expectAdmitted(t, errc, "weight 0")
		if got := p.Waiting(); got != 0 {
			t.Errorf("Waiting after Acquire(0) = %d, want 0", got)
		}
	})
}

// TestPoolCancelledWaiterLeavesQueue proves a cancelled waiter is dropped, so a
// later request is admitted into the space it would have taken.
func TestPoolCancelledWaiterLeavesQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 4)
		ctx := context.Background()
		if err := p.Acquire(ctx, 2); err != nil {
			t.Fatalf("Acquire(2) = %v, want no error", err)
		}

		waitCtx, cancel := context.WithCancel(ctx)
		errc := make(chan error, 1)
		acquireAsync(waitCtx, p, 4, errc) // head: can never fit while 2 is held
		synctest.Wait()
		cancel()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled Acquire = %v, want context.Canceled", err)
		}
		if got := p.Waiting(); got != 0 {
			t.Fatalf("Waiting after cancel = %d, want 0", got)
		}

		next := make(chan error, 1)
		acquireAsync(ctx, p, 2, next) // fits the remainder of 2
		synctest.Wait()
		expectAdmitted(t, next, "weight 2 after the queued waiter cancelled")
	})
}

// TestPoolOldestWait covers the aggregate queue age /slots reports: it is zero
// while nobody queues and grows with the head's wait.
func TestPoolOldestWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 4)
		ctx := context.Background()
		if got := p.OldestWait(); got != 0 {
			t.Errorf("OldestWait with an empty queue = %v, want 0", got)
		}
		if err := p.Acquire(ctx, 4); err != nil {
			t.Fatalf("Acquire(4) = %v, want no error", err)
		}

		errc := make(chan error, 1)
		acquireAsync(ctx, p, 2, errc)
		synctest.Wait()
		if got := p.OldestWait(); got != 0 {
			t.Errorf("OldestWait at the moment of queueing = %v, want 0", got)
		}

		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got, want := p.OldestWait(), 2*time.Second; got < want {
			t.Errorf("OldestWait after 2s queued = %v, want >= %v", got, want)
		}

		p.Release(4)
		synctest.Wait()
		expectAdmitted(t, errc, "queued weight 2")
		if got := p.OldestWait(); got != 0 {
			t.Errorf("OldestWait after the queue drained = %v, want 0", got)
		}
	})
}

// TestPoolBypassIsBoundedByTheDeadline shows the head is passed over only until
// its deadline, even by a steady supply of light requests: each one that fits is
// admitted before the deadline, and the head then wins the next free weight.
func TestPoolBypassIsBoundedByTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 10)
		ctx := context.Background()
		if err := p.Acquire(ctx, 6); err != nil {
			t.Fatalf("Acquire(6) = %v, want no error", err)
		}

		heavy := make(chan error, 1)
		acquireAsync(ctx, p, 6, heavy) // head: 6 > the free remainder of 4
		synctest.Wait()

		// Four weight-1 requests fill the remainder ahead of the head, one at
		// a time, so each admission is a FIFO-out-of-order decision.
		for i := range 4 {
			errc := make(chan error, 1)
			acquireAsync(ctx, p, 1, errc)
			synctest.Wait()
			expectAdmitted(t, errc, fmt.Sprintf("weight 1 request %d", i+1))
		}
		expectBlocks(t, heavy, "head after four lighter requests used the remainder")

		// The stream keeps coming, but it no longer gets in: the head's
		// deadline bounds the bypass.
		time.Sleep(DefaultStarvation)
		synctest.Wait()
		extra := make(chan error, 1)
		acquireAsync(ctx, p, 1, extra)
		synctest.Wait()
		expectBlocks(t, extra, "weight 1 after the head's deadline")

		// A release large enough for the head now admits the head first: the
		// queued extra request does not overtake it.
		p.Release(6)
		synctest.Wait()
		expectAdmitted(t, heavy, "overdue head on the first full-weight release")
		expectBlocks(t, extra, "weight 1 queued behind the overdue head")

		// The extra request is admitted once capacity is free again, in
		// queue order behind the head it could not overtake.
		for range 4 {
			p.Release(1)
		}
		synctest.Wait()
		expectAdmitted(t, extra, "weight 1 after the four lighter requests finished")
	})
}

// TestNewPoolWithDefaults keeps the options honest: a zero or negative
// starvation means the documented 30 s threshold, never a disabled guard.
func TestNewPoolWithDefaults(t *testing.T) {
	for _, want := range []time.Duration{0, -time.Second} {
		p, err := NewPoolWith(Options{Capacity: 10, Starvation: want})
		if err != nil {
			t.Fatalf("NewPoolWith(starvation %v) = %v, want no error", want, err)
		}
		if got := p.Starvation(); got != DefaultStarvation {
			t.Errorf("Starvation() with %v configured = %v, want %v", want, got, DefaultStarvation)
		}
	}
	if _, err := NewPoolWith(Options{}); err == nil {
		t.Error("NewPoolWith(zero capacity) = nil error, want error")
	}
	p, err := NewPoolWith(Options{Capacity: 10, Starvation: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewPoolWith(5s) = %v, want no error", err)
	}
	if got, want := p.Starvation(), 5*time.Second; got != want {
		t.Errorf("Starvation() = %v, want %v", got, want)
	}
}

// TestGateReportsQueueWait covers waited_ms where a handler gets it: the gate
// returns how long the slot acquire queued, and nothing for the start token.
func TestGateReportsQueueWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPool(t, 4)
		ctx := context.Background()
		gate := NewGate(newTestBucket(t), p)
		if err := p.Acquire(ctx, 4); err != nil {
			t.Fatalf("Acquire(4) = %v, want no error", err)
		}

		// The start bucket has tokens, so the only wait is for the slot.
		waited := make(chan time.Duration, 1)
		go func() {
			release, got, err := gate.Acquire(ctx, 2)
			if err != nil {
				t.Errorf("Gate.Acquire = %v, want admitted", err)
				waited <- -1
				return
			}
			defer release()
			waited <- got
		}()
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		p.Release(4)

		if got, want := <-waited, time.Second; got < want {
			t.Errorf("Gate.Acquire waited = %v, want >= %v", got, want)
		}
	})
}

// TestGateReportsZeroWaitWhenUncontended keeps the common case honest: a request
// that never queues reports a waited_ms of zero.
func TestGateReportsZeroWaitWhenUncontended(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := NewGate(newTestBucket(t), newTestPool(t, 4))
		release, waited, err := gate.Acquire(context.Background(), 2)
		if err != nil {
			t.Fatalf("Gate.Acquire = %v, want admitted", err)
		}
		defer release()
		if waited != 0 {
			t.Errorf("Gate.Acquire waited = %v, want 0", waited)
		}
	})
}

// TestPoolAlreadyCancelledHoldsNoCapacity covers the dead-client case: a context
// that is already done must never be admitted, not even into free capacity.
func TestPoolAlreadyCancelledHoldsNoCapacity(t *testing.T) {
	p := newTestPool(t, 4)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := p.Acquire(ctx, 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire with a cancelled context = %v, want context.Canceled", err)
	}
	if got := p.InUse(); got != 0 {
		t.Errorf("InUse after a cancelled Acquire = %d, want 0", got)
	}
	if got := p.Waiting(); got != 0 {
		t.Errorf("Waiting after a cancelled Acquire = %d, want 0", got)
	}
}

// TestPoolCancelBeatsGrant proves a cancellation that lands with the grant is
// never reported as an admission: the slot is handed straight back, so a client
// that is gone cannot hold capacity. Go selects randomly between two ready
// channels, so both orderings are covered: cancellation queued first, and the
// grant applied before the waiter ran (the case where w.done and ctx.Done are
// both ready when the caller wakes).
func TestPoolCancelBeatsGrant(t *testing.T) {
	for _, tc := range []struct {
		name  string
		order func(cancel, release func())
	}{
		{name: "cancel first", order: func(cancel, release func()) { cancel(); release() }},
		{name: "grant first", order: func(cancel, release func()) { release(); cancel() }},
	} {
		synctest.Test(t, func(t *testing.T) {
			p := newTestPool(t, 4)
			for range 20 {
				ctx, cancel := context.WithCancel(context.Background())
				if err := p.Acquire(context.Background(), 4); err != nil {
					t.Fatalf("%s: holder Acquire(4) = %v, want no error", tc.name, err)
				}

				errc := make(chan error, 1)
				acquireAsync(ctx, p, 2, errc)
				synctest.Wait()

				tc.order(cancel, func() { p.Release(4) })

				if err := <-errc; !errors.Is(err, context.Canceled) {
					t.Fatalf("%s: Acquire granted and cancelled = %v, want context.Canceled", tc.name, err)
				}
				// The cancelled request must hand its weight back.
				if got := p.InUse(); got != 0 {
					t.Fatalf("%s: InUse after a cancelled grant = %d, want 0", tc.name, got)
				}
				if got := p.Waiting(); got != 0 {
					t.Fatalf("%s: Waiting after a cancelled grant = %d, want 0", tc.name, got)
				}
			}
		})
	}
}
