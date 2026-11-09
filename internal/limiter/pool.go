package limiter

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// DefaultStarvation is the documented default for Options.Starvation
// (RESEARCH.md section 5.3): once the head of the queue has waited this long, it
// is admitted as soon as its whole weight is free.
const DefaultStarvation = 30 * time.Second

// Options configures a Pool.
type Options struct {
	// Capacity is the scaled slot budget, for example 10 for a 5-slot plan:
	// config.Table scales capacity and weights the same way.
	Capacity int64
	// Starvation is how long the head of the queue may be passed over by
	// lighter requests before it wins as soon as its full weight is free. It
	// is normally config.Admission.StarvationMS. A zero or negative value
	// means DefaultStarvation: the guard is what bounds how long a heavy head
	// waits, so there is no setting that removes it entirely.
	Starvation time.Duration
}

// Pool is slotgate's process-wide weighted slot budget (RESEARCH.md section
// 5.1). One instance is shared by every request in the process, so the local
// view of the capacity decides when a request may go upstream; the provider's
// drifting ledger is only a calibration signal.
//
// # Admission order
//
// Callers wait in a FIFO queue, but admission is not strict FIFO (RESEARCH.md
// section 5.3). A queued request is admitted out of order when its weight fits
// the free remainder, so a heavy request at the head no longer idles the budget
// that lighter requests behind it could use. The guard against unbounded
// bypassing is the starvation deadline: the head is not passed over once it has
// waited longer than Options.Starvation, and it is then admitted as soon as its
// full weight is free. A head that waited longer still wins over a request that
// only fits the remainder.
//
// Admission is event-driven: a caller blocks on its own channel, and only
// Acquire and Release run admit, under the mutex. There is no polling loop and
// no deadline timer, because the starvation threshold only restricts admission
// and every Release re-runs admit.
//
// Pool is safe for concurrent use.
type Pool struct {
	capacity   int64
	starvation time.Duration
	// now is time.Now unless a test replaces it; the starvation deadline is
	// measured on it like every other clock in the process.
	now func() time.Time

	mu      sync.Mutex
	inUse   int64
	waiters []*waiter // FIFO: the head is the longest wait
}

// waiter is one queued Acquire. done is buffered so an admitter that is still
// holding the mutex never blocks on waking a caller.
type waiter struct {
	weight  int64
	queued  time.Time
	done    chan struct{}
	granted bool
}

// NewPool returns a pool whose scaled capacity is capacity and whose starvation
// guard uses the default threshold.
func NewPool(capacity int64) (*Pool, error) {
	return NewPoolWith(Options{Capacity: capacity})
}

// NewPoolWith returns a pool built from opt.
func NewPoolWith(opt Options) (*Pool, error) {
	if opt.Capacity <= 0 {
		return nil, fmt.Errorf("capacity must be > 0, got %d", opt.Capacity)
	}
	starvation := opt.Starvation
	if starvation <= 0 {
		starvation = DefaultStarvation
	}
	return &Pool{capacity: opt.Capacity, starvation: starvation, now: time.Now}, nil
}

// Capacity is the scaled capacity in slots.
func (p *Pool) Capacity() int64 { return p.capacity }

// Starvation is the configured starvation threshold: the age at which the head
// of the queue stops yielding to lighter requests.
func (p *Pool) Starvation() time.Duration { return p.starvation }

// InUse is the weighted capacity currently held by admitted requests.
func (p *Pool) InUse() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inUse
}

// Waiting is the number of callers queued in Acquire right now.
func (p *Pool) Waiting() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return int64(len(p.waiters))
}

// Acquire blocks until weight slots are held. It returns an error when weight
// cannot ever fit or when ctx is done, and in both cases holds no capacity, so
// a cancelled or impossible wait leaks nothing. Every successful Acquire must be
// matched by exactly one Release.
//
// Cancellation takes priority over admission: a request whose ctx is done is
// never reported as admitted, even when its grant and the cancellation land at
// the same moment, because a dead client would hold the slot until its upstream
// call failed.
func (p *Pool) Acquire(ctx context.Context, weight int64) error {
	if weight < 0 {
		return fmt.Errorf("weight must be >= 0, got %d", weight)
	}
	if weight > p.capacity {
		return fmt.Errorf("weight %d exceeds capacity %d", weight, p.capacity)
	}
	if weight == 0 {
		return nil
	}

	p.mu.Lock()
	// A client that is already gone must not take capacity, not even the
	// fast path: its upstream call would fail on the dead context and hold
	// the slot until it did.
	if err := ctx.Err(); err != nil {
		p.mu.Unlock()
		return err
	}
	// Fast path: with nobody queued and the budget free, the request is
	// admitted without queueing, overtaking anybody or arming a timer.
	if len(p.waiters) == 0 && p.inUse+weight <= p.capacity {
		p.inUse += weight
		p.mu.Unlock()
		return nil
	}
	w := &waiter{weight: weight, queued: p.now(), done: make(chan struct{}, 1)}
	p.waiters = append(p.waiters, w)
	p.admit()
	if w.granted {
		p.mu.Unlock()
		// The grant and the cancellation can have landed together, so a
		// granted waiter re-checks the context instead of reporting a dead
		// client as admitted.
		err := ctx.Err()
		if err == nil {
			return nil
		}
		p.mu.Lock()
		p.inUse -= weight
		p.admit()
		p.mu.Unlock()
		return err
	}
	p.mu.Unlock()

	// Only Acquire and Release change the budget, and every Release runs
	// admit, so no deadline timer is needed: the starvation threshold only
	// ever restricts admission, and restriction alone cannot leave capacity
	// idle. The caller blocks on its channel until an admitter grants it.
	select {
	case <-w.done:
		// ctx.Done wins over w.done when both are ready: Go selects randomly
		// between two ready cases, and a cancelled client must never be
		// reported as admitted. The hand-back path below is shared with the
		// blocking cancellation.
		if err := ctx.Err(); err != nil {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.inUse -= weight
			p.admit()
			return err
		}
		return nil
	case <-ctx.Done():
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if !w.granted {
		p.remove(w)
		return ctx.Err()
	}
	// The grant and the cancellation raced. The slot is ours, so it is
	// returned rather than leaked.
	p.inUse -= weight
	p.admit()
	return ctx.Err()
}

// Release returns weight slots. It must be called exactly once per successful
// Acquire, after the response body has been fully consumed or closed
// (RESEARCH.md section 5.1): releasing on headers would under-count a
// long-lived SSE stream and reintroduce provider 429s.
func (p *Pool) Release(weight int64) {
	if weight <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.inUse -= weight
	p.admit()
}

// admit grants the queue what fits and wakes every caller it admitted. p.mu
// must be held.
//
// The queue is scanned in order, and every waiter that fits the free remainder
// is admitted. That is what admits a later, lighter request ahead of a heavy
// head, so the budget does not idle behind it. The one exception is a head past
// the starvation deadline: it is admitted as soon as its whole weight is free,
// and nothing behind it may take the freed remainder first, which is what bounds
// how long a heavy head is passed over (RESEARCH.md section 5.3).
//
// The scan only proceeds past a waiter that does not fit, and every grant
// consumes weight, so it terminates and never polls.
func (p *Pool) admit() {
	now := p.now()
	for i := 0; i < len(p.waiters); {
		free := p.capacity - p.inUse
		if free <= 0 {
			return
		}
		w := p.waiters[i]
		if w.weight > free {
			// This waiter needs the whole budget; a later, lighter one may
			// still fit the remainder.
			i++
			continue
		}
		if i > 0 && p.overdue(now) {
			return
		}
		w.granted = true
		p.inUse += w.weight
		p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
		close(w.done)
		// The granted waiter is gone, so the next one is at the same index.
	}
}

// overdue reports whether the head of the queue has waited at least the
// starvation threshold, so it must win the next free weight. p.mu must be held.
func (p *Pool) overdue(now time.Time) bool {
	if len(p.waiters) == 0 {
		return false
	}
	return now.Sub(p.waiters[0].queued) >= p.starvation
}

// OldestWait is how long the head of the queue has waited, or zero when nobody
// is queued. It is the aggregate /slots reports; the per-request waited_ms is
// measured by the caller that acquired.
func (p *Pool) OldestWait() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.waiters) == 0 {
		return 0
	}
	return p.now().Sub(p.waiters[0].queued)
}

// remove drops w from the queue. It reports whether w was still queued, which
// is false once an admitter granted it. p.mu must be held.
func (p *Pool) remove(w *waiter) bool {
	for i, q := range p.waiters {
		if q == w {
			p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
			return true
		}
	}
	return false
}
