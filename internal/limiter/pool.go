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

// Priority is the admission priority of one Acquire (RESEARCH.md section 5.6).
// The zero value is PriorityPrimary, so a caller that does not name a priority
// and a request without the optional request-kind header compete for capacity
// exactly as they did before priority existed.
type Priority int

const (
	// PriorityPrimary is foreground work: agent turns and generate calls. It
	// is admitted as soon as its weight fits, subject only to the starvation
	// guard, and without regard to background waiters queued behind it.
	PriorityPrimary Priority = iota
	// PriorityBackground is title generation and compaction. It is admitted
	// only when no primary request is waiting, so background work cannot
	// delay foreground work. The starvation guard is what bounds the wait,
	// and it only promotes the head of the queue: an overdue background head
	// wins the next free weight, while a background waiter behind queued
	// primaries waits until those primaries clear.
	PriorityBackground
)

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
// Background waiters (see Priority) are only admitted while no primary waiter
// is queued, except an overdue background head, which wins by the starvation
// guard. A queue of primary waiters therefore behaves exactly as it did before
// priorities existed, and mixed traffic is ordered primary first.
//
// Admission is event-driven: a caller blocks on its own channel, and only
// Acquire, AcquireWith and Release run admit, under the mutex. There is no
// polling loop and no deadline timer, because the starvation threshold only
// restricts admission and every Release re-runs admit.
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
	weight   int64
	priority Priority
	queued   time.Time
	done     chan struct{}
	granted  bool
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

// Acquire blocks until weight slots are held at PriorityPrimary. It is the
// default for callers that do not name a kind: an absent or unknown request
// kind is primary, so this is exactly the pre-priority behaviour.
func (p *Pool) Acquire(ctx context.Context, weight int64) error {
	return p.AcquireWith(ctx, weight, PriorityPrimary)
}

// AcquireWith blocks until weight slots are held at priority. It returns an
// error when weight cannot ever fit or when ctx is done, and in both cases holds
// no capacity, so a cancelled or impossible wait leaks nothing. Every
// successful AcquireWith must be matched by exactly one Release.
//
// An unknown priority value is treated as PriorityPrimary, so a bad caller
// value can never disable admission.
//
// Cancellation takes priority over admission: a request whose ctx is done is
// never reported as admitted, even when its grant and the cancellation land at
// the same moment, because a dead client would hold the slot until its upstream
// call failed.
func (p *Pool) AcquireWith(ctx context.Context, weight int64, priority Priority) error {
	if priority != PriorityBackground {
		priority = PriorityPrimary
	}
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
	w := &waiter{weight: weight, priority: priority, queued: p.now(), done: make(chan struct{}, 1)}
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

	// Only AcquireWith and Release change the budget, and both run admit, so no
	// deadline timer is needed: the starvation threshold only ever restricts
	// admission, and restriction alone cannot leave capacity idle. Priority
	// changes who may take the free remainder, not that rule. The caller blocks
	// on its channel until an admitter grants it.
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
		// Removing a waiter can relax the queue for the one behind it: a
		// cancelled primary no longer holds back a background waiter whose
		// weight already fits the free remainder. Re-run admit so that
		// capacity is not left idle until the next Release.
		p.admit()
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
// head, so the budget does not idle behind it. Two rules bound the scan:
//
//   - The starvation guard: a head past the starvation deadline is admitted as
//     soon as its whole weight is free, and nothing behind it may take the freed
//     remainder first, which is what bounds how long a heavy head is passed over
//     (RESEARCH.md section 5.3). The same guard admits an overdue background
//     head, so background work cannot starve behind a stream of primaries.
//   - Priority: while any primary waiter is queued, a background waiter is
//     passed over, so background work never delays foreground work. Once no
//     primary is left waiting (or was ever queued), background waiters take the
//     remainder in queue order like any other request (RESEARCH.md section 5.6).
//
// The scan only proceeds past a waiter that does not fit or that priority holds
// back, and every grant consumes weight, so it terminates and never polls.
// Every caller that removes a waiter re-runs admit for the same reason a
// Release does: the queue behind the removal may now be admissible.
func (p *Pool) admit() {
	now := p.now()
	primaries := p.primaryWaiters()
	for {
		free := p.capacity - p.inUse
		if free <= 0 || len(p.waiters) == 0 {
			return
		}
		// The head past its deadline wins the next free weight, whatever its
		// priority: nothing behind it is admitted first.
		if p.overdue(now) {
			head := p.waiters[0]
			if head.weight > free {
				return
			}
			p.grant(0)
			if head.priority == PriorityPrimary {
				primaries--
			}
			continue
		}
		i := p.remaining(free, primaries)
		if i < 0 {
			return
		}
		if p.waiters[i].priority == PriorityPrimary {
			primaries--
		}
		p.grant(i)
	}
}

// remaining returns the index of the first waiter that fits free and is
// eligible to be admitted, or -1 when none is. Background waiters are passed
// over while primary is the number of queued primary waiters above zero. p.mu
// must be held.
func (p *Pool) remaining(free int64, primary int) int {
	for i, w := range p.waiters {
		if w.weight > free {
			continue
		}
		if w.priority == PriorityBackground && primary > 0 {
			continue
		}
		return i
	}
	return -1
}

// primaryWaiters counts the queued primary requests. p.mu must be held.
func (p *Pool) primaryWaiters() int {
	n := 0
	for _, w := range p.waiters {
		if w.priority != PriorityBackground {
			n++
		}
	}
	return n
}

// grant admits the waiter at index i, removes it from the queue and wakes it.
// p.mu must be held.
func (p *Pool) grant(i int) {
	w := p.waiters[i]
	w.granted = true
	p.inUse += w.weight
	p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
	close(w.done)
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
