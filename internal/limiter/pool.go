package limiter

import (
	"context"
	"fmt"
	"sync/atomic"

	"golang.org/x/sync/semaphore"
)

// Pool is slotgate's process-wide weighted slot budget (RESEARCH.md section
// 5.1). One instance is shared by every request in the process, so the local
// view of the capacity decides when a request may go upstream; the provider's
// drifting ledger is only a calibration signal.
//
// Acquire blocks until weight is free or ctx is done. The semaphore admits
// waiters in FIFO order, so a heavy request is not passed over forever by a
// stream of light ones, and there is no polling loop.
//
// Pool is safe for concurrent use.
type Pool struct {
	sem      *semaphore.Weighted
	capacity int64
	inUse    atomic.Int64
	waiters  atomic.Int64
}

// NewPool returns a pool whose scaled capacity is capacity, for example 10 for
// a 5-slot plan: config.Table scales capacity and weights the same way.
func NewPool(capacity int64) (*Pool, error) {
	if capacity <= 0 {
		return nil, fmt.Errorf("capacity must be > 0, got %d", capacity)
	}
	return &Pool{sem: semaphore.NewWeighted(capacity), capacity: capacity}, nil
}

// Capacity is the scaled capacity in slots.
func (p *Pool) Capacity() int64 { return p.capacity }

// InUse is the weighted capacity currently held by admitted requests.
func (p *Pool) InUse() int64 { return p.inUse.Load() }

// Waiting is the number of callers blocked in Acquire right now.
func (p *Pool) Waiting() int64 { return p.waiters.Load() }

// Acquire blocks until weight slots are held. It returns an error when weight
// cannot ever fit or when ctx is done, and in both cases holds no capacity, so
// a cancelled or impossible wait leaks nothing. Every successful Acquire must
// be matched by exactly one Release.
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
	// Fast path: an uncontended acquire must not count as waiting. With no
	// waiter queued the semaphore grants the request without overtaking
	// anybody, so fairness is preserved.
	if p.waiters.Load() == 0 && p.sem.TryAcquire(weight) {
		p.inUse.Add(weight)
		return nil
	}
	p.waiters.Add(1)
	err := p.sem.Acquire(ctx, weight)
	p.waiters.Add(-1)
	if err != nil {
		return err
	}
	p.inUse.Add(weight)
	return nil
}

// Release returns weight slots. It must be called exactly once per successful
// Acquire, after the response body has been fully consumed or closed
// (RESEARCH.md section 5.1): releasing on headers would under-count a
// long-lived SSE stream and reintroduce provider 429s.
func (p *Pool) Release(weight int64) {
	if weight <= 0 {
		return
	}
	p.inUse.Add(-weight)
	p.sem.Release(weight)
}
