package limiter

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// Gate enforces slotgate's two limits in the order RESEARCH.md section 5.4
// requires: a request-start token first, then the weighted slot. A request that
// is waiting for a start token therefore holds no concurrency capacity.
type Gate struct {
	bucket *Bucket
	slots  weightedSlots
}

// weightedSlots is the slice of the weighted slot budget the gate needs. The
// consumer declares it, so the pool package exports no interface.
type weightedSlots interface {
	AcquireWith(ctx context.Context, weight int64, priority Priority) error
	Release(weight int64)
}

// NewGate returns a gate that waits for b before acquiring weight from slots.
func NewGate(b *Bucket, slots weightedSlots) *Gate {
	return &Gate{bucket: b, slots: slots}
}

// Acquire takes a start token and then weight slots at priority. The returned
// release hands the slots back and must be called exactly once, typically with
// defer, after the response body has been consumed or closed.
//
// priority is the request kind's admission priority; PriorityPrimary is the
// default and reproduces the pre-priority behaviour exactly (RESEARCH.md
// section 5.6).
//
// waited is how long the request was queued for its slot, which is the waited_ms
// field of the per-request log line (RESEARCH.md sections 5.3 and 8). The wait
// for the start token is not part of it: waited_ms measures concurrency queueing,
// not the start budget.
//
// Cancelling ctx aborts either wait with no capacity held.
func (g *Gate) Acquire(ctx context.Context, weight int64, priority Priority) (release func(), waited time.Duration, err error) {
	if err := g.bucket.Wait(ctx); err != nil {
		return nil, 0, fmt.Errorf("wait for start token: %w", err)
	}
	start := time.Now()
	if err := g.slots.AcquireWith(ctx, weight, priority); err != nil {
		return nil, 0, fmt.Errorf("acquire %d slot: %w", weight, err)
	}
	waited = time.Since(start)
	return func() { g.slots.Release(weight) }, waited, nil
}

// Refresh consumes the provider's rate-limit headers from an upstream response.
func (g *Gate) Refresh(header http.Header) {
	g.bucket.RefreshFromHeaders(header)
}
