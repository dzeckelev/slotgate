// Package limiter implements slotgate's two request limits.
//
// A request must first take a request-start token and only then acquire its
// weighted slot (RESEARCH.md section 5.4). Sequencing the limits this way keeps
// a request that is waiting for the provider's start budget from occupying
// concurrency capacity.
package limiter

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Provider rate-limit response headers. Slotgate only reads them; it never
// forwards or logs header values.
const (
	headerLimit     = "X-RateLimit-Limit"
	headerRemaining = "X-RateLimit-Remaining"
	headerReset     = "X-RateLimit-Reset"
)

const (
	// resetHorizon is how far into the future X-RateLimit-Reset may point
	// before the value is treated as hostile and ignored. The provider's
	// window is one minute.
	resetHorizon = time.Minute + 5*time.Second
	// epochThreshold separates a Unix timestamp (a large number) from a
	// seconds-until-reset value (at most a few minutes).
	epochThreshold = 100_000_000
)

// Bucket is a request-start token bucket. It starts full, refills continuously
// at perMinute tokens per minute, and never holds more than burst tokens.
//
// Bucket is safe for concurrent use.
type Bucket struct {
	mu sync.Mutex

	ceilingPerMinute int // configured ceiling; headers never raise this
	ceilingBurst     int // configured burst ceiling
	perMinute        int // effective rate, at most ceilingPerMinute
	burst            int // effective burst, at most ceilingBurst
	tokens           float64
	last             time.Time
}

// New returns a token bucket that refills perMinute tokens per minute and holds
// at most burst tokens.
func New(perMinute, burst int) (*Bucket, error) {
	if perMinute <= 0 {
		return nil, fmt.Errorf("starts per minute must be > 0, got %d", perMinute)
	}
	if burst <= 0 {
		return nil, fmt.Errorf("start burst must be > 0, got %d", burst)
	}
	return &Bucket{
		ceilingPerMinute: perMinute,
		ceilingBurst:     burst,
		perMinute:        perMinute,
		burst:            burst,
		tokens:           float64(burst),
		last:             time.Now(),
	}, nil
}

// Wait blocks until one start token is available and consumes it, or until ctx
// is done. A client disconnect therefore aborts the wait without ever taking a
// weighted slot.
func (b *Bucket) Wait(ctx context.Context) error {
	for {
		wait, ok := b.take()
		if ok {
			return nil
		}
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// take consumes one token if available. Otherwise it reports how long the
// caller should wait before a token will have refilled.
func (b *Bucket) take() (time.Duration, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(time.Now())
	if b.tokens >= 1 {
		b.tokens--
		return 0, true
	}
	return b.waitLocked(), false
}

// waitLocked returns the time until the next token. b.mu must be held.
func (b *Bucket) waitLocked() time.Duration {
	wait := time.Duration((1 - b.tokens) * float64(time.Minute) / float64(b.perMinute))
	if wait < time.Nanosecond {
		wait = time.Nanosecond
	}
	return wait
}

// refill adds tokens for the time elapsed since the last update and caps the
// result at burst. b.mu must be held.
func (b *Bucket) refill(now time.Time) {
	if !now.After(b.last) {
		return
	}
	elapsed := now.Sub(b.last)
	b.tokens += float64(elapsed) * float64(b.perMinute) / float64(time.Minute)
	if b.tokens > float64(b.burst) {
		b.tokens = float64(b.burst)
	}
	b.last = now
}

// RefreshFromHeaders applies the provider's X-RateLimit-* view of the
// request-start budget. Headers can tighten the bucket, never raise it above the
// configured ceilings: a limit higher than the configured rate is ignored, and
// remaining is capped at burst. A reset value that is malformed, in the past or
// implausibly far in the future makes the remaining value untrustworthy, so it
// is ignored as well.
func (b *Bucket) RefreshFromHeaders(h http.Header) {
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(now)

	// The effective rate is always the smaller of the configured ceiling and
	// the provider's reported limit: a lower header tightens the bucket, and a
	// higher one recovers toward the ceiling but can never exceed it.
	if limit, ok := parsePositiveInt(h.Get(headerLimit)); ok {
		b.perMinute = min(limit, b.ceilingPerMinute)
		b.burst = min(b.perMinute, b.ceilingBurst)
		if b.tokens > float64(b.burst) {
			b.tokens = float64(b.burst)
		}
	}

	if remaining, ok := parseNonNegativeInt(h.Get(headerRemaining)); ok && resetTrusted(h.Get(headerReset), now) {
		b.tokens = math.Min(float64(remaining), float64(b.burst))
	}
}

// resetTrusted reports whether a reset header makes the accompanying remaining
// value usable. An absent reset is accepted: remaining alone is still useful.
func resetTrusted(raw string, now time.Time) bool {
	if strings.TrimSpace(raw) == "" {
		return true
	}
	_, ok := parseReset(raw, now)
	return ok
}

// parseReset parses X-RateLimit-Reset as either a Unix timestamp or a
// seconds-until-reset count, and accepts it only when it names a plausible
// future point within resetHorizon.
func parseReset(raw string, now time.Time) (time.Time, bool) {
	v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || v <= 0 {
		return time.Time{}, false
	}
	reset := now.Add(time.Duration(v) * time.Second)
	if v >= epochThreshold {
		reset = time.Unix(v, 0)
	}
	if !reset.After(now) || reset.After(now.Add(resetHorizon)) {
		return time.Time{}, false
	}
	return reset, true
}

func parsePositiveInt(raw string) (int, bool) {
	v, ok := parseInt(raw)
	return v, ok && v > 0
}

func parseNonNegativeInt(raw string) (int, bool) {
	v, ok := parseInt(raw)
	return v, ok && v >= 0
}

func parseInt(raw string) (int, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false
	}
	return v, true
}

// sleep waits for d or until ctx is done, whichever happens first.
func sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
