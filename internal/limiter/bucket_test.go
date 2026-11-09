package limiter

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// headers builds a canonical http.Header from a named case, so lookups via Get
// work exactly as they do for a real response.
func headers(kv map[string]string) http.Header {
	h := http.Header{}
	for k, v := range kv {
		h.Set(k, v)
	}
	return h
}

func newTestBucket(t *testing.T) *Bucket {
	t.Helper()
	b, err := New(20, 8) // documented defaults: 20 starts/min, burst 8
	if err != nil {
		t.Fatalf("New(20, 8): %v", err)
	}
	return b
}

func TestNewRejectsInvalidLimits(t *testing.T) {
	tests := []struct {
		name             string
		perMinute, burst int
	}{
		{name: "zero per minute", perMinute: 0, burst: 8},
		{name: "negative per minute", perMinute: -1, burst: 8},
		{name: "zero burst", perMinute: 20, burst: 0},
		{name: "negative burst", perMinute: 20, burst: -3},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.perMinute, tc.burst); err == nil {
				t.Fatalf("New(%d, %d) = nil error, want error", tc.perMinute, tc.burst)
			}
		})
	}
}

func TestBucketStartsFullAndCapsAtBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)
		for i := range 8 {
			if wait, ok := b.take(); !ok {
				t.Fatalf("take() #%d on a full bucket = false (wait %v), want true", i+1, wait)
			}
		}
		wait, ok := b.take()
		if ok {
			t.Fatal("take() on an empty bucket = true, want false")
		}
		if wait != 3*time.Second {
			t.Fatalf("wait for next token = %v, want 3s at 20/min", wait)
		}

		// A long idle period refills but must not exceed burst.
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		for i := range 8 {
			if wait, ok := b.take(); !ok {
				t.Fatalf("take() #%d after idle = false (wait %v), want true", i+1, wait)
			}
		}
		if _, ok := b.take(); ok {
			t.Fatal("take() after a 10 minute idle = true, want burst-capped to 8")
		}
	})
}

// TestBucketSpreadsBurst is the issue's first acceptance criterion: 20
// concurrent requests never all start at once, and the surplus is spread at the
// 20/min refill interval instead of exceeding the 8-token burst.
func TestBucketSpreadsBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)
		ctx := context.Background()
		start := time.Now()

		var mu sync.Mutex
		var starts []time.Duration
		var wg sync.WaitGroup
		errc := make(chan error, 20)
		for range 20 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := b.Wait(ctx); err != nil {
					errc <- err
					return
				}
				mu.Lock()
				starts = append(starts, time.Since(start))
				mu.Unlock()
			}()
		}

		// The burst drains immediately; every other request must be blocked on
		// a refill timer rather than starting.
		synctest.Wait()
		mu.Lock()
		immediate := len(starts)
		mu.Unlock()
		if immediate != 8 {
			t.Fatalf("starts before any refill = %d, want exactly burst 8", immediate)
		}

		wg.Wait()
		close(errc)
		for err := range errc {
			t.Fatalf("Wait: %v", err)
		}

		mu.Lock()
		got := append([]time.Duration(nil), starts...)
		mu.Unlock()
		slices.Sort(got)
		if len(got) != 20 {
			t.Fatalf("starts = %d, want 20", len(got))
		}

		// A burst window is one instant: no more than 8 starts may share it.
		groups := 1
		maxGroup := 1
		for i := 1; i < len(got); i++ {
			if got[i] == got[i-1] {
				groups++
			} else {
				groups = 1
			}
			maxGroup = max(maxGroup, groups)
		}
		if maxGroup > 8 {
			t.Fatalf("starts in one burst window = %d, want <= 8 (%v)", maxGroup, got)
		}

		// The 12 surplus starts must be spaced by the refill interval.
		for i := 8; i < len(got); i++ {
			if gap := got[i] - got[i-1]; gap < 3*time.Second {
				t.Fatalf("start #%d at %v, only %v after #%d: refill rate was not enforced (%v)", i+1, got[i], gap, i, got)
			}
		}
		if got[19] < 36*time.Second || got[19] > 37*time.Second {
			t.Fatalf("20th start at %v, want about 36s for 12 tokens at 20/min", got[19])
		}
	})
}

func TestBucketWaitDoesNotExhaustRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)
		ctx := context.Background()
		for range 8 {
			if err := b.Wait(ctx); err != nil {
				t.Fatalf("Wait: %v", err)
			}
		}

		// An idle bucket refills at 1 token per 3s and is not consumed while idle.
		time.Sleep(6 * time.Second)
		synctest.Wait()
		for i := range 2 {
			if err := b.Wait(ctx); err != nil {
				t.Fatalf("Wait #%d after 6s idle: %v", i+1, err)
			}
		}
	})
}

func TestBucketWaitAbortsOnContextCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)
		for range 8 {
			if _, ok := b.take(); !ok {
				t.Fatal("setup: bucket should have burst tokens")
			}
		}

		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() { errc <- b.Wait(ctx) }()

		synctest.Wait()
		select {
		case err := <-errc:
			t.Fatalf("Wait returned %v before cancellation, want blocking", err)
		default:
		}
		cancel()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait after cancel = %v, want context.Canceled", err)
		}

		// The aborted wait must not have consumed a token: a full refill still
		// yields a token after the refresh interval.
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if _, ok := b.take(); !ok {
			t.Fatal("take() after a cancelled wait and one refill = false, want true")
		}
	})
}

func TestRefreshFromHeaders(t *testing.T) {
	tests := []struct {
		name   string
		header map[string]string
		// wantTokens is the token count right after refresh (drain by take).
		wantTokens int
		wantWait   time.Duration // wait reported once the bucket is empty
	}{
		{
			name:       "remaining lowers tokens",
			header:     map[string]string{headerLimit: "20", headerRemaining: "3", headerReset: "30"},
			wantTokens: 3,
			wantWait:   3 * time.Second,
		},
		{
			name:       "remaining is clamped to burst",
			header:     map[string]string{headerLimit: "20", headerRemaining: "500", headerReset: "30"},
			wantTokens: 8,
			wantWait:   3 * time.Second,
		},
		{
			name:       "limit never raises configured ceiling",
			header:     map[string]string{headerLimit: "500"},
			wantTokens: 8,
			wantWait:   3 * time.Second,
		},
		{
			name:       "zero remaining empties the bucket",
			header:     map[string]string{headerLimit: "20", headerRemaining: "0", headerReset: "30"},
			wantTokens: 0,
			wantWait:   3 * time.Second,
		},
		{
			name:       "absent headers keep the configured view",
			header:     map[string]string{},
			wantTokens: 8,
			wantWait:   3 * time.Second,
		},
		{
			name:       "malformed headers are ignored",
			header:     map[string]string{headerLimit: "lots", headerRemaining: "many", headerReset: "soon"},
			wantTokens: 8,
			wantWait:   3 * time.Second,
		},
		{
			name:       "negative remaining is ignored",
			header:     map[string]string{headerRemaining: "-4", headerReset: "30"},
			wantTokens: 8,
			wantWait:   3 * time.Second,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBucket(t)
				b.RefreshFromHeaders(headers(tc.header))

				tokens := drain(t, b, 1000)
				if tokens != tc.wantTokens {
					t.Fatalf("tokens after refresh = %d, want %d", tokens, tc.wantTokens)
				}
				if wait, ok := b.take(); ok || wait != tc.wantWait {
					t.Fatalf("wait after draining = %v (ok %t), want %v", wait, ok, tc.wantWait)
				}
			})
		})
	}
}

// TestRefreshFromHeadersHostileValues covers the clamped-header acceptance
// criterion: hostile values can only tighten the bucket, never loosen it, and a
// hostile reset invalidates the remaining count.
func TestRefreshFromHeadersHostileValues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)

		// Absurd ceiling and remaining cannot raise the configured 20/min burst 8.
		b.RefreshFromHeaders(headers(map[string]string{
			headerLimit:     "1000000000000",
			headerRemaining: "1000000000000",
			headerReset:     "30",
		}))
		tokens := drain(t, b, 1000)
		if tokens != 8 {
			t.Fatalf("tokens with hostile high remaining = %d, want 8 (burst cap)", tokens)
		}

		// Int64 overflow is rejected outright.
		b = newTestBucket(t)
		b.RefreshFromHeaders(headers(map[string]string{headerLimit: "99999999999999999999"}))
		tokens = drain(t, b, 1000)
		if tokens != 8 {
			t.Fatalf("tokens with overflowing limit = %d, want 8", tokens)
		}

		// A reset in the past, far in the future, negative or garbage makes the
		// remaining count untrustworthy: it must not tighten the bucket.
		for _, reset := range []string{"0", "-60", "86400", "1700000000", "now"} {
			b = newTestBucket(t)
			b.RefreshFromHeaders(headers(map[string]string{headerRemaining: "1", headerReset: reset}))
			tokens = drain(t, b, 1000)
			if tokens != 8 {
				t.Fatalf("tokens with reset %q = %d, want 8 (remaining ignored)", reset, tokens)
			}
		}

		// A lowered limit tightens both the refill rate and the burst.
		b = newTestBucket(t)
		b.RefreshFromHeaders(headers(map[string]string{headerLimit: "4"}))
		if tokens = drain(t, b, 1000); tokens != 4 {
			t.Fatalf("tokens after limit 4 = %d, want 4 (burst capped to limit)", tokens)
		}
		if wait, ok := b.take(); ok || wait != 15*time.Second {
			t.Fatalf("wait with limit 4 = %v (ok %t), want 15s", wait, ok)
		}

		// A later in-range value recovers toward the configured ceiling, and a
		// hostile high one cannot exceed it.
		b.RefreshFromHeaders(headers(map[string]string{headerLimit: "1000000"}))
		if wait, ok := b.take(); ok || wait != 3*time.Second {
			t.Fatalf("wait after a hostile high limit = %v (ok %t), want the ceiling 3s", wait, ok)
		}
		b.RefreshFromHeaders(headers(map[string]string{headerLimit: "4"}))
		if wait, ok := b.take(); ok || wait != 15*time.Second {
			t.Fatalf("wait after limit 4 = %v (ok %t), want 15s", wait, ok)
		}
	})
}

// TestRefreshNoOpLimitKeepsLargerBurst covers a hostile header that cannot tighten
// the rate: with per_minute below burst, a limit above the configured rate must be
// a no-op for both rate and burst.
func TestRefreshNoOpLimitKeepsLargerBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, err := New(10, 20) // burst above per_minute is allowed by config.Validate
		if err != nil {
			t.Fatalf("New(10, 20): %v", err)
		}

		b.RefreshFromHeaders(headers(map[string]string{headerLimit: "500", headerRemaining: "500", headerReset: "30"}))
		if tokens := drain(t, b, 1000); tokens != 20 {
			t.Fatalf("tokens after a no-op limit header = %d, want the configured burst 20", tokens)
		}
		if wait, ok := b.take(); ok || wait != 6*time.Second {
			t.Fatalf("wait after a no-op limit header = %v (ok %t), want 6s at 10/min", wait, ok)
		}

		// A limit below the configured burst still tightens it.
		b = newTestBucket(t)
		b.RefreshFromHeaders(headers(map[string]string{headerLimit: "4"}))
		if tokens := drain(t, b, 1000); tokens != 4 {
			t.Fatalf("tokens after limit 4 = %d, want 4", tokens)
		}
	})
}

func drain(t *testing.T, b *Bucket, limit int) int {
	t.Helper()
	tokens := 0
	for {
		if _, ok := b.take(); !ok {
			return tokens
		}
		tokens++
		if tokens > limit {
			t.Fatalf("bucket never emptied after %d takes", tokens)
		}
	}
}

// fakeSlots is a weighted-slot double that records the weight in use. It is
// synchronous, so a bubble stays durably blocked while a caller waits.
type fakeSlots struct {
	capacity int64

	mu    sync.Mutex
	inUse int64
}

func (f *fakeSlots) Acquire(ctx context.Context, weight int64) error {
	return f.AcquireWith(ctx, weight, PriorityPrimary)
}

func (f *fakeSlots) AcquireWith(ctx context.Context, weight int64, _ Priority) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if weight > f.capacity-f.inUse {
		return errors.New("fake slots: acquire would exceed capacity")
	}
	f.inUse += weight
	return nil
}

func (f *fakeSlots) Release(weight int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inUse -= weight
}

func (f *fakeSlots) used() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inUse
}

// TestGateWaitsForTokenWithoutHoldingCapacity covers the second acceptance
// criterion: waiting for a start token must not consume weighted capacity.
func TestGateWaitsForTokenWithoutHoldingCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)
		slots := &fakeSlots{capacity: 10}
		gate := NewGate(b, slots)
		ctx := context.Background()

		// Empty the start bucket; the slot budget is untouched.
		if err := b.Wait(ctx); err != nil {
			t.Fatalf("drain start token: %v", err)
		}
		for range 7 {
			if _, ok := b.take(); !ok {
				t.Fatal("setup: bucket should still have burst tokens")
			}
		}

		acquired := make(chan func(), 1)
		go func() {
			release, _, err := gate.Acquire(ctx, 10, PriorityPrimary) // the whole capacity
			if err != nil {
				t.Errorf("Acquire: %v", err)
				acquired <- nil
				return
			}
			acquired <- release
		}()

		// The gate is now blocked on a start token while capacity stays free.
		synctest.Wait()
		select {
		case <-acquired:
			t.Fatal("Acquire returned before a start token refilled")
		default:
		}
		if slots.used() != 0 {
			t.Fatalf("in use while waiting for a start token = %d, want 0", slots.used())
		}

		time.Sleep(3 * time.Second) // exactly one refill interval
		synctest.Wait()
		select {
		case release := <-acquired:
			if release == nil {
				t.Fatal("Acquire failed")
			}
			if slots.used() != 10 {
				t.Fatalf("in use after a start token refilled = %d, want 10", slots.used())
			}
			release()
			if slots.used() != 0 {
				t.Fatalf("in use after release = %d, want 0", slots.used())
			}
		default:
			t.Fatal("Acquire did not proceed after one refill interval")
		}
	})
}

func TestGateCancelledWaitHoldsNoCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)
		slots := &fakeSlots{capacity: 10}
		gate := NewGate(b, slots)
		drain(t, b, 1000)

		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() {
			_, _, err := gate.Acquire(ctx, 4, PriorityPrimary)
			errc <- err
		}()

		synctest.Wait()
		cancel()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire after cancel = %v, want context.Canceled", err)
		}
		if slots.used() != 0 {
			t.Fatalf("in use after a cancelled wait = %d, want 0", slots.used())
		}
	})
}

func TestGateSlotAcquireErrorIsWrapped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)
		gate := NewGate(b, &fakeSlots{capacity: 1}) // a 4-weight request cannot fit
		release, _, err := gate.Acquire(context.Background(), 4, PriorityPrimary)
		if err == nil {
			release()
			t.Fatal("Acquire with weight above capacity = nil error, want error")
		}
		if release != nil {
			t.Fatal("Acquire returned a release function on error, want nil")
		}
	})
}

func TestGateRefreshUsesBucket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBucket(t)
		gate := NewGate(b, &fakeSlots{capacity: 10})
		gate.Refresh(headers(map[string]string{headerRemaining: "0", headerReset: "30"}))
		if wait, ok := b.take(); ok || wait != 3*time.Second {
			t.Fatalf("take() after gate refresh = %v (ok %t), want wait 3s", wait, ok)
		}
	})
}
