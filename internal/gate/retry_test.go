package gate

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"slotgate/internal/limiter"
	"slotgate/internal/proxy"
	"slotgate/internal/upstreamtest"
)

// retryUpstream was removed; each test builds its own handler.

// do runs one chat completion through h and returns the recorded response. The
// body is read and closed so the request's slot is released like a real client.
func do(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// recordingBudget is a Budget whose view the test sets, so a calibration
// warning can be produced on demand.
type recordingBudget struct {
	capacity, inUse int64
}

func (b recordingBudget) Capacity() int64           { return b.capacity }
func (b recordingBudget) InUse() int64              { return b.inUse }
func (b recordingBudget) Waiting() int64            { return 0 }
func (b recordingBudget) OldestWait() time.Duration { return 0 }

// captureLogger returns a logger that keeps its records, for the tests that
// assert on a log message.
func captureLogger() (*slog.Logger, *lockedBuffer) {
	buf := &lockedBuffer{}
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo})), buf
}

// lockedBuffer is a bytes.Buffer safe for the log handler's concurrent writes.
type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestRetryAbsorbsOne429 pins the acceptance case from issue #8: an injected 429
// followed by a 200 reaches the client as a 200, in two attempts, and the
// client never sees the 429.
func TestRetryAbsorbsOne429(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, logs := captureLogger()
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{
				Status: http.StatusTooManyRequests,
				Body:   upstreamtest.FailureBody(5, 1, 2, "interactive", 1),
			}},
		})

		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: logger,
			Retry:  Retry{Attempts: 3, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d; body %q", rec.Code, http.StatusOK, rec.Body.String())
		}
		if got := rec.Header().Get("Retry-After"); got != "" {
			t.Errorf("client saw the absorbed 429's Retry-After %q", got)
		}
		if got := rec.Header().Get(upstreamtest.HeaderFirstChunk); got == "" {
			t.Errorf("success response headers missing from the client response: %v", rec.Header())
		}
		if got := len(u.Events()); got != 2 {
			t.Fatalf("upstream attempts = %d, want 2", got)
		}
		if got := u.Events()[0].Status; got != http.StatusTooManyRequests {
			t.Errorf("first attempt status = %d, want %d", got, http.StatusTooManyRequests)
		}
		if !strings.Contains(logs.String(), "attempts=2") {
			t.Errorf("request log has no attempts=2:\n%s", logs.String())
		}
	})
}

// TestRetryHonoursRetryAfter pins the second acceptance case: the wait honours
// Retry-After, and the slot is given back for the whole wait and taken again
// after it.
func TestRetryHonoursRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool, err := limiter.NewPool(2) // capacity 2: one weight-1 request
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:   2,
			Weights: map[string]float64{"glm-5.3:dev": 2},
			Chunks:  1,
			Faults:  []upstreamtest.Fault{{Status: http.StatusTooManyRequests, RetryAfter: 2 * time.Second}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:    proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:   slog.New(slog.DiscardHandler),
			Admitter: limiter.NewGate(newBucket(t), pool),
			Budget:   pool,
			Resolve:  modelWeight("glm-5.3:dev", 2),
			// A one-nanosecond backoff, so only Retry-After can hold the retry.
			Retry: Retry{Attempts: 3, BaseDelay: time.Nanosecond, Jitter: func() float64 { return 0 }},
		})

		type result struct {
			rec  *httptest.ResponseRecorder
			took time.Duration
		}
		done := make(chan result, 1)
		start := time.Now()
		go func() {
			rec := do(t, h, `{"model":"glm-5.3:dev"}`)
			done <- result{rec: rec, took: time.Since(start)}
		}()

		// The 429 must be answered before the retry is attempted.
		synctest.Wait()
		if got := len(u.Events()); got != 1 {
			t.Fatalf("attempts before the backoff elapsed = %d, want 1", got)
		}
		if got := pool.InUse(); got != 0 {
			t.Fatalf("slots held while waiting to retry = %d, want 0", got)
		}

		time.Sleep(time.Second)
		synctest.Wait()
		if got := pool.InUse(); got != 0 {
			t.Fatalf("slots held after 1s of a 2s Retry-After = %d, want 0", got)
		}
		if got := len(u.Events()); got != 1 {
			t.Fatalf("attempts after 1s = %d, want 1", got)
		}

		time.Sleep(time.Second)
		synctest.Wait()
		got := <-done
		if got.rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d; body %q", got.rec.Code, http.StatusOK, got.rec.Body.String())
		}
		if got.took < 2*time.Second {
			t.Errorf("retry returned after %v, want at least the 2s Retry-After", got.took)
		}
		if n := len(u.Events()); n != 2 {
			t.Errorf("upstream attempts = %d, want 2", n)
		}
		// The slot was released for the retry's response, too.
		if got := pool.InUse(); got != 0 {
			t.Errorf("slots held after the response = %d, want 0", got)
		}
	})
}

// newBucket returns the documented-default start bucket for the limiter tests.
func newBucket(t *testing.T) *limiter.Bucket {
	t.Helper()
	b, err := limiter.New(1000, 1000)
	if err != nil {
		t.Fatalf("limiter.New: %v", err)
	}
	return b
}

// TestRetryExhaustedIsSingleError pins the third acceptance case: a request that
// fails every attempt gets one response, whose body names the attempt count.
func TestRetryExhaustedIsSingleError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusServiceUnavailable},
			},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 3, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
		}
		var payload struct {
			Error struct {
				Type     string `json:"type"`
				Attempts int    `json:"attempts"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("client body is not the documented JSON error: %v; body %q", err, rec.Body.String())
		}
		if payload.Error.Type != "slotgate_retries_exhausted" {
			t.Errorf("error type = %q, want slotgate_retries_exhausted", payload.Error.Type)
		}
		if payload.Error.Attempts != 3 {
			t.Errorf("error attempts = %d, want 3", payload.Error.Attempts)
		}
		if n := len(u.Events()); n != 3 {
			t.Errorf("upstream attempts = %d, want 3", n)
		}
	})
}

// TestRetryForwardsClientErrors checks the statuses RESEARCH.md section 5.5
// leaves alone: they describe the request, so they are forwarded with no retry.
func TestRetryForwardsClientErrors(t *testing.T) {
	tests := []int{
		http.StatusBadRequest,
		http.StatusPaymentRequired,
		http.StatusForbidden,
		http.StatusNotFound,
	}
	for _, status := range tests {
		t.Run(http.StatusText(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				u := upstreamtest.New(t, upstreamtest.Options{
					Limit:  5,
					Chunks: 1,
					Faults: []upstreamtest.Fault{{Status: status, Body: "upstream said no"}},
				})
				base, err := url.Parse(u.URL())
				if err != nil {
					t.Fatalf("parse upstream URL: %v", err)
				}
				h := New(Options{
					Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
					Logger: slog.New(slog.DiscardHandler),
					Retry:  Retry{Attempts: 3, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
				})

				rec := do(t, h, `{"model":"glm-5.3:dev"}`)

				if rec.Code != status {
					t.Fatalf("client status = %d, want %d", rec.Code, status)
				}
				if got := rec.Body.String(); got != "upstream said no" {
					t.Errorf("client body = %q, want the upstream body verbatim", got)
				}
				if n := len(u.Events()); n != 1 {
					t.Errorf("upstream attempts = %d, want 1: a %d must not be retried", n, status)
				}
			})
		})
	}
}

// TestRetryForwardsOtherRateLimits pins the scope of the internal retry
// (RESEARCH.md section 5.5): only the concurrency rejection is absorbed. A 429
// the provider coded differently, such as a token rate limit, is forwarded once
// and unchanged.
func TestRetryForwardsOtherRateLimits(t *testing.T) {
	const otherCode = `{"error":{"message":"token limit","type":"rate_limit_exceeded","code":"tokens_per_minute_exceeded"}}`
	tests := []struct {
		name string
		body string
	}{
		{name: "other code", body: otherCode},
		{name: "other code with slot numbers", body: `{"error":{"code":"spend_limit_exceeded","limit":5,"slots_requested":2,"slots_in_use":5}}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				u := upstreamtest.New(t, upstreamtest.Options{
					Limit:  5,
					Chunks: 1,
					Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests, Body: tc.body}},
				})
				base, err := url.Parse(u.URL())
				if err != nil {
					t.Fatalf("parse upstream URL: %v", err)
				}
				h := New(Options{
					Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
					Logger: slog.New(slog.DiscardHandler),
					Retry:  Retry{Attempts: 3, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
				})

				rec := do(t, h, `{"model":"glm-5.3:dev"}`)

				if rec.Code != http.StatusTooManyRequests {
					t.Fatalf("client status = %d, want %d", rec.Code, http.StatusTooManyRequests)
				}
				if got := rec.Body.String(); got != tc.body {
					t.Errorf("client body = %q, want the provider body verbatim %q", got, tc.body)
				}
				if n := len(u.Events()); n != 1 {
					t.Errorf("upstream attempts = %d, want 1: only the capacity rejection is retried", n)
				}
			})
		})
	}
}

// TestRetryForwardsOversizedNonCapacity429 pins the policy for a 429 whose body
// overruns the retry bound and whose prefix names a code that is not the
// capacity rejection: it is the client's answer, so it is forwarded verbatim
// with one upstream attempt instead of being retried as unparseable. The held
// prefix is written and the live tail streams after it, so the client gets the
// provider's body whole, framed as the provider framed it.
func TestRetryForwardsOversizedNonCapacity429(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		body := `{"error":{"code":"tokens_per_minute_exceeded","message":"` +
			strings.Repeat("x", maxRetryBody) + `"}}`
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests, Body: body}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("client status = %d, want %d: an oversized non-capacity 429 is forwarded", rec.Code, http.StatusTooManyRequests)
		}
		if got := rec.Body.String(); got != body {
			t.Errorf("client body length = %d, want the provider's %d bytes verbatim: prefix and live tail must both arrive",
				len(got), len(body))
		}
		if n := len(u.Events()); n != 1 {
			t.Errorf("upstream attempts = %d, want 1: a 429 coded otherwise is not absorbed", n)
		}
	})
}

// TestRetryAbsorbsOversizedCapacity429 is the other side of the same policy: an
// oversized 429 whose prefix names the capacity rejection is still absorbed and
// retried, because that is the rejection slotgate exists to take away from the
// client.
func TestRetryAbsorbsOversizedCapacity429(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		huge := `{"error":{"code":"concurrency_limit_exceeded","message":"` +
			strings.Repeat("x", maxRetryBody) + `"}}`
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests, Body: huge}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d: the oversized capacity 429 is retried", rec.Code, http.StatusOK)
		}
		if n := len(u.Events()); n != 2 {
			t.Errorf("upstream attempts = %d, want 2", n)
		}
	})
}

// oversized429Body returns a 429 body longer than the retry bound whose error
// code ends exactly at body offset codeEnd, so a test can put the code's closing
// quote at, or past, the bound.
func oversized429Body(code string, codeEnd int) string {
	head := `{"error":{"message":"`
	mid := `","code":"` + code + `"`
	pad := codeEnd - len(head) - len(mid)
	if pad < 0 {
		panic("oversized429Body: codeEnd is too small")
	}
	return head + strings.Repeat("x", pad) + mid + `,"type":"rate_limit_exceeded"}}`
}

// chunkedBody reads out pre-cut chunks in order, so a test can place a write
// boundary exactly where TCP chunking can: the proxy copies whatever each Read
// returns.
type chunkedBody struct {
	chunks [][]byte
}

func (b *chunkedBody) Read(p []byte) (int, error) {
	if len(b.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.chunks[0])
	b.chunks[0] = b.chunks[0][n:]
	if len(b.chunks[0]) == 0 {
		b.chunks = b.chunks[1:]
	}
	return n, nil
}

func (b *chunkedBody) Close() error { return nil }

// TestAttemptWriterForwardsOversized429Whole pins the one shot attemptWriter
// gets at forwarding an oversized 429: the code is looked for in the prefix that
// the first overrun write leaves behind, and when it is there the held prefix and
// the rest of that same write go out in order. A chunk that straddles the bound
// must not produce a short body under the provider's Content-Length.
func TestAttemptWriterForwardsOversized429Whole(t *testing.T) {
	// The code's closing quote is the last byte of the held prefix: it arrives
	// only with the retained part of the overrun write below.
	body := oversized429Body("tokens_per_minute_exceeded", maxRetryBody)

	rec := httptest.NewRecorder()
	aw := newAttemptWriter(rec)
	aw.Header().Set("Content-Length", strconv.Itoa(len(body)))
	aw.WriteHeader(http.StatusTooManyRequests)

	// First write stops 5 bytes short of the bound, so the second write keeps 5
	// bytes and drops the rest: exactly the straddling chunk TCP can produce.
	cut := maxRetryBody - 5
	if _, err := aw.Write([]byte(body[:cut])); err != nil {
		t.Fatalf("first Write: %v", err)
	}
	if _, err := aw.Write([]byte(body[cut:])); err != nil {
		t.Fatalf("second Write: %v", err)
	}

	if aw.retryable() || !aw.committed {
		t.Fatalf("committed = %v, retryable = %v; want the oversized 429 forwarded whole", aw.committed, aw.retryable())
	}
	if got := rec.Body.String(); got != body {
		t.Errorf("client body length = %d, want the provider's %d bytes whole", len(got), len(body))
	}
	if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(body)) {
		t.Errorf("client Content-Length = %q, want the provider's %d", got, len(body))
	}
}

// TestAttemptWriterNeverForwardsAfterDropping pins the other half: when the
// code's value runs past the bound, bytes are already gone, so the attempt is
// only ever retried or answered with slotgate's own error. It must not commit
// and replay the prefix short, and a later write must not re-open the decision.
func TestAttemptWriterNeverForwardsAfterDropping(t *testing.T) {
	// The code's closing quote sits 10 bytes past the bound, so those bytes are
	// dropped and the held prefix can never name a whole code.
	body := oversized429Body("tokens_per_minute_exceeded", maxRetryBody+10)

	rec := httptest.NewRecorder()
	aw := newAttemptWriter(rec)
	aw.WriteHeader(http.StatusTooManyRequests)

	cut := maxRetryBody - 5
	if _, err := aw.Write([]byte(body[:cut])); err != nil {
		t.Fatalf("first Write: %v", err)
	}
	if _, err := aw.Write([]byte(body[cut:])); err != nil {
		t.Fatalf("second Write: %v", err)
	}
	if _, err := aw.Write([]byte("trailing tail")); err != nil {
		t.Fatalf("third Write: %v", err)
	}

	if aw.committed {
		t.Error("the attempt committed after bytes were dropped, want it retryable")
	}
	if !aw.truncated {
		t.Error("truncated = false, want the dropped tail reported")
	}
	if !aw.retryable() {
		t.Error("a truncated 429 reports not retryable, want it retried rather than replayed short")
	}
	if got := rec.Body.String(); got != "" {
		t.Errorf("client body = %q, want nothing: a dropped tail must never be forwarded", got)
	}
}

// TestRetryForwardsOversized429AcrossChunks is the reviewer's scenario end to
// end: the provider's 429 body is longer than the retry bound and its code's
// closing quote arrives only with the retained part of the first overrun chunk.
// The client must get the provider's body whole under its Content-Length, not a
// body shortened at the bound.
func TestRetryForwardsOversized429AcrossChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		body := oversized429Body("tokens_per_minute_exceeded", maxRetryBody)
		cut := maxRetryBody - 5
		var calls atomic.Int64
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Header: http.Header{
					"Content-Type":   []string{"application/json"},
					"Content-Length": []string{strconv.Itoa(len(body))},
				},
				Body:          &chunkedBody{chunks: [][]byte{[]byte(body[:cut]), []byte(body[cut:])}},
				ContentLength: int64(len(body)),
				Request:       r,
			}, nil
		})
		base, err := url.Parse("http://upstream.invalid")
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("client status = %d, want %d: an oversized non-capacity 429 is forwarded", rec.Code, http.StatusTooManyRequests)
		}
		if got := len(rec.Body.String()); got != len(body) {
			t.Errorf("client body length = %d, want the provider's %d bytes: a chunk boundary at the retry bound must not shorten it", got, len(body))
		}
		if got := rec.Body.String(); got != body {
			t.Errorf("client body differs from the provider body")
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream attempts = %d, want 1: the 429 is the client's answer", got)
		}
	})
}

// TestScanCode pins the tolerant read of a JSON prefix that ends mid-object: it
// finds the code when the prefix carries it whole, and reports none when the cut
// falls inside the value.
func TestScanCode(t *testing.T) {
	tests := []struct {
		name   string
		prefix string
		code   string
		ok     bool
	}{
		{name: "whole object", prefix: `{"error":{"code":"spend_limit_exceeded"}}`, code: "spend_limit_exceeded", ok: true},
		{name: "cut after the code", prefix: `{"error":{"code":"spend_limit_exceeded","message":"xx`, code: "spend_limit_exceeded", ok: true},
		{name: "with whitespace", prefix: `{"error":{"code" :  "spend_limit_exceeded"`, code: "spend_limit_exceeded", ok: true},
		{name: "cut inside the value", prefix: `{"error":{"code":"spend_lim`, ok: false},
		{name: "no code", prefix: `{"error":{"message":"rate limited`, ok: false},
		{name: "escaped quote in a message", prefix: `{"error":{"message":"say \"code\" louder`, ok: false},
		{name: "empty", prefix: "", ok: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, ok := scanCode([]byte(tc.prefix))
			if ok != tc.ok || code != tc.code {
				t.Errorf("scanCode(%q) = %q, %v; want %q, %v", tc.prefix, code, ok, tc.code, tc.ok)
			}
		})
	}
}

// TestRetryBodyScope pins which 429 bodies the retry absorbs.
func TestRetryBodyScope(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		body      string
		truncated bool
		want      bool
	}{
		{name: "concurrency rejection", status: http.StatusTooManyRequests, body: `{"error":{"code":"concurrency_limit_exceeded","limit":5,"slots_requested":2,"slots_in_use":5}}`, want: true},
		{name: "other rate limit", status: http.StatusTooManyRequests, body: `{"error":{"code":"spend_limit_exceeded","limit":1,"slots_requested":1,"slots_in_use":1}}`, want: false},
		{name: "unparseable body", status: http.StatusTooManyRequests, body: "429 too many requests", want: true},
		// A truncated body is never forwarded: its tail was dropped, so the
		// provider's framing could not describe it. An oversized 429 that does
		// name another code is turned away earlier, by attemptWriter, while the
		// whole body is still available.
		{name: "truncated body naming another code", status: http.StatusTooManyRequests, body: `{"error":{"code":"spend_limit_exceeded"}}`, truncated: true, want: true},
		{name: "truncated body naming the concurrency code", status: http.StatusTooManyRequests, body: `{"error":{"code":"concurrency_limit_exceeded","message":"too`, truncated: true, want: true},
		{name: "truncated body with no code", status: http.StatusTooManyRequests, body: `{"error":{"message":"too many requests, slo`, truncated: true, want: true},
		{name: "truncated body cut inside the code", status: http.StatusTooManyRequests, body: `{"error":{"code":"spend_lim`, truncated: true, want: true},
		{name: "body without code", status: http.StatusTooManyRequests, body: `{"error":{"limit":5,"slots_requested":2,"slots_in_use":5}}`, want: true},
		{name: "server error is always retried", status: http.StatusServiceUnavailable, body: "down", want: true},
		{name: "truncated server error is always retried", status: http.StatusServiceUnavailable, body: "dow", truncated: true, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := retryBody(tc.status, []byte(tc.body), tc.truncated); got != tc.want {
				t.Errorf("retryBody(%d, %q) = %v, want %v", tc.status, tc.body, got, tc.want)
			}
		})
	}
}

// failingBody yields one chunk of bytes and then fails, which is what a provider
// whose stream dies mid-response looks like to the proxy.
type failingBody struct{ done bool }

func (b *failingBody) Read(p []byte) (int, error) {
	if b.done {
		return 0, errors.New("upstream aborted mid-stream")
	}
	b.done = true
	return copy(p, "data: {\"partial\":true}\n\n"), nil
}

func (b *failingBody) Close() error { return nil }

// roundTripFunc lets a test answer a request without a server.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestRetryDoesNotRetryAfterStreaming pins the hard constraint from RESEARCH.md
// section 5.5: once response bytes have reached the client the attempt is
// committed, so a failure later in the same response is not retried.
func TestRetryDoesNotRetryAfterStreaming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return &http.Response{
				StatusCode:    http.StatusOK,
				Header:        http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:          &failingBody{},
				ContentLength: -1,
				Request:       r,
			}, nil
		})
		base, err := url.Parse("http://upstream.invalid")
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 3, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusOK)
		}
		if got := rec.Body.String(); got != "data: {\"partial\":true}\n\n" {
			t.Errorf("client body = %q, want the streamed prefix verbatim", got)
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream attempts = %d, want 1: a streamed response must not be retried", got)
		}
	})
}

// TestRetryAbsorbsInvalidFirstEvent is the acceptance case of issue #38: a
// provider that answers 200 and then leads its SSE stream with an error object
// or garbage is retried while the client is still at zero received bytes, so the
// client sees one clean stream from the second attempt.
func TestRetryAbsorbsInvalidFirstEvent(t *testing.T) {
	tests := []struct {
		name  string
		first string
	}{
		{name: "error object", first: upstreamtest.ErrorFirstEvent},
		{name: "malformed json", first: upstreamtest.MalformedFirstEvent},
		{name: "empty data line", first: "data:\n\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger, logs := captureLogger()
				cal := NewCalibration(logger, nil)
				u := upstreamtest.New(t, upstreamtest.Options{
					Limit:  5,
					Chunks: 2,
					Faults: []upstreamtest.Fault{{FirstEvent: tc.first}},
				})
				base, err := url.Parse(u.URL())
				if err != nil {
					t.Fatalf("parse upstream URL: %v", err)
				}
				h := New(Options{
					Proxy:       proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
					Logger:      logger,
					Calibration: cal,
					Retry:       Retry{Attempts: 3, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
				})

				// A control request with no fault says what a healthy stream of
				// this double is, byte for byte.
				control := upstreamtest.New(t, upstreamtest.Options{Limit: 5, Chunks: 2})
				controlBase, err := url.Parse(control.URL())
				if err != nil {
					t.Fatalf("parse control URL: %v", err)
				}
				plain := New(Options{
					Proxy:  proxy.New(proxy.Config{Upstream: controlBase, Transport: control.Client().Transport}),
					Logger: slog.New(slog.DiscardHandler),
				})
				want := do(t, plain, `{"model":"glm-5.3:dev"}`).Body.String()

				rec := do(t, h, `{"model":"glm-5.3:dev"}`)

				if rec.Code != http.StatusOK {
					t.Fatalf("client status = %d, want %d; body %q", rec.Code, http.StatusOK, rec.Body.String())
				}
				if got := rec.Body.String(); got != want {
					t.Errorf("client stream differs from a healthy one:\ngot  %q\nwant %q", got, want)
				}
				if got := len(u.Events()); got != 2 {
					t.Errorf("upstream attempts = %d, want 2: the invalid first event is absorbed", got)
				}
				if got := cal.AbsorbedStreams(); got != 1 {
					t.Errorf("AbsorbedStreams = %d, want 1", got)
				}
				if got := cal.Absorbed429(); got != 0 {
					t.Errorf("Absorbed429 = %d, want 0: this is not a capacity rejection", got)
				}
				if got := logs.String(); !strings.Contains(got, "attempts=2") {
					t.Errorf("request log has no attempts=2:\n%s", got)
				}
				if got := logs.String(); !strings.Contains(got, "absorbed invalid stream") {
					t.Errorf("log has no absorbed-stream line:\n%s", got)
				}
			})
		})
	}
}

// TestSSEGatePassesHealthyStreamByteIdentical keeps the gate transparent: with
// the retry enabled, a healthy stream reaches the client exactly as the
// pass-through proxy would have written it, in one attempt.
func TestSSEGatePassesHealthyStreamByteIdentical(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{Limit: 5, Chunks: 3})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		plain := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
		})
		want := do(t, plain, `{"model":"glm-5.3:dev"}`).Body.String()

		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 3, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})
		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusOK)
		}
		if got := rec.Body.String(); got != want {
			t.Errorf("client stream = %q, want the pass-through bytes %q", got, want)
		}
		if got := len(u.Events()); got != 2 {
			t.Errorf("upstream attempts = %d, want 2: one control request and one gated request", got)
		}
	})
}

// TestInvalidFirstEventExhaustedAnswersBadGateway pins the answer when every
// attempt leads with garbage: the client gets one slotgate JSON error with a
// status that describes a failed upstream, never a 200 it would parse as SSE.
func TestInvalidFirstEventExhaustedAnswersBadGateway(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{
				{FirstEvent: "data: {\"error\":{\"message\":\"nope\"}}\n\n"},
				{FirstEvent: "data: {\"error\":{\"message\":\"nope\"}}\n\n"},
			},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if got, want := rec.Code, http.StatusBadGateway; got != want {
			t.Errorf("client status = %d, want %d: a stream slotgate never committed is not a 200", got, want)
		}
		assertSlotgateFailure(t, rec, "slotgate_retries_exhausted", 2)
		if n := len(u.Events()); n != 2 {
			t.Errorf("upstream attempts = %d, want 2", n)
		}
	})
}

// TestValidFirstEvent pins the gate's minimal protocol check: a data line whose
// JSON parses, and not a bare error object.
func TestValidFirstEvent(t *testing.T) {
	tests := []struct {
		name  string
		event string
		want  bool
	}{
		{name: "delta chunk", event: "event: content_block_delta\ndata: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n", want: true},
		{name: "done sentinel", event: "data: [DONE]\n\n", want: true},
		{name: "bare object", event: "data: {\"id\":\"x\"}\n\n", want: true},
		{name: "error object", event: "data: {\"error\":{\"message\":\"boom\"}}\n\n", want: false},
		{name: "typed error", event: "data: {\"type\":\"error\",\"message\":\"boom\"}\n\n", want: false},
		{name: "error with choices", event: "data: {\"error\":null,\"choices\":[]}\n\n", want: true},
		{name: "malformed json", event: "data: {boom\n\n", want: false},
		{name: "no data line", event: "event: ping\n\n", want: false},
		{name: "empty data", event: "data:\n\n", want: false},
		{name: "crlf", event: "data: {\"ok\":true}\r\n\r\n", want: true},
		// SSE lets every line end with CRLF, LF or CR, so a blank line is any
		// two of those. A mixed-ending stream is spec-legal and must not be
		// buffered to the bound and rejected.
		{name: "lf data, crlf blank line", event: "data: {\"ok\":true}\n\r\n", want: true},
		{name: "lf data, cr blank line", event: "data: {\"ok\":true}\n\r", want: true},
		{name: "crlf data, lf blank line", event: "data: {\"ok\":true}\r\n\n", want: true},
		{name: "crlf data, cr blank line", event: "data: {\"ok\":true}\r\n\r", want: true},
		{name: "cr data, crlf blank line", event: "data: {\"ok\":true}\r\r\n", want: true},
		{name: "cr only framing", event: "data: {\"ok\":true}\r\r", want: true},
		{name: "cr framed multi line json", event: "data: {\"ok\":\rdata: true}\r\r", want: true},
		{name: "multi line json", event: "data: {\"ok\":\ndata: true}\n\n", want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := validFirstEvent([]byte(tc.event)); got != tc.want {
				t.Errorf("validFirstEvent(%q) = %v, want %v", tc.event, got, tc.want)
			}
		})
	}
}

// TestSSEGateIgnoresNonSSE200 pins the scope: a plain JSON completion is not
// gated, so it commits on headers exactly as before.
func TestSSEGateIgnoresNonSSE200(t *testing.T) {
	rec := httptest.NewRecorder()
	aw := newAttemptWriter(rec)
	aw.Header().Set("Content-Type", "application/json")
	aw.WriteHeader(http.StatusOK)
	if !aw.committed {
		t.Error("a JSON 200 did not commit on headers, want the gate to skip it")
	}
	if _, err := aw.Write([]byte(`{"id":"x"}`)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got := rec.Body.String(); got != `{"id":"x"}` {
		t.Errorf("client body = %q, want the provider's JSON", got)
	}
}

// TestSSEGateBoundFailsTheAttempt keeps the hold bounded: a first event larger
// than the retry bound cannot be validated, so the attempt fails the gate rather
// than growing the buffer.
func TestSSEGateBoundFailsTheAttempt(t *testing.T) {
	rec := httptest.NewRecorder()
	aw := newAttemptWriter(rec)
	aw.Header().Set("Content-Type", "text/event-stream")
	aw.WriteHeader(http.StatusOK)
	if !aw.gate {
		t.Fatal("a 200 SSE response did not arm the gate")
	}

	huge := "data: {\"payload\":\"" + strings.Repeat("x", maxRetryBody) + "\"}\n\n"
	if _, err := aw.Write([]byte(huge)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if !aw.gateFailed || aw.committed {
		t.Errorf("committed = %v, gateFailed = %v; want the oversized event to fail the gate", aw.committed, aw.gateFailed)
	}
	if !aw.retryable() {
		t.Error("a gate failure reports not retryable, want it retried")
	}
	if got := rec.Body.String(); got != "" {
		t.Errorf("client body = %q, want nothing: the held stream must not reach the client", got)
	}
}

// TestSSEGateRetriesAnEmptyStream covers a 200 SSE response that carries no
// event at all: nothing reached the client, so the attempt is retried instead of
// committing headers with no stream behind them.
func TestSSEGateRetriesAnEmptyStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader("")),
					Request:    r,
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader("data: {\"ok\":true}\n\n")),
				Request:    r,
			}, nil
		})
		base, err := url.Parse("http://upstream.invalid")
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusOK)
		}
		if got := rec.Body.String(); got != "data: {\"ok\":true}\n\n" {
			t.Errorf("client body = %q, want the second attempt's stream", got)
		}
		if got := calls.Load(); got != 2 {
			t.Errorf("upstream attempts = %d, want 2", got)
		}
	})
}

// TestSSEGateHandlesSplitFirstEvent pins the hold across write boundaries: the
// proxy's copy loop may deliver the first event in several reads, including a
// read that carries only the blank line ending it. The event is reassembled, and
// the client still receives every byte in order.
func TestSSEGateHandlesSplitFirstEvent(t *testing.T) {
	first := "event: content_block_delta\ndata: {\"choices\":[{\"delta\":{}}]}\n\n"
	rest := "event: content_block_delta\ndata: {\"choices\":[{\"delta\":{}}]}\n\n"
	whole := first + rest
	rec := httptest.NewRecorder()
	aw := newAttemptWriter(rec)
	aw.Header().Set("Content-Type", "text/event-stream")
	aw.WriteHeader(http.StatusOK)

	// The first write stops inside the data line, the second completes the
	// event but for its final newline, and the third carries that newline plus
	// the rest of the stream.
	cut := strings.Index(first, "choices") + 3
	for _, part := range []string{whole[:cut], whole[cut : len(first)-1], whole[len(first)-1:]} {
		if _, err := aw.Write([]byte(part)); err != nil {
			t.Fatalf("Write(%q): %v", part, err)
		}
	}

	if !aw.committed || aw.gate || aw.gateFailed {
		t.Errorf("committed = %v, gate = %v, gateFailed = %v; want the stream committed after its first event", aw.committed, aw.gate, aw.gateFailed)
	}
	if got := rec.Body.String(); got != whole {
		t.Errorf("client body = %q, want the provider's bytes %q", got, whole)
	}
	if got := aw.body.Len(); got != 0 {
		t.Errorf("held bytes after the commit = %d, want 0: nothing is buffered past the first event", got)
	}
}

// TestTerminatorEnd pins the blank-line set: every combination of CRLF, LF and
// CR line endings ends an event, and a lone "\r\n" does not.
func TestTerminatorEnd(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want int
	}{
		{name: "lf lf", in: "data: x\n\n", want: 9},
		{name: "crlf crlf", in: "data: x\r\n\r\n", want: 11},
		{name: "lf crlf", in: "data: x\n\r\n", want: 10},
		{name: "lf cr", in: "data: x\n\r", want: 9},
		{name: "crlf lf", in: "data: x\r\n\n", want: 10},
		{name: "crlf cr", in: "data: x\r\n\r", want: 10},
		{name: "cr crlf", in: "data: x\r\r\n", want: 10},
		{name: "cr cr", in: "data: x\r\r", want: 9},
		{name: "single crlf is not a blank line", in: "data: x\r\n", want: -1},
		{name: "single lf is not a blank line", in: "data: x\n", want: -1},
		{name: "no terminator", in: "data: x", want: -1},
		// The CRLF after the first data line is not a blank line; the blank line
		// after the second one ends the event.
		{name: "earliest wins", in: "data: x\r\ndata: y\n\n", want: 18},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := terminatorEnd([]byte(tc.in)); got != tc.want {
				t.Errorf("terminatorEnd(%q) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

// TestSSEGateAcceptsMixedLineEndings is the regression the reviewer described: a
// spec-legal stream whose data lines end with LF and whose blank line ends with
// CRLF must commit on its first event, not buffer to the bound and fail.
func TestSSEGateAcceptsMixedLineEndings(t *testing.T) {
	first := "data: {\"choices\":[{\"delta\":{}}]}\n\r\n"
	rest := "data: {\"choices\":[{\"delta\":{}}]}\n\n"
	whole := first + rest

	rec := httptest.NewRecorder()
	aw := newAttemptWriter(rec)
	aw.Header().Set("Content-Type", "text/event-stream")
	aw.WriteHeader(http.StatusOK)
	if _, err := aw.Write([]byte(whole)); err != nil {
		t.Fatalf("Write: %v", err)
	}

	if aw.gateFailed || !aw.committed {
		t.Fatalf("committed = %v, gateFailed = %v; want a mixed-ending stream committed on its first event", aw.committed, aw.gateFailed)
	}
	if got := rec.Body.String(); got != whole {
		t.Errorf("client body = %q, want the provider's bytes %q", got, whole)
	}
}

func TestAttemptWriterStopsBeingRetryable(t *testing.T) {
	rec := httptest.NewRecorder()
	aw := newAttemptWriter(rec)
	aw.WriteHeader(http.StatusOK)
	if !aw.committed {
		t.Fatal("a non-retryable status did not commit the attempt")
	}
	if aw.retryable() {
		t.Error("a committed 200 reports retryable")
	}
	if _, err := aw.Write([]byte("x")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if aw.retryable() {
		t.Error("an attempt with a written body reports retryable")
	}
	if got := rec.Body.String(); got != "x" {
		t.Errorf("client body = %q, want %q", got, "x")
	}
}

// TestAttemptWriterSwallowsRetryableStatus pins the other half: a retryable
// failure reaches neither the client nor its headers.
func TestAttemptWriterSwallowsRetryableStatus(t *testing.T) {
	rec := httptest.NewRecorder()
	aw := newAttemptWriter(rec)
	aw.Header().Set("Retry-After", "2")
	aw.WriteHeader(http.StatusTooManyRequests)
	if _, err := aw.Write([]byte(`{"error":{"limit":5,"slots_requested":1,"slots_in_use":4}}`)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if !aw.retryable() {
		t.Fatal("a swallowed 429 does not report retryable")
	}
	if got := rec.Header().Get("Retry-After"); got != "" {
		t.Errorf("client saw the swallowed attempt's header %q", got)
	}
	if got := rec.Body.String(); got != "" {
		t.Errorf("client body = %q, want nothing", got)
	}
	report, ok := parseProviderReport(aw.body.Bytes())
	if !ok {
		t.Fatalf("swallowed 429 body was not kept for calibration: %q", aw.body.String())
	}
	if report.SlotsInUse != 4 {
		t.Errorf("kept slots_in_use = %v, want 4", report.SlotsInUse)
	}
	if got, ok := retryAfter(aw.Header(), time.Now()); !ok || got != 2*time.Second {
		t.Errorf("retryAfter on the attempt headers = %v, %v; want 2s, true", got, ok)
	}
}

// TestRetryDelayTable pins the exponential backoff, its cap and the jitter
// window, which the timing tests would otherwise not distinguish.
func TestRetryDelayTable(t *testing.T) {
	tests := []struct {
		name  string
		retry Retry
		n     int
		low   time.Duration
		high  time.Duration
	}{
		{name: "first retry", retry: Retry{BaseDelay: 800 * time.Millisecond}, n: 1, low: 400 * time.Millisecond, high: 800 * time.Millisecond},
		{name: "second retry doubles", retry: Retry{BaseDelay: 800 * time.Millisecond}, n: 2, low: 800 * time.Millisecond, high: 1600 * time.Millisecond},
		{name: "third retry doubles again", retry: Retry{BaseDelay: 800 * time.Millisecond}, n: 3, low: 1600 * time.Millisecond, high: 3200 * time.Millisecond},
		{name: "cap applies", retry: Retry{BaseDelay: 800 * time.Millisecond, MaxDelay: time.Second}, n: 5, low: 500 * time.Millisecond, high: time.Second},
		{name: "no base delay", retry: Retry{}, n: 1, low: 0, high: 0},
		{name: "attempt below the first", retry: Retry{BaseDelay: time.Second}, n: 0, low: 0, high: 0},
		{
			// A huge attempt count with no cap would wrap the doubling
			// negative; it is clamped at the largest Duration instead.
			name:  "no cap, huge attempt count",
			retry: Retry{BaseDelay: time.Second},
			n:     200,
			low:   math.MaxInt64 / 2,
			high:  math.MaxInt64,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, f := range []float64{0, 0.5, 0.999} {
				tc.retry.Jitter = func() float64 { return f }
				got := tc.retry.delay(tc.n)
				if got < tc.low || got > tc.high {
					t.Errorf("delay(%d) with jitter %v = %v, want within [%v, %v]", tc.n, f, got, tc.low, tc.high)
				}
			}
		})
	}
}

// TestRetryAfterTable pins both forms of Retry-After, the past-date and
// malformed cases, and a negative delay.
func TestRetryAfterTable(t *testing.T) {
	now := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		value  string
		want   time.Duration
		wantOK bool
	}{
		{name: "absent", value: "", want: 0, wantOK: false},
		{name: "seconds", value: "2", want: 2 * time.Second, wantOK: true},
		{name: "zero seconds", value: "0", want: 0, wantOK: true},
		{name: "negative seconds", value: "-1", want: 0, wantOK: false},
		{name: "garbage", value: "soon", want: 0, wantOK: false},
		{name: "future date", value: now.Add(90 * time.Second).Format(http.TimeFormat), want: 90 * time.Second, wantOK: true},
		{name: "past date", value: now.Add(-time.Minute).Format(http.TimeFormat), want: 0, wantOK: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{}
			if tc.value != "" {
				h.Set("Retry-After", tc.value)
			}
			got, ok := retryAfter(h, now)
			if ok != tc.wantOK {
				t.Fatalf("retryAfter(%q) ok = %v, want %v", tc.value, ok, tc.wantOK)
			}
			if got != tc.want {
				t.Errorf("retryAfter(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}
}

// TestRetryStatusIsTheProviderFailureSet pins which statuses the retry engine
// treats as transient.
func TestRetryStatusIsTheProviderFailureSet(t *testing.T) {
	retried := map[int]bool{
		http.StatusTooManyRequests:     true,
		http.StatusInternalServerError: true,
		http.StatusBadGateway:          true,
		http.StatusServiceUnavailable:  true,
		http.StatusGatewayTimeout:      true,
		http.StatusBadRequest:          false,
		http.StatusPaymentRequired:     false,
		http.StatusForbidden:           false,
		http.StatusNotFound:            false,
		http.StatusOK:                  false,
		http.StatusCreated:             false,
	}
	for status, want := range retried {
		if got := retryStatus(status); got != want {
			t.Errorf("retryStatus(%d) = %v, want %v", status, got, want)
		}
	}
}

// TestParseProviderReport pins the calibration parse, including the bodies that
// carry no slot signal at all.
func TestParseProviderReport(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		wantOK    bool
		limit     float64
		requested float64
		inUse     float64
	}{
		{
			name:      "documented body",
			body:      `{"error":{"message":"too many","type":"concurrency_limit_exceeded","code":"concurrency_limit_exceeded","limit":5,"slots_requested":2,"slots_in_use":5}}`,
			wantOK:    true,
			limit:     5,
			requested: 2,
			inUse:     5,
		},
		{name: "empty", body: "", wantOK: false},
		{name: "not json", body: "429 too many requests", wantOK: false},
		{name: "json without slot fields", body: `{"error":{"message":"nope"}}`, wantOK: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			report, ok := parseProviderReport([]byte(tc.body))
			if ok != tc.wantOK {
				t.Fatalf("parseProviderReport ok = %v, want %v", ok, tc.wantOK)
			}
			if !ok {
				return
			}
			if report.Limit != tc.limit || report.SlotsRequested != tc.requested || report.SlotsInUse != tc.inUse {
				t.Errorf("report = %+v, want limit %v requested %v in use %v", report, tc.limit, tc.requested, tc.inUse)
			}
		})
	}
}

// TestCalibrationWarnsWhenSlotsInUseDisagrees pins the calibration warning: a
// 429 whose slots_in_use disagrees with the local budget is logged as a WARNING,
// and the /slots counters still move.
func TestCalibrationWarnsWhenSlotsInUseDisagrees(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, logs := captureLogger()
		// Local view: capacity 5 slots, 0 in use. The provider reports the same
		// limit but claims 4 slots are in use, which is the drift a WARN is for.
		cal := NewCalibration(logger, recordingBudget{capacity: 10, inUse: 0})

		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{
				Status: http.StatusTooManyRequests,
				Body:   upstreamtest.FailureBody(5, 1, 4, "interactive", 1),
			}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:       proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:      slog.New(slog.DiscardHandler),
			Calibration: cal,
			Retry:       Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusOK)
		}
		if got := cal.Absorbed429(); got != 1 {
			t.Errorf("Absorbed429 = %d, want 1", got)
		}
		if got := cal.ProviderSlotsInUse(); got != 4 {
			t.Errorf("ProviderSlotsInUse = %d, want the reported 4", got)
		}
		if !strings.Contains(logs.String(), "level=WARN") {
			t.Errorf("no calibration WARNING logged:\n%s", logs.String())
		}
		if !strings.Contains(logs.String(), "provider_slots_in_use=4") {
			t.Errorf("calibration warning has no provider numbers:\n%s", logs.String())
		}
	})
}

// TestCalibrationReportsLimitMismatchAtInfo keeps the documented tuning quiet: a
// provider limit above the local capacity is what RESEARCH.md section 2.3
// recommends (run below the limit: 5 slots, capacity 4), so it is reported at
// INFO and must not raise the WARNING a real ledger disagreement raises.
func TestCalibrationReportsLimitMismatchAtInfo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, logs := captureLogger()
		// Local view: capacity 2.5 slots, 0 in use. The provider reports limit
		// 2, which is a tuning difference, not a drift in slots_in_use.
		cal := NewCalibration(logger, recordingBudget{capacity: 5, inUse: 0})

		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  2,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:       proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:      slog.New(slog.DiscardHandler),
			Calibration: cal,
			Retry:       Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusOK)
		}
		if got := logs.String(); strings.Contains(got, "level=WARN") {
			t.Errorf("a limit-only difference logged a warning:\n%s", got)
		}
		if got := logs.String(); !strings.Contains(got, "level=INFO") || !strings.Contains(got, "provider_limit=2") {
			t.Errorf("no INFO line naming the provider limit:\n%s", got)
		}
		if got := cal.Absorbed429(); got != 1 {
			t.Errorf("Absorbed429 = %d, want 1", got)
		}
	})
}

// TestCalibrationSilentWhenProviderAgrees keeps a matching 429 body quiet: the
// warning is about drift, and a correct local view must not produce one.
func TestCalibrationSilentWhenProviderAgrees(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, logs := captureLogger()
		// Provider reports limit 5, 0 in use; a budget of 10 scaled reads as
		// limit 5, 0 in use.
		cal := NewCalibration(logger, recordingBudget{capacity: 10, inUse: 0})

		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:       proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:      slog.New(slog.DiscardHandler),
			Calibration: cal,
			Retry:       Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		do(t, h, `{"model":"glm-5.3:dev"}`)

		if got := logs.String(); strings.Contains(got, "level=WARN") {
			t.Errorf("a matching provider report logged a warning:\n%s", got)
		}
		if got := cal.Absorbed429(); got != 1 {
			t.Errorf("Absorbed429 = %d, want 1", got)
		}
	})
}

// TestRetryReplaysRequestBody checks that every attempt sends the same bytes,
// which is what a buffered body buys.
func TestRetryReplaysRequestBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var bodies []string
		var mu sync.Mutex
		calls := 0
		upstream := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			data, _ := io.ReadAll(r.Body)
			mu.Lock()
			calls++
			bodies = append(bodies, string(data))
			first := calls == 1
			mu.Unlock()
			if first {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer upstream.Close()
		// The in-memory server sets URL when its client first starts.
		transport := upstream.Client().Transport
		base, err := url.Parse(upstream.URL)
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		body := `{"model":"glm-5.3:dev","messages":[{"role":"user","content":"hello"}]}`
		rec := do(t, h, body)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusOK)
		}
		if len(bodies) != 2 {
			t.Fatalf("upstream attempts = %d, want 2", len(bodies))
		}
		for i, got := range bodies {
			if got != body {
				t.Errorf("attempt %d body = %q, want %q", i+1, got, body)
			}
		}
	})
}

// TestRetryDisabledStreamsBodyOnce keeps the no-retry path identical to the
// pass-through proxy: one attempt, the upstream response forwarded.
func TestRetryDisabledStreamsBodyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 2,
			Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusTooManyRequests)
		}
		if n := len(u.Events()); n != 1 {
			t.Errorf("upstream attempts = %d, want 1", n)
		}
	})
}

// TestSlotLeaseGivesBackAndTakesAgain checks the lease directly: releasing twice
// is a no-op, and a re-acquire after a release takes the slot once more.
func TestSlotLeaseGivesBackAndTakesAgain(t *testing.T) {
	var released, acquired int
	var reacquiredPriority limiter.Priority
	lease := newSlotLease(2, limiter.PriorityBackground,
		func() { released++ },
		func(ctx context.Context, weight int64, priority limiter.Priority) (func(), error) {
			acquired++
			reacquiredPriority = priority
			return func() { released++ }, nil
		})

	lease.releaseSlot()
	lease.releaseSlot()
	if released != 1 {
		t.Errorf("releases after two releaseSlot calls = %d, want 1", released)
	}
	if err := lease.acquireSlot(context.Background()); err != nil {
		t.Fatalf("acquireSlot: %v", err)
	}
	if acquired != 1 {
		t.Errorf("re-acquires = %d, want 1", acquired)
	}
	if reacquiredPriority != limiter.PriorityBackground {
		t.Errorf("re-acquire priority = %v, want %v", reacquiredPriority, limiter.PriorityBackground)
	}
	lease.releaseSlot()
	if released != 2 {
		t.Errorf("releases after releaseSlot = %d, want 2", released)
	}
}

// TestPanicInRetriedProxyReportsAttempts keeps the ledger line honest when the
// proxy panics: the attempt that panicked still ran, so attempts is 1, not the
// zero value the counter had before the attempt started.
func TestPanicInRetriedProxyReportsAttempts(t *testing.T) {
	var logs syncBuffer
	h := New(Options{
		Proxy: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			panic("proxy bug")
		}),
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
		Retry:  Retry{Attempts: 3, BaseDelay: time.Second},
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if got, want := rec.Code, http.StatusBadGateway; got != want {
		t.Fatalf("status after a proxy panic = %d, want %d", got, want)
	}
	var line map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			t.Fatalf("log line %q: %v", raw, err)
		}
		if entry["msg"] == "request" {
			line = entry
		}
	}
	if line == nil {
		t.Fatalf("no request line in %q", logs.String())
	}
	if got, want := line["attempts"], float64(1); got != want {
		t.Errorf("attempts after a proxy panic = %v, want %v", got, want)
	}
}

// TestRetryAbandonedWhenClientDisconnects covers the first give-up path: the
// client goes away during the backoff wait, so the retry answers with the
// slotgate error naming the attempt count instead of hanging, and the slot is
// released.
func TestRetryAbandonedWhenClientDisconnects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, logs := captureLogger()
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusServiceUnavailable},
			},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: logger,
			Retry:  Retry{Attempts: 3, BaseDelay: 10 * time.Second, Jitter: func() float64 { return 0 }},
		})

		ctx, cancel := context.WithCancel(context.Background())
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.3:dev"}`))
		req = req.WithContext(ctx)
		rec := httptest.NewRecorder()

		// The first attempt fails fast, and the 10s backoff is where the client
		// leaves.
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.ServeHTTP(rec, req)
		}()
		synctest.Wait()
		cancel()
		wg.Wait()

		if n := len(u.Events()); n != 1 {
			t.Errorf("upstream attempts = %d, want 1: the retry never started", n)
		}
		assertSlotgateFailure(t, rec, "slotgate_retry_abandoned", 1)
		if !strings.Contains(logs.String(), "retry abandoned") {
			t.Errorf("log has no abandoned-retry line:\n%s", logs.String())
		}
	})
}

// TestRetryAbandonedWhenReacquireFails covers the second give-up path: the slot
// cannot be taken again for the retry, so the client gets the slotgate error
// rather than a hang, and no capacity is left held.
func TestRetryAbandonedWhenReacquireFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, logs := captureLogger()
		admitter := &fakeAdmitter{reacquireErr: errors.New("no capacity")}
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusServiceUnavailable},
			},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:    proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:   logger,
			Admitter: admitter,
			Resolve:  modelWeight("glm-5.3:dev", 2),
			Retry:    Retry{Attempts: 3, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if n := len(u.Events()); n != 1 {
			t.Errorf("upstream attempts = %d, want 1: the retry was not admitted", n)
		}
		assertSlotgateFailure(t, rec, "slotgate_retry_abandoned", 1)
		if got := admitter.released.Load(); got != 1 {
			t.Errorf("releases = %d, want 1: the first attempt's slot must come back", got)
		}
		if !strings.Contains(logs.String(), "retry not admitted") {
			t.Errorf("log has no unadmitted-retry line:\n%s", logs.String())
		}
	})
}

// TestFailureAnswerDropsProviderFraming pins the header hygiene of
// writeFailure: the answer is slotgate's own JSON, so neither the provider's
// Content-Length nor its Content-Encoding describes it, even when the held
// attempt was a gzip-compressed error.
func TestFailureAnswerDropsProviderFraming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Header: http.Header{
					"Content-Encoding": []string{"gzip"},
					"Content-Length":   []string{"4096"},
					"Content-Type":     []string{"application/json"},
					"Retry-After":      []string{"0"},
				},
				Body:    io.NopCloser(strings.NewReader("not gzip at all")),
				Request: r,
			}, nil
		})
		base, err := url.Parse("http://upstream.test")
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: transport}),
			Logger: slog.New(slog.DiscardHandler),
			// One retry, so the loop runs and the single failing attempt is
			// answered by writeFailure.
			Retry: Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		assertSlotgateFailure(t, rec, "slotgate_retries_exhausted", 2)
		if got := rec.Header().Get("Content-Encoding"); got != "" {
			t.Errorf("Content-Encoding = %q, want none: the body is slotgate's plain JSON", got)
		}
		if got := rec.Header().Get("Content-Length"); got == "4096" {
			t.Errorf("Content-Length = %q, want the provider's value dropped", got)
		}
	})
}

// assertSlotgateFailure checks that the client got one slotgate JSON error of
// kind with the given attempt count.
func assertSlotgateFailure(t *testing.T, rec *httptest.ResponseRecorder, kind string, attempts int) {
	t.Helper()
	var payload struct {
		Error struct {
			Type     string `json:"type"`
			Attempts int    `json:"attempts"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("client body is not the documented JSON error: %v; body %q", err, rec.Body.String())
	}
	if payload.Error.Type != kind {
		t.Errorf("error type = %q, want %q", payload.Error.Type, kind)
	}
	if payload.Error.Attempts != attempts {
		t.Errorf("error attempts = %d, want %d", payload.Error.Attempts, attempts)
	}
}

// TestHoldWatchdogPausedAcrossBackoff pins that the hold warning follows the
// slot, not the request. A request that spends longer backing off than its
// hold_warn_ms holds no capacity for that time, so it must not warn.
func TestHoldWatchdogPausedAcrossBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{
				Status: http.StatusTooManyRequests,
				Body:   upstreamtest.FailureBody(5, 1, 2, "interactive", 1),
			}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:    proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
			Admitter: &fakeAdmitter{},
			Resolve:  modelWeight("glm-5.3:dev", 2),
			// The backoff is longer than the hold threshold several times over.
			Retry:    Retry{Attempts: 3, BaseDelay: 10 * time.Minute, Jitter: func() float64 { return 0 }},
			HoldWarn: 1 * time.Minute,
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusOK)
		}
		if got := watchLines(t, logs.String()); len(got) != 0 {
			t.Errorf("hold warnings across the backoff = %+v, want none: the slot was released", got)
		}
		if got := h.hold.active(); got != 0 {
			t.Errorf("held watches after the request = %d, want 0", got)
		}
	})
}

// TestRetryDisabledForOversizedBody pins the replay bound: a request body too
// large to hold is not buffered at all, so that request is served with a single
// attempt and its body streamed untouched. The weightless row is the traffic the
// weigher exempts from queueing: exempt traffic must not carry unbounded memory
// either.
func TestRetryDisabledForOversizedBody(t *testing.T) {
	const bound = 64
	body := `{"model":"glm-5.3:dev","messages":[{"content":"` + strings.Repeat("x", 2*bound) + `"}]}`
	tests := []struct {
		name   string
		weight int64
	}{
		{name: "queued", weight: 2},
		{name: "weightless", weight: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger, logs := captureLogger()
				var calls atomic.Int64
				var bodies []string
				transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
					calls.Add(1)
					data, err := io.ReadAll(r.Body)
					if err != nil {
						return nil, err
					}
					bodies = append(bodies, string(data))
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(`{"error":"down"}`)),
						Request:    r,
					}, nil
				})
				base, err := url.Parse("http://upstream.invalid")
				if err != nil {
					t.Fatalf("parse upstream URL: %v", err)
				}
				h := New(Options{
					Proxy:    proxy.New(proxy.Config{Upstream: base, Transport: transport}),
					Logger:   logger,
					Admitter: &fakeAdmitter{},
					Resolve:  modelWeight("glm-5.3:dev", tc.weight),
					Retry:    Retry{Attempts: 3, BaseDelay: time.Second, MaxBodyBytes: bound, Jitter: func() float64 { return 0 }},
				})

				rec := do(t, h, body)

				if rec.Code != http.StatusServiceUnavailable {
					t.Fatalf("client status = %d, want %d: an oversized body is served without retry", rec.Code, http.StatusServiceUnavailable)
				}
				if got := calls.Load(); got != 1 {
					t.Errorf("upstream attempts = %d, want 1: the retry is disabled", got)
				}
				if len(bodies) != 1 {
					t.Fatalf("upstream bodies seen = %d, want 1", len(bodies))
				}
				if got := len(bodies[0]); got != len(body) {
					t.Errorf("upstream body length = %d, want the request body %d bytes streamed untouched", got, len(body))
				}
				if !strings.Contains(logs.String(), "retry disabled") {
					t.Errorf("no WARN naming the downgraded request:\n%s", logs.String())
				}
				if !strings.Contains(logs.String(), "replay_bytes=64") {
					t.Errorf("the downgrade line has no replay bound:\n%s", logs.String())
				}
			})
		})
	}
}

// TestRetryReplaysBodyAtTheBound is the other side of the bound: a body that
// fits exactly is fully held, so it is replayed and the retry still happens.
func TestRetryReplaysBodyAtTheBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		body := `{"model":"glm-5.3:dev"}`
		var calls atomic.Int64
		var bodies []string
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			data, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			bodies = append(bodies, string(data))
			if calls.Add(1) == 1 {
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"error":"down"}`)),
					Request:    r,
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader("data: {\"ok\":true}\n\n")),
				Request:    r,
			}, nil
		})
		base, err := url.Parse("http://upstream.invalid")
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 2, BaseDelay: time.Second, MaxBodyBytes: len(body), Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, body)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d", rec.Code, http.StatusOK)
		}
		if got := calls.Load(); got != 2 {
			t.Errorf("upstream attempts = %d, want 2: a body at the bound is still replayable", got)
		}
		for i, got := range bodies {
			if got != body {
				t.Errorf("attempt %d body = %q, want %q", i+1, got, body)
			}
		}
	})
}

// TestBackoffBeatsShorterRetryAfter pins the direction of the Retry-After rule
// the timing tests otherwise miss: the header can only lengthen a wait, so a
// provider asking for a quick retry does not shorten slotgate's own backoff.
func TestBackoffBeatsShorterRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests, RetryAfter: time.Second}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			// Jitter 0 halves the 4s base delay, so the backoff is 2s against a
			// 1s Retry-After.
			Retry: Retry{Attempts: 2, BaseDelay: 4 * time.Second, Jitter: func() float64 { return 0 }},
		})

		start := time.Now()
		rec := do(t, h, `{"model":"glm-5.3:dev"}`)
		took := time.Since(start)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d; body %q", rec.Code, http.StatusOK, rec.Body.String())
		}
		if took < 2*time.Second {
			t.Errorf("retry waited %v, want at least the 2s backoff even though Retry-After asked for 1s", took)
		}
		if n := len(u.Events()); n != 2 {
			t.Errorf("upstream attempts = %d, want 2", n)
		}
	})
}

// TestRetryAfterCeiling pins the clamp on an honoured Retry-After: an upstream
// asking for a day cannot pin the request for a day, and the ceiling follows
// retry.max_delay_ms when that is above the 10 minute floor.
func TestRetryAfterCeiling(t *testing.T) {
	tests := []struct {
		name     string
		maxDelay time.Duration
		want     time.Duration
	}{
		{name: "floor applies", maxDelay: 15 * time.Second, want: 10 * time.Minute},
		{name: "raised by max_delay", maxDelay: 30 * time.Minute, want: 30 * time.Minute},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger, logs := captureLogger()
				u := upstreamtest.New(t, upstreamtest.Options{
					Limit:  5,
					Chunks: 1,
					Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests, RetryAfter: 24 * time.Hour}},
				})
				base, err := url.Parse(u.URL())
				if err != nil {
					t.Fatalf("parse upstream URL: %v", err)
				}
				h := New(Options{
					Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
					Logger: logger,
					Retry:  Retry{Attempts: 2, BaseDelay: time.Nanosecond, MaxDelay: tc.maxDelay, Jitter: func() float64 { return 0 }},
				})

				start := time.Now()
				rec := do(t, h, `{"model":"glm-5.3:dev"}`)
				took := time.Since(start)

				if rec.Code != http.StatusOK {
					t.Fatalf("client status = %d, want %d; body %q", rec.Code, http.StatusOK, rec.Body.String())
				}
				if took != tc.want {
					t.Errorf("retry waited %v, want the %v ceiling on a day-long Retry-After", took, tc.want)
				}
				if !strings.Contains(logs.String(), "Retry-After exceeds the honoured ceiling") {
					t.Errorf("no WARN naming the clamped wait:\n%s", logs.String())
				}
			})
		})
	}
}

// TestRetryCoversTransportErrors pins the 502 the proxy's ErrorHandler writes
// when the transport itself fails: it is a body-less retryable attempt, so the
// retry absorbs it and the next success is what the client sees.
func TestRetryCoversTransportErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				return nil, errors.New("dial upstream: connection refused")
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader("data: {\"ok\":true}\n\n")),
				Request:    r,
			}, nil
		})
		base, err := url.Parse("http://upstream.invalid")
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 2, BaseDelay: time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d after the transport error was retried; body %q", rec.Code, http.StatusOK, rec.Body.String())
		}
		if got := rec.Body.String(); got != "data: {\"ok\":true}\n\n" {
			t.Errorf("client body = %q, want the successful attempt's stream", got)
		}
		if got := calls.Load(); got != 2 {
			t.Errorf("upstream attempts = %d, want 2: the 502 written by the proxy is retryable", got)
		}
	})
}

// TestBackgroundRetryWaitsBehindPrimaries is the end-to-end ordering rule for a
// background request that has to retry through a real provider 429: while its
// backoff runs it is not in the queue, and when it is re-admitted it goes to the
// back of the line, so a queued primary that arrived later is served first. The
// client still gets its 200 on the second attempt.
func TestBackgroundRetryWaitsBehindPrimaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := make(chan struct{})
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Hold:   hold,
			// The background request's first attempt is the provider's real
			// capacity rejection.
			Faults: []upstreamtest.Fault{{
				Status: http.StatusTooManyRequests,
				Body:   upstreamtest.FailureBody(5, 2, 4, "interactive", 1),
			}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		// Capacity for exactly one request: every other request queues, so
		// admission order is the only thing deciding who runs next.
		pool, err := limiter.NewPool(2)
		if err != nil {
			t.Fatalf("limiter.NewPool(2): %v", err)
		}
		h := New(Options{
			Proxy:    proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:   slog.New(slog.DiscardHandler),
			Admitter: limiter.NewGate(newBucket(t), pool),
			Budget:   pool,
			Resolve:  NewWeigher(resolvedTable(t).Weight, nil).Resolve,
			HoldWarn: -1,
			// Jitter 0 halves the 2s base delay to a 1s backoff.
			Retry: Retry{Attempts: 2, BaseDelay: 2 * time.Second, Jitter: func() float64 { return 0 }},
		})

		// post runs one completion and sends the response when it is done, so
		// every assertion stays on the test goroutine.
		post := func(model, kind string) <-chan *httptest.ResponseRecorder {
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(chatBody(model)))
				req.Header.Set("Content-Type", "application/json")
				if kind != "" {
					req.Header.Set(KindHeaderName, kind)
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				done <- rec
			}()
			return done
		}

		// The background request is admitted first and absorbed once.
		bg := post("bg:dev", KindTitle)
		synctest.Wait()
		if got := len(u.Events()); got != 1 {
			t.Fatalf("upstream attempts before the backoff = %d, want the background request's 1", got)
		}
		if got := u.Events()[0].Status; got != http.StatusTooManyRequests {
			t.Fatalf("background attempt status = %d, want the injected 429", got)
		}
		if got := pool.Waiting(); got != 0 {
			t.Fatalf("queued requests during the backoff = %d, want 0: no slot is held while waiting", got)
		}

		// A primary takes the whole budget and holds it.
		p1 := post("p:dev", "")
		synctest.Wait()
		if got := pool.InUse(); got != pool.Capacity() {
			t.Fatalf("local InUse with one primary admitted = %d, want %d", got, pool.Capacity())
		}

		// The backoff ends with the budget still full, so the retry queues
		// behind the primary rather than going upstream.
		time.Sleep(time.Second)
		synctest.Wait()
		if got := pool.Waiting(); got != 1 {
			t.Fatalf("queued requests after the background backoff = %d, want the retry", got)
		}
		if got := u.Stats().Accepted; got != 1 {
			t.Fatalf("upstream admissions after the backoff = %d, want only the primary's: the retry waits for capacity", got)
		}

		// A primary queued after the background retry must still go first.
		p2 := post("p:dev", "")
		synctest.Wait()
		if got := pool.Waiting(); got != 2 {
			t.Fatalf("queued requests = %d, want the background retry and the primary", got)
		}

		close(hold)
		for _, done := range []<-chan *httptest.ResponseRecorder{p1, p2, bg} {
			if rec := <-done; rec.Code != http.StatusOK {
				t.Errorf("client status = %d, want %d; body %q", rec.Code, http.StatusOK, rec.Body.String())
			}
		}

		var order []string
		for _, ev := range u.Events() {
			order = append(order, ev.Model)
		}
		want := []string{"bg:dev", "p:dev", "p:dev", "bg:dev"}
		if !slices.Equal(order, want) {
			t.Errorf("upstream request order = %v, want %v: the background retry must follow the primaries", order, want)
		}
		if got := u.Events()[len(want)-1].Status; got != http.StatusOK {
			t.Errorf("background retry status = %d, want %d", got, http.StatusOK)
		}
	})
}

// TestRetryAbsorbsALongOutage is the acceptance case of issue #32: an upstream
// that fails intermittently for tens of seconds, with a mix of capacity
// rejections and server errors, must not reach the client at all. The policy is
// the documented default one (10 attempts, 800 ms base, 30 s cap, 5 min budget),
// and jitter is pinned to zero so the wait is exactly the half-delay chain.
func TestRetryAbsorbsALongOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{
				{Status: http.StatusTooManyRequests},
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusTooManyRequests},
				{Status: http.StatusInternalServerError},
				{Status: http.StatusTooManyRequests},
				{Status: http.StatusBadGateway},
			},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry: Retry{
				Attempts:  10,
				BaseDelay: 800 * time.Millisecond,
				MaxDelay:  30 * time.Second,
				MaxTotal:  5 * time.Minute,
				Jitter:    func() float64 { return 0 },
			},
		})

		start := time.Now()
		rec := do(t, h, `{"model":"glm-5.3:dev"}`)
		took := time.Since(start)

		if rec.Code != http.StatusOK {
			t.Fatalf("client status = %d, want %d: the outage must be absorbed; body %q", rec.Code, http.StatusOK, rec.Body.String())
		}
		if got, want := len(u.Events()), 7; got != want {
			t.Errorf("upstream attempts = %d, want %d (six failures then the answer)", got, want)
		}
		// The jittered chain is 400ms + 800ms + 1.6s + 3.2s + 6.4s + 12.8s.
		const want = 25*time.Second + 200*time.Millisecond
		if took < want {
			t.Errorf("the absorbed outage lasted %v, want at least the %v backoff chain", took, want)
		}
		if took > 30*time.Second {
			t.Errorf("the absorbed outage lasted %v, want it inside the 30s backoff chain", took)
		}
	})
}

// TestRetryBudgetBoundsTheAbsorbWindow is the second acceptance case: a provider
// that never recovers must not keep the request for longer than retry.max_total,
// and the answer must carry the wait the client should use instead of slotgate
// retrying into the same outage.
func TestRetryBudgetBoundsTheAbsorbWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 30 * time.Second
		faults := make([]upstreamtest.Fault, 10)
		for i := range faults {
			faults[i] = upstreamtest.Fault{Status: http.StatusServiceUnavailable}
		}
		u := upstreamtest.New(t, upstreamtest.Options{Limit: 5, Chunks: 1, Faults: faults})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry: Retry{
				Attempts:  10,
				BaseDelay: 800 * time.Millisecond,
				MaxDelay:  30 * time.Second,
				MaxTotal:  budget,
				Jitter:    func() float64 { return 0 },
			},
		})

		start := time.Now()
		rec := do(t, h, `{"model":"glm-5.3:dev"}`)
		took := time.Since(start)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("client status = %d, want %d once the budget is spent", rec.Code, http.StatusServiceUnavailable)
		}
		if took > budget {
			t.Errorf("the request answered after %v, want it inside the %v absorb budget", took, budget)
		}
		// Six waits fit the budget (25.2s); the seventh, the capped 15s
		// backoff, does not fit the 4.8s that are left.
		if got, want := len(u.Events()), 7; got != want {
			t.Errorf("upstream attempts = %d, want %d: the budget stops the chain", got, want)
		}
		assertSlotgateFailure(t, rec, "slotgate_retry_budget_exhausted", 7)
		// The next wait would be the capped 30s backoff, halved by the
		// pinned jitter: 15s, which does not fit the 4.8s left.
		if got, want := rec.Header().Get("Retry-After"), "15"; got != want {
			t.Errorf("Retry-After on the budget answer = %q, want %q: the wait slotgate could not serve", got, want)
		}
	})
}

// TestRetryBudgetStopsBeforeAnUnservableRetryAfter keeps a provider-asked wait
// inside the budget instead of doubling it: a Retry-After longer than the whole
// absorb window is not slept, and it becomes the client's hint so the client's
// own retry follows the provider's cadence.
func TestRetryBudgetStopsBeforeAnUnservableRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests, RetryAfter: time.Minute}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry: Retry{
				Attempts:  10,
				BaseDelay: time.Millisecond,
				MaxDelay:  time.Second,
				MaxTotal:  30 * time.Second,
				Jitter:    func() float64 { return 0 },
			},
		})

		start := time.Now()
		rec := do(t, h, `{"model":"glm-5.3:dev"}`)
		took := time.Since(start)

		assertSlotgateFailure(t, rec, "slotgate_retry_budget_exhausted", 1)
		if got, want := rec.Header().Get("Retry-After"), "60"; got != want {
			t.Errorf("Retry-After on the answer = %q, want the provider's %q", got, want)
		}
		if took > time.Second {
			t.Errorf("the request answered after %v, want it immediate: a minute-long wait does not fit a 30s budget", took)
		}
	})
}

// TestNextWaitJittersRetryAfterUp pins the stampede rule for a provider-asked
// wait: the header is a floor, so the wait is never shortened, and jitter only
// spreads it upward. A longer backoff still wins.
func TestNextWaitJittersRetryAfterUp(t *testing.T) {
	tests := []struct {
		name  string
		retry Retry
		want  time.Duration
	}{
		{name: "no jitter honours the header exactly", retry: Retry{BaseDelay: time.Nanosecond, Jitter: func() float64 { return 0 }}, want: 10 * time.Second},
		{name: "half jitter adds a quarter", retry: Retry{BaseDelay: time.Nanosecond, Jitter: func() float64 { return 0.5 }}, want: 12*time.Second + 500*time.Millisecond},
		{name: "full jitter adds a half", retry: Retry{BaseDelay: time.Nanosecond, Jitter: func() float64 { return 0.999 }}, want: 10*time.Second + 4995*time.Millisecond},
		{name: "a longer backoff wins", retry: Retry{BaseDelay: 40 * time.Second, Jitter: func() float64 { return 0 }}, want: 20 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			aw := newAttemptWriter(httptest.NewRecorder())
			aw.Header().Set("Retry-After", "10")
			h := New(Options{Logger: slog.New(slog.DiscardHandler), Retry: tc.retry})
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			if got := h.nextWait(r, aw, 1); got != tc.want {
				t.Errorf("nextWait(attempt 1) with jitter %v = %v, want %v", tc.retry.jitter(), got, tc.want)
			}
		})
	}
}

// TestExhaustedFailureCarriesTheNextWaitHint pins the final-failure shape of
// issue #32: when the attempts run out the client still gets one well-formed
// error, now with the wait that would have preceded the next attempt, so
// OpenCode's own retry follows the provider cadence instead of retrying at once.
func TestExhaustedFailureCarriesTheNextWaitHint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusServiceUnavailable},
			},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			// Jitter 0 halves the delays: 2s before the second attempt, and 4s
			// is the wait the client is told about.
			Retry: Retry{Attempts: 2, BaseDelay: 4 * time.Second, Jitter: func() float64 { return 0 }},
		})

		rec := do(t, h, `{"model":"glm-5.3:dev"}`)

		assertSlotgateFailure(t, rec, "slotgate_retries_exhausted", 2)
		if got, want := rec.Header().Get("Retry-After"), "4"; got != want {
			t.Errorf("Retry-After on the exhausted answer = %q, want %q", got, want)
		}
	})
}

// TestDefaultRetryChainIsMinutes pins the arithmetic the README documents: the
// documented default policy spends 70.2 s of backoff at the jitter floor and
// 140.4 s at its ceiling, which is the absorb window a provider outage gets
// before the five minute budget is even consulted.
func TestDefaultRetryChainIsMinutes(t *testing.T) {
	policy := Retry{Attempts: 10, BaseDelay: 800 * time.Millisecond, MaxDelay: 30 * time.Second, MaxTotal: 5 * time.Minute}
	sum := func(f float64) time.Duration {
		policy.Jitter = func() float64 { return f }
		var total time.Duration
		for retry := 1; retry < policy.attempts(); retry++ {
			total += policy.delay(retry)
		}
		return total
	}
	if got, want := sum(0), 70*time.Second+200*time.Millisecond; got != want {
		t.Errorf("default backoff chain at the jitter floor = %v, want %v", got, want)
	}
	if got := sum(0.999); got < 140*time.Second || got > 140*time.Second+400*time.Millisecond {
		t.Errorf("default backoff chain at the jitter ceiling = %v, want about %v", got, 140*time.Second+400*time.Millisecond)
	}
	if got := sum(0); got > policy.MaxTotal {
		t.Errorf("default backoff chain = %v, want it inside the %v absorb budget", got, policy.MaxTotal)
	}
}

// TestRetryBudgetCoversTheReacquireWait closes the gap between the two parts of
// a retried request's wait: the backoff and the re-admission that follows it. The
// wait fits the budget, but the slot only comes free long after it, so the
// request must answer when the window is spent instead of issuing another attempt.
//
// What the budget does not bound is the re-admission itself: as the exact answer
// time below shows, the client waits for the slot and answers past the budget. The
// guarantee is that no attempt starts past it, and that the slot comes back unused
// rather than being spent on an attempt the window no longer covers.
func TestRetryBudgetCoversTheReacquireWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 10 * time.Second
		logger, logs := captureLogger()
		// Capacity for one request is held by the test, so the retry queues for
		// the slot until the hold below is released.
		reacquireHold := make(chan struct{})
		admitter := &fakeAdmitter{reacquireHold: reacquireHold}
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{
				{Status: http.StatusServiceUnavailable},
				{Status: http.StatusServiceUnavailable},
			},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:    proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:   logger,
			Admitter: admitter,
			Budget:   recordingBudget{capacity: 10, inUse: 0},
			Resolve:  modelWeight("glm-5.3:dev", 2),
			// Jitter 0 halves the 2s base delay to a 1s backoff, which fits the
			// budget easily; the re-acquire is what overspends it.
			Retry: Retry{Attempts: 3, BaseDelay: 2 * time.Second, MaxTotal: budget, Jitter: func() float64 { return 0 }},
		})

		type response struct {
			rec  *httptest.ResponseRecorder
			took time.Duration
		}
		done := make(chan response, 1)
		start := time.Now()
		go func() {
			rec := do(t, h, `{"model":"glm-5.3:dev"}`)
			done <- response{rec: rec, took: time.Since(start)}
		}()

		// The first attempt fails.
		synctest.Wait()
		if n := len(u.Events()); n != 1 {
			t.Fatalf("upstream attempts before the backoff = %d, want 1", n)
		}

		// The 1s backoff elapses and the retry queues for the slot, which the
		// hold keeps from it.
		time.Sleep(time.Second)
		synctest.Wait()
		if got := len(admitter.admitted()); got != 2 {
			t.Fatalf("admissions after the backoff = %d, want the first attempt and the retry's slot request", got)
		}
		if n := len(u.Events()); n != 1 {
			t.Fatalf("upstream attempts while the retry waits for capacity = %d, want 1", n)
		}

		// The slot frees far past the budget, so the retry must not be issued.
		time.Sleep(budget + time.Second)
		synctest.Wait()
		if n := len(u.Events()); n != 1 {
			t.Fatalf("upstream attempts while the retry waits for capacity = %d, want 1", n)
		}
		close(reacquireHold)

		got := <-done
		if n := len(u.Events()); n != 1 {
			t.Errorf("upstream attempts = %d, want 1: no attempt may start once the window is spent", n)
		}
		// The wait is the 1s backoff plus the 11s the slot stayed busy, and not
		// a moment more: the answer lands at the re-acquire, not after another
		// attempt. It is therefore past the 10s budget, which does not bound
		// this wait. The fake clock makes that exact.
		if want := time.Second + budget + time.Second; got.took != want {
			t.Errorf("the request answered after %v, want %v: the slot is waited for and the spent budget ends the request at the re-acquire", got.took, want)
		}
		assertSlotgateFailure(t, got.rec, "slotgate_retry_budget_exhausted", 1)
		if hint := got.rec.Header().Get("Retry-After"); hint != "" {
			t.Errorf("Retry-After on the re-acquire answer = %q, want none: the backoff is not a wait the client can act on", hint)
		}
		if got := admitter.released.Load(); got != 2 {
			t.Errorf("releases = %d, want 2: the failed attempt's slot and the re-acquired one must both come back", got)
		}
		if !strings.Contains(logs.String(), "retry budget exhausted") {
			t.Errorf("no budget-exhausted line:\n%s", logs.String())
		}
	})
}

// hugeRetryAfter is the value a misbehaving upstream sends to pin a request for a
// day: it must never reach the client unclamped, and never at all on an answer
// that carries no hint of its own.
const hugeRetryAfter = 24 * time.Hour

// TestReacquireBudgetAnswerDropsTheProviderRetryAfter covers the leak on the
// re-acquire budget path: the attempt was held with the provider's raw
// Retry-After, the header map is copied onto slotgate's own answer, and this path
// passes no hint. The client must not receive the provider's `86400` from
// slotgate after the window it did honour was clamped to ten minutes.
func TestReacquireBudgetAnswerDropsTheProviderRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The clamped wait (ten minutes, jitter pinned to zero) fits the eleven
		// minute budget, so the retry is made and the re-acquire is what
		// overspends the window.
		const budget = 11 * time.Minute
		reacquireHold := make(chan struct{})
		admitter := &fakeAdmitter{reacquireHold: reacquireHold}
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{
				{Status: http.StatusServiceUnavailable, RetryAfter: hugeRetryAfter},
				{Status: http.StatusServiceUnavailable},
			},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:    proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger:   slog.New(slog.DiscardHandler),
			Admitter: admitter,
			Resolve:  modelWeight("glm-5.3:dev", 2),
			Retry:    Retry{Attempts: 3, BaseDelay: time.Millisecond, MaxTotal: budget, Jitter: func() float64 { return 0 }},
		})

		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- do(t, h, `{"model":"glm-5.3:dev"}`) }()

		// The honoured wait is the clamped ten minutes, not the day asked for.
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if got := len(admitter.admitted()); got != 2 {
			t.Fatalf("admissions after the honoured wait = %d, want the first attempt and the retry's slot request", got)
		}

		// The slot frees only after the budget is spent.
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		close(reacquireHold)

		rec := <-done
		assertSlotgateFailure(t, rec, "slotgate_retry_budget_exhausted", 1)
		if got := rec.Header().Get("Retry-After"); got != "" {
			t.Errorf("Retry-After on the re-acquire budget answer = %q, want none: the provider's raw value must not survive the clamped, unhinted answer", got)
		}
		if n := len(u.Events()); n != 1 {
			t.Errorf("upstream attempts = %d, want 1", n)
		}
	})
}

// TestAbandonedAnswerDropsTheProviderRetryAfter is the same rule on the other
// unhinted path: a client that leaves during the honoured wait gets
// slotgate_retry_abandoned, and that answer must not carry the provider's raw
// Retry-After either.
func TestAbandonedAnswerDropsTheProviderRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:  5,
			Chunks: 1,
			Faults: []upstreamtest.Fault{{Status: http.StatusServiceUnavailable, RetryAfter: hugeRetryAfter}},
		})
		base, err := url.Parse(u.URL())
		if err != nil {
			t.Fatalf("parse upstream URL: %v", err)
		}
		h := New(Options{
			Proxy:  proxy.New(proxy.Config{Upstream: base, Transport: u.Client().Transport}),
			Logger: slog.New(slog.DiscardHandler),
			Retry:  Retry{Attempts: 3, BaseDelay: time.Millisecond, Jitter: func() float64 { return 0 }},
		})

		ctx, cancel := context.WithCancel(context.Background())
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.3:dev"}`))
		req = req.WithContext(ctx)
		rec := httptest.NewRecorder()

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.ServeHTTP(rec, req)
		}()
		// The attempt fails and the honoured wait starts; the client leaves
		// during it.
		synctest.Wait()
		cancel()
		wg.Wait()

		assertSlotgateFailure(t, rec, "slotgate_retry_abandoned", 1)
		if got := rec.Header().Get("Retry-After"); got != "" {
			t.Errorf("Retry-After on the abandoned answer = %q, want none: the provider's raw value must not survive", got)
		}
	})
}
