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

// TestRetryAbsorbsOversized429Body pins what happens to a 429 body past the
// retry bound: only the prefix is held, so the attempt is retried like any other
// unparseable 429 instead of being replayed short against a full Content-Length.
func TestRetryAbsorbsOversized429Body(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		huge := `{"error":{"code":"tokens_per_minute_exceeded","message":"` +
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
			t.Fatalf("client status = %d, want %d: the oversized 429 is retried", rec.Code, http.StatusOK)
		}
		if n := len(u.Events()); n != 2 {
			t.Errorf("upstream attempts = %d, want 2", n)
		}
	})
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
		{name: "truncated body", status: http.StatusTooManyRequests, body: `{"error":{"code":"spend_limit_exceeded"}}`, truncated: true, want: true},
		{name: "body without code", status: http.StatusTooManyRequests, body: `{"error":{"limit":5,"slots_requested":2,"slots_in_use":5}}`, want: true},
		{name: "server error is always retried", status: http.StatusServiceUnavailable, body: "down", want: true},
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
	return copy(p, "data: partial\n\n"), nil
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
		if got := rec.Body.String(); got != "data: partial\n\n" {
			t.Errorf("client body = %q, want the streamed prefix verbatim", got)
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream attempts = %d, want 1: a streamed response must not be retried", got)
		}
	})
}

// TestAttemptWriterStopsBeingRetryable pins the writer's own rule: the first
// body byte commits the attempt.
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

// TestCalibrationWarnsWhenProviderDisagrees pins the calibration warning: a 429
// whose numbers disagree with the local budget is logged as a WARNING, and the
// /slots counters still move.
func TestCalibrationWarnsWhenProviderDisagrees(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, logs := captureLogger()
		// Local view: capacity 2.5 slots, 0 in use (both scaled by 2 in the
		// pool, so a budget of 5 reads as 2.5 provider slots).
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
		if got := cal.Absorbed429(); got != 1 {
			t.Errorf("Absorbed429 = %d, want 1", got)
		}
		if got := cal.ProviderSlotsInUse(); got != 0 {
			t.Errorf("ProviderSlotsInUse = %d, want 0: the slot-free 429 reported none in use", got)
		}
		if !strings.Contains(logs.String(), "level=WARN") {
			t.Errorf("no calibration WARNING logged:\n%s", logs.String())
		}
		if !strings.Contains(logs.String(), "provider_limit=2") {
			t.Errorf("calibration warning has no provider numbers:\n%s", logs.String())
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
