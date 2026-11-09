package gate

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"slotgate/internal/limiter"
	"slotgate/internal/proxy"
	"slotgate/internal/upstreamtest"
)

// TestClientDisconnectMidStreamReleasesSlot is the issue's cancellation
// criterion, end to end: a real client reads the first SSE chunk of a long
// stream and goes away, and within one second the slot is back in the pool, the
// upstream request context is cancelled and the provider's ledger is clear. The
// proxy, the front server, the client and the provider double are all real; the
// double's chunk delay is an hour, so nothing here is timing-dependent.
func TestClientDisconnectMidStreamReleasesSlot(t *testing.T) {
	up := upstreamtest.New(t, upstreamtest.Options{
		Limit:      10,
		Weights:    map[string]float64{"glm-5.3:dev": 2},
		Chunks:     1 << 20, // an SSE stream that would run for a very long time
		ChunkDelay: time.Hour,
	})
	// The double's own server is in-memory; the proxy dials a real address, so
	// the same handler is served over TCP here.
	provider := httptest.NewServer(up.Handler())
	defer provider.Close()
	base, err := url.Parse(provider.URL + "/v1")
	if err != nil {
		t.Fatalf("parse upstream URL %q: %v", provider.URL, err)
	}
	pool, err := limiter.NewPool(10)
	if err != nil {
		t.Fatalf("limiter.NewPool(10) = %v, want no error", err)
	}
	bucket, err := limiter.New(20, 8)
	if err != nil {
		t.Fatalf("limiter.New(20, 8) = %v, want no error", err)
	}
	h := New(Options{
		Proxy:    proxy.New(proxy.Config{Upstream: base}),
		Admitter: limiter.NewGate(bucket, pool),
		Budget:   pool,
		Resolve:  modelWeight("glm-5.3:dev", 4),
		HoldWarn: -1,
	})
	front := httptest.NewServer(h)
	defer front.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, front.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.3:dev","stream":true}`))
	if err != nil {
		t.Fatalf("build client request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("send request: %v", err)
	}
	buf := make([]byte, len("event: content_block_delta\n"))
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatalf("read first SSE bytes: %v", err)
	}
	if got, want := pool.InUse(), int64(4); got != want {
		t.Fatalf("InUse while the stream is open = %d, want %d", got, want)
	}

	// The client goes away mid-stream.
	cancel()
	resp.Body.Close()

	// The acceptance criterion is elapsed time, so this waits on the real
	// clock: /slots must be back to its expected value within one second.
	waitWithin(t, time.Second, func() bool { return pool.InUse() == 0 },
		"slot release after the client disconnect")
	waitWithin(t, time.Second, func() bool { return up.Stats().InUse == 0 },
		"upstream ledger release after the client disconnect")
	if got := up.Stats().Cancelled; got == 0 {
		t.Errorf("upstream cancelled requests after the disconnect = %d, want at least 1; the provider must see the cancellation", got)
	}

	// /slots agrees: the expected value is back.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slots", nil))
	var got Slots
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("GET /slots body %q is not JSON: %v", rec.Body.String(), err)
	}
	if got.InUse != 0 || got.Queued != 0 || len(got.Models) != 0 {
		t.Errorf("GET /slots after the disconnect = in_use %d, queued %d, models %v; want 0, 0, none",
			got.InUse, got.Queued, got.Models)
	}

	// The whole budget is available again, which is what "no leak" means.
	if err := pool.Acquire(context.Background(), pool.Capacity()); err != nil {
		t.Fatalf("Acquire the whole budget after the disconnect: %v", err)
	}
	pool.Release(pool.Capacity())
}

// TestUpstreamEOFFinishesAndReleases covers the clean path of the leak audit:
// the stream ends, the slot comes back and the upstream saw no cancellation.
func TestUpstreamEOFFinishesAndReleases(t *testing.T) {
	up := upstreamtest.New(t, upstreamtest.Options{
		Limit:   10,
		Weights: map[string]float64{"glm-5.3:dev": 2},
		Chunks:  3,
	})
	provider := httptest.NewServer(up.Handler())
	defer provider.Close()
	base, err := url.Parse(provider.URL + "/v1")
	if err != nil {
		t.Fatalf("parse upstream URL %q: %v", provider.URL, err)
	}
	pool, err := limiter.NewPool(10)
	if err != nil {
		t.Fatalf("limiter.NewPool(10) = %v, want no error", err)
	}
	h := New(Options{
		Proxy:    proxy.New(proxy.Config{Upstream: base}),
		Admitter: limiter.NewGate(bucketFor(t), pool),
		Budget:   pool,
		Resolve:  modelWeight("glm-5.3:dev", 4),
		HoldWarn: -1,
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.3:dev","stream":true}`)))
	if got, want := strings.Count(rec.Body.String(), "event: content_block_delta"), 3; got != want {
		t.Errorf("chunks streamed through the gate = %d, want %d", got, want)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after the stream ended = %d, want 0", got)
	}
	if got := up.Stats().Cancelled; got != 0 {
		t.Errorf("upstream cancelled requests after a complete stream = %d, want 0", got)
	}
}

// TestUpstreamDialFailureReleases covers the error path: the upstream is gone, so
// the proxy answers 502 and the slot still comes back.
func TestUpstreamDialFailureReleases(t *testing.T) {
	// A closed listener makes the dial fail.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	base, err := url.Parse("http://" + addr + "/v1")
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}
	pool, err := limiter.NewPool(10)
	if err != nil {
		t.Fatalf("limiter.NewPool(10) = %v, want no error", err)
	}
	h := New(Options{
		Proxy:    proxy.New(proxy.Config{Upstream: base, Logger: slog.New(slog.DiscardHandler)}),
		Admitter: limiter.NewGate(bucketFor(t), pool),
		Budget:   pool,
		Resolve:  modelWeight("glm-5.3:dev", 4),
		HoldWarn: -1,
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.3:dev"}`)))

	if got, want := rec.Code, http.StatusBadGateway; got != want {
		t.Errorf("status when the upstream is unreachable = %d, want %d", got, want)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after a dial failure = %d, want 0", got)
	}
}

// bucketFor returns a start bucket that never limits the test, so the slot
// accounting is what the assertion sees.
func bucketFor(t *testing.T) *limiter.Bucket {
	t.Helper()
	bucket, err := limiter.New(20, 8)
	if err != nil {
		t.Fatalf("limiter.New(20, 8) = %v, want no error", err)
	}
	return bucket
}

// TestUpstreamStreamAbortReleasesSlot covers an upstream that dies mid-stream:
// the reverse proxy turns the truncated stream into an aborted connection, and the
// slot must still come back.
func TestUpstreamStreamAbortReleasesSlot(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: one\n\n")
		_ = http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler)
	}))
	defer provider.Close()
	base, err := url.Parse(provider.URL + "/v1")
	if err != nil {
		t.Fatalf("parse upstream URL %q: %v", provider.URL, err)
	}
	pool, err := limiter.NewPool(10)
	if err != nil {
		t.Fatalf("limiter.NewPool(10) = %v, want no error", err)
	}
	h := New(Options{
		Proxy:    proxy.New(proxy.Config{Upstream: base, Logger: slog.New(slog.DiscardHandler)}),
		Admitter: limiter.NewGate(bucketFor(t), pool),
		Budget:   pool,
		Resolve:  modelWeight("glm-5.3:dev", 4),
		HoldWarn: -1,
	})

	rec := httptest.NewRecorder()
	done := make(chan any, 1)
	go func() {
		// The proxy turns a truncated upstream stream into either a returned
		// handler or an abort panic; both are a finished request.
		defer func() { done <- recover() }()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"glm-5.3:dev","stream":true}`)))
	}()
	if got := <-done; got != nil && got != http.ErrAbortHandler {
		t.Errorf("panic after an upstream stream abort = %v, want nil or http.ErrAbortHandler", got)
	}
	if got := rec.Body.String(); !strings.Contains(got, "data: one") {
		t.Errorf("client body after an upstream stream abort = %q, want the chunk that arrived", got)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after an upstream stream abort = %d, want 0", got)
	}
}

// TestPanicInProxyReleasesSlot is the issue's defensive-release criterion: a
// panic in the proxy path answers 502 and still gives the capacity back, so a bug
// upstream of the client cannot leak a slot.
func TestPanicInProxyReleasesSlot(t *testing.T) {
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4): %v", err)
	}
	bucket, err := limiter.New(20, 8)
	if err != nil {
		t.Fatalf("limiter.New(20, 8): %v", err)
	}
	var logs syncBuffer
	h := New(Options{
		Proxy: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			panic("proxy bug")
		}),
		Logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
		Admitter: limiter.NewGate(bucket, pool),
		Resolve:  modelWeight("glm-5.3:dev", 4),
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if got, want := rec.Code, http.StatusBadGateway; got != want {
		t.Errorf("status after a proxy panic = %d, want %d", got, want)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after a proxy panic = %d, want 0", got)
	}
	if got := h.hold.active(); got != 0 {
		t.Errorf("held watches after a proxy panic = %d, want 0", got)
	}
	if out := logs.String(); !strings.Contains(out, "panic in proxy") || !strings.Contains(out, "proxy bug") {
		t.Errorf("log after a proxy panic = %q, want the panic line with its value", out)
	}
	// The whole budget must be usable again.
	if err := pool.Acquire(context.Background(), pool.Capacity()); err != nil {
		t.Fatalf("Acquire the whole budget after a panic = %v, want no error", err)
	}
	pool.Release(pool.Capacity())
}

// TestPanicAfterResponseStartedKeepsHeaders proves the recovery does not rewrite
// a response the client already received, and still releases.
func TestPanicAfterResponseStartedKeepsHeaders(t *testing.T) {
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4): %v", err)
	}
	bucket, err := limiter.New(20, 8)
	if err != nil {
		t.Fatalf("limiter.New(20, 8) = %v, want no error", err)
	}
	h := New(Options{
		Proxy: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			panic("mid-stream")
		}),
		Logger:   slog.New(slog.DiscardHandler),
		Admitter: limiter.NewGate(bucket, pool),
		Resolve:  modelWeight("glm-5.3:dev", 4),
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if got, want := rec.Code, http.StatusOK; got != want {
		t.Errorf("status after a mid-response panic = %d, want the %d already sent", got, want)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after a mid-response panic = %d, want 0", got)
	}
}

// waitWithin waits until cond holds or fails the test after d. It exists for the
// acceptance criteria that are stated as elapsed time on the real clock; checks
// that can be exact run in a synctest bubble instead.
func waitWithin(t *testing.T, d time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen within %v", what, d)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestAbortHandlerPanicStillReleases keeps the one deliberate panic path: the
// reverse proxy aborts with http.ErrAbortHandler when the client is gone, and the
// slot must still come back while the panic keeps propagating.
func TestAbortHandlerPanicStillReleases(t *testing.T) {
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4): %v", err)
	}
	bucket, err := limiter.New(20, 8)
	if err != nil {
		t.Fatalf("limiter.New(20, 8) = %v, want no error", err)
	}
	h := New(Options{
		Proxy:    http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) }),
		Logger:   slog.New(slog.DiscardHandler),
		Admitter: limiter.NewGate(bucket, pool),
		Resolve:  modelWeight("glm-5.3:dev", 4),
	})

	defer func() {
		if p := recover(); p != http.ErrAbortHandler {
			t.Errorf("recovered panic = %v, want http.ErrAbortHandler re-raised", p)
		}
		if got := pool.InUse(); got != 0 {
			t.Errorf("InUse after http.ErrAbortHandler = %d, want 0", got)
		}
	}()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
}

// TestPanicAfterContinueIsReRaised covers the Expect: 100-continue path: the
// admission step answers the upload on the raw writer before the recorder
// exists, so a panic afterwards must be re-raised rather than answered with a
// 502 net/http would drop as superfluous. The client must never be left without
// a final status, and the slot must still come back.
func TestPanicAfterContinueIsReRaised(t *testing.T) {
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4) = %v, want no error", err)
	}
	h := New(Options{
		Proxy:    http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic("proxy bug") }),
		Logger:   slog.New(slog.DiscardHandler),
		Admitter: limiter.NewGate(bucketFor(t), pool),
		Resolve:  modelWeight("glm-5.3:dev", 4),
		HoldWarn: -1,
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.3:dev"}`))
	req.Header.Set("Expect", "100-continue")
	rec := httptest.NewRecorder()

	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		h.ServeHTTP(rec, req)
	}()
	if got := <-done; got == nil {
		t.Errorf("recovered panic after a 100 was already sent = nil, want the panic re-raised so net/http aborts the connection")
	}
	if got, want := rec.Code, http.StatusContinue; got != want {
		t.Errorf("recorded status after the panic = %d, want the %d already sent, with no final status appended", got, want)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after a panic on the 100-continue path = %d, want 0", got)
	}
}

// TestContinueClientSeesAbortNotAStatus is the same scenario over a real
// connection: the client offers Expect: 100-continue, the proxy panics, and the
// client must see the connection abort rather than a status net/http would drop
// as superfluous. A client left waiting for a final response is the bug this
// guards against.
func TestContinueClientSeesAbortNotAStatus(t *testing.T) {
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4) = %v, want no error", err)
	}
	h := New(Options{
		Proxy:    http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic("proxy bug") }),
		Logger:   slog.New(slog.DiscardHandler),
		Admitter: limiter.NewGate(bucketFor(t), pool),
		Resolve:  modelWeight("glm-5.3:dev", 4),
		HoldWarn: -1,
	})
	front := httptest.NewUnstartedServer(h)
	// The server would print the re-raised panic's stack; the request log
	// already carries it at ERROR, so the test output stays quiet.
	front.Config.ErrorLog = log.New(io.Discard, "", 0)
	front.Start()
	defer front.Close()

	req, err := http.NewRequest(http.MethodPost, front.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.3:dev"}`))
	if err != nil {
		t.Fatalf("build client request: %v", err)
	}
	// net/http sends the Expect offer and waits for the 100 before uploading.
	req.Header.Set("Expect", "100-continue")

	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		resp.Body.Close()
		t.Fatalf("response after a proxy panic on the 100-continue path = %d, want a connection abort", resp.StatusCode)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after the aborted 100-continue request = %d, want 0", got)
	}
}

// TestAcceptUploadReportsContinue pins the flag the panic path depends on.
func TestAcceptUploadReportsContinue(t *testing.T) {
	h := New(Options{Proxy: okProxy(new(atomic.Int64))})
	tests := []struct {
		name   string
		expect string
		want   bool
	}{
		{name: "offered", expect: "100-continue", want: true},
		{name: "offered with spacing and case", expect: " 100-Continue ", want: true},
		{name: "not offered", expect: "", want: false},
		{name: "unrelated", expect: "something-else", want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"))
			if tc.expect != "" {
				req.Header.Set("Expect", tc.expect)
			}
			rec := httptest.NewRecorder()
			if got := h.acceptUpload(rec, req); got != tc.want {
				t.Errorf("acceptUpload(Expect: %q) = %t, want %t", tc.expect, got, tc.want)
			}
			if tc.want && rec.Code != http.StatusContinue {
				t.Errorf("status after acceptUpload = %d, want %d", rec.Code, http.StatusContinue)
			}
		})
	}
}
