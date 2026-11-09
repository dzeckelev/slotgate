package gate

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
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

// TestPanicAfterContinueAnswersBadGateway covers the Expect: 100-continue path:
// the admission step answers the upload on the raw writer before the recorder
// exists. The 1xx is informational, so the panic must still be answered with a
// final 502, and the slot must come back.
func TestPanicAfterContinueAnswersBadGateway(t *testing.T) {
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
	if got := <-done; got != nil {
		t.Errorf("panic after answering the 100-continue offer = %v, want it recovered and answered with 502", got)
	}
	// httptest.ResponseRecorder keeps the first status it is given, so the
	// recorded code stays the 100 acceptUpload wrote; the 502 the recovery adds
	// is what the real-connection test below reads off the wire.
	if got, want := rec.Code, http.StatusContinue; got != want {
		t.Errorf("recorded status after the panic = %d, want the %d written first", got, want)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after a panic on the 100-continue path = %d, want 0", got)
	}
}

// TestContinueClientSeesContinueThenBadGateway is the same scenario over a real
// connection: the client offers Expect: 100-continue, the server answers the
// offer, the proxy panics, and the client still receives the final 502. A 1xx is
// informational, so it does not commit the response.
func TestContinueClientSeesContinueThenBadGateway(t *testing.T) {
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
	front := httptest.NewServer(h)
	defer front.Close()

	conn, err := net.Dial("tcp", front.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial %s: %v", front.Listener.Addr(), err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("set connection deadline: %v", err)
	}

	body := `{"model":"glm-5.3:dev"}`
	req := &http.Request{Method: http.MethodPost}
	if _, err := fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: %s\r\n"+
		"Content-Type: application/json\r\nContent-Length: %d\r\nExpect: 100-continue\r\n\r\n",
		front.Listener.Addr().String(), len(body)); err != nil {
		t.Fatalf("write request headers: %v", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		t.Fatalf("read informational response: %v", err)
	}
	if got, want := resp.StatusCode, http.StatusContinue; got != want {
		t.Fatalf("first response status = %d, want %d", got, want)
	}
	resp.Body.Close()

	if _, err := io.WriteString(conn, body); err != nil {
		t.Fatalf("write body: %v", err)
	}
	resp, err = http.ReadResponse(br, req)
	if err != nil {
		t.Fatalf("read final response: %v", err)
	}
	resp.Body.Close()
	if got, want := resp.StatusCode, http.StatusBadGateway; got != want {
		t.Errorf("final response status after a proxy panic = %d, want %d", got, want)
	}
	if got := pool.InUse(); got != 0 {
		t.Errorf("InUse after the 100-continue panic = %d, want 0", got)
	}
}
