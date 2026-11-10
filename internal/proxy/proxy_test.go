package proxy

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// authority is a secret-looking value used to prove logs never carry header
// values.
const authority = "Bearer sk-slotgate-test-2f8a1c"

// upstreamStarted starts an HTTP server whose handler serves raw HTTP/1.1 on
// the connection, so every test controls headers and chunk boundaries exactly.
func upstreamStarted(t *testing.T, handler func(conn net.Conn)) *url.URL {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		handler(conn)
	}()
	t.Cleanup(func() {
		ln.Close()
		<-done
	})
	u, err := url.Parse("http://" + ln.Addr().String() + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	return u
}

// recorded is one request as the upstream saw it.
type recorded struct {
	RequestURI string
	Method     string
	Header     http.Header
	Body       string
}

// recordingUpstream starts a standard HTTP upstream that records the request
// and then writes status and body.
func recordingUpstream(t *testing.T, status int, body string) (*httptest.Server, *recorded) {
	t.Helper()
	var rec recorded
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("upstream read body: %v", err)
		}
		rec = recorded{RequestURI: r.RequestURI, Method: r.Method, Header: r.Header.Clone(), Body: string(b)}
		w.WriteHeader(status)
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, &rec
}

// syncBuffer is a race-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// newProxy builds the handler under test in front of upstream.
func newProxy(t *testing.T, upstream *url.URL, logs io.Writer) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(New(Config{
		Upstream: upstream,
		Logger:   slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestPassThroughForwarding(t *testing.T) {
	upstream, rec := recordingUpstream(t, http.StatusOK, `{"data":[]}`)
	base, err := url.Parse(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	logs := new(syncBuffer)
	front := newProxy(t, base, logs)

	body := `{"model":"glm-5.3:dev","stream":true}`
	req, err := http.NewRequest(http.MethodPost, front.URL+"/v1/chat/completions?alt=sse&trace=abc%20def", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", authority)
	req.Header.Set("X-Custom-Kind", "compaction")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	if string(got) != `{"data":[]}` {
		t.Errorf("response body = %q, want %q", got, `{"data":[]}`)
	}
	if rec.Method != http.MethodPost {
		t.Errorf("upstream method = %q, want %q", rec.Method, http.MethodPost)
	}
	if rec.RequestURI != "/v1/chat/completions?alt=sse&trace=abc%20def" {
		t.Errorf("upstream request URI = %q, want %q", rec.RequestURI, "/v1/chat/completions?alt=sse&trace=abc%20def")
	}
	if rec.Header.Get("Authorization") != authority {
		t.Errorf("upstream Authorization = %q, want the client's value forwarded verbatim", rec.Header.Get("Authorization"))
	}
	if got := rec.Header.Get("X-Custom-Kind"); got != "compaction" {
		t.Errorf("upstream X-Custom-Kind = %q, want %q", got, "compaction")
	}
	if rec.Body != body {
		t.Errorf("upstream body = %q, want %q", rec.Body, body)
	}
	if strings.Contains(logs.String(), authority) || strings.Contains(logs.String(), "sk-slotgate-test") {
		t.Errorf("logs contain the Authorization value:\n%s", logs.String())
	}
}

func TestPathPrefixIsNotDuplicated(t *testing.T) {
	tests := []struct {
		upstreamPath string
		requestPath  string
		want         string
	}{
		{upstreamPath: "/v1", requestPath: "/v1/models", want: "/v1/models"},
		{upstreamPath: "/v1/", requestPath: "/v1/chat/completions", want: "/v1/chat/completions"},
		{upstreamPath: "/api/v1", requestPath: "/v1/messages", want: "/api/v1/v1/messages"},
		{upstreamPath: "", requestPath: "/v1/responses", want: "/v1/responses"},
		{upstreamPath: "/v1", requestPath: "/v1", want: "/v1"},
	}
	for _, tc := range tests {
		t.Run(tc.upstreamPath+tc.requestPath, func(t *testing.T) {
			if got := mapPath(tc.upstreamPath, tc.requestPath); got != tc.want {
				t.Errorf("mapPath(%q, %q) = %q, want %q", tc.upstreamPath, tc.requestPath, got, tc.want)
			}
		})
	}
}

func TestSSEChunksArriveBeforeEOF(t *testing.T) {
	second := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(second) }) }
	// Unblock the upstream even when the test fails before its own release, so
	// cleanup cannot wait on a handler nobody will unblock.
	t.Cleanup(release)
	upstream := upstreamStarted(t, func(conn net.Conn) {
		br := bufio.NewReader(conn)
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		req.Body.Close()
		io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
		// First chunk with headers together: everything later is chunk framing.
		io.WriteString(conn, chunk("data: {\"delta\":\"tok-one\"}\n\n"))
		<-second
		io.WriteString(conn, chunk("data: {\"delta\":\"tok-two\"}\n\n"))
		io.WriteString(conn, "0\r\n\r\n")
	})
	front := newProxy(t, upstream, io.Discard)

	resp, err := http.Get(front.URL + "/v1/chat/completions")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	first := make(chan []byte, 1)
	go func() {
		buf := make([]byte, len("data: {\"delta\":\"tok-one\"}\n\n"))
		_, _ = io.ReadFull(resp.Body, buf)
		first <- buf
	}()

	select {
	case got := <-first:
		if want := "data: {\"delta\":\"tok-one\"}\n\n"; string(got) != want {
			t.Errorf("first SSE bytes = %q, want %q", got, want)
		}
	case <-time.After(5 * time.Second):
		// The upstream is still holding the connection open, so reaching EOF
		// cannot be what delivered the first chunk.
		t.Fatal("first SSE chunk not delivered before end of stream: proxy buffered the response")
	}
	release()

	rest, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if want := "data: {\"delta\":\"tok-two\"}\n\n"; string(rest) != want {
		t.Errorf("remaining SSE bytes = %q, want %q", rest, want)
	}
}

func TestSSEBytesAreIdentical(t *testing.T) {
	const stream = "data: {\"choices\":[{\"delta\":{\"content\":\"héllo\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\" wörld\"}}]}\n\n" +
		"data: [DONE]\n\n"
	upstream := upstreamStarted(t, func(conn net.Conn) {
		br := bufio.NewReader(conn)
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		req.Body.Close()
		io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
		// Odd chunk boundaries split multi-byte runes and JSON lines.
		for _, piece := range []string{stream[0:7], stream[7:61], stream[61:]} {
			io.WriteString(conn, chunk(piece))
		}
		io.WriteString(conn, "0\r\n\r\n")
	})
	front := newProxy(t, upstream, io.Discard)

	resp, err := http.Get(front.URL + "/v1/chat/completions")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != stream {
		t.Errorf("proxied SSE = %q, want %q", got, stream)
	}
}

// chunk wraps payload in one HTTP/1.1 chunk.
func chunk(payload string) string {
	return strconv.FormatInt(int64(len(payload)), 16) + "\r\n" + payload + "\r\n"
}

func TestHopByHopHeadersStripped(t *testing.T) {
	upstream, rec := recordingUpstream(t, http.StatusOK, "ok")
	base, err := url.Parse(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	front := newProxy(t, base, io.Discard)

	// A raw request avoids the go client adding its own framing headers, so
	// every header asserted below is one this test put on the wire.
	conn, err := net.Dial("tcp", strings.TrimPrefix(front.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	io.WriteString(conn, "POST /v1/chat/completions HTTP/1.1\r\n"+
		"Host: slotgate.test\r\n"+
		"Content-Length: 2\r\n"+
		"Connection: keep-alive, X-Drop-Me\r\n"+
		"X-Drop-Me: 1\r\n"+
		"Keep-Alive: timeout=5\r\n"+
		"Proxy-Connection: keep-alive\r\n"+
		"Upgrade: websocket\r\n"+
		"TE: trailers\r\n"+
		"Trailer: X-Trailer\r\n"+
		"Proxy-Authorization: Basic Zm9vOmJhcg==\r\n"+
		"X-Keep-Me: 1\r\n"+
		"\r\n"+
		"{}")
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	for _, h := range []string{"Connection", "X-Drop-Me", "Keep-Alive", "Proxy-Connection", "Upgrade", "TE", "Trailer", "Proxy-Authorization"} {
		if got := rec.Header.Values(h); len(got) != 0 {
			t.Errorf("upstream header %q = %v, want stripped", h, got)
		}
	}
	if got := rec.Header.Get("X-Keep-Me"); got != "1" {
		t.Errorf("upstream X-Keep-Me = %q, want %q", got, "1")
	}
	// Transfer-Encoding is framing, never a header value the upstream handler
	// can see.
	if got := rec.Header.Values("Transfer-Encoding"); len(got) != 0 {
		t.Errorf("upstream Transfer-Encoding = %v, want absent", got)
	}
}

func TestResponseHopByHopHeadersStripped(t *testing.T) {
	upstream := upstreamStarted(t, func(conn net.Conn) {
		br := bufio.NewReader(conn)
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		req.Body.Close()
		io.WriteString(conn, "HTTP/1.1 200 OK\r\n"+
			"Content-Type: application/json\r\n"+
			"Content-Length: 2\r\n"+
			"Connection: keep-alive, X-Drop-Me\r\n"+
			"X-Drop-Me: 1\r\n"+
			"Keep-Alive: timeout=5\r\n"+
			"Proxy-Authenticate: Basic\r\n"+
			"X-Keep-Me: 1\r\n"+
			"\r\n"+
			"{}")
	})
	front := newProxy(t, upstream, io.Discard)

	resp, err := http.Get(front.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	for _, h := range []string{"Connection", "X-Drop-Me", "Keep-Alive", "Proxy-Authenticate"} {
		if got := resp.Header.Values(h); len(got) != 0 {
			t.Errorf("client response header %q = %v, want stripped", h, got)
		}
	}
	if got := resp.Header.Get("X-Keep-Me"); got != "1" {
		t.Errorf("client response X-Keep-Me = %q, want %q", got, "1")
	}
}

func TestClientCancellationCancelsUpstream(t *testing.T) {
	upstreamCtx, upstreamCancel := context.WithCancel(t.Context())
	defer upstreamCancel()
	upstream := upstreamStarted(t, func(conn net.Conn) {
		br := bufio.NewReader(conn)
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		req.Body.Close()
		io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
		io.WriteString(conn, chunk("data: {\"delta\":\"tok\"}\n\n"))
		// Hold the stream open until the proxy drops the connection, which is
		// what propagating the client's cancellation upstream looks like.
		_, _ = io.Copy(io.Discard, conn)
		upstreamCancel()
	})
	front := newProxy(t, upstream, io.Discard)

	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, front.URL+"/v1/chat/completions", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	// Read only the first chunk, then abandon the stream.
	buf := make([]byte, len("data: {\"delta\":\"tok\"}\n\n"))
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatalf("read first SSE chunk: %v", err)
	}
	cancel()
	resp.Body.Close()

	select {
	case <-upstreamCtx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("upstream connection was not closed after the client disconnected")
	}
}

func TestUpstreamErrorIsNotForwardedAsSuccess(t *testing.T) {
	// A closed listener makes the dial fail.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	base, err := url.Parse("http://" + addr + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	logs := new(syncBuffer)
	front := newProxy(t, base, logs)

	req, err := http.NewRequest(http.MethodPost, front.URL+"/v1/chat/completions", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", authority)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusBadGateway)
	}
	if logs.String() == "" {
		t.Error("dial failure produced no log line, want one")
	}
	if strings.Contains(logs.String(), authority) || strings.Contains(logs.String(), "sk-slotgate-test") {
		t.Errorf("logs contain the Authorization value:\n%s", logs.String())
	}
}

func TestNeverTransmitsAuthorizationInLogs(t *testing.T) {
	upstream, _ := recordingUpstream(t, http.StatusAccepted, "queued")
	base, err := url.Parse(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	logs := new(syncBuffer)
	front := newProxy(t, base, logs)

	for _, path := range []string{"/v1/chat/completions", "/v1/models", "/v1/failing"} {
		req, err := http.NewRequest(http.MethodPost, front.URL+path, strings.NewReader(`{"model":"x"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", authority)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	if strings.Contains(logs.String(), "sk-slotgate-test") {
		t.Errorf("log output contains the Authorization value:\n%s", logs.String())
	}
}

func TestBypassPathsAreNotSpecialCased(t *testing.T) {
	// The gate decides bypass; the proxy must forward /v1/models like any
	// other path instead of answering locally.
	upstream, rec := recordingUpstream(t, http.StatusOK, `{"object":"list"}`)
	base, err := url.Parse(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	front := newProxy(t, base, io.Discard)

	resp, err := http.Get(front.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if rec.RequestURI != "/v1/models" {
		t.Errorf("upstream request URI = %q, want %q", rec.RequestURI, "/v1/models")
	}
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(got)) != `{"object":"list"}` {
		t.Errorf("proxied /v1/models = %d %q, want the upstream body", resp.StatusCode, got)
	}
}

// TestNilLoggerDiscardsFailures pins the documented default: a Config with no
// Logger still reports a failed dial to the client as 502, without panicking on
// a nil logger and without needing a log sink to exist.
func TestNilLoggerDiscardsFailures(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	base, err := url.Parse("http://" + addr + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(Config{Upstream: base}))
	t.Cleanup(srv.Close)

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST through a nil-Logger proxy = %v, want a 502", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status with a nil Logger = %d, want %d", resp.StatusCode, http.StatusBadGateway)
	}
}
