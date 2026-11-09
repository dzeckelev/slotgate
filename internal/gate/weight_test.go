package gate

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"slotgate/internal/config"
	"slotgate/internal/proxy"
)

// mismatch describes the first byte where got and want differ, so a failure
// points at an offset instead of only at two lengths.
func mismatch(got, want []byte) string {
	n := min(len(got), len(want))
	for i := 0; i < n; i++ {
		if got[i] != want[i] {
			return fmt.Sprintf("first difference at byte %d: got %q, want %q", i, span(got, i), span(want, i))
		}
	}
	return fmt.Sprintf("lengths differ: got %d bytes, want %d; common prefix %q", len(got), len(want), span(want, n))
}

// span renders a short window of data around offset i, quoted so invisible
// bytes stay visible.
func span(data []byte, i int) string {
	start := max(0, i-8)
	end := min(len(data), i+8)
	return string(data[start:end])
}

// resolvedTable is the production weight table from the documented defaults,
// so the tests exercise the lookup from #2 rather than a stand-in.
func resolvedTable(t *testing.T) config.Table {
	t.Helper()
	table, err := config.Defaults().Table()
	if err != nil {
		t.Fatalf("Defaults().Table() = %v, want no error", err)
	}
	return table
}

func TestWeight(t *testing.T) {
	table := resolvedTable(t)

	// Sizes stay small by setting the bound per row: the streaming scan is
	// what is under test, not the default 32 MiB value.
	overBound := strings.Repeat("x", 3*1024)
	history := strings.Repeat("h", 256<<10)
	tests := []struct {
		name    string
		method  string
		path    string
		body    string
		maxPeek int
		want    int64
	}{
		{
			name:   "chat completions",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"model":"glm-5.3:dev","messages":[{"role":"user","content":"hi"}],"stream":true}`,
			want:   4,
		},
		{
			name:   "messages",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   `{"model":"deepseek-v4.1-flash:dev","max_tokens":64,"messages":[]}`,
			want:   2,
		},
		{
			name:   "responses",
			method: http.MethodPost,
			path:   "/v1/responses",
			body:   `{"model":"mimo-v2.6-flash:dev","input":"hi"}`,
			want:   1,
		},
		{
			name:   "model not the first member",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"stream":true,"model":"qwen3.8-27b:dev","messages":[]}`,
			want:   2,
		},
		{
			name:   "unlisted model takes the default",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"model":"unlisted:dev"}`,
			want:   table.DefaultWeight(),
		},
		{
			name:   "model with surrounding space",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"model":"  GLM-5.3:dev  "}`,
			want:   4,
		},
		{
			name:   "no model in valid JSON",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"messages":[{"role":"user","content":"hi"}]}`,
			want:   0,
		},
		{
			name:   "nested model is not the request model",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"metadata":{"model":"glm-5.3:dev"}}`,
			want:   0,
		},
		{
			name:   "JSON array",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `[{"model":"glm-5.3:dev"}]`,
			want:   0,
		},
		{
			name:   "empty model",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"model":""}`,
			want:   0,
		},
		{
			name:   "non-string model",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"model":42}`,
			want:   0,
		},
		{
			name:   "non-JSON body",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `not json at all`,
			want:   0,
		},
		{
			name:   "empty body",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   ``,
			want:   0,
		},
		{
			name:    "model first in a body far above the peek bound",
			method:  http.MethodPost,
			path:    "/v1/chat/completions",
			body:    `{"model":"glm-5.3:dev","input":"` + overBound + `"}`,
			maxPeek: 1024,
			want:    4,
		},
		{
			// The reason for a streaming scan: a chat history larger than the
			// old fixed prefix, with the model after it, still gets its weight.
			name:   "large chat history with the model last",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"messages":[{"role":"user","content":"` + history + `"}],"stream":true,"model":"glm-5.3:dev"}`,
			want:   4,
		},
		{
			name:    "model beyond the peek bound",
			method:  http.MethodPost,
			path:    "/v1/chat/completions",
			body:    `{"input":"` + overBound + `","model":"glm-5.3:dev"}`,
			maxPeek: 1024,
			want:    0,
		},
		{
			name:   "GET bypasses the limiter",
			method: http.MethodGet,
			path:   "/v1/models",
			body:   `{"model":"glm-5.3:dev"}`,
			want:   0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := NewWeigher(table.Weight, nil)
			w.MaxPeek = tc.maxPeek
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if got := w.Resolve(req).Weight; got != tc.want {
				t.Errorf("Weight(%s %s) = %d, want %d", tc.method, tc.path, got, tc.want)
			}
			forwarded, err := io.ReadAll(req.Body)
			if err != nil {
				t.Fatalf("read restored body: %v", err)
			}
			if !bytes.Equal(forwarded, []byte(tc.body)) {
				t.Errorf("restored body and received body differ: %s", mismatch(forwarded, []byte(tc.body)))
			}
		})
	}
}

// TestWeightWarnsOncePerThousandOnPeekBound keeps the downgrade visible without
// a line per request: WARN on the first, then only every thousandth.
func TestWeightWarnsOncePerThousandOnPeekBound(t *testing.T) {
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn}))
	w := NewWeigher(resolvedTable(t).Weight, logger)
	w.MaxPeek = 64

	body := `{"input":"` + strings.Repeat("x", 512) + `","model":"glm-5.3:dev"}`
	for range 3 {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		if got := w.Resolve(req).Weight; got != 0 {
			t.Fatalf("Weight(over bound) = %d, want 0", got)
		}
	}
	if got, want := strings.Count(logged.String(), "level=WARN"), 1; got != want {
		t.Fatalf("WARN lines after 3 capped requests = %d, want %d: %q", got, want, logged.String())
	}
	if !strings.Contains(logged.String(), "not_queued_total=1") {
		t.Errorf("warn line = %q, want the running count", logged.String())
	}
	if strings.Contains(logged.String(), "level=DEBUG") {
		t.Errorf("log = %q, want no per-request DEBUG for the capped case", logged.String())
	}
}

// TestAbortClosesConnection covers the other half of the ordering contract: a
// body that was peeked but not forwarded cannot leave a clean request boundary,
// so the abort response asks for the connection to be closed.
func TestAbortClosesConnection(t *testing.T) {
	h := New(Options{
		Proxy:    okProxy(new(atomic.Int64)),
		Admitter: &fakeAdmitter{err: context.Canceled},
		Resolve:  func(*http.Request) Request { return Request{Weight: 4} },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.3:dev"}`)))

	if got, want := rec.Header().Get("Connection"), "close"; got != want {
		t.Errorf("abort Connection = %q, want %q", got, want)
	}
}

// trickleReader returns one byte per Read, like a slow client or a body
// delivered in sub-chunk upload segments.
type trickleReader struct{ data []byte }

func (t *trickleReader) Read(p []byte) (int, error) {
	if len(t.data) == 0 {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	p[0] = t.data[0]
	t.data = t.data[1:]
	return 1, nil
}

// TestWeightTricklingBodyIsNotRescannedPerRead pins the rescan bound: a body
// delivered one byte per Read must not re-tokenize the accumulated prefix on
// every Read, which would be quadratic in the payload size. One scan per
// doubled step keeps the scan count logarithmic in the payload size.
func TestWeightTricklingBodyIsNotRescannedPerRead(t *testing.T) {
	table := resolvedTable(t)
	body := `{"messages":[{"role":"user","content":"` + strings.Repeat("h", 32<<10) + `"}],"model":"glm-5.3:dev"}`
	w := NewWeigher(table.Weight, nil)

	var got int64
	allocs := testing.AllocsPerRun(3, func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", &trickleReader{data: []byte(body)})
		got = w.Resolve(req).Weight
	})
	if got != 4 {
		t.Fatalf("Weight(trickled body with a late model) = %d, want 4", got)
	}
	// The body is ~32 KiB read one byte at a time, so a scan per Read would
	// cost tens of thousands of allocations; one scan per doubled step costs a
	// few dozen. The bound is well below the read count of the body.
	if allocs > 1000 {
		t.Errorf("Weight(trickled %d-byte body) allocations = %.0f, want a bounded count (one scan per step, not per Read)", len(body), allocs)
	}
}

// TestScanCountIsLogarithmic is the direct form of the same invariant: the
// number of scanModel calls grows with log2 of the body size, not with the
// number of reads. It uses the scanner counter from a test-only seam.
func TestScanCountIsLogarithmic(t *testing.T) {
	table := resolvedTable(t)
	for _, size := range []int{4 << 10, 16 << 10, 64 << 10} {
		body := `{"messages":[{"role":"user","content":"` + strings.Repeat("h", size) + `"}],"model":"glm-5.3:dev"}`
		w := NewWeigher(table.Weight, nil)
		scans := &w.scans
		scans.Store(0)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", &trickleReader{data: []byte(body)})
		if got := w.Resolve(req).Weight; got != 4 {
			t.Fatalf("Weight(%d-byte trickled body) = %d, want 4", len(body), got)
		}
		// One scan per doubled step from 8 KiB: about log2(size/8KiB)+2.
		if got := scans.Load(); got > 8 {
			t.Errorf("scans(%d-byte body read one byte per Read) = %d, want a logarithmic count (at most 8)", len(body), got)
		}
	}
}

// TestContinueHandshakeOnWire drives a raw client so the informational response
// is observed on the wire, not on a ResponseRecorder. The client withholds the
// body until it has read a 100, then uploads once; the test counts every 1xx
// and fails if the handshake double-sends, which is what would happen if the
// explicit WriteHeader(100) were removed and net/http's automatic continue
// fired as well. It also asserts the body still reaches the proxy intact.
func TestContinueHandshakeOnWire(t *testing.T) {
	forwarded := make(chan []byte, 1)
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read body", http.StatusInternalServerError)
			return
		}
		forwarded <- body
		w.WriteHeader(http.StatusOK)
	})
	weigher := NewWeigher(resolvedTable(t).Weight, nil)
	h := New(Options{Proxy: proxy, Admitter: &fakeAdmitter{}, Resolve: weigher.Resolve})
	srv := httptest.NewServer(h)
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial %s: %v", srv.Listener.Addr(), err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}

	body := `{"model":"glm-5.3:dev","messages":[]}`
	req := &http.Request{Method: http.MethodPost}
	if _, err := fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: %s\r\n"+
		"Content-Type: application/json\r\nContent-Length: %d\r\nExpect: 100-continue\r\n\r\n",
		srv.Listener.Addr().String(), len(body)); err != nil {
		t.Fatalf("write request headers: %v", err)
	}

	br := bufio.NewReader(conn)
	informational := 0
	// The body is intentionally not sent yet: the server must answer the
	// continue offer before its peek can make progress.
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		t.Fatalf("read informational response: %v", err)
	}
	if resp.StatusCode != http.StatusContinue {
		t.Fatalf("first response status = %d, want %d", resp.StatusCode, http.StatusContinue)
	}
	informational++

	if _, err := io.WriteString(conn, body); err != nil {
		t.Fatalf("write body: %v", err)
	}
	for {
		resp, err = http.ReadResponse(br, req)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		if resp.StatusCode/100 == 1 {
			informational++
			resp.Body.Close()
			continue
		}
		break
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("final status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	resp.Body.Close()
	if informational != 1 {
		t.Errorf("informational responses = %d, want exactly 1 (a double 100 would mean both the explicit and the automatic continue fired)", informational)
	}
	select {
	case got := <-forwarded:
		if string(got) != body {
			t.Errorf("forwarded body = %q, want %q", got, body)
		}
	default:
		t.Fatal("proxy received no body")
	}
}

// TestNilAdmitterDoesNotReadBody pins that the weigher is not consulted when
// nothing can queue the request: with no admitter the body must stay unread, so
// a configured Weight cannot cost a peek on the pass-through path.
func TestNilAdmitterDoesNotReadBody(t *testing.T) {
	body := strings.NewReader(`{"model":"glm-5.3:dev"}`)
	read := false
	h := New(Options{
		Proxy: okProxy(new(atomic.Int64)),
		Resolve: func(r *http.Request) Request {
			read = true
			if _, err := io.ReadAll(r.Body); err != nil {
				t.Errorf("read body: %v", err)
			}
			return Request{Weight: 4}
		},
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", body))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if read {
		t.Error("Weight was called with a nil admitter, want the body left unread")
	}
}

// TestWeightLogsMissingModelAtDebug tests the debug log for a body that is
// valid JSON but names no model.
func TestWeightLogsMissingModelAtDebug(t *testing.T) {
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	w := NewWeigher(resolvedTable(t).Weight, logger)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"messages":[]}`))
	if got := w.Resolve(req).Weight; got != 0 {
		t.Fatalf("Weight(no model) = %d, want 0", got)
	}
	if !strings.Contains(logged.String(), "no model in body") {
		t.Errorf("debug log = %q, want a missing-model line", logged.String())
	}
}

// TestForwardedBodyIsIdentical drives the real proxy with the weigher, because
// the contract is that the upstream sees the client's bytes, not merely that
// the restored reader is readable.
func TestForwardedBodyIsIdentical(t *testing.T) {
	played := make(chan []byte, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("upstream read body: %v", err)
			http.Error(w, "read body", http.StatusInternalServerError)
			return
		}
		played <- body
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	base, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("parse upstream %q: %v", upstream.URL, err)
	}

	table := resolvedTable(t)
	proxied := proxy.New(proxy.Config{Upstream: base})

	overBound := strings.Repeat("y", 3*1024)
	history := strings.Repeat("h", 256<<10)
	tests := []struct {
		name    string
		body    string
		maxPeek int
		want    []int64
	}{
		{
			name: "chat completions",
			body: `{"model":"glm-5.3:dev","messages":[{"role":"user","content":"hi"}],"stream":true}`,
			want: []int64{4},
		},
		{
			name: "messages",
			body: `{"model":"deepseek-v4.1-flash:dev","max_tokens":64,"messages":[]}`,
			want: []int64{2},
		},
		{
			name: "responses",
			body: `{"model":"mimo-v2.6-flash:dev","input":"hi"}`,
			want: []int64{1},
		},
		{
			name: "no model",
			body: `{"messages":[{"role":"user","content":"hi"}]}`,
			want: nil,
		},
		{
			name: "non-JSON body",
			body: `not json at all`,
			want: nil,
		},
		{
			name:    "model beyond the peek bound",
			body:    `{"input":"` + overBound + `","model":"glm-5.3:dev"}`,
			maxPeek: 1024,
			want:    nil,
		},
		{
			name: "large body with the model first",
			body: `{"model":"glm-5.3:dev","input":"` + history + `"}`,
			want: []int64{4},
		},
		{
			// The model sits past 256 KiB of history, which the old fixed
			// prefix would have missed.
			name: "large history with the model last",
			body: `{"messages":[{"role":"user","content":"` + history + `"}],"model":"glm-5.3:dev"}`,
			want: []int64{4},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := NewWeigher(table.Weight, nil)
			w.MaxPeek = tc.maxPeek
			admitter := &fakeAdmitter{}
			h := New(Options{Proxy: proxied, Admitter: admitter, Resolve: w.Resolve})
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(tc.body))
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
			}
			select {
			case got := <-played:
				if !bytes.Equal(got, []byte(tc.body)) {
					t.Errorf("forwarded body and received body differ: %s", mismatch(got, []byte(tc.body)))
				}
			default:
				t.Fatal("upstream received no body")
			}
			if got := admitter.admitted(); !slices.Equal(got, tc.want) {
				t.Errorf("admitted weights = %v, want %v", got, tc.want)
			}
		})
	}
}
