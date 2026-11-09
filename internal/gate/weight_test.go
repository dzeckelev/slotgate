package gate

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"slotgate/internal/config"
	"slotgate/internal/proxy"
)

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
			if got := w.Weight(req); got != tc.want {
				t.Errorf("Weight(%s %s) = %d, want %d", tc.method, tc.path, got, tc.want)
			}
			forwarded, err := io.ReadAll(req.Body)
			if err != nil {
				t.Fatalf("read restored body: %v", err)
			}
			if !bytes.Equal(forwarded, []byte(tc.body)) {
				t.Errorf("restored body = %d bytes, want the received %d bytes", len(forwarded), len(tc.body))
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
		if got := w.Weight(req); got != 0 {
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

// Test100ContinueAnsweredBeforePeek pins the ordering: the client is told to
// upload before the weigher reads, so the upload is a promised, bounded cost
// instead of an implicit side effect of the first Read.
func Test100ContinueAnsweredBeforePeek(t *testing.T) {
	var peeked atomic.Bool
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.3:dev"}`))
	req.Header.Set("Expect", "100-continue")
	rec := httptest.NewRecorder()

	h := New(Options{
		Proxy:    okProxy(new(atomic.Int64)),
		Admitter: &fakeAdmitter{},
		Weight: func(*http.Request) int64 {
			// The informational response must already be on the wire.
			if got := rec.Code; got != http.StatusContinue {
				t.Errorf("recorder code at peek = %d, want %d", got, http.StatusContinue)
			}
			peeked.Store(true)
			return 4
		},
	})
	h.ServeHTTP(rec, req)
	if !peeked.Load() {
		t.Fatal("weigh was never called")
	}
}

// TestAbortClosesConnection covers the other half of the ordering contract: a
// body that was peeked but not forwarded cannot leave a clean request boundary,
// so the abort response asks for the connection to be closed.
func TestAbortClosesConnection(t *testing.T) {
	h := New(Options{
		Proxy:    okProxy(new(atomic.Int64)),
		Admitter: &fakeAdmitter{err: context.Canceled},
		Weight:   func(*http.Request) int64 { return 4 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.3:dev"}`)))

	if got, want := rec.Header().Get("Connection"), "close"; got != want {
		t.Errorf("abort Connection = %q, want %q", got, want)
	}
}

func TestWeightLogsMissingModelAtDebug(t *testing.T) {
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	w := NewWeigher(resolvedTable(t).Weight, logger)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"messages":[]}`))
	if got := w.Weight(req); got != 0 {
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
			h := New(Options{Proxy: proxied, Admitter: admitter, Weight: w.Weight})
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(tc.body))
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
			}
			select {
			case got := <-played:
				if !bytes.Equal(got, []byte(tc.body)) {
					t.Errorf("forwarded body = %d bytes, want the received %d bytes", len(got), len(tc.body))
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
