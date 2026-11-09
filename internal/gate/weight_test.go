package gate

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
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
	w := NewWeigher(table.Weight, nil)

	large := strings.Repeat("x", 3*MaxPeek)
	tests := []struct {
		name   string
		method string
		path   string
		body   string
		want   int64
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
			name:   "model first in a body above the cap",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"model":"glm-5.3:dev","input":"` + large + `"}`,
			want:   4,
		},
		{
			name:   "model beyond the cap",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   `{"input":"` + large + `","model":"glm-5.3:dev"}`,
			want:   0,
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
	weigher := NewWeigher(table.Weight, nil)
	proxied := proxy.New(proxy.Config{Upstream: base})

	large := strings.Repeat("y", 3*MaxPeek)
	tests := []struct {
		name string
		body string
		want []int64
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
			name: "model beyond the cap",
			body: `{"input":"` + large + `","model":"glm-5.3:dev"}`,
			want: nil,
		},
		{
			name: "body above the cap with the model first",
			body: `{"model":"glm-5.3:dev","input":"` + large + `"}`,
			want: []int64{4},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			admitter := &fakeAdmitter{}
			h := New(Options{Proxy: proxied, Admitter: admitter, Weight: weigher.Weight})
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
