package gate

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"slotgate/internal/limiter"
)

// TestPriorityOf covers the optional request-kind header (RESEARCH.md section
// 5.6): title and compaction are background, everything else is primary, and an
// unknown value is never a rejection.
func TestPriorityOf(t *testing.T) {
	tests := []struct {
		name   string
		header string
		set    bool
		want   limiter.Priority
	}{
		{name: "absent", want: limiter.PriorityPrimary},
		{name: "empty", header: "", set: true, want: limiter.PriorityPrimary},
		{name: "primary", header: "primary", set: true, want: limiter.PriorityPrimary},
		{name: "generate", header: "generate", set: true, want: limiter.PriorityPrimary},
		{name: "title", header: "title", set: true, want: limiter.PriorityBackground},
		{name: "compaction", header: "compaction", set: true, want: limiter.PriorityBackground},
		{name: "mixed case", header: "Compaction", set: true, want: limiter.PriorityBackground},
		{name: "surrounding space", header: "  title ", set: true, want: limiter.PriorityBackground},
		{name: "unknown", header: "subagent", set: true, want: limiter.PriorityPrimary},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			if tc.set {
				req.Header.Set(KindHeaderName, tc.header)
			}
			if got := priorityOf(req); got != tc.want {
				t.Errorf("priorityOf(header %q set %t) = %v, want %v", tc.header, tc.set, got, tc.want)
			}
		})
	}
}

// TestResolveSetsPriority keeps the header and the weight resolution in one
// place: a request with a body model carries the kind's priority, and one
// without the header is primary, which is the pre-header behaviour.
func TestResolveSetsPriority(t *testing.T) {
	weigher := NewWeigher(resolvedTable(t).Weight, nil)
	const body = `{"model":"glm-5.3:dev"}`

	tests := []struct {
		name   string
		header string
		set    bool
		want   limiter.Priority
	}{
		{name: "absent", want: limiter.PriorityPrimary},
		{name: "primary", header: "primary", set: true, want: limiter.PriorityPrimary},
		{name: "title", header: "title", set: true, want: limiter.PriorityBackground},
		{name: "compaction", header: "compaction", set: true, want: limiter.PriorityBackground},
		{name: "unknown", header: "other", set: true, want: limiter.PriorityPrimary},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			if tc.set {
				req.Header.Set(KindHeaderName, tc.header)
			}
			if got := weigher.Resolve(req).Priority; got != tc.want {
				t.Errorf("Resolve(header %q set %t).Priority = %v, want %v", tc.header, tc.set, got, tc.want)
			}
		})
	}
}

// TestAdmissionUsesRequestPriority is the end-to-end version of the same rule:
// the handler hands the admitter the priority the weigher resolved, and a
// request without the header is admitted as primary.
func TestAdmissionUsesRequestPriority(t *testing.T) {
	weigher := NewWeigher(resolvedTable(t).Weight, nil)
	const body = `{"model":"glm-5.3:dev"}`

	tests := []struct {
		name   string
		header string
		set    bool
		want   limiter.Priority
	}{
		{name: "absent", want: limiter.PriorityPrimary},
		{name: "title", header: "title", set: true, want: limiter.PriorityBackground},
		{name: "unknown", header: "other", set: true, want: limiter.PriorityPrimary},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			admitter := &fakeAdmitter{}
			h := New(Options{
				Proxy:    okProxy(new(atomic.Int64)),
				Admitter: admitter,
				Resolve:  weigher.Resolve,
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			if tc.set {
				req.Header.Set(KindHeaderName, tc.header)
			}
			h.ServeHTTP(httptest.NewRecorder(), req)

			got := admitter.admittedPriorities()
			if len(got) != 1 || got[0] != tc.want {
				t.Errorf("admitted priorities for header %q set %t = %v, want [%v]", tc.header, tc.set, got, tc.want)
			}
		})
	}
}

// TestKindHeaderForwardedUnchanged is the documented forwarding choice: the
// header is a slotgate admission hint and slotgate never rewrites a request, so
// it reaches the upstream exactly as the client sent it.
func TestKindHeaderForwardedUnchanged(t *testing.T) {
	var forwarded string
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded = r.Header.Get(KindHeaderName)
		w.WriteHeader(http.StatusOK)
	})
	h := New(Options{Proxy: proxy})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.3:dev"}`))
	req.Header.Set(KindHeaderName, "compaction")
	h.ServeHTTP(httptest.NewRecorder(), req)

	if got, want := forwarded, "compaction"; got != want {
		t.Errorf("upstream %s = %q, want %q forwarded unchanged", KindHeaderName, got, want)
	}
}
