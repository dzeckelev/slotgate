package gate

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

// fakeStarts records request-start waits. A nil err admits the request.
type fakeStarts struct {
	calls atomic.Int64
	err   error
}

func (f *fakeStarts) WaitStart(ctx context.Context) error {
	f.calls.Add(1)
	return f.err
}

// fakeSlots records slot acquisitions and blocks them on hold when non-nil.
type fakeSlots struct {
	mu       sync.Mutex
	weights  []int64
	err      error
	hold     chan struct{}
	released atomic.Int64
}

func (f *fakeSlots) Acquire(ctx context.Context, weight int64) (func(), error) {
	f.mu.Lock()
	f.weights = append(f.weights, weight)
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	if f.hold != nil {
		select {
		case <-f.hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return func() { f.released.Add(1) }, nil
}

func (f *fakeSlots) acquired() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.weights...)
}

// okProxy answers 200 and counts calls.
func okProxy(calls *atomic.Int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	})
}

func TestModelsBypassesBothLimits(t *testing.T) {
	starts := &fakeStarts{}
	slots := &fakeSlots{hold: make(chan struct{})}
	defer close(slots.hold)
	var proxied atomic.Int64

	h := New(Options{
		Proxy:  okProxy(&proxied),
		Starts: starts,
		Slots:  slots,
		Weight: func(*http.Request) int64 { return 4 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/models status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := starts.calls.Load(); got != 0 {
		t.Errorf("GET /v1/models start waits = %d, want 0", got)
	}
	if got := slots.acquired(); len(got) != 0 {
		t.Errorf("GET /v1/models slot acquires = %v, want none", got)
	}
	if got := proxied.Load(); got != 1 {
		t.Errorf("GET /v1/models proxy calls = %d, want 1", got)
	}
}

func TestStartTokenBeforeSlot(t *testing.T) {
	var mu sync.Mutex
	var order []string
	starts := &orderStarts{record: func() {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, "start")
	}}
	slots := &orderSlots{record: func() {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, "slot")
	}}
	h := New(Options{
		Proxy:  okProxy(new(atomic.Int64)),
		Starts: starts,
		Slots:  slots,
		Weight: func(*http.Request) int64 { return 2 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "start" || order[1] != "slot" {
		t.Fatalf("admission order = %v, want [start slot]", order)
	}
	if slots.released != 1 {
		t.Errorf("slot releases = %d, want 1", slots.released)
	}
}

type orderStarts struct{ record func() }

func (o *orderStarts) WaitStart(context.Context) error { o.record(); return nil }

type orderSlots struct {
	record   func()
	released int
}

func (o *orderSlots) Acquire(context.Context, int64) (func(), error) {
	o.record()
	return func() { o.released++ }, nil
}

func TestSlotHeldUntilProxyReturns(t *testing.T) {
	slots := &fakeSlots{}
	entered := make(chan struct{})
	finish := make(chan struct{})
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-finish
		w.WriteHeader(http.StatusOK)
	})
	h := New(Options{
		Proxy:  proxy,
		Slots:  slots,
		Weight: func(*http.Request) int64 { return 2 },
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	}()

	<-entered
	if got := slots.released.Load(); got != 0 {
		t.Errorf("slot releases while response is streaming = %d, want 0", got)
	}
	close(finish)
	<-done
	if got := slots.released.Load(); got != 1 {
		t.Errorf("slot releases after response completed = %d, want 1", got)
	}
}

func TestAdmissionUsesRequestWeight(t *testing.T) {
	slots := &fakeSlots{}
	h := New(Options{
		Proxy:  okProxy(new(atomic.Int64)),
		Slots:  slots,
		Weight: func(*http.Request) int64 { return 4 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if got := slots.acquired(); len(got) != 1 || got[0] != 4 {
		t.Fatalf("slot weights = %v, want [4]", got)
	}
}

func TestZeroWeightSkipsSlot(t *testing.T) {
	slots := &fakeSlots{}
	h := New(Options{
		Proxy:  okProxy(new(atomic.Int64)),
		Slots:  slots,
		Weight: func(*http.Request) int64 { return 0 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/embeddings", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := slots.acquired(); len(got) != 0 {
		t.Errorf("slot acquires = %v, want none for weight 0", got)
	}
}

func TestAdmissionFailureAnswersAndSkipsLaterLimit(t *testing.T) {
	tests := []struct {
		name   string
		starts *fakeStarts
		slots  *fakeSlots
	}{
		{name: "start wait cancelled", starts: &fakeStarts{err: context.Canceled}, slots: &fakeSlots{}},
		{name: "slot acquire cancelled", starts: &fakeStarts{}, slots: &fakeSlots{err: context.Canceled}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var proxied atomic.Int64
			h := New(Options{
				Proxy:  okProxy(&proxied),
				Starts: tc.starts,
				Slots:  tc.slots,
				Weight: func(*http.Request) int64 { return 2 },
			})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

			if rec.Code != http.StatusRequestTimeout {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestTimeout)
			}
			if got := proxied.Load(); got != 0 {
				t.Errorf("proxy calls = %d, want 0 after admission failure", got)
			}
			if tc.starts.err != nil && len(tc.slots.acquired()) != 0 {
				t.Errorf("slot acquired after start failure: %v", tc.slots.acquired())
			}
		})
	}
}

func TestBypassPath(t *testing.T) {
	tests := []struct {
		path string
		want bool
	}{
		{path: "/v1/models", want: true},
		{path: "/v1/models/", want: false},
		{path: "/v1/chat/completions", want: false},
		{path: "/v1", want: false},
		{path: "/", want: false},
	}
	for _, tc := range tests {
		t.Run(tc.path, func(t *testing.T) {
			if got := bypass(tc.path); got != tc.want {
				t.Errorf("bypass(%q) = %t, want %t", tc.path, got, tc.want)
			}
		})
	}
}

func TestUnusedLimitsAreOptional(t *testing.T) {
	var proxied atomic.Int64
	h := New(Options{Proxy: okProxy(&proxied)})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if rec.Code != http.StatusOK || proxied.Load() != 1 {
		t.Fatalf("status = %d, proxy calls = %d, want 200 and 1", rec.Code, proxied.Load())
	}
}
