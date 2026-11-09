package gate

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"slotgate/internal/limiter"
)

// fakeAdmitter records admitted weights. A nil err admits the request; hold
// blocks admission until it is closed, and waited is reported as the queue wait.
type fakeAdmitter struct {
	mu       sync.Mutex
	weights  []int64
	err      error
	hold     chan struct{}
	waited   time.Duration
	released atomic.Int64
}

func (f *fakeAdmitter) Acquire(ctx context.Context, weight int64) (func(), time.Duration, error) {
	f.mu.Lock()
	f.weights = append(f.weights, weight)
	f.mu.Unlock()
	if f.err != nil {
		return nil, 0, f.err
	}
	if f.hold != nil {
		select {
		case <-f.hold:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return func() { f.released.Add(1) }, f.waited, nil
}

func (f *fakeAdmitter) admitted() []int64 {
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

func TestModelsBypassesAdmission(t *testing.T) {
	admitter := &fakeAdmitter{hold: make(chan struct{})}
	defer close(admitter.hold)
	var proxied atomic.Int64

	h := New(Options{
		Proxy:    okProxy(&proxied),
		Admitter: admitter,
		Weight:   func(*http.Request) int64 { return 4 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/models status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := admitter.admitted(); len(got) != 0 {
		t.Errorf("GET /v1/models admitted weights = %v, want none", got)
	}
	if got := proxied.Load(); got != 1 {
		t.Errorf("GET /v1/models proxy calls = %d, want 1", got)
	}
}

func TestAdmissionUsesRequestWeight(t *testing.T) {
	admitter := &fakeAdmitter{}
	h := New(Options{
		Proxy:    okProxy(new(atomic.Int64)),
		Admitter: admitter,
		Weight:   func(*http.Request) int64 { return 4 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if got := admitter.admitted(); len(got) != 1 || got[0] != 4 {
		t.Fatalf("admitted weights = %v, want [4]", got)
	}
	if got := admitter.released.Load(); got != 1 {
		t.Errorf("releases = %d, want 1", got)
	}
}

func TestCapacityHeldUntilProxyReturns(t *testing.T) {
	admitter := &fakeAdmitter{}
	entered := make(chan struct{})
	finish := make(chan struct{})
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-finish
		w.WriteHeader(http.StatusOK)
	})
	h := New(Options{
		Proxy:    proxy,
		Admitter: admitter,
		Weight:   func(*http.Request) int64 { return 2 },
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	}()

	<-entered
	if got := admitter.released.Load(); got != 0 {
		t.Errorf("releases while the response is streaming = %d, want 0", got)
	}
	close(finish)
	<-done
	if got := admitter.released.Load(); got != 1 {
		t.Errorf("releases after the response completed = %d, want 1", got)
	}
}

func TestZeroWeightSkipsAdmission(t *testing.T) {
	admitter := &fakeAdmitter{}
	h := New(Options{
		Proxy:    okProxy(new(atomic.Int64)),
		Admitter: admitter,
		Weight:   func(*http.Request) int64 { return 0 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/embeddings", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := admitter.admitted(); len(got) != 0 {
		t.Errorf("admitted weights = %v, want none for weight 0", got)
	}
}

func TestAdmissionFailureAnswersAndSkipsProxy(t *testing.T) {
	admitter := &fakeAdmitter{err: context.Canceled}
	var proxied atomic.Int64
	h := New(Options{
		Proxy:    okProxy(&proxied),
		Admitter: admitter,
		Weight:   func(*http.Request) int64 { return 2 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if rec.Code != http.StatusRequestTimeout {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestTimeout)
	}
	if got := proxied.Load(); got != 0 {
		t.Errorf("proxy calls = %d, want 0 after admission failure", got)
	}
}

func TestUnsetAdmitterForwards(t *testing.T) {
	var proxied atomic.Int64
	h := New(Options{Proxy: okProxy(&proxied)})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if rec.Code != http.StatusOK || proxied.Load() != 1 {
		t.Fatalf("status = %d, proxy calls = %d, want 200 and 1", rec.Code, proxied.Load())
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

// TestLimiterGateAdmits proves the seam accepts the real limiter, so #3/#5
// wiring needs no adapter. The start bucket is empty beyond its single token
// and the double semaphore records what the gate asks for.
func TestLimiterGateAdmits(t *testing.T) {
	bucket, err := limiter.New(1, 1)
	if err != nil {
		t.Fatalf("limiter.New = %v, want no error", err)
	}
	slots := &recordingSlots{}
	h := New(Options{
		Proxy:    okProxy(new(atomic.Int64)),
		Admitter: limiter.NewGate(bucket, slots),
		Weight:   func(*http.Request) int64 { return 2 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := slots.acquired(); len(got) != 1 || got[0] != 2 {
		t.Fatalf("semaphore acquires = %v, want [2]", got)
	}
	if got := slots.releases; len(got) != 1 || got[0] != 2 {
		t.Errorf("semaphore releases = %v, want [2]", got)
	}
}

// TestWeigherFeedsRealPool proves the #7 model lookup reaches the #3 pool: the
// request for a heavy model must hold that model's scaled weight while the
// proxy streams, and give it back afterwards.
func TestWeigherFeedsRealPool(t *testing.T) {
	table := resolvedTable(t)
	pool, err := limiter.NewPool(table.Capacity())
	if err != nil {
		t.Fatalf("limiter.NewPool(%d) = %v, want no error", table.Capacity(), err)
	}
	bucket, err := limiter.New(20, 8)
	if err != nil {
		t.Fatalf("limiter.New(20, 8) = %v, want no error", err)
	}

	entered := make(chan struct{})
	finish := make(chan struct{})
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-finish
		w.WriteHeader(http.StatusOK)
	})
	weigher := NewWeigher(table.Weight, nil)
	h := New(Options{
		Proxy:    proxy,
		Admitter: limiter.NewGate(bucket, pool),
		Weight:   weigher.Weight,
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		body := `{"model":"glm-5.3:dev","messages":[]}`
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	}()

	<-entered
	if got, want := pool.InUse(), table.Weight("glm-5.3:dev"); got != want {
		t.Errorf("pool.InUse() while streaming = %d, want the model weight %d", got, want)
	}
	close(finish)
	<-done
	if got := pool.InUse(); got != 0 {
		t.Errorf("pool.InUse() after the response = %d, want 0", got)
	}
}

// recordingSlots is the weighted semaphore slice limiter.Gate consumes.
type recordingSlots struct {
	mu       sync.Mutex
	got      []int64
	releases []int64
}

func (r *recordingSlots) Acquire(ctx context.Context, weight int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, weight)
	return nil
}

func (r *recordingSlots) Release(weight int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.releases = append(r.releases, weight)
}

func (r *recordingSlots) acquired() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.got...)
}

// TestSlotsReportIsNotAdmitted covers the /slots surface: it answers with the
// pool's budget and is never admitted, so it works while the budget is full.
func TestSlotsReportIsNotAdmitted(t *testing.T) {
	admitter := &fakeAdmitter{hold: make(chan struct{})}
	defer close(admitter.hold)
	var proxied atomic.Int64

	h := New(Options{
		Proxy:    okProxy(&proxied),
		Admitter: admitter,
		Slots:    func() Slots { return Slots{Capacity: 10, InUse: 6, Queued: 2} },
		Weight:   func(*http.Request) int64 { return 4 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slots", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /slots status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got, want := rec.Header().Get("Content-Type"), "application/json"; got != want {
		t.Errorf("GET /slots Content-Type = %q, want %q", got, want)
	}
	if got, want := rec.Body.String(), `{"capacity":10,"in_use":6,"queued":2,"oldest_queued_ms":0}`+"\n"; got != want {
		t.Errorf("GET /slots body = %q, want %q", got, want)
	}
	if got := admitter.admitted(); len(got) != 0 {
		t.Errorf("GET /slots admitted weights = %v, want none", got)
	}
	if got := proxied.Load(); got != 0 {
		t.Errorf("GET /slots proxy calls = %d, want 0", got)
	}
}

// TestSlotsRouteAbsentWithoutSlots keeps the handler usable without a pool: the
// route is not served, so /slots falls through like any other path.
func TestSlotsRouteAbsentWithoutSlots(t *testing.T) {
	var proxied atomic.Int64
	h := New(Options{Proxy: okProxy(&proxied)})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slots", nil))

	if got, want := proxied.Load(), int64(1); got != want {
		t.Errorf("GET /slots proxy calls without Slots = %d, want %d", got, want)
	}
	if got := rec.Header().Get("Content-Type"); got == "application/json" {
		t.Errorf("GET /slots Content-Type = %q, want not a JSON report", got)
	}
}

// TestSlotsNonGetNeverReachesProxy keeps every non-GET method on /slots local:
// the route reports slotgate's own state, so a POST or HEAD must be answered
// with 405 rather than forwarded to the provider as /v1/slots with the client's
// Authorization header.
func TestSlotsNonGetNeverReachesProxy(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete} {
		var proxied atomic.Int64
		admitter := &fakeAdmitter{}
		h := New(Options{
			Proxy:    okProxy(&proxied),
			Admitter: admitter,
			Slots:    func() Slots { return Slots{Capacity: 10} },
			Weight:   func(*http.Request) int64 { return 4 },
		})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "/slots", nil))

		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /slots status = %d, want %d", method, rec.Code, http.StatusMethodNotAllowed)
		}
		if got, want := rec.Header().Get("Allow"), http.MethodGet; got != want {
			t.Errorf("%s /slots Allow = %q, want %q", method, got, want)
		}
		if got := proxied.Load(); got != 0 {
			t.Errorf("%s /slots proxy calls = %d, want 0", method, got)
		}
		if got := admitter.admitted(); len(got) != 0 {
			t.Errorf("%s /slots admitted weights = %v, want none", method, got)
		}
	}
}

// TestAdmissionLogsWaitedMS covers the waited_ms field of the per-request log
// line: the admitter reports the queue wait and the handler records it in
// milliseconds (RESEARCH.md sections 5.3 and 8).
func TestAdmissionLogsWaitedMS(t *testing.T) {
	var logged bytes.Buffer
	admitter := &fakeAdmitter{waited: 1500 * time.Millisecond}
	var proxied atomic.Int64
	h := New(Options{
		Proxy:    okProxy(&proxied),
		Logger:   slog.New(slog.NewJSONHandler(&logged, nil)),
		Admitter: admitter,
		Weight:   func(*http.Request) int64 { return 4 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	line := logged.String()
	for _, want := range []string{`"waited_ms":1500`, `"weight":4`, `"path":"/v1/chat/completions"`} {
		if !strings.Contains(line, want) {
			t.Errorf("log line %q does not contain %q", line, want)
		}
	}
}

// TestSlotsReportsOldestQueuedMS keeps the aggregate queue wait in the /slots
// report: it is the closest number to waited_ms an aggregate can carry.
func TestSlotsReportsOldestQueuedMS(t *testing.T) {
	var proxied atomic.Int64
	h := New(Options{
		Proxy:  okProxy(&proxied),
		Slots:  func() Slots { return Slots{Capacity: 10, InUse: 6, Queued: 1, OldestQueuedMS: 250} },
		Weight: func(*http.Request) int64 { return 0 },
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slots", nil))

	want := `{"capacity":10,"in_use":6,"queued":1,"oldest_queued_ms":250}` + "\n"
	if got := rec.Body.String(); got != want {
		t.Errorf("GET /slots body = %q, want %q", got, want)
	}
}
