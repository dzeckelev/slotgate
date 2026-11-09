package gate

import (
	"context"
	"encoding/json"
	"io"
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

// modelWeight is a Resolve for a fixed model and weight, the shape
// gate.Weigher.Weight will take once #7 lands.
func modelWeight(model string, weight int64) func(*http.Request) Request {
	return func(*http.Request) Request { return Request{Model: model, Weight: weight} }
}

func TestModelsBypassesAdmission(t *testing.T) {
	admitter := &fakeAdmitter{hold: make(chan struct{})}
	defer close(admitter.hold)
	var proxied atomic.Int64

	h := New(Options{
		Proxy:    okProxy(&proxied),
		Admitter: admitter,
		Resolve:  modelWeight("glm-5.3:dev", 4),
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
		Resolve:  modelWeight("glm-5.3:dev", 4),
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
		Resolve:  modelWeight("", 2),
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
		Resolve:  modelWeight("", 0),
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
		Resolve:  modelWeight("", 2),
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
		Resolve:  modelWeight("", 2),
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
		Resolve:  weigher.Resolve,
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

// fakeBudget is a Budget with fixed values, so the /slots shape is asserted
// without a real pool.
type fakeBudget struct {
	capacity int64
	inUse    int64
	waiting  int64
	oldest   time.Duration
}

func (f fakeBudget) Capacity() int64           { return f.capacity }
func (f fakeBudget) InUse() int64              { return f.inUse }
func (f fakeBudget) Waiting() int64            { return f.waiting }
func (f fakeBudget) OldestWait() time.Duration { return f.oldest }

// fakeCalibration is a Calibration with fixed provider signals.
type fakeCalibration struct {
	slotsInUse int64
	absorbed   int64
}

func (f fakeCalibration) ProviderSlotsInUse() int64 { return f.slotsInUse }
func (f fakeCalibration) Absorbed429() int64        { return f.absorbed }

// TestSlotsReportIsNotAdmitted covers the /slots surface: it answers with the
// full report and is never admitted, so it works while the budget is full.
func TestSlotsReportIsNotAdmitted(t *testing.T) {
	admitter := &fakeAdmitter{hold: make(chan struct{})}
	defer close(admitter.hold)
	var proxied atomic.Int64

	h := New(Options{
		Proxy:       okProxy(&proxied),
		Admitter:    admitter,
		Budget:      fakeBudget{capacity: 10, inUse: 10, waiting: 2, oldest: 1500 * time.Millisecond},
		Calibration: fakeCalibration{slotsInUse: 5, absorbed: 3},
		Resolve:     modelWeight("glm-5.3:dev", 4),
	})
	h.hold("glm-5.3:dev")
	h.hold("glm-5.3:dev")
	h.hold("mimo-v2.6-flash:dev")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slots", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /slots status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got, want := rec.Header().Get("Content-Type"), "application/json"; got != want {
		t.Errorf("GET /slots Content-Type = %q, want %q", got, want)
	}
	var got Slots
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("GET /slots body %q is not JSON: %v", rec.Body.String(), err)
	}
	want := Slots{
		Capacity:           10,
		InUse:              10,
		Queued:             2,
		OldestWaitMS:       1500,
		Models:             map[string]int64{"glm-5.3:dev": 2, "mimo-v2.6-flash:dev": 1},
		ProviderSlotsInUse: 5,
		Absorbed429:        3,
	}
	if !sameSlots(got, want) {
		t.Errorf("GET /slots = %+v, want %+v", got, want)
	}
	if got := admitter.admitted(); len(got) != 0 {
		t.Errorf("GET /slots admitted weights = %v, want none", got)
	}
	if got := proxied.Load(); got != 0 {
		t.Errorf("GET /slots proxy calls = %d, want 0", got)
	}
}

// TestSlotsPayloadShape pins the JSON key names: they are the contract scripts
// and a human reading ledger drift rely on.
func TestSlotsPayloadShape(t *testing.T) {
	var proxied atomic.Int64
	h := New(Options{
		Proxy:   okProxy(&proxied),
		Budget:  fakeBudget{capacity: 10},
		Resolve: modelWeight("", 0),
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slots", nil))

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("GET /slots body %q is not a JSON object: %v", rec.Body.String(), err)
	}
	for _, key := range []string{"capacity", "in_use", "queued", "oldest_wait_ms", "models", "provider_slots_in_use", "absorbed_429s"} {
		if _, ok := raw[key]; !ok {
			t.Errorf("GET /slots keys = %v, want %q present", keysOf(raw), key)
		}
	}
	// Without a calibration seam the provider signals report zero, not null.
	if got, want := string(raw["absorbed_429s"]), "0"; got != want {
		t.Errorf("GET /slots absorbed_429s = %s, want %s with no calibration", got, want)
	}
	if got, want := string(raw["oldest_wait_ms"]), "0"; got != want {
		t.Errorf("GET /slots oldest_wait_ms = %s, want %s with nobody queued", got, want)
	}
	if got, want := string(raw["models"]), "{}"; got != want {
		t.Errorf("GET /slots models = %s, want %s with nothing in flight", got, want)
	}
}

// TestSlotsRouteAbsentWithoutBudget keeps the handler usable without a pool:
// the route is not served, so /slots falls through like any other path.
func TestSlotsRouteAbsentWithoutBudget(t *testing.T) {
	var proxied atomic.Int64
	h := New(Options{Proxy: okProxy(&proxied)})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slots", nil))

	if got, want := proxied.Load(), int64(1); got != want {
		t.Errorf("GET /slots proxy calls without Budget = %d, want %d", got, want)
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
			Budget:   fakeBudget{capacity: 10},
			Resolve:  modelWeight("", 4),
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

// syncBuffer is a concurrency-safe writer for a slog handler read after the
// request has completed.
type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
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

// TestRequestLogFields asserts the per-request line of RESEARCH.md section 8:
// model, weight, waited_ms, status, upstream_ms, attempts and bytes.
func TestRequestLogFields(t *testing.T) {
	var logs syncBuffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, "hello") // 5 bytes
	})
	h := New(Options{
		Proxy:    proxy,
		Logger:   logger,
		Admitter: &fakeAdmitter{waited: 1500 * time.Millisecond},
		Resolve:  modelWeight("glm-5.3:dev", 4),
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))

	line := lastLine(t, logs.String())
	var got map[string]any
	if err := json.Unmarshal([]byte(line), &got); err != nil {
		t.Fatalf("request log %q is not JSON: %v", line, err)
	}
	wants := map[string]any{
		"msg":       "request",
		"model":     "glm-5.3:dev",
		"weight":    float64(4),
		"waited_ms": float64(1500),
		"status":    float64(http.StatusCreated),
		"attempts":  float64(1),
		"bytes":     float64(5),
		"path":      "/v1/chat/completions",
	}
	for key, want := range wants {
		if got[key] != want {
			t.Errorf("request log %s = %v, want %v", key, got[key], want)
		}
	}
	if _, ok := got["upstream_ms"].(float64); !ok {
		t.Errorf("request log upstream_ms = %v, want a number", got["upstream_ms"])
	}
	if _, ok := got["admitted_at"].(string); ok {
		t.Errorf("request log carries an undocumented field admitted_at: %v", got["admitted_at"])
	}
}

func keysOf(m map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func lastLine(t *testing.T, out string) string {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return lines[len(lines)-1]
}

// sameSlots compares two reports, treating a nil model map as empty.
func sameSlots(got, want Slots) bool {
	if got.Capacity != want.Capacity || got.InUse != want.InUse || got.Queued != want.Queued ||
		got.OldestWaitMS != want.OldestWaitMS || got.ProviderSlotsInUse != want.ProviderSlotsInUse ||
		got.Absorbed429 != want.Absorbed429 {
		return false
	}
	if len(got.Models) != len(want.Models) {
		return false
	}
	for model, n := range want.Models {
		if got.Models[model] != n {
			return false
		}
	}
	return true
}
