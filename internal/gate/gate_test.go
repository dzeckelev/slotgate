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
	"testing/synctest"
	"time"

	"slotgate/internal/limiter"
)

// fakeAdmitter records admitted weights. A nil err admits the request; hold
// blocks admission until it is closed, and waited is reported as the queue
// wait.
type fakeAdmitter struct {
	mu         sync.Mutex
	weights    []int64
	priorities []limiter.Priority
	err        error
	// reacquireErr is what Reacquire fails with; Acquire keeps using err, so a
	// test can admit the first attempt and refuse the retry.
	reacquireErr error
	// reacquireHold, when non-nil, blocks Reacquire until it is closed: the
	// shape of a retry that queues behind capacity another request holds.
	reacquireHold chan struct{}
	hold          chan struct{}
	waited        time.Duration
	released      atomic.Int64
}

func (f *fakeAdmitter) Acquire(ctx context.Context, weight int64, priority limiter.Priority) (release func(), waited time.Duration, err error) {
	f.mu.Lock()
	f.weights = append(f.weights, weight)
	f.priorities = append(f.priorities, priority)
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

// admittedPriorities is the priority each admitted request carried, in order.
func (f *fakeAdmitter) admittedPriorities() []limiter.Priority {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]limiter.Priority(nil), f.priorities...)
}

// Reacquire is the slot-only re-admission a retry makes after a backoff. It
// records the weight like Acquire does, so a test can see the slot given back
// and taken again.
func (f *fakeAdmitter) Reacquire(ctx context.Context, weight int64, priority limiter.Priority) (func(), error) {
	f.mu.Lock()
	f.weights = append(f.weights, weight)
	f.priorities = append(f.priorities, priority)
	err := f.reacquireErr
	hold := f.reacquireHold
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return func() { f.released.Add(1) }, nil
}

// okProxy answers 200 and counts calls.
func okProxy(calls *atomic.Int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	})
}

// modelWeight is a fixed Resolve, the shape Weigher.Resolve has.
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

func (r *recordingSlots) AcquireWith(ctx context.Context, weight int64, _ limiter.Priority) error {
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
	streams    int64
}

func (f fakeCalibration) ProviderSlotsInUse() int64 { return f.slotsInUse }
func (f fakeCalibration) Absorbed429() int64        { return f.absorbed }
func (f fakeCalibration) AbsorbedStreams() int64    { return f.streams }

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
	h.holdRequest("glm-5.3:dev")
	h.holdRequest("glm-5.3:dev")
	h.holdRequest("mimo-v2.6-flash:dev")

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
	for _, key := range []string{"capacity", "in_use", "queued", "oldest_wait_ms", "models", "provider_slots_in_use", "absorbed_429s", "absorbed_stream_errors"} {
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
		"method":    http.MethodPost,
		"path":      "/v1/chat/completions",
		"model":     "glm-5.3:dev",
		"weight":    float64(4),
		"kind":      "primary",
		"waited_ms": float64(1500),
		"status":    float64(http.StatusCreated),
		"attempts":  float64(1),
		"bytes":     float64(5),
	}
	for key, want := range wants {
		if got[key] != want {
			t.Errorf("request log %s = %v, want %v", key, got[key], want)
		}
	}
	if _, ok := got["upstream_ms"].(float64); !ok {
		t.Errorf("request log upstream_ms = %v, want a number", got["upstream_ms"])
	}
}

// TestRequestLogRedactsAuthorization is the issue's log-redaction criterion:
// neither the per-request line nor the admission line may carry the client's
// Authorization header value or any request body bytes.
func TestRequestLogRedactsAuthorization(t *testing.T) {
	const secret = "Bearer ek-dev-0123456789abcdef-secret"
	const body = `{"model":"glm-5.3:dev","messages":[{"role":"user","content":"private prompt"}]}`

	tests := []struct {
		name     string
		admitter admitter
	}{
		{name: "admitted", admitter: &fakeAdmitter{}},
		{name: "admission failed", admitter: &fakeAdmitter{err: context.Canceled}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs syncBuffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			h := New(Options{
				Proxy:    okProxy(new(atomic.Int64)),
				Logger:   logger,
				Admitter: tc.admitter,
				Resolve:  modelWeight("glm-5.3:dev", 4),
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", secret)
			req.Header.Set("X-Api-Key", secret)
			h.ServeHTTP(httptest.NewRecorder(), req)

			out := logs.String()
			if out == "" {
				t.Fatal("log output is empty, want at least one line")
			}
			if strings.Contains(out, secret) || strings.Contains(out, strings.TrimPrefix(secret, "Bearer ")) {
				t.Errorf("log output contains the Authorization value: %q", out)
			}
			if strings.Contains(out, "private prompt") || strings.Contains(out, body) {
				t.Errorf("log output contains request body content: %q", out)
			}
			if strings.Contains(strings.ToLower(out), "authorization") {
				t.Errorf("log output names the Authorization header: %q", out)
			}
		})
	}
}

// TestSlotsReachableWhileSaturated is the issue's saturation criterion: with
// every slot held and a request queued behind it, /slots still answers, showing
// in_use == capacity and the queued request's wait. It runs in a synctest
// bubble so the wait is exact rather than a race against the real clock.
// /healthz is covered in TestRunServesAndShutsDown, where the mux serves it.
func TestSlotsReachableWhileSaturated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool, err := limiter.NewPool(4)
		if err != nil {
			t.Fatalf("limiter.NewPool(4): %v", err)
		}
		if err := pool.Acquire(context.Background(), 4); err != nil {
			t.Fatalf("Acquire whole capacity: %v", err)
		}

		queued := make(chan error, 1)
		go func() { queued <- pool.Acquire(context.Background(), 2) }()
		// Nothing else can run now, so the waiter has entered the queue and
		// its wait is being timed.
		synctest.Wait()
		if got := pool.Waiting(); got != 1 {
			t.Fatalf("Waiting with the budget saturated = %d, want 1", got)
		}

		// The fake clock advances; no real time passes and the waiter's
		// recorded start stays put.
		time.Sleep(2 * time.Second)
		synctest.Wait()

		var proxied atomic.Int64
		h := New(Options{
			Proxy:   okProxy(&proxied),
			Budget:  pool,
			Resolve: modelWeight("glm-5.3:dev", 4),
		})

		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slots", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /slots with the budget saturated status = %d, want %d", rec.Code, http.StatusOK)
		}
		var got Slots
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("GET /slots body %q is not JSON: %v", rec.Body.String(), err)
		}
		if got.InUse != pool.Capacity() {
			t.Errorf("GET /slots in_use = %d, want capacity %d", got.InUse, pool.Capacity())
		}
		if got.Queued != 1 {
			t.Errorf("GET /slots queued = %d, want 1", got.Queued)
		}
		if got, want := got.OldestWaitMS, int64(2000); got != want {
			t.Errorf("GET /slots oldest_wait_ms after 2s queued = %d, want %d", got, want)
		}
		if got := proxied.Load(); got != 0 {
			t.Errorf("GET /slots proxy calls = %d, want 0", got)
		}

		pool.Release(4)
		if err := <-queued; err != nil {
			t.Fatalf("queued Acquire after release: %v", err)
		}
		if got := pool.InUse(); got != 2 {
			t.Errorf("InUse after the queued request was admitted = %d, want 2", got)
		}
		if got := pool.OldestWait(); got != 0 {
			t.Errorf("OldestWait after the queue drained = %v, want 0", got)
		}
		pool.Release(2)
	})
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
		got.Absorbed429 != want.Absorbed429 || got.AbsorbedStreams != want.AbsorbedStreams {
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

// TestProxyStreamsThroughRecorder proves the recording wrapper stays
// transparent: a flushed chunk reaches the client before the request completes,
// and every chunk is still counted for the log's bytes field.
func TestProxyStreamsThroughRecorder(t *testing.T) {
	var logs syncBuffer
	chunks := []string{"data: one\n\n", "data: two\n\n"}
	flushed := make(chan struct{})
	finish := make(chan struct{})
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, chunk := range chunks {
			io.WriteString(w, chunk)
			http.NewResponseController(w).Flush()
		}
		close(flushed)
		<-finish
	})
	h := New(Options{
		Proxy:   proxy,
		Logger:  slog.New(slog.NewJSONHandler(&logs, nil)),
		Resolve: modelWeight("glm-5.3:dev", 4),
	})

	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	}()

	<-flushed
	if !rec.Flushed {
		t.Error("response after the first chunk = not flushed, want flushed")
	}
	if got, want := rec.Body.String(), strings.Join(chunks, ""); got != want {
		t.Errorf("streamed body before completion = %q, want %q", got, want)
	}

	close(finish)
	<-done
	var got map[string]any
	if err := json.Unmarshal([]byte(lastLine(t, logs.String())), &got); err != nil {
		t.Fatalf("request log is not JSON: %v", err)
	}
	if want := float64(len(strings.Join(chunks, ""))); got["bytes"] != want {
		t.Errorf("request log bytes = %v, want %v", got["bytes"], want)
	}
}
