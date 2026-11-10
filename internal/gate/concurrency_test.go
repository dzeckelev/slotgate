package gate

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"slotgate/internal/config"
	"slotgate/internal/limiter"
	"slotgate/internal/proxy"
	"slotgate/internal/upstreamtest"
)

// heavyRequests is the request count of the issue's acceptance criterion: 20
// concurrent heavy requests must never be answered with a 429.
const heavyRequests = 20

// burstModel is the model the burst tests request. It is unlisted, so it takes
// the default weight (scaled 2, one slot), which lets a burst fill the pool one
// slot at a time instead of in heavy-weight blocks.
const burstModel = "unlisted:dev"

// chatBody is a minimal OpenAI chat request naming model.
func chatBody(model string) string {
	return `{"model":"` + model + `","messages":[]}`
}

// burstGate is the real stack the binary runs in front of the provider double:
// one weighted pool, one start bucket, the real proxy and the resolved default
// weight table.
//
// The front server is a real loopback httptest.Server, not the in-memory one:
// every in-memory test server answers on the same placeholder host, so a client
// built for the front would reach the double instead and skip admission
// entirely. A real listener gives the front its own URL and the double keeps
// its in-memory transport.
type burstGate struct {
	t       *testing.T
	handler *Handler
	pool    *limiter.Pool
	front   *httptest.Server
}

// newBurstGate wires burstGate around u.
func newBurstGate(t *testing.T, u *upstreamtest.Upstream) *burstGate {
	t.Helper()
	table, err := config.Defaults().Table()
	if err != nil {
		t.Fatalf("config.Defaults().Table() = %v, want no error", err)
	}
	if got, want := table.Weight(burstModel), int64(2); got != want {
		t.Fatalf("table.Weight(%q) = %d, want the default %d", burstModel, got, want)
	}
	pool, err := limiter.NewPoolWith(limiter.Options{Capacity: table.Capacity()})
	if err != nil {
		t.Fatalf("limiter.NewPoolWith(capacity %d) = %v, want no error", table.Capacity(), err)
	}
	// A generous start budget: these tests are about the weighted queue, and a
	// request-start shortfall would be a different failure.
	bucket, err := limiter.New(600, 600)
	if err != nil {
		t.Fatalf("limiter.New(600, 600) = %v, want no error", err)
	}
	h := New(Options{
		Proxy:    proxy.New(proxy.Config{Upstream: u.UpstreamURL(t), Transport: u.Client().Transport}),
		Admitter: limiter.NewGate(bucket, pool),
		Budget:   pool,
		Resolve:  NewWeigher(table.Weight, nil).Resolve,
		HoldWarn: -1,
	})
	front := httptest.NewServer(h)
	t.Cleanup(front.Close)
	return &burstGate{t: t, handler: h, pool: pool, front: front}
}

// client returns a client that reaches the front server.
//
// The client does not reuse connections. Under a burst, net/http's keep-alive
// pool hands a fresh request a connection the front server is closing at the
// same moment, and the truncated body surfaces as "unexpected EOF" on roughly
// 1-3% of the requests. That is a client-pool artifact of opening twenty
// connections to one server at once, not something the gate can influence: a
// stock httputil.ReverseProxy in front of a streaming handler reproduces it at
// the same rate. A fresh connection per request keeps a failure here a real
// one.
func (b *burstGate) client() *http.Client {
	c := b.front.Client()
	transport := c.Transport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	cloned := &http.Client{Transport: transport}
	b.t.Cleanup(transport.CloseIdleConnections)
	return cloned
}

// post starts one completion for model and returns once it has finished,
// reading the whole body so the request's slot is released. The result is sent
// on the returned channel, so the caller owns the assertions: t.Fatal is only
// valid on the test goroutine.
func (b *burstGate) post(client *http.Client, model string) <-chan result {
	done := make(chan result, 1)
	go func() {
		resp, err := client.Post(b.front.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(chatBody(model)))
		if err != nil {
			done <- result{err: err}
			return
		}
		defer resp.Body.Close()
		n, err := io.Copy(io.Discard, resp.Body)
		done <- result{status: resp.StatusCode, bytes: n, err: err}
	}()
	return done
}

// result is one finished request.
type result struct {
	status int
	bytes  int64
	err    error
}

// TestHeavyBurstNeverReturns429 is the issue's headline acceptance criterion, end
// to end: 20 concurrent requests, a 5-slot provider double, and not one
// client-visible 429. The double enforces the provider's own slot rule and
// answers 429 immediately when it is over-budget, so any local admission mistake
// shows up as a client 429 rather than as a slow request.
func TestHeavyBurstNeverReturns429(t *testing.T) {
	u := upstreamtest.New(t, upstreamtest.Options{
		Limit:   5,
		Weights: map[string]float64{"glm-5.3:dev": 2},
		Chunks:  2,
	})
	b := newBurstGate(t, u)
	client := b.client()

	results := make([]<-chan result, 0, heavyRequests)
	for range heavyRequests {
		results = append(results, b.post(client, burstModel))
	}
	for _, done := range results {
		r := <-done
		if r.err != nil {
			t.Errorf("POST /v1/chat/completions = error %v, want a streamed 200", r.err)
			continue
		}
		if r.status != http.StatusOK {
			t.Errorf("POST /v1/chat/completions status = %d, want %d", r.status, http.StatusOK)
		}
		if r.bytes == 0 {
			t.Error("POST /v1/chat/completions body is empty, want the streamed chunks")
		}
	}

	stats := u.Stats()
	if stats.Rejected != 0 {
		t.Errorf("provider rejections = %d, want 0: the local queue must absorb every request", stats.Rejected)
	}
	if stats.Accepted != heavyRequests {
		t.Errorf("provider accepted = %d, want %d", stats.Accepted, heavyRequests)
	}
	if stats.Peak > stats.Capacity {
		t.Errorf("provider peak concurrent weight = %v, want <= capacity %v", stats.Peak, stats.Capacity)
	}
	if got := b.pool.InUse(); got != 0 {
		t.Errorf("local InUse after every request finished = %d, want 0", got)
	}
	if got := b.pool.Waiting(); got != 0 {
		t.Errorf("local Waiting after every request finished = %d, want 0", got)
	}
}

// TestModelsAnswersWhileSaturated is the issue's bypass criterion against the
// real stack: with every slot held, GET /v1/models must still answer 200 from the
// provider without waiting for capacity. It uses the real pool, so routing the
// bypass through admission would hang here instead of passing.
func TestModelsAnswersWhileSaturated(t *testing.T) {
	// No Hold here: Hold suspends *every* admitted request, and the bypassed
	// GET /v1/models is proxied to the double, so a held double would never
	// answer it. The budget is saturated on the real pool instead, which is
	// exactly the state the bypass must survive.
	u := upstreamtest.New(t, upstreamtest.Options{
		Limit:   5,
		Weights: map[string]float64{"glm-5.3:dev": 2},
		Chunks:  1,
	})
	b := newBurstGate(t, u)
	client := b.client()

	// Take the whole budget, so any request that went through admission would
	// have to queue.
	ctx := context.Background()
	if err := b.pool.AcquireWith(ctx, b.pool.Capacity(), limiter.PriorityPrimary); err != nil {
		t.Fatalf("pool.AcquireWith(%d) = %v, want admitted", b.pool.Capacity(), err)
	}
	if got := b.pool.InUse(); got != b.pool.Capacity() {
		t.Fatalf("local InUse after filling the budget = %d, want %d", got, b.pool.Capacity())
	}

	// The bypass is answered by the upstream double, which is empty, so the
	// payload proves the request really left the process.
	resp, err := client.Get(b.front.URL + "/v1/models")
	if err != nil {
		t.Fatalf("GET /v1/models while saturated: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read GET /v1/models body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/models while saturated status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	if got := resp.Header.Get(upstreamtest.HeaderMarker); got == "" {
		t.Errorf("GET /v1/models came from the upstream = %q, want the double's marker header", got)
	}
	if !strings.Contains(string(body), upstreamtest.SSEPayload(0)) {
		t.Errorf("GET /v1/models body = %q, want the first streamed payload %q", body, upstreamtest.SSEPayload(0))
	}
	// The bypass took no capacity, took nothing out of the budget, and did not
	// touch the queue: the whole capacity is still held by the direct Acquire.
	if got := b.pool.InUse(); got != b.pool.Capacity() {
		t.Errorf("local InUse after the bypass = %d, want the held capacity %d", got, b.pool.Capacity())
	}
	if got := b.pool.Waiting(); got != 0 {
		t.Errorf("local Waiting after the bypass = %d, want 0", got)
	}
	// The model counter is untouched too: the bypass was never admitted.
	if got := b.handler.slots().Models[burstModel]; got != 0 {
		t.Errorf("/slots models after the bypass = %v, want none for %q", b.handler.slots().Models, burstModel)
	}

	b.pool.Release(b.pool.Capacity())
	if got := b.pool.InUse(); got != 0 {
		t.Errorf("local InUse after releasing the budget = %d, want 0", got)
	}
}

// TestSlotsReportsTheBurst is the observability side of the same burst: while
// requests queue, /slots reports the held capacity, the queue depth and the
// per-model in-flight count, and it answers without admission.
func TestSlotsReportsTheBurst(t *testing.T) {
	hold := make(chan struct{})
	u := upstreamtest.New(t, upstreamtest.Options{
		Limit:   5,
		Weights: map[string]float64{"glm-5.3:dev": 2},
		Chunks:  1,
		// Hold every admitted response, so the burst is observable at a
		// known point instead of racing the double's own completion.
		Hold: hold,
	})
	b := newBurstGate(t, u)
	client := b.client()

	inFlight := b.pool.Capacity() / 2
	var held []<-chan result
	for range inFlight {
		held = append(held, b.post(client, burstModel))
	}
	waitWithin(t, 5*time.Second, func() bool { return b.pool.InUse() == b.pool.Capacity() },
		"the local budget to saturate")
	queued := b.post(client, burstModel)
	waitWithin(t, 5*time.Second, func() bool { return b.pool.Waiting() == 1 },
		"the extra request to queue")

	resp, err := client.Get(b.front.URL + "/slots")
	if err != nil {
		t.Fatalf("GET /slots while saturated: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read GET /slots body: %v", err)
	}
	var got Slots
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("GET /slots body %q is not JSON: %v", body, err)
	}
	if got.InUse != b.pool.Capacity() {
		t.Errorf("GET /slots in_use = %d, want the held capacity %d", got.InUse, b.pool.Capacity())
	}
	if got.Queued != 1 {
		t.Errorf("GET /slots queued = %d, want 1", got.Queued)
	}
	if got.Models[burstModel] != int64(inFlight) {
		t.Errorf("GET /slots models = %v, want %d in flight for %q", got.Models, inFlight, burstModel)
	}

	close(hold)
	for _, done := range append(held, queued) {
		if r := <-done; r.status != http.StatusOK {
			t.Errorf("POST /v1/chat/completions status = %d, want %d", r.status, http.StatusOK)
		}
	}
	// The client sees the end of the body before the handler's deferred finish
	// runs, so the drain is a condition to wait for, not an instant.
	waitWithin(t, 5*time.Second, func() bool {
		return b.pool.InUse() == 0 && b.pool.Waiting() == 0
	}, "the budget to drain after the burst")
	// Every count is gone once the burst finished, so /slots does not keep a
	// model with nothing in flight. A fresh value, because unmarshalling into
	// the previous one would merge its models map instead of replacing it.
	resp, err = client.Get(b.front.URL + "/slots")
	if err != nil {
		t.Fatalf("GET /slots after the burst: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read GET /slots body: %v", err)
	}
	var after Slots
	if err := json.Unmarshal(body, &after); err != nil {
		t.Fatalf("GET /slots body %q is not JSON: %v", body, err)
	}
	if after.InUse != 0 || after.Queued != 0 || len(after.Models) != 0 {
		t.Errorf("GET /slots after the burst = in_use %d, queued %d, models %v; want 0, 0, none",
			after.InUse, after.Queued, after.Models)
	}
}

// TestCancelledQueuedRequestFreesItsPlace proves the cancellation path end to
// end: a request waiting for capacity that gives up leaves the queue without
// consuming a slot.
func TestCancelledQueuedRequestFreesItsPlace(t *testing.T) {
	hold := make(chan struct{})
	u := upstreamtest.New(t, upstreamtest.Options{
		Limit:   5,
		Weights: map[string]float64{"glm-5.3:dev": 2},
		Chunks:  1,
		// Hold every admitted response, so the budget stays full while the
		// extra request queues and is then cancelled.
		Hold: hold,
	})
	b := newBurstGate(t, u)
	client := b.client()

	var held []<-chan result
	for range b.pool.Capacity() / 2 {
		held = append(held, b.post(client, burstModel))
	}
	waitWithin(t, 5*time.Second, func() bool { return b.pool.InUse() == b.pool.Capacity() },
		"the local budget to saturate")

	ctx, cancel := context.WithCancel(context.Background())
	aborted := make(chan error, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			b.front.URL+"/v1/chat/completions", strings.NewReader(chatBody(burstModel)))
		if err != nil {
			aborted <- err
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			aborted <- err
			return
		}
		resp.Body.Close()
		aborted <- nil
	}()
	waitWithin(t, 5*time.Second, func() bool { return b.pool.Waiting() == 1 },
		"the request to queue behind the full budget")

	cancel()
	if err := <-aborted; err == nil {
		t.Error("cancelled queued request returned no error, want the cancellation")
	}
	waitWithin(t, 5*time.Second, func() bool { return b.pool.Waiting() == 0 },
		"the cancelled request to leave the queue")
	if got := b.pool.InUse(); got != b.pool.Capacity() {
		t.Errorf("local InUse after the cancellation = %d, want the held %d", got, b.pool.Capacity())
	}

	close(hold)
	for _, done := range held {
		if r := <-done; r.status != http.StatusOK {
			t.Errorf("POST /v1/chat/completions status = %d, want %d", r.status, http.StatusOK)
		}
	}
	if got := b.pool.InUse(); got != 0 {
		t.Errorf("local InUse after every request finished = %d, want 0", got)
	}
}
