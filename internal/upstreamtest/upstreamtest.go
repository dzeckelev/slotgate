// Package upstreamtest provides an httptest double of the provider API whose
// behaviour RESEARCH.md sections 1, 2.1 and 5.5 describe: a global budget
// measured in slots, where a request holds its weight until its response is
// finished and an over-budget request is rejected immediately with a
// machine-readable 429 instead of being queued.
//
// The double is the shared upstream for the limiter, retry and end-to-end test
// suites (issues #11, #12 and #13), so it lives in its own package rather than
// inside one test file. It is not a test-only back door into slotgate: tests
// reach it over a real transport, as they would reach any upstream.
//
// # Slot rule
//
// The double copies the provider's documented ledger, not slotgate's suggested
// integer-scaled design. A request is admitted when
//
//	slotsInUse + weight <= limit
//
// and rejected with 429 otherwise. A request's weight is Weight(model), rounded
// up; a request with no model weighs MinWeight, which is zero unless the test
// sets it, because RESEARCH.md section 4 exempts a body without a model from
// the budget. The
// provider's observed ledger drift (§2.3) is not simulated: a test that needs
// phantom occupancy injects a 429 with Inject.
//
// Admission happens inside the handler, when the request body has been read,
// so an upstream that is still connecting holds no slot and a request is never
// charged twice. Faults are consumed before the slot check, so an injected 429
// does not depend on the ledger; a 5xx fault is served only for a request the
// slot rule admits, because that is what the provider does under burst: a
// request is charged and then fails, and the slot is free again once the fault
// has been written. A fault with FirstEvent set is not a failure status at all:
// it is a 200 stream whose first event is the fault's bytes, which is how a
// provider that opens a stream and then leads it with garbage is reproduced
// (issue #38).
//
// # Streaming
//
// Every success response is text/event-stream, one chunk per write after the
// headers, so nothing is buffered. Chunk i of every response carries the
// payload SSEChunks+i, and the response headers name the payloads of that
// response, so a client can assert what it should receive without out-of-band
// state. The first chunk is written immediately; chunk i is written after
// i*ChunkDelay.
//
// # Concurrency
//
// Every method is safe to call from any goroutine while requests are in flight,
// so a test can change faults or read statistics while the client runs. A
// request whose context is cancelled is recorded as cancelled and its slot
// released as soon as the handler notices, which a streaming response notices
// at its next chunk.
//
// # Test hooks
//
// Hold and Started make the ledger observable without a timer. Started fires
// when a slot has been charged; Hold then suspends the response until the test
// closes it, so a test can assert InUse and Peak at a known point and release
// the responses when it is done. Neither hook exists in the provider; they are
// the double's own switches and change nothing else.
//
// # Time
//
// The delays are real clocks, and inside synctest.Test the bubble owns them, so
// a test there can assert that a delay happened and that it finished. A test
// running outside a bubble must set Delay and ChunkDelay to zero.
package upstreamtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

// Defaults for an Options field left at zero. A value the provider documents
// (limit, weight, mode) matches RESEARCH.md section 2.1; the rest are small so
// that the double stays fast in tests.
const (
	DefaultLimit       = 5
	DefaultWeight      = 1
	DefaultChunks      = 3
	DefaultServiceMode = "interactive"
)

// SSEChunks is the first payload of every response. Chunk i carries the payload
// SSEChunks+i, so one response's payloads are SSEChunks..SSEChunks+n-1 and a
// client can tell exactly which chunk it received.
const SSEChunks = 1000

// Headers on every response. The marker identifies the double, which a test
// comparing bytes needs in order to know it is not comparing against the real
// provider; the other two name the payloads of the response.
const (
	HeaderMarker     = "X-Upstreamtest-Upstream"
	HeaderFirstChunk = "X-Upstreamtest-First-Chunk"
	HeaderLastChunk  = "X-Upstreamtest-Last-Chunk"
)

// Options configures a double. Every zero value takes the default named on its
// field, so the fields that legitimately want zero (a weight, the delays) take
// a negative value instead.
type Options struct {
	// Limit is the slot budget. Zero means DefaultLimit.
	Limit float64
	// Weights gives a model's weight; a model it does not list uses
	// DefaultWeight.
	Weights map[string]float64
	// DefaultWeight is the weight of a model that Weights does not list. Zero
	// means DefaultWeight; a negative value makes unlisted models weightless.
	DefaultWeight float64
	// MinWeight is the weight of a request with no model. Leave it zero for a
	// request that holds no slot, which is the default; a positive value
	// charges such requests, rounded up.
	MinWeight float64
	// Chunks is the number of SSE chunks in a success response. Zero means
	// DefaultChunks.
	Chunks int
	// Delay is the pause before the response headers. Negative means zero.
	Delay time.Duration
	// ChunkDelay is the pause before each chunk after the first. Negative
	// means zero.
	ChunkDelay time.Duration
	// Hold, when not nil, suspends every admitted request after its slot is
	// charged and before its headers are written, until the channel is closed
	// or the request context ends. Combined with Started it lets a test observe
	// the ledger at a known point without relying on a timer. A nil Hold
	// admits every request immediately.
	Hold <-chan struct{}
	// Started, when not nil, receives once for every request whose slot has
	// just been charged, before Hold and Delay apply. A rejected request or a
	// 429 fault does not signal, because it never takes a slot. The channel
	// must have room for every request the test starts, or the handler blocks
	// on the send.
	Started chan<- struct{}
	// Charged, when not nil, receives once for every request the slot rule
	// admitted, before Faults are consulted: a 5xx fault is charged like any
	// other admitted request. The channel must have room for every request the
	// test starts, or the handler blocks on the send.
	Charged chan<- struct{}
	// Faults are consumed one per request, in order, before the slot check.
	Faults []Fault
	// ServiceMode is reported in the 429 body and the success headers. Empty
	// means DefaultServiceMode.
	ServiceMode string
}

// Fault is one deliberate failure, served in place of a normal response.
type Fault struct {
	// Status is the HTTP status to answer with: 429, 500, 502 or 503 for the
	// provider's documented failures, or anything else a test needs.
	Status int
	// RetryAfter, when positive, is sent as Retry-After in whole seconds,
	// rounded up.
	RetryAfter time.Duration
	// Body overrides the default body, which is FailureBody for 429 and the
	// status text otherwise.
	Body string
	// FirstEvent, when set, serves a 200 text/event-stream response whose
	// first event is these bytes verbatim, followed by the normal chunks. It
	// is how a test reproduces a provider that opens the stream and then sends
	// an error object or garbage as its first event (issue #38).
	//
	// It takes precedence over Status: a fault that sets both is still served
	// as the 200 stream, because a stream is never a rejection, and the
	// request is charged a slot like any other admitted one. Leave Status unset
	// when a test only needs the stream shape.
	FirstEvent string
}

// Event is what one request to the double did, recorded once its handler
// finished. It is a plain value, so a copy stays valid after later requests.
type Event struct {
	Path   string
	Method string
	Header http.Header
	// Model is the model the request body named, or "" when it named none.
	Model string
	// Weight is what the request was charged, rounded up.
	Weight float64
	// Chunks is the number of SSE chunks written.
	Chunks int
	// Status is the status the handler wrote. It is zero when the request was
	// cancelled before any response started.
	Status int
	// Cancelled reports whether the request context ended before the handler
	// finished it.
	Cancelled bool
}

// Stats is a snapshot of the double's accounting.
type Stats struct {
	// Capacity is the slot budget.
	Capacity float64
	// InUse is the weight currently held; it is zero after Close.
	InUse float64
	// Peak is the highest InUse ever observed: the maximum concurrent weight.
	Peak float64
	// Accepted is the number of requests admitted by the slot rule.
	Accepted int
	// Rejected is the number of requests the slot rule turned away with 429.
	Rejected int
	// Cancelled is the number of requests cancelled before their handler
	// finished.
	Cancelled int
}

// Upstream is a running provider double.
type Upstream struct {
	b      *behaviour
	server *httptest.Server
}

// New returns a double and starts it when the test uses it. The server answers
// on an in-memory network, so it needs no port, cannot collide with a parallel
// test and works inside synctest.Test, where the test owns the clock the delays
// run on. The double is closed when t finishes; call Close first to test what a
// client does when the upstream disappears.
func New(t testing.TB, opts Options) *Upstream {
	t.Helper()
	b := newBehaviour(opts)
	srv := httptest.NewTestServer(t, b)
	return &Upstream{b: b, server: srv}
}

// NewHandler returns the double as an http.Handler, for a server that the test
// owns.
func NewHandler(opts Options) http.Handler { return newBehaviour(opts) }

// Client returns an HTTP client whose requests all reach the double. The
// transport is in-memory, so it ignores the environment's proxy settings, and
// calling it is what starts an in-memory server.
func (u *Upstream) Client() *http.Client { return u.server.Client() }

// URL returns a base URL for the double. On the in-memory network any hostname
// reaches it, so the value is a stable name rather than an address; slotgate's
// upstream setting is URL+"/v1".
func (u *Upstream) URL() string {
	_ = u.Client()
	return u.server.URL
}

// UpstreamURL returns URL()+"/v1" parsed as a URL, which is the shape a proxy
// base URL needs.
func (u *Upstream) UpstreamURL(t testing.TB) *url.URL {
	t.Helper()
	base, err := url.Parse(u.URL() + "/v1")
	if err != nil {
		t.Fatalf("parse upstream URL %q: %v", u.URL()+"/v1", err)
	}
	return base
}

// Close stops the double and finishes its handlers, so Stats is final
// afterwards. Calling it twice is safe.
func (u *Upstream) Close() { u.server.Close() }

// Handler returns the double as an http.Handler.
func (u *Upstream) Handler() http.Handler { return u.b }

// Limit returns the slot budget.
func (u *Upstream) Limit() float64 { return u.b.limit }

// Weight returns the weight the double charges model.
func (u *Upstream) Weight(model string) float64 { return u.b.weight(model) }

// SetFaults replaces the fault script, abandoning the faults not yet consumed.
func (u *Upstream) SetFaults(faults ...Fault) { u.b.setFaults(faults) }

// Inject appends faults to the script.
func (u *Upstream) Inject(faults ...Fault) { u.b.inject(faults) }

// RemainingFaults returns the faults not yet consumed.
func (u *Upstream) RemainingFaults() []Fault { return u.b.remainingFaults() }

// Stats returns the accounting snapshot.
func (u *Upstream) Stats() Stats { return u.b.stats() }

// Events returns every recorded request in completion order.
func (u *Upstream) Events() []Event { return u.b.events() }

// LastEvent returns the most recently completed request. It fails the test when
// no request has completed, which is always a test bug.
func (u *Upstream) LastEvent(t testing.TB) Event {
	t.Helper()
	events := u.Events()
	if len(events) == 0 {
		t.Fatalf("LastEvent() = no completed request, want one")
	}
	return events[len(events)-1]
}

// Reset clears the accounting, the event log and the fault script. InUse is
// kept, because it describes requests that are still in flight.
func (u *Upstream) Reset() { u.b.reset() }

// SSEPayload returns the payload of chunk i.
func SSEPayload(i int) string { return strconv.Itoa(SSEChunks + i) }

// ErrorFirstEvent is the first event of a stream the provider opens and then
// fails: a JSON error object and no model output. A test uses it as
// Fault.FirstEvent to reproduce the shape that surfaced as "Invalid stream
// event" in the client (issue #38).
const ErrorFirstEvent = `data: {"error":{"message":"upstream failed","type":"error","code":500}}` + "\n\n"

// MalformedFirstEvent is the first event of a stream whose data line is not
// JSON at all.
const MalformedFirstEvent = "data: {not json\n\n"

// Payloads returns the payloads of the chunks of a response with n chunks.
func Payloads(n int) []string {
	out := make([]string, 0, max(n, 0))
	for i := range n {
		out = append(out, SSEPayload(i))
	}
	return out
}

// SuccessPayloads returns the payloads of a success response for a double with
// these Options.
func SuccessPayloads(opts Options) []string {
	n := opts.Chunks
	if n <= 0 {
		n = DefaultChunks
	}
	return Payloads(n)
}

// FailureBody returns the 429 body documented in RESEARCH.md section 2.2, with
// the numbers of the current rejection:
//
//	{"error":{"message":...,"type":"rate_limit_exceeded",
//	 "code":"concurrency_limit_exceeded","limit":5,"slots_requested":2,
//	 "slots_in_use":4,"service_mode":"interactive","limit_hits":2}}
//
// limitHits counts the rejections of this double, so a test can tell a replay
// from the provider's own counter.
func FailureBody(limit, slotsRequested, slotsInUse float64, mode string, limitHits int) string {
	body := map[string]any{
		"error": map[string]any{
			"message":         failureMessage(limit, slotsRequested, mode),
			"type":            "rate_limit_exceeded",
			"code":            "concurrency_limit_exceeded",
			"limit":           limit,
			"slots_requested": slotsRequested,
			"slots_in_use":    slotsInUse,
			"service_mode":    mode,
			"limit_hits":      limitHits,
		},
	}
	// Every value is a string, float or int, so Marshal cannot fail.
	data, err := json.Marshal(body)
	if err != nil {
		panic(fmt.Sprintf("upstreamtest: marshal 429 body: %v", err))
	}
	return string(data)
}

// failureMessage reproduces the provider's wording.
func failureMessage(limit, requested float64, mode string) string {
	return fmt.Sprintf("Concurrency limit exceeded: your plan currently allows %s concurrent slot(s) "+
		"(service mode: %s). Requests to this model use %s slot(s). "+
		"Wait for an in-flight request to finish and retry.",
		number(limit), mode, number(requested))
}

// number formats a slot count the way the provider's JSON does: no trailing
// zeros.
func number(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

// behaviour is the double's handler: the accounting and the fault script.
type behaviour struct {
	limit         float64
	weights       map[string]float64
	defaultWeight float64
	minWeight     float64
	chunks        int
	delay         time.Duration
	chunkDelay    time.Duration
	mode          string
	hold          <-chan struct{}
	started       chan<- struct{}
	charged       chan<- struct{}

	mu        sync.Mutex
	faults    []Fault
	hits      int
	inUse     float64
	peak      float64
	accepted  int
	rejected  int
	cancelled int
	log       []Event
}

func newBehaviour(opts Options) *behaviour {
	b := &behaviour{
		limit:         defaultFloat(opts.Limit, DefaultLimit),
		weights:       cloneWeights(opts.Weights),
		defaultWeight: defaultFloat(opts.DefaultWeight, DefaultWeight),
		minWeight:     opts.MinWeight,
		chunks:        max(defaultInt(opts.Chunks, DefaultChunks), 1),
		delay:         max(opts.Delay, 0),
		chunkDelay:    max(opts.ChunkDelay, 0),
		mode:          defaultString(opts.ServiceMode, DefaultServiceMode),
		hold:          opts.Hold,
		started:       opts.Started,
		charged:       opts.Charged,
		faults:        slices.Clone(opts.Faults),
	}
	return b
}

// defaultFloat is the Options rule for floats: only zero means the default, so
// a negative value is kept.
func defaultFloat(v, def float64) float64 {
	if v == 0 {
		return def
	}
	return v
}

func defaultInt(v, def int) int {
	if v == 0 {
		return def
	}
	return v
}

func defaultString(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func cloneWeights(m map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// weight returns the charge for model, rounded up as the provider's ledger
// does. It does not lock: the weight table never changes after construction.
func (b *behaviour) weight(model string) float64 {
	if model == "" {
		return charge(b.minWeight)
	}
	w, ok := b.weights[model]
	if !ok {
		w = b.defaultWeight
	}
	return charge(w)
}

// charge rounds a weight up the way the provider's ledger does, and treats a
// non-positive weight as weightless.
func charge(w float64) float64 {
	if w <= 0 {
		return 0
	}
	return math.Ceil(w)
}

// ServeHTTP runs one request: consume a fault or take a slot, then answer. It
// records the request on every path that reaches the handler.
func (b *behaviour) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		// A truncated body is the client's fault; the provider answers 400 and
		// is not charged a slot for it.
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	ev := Event{
		Path:   r.URL.Path,
		Method: r.Method,
		Header: r.Header.Clone(),
		Model:  modelOf(body),
	}
	ev.Weight = b.weight(ev.Model)

	// A 429 fault stands in for the provider rejecting a request it never
	// charged, so it is consumed before the slot rule. Anything else is an
	// answer to a request the provider did admit. A FirstEvent fault is a 200
	// stream, so it is never a rejection: it wins over Status and is served
	// after the slot is charged, which is why the condition below excludes it.
	fault, hasFault := b.nextFault()
	if hasFault && fault.Status == http.StatusTooManyRequests && fault.FirstEvent == "" {
		b.serveFault(w, ev, fault)
		return
	}
	if !b.acquire(ev.Weight) {
		if hasFault {
			// The slot rule answers first, as it does at the provider: the
			// fault stays queued for the next request.
			b.requeue(fault)
		}
		b.serveRejection(w, ev)
		return
	}
	if b.charged != nil {
		b.charged <- struct{}{}
	}
	defer b.release(ev.Weight)

	if hasFault && fault.FirstEvent != "" {
		// A success response with a chosen first event, then the normal
		// chunks: the provider opened the stream and led with garbage.
		b.writeStream(w, r, &ev, fault.FirstEvent)
		b.record(ev, ev.Cancelled)
		return
	}
	if hasFault {
		b.serveFault(w, ev, fault)
		return
	}
	if b.started != nil {
		b.started <- struct{}{}
	}
	if !b.waitHold(r) {
		b.record(ev, true)
		return
	}
	if !sleep(r.Context(), b.delay) {
		b.record(ev, true)
		return
	}
	b.writeStream(w, r, &ev, "")
	b.record(ev, ev.Cancelled)
}

// waitHold blocks while the test holds the response and reports whether the
// request survived: it returns true when the hold is open or absent, false when
// the context ended first.
func (b *behaviour) waitHold(r *http.Request) bool {
	if b.hold == nil {
		return r.Context().Err() == nil
	}
	select {
	case <-b.hold:
		return true
	case <-r.Context().Done():
		return false
	}
}

// writeStream writes the SSE headers and chunks, updating ev as it goes.
//
// Every write is flushed. net/http wraps the response in a bufio.Writer of a
// few kilobytes, so without a flush the entire body would sit in that buffer
// and reach the client only when the handler returns: the double would then
// hide the incremental delivery it exists to reproduce, and a mid-stream write
// error would stay invisible until the end.
func (b *behaviour) writeStream(w http.ResponseWriter, r *http.Request, ev *Event, first string) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set(HeaderMarker, "true")
	h.Set(HeaderFirstChunk, strconv.Itoa(SSEChunks))
	h.Set(HeaderLastChunk, strconv.Itoa(SSEChunks+b.chunks-1))
	h.Set("X-RateLimit-Limit", "20")
	h.Set("X-Electronhub-Service-Mode", b.mode)
	w.WriteHeader(http.StatusOK)
	ev.Status = http.StatusOK

	// The controller is what reaches the underlying flusher through any
	// middleware wrapper; a ResponseWriter without one reports an error instead
	// of being ignored.
	rc := http.NewResponseController(w)
	if err := rc.Flush(); err != nil {
		// The client is gone before the first chunk.
		ev.Cancelled = true
		return
	}

	for i := range b.chunks {
		if i > 0 && !sleep(r.Context(), b.chunkDelay) {
			ev.Cancelled = true
			return
		}
		chunk := sseChunk(i, b.chunks)
		if i == 0 && first != "" {
			chunk = first
		}
		if _, err := io.WriteString(w, chunk); err != nil {
			// The connection is gone: the client cancelled or the server is
			// closing. No further chunk can be delivered.
			ev.Cancelled = true
			return
		}
		ev.Chunks++
		if err := rc.Flush(); err != nil {
			// The chunk was accepted but cannot be delivered, which is a
			// cancellation like any other: stop rather than sleep on a dead
			// connection.
			ev.Cancelled = true
			return
		}
	}
}

// sseChunk renders chunk i as one complete SSE event. The payload is the only
// varying part, so a client can verify it byte for byte.
func sseChunk(i, total int) string {
	return fmt.Sprintf("event: content_block_delta\ndata: {\"i\":%d,\"of\":%d,\"payload\":%q}\n\n", i, total, SSEPayload(i))
}

// serveFault answers with an injected failure. A 429 holds no slot: the fault
// stands in for the provider's rejection. Any other status is an answer to an
// admitted request, so its slot is held for the fault's own write and given back
// where the caller acquired it.
func (b *behaviour) serveFault(w http.ResponseWriter, ev Event, f Fault) {
	inUse, hits := b.occupancy()
	body := f.Body
	if body == "" {
		body = defaultFaultBody(f.Status, b.limit, ev.Weight, inUse, b.mode, hits)
	}
	ev.Status = f.Status
	if f.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(f.RetryAfter.Seconds()))))
	}
	w.Header().Set(HeaderMarker, "true")
	w.Header().Set("Content-Type", "application/json")
	b.record(ev, false)
	w.WriteHeader(f.Status)
	// The client may already be gone; the fault still counts as served.
	_, _ = io.WriteString(w, body)
}

// serveRejection answers 429 when the slot rule turns the request away.
func (b *behaviour) serveRejection(w http.ResponseWriter, ev Event) {
	inUse, hits := b.reject()
	ev.Status = http.StatusTooManyRequests
	w.Header().Set(HeaderMarker, "true")
	w.Header().Set("Content-Type", "application/json")
	b.record(ev, false)
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = io.WriteString(w, FailureBody(b.limit, ev.Weight, inUse, b.mode, hits))
}

// defaultFaultBody is the body of a fault that does not carry its own: the
// documented 429 body for 429, the status text for anything else.
func defaultFaultBody(status int, limit, requested, inUse float64, mode string, hits int) string {
	if status == http.StatusTooManyRequests {
		return FailureBody(limit, requested, inUse, mode, hits)
	}
	return http.StatusText(status)
}

// sleep waits for d and reports whether the context survived the wait. Inside
// a synctest bubble this uses the fake clock; otherwise it blocks for real.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// acquire takes weight from the budget and reports whether it was free. A
// weightless request always fits and holds nothing.
func (b *behaviour) acquire(weight float64) bool {
	if weight <= 0 {
		b.accept()
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.inUse+weight > b.limit {
		return false
	}
	b.inUse += weight
	b.peak = max(b.peak, b.inUse)
	b.accepted++
	return true
}

// release returns weight to the budget. It is deferred at the acquire site.
func (b *behaviour) release(weight float64) {
	if weight <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inUse -= weight
}

// accept counts a success that took no slot.
func (b *behaviour) accept() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.accepted++
}

// reject counts a 429 and returns the occupancy it reports with the rejection
// number its body carries.
func (b *behaviour) reject() (inUse float64, hits int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rejected++
	b.hits++
	return b.inUse, b.hits
}

// occupancy returns the current weight and the rejection count without
// recording anything.
func (b *behaviour) occupancy() (inUse float64, hits int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inUse, b.hits
}

// record appends the finished request. A cancelled request also counts, so a
// test can assert that the double saw the client go away.
func (b *behaviour) record(ev Event, cancelled bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ev.Cancelled = cancelled
	if cancelled {
		b.cancelled++
	}
	b.log = append(b.log, ev)
}

func (b *behaviour) nextFault() (Fault, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.faults) == 0 {
		return Fault{}, false
	}
	f := b.faults[0]
	b.faults = b.faults[1:]
	return f, true
}

// requeue puts an unconsumed fault back at the head of the script.
func (b *behaviour) requeue(f Fault) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults = append([]Fault{f}, b.faults...)
}

func (b *behaviour) setFaults(faults []Fault) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults = slices.Clone(faults)
}

func (b *behaviour) inject(faults []Fault) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults = append(b.faults, faults...)
}

func (b *behaviour) remainingFaults() []Fault {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.faults)
}

func (b *behaviour) stats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Stats{
		Capacity:  b.limit,
		InUse:     b.inUse,
		Peak:      b.peak,
		Accepted:  b.accepted,
		Rejected:  b.rejected,
		Cancelled: b.cancelled,
	}
}

func (b *behaviour) events() []Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.log)
}

// reset clears the accounting and the event log. InUse is deliberately kept: it
// reflects requests that are still in flight.
func (b *behaviour) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults = nil
	b.hits = 0
	b.peak = b.inUse
	b.accepted = 0
	b.rejected = 0
	b.cancelled = 0
	b.log = nil
}

// modelOf reads the model field of an OpenAI request body. It decodes only that
// one field: the double never inspects message content.
func modelOf(body []byte) string {
	if len(bytes.TrimSpace(body)) == 0 {
		return ""
	}
	var probe struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return ""
	}
	return probe.Model
}
