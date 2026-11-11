// Package gate serves slotgate's /v1 surface: admission through the limiter,
// then the pass-through proxy, plus the local /slots report.
//
// Admission is a single seam. internal/limiter.Gate is the implementation that
// chains the limits in RESEARCH.md section 5.4 order (a request-start token
// first, then the weighted slot) and returns a release the caller runs once the
// response body has been fully streamed or closed (section 5.1). The seam is an
// interface declared here, as the consumer, so the proxy can be served before
// the limiter is wired in and tests can substitute a double.
//
// /slots and /healthz are local state and are answered without admission, so
// they stay reachable while the slot budget is saturated (RESEARCH.md section
// 8). The /v1/models endpoint bypasses admission entirely.
package gate

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"slotgate/internal/limiter"
)

// An admitter applies slotgate's admission limits and owns the release of
// whatever capacity the request holds.
type admitter interface {
	// Acquire blocks until the request is admitted or ctx is cancelled.
	//
	// waited is how long the request queued for capacity, which is logged as
	// waited_ms (RESEARCH.md section 5.3).
	//
	// The capacity outlives this call, so the returned release is the new
	// owner of any derived context: the caller must call it exactly once, after
	// the response body has been consumed or closed.
	Acquire(ctx context.Context, weight int64, priority limiter.Priority) (release func(), waited time.Duration, err error)
	// Reacquire takes only the weighted slot, for a retry after a backoff. The
	// request already consumed its start token on the first attempt, so a
	// retry must not wait for another one (RESEARCH.md sections 5.4 and 5.5).
	// It re-admits at priority, the one the request started with, so a retry
	// never overtakes waiters of its own kind.
	Reacquire(ctx context.Context, weight int64, priority limiter.Priority) (release func(), err error)
}

// Request is what admission resolved from a request: the model named in its
// body, if any, the scaled slot weight it consumes, and its admission priority
// from the optional request-kind header (RESEARCH.md section 5.6).
type Request struct {
	// Model is the client model name, or "" when the request names none.
	Model string
	// Weight is the scaled slot weight; 0 means the request must not queue.
	Weight int64
	// Priority is the admission priority. The zero value is
	// limiter.PriorityPrimary, so a request without the header competes for
	// capacity exactly as it did before the header existed.
	Priority limiter.Priority
}

// A Budget reports the weighted slot budget that /slots exposes. It is
// implemented by limiter.Pool and must be safe for concurrent use.
type Budget interface {
	// Capacity is the scaled slot capacity.
	Capacity() int64
	// InUse is the weighted capacity currently held.
	InUse() int64
	// Waiting is the number of requests queued for capacity.
	Waiting() int64
	// OldestWait is how long the earliest still-queued request has waited.
	OldestWait() time.Duration
}

// Options configures a Handler.
type Options struct {
	// Proxy is the pass-through proxy; it is required.
	Proxy http.Handler
	// Logger records admission failures and one line per proxied request. A
	// nil Logger discards them.
	Logger *slog.Logger
	// Admitter, when non-nil, must admit the request before it is forwarded.
	Admitter admitter
	// Budget, when non-nil, is served at /slots. A nil Budget serves no
	// /slots route; when set, the report is never admitted.
	Budget Budget
	// Calibration, when non-nil, adds the provider's 429 signals to /slots
	// (RESEARCH.md section 8). NewCalibration supplies the implementation the
	// retry layer writes to; a nil Calibration reports the "not seen yet"
	// state, zero.
	Calibration Calibration
	// Resolve reports the model and scaled slot weight of a request. It must
	// return weight 0 for requests that must not queue, such as GETs and
	// bodies without a model. A nil Resolve treats every request as weight 0,
	// i.e. unlimited. The model it reports is only used for the request log.
	Resolve func(r *http.Request) Request
	// HoldWarn is how long a request may hold its slot before a WARN is logged
	// (RESEARCH.md section 5.2). Zero means DefaultHoldWarn; a negative value
	// disables the warning, for tests and short-lived runs.
	HoldWarn time.Duration
	// Retry, when its Attempts exceed 1, retries provider 429/5xx failures
	// internally before any of the response reaches the client (RESEARCH.md
	// section 5.5). The zero value forwards the first response.
	Retry Retry
}

// Handler is slotgate's HTTP entry point: it admits a request, then streams it
// through the proxy.
type Handler struct {
	proxy       http.Handler
	logger      *slog.Logger
	admitter    admitter
	budget      Budget
	calibration Calibration
	resolve     func(r *http.Request) Request
	// hold is the slot-hold watchdog; nil when it is disabled.
	hold  *watchdog
	retry Retry

	// models counts admitted requests per model. The mutex is only taken on
	// the admission and release paths, never while streaming.
	mu     sync.Mutex
	models map[string]int64

	// replayCapped counts requests whose body was too large to hold for a
	// retry, so they were served with the retry disabled. It drives a WARN that
	// is emitted on the first occurrence and then periodically, following the
	// weigher's peek-bound warning: the downgrade is rare but consequential.
	replayCapped atomic.Int64
}

// New returns a Handler that serves /v1/* through opt.Proxy.
func New(opt Options) *Handler {
	logger := opt.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	resolve := opt.Resolve
	if resolve == nil {
		resolve = func(*http.Request) Request { return Request{} }
	}
	holdWarn := opt.HoldWarn
	if holdWarn == 0 {
		holdWarn = DefaultHoldWarn
	}
	return &Handler{
		proxy:       opt.Proxy,
		logger:      logger,
		admitter:    opt.Admitter,
		budget:      opt.Budget,
		calibration: opt.Calibration,
		resolve:     resolve,
		hold:        newWatchdog(holdWarn, logger),
		retry:       opt.Retry,
		models:      make(map[string]int64),
	}
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// /slots is local state: every method is answered here so a non-GET can
	// never fall through to the proxy and reach the provider.
	if r.URL.Path == "/slots" && h.budget != nil {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		h.report(w)
		return
	}
	if bypass(r.URL.Path) {
		// /v1/models carries no model and holds no slot, so it is forwarded
		// without a per-request line: the log contract is about model requests.
		h.proxy.ServeHTTP(w, r)
		return
	}

	release, req, waited, ok := h.admit(w, r)
	if !ok {
		return
	}
	// lease owns the slot across retries; the deferred release below is only a
	// safety net for a return that skipped the retry loop.
	lease := newSlotLease(req.Weight, req.Priority, release, nil)
	if h.admitter != nil {
		lease.reacquire = h.admitter.Reacquire
	}
	if req.Weight > 0 {
		h.holdRequest(req.Model)
		// Release after the proxy returns, which is once the response body has
		// been streamed or closed: a slot must cover the whole SSE stream, not
		// only the response headers (RESEARCH.md section 5.1). The deferred
		// finish is the release on every path, including a client that
		// disconnects mid-stream (`r.Context()`) and a panic in the proxy. The
		// lease releases exactly once whether the retry loop gave the slot back
		// for a backoff or not.
		defer h.finish(req.Model, lease.releaseSlot)
		// The watchdog follows the slot, not the request: a retry that waits
		// out a backoff holds no capacity, so that wait must not count toward
		// the threshold. lease.watch arms it on acquire and disarms it on
		// release. It warns about a hold that outlives the threshold and never
		// releases capacity itself. A weightless request holds no slot, so it
		// is not watched.
		defer h.watchHold(lease, req, r)()
	} else {
		defer lease.releaseSlot()
	}

	rec := &recorder{ResponseWriter: w}
	upstreamStart := time.Now()
	// attempts is counted by forward as each upstream attempt starts, so the
	// ledger line stays honest on the panic path too: serveProxy recovers a
	// proxy panic and answers 502, and the attempts already made are still
	// reported.
	var attempts int
	h.serveProxy(r, rec, func() { h.forward(r, rec, lease, &attempts) })
	h.logRequest(r, req, rec, waited, time.Since(upstreamStart), attempts)
}

// forward sends the request upstream, retrying provider failures that happened
// before any response byte reached the client (RESEARCH.md section 5.5). It
// counts every attempt it starts in *attempts as it goes, not on return, so a
// panic inside the proxy still leaves the true count for the request log.
//
// Every attempt that ends in a retryable failure gives the weighted slot back
// before the backoff and takes it again afterwards, so a request waiting to
// retry does not hold capacity another request could use.
//
// The whole absorb window is bounded twice: by the attempt count, and by
// Retry.MaxTotal measured from the first attempt. The budget is consulted twice
// per retry, because the client's wait has two parts: the backoff, and the
// re-admission that follows it. A wait that would not fit the remaining budget is
// not made, and a slot that only came free after the budget ran out is given back
// rather than used, so no attempt starts past the budget. The re-admission itself
// is not bounded by it: while the retry queues for capacity the answer waits for
// the slot, bounded only by the client's context, so that path can answer past the
// budget (issue #32).
//
// A request body too large to hold for replay is served with a single attempt
// and its body streamed untouched, and an honoured Retry-After is clamped to the
// retry's ceiling so a misbehaving upstream cannot pin the request indefinitely.
func (h *Handler) forward(r *http.Request, rec *recorder, lease *slotLease, attempts *int) {
	maxAttempts := h.retry.attempts()
	if maxAttempts < 2 {
		// No retry: stream the response straight through, exactly as the
		// pass-through proxy does.
		*attempts++
		h.proxy.ServeHTTP(rec, r)
		return
	}

	replay, err := newBodyReplay(r, h.retry.maxBodyBytes())
	if err != nil {
		h.logger.Info("request body unreadable", "method", r.Method, "path", r.URL.Path, "error", err)
		http.Error(rec, "read request body", http.StatusBadRequest)
		return
	}
	if replay.capped {
		// The body is too large to hold, so it cannot be replayed: serve the
		// request with the retry disabled and its body streamed untouched,
		// exactly as the no-retry path does. The alternative, buffering it
		// anyway, would let the traffic the weigher exempts from queueing pin
		// unbounded memory.
		h.warnReplayCapped(r)
		*attempts++
		h.proxy.ServeHTTP(rec, r)
		return
	}

	// deadline is the end of the absorb window, or the zero time when the
	// configuration asks for no ceiling. It is measured from the first attempt,
	// so the budget covers the attempts themselves as well as the waits.
	var deadline time.Time
	if total := h.retry.maxTotal(); total > 0 {
		deadline = time.Now().Add(total)
	}

	for attempt := 1; ; attempt++ {
		replay.rewind(r)
		aw := newAttemptWriter(rec)
		*attempts++
		h.attempt(aw, r)
		// A 200 SSE attempt that never produced a complete event is a stream
		// with nothing in it, which is the same garbage as an invalid first
		// event: no byte reached the client, so it is retried the same way.
		aw.abortGate()
		if !aw.retryable() {
			// Either the attempt was committed as it streamed, or it is a 429
			// for a reason other than the capacity rejection: forward the
			// provider's answer unchanged instead of absorbing it.
			aw.forward()
			return
		}

		failure := aw.code
		lease.releaseSlot()
		h.calibrate(failure, aw.body.Bytes())
		if aw.gateFailed {
			h.absorbStream(r, attempt)
		}
		// next is the wait this retry would make, and the wait the client is
		// told to use if this attempt is the last one: OpenCode's own retry then
		// follows the provider's cadence instead of hitting the outage again
		// immediately, which is what paused a session for good (issue #32).
		next := h.nextWait(r, aw, attempt)
		if attempt >= maxAttempts {
			// Retries exhausted: the client answers with a single response
			// that names the attempt count, in the provider's JSON error shape.
			h.writeFailure(rec, aw, attempt, "slotgate_retries_exhausted", next)
			return
		}
		if !deadline.IsZero() {
			if remaining := time.Until(deadline); remaining <= 0 || next > remaining {
				// The wait does not fit the absorb budget, so the request
				// answers now with the wait the client should use instead of
				// burning the rest of the window on a provider that is down.
				h.logger.Info("retry budget exhausted", "method", r.Method, "path", r.URL.Path,
					slog.Int("attempt", attempt), slog.Int("attempts", maxAttempts),
					slog.Int64("retry_after_ms", next.Milliseconds()),
					slog.Int64("remaining_ms", max(remaining, 0).Milliseconds()))
				h.writeFailure(rec, aw, attempt, "slotgate_retry_budget_exhausted", next)
				return
			}
		}
		if err := wait(r.Context(), next); err != nil {
			// The client is gone; the write below fails harmlessly, and the
			// answer still names how far the request got.
			h.logger.Info("retry abandoned", "method", r.Method, "path", r.URL.Path, "error", err)
			h.writeFailure(rec, aw, attempt, "slotgate_retry_abandoned", 0)
			return
		}
		if err := lease.acquireSlot(r.Context()); err != nil {
			h.logger.Info("retry not admitted", "method", r.Method, "path", r.URL.Path, "error", err)
			h.writeFailure(rec, aw, attempt, "slotgate_retry_abandoned", 0)
			return
		}
		if !deadline.IsZero() && time.Until(deadline) <= 0 {
			// The slot was free only after the budget ran out: several requests
			// retrying through one outage can wait here for minutes. Starting
			// another attempt now would overrun the documented bound by the
			// whole re-acquire wait, so the window is re-checked here and the
			// request answers instead of being issued again.
			lease.releaseSlot()
			h.logger.Info("retry budget exhausted", "method", r.Method, "path", r.URL.Path,
				slog.Int("attempt", attempt), slog.Int("attempts", maxAttempts),
				slog.String("stage", "reacquire"))
			h.writeFailure(rec, aw, attempt, "slotgate_retry_budget_exhausted", 0)
			return
		}
		message := "retrying upstream failure"
		if aw.gateFailed {
			message = "retrying invalid stream"
		}
		h.logger.Info(message, "method", r.Method, "path", r.URL.Path,
			"status", failure, slog.Int("attempt", attempt), slog.Int("attempts", maxAttempts))
	}
}

// attempt runs one upstream attempt and turns the reverse proxy's deliberate
// abort panic into a gate failure while a 200 SSE attempt is still held. A
// stream that dies before its first event sent the client nothing, so it is as
// retryable as an invalid first event; every other panic, and every abort after
// the attempt committed, propagates exactly as before.
func (h *Handler) attempt(aw *attemptWriter, r *http.Request) {
	defer func() {
		p := recover()
		if p == nil {
			return
		}
		if p == http.ErrAbortHandler && aw.gate {
			aw.abortGate()
			return
		}
		panic(p)
	}()
	h.proxy.ServeHTTP(aw, r)
}

// absorbStream records a 200 SSE attempt the gate rejected before any byte
// reached the client, and logs why the retry was made.
func (h *Handler) absorbStream(r *http.Request, attempt int) {
	h.logger.Warn("absorbed invalid stream", "method", r.Method, "path", r.URL.Path,
		slog.Int("attempt", attempt))
	if h.calibration == nil {
		return
	}
	if obs, ok := h.calibration.(observer); ok {
		obs.observeStream()
	}
}

// calibrate records a retryable failure: a 429 feeds the provider signals and,
// when its body disagrees with the local budget, a calibration warning. A body
// without the provider's slot fields still counts as an absorbed 429, but
// carries no numbers to compare.
func (h *Handler) calibrate(status int, body []byte) {
	if status != http.StatusTooManyRequests || h.calibration == nil {
		return
	}
	obs, ok := h.calibration.(observer)
	if !ok {
		return
	}
	report, reportOK := parseProviderReport(body)
	obs.observe(report, reportOK)
}

// warnReplayCapped reports a request whose body was too large to hold for a
// retry. The WARN is emitted on the first occurrence and then every thousandth,
// like the weigher's peek-bound warning: the downgrade is rare but
// consequential, so it must be visible without a line per request. No body
// content and no header value is logged.
func (h *Handler) warnReplayCapped(r *http.Request) {
	n := h.replayCapped.Add(1)
	if n != 1 && n%1000 != 0 {
		return
	}
	h.logger.Warn("request body beyond replay bound, retry disabled",
		slog.String("method", r.Method),
		slog.String("path", r.URL.Path),
		slog.Int("replay_bytes", h.retry.maxBodyBytes()),
		slog.Int64("not_replayable_total", n))
}

// writeFailure answers the client once, with the provider's status, after an
// attempt that cannot be retried further or cannot be retried at all. The body
// names the attempt count and, when the provider's body carried them, its slot
// numbers, so a failure is diagnosable from the client side. It never forwards
// the provider's bytes: the response is slotgate's own JSON error, and only what
// the provider said about the failure is carried over. The provider's body
// framing headers go with its body, so the answer describes itself correctly.
//
// A positive retryAfter becomes a Retry-After header on the answer: it is the
// wait slotgate would have served next, so the client's own retry chain follows
// the provider's cadence instead of retrying immediately into the same outage
// (issue #32). Any Retry-After the attempt itself carried is dropped first: the
// value must be the one slotgate decided on, clamped and jittered, never the
// provider's raw header, which an unclamped `86400` would otherwise smuggle past
// the ceiling on the paths that answer with no hint at all.
func (h *Handler) writeFailure(rec *recorder, aw *attemptWriter, attempts int, kind string, retryAfter time.Duration) {
	body := failureBody(aw, attempts, kind)
	header := rec.Header()
	commitHeader(header, aw.header)
	// The body is slotgate's own plain JSON, not the provider's bytes, so the
	// provider's framing headers would misdescribe it: Content-Length would
	// measure a body that was replaced, and Content-Encoding would tell the
	// client to decompress a body that was never compressed (the provider's
	// error may have been gzip when the client asked for that encoding).
	header.Del("Content-Length")
	header.Del("Content-Encoding")
	header.Set("Content-Type", "application/json")
	header.Del("Retry-After")
	if retryAfter > 0 {
		header.Set("Retry-After", retryAfterHeader(retryAfter))
	}
	status := aw.code
	if aw.gateFailed {
		// A stream slotgate never committed is not the client's answer: a 200
		// would make the client parse slotgate's JSON error as an SSE stream
		// and fail again, which is the very symptom this gate exists to stop.
		status = http.StatusBadGateway
	}
	rec.WriteHeader(status)
	if _, err := rec.Write(body); err != nil {
		// The client is gone; the failed write needs no further handling.
		return
	}
}

// failureBody is the JSON body of a retried-and-failed answer.
func failureBody(aw *attemptWriter, attempts int, kind string) []byte {
	errorFields := map[string]any{
		"type":     kind,
		"attempts": attempts,
	}
	if report, ok := parseProviderReport(aw.body.Bytes()); ok {
		errorFields["code"] = report.Code
		errorFields["limit"] = report.Limit
		errorFields["slots_requested"] = report.SlotsRequested
		errorFields["slots_in_use"] = report.SlotsInUse
	}
	payload := map[string]any{"error": errorFields}
	data, err := json.Marshal(payload)
	if err != nil {
		// Every value is a string, a float or an int, so Marshal cannot fail.
		return []byte(fmt.Sprintf(`{"error":{"type":%q}}`, kind))
	}
	return data
}

// admit resolves the request, admits it and returns the release for the caller
// to defer, the resolved request, and the queue wait the admitter measured. It
// reports false when it has already answered the client.
func (h *Handler) admit(w http.ResponseWriter, r *http.Request) (release func(), req Request, waited time.Duration, ok bool) {
	// A nil admitter queues nothing, so the body is not read at all: only a
	// real admission needs a weight.
	if h.admitter == nil {
		return func() {}, Request{}, 0, true
	}
	// The weight lives in the body, so the model must be read before the
	// request can be queued. Ordering is deliberate here rather than incidental:
	// accept the upload first, then peek, then acquire, then forward.
	h.acceptUpload(w, r)

	req = h.resolve(r)
	if req.Weight <= 0 {
		return func() {}, req, 0, true
	}
	release, waited, err := h.admitter.Acquire(r.Context(), req.Weight, req.Priority)
	if err != nil {
		h.abort(w, r, err)
		return nil, req, 0, false
	}
	return release, req, waited, true
}

// acceptUpload answers an Expect: 100-continue offer before the body is peeked.
//
// net/http would otherwise send the 100 itself on the first body read, at a
// point the handler does not control. Sending it here makes the cost explicit:
// slotgate promises the client exactly one upload, and the read that follows is
// bounded by the weigher's peek bound, so the bytes held while the request
// waits for a slot are capped. The alternative, queueing before reading, cannot
// work because the body is what determines the weight. The unread remainder
// stays in the socket, where the kernel applies backpressure, instead of in
// slotgate's memory.
//
// The 1xx is informational and does not commit the response (net/http sends it
// immediately and leaves the status unset), so the final status written later on
// the same writer is still delivered: TestContinueHandshakeOnWire reads the 100
// and then the 200 of one exchange.
func (h *Handler) acceptUpload(w http.ResponseWriter, r *http.Request) {
	if !expectsContinue(r) {
		return
	}
	// A 1xx response is informational: the handler keeps running afterwards.
	w.WriteHeader(http.StatusContinue)
}

// expectsContinue reports whether the client offered to wait for a 100 before
// uploading, case-insensitively as RFC 9110 requires.
func expectsContinue(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("Expect")), "100-continue")
}

// abort answers a request that was not admitted, typically because the client
// disconnected while it waited. Header values are never logged: Authorization
// is a secret.
func (h *Handler) abort(w http.ResponseWriter, r *http.Request, err error) {
	h.logger.Info("request not admitted", "method", r.Method, "path", r.URL.Path, "error", err)
	// The body was peeked and its remainder deliberately not read, so the
	// connection cannot be returned to a clean request boundary. Closing it
	// after this response is the honest outcome; the alternative would be
	// draining a body nobody is going to forward.
	w.Header().Set("Connection", "close")
	// A cancelled client cannot read the response, but writing it keeps the
	// handler honest for genuine admission failures.
	w.WriteHeader(http.StatusRequestTimeout)
}

// watchHold arms the hold watchdog on the slot the lease holds and returns the
// function that disarms it. Because the retry loop gives the slot back for each
// backoff and takes it again afterwards, the watchdog is told about both, so a
// long backoff is not mistaken for a long hold.
//
// The lease callbacks run on this request's own goroutine, on the same path that
// already calls releaseSlot, so the captured stop needs no synchronisation.
func (h *Handler) watchHold(lease *slotLease, req Request, r *http.Request) func() {
	if h.hold == nil {
		return func() {}
	}
	stop := h.hold.watch(req, r)
	lease.onRelease = func() { stop() }
	lease.onAcquire = func() { stop = h.hold.watch(req, r) }
	return func() { stop() }
}

// holdRequest counts one admitted request for model.
func (h *Handler) holdRequest(model string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.models[model]++
}

// finish stops counting model as in flight and hands the capacity back. It runs
// once per admitted request, after the response body has been streamed.
func (h *Handler) finish(model string, release func()) {
	h.mu.Lock()
	if h.models[model] <= 1 {
		delete(h.models, model)
	} else {
		h.models[model]--
	}
	h.mu.Unlock()
	release()
}

// logRequest emits the one structured line per proxied request that RESEARCH.md
// section 8 makes the ledger-drift contract, with the method and path that put
// it in context. It carries no header value and no body content: Authorization
// is a secret slotgate must not read. attempts counts the upstream attempts the
// internal retry layer made, so an absorbed 429 shows up as 2.
func (h *Handler) logRequest(r *http.Request, req Request, rec *recorder, waited, upstream time.Duration, attempts int) {
	h.logger.Info("request",
		slog.String("method", r.Method),
		slog.String("path", r.URL.Path),
		slog.String("model", req.Model),
		slog.Int64("weight", req.Weight),
		slog.String("kind", priorityName(req.Priority)),
		slog.Int64("waited_ms", waited.Milliseconds()),
		slog.Int("status", rec.status()),
		slog.Int64("upstream_ms", upstream.Milliseconds()),
		slog.Int("attempts", attempts),
		slog.Int64("bytes", rec.written),
	)
}

// report answers /slots with the current weighted budget. It is never admitted,
// so it answers while the budget is saturated (RESEARCH.md section 8).
func (h *Handler) report(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	// A failed write means the client went away; there is nothing left to do
	// and the request holds no capacity.
	_ = json.NewEncoder(w).Encode(h.slots())
}

// slots snapshots the report. The map is copied so the encoder never reads the
// handler's field outside the mutex.
func (h *Handler) slots() Slots {
	s := Slots{
		Capacity:     h.budget.Capacity(),
		InUse:        h.budget.InUse(),
		Queued:       h.budget.Waiting(),
		OldestWaitMS: h.budget.OldestWait().Milliseconds(),
		Models:       make(map[string]int64),
	}
	h.mu.Lock()
	for model, n := range h.models {
		s.Models[model] = n
	}
	h.mu.Unlock()
	if h.calibration != nil {
		s.ProviderSlotsInUse = h.calibration.ProviderSlotsInUse()
		s.Absorbed429 = h.calibration.Absorbed429()
		s.AbsorbedStreams = h.calibration.AbsorbedStreams()
	}
	return s
}

// bypass reports whether path is served without admission. /v1/models must
// answer while the slot budget is saturated (RESEARCH.md section 4).
func bypass(path string) bool {
	return path == "/v1/models"
}

// Slots is the report served at /slots (RESEARCH.md section 8): the local
// budget, the per-model in-flight requests, and the provider's own calibration
// signals. It is what makes ledger drift debuggable.
type Slots struct {
	// Capacity is the scaled slot capacity, for example 10 for a 5-slot plan.
	Capacity int64 `json:"capacity"`
	// InUse is the weighted capacity currently held.
	InUse int64 `json:"in_use"`
	// Queued is the number of requests waiting for capacity.
	Queued int64 `json:"queued"`
	// OldestWaitMS is how long the queue's head has waited, zero when nobody
	// is queued: the closest single number to the per-request waited_ms that an
	// aggregate report can carry (RESEARCH.md section 5.3).
	OldestWaitMS int64 `json:"oldest_wait_ms"`
	// Models counts the admitted requests in flight per model.
	Models map[string]int64 `json:"models"`
	// ProviderSlotsInUse is the last slots_in_use the provider reported in a
	// 429 body, 0 until one is seen.
	ProviderSlotsInUse int64 `json:"provider_slots_in_use"`
	// Absorbed429 is the number of provider 429s retried internally.
	Absorbed429 int64 `json:"absorbed_429s"`
	// AbsorbedStreams is the number of 200 SSE streams retried internally
	// because their first event was invalid or missing (issue #38).
	AbsorbedStreams int64 `json:"absorbed_stream_errors"`
}
