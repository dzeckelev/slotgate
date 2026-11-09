// Package gate serves slotgate's /v1 surface: admission through the limiter,
// then the pass-through proxy.
//
// Admission is a single seam. internal/limiter.Gate is the implementation that
// chains the limits in RESEARCH.md section 5.4 order (a request-start token
// first, then the weighted slot) and returns a release the caller runs once the
// response body has been fully streamed or closed (section 5.1). The seam is an
// interface declared here, as the consumer, so the proxy can be served before
// the limiter is wired in and tests can substitute a double.
//
// The /v1/models endpoint bypasses admission entirely.
package gate

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"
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
	Acquire(ctx context.Context, weight int64) (release func(), waited time.Duration, err error)
}

// Options configures a Handler.
type Options struct {
	// Proxy is the pass-through proxy; it is required.
	Proxy http.Handler
	// Logger records admission failures. A nil Logger discards them.
	Logger *slog.Logger
	// Admitter, when non-nil, must admit the request before it is forwarded.
	Admitter admitter
	// Slots reports the weighted budget for /slots. A nil Slots serves no
	// /slots route; when set, the report is never admitted.
	Slots func() Slots
	// Weight resolves the scaled slot weight of a request. It must return 0
	// for requests that must not queue, such as GETs and bodies without a
	// model. A nil Weight treats every request as weight 0, i.e. unlimited.
	Weight func(r *http.Request) int64
}

// Handler is slotgate's HTTP entry point: it admits a request, then streams it
// through the proxy.
type Handler struct {
	proxy    http.Handler
	logger   *slog.Logger
	admitter admitter
	slots    func() Slots
	weight   func(r *http.Request) int64
}

// New returns a Handler that serves /v1/* through opt.Proxy.
func New(opt Options) *Handler {
	logger := opt.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	weight := opt.Weight
	if weight == nil {
		weight = func(*http.Request) int64 { return 0 }
	}
	return &Handler{
		proxy:    opt.Proxy,
		logger:   logger,
		admitter: opt.Admitter,
		slots:    opt.Slots,
		weight:   weight,
	}
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// /slots is local state: every method is answered here so a non-GET can
	// never fall through to the proxy and reach the provider.
	if r.URL.Path == "/slots" && h.slots != nil {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		h.report(w)
		return
	}
	if bypass(r.URL.Path) {
		h.proxy.ServeHTTP(w, r)
		return
	}

	release, ok := h.admit(w, r)
	if !ok {
		return
	}
	// Release after the proxy returns, which is once the response body has
	// been streamed or closed: a slot must cover the whole SSE stream, not
	// only the response headers (RESEARCH.md section 5.1).
	defer release()

	h.proxy.ServeHTTP(w, r)
}

// admit returns the release for the caller to defer. It reports false when it
// has already answered the client.
func (h *Handler) admit(w http.ResponseWriter, r *http.Request) (release func(), ok bool) {
	// A nil admitter queues nothing, so the body is not read at all: only a
	// real admission needs a weight.
	if h.admitter == nil {
		return func() {}, true
	}
	// The weight lives in the body, so the model must be read before the
	// request can be queued. Ordering is deliberate here rather than incidental:
	// accept the upload first, then peek, then acquire, then forward.
	h.acceptUpload(w, r)

	weight := h.weight(r)
	if weight <= 0 {
		return func() {}, true
	}
	release, waited, err := h.admitter.Acquire(r.Context(), weight)
	if err != nil {
		h.abort(w, r, err)
		return nil, false
	}
	// waited_ms is part of the per-request observability contract (RESEARCH.md
	// sections 5.3 and 8). Only the admission fields are logged here: the
	// model, status and byte count are recorded when the request completes.
	h.logger.Info("request admitted", "method", r.Method, "path", r.URL.Path,
		"weight", weight, slog.Int64("waited_ms", waited.Milliseconds()))
	return release, true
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

// report answers /slots with the current weighted budget. It is never admitted,
// so it answers while the budget is saturated (RESEARCH.md section 8).
func (h *Handler) report(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	// A failed write means the client went away; there is nothing left to do
	// and the request holds no capacity.
	_ = json.NewEncoder(w).Encode(h.slots())
}

// bypass reports whether path is served without admission. /v1/models must
// answer while the slot budget is saturated (RESEARCH.md section 4).
func bypass(path string) bool {
	return path == "/v1/models"
}

// Slots reports the weighted budget: the scaled capacity, the weight currently
// in use, the number of callers waiting for it and how long the oldest of them
// has waited. It is served at /slots (RESEARCH.md section 8).
type Slots struct {
	Capacity int64 `json:"capacity"`
	InUse    int64 `json:"in_use"`
	Queued   int64 `json:"queued"`
	// OldestQueuedMS is the wait of the queue's head in milliseconds, zero when
	// nobody is queued: the closest single number to the per-request waited_ms
	// that an aggregate report can carry (RESEARCH.md section 5.3).
	OldestQueuedMS int64 `json:"oldest_queued_ms"`
}
