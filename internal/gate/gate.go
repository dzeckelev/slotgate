// Package gate wires the streamed pass-through proxy together with slotgate's
// two admission limits.
//
// Admission happens in RESEARCH.md section 5.4 order: a request-start token
// first, then a weighted slot, and the slot is held until the response body has
// been fully streamed or closed (section 5.1). Both limits are optional seams
// so the proxy can be served before the limiter lands, and so issues #3
// (weighted semaphore) and #5 (start token bucket) plug in without editing this
// package.
//
// The /v1/models endpoint bypasses both seams entirely.
package gate

import (
	"context"
	"log/slog"
	"net/http"
)

// A startLimiter admits one request start. slotgate never returns a 429 to the
// client, so the wait is blocking and ends early only when ctx is cancelled.
type startLimiter interface {
	// WaitStart blocks until a request-start token is available. A nil error
	// means the request may proceed. It must not hold a slot while waiting.
	WaitStart(ctx context.Context) error
}

// A slotLimiter acquires weight units of slotgate's global weighted budget.
type slotLimiter interface {
	// Acquire blocks until weight units are free or ctx is cancelled.
	//
	// The slot outlives this call, so the returned release is the new owner of
	// the derived context: the caller must call it exactly once, after the
	// response body has been consumed or closed.
	Acquire(ctx context.Context, weight int64) (release func(), err error)
}

// Options configures a Handler.
type Options struct {
	// Proxy is the pass-through proxy; it is required.
	Proxy http.Handler
	// Logger records admission failures and per-request detail. A nil Logger
	// discards them.
	Logger *slog.Logger
	// Starts, when non-nil, must hand out a start token before the slot is
	// acquired.
	Starts startLimiter
	// Slots, when non-nil, must grant the request's weight before it is
	// forwarded.
	Slots slotLimiter
	// Weight resolves the scaled slot weight of a request. It must return 0
	// for requests that must not queue, such as GETs and bodies without a
	// model. A nil Weight treats every request as weight 0, i.e. unlimited.
	Weight func(r *http.Request) int64
}

// Handler is slotgate's HTTP entry point: it admits a request, then streams it
// through the proxy.
type Handler struct {
	proxy  http.Handler
	logger *slog.Logger
	starts startLimiter
	slots  slotLimiter
	weight func(r *http.Request) int64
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
		proxy:  opt.Proxy,
		logger: logger,
		starts: opt.Starts,
		slots:  opt.Slots,
		weight: weight,
	}
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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

// admit applies both limits in order and returns the slot release for the
// caller to defer. It reports false when it has already answered the client.
func (h *Handler) admit(w http.ResponseWriter, r *http.Request) (release func(), ok bool) {
	ctx := r.Context()

	if h.starts != nil {
		if err := h.starts.WaitStart(ctx); err != nil {
			h.abort(w, r, "wait for request-start token", err)
			return nil, false
		}
	}

	weight := h.weight(r)
	if h.slots == nil || weight <= 0 {
		return func() {}, true
	}
	release, err := h.slots.Acquire(ctx, weight)
	if err != nil {
		h.abort(w, r, "acquire slot", err)
		return nil, false
	}
	return release, true
}

// abort answers a request whose admission was cancelled, typically by a client
// disconnect. Header values are never logged: Authorization is a secret.
func (h *Handler) abort(w http.ResponseWriter, r *http.Request, action string, err error) {
	h.logger.Info("request not admitted", "method", r.Method, "path", r.URL.Path, "reason", action, "error", err)
	// A cancelled client cannot read the response, but writing it keeps the
	// handler honest for genuine admission failures.
	w.WriteHeader(http.StatusRequestTimeout)
}

// bypass reports whether path is served without admission. /v1/models must
// answer while the slot budget is saturated (RESEARCH.md section 4).
func bypass(path string) bool {
	return path == "/v1/models"
}
