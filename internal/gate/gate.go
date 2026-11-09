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
	"log/slog"
	"net/http"
)

// An admitter applies slotgate's admission limits and owns the release of
// whatever capacity the request holds.
type admitter interface {
	// Acquire blocks until the request is admitted or ctx is cancelled.
	//
	// The capacity outlives this call, so the returned release is the new
	// owner of any derived context: the caller must call it exactly once, after
	// the response body has been consumed or closed.
	Acquire(ctx context.Context, weight int64) (release func(), err error)
}

// Options configures a Handler.
type Options struct {
	// Proxy is the pass-through proxy; it is required.
	Proxy http.Handler
	// Logger records admission failures. A nil Logger discards them.
	Logger *slog.Logger
	// Admitter, when non-nil, must admit the request before it is forwarded.
	Admitter admitter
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
		weight:   weight,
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

// admit returns the release for the caller to defer. It reports false when it
// has already answered the client.
func (h *Handler) admit(w http.ResponseWriter, r *http.Request) (release func(), ok bool) {
	weight := h.weight(r)
	if h.admitter == nil || weight <= 0 {
		return func() {}, true
	}
	release, err := h.admitter.Acquire(r.Context(), weight)
	if err != nil {
		h.abort(w, r, err)
		return nil, false
	}
	return release, true
}

// abort answers a request that was not admitted, typically because the client
// disconnected while it waited. Header values are never logged: Authorization
// is a secret.
func (h *Handler) abort(w http.ResponseWriter, r *http.Request, err error) {
	h.logger.Info("request not admitted", "method", r.Method, "path", r.URL.Path, "error", err)
	// A cancelled client cannot read the response, but writing it keeps the
	// handler honest for genuine admission failures.
	w.WriteHeader(http.StatusRequestTimeout)
}

// bypass reports whether path is served without admission. /v1/models must
// answer while the slot budget is saturated (RESEARCH.md section 4).
func bypass(path string) bool {
	return path == "/v1/models"
}
