// Package proxy forwards /v1 requests to the configured upstream unchanged.
//
// slotgate is a pass-through proxy, not a gateway (RESEARCH.md section 4). The
// method, path, query string, headers and body reach the upstream as the client
// sent them, and the response body is streamed back byte-for-byte, so
// server-sent events are neither buffered nor re-encoded. The package never
// reads header values: the Authorization header is forwarded verbatim and
// never logged.
package proxy

import (
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
)

// Config configures a Handler.
type Config struct {
	// Upstream is the base URL that receives proxied requests. It must be
	// non-nil.
	Upstream *url.URL
	// Logger records proxy failures. A nil Logger discards them.
	Logger *slog.Logger
	// Transport, when non-nil, is the RoundTripper that reaches the upstream.
	// A nil Transport uses http.DefaultTransport; a test points it at the
	// upstream double's client so no real network is used.
	Transport http.RoundTripper
}

// Handler is slotgate's pass-through HTTP proxy.
type Handler struct {
	reverse *httputil.ReverseProxy
}

// New returns a Handler that forwards every request to cfg.Upstream.
//
// The returned handler is safe for concurrent use.
func New(cfg Config) *Handler {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	base := cfg.Upstream

	reverse := &httputil.ReverseProxy{
		// ReverseProxy derives the outbound request from the client's request
		// (including its context), so a client disconnect cancels the upstream
		// call and the provider frees its slot (RESEARCH.md section 5.2).
		Rewrite: func(pr *httputil.ProxyRequest) {
			in, out := pr.In.URL, pr.Out.URL
			out.Scheme = base.Scheme
			out.Host = base.Host
			out.Path = mapPath(base.Path, in.Path)
			// ReverseProxy drops unparsable query parameters before Rewrite;
			// copying the raw query keeps the client's bytes as sent.
			out.RawQuery = in.RawQuery
			if in.RawPath != "" && out.Path != in.Path {
				out.RawPath = mapPath(base.Path, in.RawPath)
			} else {
				out.RawPath = in.RawPath
			}
			// Send the upstream's host rather than the local listen address.
			pr.Out.Host = base.Host
			// TE is hop-by-hop and must not reach the upstream. ReverseProxy
			// re-adds "TE: trailers" after stripping hop-by-hop headers when
			// the client advertised it, so strip it here. Request trailers do
			// not depend on it: the transport frames a trailer-carrying body
			// as chunked regardless.
			pr.Out.Header.Del("Te")
		},
		// Flush immediately after every write so SSE chunks reach the client
		// as they arrive instead of at end of stream.
		FlushInterval: -1,
		Transport:     cfg.Transport,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			// Log the failure without header values: Authorization must never
			// appear in logs.
			logger.Error("proxy upstream request", "method", r.Method, "path", r.URL.Path, "error", err)
			w.WriteHeader(http.StatusBadGateway)
		},
	}
	return &Handler{reverse: reverse}
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.reverse.ServeHTTP(w, r)
}

// mapPath places path under base without duplicating a shared prefix. The
// default upstream ends in /v1 and the proxy serves /v1, so /v1/models maps to
// /v1/models rather than /v1/v1/models.
func mapPath(base, path string) string {
	base = strings.TrimSuffix(base, "/")
	if base == "" || path == base || strings.HasPrefix(path, base+"/") {
		return path
	}
	return base + path
}
