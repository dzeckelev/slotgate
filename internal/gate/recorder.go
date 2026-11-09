package gate

import (
	"net/http"
)

// recorder wraps a ResponseWriter to capture the status and the number of body
// bytes written, for the per-request log (RESEARCH.md section 8).
//
// It stays transparent: Flush and Unwrap keep the streaming proxy working, so
// SSE chunks still reach the client as they arrive and the ResponseController
// still reaches the underlying writer's Flusher, Hijacker and deadline support.
type recorder struct {
	http.ResponseWriter
	code    int
	written int64
}

// status reports the response status, defaulting to 200 when the handler never
// called WriteHeader, matching net/http's implicit status.
func (r *recorder) status() int {
	if r.code == 0 {
		return http.StatusOK
	}
	return r.code
}

func (r *recorder) WriteHeader(status int) {
	if r.code == 0 {
		r.code = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *recorder) Write(p []byte) (int, error) {
	if r.code == 0 {
		r.code = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(p)
	r.written += int64(n)
	return n, err
}

// Flush forwards to the underlying writer when it can flush, so a streamed
// response is not held until end of body.
func (r *recorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap exposes the underlying writer to http.ResponseController, which the
// reverse proxy uses for flushing and for protocol upgrades.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
