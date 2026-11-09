package gate

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"

	"slotgate/internal/limiter"
)

// MaxPeekDefault is the backstop bound on how much of a request body the
// weigher reads. It is a backstop, not the normal path: the scan stops as soon
// as the top-level model field is resolved, so a body that names its model near
// the front is read only a few KiB deep however large it is.
//
// The bound is deliberately far above real payloads, because a body that
// overruns it gets weight 0 and therefore skips the weighted queue entirely:
// capping too low would exempt exactly the traffic that needs throttling. Bodies
// between 1 and 32 MiB still resolve, and the search stops at the model field
// wherever it sits in that window.
const MaxPeekDefault = 32 << 20

// chunk is the first read size. Each step is read to completion and then
// doubled, so a body whose model is late costs one scan per size step, O(log n)
// scans in all, rather than one scan per underlying Read.
const chunk = 8 << 10

// ErrCapped reports that the model was not found within Weigher.MaxPeek bytes.
var ErrCapped = errors.New("model not found within the peek bound")

// errPeek marks a failure reading the body.
var errPeek = errors.New("read request body")

// Weigher resolves a request's scaled slot weight from the model field of its
// JSON body, using lookup for the resolved table (#2).
//
// Reading is bounded and replayable: at most MaxPeek bytes are read, and those
// bytes are put back in front of the remaining stream, so the upstream receives
// the body byte for byte as the client sent it (RESEARCH.md section 4,
// section 10). Body content is never logged and never rewritten.
//
// A Weigher may be shared by concurrent requests.
type Weigher struct {
	// Lookup maps a client model name to its scaled weight. Requests without a
	// model have weight 0, so Lookup is never called with "".
	Lookup func(model string) int64
	// Logger records failed lookups. A nil Logger discards them.
	Logger *slog.Logger
	// MaxPeek, when positive, overrides MaxPeekDefault.
	MaxPeek int

	// capped counts requests left at weight 0 by the peek bound. It drives a
	// WARN that is emitted on the first occurrence and then periodically: the
	// downgrade is rare but consequential, so it must not be DEBUG-only and
	// must not log once per request either.
	capped atomic.Int64

	// scans counts prefix scans, so the rescan bound is testable directly
	// instead of inferred from allocation counts.
	scans atomic.Int64
}

// NewWeigher returns a Weigher that sizes requests through lookup.
func NewWeigher(lookup func(model string) int64, logger *slog.Logger) *Weigher {
	return &Weigher{Lookup: lookup, Logger: logger}
}

// Resolve implements the Options.Resolve contract: it reports the model named
// in the body, its scaled weight and its admission priority. GETs and HEADs
// resolve to weight 0 and their bodies are not touched, so /v1/models and other
// reads always bypass admission.
func (w *Weigher) Resolve(r *http.Request) Request {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		return Request{}
	}
	if r.Body == nil || r.Body == http.NoBody {
		return Request{}
	}
	model, err := w.peekModel(r)
	if errors.Is(err, ErrCapped) {
		w.capWarning(r)
		return Request{}
	}
	if err != nil {
		w.log(r, slog.LevelDebug, "body unreadable, not queueing", err)
		return Request{}
	}
	if model == "" {
		// RESEARCH.md section 4: an unknown body shape is a safety valve,
		// weight 0 and no queueing, never a rejection.
		w.log(r, slog.LevelDebug, "no model in body, not queueing", nil)
		return Request{}
	}
	return Request{Model: model, Weight: w.Lookup(model), Priority: priorityOf(r)}
}

// KindHeaderName is the optional request-kind header (RESEARCH.md section
// 5.6). slotgate reads it only to choose an admission priority; the pass-through
// proxy forwards it upstream unchanged like every other non-hop-by-hop header,
// because slotgate never rewrites a request. The provider ignores headers it
// does not know.
const KindHeaderName = "X-Slotgate-Kind"

// Request kind values KindHeaderName accepts. Any other value, and an absent
// header, is primary: an unknown kind must behave as the default and is never
// an error, because the header is optional and client-supplied.
const (
	KindPrimary    = "primary"
	KindTitle      = "title"
	KindCompaction = "compaction"
	KindGenerate   = "generate"
)

// priorityOf maps the optional request-kind header to an admission priority.
// Title generation and compaction are background work; primary, generate and
// every unknown value are foreground, which is the pre-header behaviour.
func priorityOf(r *http.Request) limiter.Priority {
	switch strings.ToLower(strings.TrimSpace(r.Header.Get(KindHeaderName))) {
	case KindTitle, KindCompaction:
		return limiter.PriorityBackground
	default:
		return limiter.PriorityPrimary
	}
}

// priorityName is the admission priority as the per-request log line reports
// it. It is derived from the priority, never from the raw header value, so an
// unrecognized kind is logged as the treatment it actually received.
func priorityName(p limiter.Priority) string {
	if p == limiter.PriorityBackground {
		return "background"
	}
	return "primary"
}

// limit is the effective peek bound, always positive so a bad setting cannot
// make every body unsearchable.
func (w *Weigher) limit() int {
	if w.MaxPeek > 0 {
		return w.MaxPeek
	}
	return MaxPeekDefault
}

// capWarning reports a request that overran the peek bound. The first and then
// every thousandth occurrence logs at WARN with the running count, which keeps
// the signal visible without a line per request.
func (w *Weigher) capWarning(r *http.Request) {
	if w.Logger == nil {
		return
	}
	n := w.capped.Add(1)
	if n != 1 && n%1000 != 0 {
		return
	}
	w.Logger.Warn("model beyond peek bound, request not queued",
		slog.String("method", r.Method),
		slog.String("path", r.URL.Path),
		slog.Int("peek_bytes", w.limit()),
		slog.Int64("not_queued_total", n))
}

// log records why a request was left at weight 0. Per-request detail is DEBUG
// (docs/go-style.md), and the line carries no header value and no body bytes.
func (w *Weigher) log(r *http.Request, level slog.Level, msg string, err error) {
	if w.Logger == nil {
		return
	}
	args := []any{slog.String("method", r.Method), slog.String("path", r.URL.Path)}
	if err != nil {
		args = append(args, slog.String("error", err.Error()))
	}
	w.Logger.Log(r.Context(), level, msg, args...)
}

// peekModel returns the model named by the request body, restoring the body so
// it streams upstream unchanged. An empty model means the body has no top-level
// model, or holds a model that is not a usable string. ErrCapped means the
// model was not resolved within the peek bound.
//
// The scan is incremental and stops at the first resolved answer, so the cost
// follows how deep the model field sits, not the payload size. Everything read
// is replayed from memory ahead of the untouched remainder.
func (w *Weigher) peekModel(r *http.Request) (string, error) {
	limit := w.limit()
	head := make([]byte, 0, min(limit, chunk))
	// The search runs only when its answer can have changed: once a whole step
	// is read, and once more at EOF. A short Read from a trickling or chunked
	// client does not trigger a rescan, so the cost stays one scan per doubled
	// step rather than one scan per Read.
	step := min(limit, chunk)
	for {
		// ReadFull completes the step, so a short underlying Read cannot
		// accumulate rescan work. It returns io.EOF only when nothing more is
		// coming, which is the other point where a rescan can settle.
		start := len(head)
		target := min(len(head)+step, limit)
		head = slices.Grow(head, target-len(head))[:target]
		n, err := readUpto(r.Body, head[start:target])
		head = head[:start+n]

		switch {
		case err == nil:
			// A full step: the answer may now differ from the last scan.
		case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
			// The body ended: this scan sees the complete prefix.
		default:
			w.restore(r, head)
			return "", errors.Join(errPeek, err)
		}

		w.scans.Add(1)
		model, done := scanModel(head)
		if done {
			w.restore(r, head)
			return model, nil
		}
		if err != nil {
			w.restore(r, head)
			// The body ended inside the JSON document, so it never named a
			// usable model: forward it and do not queue.
			return "", nil
		}
		if len(head) >= limit {
			w.restore(r, head)
			return "", ErrCapped
		}
		step = min(2*step, limit)
	}
}

// readUpto fills buf completely, like io.ReadFull, but treats a body that
// returns (0, nil) — which io.ReadFull waits on forever — as a failure. A
// request body must make progress or end.
func readUpto(src io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		read, err := src.Read(buf[n:])
		n += read
		if read == 0 && err == nil {
			return n, errors.Join(errPeek, errNoProgress)
		}
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// errNoProgress reports a body read that returned no bytes and no error.
var errNoProgress = errors.New("body read made no progress")

// restore puts head back in front of rest so the body reads exactly as it did
// before the peek, and keeps the original Close.
func (w *Weigher) restore(r *http.Request, head []byte) {
	rest := r.Body
	r.Body = &peekedBody{Reader: io.MultiReader(bytes.NewReader(head), rest), Closer: rest}
}

// peekedBody is a request body whose prefix was read and is replayed ahead of
// the rest of the stream.
type peekedBody struct {
	io.Reader
	io.Closer
}

// scanModel looks for the top-level "model" key in head, which is a prefix of a
// JSON body. It returns the model and whether the search is settled: settled
// means a model was found, or the prefix proves there is no usable top-level
// model.
//
// The standard decoder does the tokenizing, so the rules are JSON's. Only
// members of the top level are examined; a model nested in another object is
// not a request model.
func scanModel(head []byte) (model string, done bool) {
	dec := json.NewDecoder(bytes.NewReader(head))
	tok, err := dec.Token()
	if err != nil {
		return "", !truncated(err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return "", true
	}
	for {
		tok, err := dec.Token()
		if err != nil {
			// Only a prefix that ends inside the object leaves the search open;
			// malformed JSON settles it as having no model.
			return "", !truncated(err)
		}
		if delim, ok := tok.(json.Delim); ok && delim == '}' {
			return "", true // the top-level object ended without a model
		}
		key, ok := tok.(string)
		if !ok {
			return "", true
		}
		if key == "model" {
			var value string
			if err := dec.Decode(&value); err != nil {
				// A non-string model (null, number, object) carries no weight.
				return "", !truncated(err)
			}
			return value, true
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			// The sibling value runs past the prefix; read further to reach a
			// later model key, unless the prefix is simply malformed.
			return "", !truncated(err)
		}
	}
}

// truncated reports whether err means the input ended inside a JSON value
// rather than being invalid.
func truncated(err error) bool {
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}
