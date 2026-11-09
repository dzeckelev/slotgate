package gate

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
)

// MaxPeek bounds how much of a request body is read to find the top-level
// model field. The read stops at the end of a shorter body, so a body whose
// model appears early is still forwarded with no size limit at all.
//
// A body longer than MaxPeek with no model in the first MaxPeek bytes is
// forwarded as weight 0 rather than rejected: slotgate must never refuse a
// body it does not understand (RESEARCH.md section 4). The rest of that body
// is streamed upstream unread, so the cap costs correctness nothing; it can
// only leave a weight unknown.
const MaxPeek = 64 << 10

// errPeek marks a failure reading the body prefix.
var errPeek = errors.New("read request body")

// Weigher resolves a request's scaled slot weight from the model field of its
// JSON body, using lookup for the resolved table (#2).
//
// The body is never buffered: the bytes read while searching are put back in
// front of the remaining stream, so the upstream receives the body byte for
// byte as the client sent it (RESEARCH.md section 4, section 10). Body content
// is never logged and never rewritten.
type Weigher struct {
	// Lookup maps a client model name to its scaled weight. Requests without
	// a model have weight 0, so Lookup is never called with "".
	Lookup func(model string) int64
	// Logger records why a request was left at weight 0, at debug level. A
	// nil Logger discards those reasons.
	Logger *slog.Logger
	// MaxPeek, when positive, overrides MaxPeek.
	MaxPeek int
}

// NewWeigher returns a Weigher that sizes requests through lookup.
func NewWeigher(lookup func(model string) int64, logger *slog.Logger) *Weigher {
	return &Weigher{Lookup: lookup, Logger: logger}
}

// Weight implements the Options.Weight contract. GETs and HEADs have weight 0
// and their bodies are not touched, so /v1/models and other reads always
// bypass admission.
func (w *Weigher) Weight(r *http.Request) int64 {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		return 0
	}
	if r.Body == nil || r.Body == http.NoBody {
		return 0
	}
	model, err := peekModel(r, w.limit())
	if err != nil {
		w.debug(r, "model unreadable, not queueing", err)
		return 0
	}
	if model == "" {
		w.debug(r, "no model in body, not queueing", nil)
		return 0
	}
	return w.Lookup(model)
}

// limit is the effective peek cap, always positive so a bad setting cannot
// make every body unsearchable.
func (w *Weigher) limit() int {
	if w.MaxPeek > 0 {
		return w.MaxPeek
	}
	return MaxPeek
}

// debug logs why a request was left at weight 0. Per-request detail is DEBUG
// (docs/go-style.md), and the line carries no header value and no body bytes.
func (w *Weigher) debug(r *http.Request, msg string, err error) {
	if w.Logger == nil {
		return
	}
	args := []any{slog.String("method", r.Method), slog.String("path", r.URL.Path)}
	if err != nil {
		args = append(args, slog.String("error", err.Error()))
	}
	w.Logger.Debug(msg, args...)
}

// peekModel returns the model named by the request body and restores the body
// so it streams upstream unchanged. An empty model means the body is empty,
// not JSON, has no top-level model, has a model that is not a non-empty
// string, or has no model within limit bytes.
//
// The restored body replays the prefix ahead of the untouched remainder, and
// keeps the original Close. The caller forwards the body immediately, so the
// prefix is read exactly once more from memory.
func peekModel(r *http.Request, limit int) (string, error) {
	head, err := io.ReadAll(io.LimitReader(r.Body, int64(limit)))

	rest := r.Body
	r.Body = &peekedBody{Reader: io.MultiReader(bytes.NewReader(head), rest), Closer: rest}
	if err != nil {
		return "", errors.Join(errPeek, err)
	}
	return topLevelModel(head), nil
}

// peekedBody is a request body whose prefix was read and is replayed ahead of
// the rest of the stream.
type peekedBody struct {
	io.Reader
	io.Closer
}

// topLevelModel returns the string value of the top-level "model" key in a
// JSON body prefix. It returns "" when the prefix is not a JSON object, has no
// model, or ends before the model value does.
//
// The standard decoder is used as a tokenizer, so the rules are JSON's, not a
// hand-written parser's. Only members of the top level are examined; a model
// nested inside another object is not a request model.
func topLevelModel(head []byte) string {
	dec := json.NewDecoder(bytes.NewReader(head))
	tok, err := dec.Token()
	if err != nil {
		return ""
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return ""
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return ""
		}
		key, ok := tok.(string)
		if !ok {
			return ""
		}
		if key == "model" {
			var model string
			if err := dec.Decode(&model); err != nil {
				return ""
			}
			return model
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			// Malformed, truncated before the model, or a key whose value the
			// prefix cannot contain: no model is known.
			return ""
		}
	}
	return ""
}
