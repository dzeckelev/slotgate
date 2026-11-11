package gate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"slotgate/internal/config"
	"slotgate/internal/limiter"
)

// Retry configures internal retries of provider failures (RESEARCH.md section
// 5.5). The zero value performs no retry, which is what a handler built without
// Options.Retry does.
//
// The retry covers the transport failures 500/502/503/504 and a 429 that the
// provider coded concurrency_limit_exceeded, which is the capacity rejection
// slotgate can absorb (RESEARCH.md sections 2.2 and 5.5). A 429 carrying any
// other code, such as a token or spend rate limit, is a client-visible error:
// it is forwarded as-is rather than retried, because backing off would delay the
// real answer and count against a budget slotgate does not control.
type Retry struct {
	// Attempts is the total number of upstream attempts, including the first.
	// A value below 1 means one attempt.
	Attempts int
	// BaseDelay is the first backoff delay. Each later attempt doubles it.
	BaseDelay time.Duration
	// MaxDelay caps the exponential backoff. Zero means no cap.
	MaxDelay time.Duration
	// MaxTotal bounds the whole absorb window, measured from the first attempt.
	// A retry whose wait would not fit the remaining budget is not made, and a
	// slot that only came free after the window was spent is given back unused,
	// so no attempt starts past the budget. A retry that queues for re-admission
	// can answer past the budget: that wait is bounded only by the client's
	// context. Zero means no ceiling, which only an explicit configuration asks
	// for.
	MaxTotal time.Duration
	// MaxBodyBytes bounds the request body held for replay. Zero means
	// DefaultMaxBodyBytes, the same scale as the weigher's peek bound. A body
	// beyond the bound is not buffered at all: that request is served with the
	// retry disabled and its body streamed untouched, so the memory a request
	// can pin is bounded whether or not it queues.
	MaxBodyBytes int
	// Jitter returns a value in [0, 1) that scales the backoff down to between a
	// half and the full delay, and the honoured Retry-After up by up to half.
	// A nil Jitter uses math/rand/v2, so concurrent requests do not retry in
	// lockstep.
	Jitter func() float64
}

// attempts is the number of upstream attempts to make, never below one.
func (r Retry) attempts() int {
	if r.Attempts < 1 {
		return 1
	}
	return r.Attempts
}

// delay is how long to wait before retry n, counting the first retry as 1. The
// exponential term doubles per retry, is capped by MaxDelay, and is jittered
// down by up to half so a burst of requests does not retry together.
func (r Retry) delay(n int) time.Duration {
	if r.BaseDelay <= 0 || n < 1 {
		return 0
	}
	d := r.BaseDelay
	for i := 1; i < n; i++ {
		if r.MaxDelay > 0 && d >= r.MaxDelay {
			break
		}
		// A doubling that would pass the largest Duration is clamped there, so
		// a huge attempt count with no MaxDelay cannot wrap the delay negative.
		if d > math.MaxInt64/2 {
			d = math.MaxInt64
			break
		}
		d *= 2
	}
	if r.MaxDelay > 0 && d > r.MaxDelay {
		d = r.MaxDelay
	}
	return jitter(d, r.jitter())
}

// jitter spreads d over [d/2, d), keeping the wait non-negative and never
// longer than the computed backoff.
func jitter(d time.Duration, f float64) time.Duration {
	if d <= 0 {
		return 0
	}
	if f < 0 {
		f = 0
	}
	if f >= 1 {
		f = math.Nextafter(1, 0)
	}
	half := d / 2
	return half + time.Duration(float64(half)*f)
}

// jitterFraction returns the configured jitter source, or the process random
// source when none is configured.
func (r Retry) jitter() float64 {
	if r.Jitter != nil {
		return r.Jitter()
	}
	return rand.Float64()
}

// jitterUp spreads d over [d, d+d/2). It is the stampede control for a wait the
// provider asked for: the header is a floor, so the wait is never shortened,
// while simultaneous requests rejected together do not retry at the same
// instant.
func jitterUp(d time.Duration, f float64) time.Duration {
	if d <= 0 {
		return 0
	}
	if f < 0 {
		f = 0
	}
	if f >= 1 {
		f = math.Nextafter(1, 0)
	}
	half := d / 2
	return d + time.Duration(float64(half)*f)
}

// maxTotal is the whole absorb budget, never negative. Zero means no ceiling.
func (r Retry) maxTotal() time.Duration {
	return max(r.MaxTotal, 0)
}

// retryAfterHeader renders a wait as the whole-seconds Retry-After value a
// client should use before its own retry, rounded up so the hint never asks for
// less than slotgate itself would have waited.
func retryAfterHeader(d time.Duration) string {
	return strconv.FormatInt(int64(math.Ceil(d.Seconds())), 10)
}

// nextWait is how long to wait before the next attempt: the jittered
// exponential backoff, or the provider's Retry-After when that is longer. The
// header is honoured as a floor rather than a delay of its own, so the wait is
// never shorter than the provider asked for, and it is spread upward by up to
// half so a burst of requests rejected together does not retry in lockstep.
//
// It is also the wait the client is told to use when this attempt turns out to
// be the last one slotgate can make, which is why it is computed before the
// decision to stop.
func (h *Handler) nextWait(r *http.Request, aw *attemptWriter, attempt int) time.Duration {
	delay := h.retry.delay(attempt)
	after, ok := retryAfter(aw.header, time.Now())
	if !ok || after <= 0 {
		return delay
	}
	if ceiling := h.retry.maxRetryAfter(); after > ceiling {
		h.logger.Warn("Retry-After exceeds the honoured ceiling", "method", r.Method,
			"path", r.URL.Path, slog.Int64("retry_after_ms", after.Milliseconds()),
			slog.Int64("honoured_ms", ceiling.Milliseconds()))
		after = ceiling
	}
	if after = jitterUp(after, h.retry.jitter()); after > delay {
		return after
	}
	return delay
}

// retryAfterCeiling is the shortest ceiling on a honoured Retry-After. Without
// one, a misbehaving upstream can pin a request for as long as it likes with
// `Retry-After: 86400`. It is a floor on the ceiling, not a low hard cap: a
// MaxDelay above it raises the ceiling, so a deployment that wants a longer
// absorb window can ask for one through retry.max_delay_ms.
const retryAfterCeiling = 10 * time.Minute

// maxRetryAfter is the longest Retry-After the retry honours: max(MaxDelay, 10
// minutes), so raising the backoff cap raises the ceiling with it.
func (r Retry) maxRetryAfter() time.Duration {
	if r.MaxDelay > retryAfterCeiling {
		return r.MaxDelay
	}
	return retryAfterCeiling
}

// DefaultMaxBodyBytes bounds the request body held for replay when
// MaxBodyBytes is zero. It reuses the weigher's peek scale: a body that large
// already costs the same order of memory on the peek path, so replaying a
// request does not raise the ceiling on what one request can pin.
const DefaultMaxBodyBytes = MaxPeekDefault

// maxBodyBytes is the effective replay bound, always positive so a bad setting
// cannot disable the retry for every request.
func (r Retry) maxBodyBytes() int {
	if r.MaxBodyBytes > 0 {
		return r.MaxBodyBytes
	}
	return DefaultMaxBodyBytes
}

// concurrencyCode is the provider's code for the capacity rejection slotgate
// absorbs (RESEARCH.md section 2.2).
const concurrencyCode = "concurrency_limit_exceeded"

// retryStatus reports whether a response status is a provider failure that
// slotgate retries internally (RESEARCH.md section 5.5). 400/402/403/404 are not
// retried: they describe the request, not transient capacity.
//
// A 429 is a candidate here; whether this particular one is retried is decided
// by retryBody, which reads the provider's code.
func retryStatus(status int) bool {
	switch status {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	}
	return false
}

// retryAfter reads a Retry-After header and returns the wait it asks for. Both
// the delay-seconds and the HTTP-date forms are accepted; a malformed or past
// date is ignored.
func retryAfter(h http.Header, now time.Time) (time.Duration, bool) {
	raw := strings.TrimSpace(h.Get("Retry-After"))
	if raw == "" {
		return 0, false
	}
	if seconds, err := strconv.Atoi(raw); err == nil {
		if seconds < 0 {
			return 0, false
		}
		return time.Duration(seconds) * time.Second, true
	}
	when, err := http.ParseTime(raw)
	if err != nil {
		return 0, false
	}
	if !when.After(now) {
		return 0, true
	}
	return when.Sub(now), true
}

// wait sleeps for d or until ctx is done, whichever happens first. The timer is
// on the caller's clock, so a synctest bubble controls it.
func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// maxRetryBody bounds how much of a retryable response body is kept for
// calibration. The provider's 429 body is small; the bound keeps a hostile or
// misconfigured upstream from making a retry retain an unbounded response.
const maxRetryBody = 64 << 10

// retryBody reports whether a candidate retryable attempt is really one, given
// the bounded body it wrote (RESEARCH.md sections 2.2 and 5.5).
//
// A 429 is retried only when it is the capacity rejection. The provider
// documents exactly one 429 shape, so a body that does not parse as that shape
// is still retried; a body that names a different code is not, and the client
// gets the provider's answer unchanged.
//
// A truncated body is always retried. Its tail was dropped, so it can never be
// replayed to the client, and the provider's Content-Length would advertise
// bytes that are gone. Whether an oversized 429 is the client's answer is
// decided earlier, by attemptWriter while nothing has been dropped yet.
func retryBody(status int, body []byte, truncated bool) bool {
	if status != http.StatusTooManyRequests {
		return true
	}
	if truncated {
		return true
	}
	code, ok := parseProviderCode(body)
	if !ok || code == "" {
		return true
	}
	return code == concurrencyCode
}

// forwardable reports whether a 429's held prefix already proves the attempt is
// not the capacity rejection, so it is the client's answer rather than something
// to absorb. Only a 429 is ever forwarded this way: a 5xx has no provider answer
// to preserve.
//
// It is only sound while the whole body is still available, which is why
// attemptWriter asks it once, at the first overrun, on the prefix that write
// leaves behind. Once bytes have been dropped the answer no longer describes the
// body the client would receive, so the attempt can only be retried or answered
// with slotgate's own error.
func forwardable(status int, prefix []byte) bool {
	if status != http.StatusTooManyRequests {
		return false
	}
	code, ok := scanCode(prefix)
	return ok && code != "" && code != concurrencyCode
}

// attemptWriter writes one upstream attempt to the client. It owns its header
// map, so a held attempt's headers cannot leak into the response that commits.
//
// A retryable status is held rather than written: the loop decides whether the
// attempt is retried, answered as one of slotgate's own errors, or replayed to
// the client by forward, which is how a 429 the retry does not absorb reaches
// the client with the provider's status and body.
//
// Once any byte of an attempt has reached the client the attempt is committed,
// and a failure after that point cannot be retried because the client already
// has part of a response (RESEARCH.md section 5.5).
type attemptWriter struct {
	dst    http.ResponseWriter
	header http.Header

	code        int
	wroteHeader bool
	committed   bool

	// body is a bounded prefix of a swallowed response, kept so a 429 body can
	// be parsed for calibration and for the decision to retry the attempt.
	body bytes.Buffer
	// truncated reports that more body arrived than maxRetryBody held, so a
	// body cut mid-object cannot be trusted to parse.
	truncated bool
	// gate reports that the SSE gate is still deciding, so nothing of the
	// attempt has reached the client yet.
	gate bool
	// gateFailed reports that the first event was invalid, or that the stream
	// ended before one arrived. The attempt can then only be retried, exactly
	// like a retryable status, because no byte reached the client.
	gateFailed bool
}

func newAttemptWriter(dst http.ResponseWriter) *attemptWriter {
	return &attemptWriter{dst: dst, header: make(http.Header)}
}

func (w *attemptWriter) Header() http.Header { return w.header }

func (w *attemptWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	if status/100 == 1 {
		// An informational response does not commit the attempt: the final
		// status still follows. Its headers are only this attempt's, so they
		// are copied to the destination and the map is cleared.
		commitHeader(w.dst.Header(), w.header)
		w.dst.WriteHeader(status)
		clear(w.header)
		return
	}
	w.wroteHeader = true
	w.code = status
	if retryStatus(status) {
		// Hold the failure: nothing reaches the client yet, and the loop
		// decides whether this attempt is retried, answered as slotgate's own
		// error, or replayed by forward. The body below is collected for that
		// decision.
		return
	}
	// A 200 that is an SSE stream is not committed on headers alone: the
	// client stays at zero received bytes until the first complete event has
	// been validated, so an error-first or garbage stream is still retryable
	// (RESEARCH.md section 5.5).
	if status == http.StatusOK && isEventStream(w.header.Get("Content-Type")) && !encodedBody(w.header) {
		w.gate = true
		return
	}
	// Everything else, the client errors 400/402/403/404 included, is
	// forwarded as the proxy wrote it.
	w.commit(status)
}

// isEventStream reports whether a Content-Type header names an SSE stream.
func isEventStream(contentType string) bool {
	mediaType, _, _ := strings.Cut(contentType, ";")
	return strings.EqualFold(strings.TrimSpace(mediaType), "text/event-stream")
}

// encodedBody reports whether a response body is compressed. A compressed SSE
// stream cannot be checked as text, and the transport only leaves it compressed
// when the client itself asked for that encoding, so such a response is
// committed as before rather than gated.
func encodedBody(h http.Header) bool {
	encoding := strings.TrimSpace(h.Get("Content-Encoding"))
	return encoding != "" && !strings.EqualFold(encoding, "identity")
}

// commit writes the attempt's status and headers to the client exactly once.
func (w *attemptWriter) commit(status int) {
	if w.committed {
		return
	}
	w.committed = true
	commitHeader(w.dst.Header(), w.header)
	w.dst.WriteHeader(status)
}

func (w *attemptWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		// net/http writes an implicit 200 on the first body byte.
		w.WriteHeader(http.StatusOK)
	}
	if w.committed {
		return w.dst.Write(p)
	}
	if w.gate {
		return w.gateWrite(p)
	}
	if w.gateFailed {
		// The gate rejected this attempt: its bytes are discarded so the
		// retry can send the request again, and the proxy still sees a
		// successful write.
		return len(p), nil
	}
	// A swallowed retryable response: keep a bounded prefix for calibration
	// and report the whole write as accepted, so the proxy finishes the
	// attempt instead of treating it as a broken client.
	room := maxRetryBody - w.body.Len()
	if len(p) <= room {
		w.body.Write(p)
		return len(p), nil
	}
	// This is the first write past the bound, which is the only moment at which
	// the whole body is still available: nothing has been dropped yet. Add the
	// bytes this write would keep and decide once. A prefix that already names
	// a code the retry does not absorb means the attempt is the client's answer,
	// so the held prefix and the rest of this same write go out in order and the
	// provider's framing stays exact. A later write cannot re-open the decision:
	// the prefix is frozen and the dropped bytes are gone.
	if !w.truncated {
		if room > 0 {
			w.body.Write(p[:room])
		}
		if forwardable(w.code, w.body.Bytes()) {
			w.commit(w.code)
			_, _ = w.dst.Write(w.body.Bytes())
			w.body.Reset()
			_, err := w.dst.Write(p[room:])
			return len(p), err
		}
	}
	// Bytes past the bound are dropped from here on, so the attempt can only be
	// retried or answered with slotgate's own error body, never forwarded short
	// against the provider's Content-Length.
	w.truncated = true
	return len(p), nil
}

// gateWrite holds a 200 SSE attempt until its first complete event can be
// validated. Only the first event is buffered: once it is valid, the attempt
// commits and this same write's remaining bytes go straight to the client.
//
// A first event whose JSON does not parse, an error object with no payload
// beside it, or an event too large for the retry bound fails the gate, and the
// retry loop treats the attempt like any other retryable failure.
func (w *attemptWriter) gateWrite(p []byte) (int, error) {
	// The first event may end inside this write, with the held prefix carrying
	// part of it.
	if end := sseEventEnd(w.body.Bytes(), p); end >= 0 {
		if w.body.Len()+end > maxRetryBody {
			w.failGate()
			return len(p), nil
		}
		w.body.Write(p[:end])
		return w.decideGate(p[end:], len(p))
	}
	if w.body.Len()+len(p) > maxRetryBody {
		// No complete event fits the bound, so the stream is not a healthy one:
		// the first event of a real provider is small.
		w.failGate()
		return len(p), nil
	}
	w.body.Write(p)
	return len(p), nil
}

// decideGate settles the gate on the held first event, writes the attempt to
// the client when it is valid, and streams rest after it untouched. written is
// how much of the caller's write this call accepted, which is always all of it.
func (w *attemptWriter) decideGate(rest []byte, written int) (int, error) {
	if !validFirstEvent(w.body.Bytes()) {
		w.failGate()
		return written, nil
	}
	w.gate = false
	w.commit(w.code)
	_, _ = w.dst.Write(w.body.Bytes())
	w.body.Reset()
	if len(rest) == 0 {
		return written, nil
	}
	_, err := w.dst.Write(rest)
	return written, err
}

// failGate marks the attempt as one the retry can absorb. Nothing of it reached
// the client, so the bytes are dropped.
func (w *attemptWriter) failGate() {
	w.gate = false
	w.gateFailed = true
	w.body.Reset()
}

// abortGate marks a stream that ended before its first event was validated,
// which is the other way a 200 SSE attempt can fail with zero bytes sent: the
// upstream dropped the connection, or the response said 200 and then carried no
// event at all.
func (w *attemptWriter) abortGate() {
	if w.gate {
		w.failGate()
	}
}

// sseEventEnd returns the number of bytes of p that complete the first SSE
// event whose terminator starts in prefix (which may hold part of it) and ends
// in p, or -1 when p does not complete an event.
func sseEventEnd(prefix, p []byte) int {
	// A terminator can straddle the boundary only through the last three bytes
	// of the prefix: the longest blank line is four bytes. It is checked first,
	// because a later terminator inside p belongs to a later event.
	const overlap = 3
	if len(prefix) > 0 {
		tail := prefix[max(len(prefix)-overlap, 0):]
		joined := make([]byte, 0, len(tail)+len(p))
		joined = append(joined, tail...)
		joined = append(joined, p...)
		if end := terminatorEnd(joined); end > len(tail) {
			return end - len(tail)
		}
	}
	return terminatorEnd(p)
}

// terminatorEnd returns the length of the first complete blank line in b, or -1.
//
// The WhatWG event-stream grammar lets every line end with CRLF, LF or CR, so the
// blank line that dispatches an event is any two of those in sequence. Matching
// only "\n\n" and "\r\n\r\n" would leave a spec-legal mixed-ending stream (for
// example a data line ending in LF and a blank line ending in CRLF) without an
// event end, which the gate would then buffer to its bound and reject.
func terminatorEnd(b []byte) int {
	for i := range b {
		for _, term := range sseTerminators {
			if bytes.HasPrefix(b[i:], term) {
				return i + len(term)
			}
		}
	}
	return -1
}

// sseTerminators is the complete set of blank lines that end an SSE event. Each
// entry is two line endings in sequence, and the longest is listed first at its
// own position so a longer blank line is never cut short by a shorter prefix of
// it. The set is closed: a bare "\r\n" is one line ending, not a blank line, and
// CR followed by LF cannot be told apart from that CRLF, so it needs no entry.
var sseTerminators = [...][]byte{
	[]byte("\r\n\r\n"),
	[]byte("\r\n\r"),
	[]byte("\r\n\n"),
	[]byte("\r\r\n"),
	[]byte("\r\r"),
	[]byte("\n\r\n"),
	[]byte("\n\r"),
	[]byte("\n\n"),
}

// validFirstEvent reports whether an SSE event is proof that the stream is a
// real one: at least one data line whose JSON parses, and not a bare error
// object with no payload beside it (issue #38). Full protocol conformance is
// the client's job; the gate only catches "the stream is garbage from event
// one".
func validFirstEvent(event []byte) bool {
	var data bytes.Buffer
	for _, line := range sseLines(event) {
		value, ok := bytes.CutPrefix(line, []byte("data:"))
		if !ok {
			continue
		}
		value = bytes.TrimPrefix(value, []byte(" "))
		if data.Len() > 0 {
			data.WriteByte('\n')
		}
		data.Write(value)
	}
	payload := bytes.TrimSpace(data.Bytes())
	if len(payload) == 0 {
		return false
	}
	if bytes.Equal(payload, []byte("[DONE]")) {
		// The OpenAI end-of-stream sentinel is a complete, well-formed stream
		// even when it is the only event.
		return true
	}
	var parsed any
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return false
	}
	object, ok := parsed.(map[string]any)
	if !ok {
		// A JSON value that is not an object cannot be the provider's error
		// envelope, so it is not the garbage this gate is for.
		return true
	}
	if errorValue, has := object["error"]; has && errorValue != nil {
		if hasChoice(object) {
			return true
		}
		return false
	}
	if kind, _ := object["type"].(string); kind == "error" && !hasChoice(object) {
		return false
	}
	return true
}

// sseLines splits an event into its lines. SSE ends a line with CRLF, LF or CR,
// so all three are accepted, and the final line needs no ending at all.
func sseLines(event []byte) [][]byte {
	lines := make([][]byte, 0, 2)
	start := 0
	for i := 0; i < len(event); i++ {
		switch event[i] {
		case '\r':
			lines = append(lines, event[start:i])
			if i+1 < len(event) && event[i+1] == '\n' {
				i++
			}
			start = i + 1
		case '\n':
			lines = append(lines, event[start:i])
			start = i + 1
		}
	}
	return append(lines, event[start:])
}

// hasChoice reports whether a decoded event object carries model output, which
// distinguishes a real first chunk from an error envelope that also names an
// error type.
func hasChoice(object map[string]any) bool {
	for _, key := range []string{"choices", "delta", "content"} {
		if _, ok := object[key]; ok {
			return true
		}
	}
	return false
}

// FlushError is what http.ResponseController uses. A swallowed attempt is not
// flushed to the client; a committed one flushes as it always did.
func (w *attemptWriter) FlushError() error {
	if !w.committed {
		return nil
	}
	return http.NewResponseController(w.dst).Flush()
}

// Unwrap exposes the underlying writer for capabilities other than flushing,
// such as protocol upgrades.
func (w *attemptWriter) Unwrap() http.ResponseWriter { return w.dst }

// retryable reports whether the attempt was a swallowed retryable failure, so
// nothing reached the client and the request can be tried again. A 429 for any
// other reason than the capacity rejection is not retryable, and is replayed to
// the client as the provider wrote it.
func (w *attemptWriter) retryable() bool {
	if w.gateFailed {
		// The first SSE event was invalid, or the stream ended before one, and
		// nothing reached the client: the attempt can be retried.
		return !w.committed
	}
	return w.wroteHeader && !w.committed && retryStatus(w.code) && retryBody(w.code, w.body.Bytes(), w.truncated)
}

// forward replays a held attempt to the client. It is how a 429 that is not the
// capacity rejection reaches the client: the attempt was held back while the
// retry loop decided, and this writes it out exactly as the provider did, with
// the body bytes kept from the held writes. It is a no-op for an attempt that
// already committed.
func (w *attemptWriter) forward() {
	if w.committed || !w.wroteHeader || !retryStatus(w.code) {
		return
	}
	w.commit(w.code)
	_, _ = w.dst.Write(w.body.Bytes())
}

// commitHeader replaces dst with a copy of src. The proxy copies into its own
// header map, so a swallowed attempt never touches the client's.
func commitHeader(dst, src http.Header) {
	clear(dst)
	for key, values := range src {
		dst[key] = append([]string(nil), values...)
	}
}

// bodyReplay keeps the whole request body so every retry attempt sends the same
// bytes. It is only built when more than one attempt is configured; with no
// retry the request body streams through untouched. The bytes are held for the
// life of the request, which is the price of replaying a retried upload.
//
// Only a fully held body is ever replayed. A body beyond the replay bound is not
// buffered at all: capped marks that request, and the handler serves it with the
// retry disabled so its body streams through untouched.
type bodyReplay struct {
	body []byte
	has  bool
	// capped reports that the body was too large to hold, so no attempt can be
	// replayed and the request gets one attempt.
	capped bool
}

// newBodyReplay reads the request body and closes it, keeping at most limit
// bytes. The bytes are held only for the duration of the request.
//
// A body beyond the bound is left unread past the point that proves its size:
// what was read goes back in front of the remaining stream, so the single
// attempt forwards the body byte for byte, exactly as the no-retry path does.
func newBodyReplay(r *http.Request, limit int) (*bodyReplay, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return &bodyReplay{}, nil
	}
	// One byte past the bound is enough to tell an oversized body apart from a
	// held one, without reading the rest of it into memory.
	data, err := io.ReadAll(io.LimitReader(r.Body, int64(limit)+1))
	if err != nil {
		return nil, fmt.Errorf("read request body: %w", err)
	}
	if len(data) > limit {
		rest := r.Body
		r.Body = &peekedBody{Reader: io.MultiReader(bytes.NewReader(data), rest), Closer: rest}
		return &bodyReplay{capped: true}, nil
	}
	if err := r.Body.Close(); err != nil {
		return nil, fmt.Errorf("close request body: %w", err)
	}
	return &bodyReplay{body: data, has: true}, nil
}

// rewind points r at a fresh copy of the recorded body for the next attempt.
func (b *bodyReplay) rewind(r *http.Request) {
	if !b.has {
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(b.body))
	r.ContentLength = int64(len(b.body))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(b.body)), nil
	}
}

// providerReport is the machine-readable part of the provider's 429 body
// (RESEARCH.md section 2.2).
type providerReport struct {
	Limit          float64 `json:"limit"`
	SlotsRequested float64 `json:"slots_requested"`
	SlotsInUse     float64 `json:"slots_in_use"`
	Code           string  `json:"code"`
}

// parseProviderCode reads the provider's error code from a 429 body. It is
// separate from the calibration parse because the code is present on every
// rejection, while the slot numbers are only present on a capacity rejection: a
// 429 for another reason must still be recognised as one.
func parseProviderCode(body []byte) (string, bool) {
	if len(bytes.TrimSpace(body)) == 0 {
		return "", false
	}
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return "", false
	}
	return envelope.Error.Code, true
}

// scanCode reads the first "code" string member out of a JSON prefix that may
// end mid-object, which is what a 429 body cut at the held bound looks like.
// The prefix is a valid JSON document only up to the cut, so it is scanned
// rather than decoded: a quote inside a string is escaped, so a bare `"code"`
// can only be a member name, and a value the prefix cuts in half is reported as
// no code at all.
func scanCode(prefix []byte) (string, bool) {
	const key = `"code"`
	for rest := prefix; ; {
		i := bytes.Index(rest, []byte(key))
		if i < 0 {
			return "", false
		}
		rest = bytes.TrimLeft(rest[i+len(key):], " \t\r\n:")
		if len(rest) > 0 && rest[0] == '"' {
			if end := endOfString(rest); end > 0 {
				var code string
				if err := json.Unmarshal(rest[:end], &code); err == nil {
					return code, true
				}
			}
		}
	}
}

// endOfString returns the length of the JSON string literal s starts with,
// closing quote included, or 0 when the prefix ends before that quote.
func endOfString(s []byte) int {
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++ // the escaped byte cannot end the string
		case '"':
			return i + 1
		}
	}
	return 0
}

// parseProviderReport reads the error object of a 429 body. It reports false
// when the body carries none of the slot fields: an empty prefix or a body of a
// different shape is not a calibration signal.
func parseProviderReport(body []byte) (providerReport, bool) {
	if len(bytes.TrimSpace(body)) == 0 {
		return providerReport{}, false
	}
	var envelope struct {
		Error providerReport `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return providerReport{}, false
	}
	report := envelope.Error
	if report.Limit == 0 && report.SlotsRequested == 0 && report.SlotsInUse == 0 {
		return providerReport{}, false
	}
	return report, true
}

// slotsPerUnit is config.WeightScale: capacity and weights are scaled by 2 so
// the limiter works in integers, while the provider reports whole slots.
const slotsPerUnit = config.WeightScale

// localView is slotgate's own scaled budget expressed in the provider's units.
type localView struct {
	capacity float64
	inUse    float64
}

// localView reports the budget in provider units, when one is configured.
func localViewOf(b Budget) (localView, bool) {
	if b == nil {
		return localView{}, false
	}
	return localView{
		capacity: float64(b.Capacity()) / slotsPerUnit,
		inUse:    float64(b.InUse()) / slotsPerUnit,
	}, true
}

// Calibration reports what the provider's 429 bodies revealed, for /slots
// (RESEARCH.md section 8).
type Calibration interface {
	// ProviderSlotsInUse is the last slots_in_use a 429 body reported.
	ProviderSlotsInUse() int64
	// Absorbed429 is the number of provider 429s retried internally instead of
	// being returned to the client.
	Absorbed429() int64
	// AbsorbedStreams is the number of 200 SSE streams retried internally
	// because their first event was invalid or missing (issue #38).
	AbsorbedStreams() int64
}

// observer is the write side of a Calibration: the retry layer records what a
// 429 body revealed through it, while /slots reads the interface above. Keeping
// the write side unexported is why calibrate type-asserts instead of taking the
// concrete type.
type observer interface {
	observe(report providerReport, reportOK bool)
	observeStream()
}

// calibration is the Calibration the retry layer writes to. It is safe for
// concurrent use.
type calibration struct {
	logger *slog.Logger
	budget Budget

	mu         sync.Mutex
	slotsInUse int64
	absorbed   int64
	streams    int64
}

// NewCalibration returns a Calibration that records the provider signals the
// retry layer sees. budget, when non-nil, is slotgate's own view used to warn
// when a 429 body disagrees with it. The same value is handed to both the /slots
// handler and the /v1 handler, so the report shows what the retries absorbed.
func NewCalibration(logger *slog.Logger, budget Budget) Calibration {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &calibration{logger: logger, budget: budget}
}

func (c *calibration) ProviderSlotsInUse() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.slotsInUse
}

func (c *calibration) Absorbed429() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.absorbed
}

func (c *calibration) AbsorbedStreams() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streams
}

// observeStream records one 200 SSE stream the gate rejected before any byte
// reached the client.
func (c *calibration) observeStream() {
	c.mu.Lock()
	c.streams++
	c.mu.Unlock()
}

// observe records one absorbed 429. reportOK is false when the body did not
// carry the provider's slot fields, in which case only the absorbed count
// moves.
//
// The two comparisons are deliberately different levels. `slots_in_use` is the
// number slotgate can be wrong about: a disagreement means the local view of the
// ledger has drifted, so it is a WARN. The provider's `limit` is not a slotgate
// number at all: RESEARCH.md section 2.3 recommends running below the documented
// limit (5 slots, capacity 4), and with that tuning every absorbed 429 would warn
// for a reason the operator chose on purpose. A limit that differs from local
// capacity is therefore reported at INFO, with the numbers, and withheld from
// the warning signal. The comparison is against the local budget at the moment of
// the rejection, after the slot was released.
func (c *calibration) observe(report providerReport, reportOK bool) {
	c.mu.Lock()
	c.absorbed++
	if reportOK {
		c.slotsInUse = int64(math.Round(report.SlotsInUse))
	}
	c.mu.Unlock()

	if !reportOK {
		return
	}
	local, ok := localViewOf(c.budget)
	if !ok {
		return
	}
	fields := []any{
		slog.Float64("provider_limit", report.Limit),
		slog.Float64("provider_slots_in_use", report.SlotsInUse),
		slog.Float64("provider_slots_requested", report.SlotsRequested),
		slog.Float64("local_capacity", local.capacity),
		slog.Float64("local_in_use", local.inUse),
	}
	if math.Abs(report.SlotsInUse-local.inUse) >= 0.001 {
		c.logger.Warn("provider slots_in_use disagrees with local slot view", fields...)
		return
	}
	if math.Abs(report.Limit-local.capacity) >= 0.001 {
		c.logger.Info("provider limit differs from local capacity", fields...)
	}
}

// slotLease is the request's hold on the weighted budget. The retry loop gives
// the slot back before a backoff and takes it again afterwards, so a request
// waiting to retry does not idle capacity another request could use
// (RESEARCH.md section 5.5).
type slotLease struct {
	weight    int64
	priority  limiter.Priority
	release   func()
	reacquire func(ctx context.Context, weight int64, priority limiter.Priority) (func(), error)
	// onRelease runs when the slot goes back, onAcquire when it is taken again,
	// so an observer of the hold (the watchdog) follows the capacity rather
	// than the whole request, backoff included.
	onRelease func()
	onAcquire func()
}

func newSlotLease(weight int64, priority limiter.Priority, release func(), reacquire func(context.Context, int64, limiter.Priority) (func(), error)) *slotLease {
	return &slotLease{weight: weight, priority: priority, release: release, reacquire: reacquire}
}

// releaseSlot hands the weighted slot back. It is a no-op after the slot was
// already given back, or when the request holds none.
func (l *slotLease) releaseSlot() {
	if l.release == nil {
		return
	}
	l.release()
	l.release = nil
	if l.onRelease != nil {
		l.onRelease()
	}
}

// acquireSlot takes the weighted slot again after a backoff, at the same
// priority the request was admitted with, so a background request that retries
// does not jump ahead of background waiters that never got in. A retry does not
// take a second request-start token: the request already started.
func (l *slotLease) acquireSlot(ctx context.Context) error {
	if l.release != nil || l.weight <= 0 || l.reacquire == nil {
		return nil
	}
	release, err := l.reacquire(ctx, l.weight, l.priority)
	if err != nil {
		return err
	}
	l.release = release
	if l.onAcquire != nil {
		l.onAcquire()
	}
	return nil
}
