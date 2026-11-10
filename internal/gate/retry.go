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
	// Jitter returns a value in [0, 1) that scales the backoff down to between a
	// half and the full delay. A nil Jitter uses math/rand/v2, so concurrent
	// requests do not retry in lockstep.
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
// is still retried; a body that parses and names a different code is not, and
// the client gets the provider's answer unchanged.
func retryBody(status int, body []byte, truncated bool) bool {
	if status != http.StatusTooManyRequests {
		return true
	}
	if truncated {
		// A body larger than the bound cannot be parsed, but it is still a
		// 429: the provider documents exactly one 429 shape, so it is treated
		// like an unparseable body and retried. Forwarding it is not an
		// option, because only the held prefix survived, and the provider's
		// Content-Length would advertise bytes that were dropped.
		return true
	}
	code, ok := parseProviderCode(body)
	if !ok || code == "" {
		return true
	}
	return code == concurrencyCode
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
	// Everything else, the client errors 400/402/403/404 included, is
	// forwarded as the proxy wrote it.
	w.commit(status)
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
	if !w.committed {
		// A swallowed retryable response: keep a bounded prefix for
		// calibration and report the whole write as accepted, so the proxy
		// finishes the attempt instead of treating it as a broken client.
		if n := maxRetryBody - w.body.Len(); n > 0 {
			w.body.Write(p[:min(len(p), n)])
			if len(p) > n {
				w.truncated = true
			}
		} else {
			w.truncated = true
		}
		return len(p), nil
	}
	return w.dst.Write(p)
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
type bodyReplay struct {
	body []byte
	has  bool
}

// newBodyReplay reads the request body and closes it. The bytes are held only
// for the duration of the request.
func newBodyReplay(r *http.Request) (*bodyReplay, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return &bodyReplay{}, nil
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, fmt.Errorf("read request body: %w", err)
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
const slotsPerUnit = 2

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
}

// observer is the write side of a Calibration: the retry layer records what a
// 429 body revealed through it, while /slots reads the interface above. Keeping
// the write side unexported is why calibrate type-asserts instead of taking the
// concrete type.
type observer interface {
	observe(report providerReport, reportOK bool)
}

// calibration is the Calibration the retry layer writes to. It is safe for
// concurrent use.
type calibration struct {
	logger *slog.Logger
	budget Budget

	mu         sync.Mutex
	slotsInUse int64
	absorbed   int64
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

// observe records one absorbed 429. reportOK is false when the body did not
// carry the provider's slot fields, in which case only the absorbed count
// moves. The mismatch warning compares the provider's numbers with the local
// budget at the moment of the rejection, after the slot was released.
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
	if math.Abs(report.Limit-local.capacity) < 0.001 &&
		math.Abs(report.SlotsInUse-local.inUse) < 0.001 {
		return
	}
	c.logger.Warn("provider 429 disagrees with local slot view",
		slog.Float64("provider_limit", report.Limit),
		slog.Float64("provider_slots_in_use", report.SlotsInUse),
		slog.Float64("provider_slots_requested", report.SlotsRequested),
		slog.Float64("local_capacity", local.capacity),
		slog.Float64("local_in_use", local.inUse),
	)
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
