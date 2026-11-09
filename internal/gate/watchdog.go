package gate

import (
	"errors"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync"
	"time"
)

// DefaultHoldWarn is the documented hold threshold (RESEARCH.md section 5.2,
// hold_warn_ms: 900000): a request that holds a slot longer than this is worth a
// warning, because a leaked slot silently reduces capacity and a leaked upstream
// request keeps the provider's ledger occupied.
const DefaultHoldWarn = 900 * time.Second

// watchdog warns when a request holds its slot for too long. It is the
// observability half of the leak story, not a reaper: it never releases
// capacity, because a slot released while its request still runs would
// over-subscribe the provider. The release half is the deferred finish at the
// acquire site (RESEARCH.md section 5.1).
//
// A hold is tracked by one timer only, so a long request costs one timer, not one
// per check. The timer fires once, after the threshold, and an armed hold never
// re-arms: exactly one warning line per over-long hold.
type watchdog struct {
	threshold time.Duration
	logger    *slog.Logger
	// now is time.Now unless a test replaces it; held_ms is measured on it.
	now func() time.Time

	mu      sync.Mutex
	holds   map[int64]*hold
	nextID  int64
	expired int64
}

// hold is one request's armed watchdog. The timer is stopped on release, so a
// hold that ends in time never reads expired: the mutex decides which side wins
// when the threshold and the release land together.
type hold struct {
	id      int64
	model   string
	method  string
	path    string
	weight  int64
	started time.Time
	timer   *time.Timer
}

// newWatchdog returns a watchdog that warns once per hold longer than threshold.
// A non-positive threshold disables the watchdog: returns nil, so every method on
// a nil watchdog is a no-op and the request path stays branch-free.
func newWatchdog(threshold time.Duration, logger *slog.Logger) *watchdog {
	if threshold <= 0 || logger == nil {
		return nil
	}
	return &watchdog{
		threshold: threshold,
		logger:    logger,
		now:       time.Now,
		holds:     make(map[int64]*hold),
	}
}

// watch arms the watchdog for one hold. The returned function stops it and must
// be called when the hold ends, on every path, including a panic in the proxy.
func (w *watchdog) watch(req Request, r *http.Request) (stop func()) {
	if w == nil {
		return func() {}
	}
	w.mu.Lock()
	w.nextID++
	h := &hold{
		id:      w.nextID,
		model:   req.Model,
		method:  r.Method,
		path:    r.URL.Path,
		weight:  req.Weight,
		started: w.now(),
	}
	w.holds[h.id] = h
	// time.AfterFunc is not started while the mutex is held for long; the
	// callback takes the same mutex, so a fire race is resolved by whoever
	// gets it first: a released hold is gone from the map and stays silent.
	h.timer = time.AfterFunc(w.threshold, func() { w.fire(h.id) })
	w.mu.Unlock()
	return func() { w.release(h.id) }
}

// release disarms a hold. It is idempotent, so a defensive stop against an
// already finished hold is silent.
func (w *watchdog) release(id int64) {
	if w == nil {
		return
	}
	w.mu.Lock()
	h, ok := w.holds[id]
	if ok {
		delete(w.holds, id)
	}
	w.mu.Unlock()
	if ok {
		h.timer.Stop()
	}
}

// fire warns about hold id if it is still running. The warning is emitted after
// the mutex is dropped: a slow log sink must not delay admission.
func (w *watchdog) fire(id int64) {
	w.mu.Lock()
	h, ok := w.holds[id]
	if !ok {
		w.mu.Unlock()
		return // released before the threshold: nothing to report
	}
	delete(w.holds, id)
	w.expired++
	w.mu.Unlock()

	// The line repeats the request identity and the slot it holds, and carries
	// no header value and no body bytes: Authorization is a secret.
	w.logger.Warn("slot held longer than hold_warn_ms",
		slog.String("method", h.method),
		slog.String("path", h.path),
		slog.String("model", h.model),
		slog.Int64("weight", h.weight),
		slog.Int64("held_ms", w.now().Sub(h.started).Milliseconds()),
		slog.Int64("hold_warn_ms", w.threshold.Milliseconds()),
	)
}

// active is the number of holds being watched, expired the number that have
// warned so far.
func (w *watchdog) active() int {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.holds)
}

func (w *watchdog) warned() int64 {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.expired
}

// serveProxy runs the proxy under the watchdog and answers a panic with 502
// after upstream may have been contacted, so a fault in the proxy path is a
// failed request rather than a leaked slot or a dropped connection.
//
// sent1xx reports that an informational 100 went out on this request before the
// recorder existed, which the recorder cannot see. Such a response has no final
// status, and a final status written after a 1xx is what net/http considers
// superfluous, so a second one would be dropped. The panic is then re-raised
// instead: it is what closes a connection whose response is not complete.
func (h *Handler) serveProxy(w http.ResponseWriter, r *http.Request, rec *recorder, sent1xx bool) {
	defer func() {
		p := recover()
		if p == nil {
			return
		}
		if err, ok := p.(error); ok && errors.Is(err, http.ErrAbortHandler) {
			panic(p) // the proxy aborted deliberately; release runs, panic continues
		}
		// The proxy path is documented to be non-panicking, so this is a bug:
		// report it once, with the stack, and keep the capacity contract.
		h.logger.Error("panic in proxy",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.String("panic", panicValue(p)),
			slog.String("stack", string(debug.Stack())))
		// A 1xx is only informational: unless a final status has gone out, the
		// response is incomplete and net/http must abort the connection. Both
		// originals count, the 100 acceptUpload sent and any 1xx the proxy
		// forwarded through the recorder.
		if sent1xx || rec.status() == http.StatusContinue {
			panic(p)
		}
		if rec.code == 0 {
			rec.WriteHeader(http.StatusBadGateway)
		}
	}()
	h.proxy.ServeHTTP(rec, r)
}

// panicValue renders a recovered value for the log line.
func panicValue(p any) string {
	if err, ok := p.(error); ok {
		return err.Error()
	}
	if s, ok := p.(string); ok {
		return s
	}
	return "unprintable panic value"
}
