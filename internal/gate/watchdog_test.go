package gate

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// holdWarnLine is the warning the watchdog emits, read back as fields.
type holdWarnLine struct {
	msg      string
	method   string
	path     string
	model    string
	weight   int64
	heldMS   int64
	holdWarn int64
}

// watchLines returns the watchdog warnings in out, in order.
func watchLines(t *testing.T, out string) []holdWarnLine {
	t.Helper()
	var lines []holdWarnLine
	for _, raw := range strings.Split(strings.TrimSpace(out), "\n") {
		if raw == "" {
			continue
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(raw), &got); err != nil {
			t.Fatalf("log line %q is not JSON: %v", raw, err)
		}
		msg, _ := got["msg"].(string)
		if msg != "slot held longer than hold_warn_ms" {
			continue
		}
		line := holdWarnLine{msg: msg}
		line.method, _ = got["method"].(string)
		line.path, _ = got["path"].(string)
		line.model, _ = got["model"].(string)
		line.weight = whole(got["weight"])
		line.heldMS = whole(got["held_ms"])
		line.holdWarn = whole(got["hold_warn_ms"])
		lines = append(lines, line)
	}
	return lines
}

// whole reads a JSON number field as the integer the logger wrote.
func whole(v any) int64 {
	f, ok := v.(float64)
	if !ok {
		return -1
	}
	return int64(f)
}

// TestHoldWatchdogFiresOnce is the issue's watchdog criterion: a hold longer
// than the threshold emits exactly one warning, and a hold that finishes in time
// emits none. The synctest bubble makes both halves exact: nothing fires before
// the threshold, and one line fires once past it.
func TestHoldWatchdogFiresOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		hold := make(chan struct{})
		admitter := &fakeAdmitter{}
		h := New(Options{
			Proxy: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				<-hold
				w.WriteHeader(http.StatusOK)
			}),
			Logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
			Admitter: admitter,
			Resolve:  modelWeight("glm-5.3:dev", 4),
		})

		done := make(chan struct{})
		go func() {
			defer close(done)
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
		}()

		// The request is streaming: the hold is armed, nothing has fired yet.
		time.Sleep(DefaultHoldWarn - time.Nanosecond)
		synctest.Wait()
		if got := watchLines(t, logs.String()); len(got) != 0 {
			t.Fatalf("warnings just under the hold limit = %d, want 0", len(got))
		}

		// Past the limit the warning fires, once.
		time.Sleep(2 * time.Nanosecond)
		synctest.Wait()
		got := watchLines(t, logs.String())
		if len(got) != 1 {
			t.Fatalf("warnings past the hold limit = %d, want 1", len(got))
		}
		line := got[0]
		if want := DefaultHoldWarn.Milliseconds(); line.heldMS != want {
			t.Errorf("hold warning held_ms = %d, want %d", line.heldMS, want)
		}
		if want := DefaultHoldWarn.Milliseconds(); line.holdWarn != want {
			t.Errorf("hold warning hold_warn_ms = %d, want %d", line.holdWarn, want)
		}
		if line.model != "glm-5.3:dev" || line.weight != 4 {
			t.Errorf("hold warning model, weight = %q, %d, want %q, 4", line.model, line.weight, "glm-5.3:dev")
		}
		if line.method != http.MethodPost || line.path != "/v1/chat/completions" {
			t.Errorf("hold warning method, path = %q, %q, want %q, %q",
				line.method, line.path, http.MethodPost, "/v1/chat/completions")
		}

		// Much later the hold is still the same one: no second line.
		time.Sleep(DefaultHoldWarn)
		synctest.Wait()
		if got := watchLines(t, logs.String()); len(got) != 1 {
			t.Errorf("warnings after a second interval = %d, want still 1", len(got))
		}
		if got := admitter.released.Load(); got != 0 {
			t.Errorf("releases while streaming = %d, want 0; the watchdog must never release", got)
		}

		close(hold)
		<-done
		if got := admitter.released.Load(); got != 1 {
			t.Errorf("releases after the stream finished = %d, want 1", got)
		}
	})
}

// TestHoldWatchdogSilentWhenReleasedInTime covers the other half: a request that
// releases before the threshold leaves no timer behind and logs nothing.
func TestHoldWatchdogSilentWhenReleasedInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		h := New(Options{
			Proxy:    okProxy(new(atomic.Int64)),
			Logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
			Admitter: &fakeAdmitter{},
			Resolve:  modelWeight("glm-5.3:dev", 4),
		})
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
		if got := h.hold.active(); got != 0 {
			t.Fatalf("held watches after the request finished = %d, want 0", got)
		}

		time.Sleep(2 * DefaultHoldWarn)
		synctest.Wait()
		if got := watchLines(t, logs.String()); len(got) != 0 {
			t.Errorf("warnings for a finished request = %d, want 0", len(got))
		}
	})
}

// TestHoldWatchdogThresholdFromOptions proves the knob reaches the watchdog, and
// that a negative threshold disables it outright.
func TestHoldWatchdogThresholdFromOptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		hold := make(chan struct{})
		h := New(Options{
			Proxy: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				<-hold
				w.WriteHeader(http.StatusOK)
			}),
			Logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
			Admitter: &fakeAdmitter{},
			Resolve:  modelWeight("mimo-v2.6-flash:dev", 1),
			HoldWarn: 2 * time.Minute,
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
		}()

		time.Sleep(2*time.Minute + time.Nanosecond)
		synctest.Wait()
		got := watchLines(t, logs.String())
		if len(got) != 1 || got[0].holdWarn != (2*time.Minute).Milliseconds() {
			t.Fatalf("warnings for a 2m threshold = %+v, want one carrying hold_warn_ms 120000", got)
		}
		close(hold)
		<-done

		disabled := New(Options{
			Proxy:    okProxy(new(atomic.Int64)),
			Admitter: &fakeAdmitter{},
			Resolve:  modelWeight("glm-5.3:dev", 4),
			HoldWarn: -1,
		})
		if disabled.hold != nil {
			t.Error("HoldWarn -1 built a watchdog, want nil (disabled)")
		}
	})
}
