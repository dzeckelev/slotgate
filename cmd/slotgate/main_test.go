package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"slotgate/internal/config"
	"slotgate/internal/gate"
	"slotgate/internal/limiter"
	"slotgate/internal/upstreamtest"
)

// freeAddr returns a loopback address with a currently free port.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func TestRunServesAndShutsDown(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got, want := r.URL.RequestURI(), "/v1/chat/completions?stream=true"; got != want {
			t.Errorf("upstream request URI = %q, want %q", got, want)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer upstream.Close()

	addr := freeAddr(t)
	t.Setenv(config.EnvConfig, filepath.Join(t.TempDir(), "absent.yaml"))
	t.Setenv(config.EnvListen, addr)
	t.Setenv(config.EnvCapacity, "4")
	t.Setenv(config.EnvUpstream, upstream.URL+"/v1")

	done := make(chan error, 1)
	go func() { done <- run(nil, io.Discard) }()

	// Wait for the listener to accept.
	client := &http.Client{Timeout: 2 * time.Second}
	var resp *http.Response
	deadline := time.Now().Add(5 * time.Second)
	for {
		r, err := client.Get("http://" + addr + "/healthz")
		if err == nil {
			resp = r
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server never came up: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "ok" {
		t.Fatalf("healthz = %d %q", resp.StatusCode, body)
	}

	r, err := client.Get("http://" + addr + "/v1/chat/completions?stream=true")
	if err != nil {
		t.Fatal(err)
	}
	proxied, _ := io.ReadAll(r.Body)
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("proxied status = %d, want 200", r.StatusCode)
	}
	if string(proxied) != "data: [DONE]\n\n" {
		t.Fatalf("proxied body = %q, want the upstream stream", proxied)
	}

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("server did not shut down after SIGTERM")
	}
}

func TestRunRejectsUnknownFlag(t *testing.T) {
	if err := run([]string{"--nope"}, io.Discard); err == nil {
		t.Fatal("want error for unknown flag")
	}
}

func TestRunRejectsInvalidConfig(t *testing.T) {
	t.Setenv(config.EnvConfig, filepath.Join(t.TempDir(), "absent.yaml"))
	t.Setenv(config.EnvCapacity, "-1")
	if err := run(nil, io.Discard); err == nil {
		t.Fatal("want error for invalid capacity")
	}
}

// TestHealthzAndSlotsAnswerWhileSaturated is the issue's first acceptance
// criterion: neither local endpoint is admitted, so a saturated slot budget
// cannot block them.
func TestHealthzAndSlotsAnswerWhileSaturated(t *testing.T) {
	upstream, err := url.Parse("http://127.0.0.1:1/v1")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4): %v", err)
	}
	if err := pool.Acquire(context.Background(), 4); err != nil {
		t.Fatalf("Acquire whole capacity: %v", err)
	}
	defer pool.Release(4)

	table, err := config.Defaults().Table()
	if err != nil {
		t.Fatalf("config.Defaults().Table(): %v", err)
	}
	srv := httptest.NewServer(newHandler(upstream, table, slog.New(slog.DiscardHandler), pool, config.Starts{PerMinute: 20, Burst: 8}, 0, config.Defaults().Retry))
	defer srv.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	resp, err := client.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz with the budget saturated: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "ok" {
		t.Errorf("GET /healthz with the budget saturated = %d %q, want 200 \"ok\"", resp.StatusCode, body)
	}

	resp, err = client.Get(srv.URL + "/slots")
	if err != nil {
		t.Fatalf("GET /slots with the budget saturated: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /slots with the budget saturated = %d, want 200", resp.StatusCode)
	}
	var slots gate.Slots
	if err := json.Unmarshal(body, &slots); err != nil {
		t.Fatalf("GET /slots body %q is not JSON: %v", body, err)
	}
	if slots.InUse != pool.Capacity() {
		t.Errorf("GET /slots in_use = %d, want capacity %d", slots.InUse, pool.Capacity())
	}
	if slots.Queued != 0 {
		t.Errorf("GET /slots queued = %d, want 0 with nobody waiting", slots.Queued)
	}
}

// TestHoldWarnThreshold maps hold_warn_ms onto the gate's threshold: the
// documented default is 15 minutes, and a non-positive setting disables the
// warning rather than warning immediately.
func TestHoldWarnThreshold(t *testing.T) {
	tests := []struct {
		in   int
		want time.Duration
	}{
		{in: 900000, want: 15 * time.Minute},
		{in: 1, want: time.Millisecond},
		{in: 0, want: -1},
		{in: -5, want: -1},
	}
	for _, tc := range tests {
		t.Run(strconv.Itoa(tc.in), func(t *testing.T) {
			cfg := config.Defaults()
			cfg.HoldWarnMS = tc.in
			if got := holdWarn(cfg); got != tc.want {
				t.Errorf("holdWarn(hold_warn_ms=%d) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

// TestAbsorbed429ReachesSlots is the end-to-end calibration wiring check: a 429
// the /v1 handler absorbs is visible on /slots, which proves both handlers share
// one calibration value.
func TestAbsorbed429ReachesSlots(t *testing.T) {
	u := upstreamtest.New(t, upstreamtest.Options{
		Limit:  5,
		Chunks: 1,
		Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests}},
	})
	// A real client talks to the double, so its URL is available.
	upstream, err := url.Parse(u.URL())
	if err != nil {
		t.Fatal(err)
	}
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4): %v", err)
	}
	table, err := config.Defaults().Table()
	if err != nil {
		t.Fatalf("config.Defaults().Table(): %v", err)
	}
	srv := httptest.NewTestServer(t, newHandlerWithTransport(
		upstream, u.Client().Transport, table, slog.New(slog.DiscardHandler), pool,
		config.Starts{PerMinute: 20, Burst: 8}, 0, config.Retry{Attempts: 3, BaseDelayMS: 1},
	))
	client := srv.Client()

	// One attempt is absorbed, the next succeeds: the request returns 200.
	resp, err := client.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"glm-5.3:dev"}`))
	if err != nil {
		t.Fatalf("POST /v1: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1 status = %d, want 200 with one absorbed 429", resp.StatusCode)
	}

	resp, err = client.Get(srv.URL + "/slots")
	if err != nil {
		t.Fatalf("GET /slots: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var slots gate.Slots
	if err := json.Unmarshal(body, &slots); err != nil {
		t.Fatalf("GET /slots body %q is not JSON: %v", body, err)
	}
	if slots.Absorbed429 != 1 {
		t.Errorf("GET /slots absorbed_429s = %d, want 1", slots.Absorbed429)
	}
}

// TestRetriedErrorReachesSlots is the calibration wiring check with retries on:
// a 429 the /v1 handler retried is visible on /slots, which proves both handlers
// share one calibration value.
func TestRetriedErrorReachesSlots(t *testing.T) {
	u := upstreamtest.New(t, upstreamtest.Options{
		Limit:  5,
		Chunks: 1,
		Faults: []upstreamtest.Fault{
			{Status: http.StatusTooManyRequests},
			{Status: http.StatusTooManyRequests},
			{Status: http.StatusTooManyRequests},
		},
	})
	upstream, err := url.Parse(u.URL())
	if err != nil {
		t.Fatal(err)
	}
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4): %v", err)
	}
	table, err := config.Defaults().Table()
	if err != nil {
		t.Fatalf("config.Defaults().Table(): %v", err)
	}
	srv := httptest.NewTestServer(t, newHandlerWithTransport(
		upstream, u.Client().Transport, table, slog.New(slog.DiscardHandler), pool,
		config.Starts{PerMinute: 20, Burst: 8}, 0, config.Retry{Attempts: 3, BaseDelayMS: 1},
	))
	client := srv.Client()

	// The first 429 is absorbed; the retries are then exhausted.
	resp, err := client.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"glm-5.3:dev"}`))
	if err != nil {
		t.Fatalf("POST /v1: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("POST /v1 status = %d, want 429 once the retries are exhausted", resp.StatusCode)
	}
	var payload struct {
		Error struct {
			Attempts int `json:"attempts"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("POST /v1 body %q is not slotgate's JSON error: %v", body, err)
	}
	if payload.Error.Attempts != 3 {
		t.Errorf("POST /v1 error attempts = %d, want 3", payload.Error.Attempts)
	}

	resp, err = client.Get(srv.URL + "/slots")
	if err != nil {
		t.Fatalf("GET /slots: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	var slots gate.Slots
	if err := json.Unmarshal(body, &slots); err != nil {
		t.Fatalf("GET /slots body %q is not JSON: %v", body, err)
	}
	if slots.Absorbed429 != 3 {
		t.Errorf("GET /slots absorbed_429s = %d, want 3", slots.Absorbed429)
	}
	if slots.ProviderSlotsInUse != 0 {
		t.Errorf("GET /slots provider_slots_in_use = %d, want the reported 0", slots.ProviderSlotsInUse)
	}
}

// TestNewLoggerHonoursFormatAndLevel covers the config-driven log format and
// level (RESEARCH.md section 7): json emits one structured object per line and
// the level gates what is written.
func TestNewLoggerHonoursFormatAndLevel(t *testing.T) {
	var jsonLogs bytes.Buffer
	logger := newLogger(config.Log{Format: "json", Level: "warn"}, &jsonLogs)
	logger.Info("dropped")
	logger.Warn("kept", slog.String("model", "glm-5.3:dev"))

	lines := strings.Split(strings.TrimSpace(jsonLogs.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("json log lines = %v, want exactly the warn line", lines)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("json log line %q is not JSON: %v", lines[0], err)
	}
	if got["msg"] != "kept" || got["model"] != "glm-5.3:dev" {
		t.Errorf("json log line = %v, want msg %q with model %q", got, "kept", "glm-5.3:dev")
	}

	var textLogs bytes.Buffer
	newLogger(config.Log{Format: "text", Level: "info"}, &textLogs).Info("kept", slog.Int("status", 200))
	if out := textLogs.String(); !strings.Contains(out, "msg=kept") || !strings.Contains(out, "status=200") {
		t.Errorf("text log line = %q, want msg=kept with status=200", out)
	}
}

// TestSlotsCountsInFlightModels is the runtime wiring check for the per-model
// counters: they live on the handler that serves /v1, so /slots only reports them
// when both routes share that handler. Two handler instances would answer with
// an empty models map however busy the process is.
func TestSlotsCountsInFlightModels(t *testing.T) {
	const model = "glm-5.3:dev"
	hold := make(chan struct{})
	started := make(chan struct{}, 1)
	u := upstreamtest.New(t, upstreamtest.Options{
		Limit:   5,
		Chunks:  1,
		Hold:    hold,
		Started: started,
	})
	upstream, err := url.Parse(u.URL())
	if err != nil {
		t.Fatal(err)
	}
	pool, err := limiter.NewPool(4)
	if err != nil {
		t.Fatalf("limiter.NewPool(4): %v", err)
	}
	table, err := config.Defaults().Table()
	if err != nil {
		t.Fatalf("config.Defaults().Table(): %v", err)
	}
	srv := httptest.NewTestServer(t, newHandlerWithTransport(
		upstream, u.Client().Transport, table, slog.New(slog.DiscardHandler), pool,
		config.Starts{PerMinute: 20, Burst: 8}, 0, config.Defaults().Retry,
	))
	client := srv.Client()

	// The double holds the response, so the request is in flight while /slots
	// is read.
	done := make(chan error, 1)
	go func() {
		resp, err := client.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"`+model+`"}`))
		if err != nil {
			done <- err
			return
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		done <- nil
	}()
	select {
	case err := <-done:
		t.Fatalf("POST /v1 finished before it was reported in flight: %v", err)
	case <-started:
		// The request holds its slot and is suspended in the double, which is
		// exactly when the handler's per-model counter is set.
	case <-time.After(5 * time.Second):
		t.Fatal("POST /v1 never reached the upstream")
	}

	resp, err := client.Get(srv.URL + "/slots")
	if err != nil {
		t.Fatalf("GET /slots: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var slots gate.Slots
	if err := json.Unmarshal(body, &slots); err != nil {
		t.Fatalf("GET /slots body %q is not JSON: %v", body, err)
	}
	if got, want := slots.Models[model], int64(1); got != want {
		t.Errorf("GET /slots models = %v, want %d in flight for %q", slots.Models, want, model)
	}

	close(hold)
	if err := <-done; err != nil {
		t.Errorf("POST /v1: %v", err)
	}
}
