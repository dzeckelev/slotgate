// Command slotgate is a local weighted-concurrency gate in front of an
// OpenAI-compatible provider. It streams /v1 requests through to the upstream;
// the weighted semaphore and start bucket admit them, and a provider failure
// before any response byte reaches the client is retried internally
// (RESEARCH.md section 5.5).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"slotgate/internal/config"
	"slotgate/internal/gate"
	"slotgate/internal/limiter"
	"slotgate/internal/proxy"
)

func main() {
	if err := run(os.Args[1:], os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "slotgate: %v\n", err)
		os.Exit(1)
	}
}

// run wires flags, config, logger, server and shutdown. It returns once the
// server has stopped.
func run(args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("slotgate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "path to YAML config file (default $"+config.EnvConfig+")")
	showConfig := fs.Bool("print-config", false, "print the effective configuration as JSON and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	table, err := cfg.Table()
	if err != nil {
		return err
	}

	logger := newLogger(cfg.Log, stderr)

	if *showConfig {
		enc := json.NewEncoder(stderr)
		enc.SetIndent("", "  ")
		return enc.Encode(cfg)
	}

	upstream, err := url.Parse(cfg.Upstream)
	if err != nil {
		return fmt.Errorf("parse upstream %q: %w", cfg.Upstream, err)
	}
	// One pool for the whole process: the local weighted budget is the source
	// of truth for concurrency (RESEARCH.md section 2.3). Its admission order
	// is FIFO with out-of-order admission and a starvation guard (section 5.3).
	pool, err := limiter.NewPoolWith(limiter.Options{
		Capacity:   table.Capacity(),
		Starvation: time.Duration(cfg.Admission.StarvationMS) * time.Millisecond,
	})
	if err != nil {
		return err
	}
	handler := newHandler(upstream, table, logger, pool, cfg.Starts, holdWarn(cfg), cfg.Retry)
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.Listen, err)
	}
	logger.Info("listening", "addr", ln.Addr().String(), "upstream", cfg.Upstream,
		"capacity", cfg.Capacity, "scaled_capacity", table.Capacity(),
		"scaled_default_weight", table.DefaultWeight(),
		"starvation_ms", cfg.Admission.StarvationMS)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve: %w", err)
		}
		return nil
	case <-ctx.Done():
	}

	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}
	logger.Info("stopped")
	return nil
}

// holdWarn is the slot-hold warning threshold from hold_warn_ms (RESEARCH.md
// section 5.2). A non-positive value disables the warning, matching the gate's
// own rule for Options.HoldWarn: config defaults it to 15 minutes, so zero only
// appears when a user asks for silence explicitly.
func holdWarn(cfg config.Config) time.Duration {
	if cfg.HoldWarnMS <= 0 {
		return -1
	}
	return time.Duration(cfg.HoldWarnMS) * time.Millisecond
}

func newLogger(cfg config.Log, w io.Writer) *slog.Logger {
	level := slog.LevelInfo
	switch cfg.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	opts := &slog.HandlerOptions{Level: level}
	if cfg.Format == "json" {
		// Use stderr for logs so --print-config output stays separate.
		return slog.New(slog.NewJSONHandler(w, opts))
	}
	return slog.New(slog.NewTextHandler(w, opts))
}

// newHandler builds slotgate's HTTP surface: liveness, the slots report, the
// admission gate and the pass-through proxy. Admission chains the limits in
// RESEARCH.md section 5.4 order, a start token then the weighted slot; the gate
// defers the release until the response body has been streamed or closed
// (section 5.1). The request weight comes from the model in the body against
// the resolved table (#7).
//
// One calibration value is shared by /slots and /v1, so the report shows both
// the provider's last slots_in_use and how many 429s the retries absorbed
// (RESEARCH.md sections 5.5 and 8).
//
// Neither /healthz nor /slots is admitted, so both answer while the budget is
// saturated (RESEARCH.md section 8).
func newHandler(upstream *url.URL, table config.Table, logger *slog.Logger, pool *limiter.Pool, starts config.Starts, holdWarnAfter time.Duration, retry config.Retry) http.Handler {
	return newHandlerWithTransport(upstream, nil, table, logger, pool, starts, holdWarnAfter, retry)
}

// newHandlerWithTransport is newHandler with the RoundTripper made explicit, so
// a test can point the proxy at the upstream double's in-memory client instead
// of the real network.
func newHandlerWithTransport(upstream *url.URL, transport http.RoundTripper, table config.Table, logger *slog.Logger, pool *limiter.Pool, starts config.Starts, holdWarnAfter time.Duration, retry config.Retry) http.Handler {
	proxied := proxy.New(proxy.Config{Upstream: upstream, Logger: logger, Transport: transport})
	weigher := gate.NewWeigher(table.Weight, logger)
	bucket, err := limiter.New(starts.PerMinute, starts.Burst)
	if err != nil {
		// Config validation rejects these values; fail loudly at startup.
		panic(err)
	}
	admitter := limiter.NewGate(bucket, pool)
	calibration := gate.NewCalibration(logger, pool)
	retryPolicy := gate.Retry{
		Attempts:  retry.Attempts,
		BaseDelay: time.Duration(retry.BaseDelayMS) * time.Millisecond,
		MaxDelay:  time.Duration(retry.MaxDelayMS) * time.Millisecond,
		MaxTotal:  time.Duration(retry.MaxTotalMS) * time.Millisecond,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "ok")
	})
	// One handler serves both routes: the per-model in-flight counts live on it,
	// and /slots has to read the map the /v1 route writes. /slots is answered
	// before admission, so sharing the handler does not expose it to the queue,
	// and it never reaches the proxy, so the retry policy cannot apply to it.
	g := gate.New(gate.Options{
		Proxy:       proxied,
		Logger:      logger,
		Admitter:    admitter,
		Budget:      pool,
		Calibration: calibration,
		Resolve:     weigher.Resolve,
		HoldWarn:    holdWarnAfter,
		Retry:       retryPolicy,
	})
	mux.Handle("/slots", g)
	// Never log headers: the Authorization value is a secret slotgate must not see.
	mux.Handle("/v1/", g)
	return mux
}
