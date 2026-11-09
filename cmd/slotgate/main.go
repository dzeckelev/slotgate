// Command slotgate is a local weighted-concurrency gate in front of an
// OpenAI-compatible provider. It streams /v1 requests through to the upstream
// unchanged; the weighted semaphore, start bucket, retries and /slots arrive in
// later issues.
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
	handler := newHandler(upstream, logger)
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
		"scaled_default_weight", table.DefaultWeight())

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

// newHandler builds slotgate's HTTP surface: liveness, the admission gate and
// the pass-through proxy. The gate currently runs with no limiter seams; issues
// #3 (weighted semaphore), #5 (start tokens) and #7 (model to weight) plug
// into gate.Options without touching this wiring beyond filling the fields.
func newHandler(upstream *url.URL, logger *slog.Logger) http.Handler {
	proxied := proxy.New(proxy.Config{Upstream: upstream, Logger: logger})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "ok")
	})
	// Never log headers: the Authorization value is a secret slotgate must not see.
	mux.Handle("/v1/", gate.New(gate.Options{Proxy: proxied, Logger: logger}))
	return mux
}
