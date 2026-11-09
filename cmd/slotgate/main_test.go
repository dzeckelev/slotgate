package main

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"slotgate/internal/config"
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
