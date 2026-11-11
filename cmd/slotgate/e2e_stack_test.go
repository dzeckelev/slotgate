//go:build e2e

// Acceptance suite for the criteria of RESEARCH.md section 9.
//
// The suite lives next to the command because it drives the command's own
// handler wiring: newHandlerWithTransport builds the /healthz route, the shared
// gate handler at /slots and /v1/, the process-wide pool, the start bucket, the
// resolved weight table and the retry layer, and that is exactly what these tests
// serve. A criterion that passes here therefore says something about the binary,
// not about a test-only assembly.
//
// The provider is internal/upstreamtest, a double that enforces the provider's
// own slot rule, so no request ever reaches api.electronhub.ai. Each test writes a
// YAML configuration file and loads it through config.Load, so the documented
// file format, the validation and the resolved weight table are the production
// ones too.
//
// # Time
//
// A criterion stated as elapsed time runs inside a synctest bubble on the
// in-memory network: the clock is fake, so the measurement is exact and costs no
// real time. That covers the ten rounds of criterion 1, the honoured Retry-After
// of criterion 8, the ten-minute queue wait of criterion 7 and both bounds of the
// long-outage criterion 9. The one criterion that states a real-world deadline —
// criterion 4's one-second slot release — runs on the real clock against a
// loopback front, because a fake clock cannot prove it.
//
// # The criteria
//
//  1. 20 heavy requests ............... TestHeavyBurstRunsTenRoundsWithoutRejection
//  2. mixed load ...................... TestMixedLoadKeepsCapacityAndDoesNotStarveLights
//  3. SSE bytes and first-byte time ... TestStreamIsByteIdenticalToTheDirectCall
//  4. disconnect releases the slot .... TestClientDisconnectReleasesItsSlotWithinOneSecond
//  5. two sessions, one budget ........ TestTwoSessionsShareOneBudget
//  6. /v1/models while saturated ...... TestModelsAnswersWhileTheBudgetIsSaturated
//  7. ten-minute queue wait ........... TestQueuedRequestSucceedsAfterTenMinutes
//  8. absorbed 429 and Retry-After .... TestInjected429NeverReachesTheClient and
//     TestRetryAfterIsRespected
//  9. long outage, bounded window ... TestIntermittentOutageIsAbsorbedWithoutAClientError
//     and TestAbsorbWindowIsBoundedBeforeTheClientTimeout (issue #32)
//
// Run it with:
//
//	go test -tags e2e ./...
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"slotgate/internal/config"
	"slotgate/internal/gate"
	"slotgate/internal/limiter"
	"slotgate/internal/upstreamtest"
)

const (
	// heavyModel and lightModel are two entries of the RESEARCH.md section 2.1
	// weight table: two slots and one slot. Both are whole slots, so the local
	// scaled weight and the provider's rounded-up charge agree exactly. A sub-slot
	// weight such as mimo's 0.5 is deliberately not used by these criteria: the
	// provider rounds it up to a whole slot (section 2.1), which makes it a
	// calibration question for the retry layer rather than an admission question.
	heavyModel  = "glm-5.3:dev"
	lightModel  = "deepseek-v4.1-flash:dev"
	heavyWeight = 2.0
	lightWeight = 1.0
	// slotCapacity is the documented Turbo budget in slots (RESEARCH.md section
	// 2.1).
	slotCapacity = 5.0
)

// spec is the configuration of one stack under test. Every zero value keeps the
// documented default, so a test names only what its criterion is about.
type spec struct {
	// Double is the provider double's behaviour, including the weights it
	// charges: the local table and the double are checked against each other.
	Double upstreamtest.Options
	// Starts overrides the request-start budget. The zero value keeps the
	// documented 20 starts per minute with burst 8.
	Starts config.Starts
	// Retry overrides the internal retry policy when non-nil. Nil keeps the
	// documented defaults of the loaded configuration (10 attempts, a 5 min
	// absorb window).
	Retry *config.Retry
	// Capacity overrides the slot budget. Zero keeps the documented 5.
	Capacity float64
	// Loopback serves the front on a loopback listener instead of the in-memory
	// network. A test needs it to hold two independent clients, or a real socket
	// it can break mid-stream.
	Loopback bool
}

// stack is one running slotgate in front of one provider double.
type stack struct {
	up     *upstreamtest.Upstream
	pool   *limiter.Pool
	front  *httptest.Server
	client *http.Client
	logs   *lockedBuffer
}

// newStack starts the provider double and the stack the binary serves in front of
// it.
func newStack(t *testing.T, sp spec) *stack {
	t.Helper()
	up := upstreamtest.New(t, sp.Double)
	cfg := loadConfig(t, sp, up)
	table, err := cfg.Table()
	if err != nil {
		t.Fatalf("Table() = %v, want the resolved weight table", err)
	}
	checkBudgets(t, table, up, sp)
	pool, err := limiter.NewPoolWith(limiter.Options{
		Capacity:   table.Capacity(),
		Starvation: time.Duration(cfg.Admission.StarvationMS) * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("limiter.NewPoolWith(capacity %d) = %v, want no error", table.Capacity(), err)
	}
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	// The binary's own wiring, with the transport made explicit so the proxy
	// reaches the double instead of the network.
	handler := newHandlerWithTransport(up.UpstreamURL(t), up.Client().Transport, table, logger, pool,
		cfg.Starts, holdWarn(cfg), cfg.Retry)
	front := serveFront(t, handler, sp.Loopback)
	return &stack{up: up, pool: pool, front: front, client: front.Client(), logs: logs}
}

// loadConfig writes sp as a YAML configuration file and loads it through
// config.Load, so every test is configured the way a user configures the binary
// and the upstream is the double rather than the provider.
func loadConfig(t *testing.T, sp spec, up *upstreamtest.Upstream) config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.Upstream = up.URL() + "/v1"
	// The front is served in-process, so this address is never bound; it only
	// has to stay a valid loopback address for validation.
	cfg.Listen = "127.0.0.1:0"
	if sp.Capacity > 0 {
		cfg.Capacity = sp.Capacity
	}
	if sp.Starts != (config.Starts{}) {
		cfg.Starts = sp.Starts
	}
	if sp.Retry != nil {
		cfg.Retry = *sp.Retry
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal test configuration: %v", err)
	}
	path := filepath.Join(t.TempDir(), "slotgate.yaml")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write config %s: %v", path, err)
	}
	// A developer's environment must not reach the suite: config.Load applies the
	// documented SLOTGATE_* overrides, so they are cleared rather than inherited.
	t.Setenv(config.EnvListen, "")
	t.Setenv(config.EnvUpstream, "")
	t.Setenv(config.EnvCapacity, "")
	loaded, err := config.Load(path)
	if err != nil {
		t.Fatalf("config.Load(%q) = %v, want the test configuration to load:\n%s", path, err, data)
	}
	return loaded
}

// checkBudgets asserts that the local table and the provider double agree about
// the budget. A disagreement would let a criterion pass for the wrong reason:
// slotgate would queue a different weight than the provider charges.
func checkBudgets(t *testing.T, table config.Table, up *upstreamtest.Upstream, sp spec) {
	t.Helper()
	if got, want := up.Limit(), float64(table.Capacity())/config.WeightScale; got != want {
		t.Fatalf("provider double limit = %v slots, want the configured capacity %v", got, want)
	}
	for model, charged := range sp.Double.Weights {
		if got := float64(table.Weight(model)) / config.WeightScale; got != charged {
			t.Fatalf("table.Weight(%q) = %v slots, want the %v slots the provider double charges", model, got, charged)
		}
	}
}

// serveFront serves handler, on the in-memory network by default so the stack
// works inside a synctest bubble, or on a loopback listener when a test needs
// independent clients or a socket it can break.
func serveFront(t *testing.T, handler http.Handler, loopback bool) *httptest.Server {
	t.Helper()
	if loopback {
		front := httptest.NewServer(handler)
		t.Cleanup(front.Close)
		return front
	}
	return httptest.NewTestServer(t, handler)
}

// result is one finished model request: the status and the whole body, read to
// the end because reading it is what releases the request's slot.
type result struct {
	status int
	body   []byte
	err    error
}

// chatBody is one OpenAI chat completion request. Only the top-level model field
// is read: slotgate peeks it to size the request, and the double reads it to
// charge the same weight.
func chatBody(model string) string {
	return `{"model":"` + model + `","stream":true,"messages":[]}`
}

// post starts one chat completion through the front and returns a channel that
// receives its result once the whole body has been read. Assertions happen at
// the receive, because t.Fatal is only valid on the test goroutine.
func (s *stack) post(client *http.Client, model string) <-chan result {
	return s.postContext(context.Background(), client, model)
}

// postContext is post with the client's context made explicit, so a test whose
// request is meant to stay queued can cancel it on the way out. That matters
// inside a synctest bubble: t.Fatalf ends the bubble's root goroutine, and a
// request goroutine still blocked on the queue would turn the failure into a
// deadlock panic instead of a clean red test.
func (s *stack) postContext(ctx context.Context, client *http.Client, model string) <-chan result {
	done := make(chan result, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.front.URL+"/v1/chat/completions",
			strings.NewReader(chatBody(model)))
		if err != nil {
			done <- result{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		done <- result{status: resp.StatusCode, body: body, err: err}
	}()
	return done
}

// get performs one bounded GET against the front. The bound is what turns a
// request that wrongly queued behind a saturated budget into a failure instead
// of a hung test.
func (s *stack) get(t *testing.T, path string, wait time.Duration) (status int, header http.Header, body []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.front.URL+path, nil)
	if err != nil {
		t.Fatalf("build GET %s: %v", path, err)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		t.Fatalf("GET %s = %v, want a response", path, err)
	}
	defer resp.Body.Close()
	body, err = io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read GET %s body: %v", path, err)
	}
	return resp.StatusCode, resp.Header, body
}

// slots reads the live /slots report.
func (s *stack) slots(t *testing.T) gate.Slots {
	t.Helper()
	got, err := s.trySlots()
	if err != nil {
		t.Fatalf("GET /slots = %v, want the report", err)
	}
	return got
}

// trySlots reads /slots without failing the test, so a diagnostic can be built
// even when the report is what broke.
func (s *stack) trySlots() (gate.Slots, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.front.URL+"/slots", nil)
	if err != nil {
		return gate.Slots{}, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return gate.Slots{}, err
	}
	defer resp.Body.Close()
	var got gate.Slots
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		return got, err
	}
	return got, nil
}

// observed renders the numbers a failing criterion must show: the local in_use
// and queue depth from /slots, the peak weight the provider double saw, and the
// attempt count of every request slotgate logged. A failure message appends it.
func (s *stack) observed(t *testing.T) string {
	t.Helper()
	stats := s.up.Stats()
	local, err := s.trySlots()
	if err != nil {
		return fmt.Sprintf("in_use=unreadable(%v) peak_weight=%v/%v attempts=%v", err, stats.Peak, stats.Capacity, s.attempts())
	}
	return fmt.Sprintf("in_use=%d/%d queued=%d peak_weight=%v/%v attempts=%v",
		local.InUse, local.Capacity, local.Queued, stats.Peak, stats.Capacity, s.attempts())
}

// requestLog returns slotgate's per-request log records in the order they were
// written: the one structured line per proxied request that RESEARCH.md section
// 8 calls the observability contract. Fields are decoded by name, so a test can
// assert the contract without depending on the text format.
func (s *stack) requestLog() []map[string]any {
	var records []map[string]any
	dec := json.NewDecoder(strings.NewReader(s.logs.String()))
	for {
		var record map[string]any
		err := dec.Decode(&record)
		if err != nil {
			// io.EOF ends a complete log; any other error is a line the handler
			// is still writing, which only happens if the log is read before the
			// requests it describes have finished.
			break
		}
		if record["msg"] == "request" {
			records = append(records, record)
		}
	}
	return records
}

// attempts returns the attempts field of every per-request log line, in order: 1
// for a request that never retried, 2 for one that absorbed one provider 429.
func (s *stack) attempts() []int {
	var out []int
	for _, record := range s.requestLog() {
		if n, ok := record["attempts"].(float64); ok {
			out = append(out, int(n))
		}
	}
	return out
}

// onlyRecord returns the one per-request log record, for the tests whose single
// request makes the contract checkable without indexing into a list.
func (s *stack) onlyRecord(t *testing.T) map[string]any {
	t.Helper()
	records := s.requestLog()
	if len(records) != 1 {
		t.Fatalf("request log records = %d, want 1 for one request; log:\n%s", len(records), s.logs.String())
	}
	return records[0]
}

// hold is the provider double's suspension switch with a release that may run
// twice. A test that fails before it releases its requests would otherwise hang
// the servers' shutdown, which waits for outstanding requests.
type hold struct {
	ch   chan struct{}
	once sync.Once
}

// newHold returns a hold that suspends every request the double admits.
func newHold() *hold { return &hold{ch: make(chan struct{})} }

// released is the channel to hand to upstreamtest.Options.Hold.
func (h *hold) released() <-chan struct{} { return h.ch }

// release lets every suspended request continue.
func (h *hold) release() { h.once.Do(func() { close(h.ch) }) }

// waitWithin waits until cond holds, or fails the test after d. It is only for
// the criteria stated as a real-world deadline; everything that can be measured
// exactly inside a synctest bubble is measured there.
func waitWithin(t *testing.T, d time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen within %v", what, d)
		}
		time.Sleep(time.Millisecond)
	}
}

// lockedBuffer collects the handler's log output; the slog handler writes from
// the goroutine of the request being logged.
type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
