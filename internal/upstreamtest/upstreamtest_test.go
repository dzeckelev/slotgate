package upstreamtest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// providerWeights is the weight table from RESEARCH.md section 2.1.
var providerWeights = map[string]float64{
	"glm-5.3:dev":             2,
	"deepseek-v4.1-flash:dev": 1,
	"mimo-v2.6-flash:dev":     0.5,
}

// postErr sends one chat completion for model and returns the status, headers
// and body. It reads and closes the body before returning, so the slot is
// released. Unlike post it reports failures instead of failing the test, which
// is what makes it safe from a goroutine: t.Fatal calls runtime.Goexit on the
// calling goroutine only, so a failure there would strand the caller.
func postErr(client *http.Client, url, model string) (int, http.Header, string, error) {
	resp, err := client.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"`+model+`"}`))
	if err != nil {
		return 0, nil, "", fmt.Errorf("post model %q: %w", model, err)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, "", fmt.Errorf("read body of %q: %w", model, err)
	}
	if err := resp.Body.Close(); err != nil {
		return 0, nil, "", fmt.Errorf("close body of %q: %w", model, err)
	}
	return resp.StatusCode, resp.Header, string(data), nil
}

// post is postErr for the test goroutine: it fails the test when the request
// does not complete.
func post(t *testing.T, client *http.Client, url, model string) (int, http.Header, string) {
	t.Helper()
	status, header, body, err := postErr(client, url, model)
	if err != nil {
		t.Fatalf("POST model %q: %v", model, err)
	}
	return status, header, body
}

// ssePayloads extracts the payload of every data line in a stream.
func ssePayloads(t *testing.T, body string) []string {
	t.Helper()
	var out []string
	for line := range strings.SplitSeq(body, "\n") {
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		var chunk struct {
			Payload string `json:"payload"`
		}
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			t.Fatalf("parse SSE data %q: %v", data, err)
		}
		out = append(out, chunk.Payload)
	}
	return out
}

// fixture is a double whose responses wait on a gate, plus the channel that says
// a request has taken its slot. It makes the ledger observable at a known point:
// no timer, no polling, nothing the fake clock can race.
type fixture struct {
	*Upstream
	gate    chan struct{}
	started chan struct{}
	once    sync.Once
}

// newFixture starts a fixture with opts. The Hold and Started fields of opts are
// replaced, because the fixture owns them.
func newFixture(t *testing.T, opts Options) *fixture {
	t.Helper()
	f := &fixture{gate: make(chan struct{}), started: make(chan struct{}, 64)}
	opts.Hold = f.gate
	opts.Started = f.started
	f.Upstream = New(t, opts)
	return f
}

// release lets every held response run to completion. It may be called more
// than once.
func (f *fixture) release() { f.once.Do(func() { close(f.gate) }) }

// waitStarted consumes one Started signal: one more request holds a slot.
func (f *fixture) waitStarted() { <-f.started }

// inFlight is one request the double has admitted.
type inFlight struct {
	// result is written once, when the request is over; its status is zero when
	// the transport failed.
	result chan result
	cancel context.CancelFunc
}

// result is the outcome of one request.
type result struct {
	status int
	body   string
}

// probeResult is postErr's outcome, for a goroutine to hand back to the test.
type probeResult struct {
	status int
	body   string
	err    error
}

// stream starts a completion for model and returns once the double reports that
// the request holds its slot.
func (f *fixture) stream(t *testing.T, model string) *inFlight {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.URL()+"/v1/chat/completions", strings.NewReader(`{"model":"`+model+`"}`))
	if err != nil {
		cancel()
		t.Fatalf("build request for %q: %v", model, err)
	}
	s := &inFlight{result: make(chan result, 1), cancel: cancel}
	go func() {
		resp, err := f.Client().Do(req)
		if err != nil {
			s.result <- result{}
			return
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			s.result <- result{}
			return
		}
		s.result <- result{status: resp.StatusCode, body: string(data)}
	}()
	<-f.started
	return s
}

// finish waits for the request to finish and returns its status and body. The
// caller must have released the hold, or the request waits forever.
func (s *inFlight) finish() (int, string) {
	r := <-s.result
	return r.status, r.body
}

// abort cancels the request and waits for the transport to report the
// cancellation. The double notices it on the hold, so the slot is released.
func (s *inFlight) abort() (int, string) {
	s.cancel()
	r := <-s.result
	return r.status, r.body
}

func TestSlotRule(t *testing.T) {
	tests := []struct {
		name string
		// held models are in flight before probe runs.
		held  []string
		probe string
		// defaultWeight is the weight of a model providerWeights lacks.
		defaultWeight float64
		want          int
	}{
		{name: "heavy fits next to a standard model", held: []string{"glm-5.3:dev"}, probe: "deepseek-v4.1-flash:dev", want: http.StatusOK},
		{name: "two heavies fill five slots and the third is rejected", held: []string{"glm-5.3:dev", "glm-5.3:dev"}, probe: "glm-5.3:dev", want: http.StatusTooManyRequests},
		{name: "a half weight model fills the remainder", held: []string{"glm-5.3:dev", "glm-5.3:dev"}, probe: "mimo-v2.6-flash:dev", want: http.StatusOK},
		{name: "unknown model uses the default weight", held: []string{"glm-5.3:dev", "glm-5.3:dev"}, probe: "unlisted:dev", defaultWeight: 2, want: http.StatusTooManyRequests},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t, Options{Limit: 5, Weights: providerWeights, DefaultWeight: tc.defaultWeight, Chunks: 2})
				var open []*inFlight
				for _, model := range tc.held {
					open = append(open, f.stream(t, model))
				}

				// Run the probe concurrently: an admitted probe waits on the same
				// hold as the requests already in flight. The goroutine reports
				// through a channel, because t.Fatal is only valid on the test
				// goroutine.
				probe := make(chan probeResult, 1)
				go func() {
					status, _, body, err := postErr(f.Client(), f.URL(), tc.probe)
					probe <- probeResult{status: status, body: body, err: err}
				}()
				if tc.want == http.StatusOK {
					// Admitted: it now waits on the hold, so the ledger already
					// includes it.
					f.waitStarted()
					f.release()
				}
				// A rejected probe answers without the hold; waiting for it
				// proves the rejection happened before any release.
				result := <-probe
				f.release()
				if result.err != nil {
					t.Fatalf("POST model %q: %v", tc.probe, result.err)
				}
				status, body := result.status, result.body
				if status != tc.want {
					t.Fatalf("status for %q behind %v = %d, want %d", tc.probe, tc.held, status, tc.want)
				}
				if status == http.StatusTooManyRequests {
					var rejection struct {
						Error struct {
							Code           string  `json:"code"`
							SlotsRequested float64 `json:"slots_requested"`
							SlotsInUse     float64 `json:"slots_in_use"`
							Limit          float64 `json:"limit"`
							ServiceMode    string  `json:"service_mode"`
						} `json:"error"`
					}
					if err := json.Unmarshal([]byte(body), &rejection); err != nil {
						t.Fatalf("parse 429 body %q: %v", body, err)
					}
					if got, want := rejection.Error.Code, "concurrency_limit_exceeded"; got != want {
						t.Errorf("429 code = %q, want %q", got, want)
					}
					if got, want := rejection.Error.SlotsRequested, f.Weight(tc.probe); got != want {
						t.Errorf("429 slots_requested = %v, want %v", got, want)
					}
					if got, want := rejection.Error.SlotsInUse, 4.0; got != want {
						t.Errorf("429 slots_in_use = %v, want %v", got, want)
					}
					if got, want := rejection.Error.Limit, 5.0; got != want {
						t.Errorf("429 limit = %v, want %v", got, want)
					}
					if got, want := rejection.Error.ServiceMode, DefaultServiceMode; got != want {
						t.Errorf("429 service_mode = %q, want %q", got, want)
					}
				}

				for _, h := range open {
					if got, _ := h.finish(); got != http.StatusOK {
						t.Errorf("held request status = %d, want %d", got, http.StatusOK)
					}
				}
			})
		})
	}
}

func TestSlotHeldUntilBodyIsConsumed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, Options{Limit: 5, Weights: providerWeights, Chunks: 3})
		h := f.stream(t, "glm-5.3:dev")

		if got, want := f.Stats().InUse, 2.0; got != want {
			t.Errorf("InUse while the response is open = %v, want %v", got, want)
		}
		// A second heavy no longer fits: the first still holds its slot.
		if got, want := f.Stats().Peak, 2.0; got != want {
			t.Errorf("Peak = %v, want %v", got, want)
		}

		f.release()
		status, body := h.finish()
		if got, want := status, http.StatusOK; got != want {
			t.Fatalf("status = %d, want %d", got, want)
		}
		if got, want := ssePayloads(t, body), Payloads(3); !slices.Equal(got, want) {
			t.Errorf("payloads = %v, want %v", got, want)
		}
		if got, want := f.Stats().InUse, 0.0; got != want {
			t.Errorf("InUse after the response = %v, want %v", got, want)
		}
	})
}

func TestSlotRuleNoModelIsWeightless(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The budget is one heavy request, so a request that took a slot could
		// not be admitted next to it.
		f := newFixture(t, Options{Limit: 2, Weights: providerWeights, Chunks: 1})
		held := f.stream(t, "glm-5.3:dev")

		weightless := f.stream(t, "")

		if got, want := f.Stats().InUse, 2.0; got != want {
			t.Errorf("InUse = %v, want %v: the request without a model holds nothing", got, want)
		}
		if got, want := f.Stats().Accepted, 2; got != want {
			t.Errorf("Stats().Accepted = %d, want %d: both requests were admitted", got, want)
		}

		f.release()
		for _, h := range []*inFlight{held, weightless} {
			if got, _ := h.finish(); got != http.StatusOK {
				t.Errorf("status = %d, want %d", got, http.StatusOK)
			}
		}
		if got, want := f.Stats().Peak, 2.0; got != want {
			t.Errorf("Peak = %v, want %v", got, want)
		}
	})
}

func TestSSEOrdering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 4
		u := New(t, Options{Limit: 5, Chunks: chunks})
		status, header, body := post(t, u.Client(), u.URL(), "glm-5.3:dev")
		if status != http.StatusOK {
			t.Fatalf("status = %d, want %d", status, http.StatusOK)
		}
		if got, want := header.Get("Content-Type"), "text/event-stream"; got != want {
			t.Errorf("Content-Type = %q, want %q", got, want)
		}
		if got, want := header.Get(HeaderFirstChunk), "1000"; got != want {
			t.Errorf("%s = %q, want %q", HeaderFirstChunk, got, want)
		}
		if got, want := header.Get(HeaderLastChunk), "1003"; got != want {
			t.Errorf("%s = %q, want %q", HeaderLastChunk, got, want)
		}
		if got, want := ssePayloads(t, body), Payloads(chunks); !slices.Equal(got, want) {
			t.Errorf("streamed payloads = %v, want %v", got, want)
		}
		if got, want := strings.Count(body, "event: "), chunks; got != want {
			t.Errorf("events in body = %d, want %d", got, want)
		}
	})
}

func TestChunkDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Started tells the test that the handler is past the hold and about to
		// write the first chunk; the body then arrives only as the fake clock
		// advances by ChunkDelay per chunk.
		const delay = time.Minute
		started := make(chan struct{}, 1)
		u := New(t, Options{Limit: 5, Chunks: 3, ChunkDelay: delay, Started: started})

		body := make(chan string, 1)
		go func() {
			resp, err := u.Client().Post(u.URL()+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"mimo-v2.6-flash:dev"}`))
			if err != nil {
				body <- ""
				return
			}
			defer resp.Body.Close()
			data, _ := io.ReadAll(resp.Body)
			body <- string(data)
		}()
		<-started

		// One chunk is immediate, the other two need the clock. The stream is
		// therefore incomplete before the clock has advanced, and the count of
		// payloads proves it rather than a race with the transport.
		time.Sleep(2 * delay)
		synctest.Wait()
		got := ssePayloads(t, <-body)
		if want := Payloads(3); !slices.Equal(got, want) {
			t.Errorf("payloads after 2 delays = %v, want %v", got, want)
		}
	})
}

func TestDelayBeforeHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{}, 1)
		u := New(t, Options{Limit: 5, Weights: providerWeights, Chunks: 1, Delay: time.Minute, Started: started})
		client, url := u.Client(), u.URL()

		responded := make(chan int, 1)
		go func() {
			resp, err := client.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"glm-5.3:dev"}`))
			if err != nil {
				responded <- 0
				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
			responded <- resp.StatusCode
		}()

		// The handler is waiting out Delay: no response can be complete.
		<-started
		synctest.Wait()
		select {
		case status := <-responded:
			t.Fatalf("response arrived (status %d) with Delay set, want none before the delay", status)
		default:
		}

		time.Sleep(time.Minute)
		synctest.Wait()
		if got, want := <-responded, http.StatusOK; got != want {
			t.Errorf("status after the delay = %d, want %d", got, want)
		}
	})
}

func TestChunksArriveIncrementally(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Without a flush after each write, net/http's bufio buffer holds the
		// whole body until the handler returns, so no chunk would be readable
		// while the handler is still sleeping between chunks.
		const delay = time.Minute
		started := make(chan struct{}, 1)
		u := New(t, Options{Limit: 5, Chunks: 3, ChunkDelay: delay, Started: started})

		firstLine := make(chan string, 1)
		go func() {
			resp, err := u.Client().Post(u.URL()+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"mimo-v2.6-flash:dev"}`))
			if err != nil {
				firstLine <- ""
				return
			}
			defer resp.Body.Close()
			// Read only the first data line: the rest of the body is still in
			// flight, so this must come from the first chunk alone.
			line, err := io.ReadAll(io.LimitReader(resp.Body, int64(len(sseChunk(0, 3)))))
			if err != nil {
				firstLine <- ""
				return
			}
			firstLine <- string(line)
		}()
		<-started

		// The handler is between the first and the second chunk, waiting out
		// ChunkDelay: the first chunk is already on the wire.
		time.Sleep(delay / 2)
		synctest.Wait()
		select {
		case got := <-firstLine:
			if want := sseChunk(0, 3); got != want {
				t.Errorf("first chunk = %q, want %q", got, want)
			}
		default:
			t.Fatal("first chunk not delivered before the second delay ended, want it flushed immediately")
		}

		// The reader closed the body mid-stream; let the handler notice on the
		// next chunk instead of waiting out the real clock in Close.
		time.Sleep(24 * time.Hour)
		synctest.Wait()
	})
}

func TestFaultInjection(t *testing.T) {
	tests := []struct {
		name  string
		fault Fault
	}{
		{name: "429", fault: Fault{Status: http.StatusTooManyRequests}},
		{name: "500", fault: Fault{Status: http.StatusInternalServerError}},
		{name: "502", fault: Fault{Status: http.StatusBadGateway}},
		{name: "503", fault: Fault{Status: http.StatusServiceUnavailable}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				u := New(t, Options{Limit: 5, Chunks: 1, Faults: []Fault{tc.fault, tc.fault}})
				client, url := u.Client(), u.URL()

				for i := range 2 {
					status, _, _ := post(t, client, url, "glm-5.3:dev")
					if got, want := status, tc.fault.Status; got != want {
						t.Fatalf("attempt %d status = %d, want the injected %d", i+1, got, want)
					}
				}
				if got := u.RemainingFaults(); len(got) != 0 {
					t.Fatalf("RemainingFaults() = %v, want none", got)
				}
				status, _, _ := post(t, client, url, "glm-5.3:dev")
				if got, want := status, http.StatusOK; got != want {
					t.Errorf("status after the faults = %d, want %d", got, want)
				}
				if got, want := u.Stats().Rejected, 0; got != want {
					t.Errorf("Stats().Rejected = %d, want %d: an injected fault is not a slot rejection", got, want)
				}
			})
		})
	}
}

func TestFaultInjectionIsConsumedInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(t, Options{Limit: 5, Faults: []Fault{
			{Status: http.StatusTooManyRequests, RetryAfter: 2 * time.Second},
			{Status: http.StatusInternalServerError},
		}})
		status, header, _ := post(t, u.Client(), u.URL(), "glm-5.3:dev")
		if got, want := status, http.StatusTooManyRequests; got != want {
			t.Fatalf("first status = %d, want %d", got, want)
		}
		if got, want := header.Get("Retry-After"), "2"; got != want {
			t.Errorf("Retry-After = %q, want %q", got, want)
		}
		if got, want := len(u.RemainingFaults()), 1; got != want {
			t.Errorf("RemainingFaults() = %d, want %d", got, want)
		}
		if got, _, _ := post(t, u.Client(), u.URL(), "glm-5.3:dev"); got != http.StatusInternalServerError {
			t.Errorf("second status = %d, want %d", got, http.StatusInternalServerError)
		}
	})
}

func TestFaultBodyOverride(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const body = `{"error":{"code":"concurrency_limit_exceeded","limit_hits":99}}`
		u := New(t, Options{Limit: 5, Faults: []Fault{{Status: http.StatusTooManyRequests, Body: body}}})
		if _, _, got := post(t, u.Client(), u.URL(), "glm-5.3:dev"); got != body {
			t.Errorf("body = %q, want %q", got, body)
		}
	})
}

func TestInjectAppends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(t, Options{Limit: 5, Faults: []Fault{{Status: http.StatusBadGateway}}})
		u.Inject(Fault{Status: http.StatusServiceUnavailable})
		if got, want := len(u.RemainingFaults()), 2; got != want {
			t.Fatalf("RemainingFaults() = %d, want %d", got, want)
		}
		if got, _, _ := post(t, u.Client(), u.URL(), "glm-5.3:dev"); got != http.StatusBadGateway {
			t.Errorf("first status = %d, want %d", got, http.StatusBadGateway)
		}
		if got, _, _ := post(t, u.Client(), u.URL(), "glm-5.3:dev"); got != http.StatusServiceUnavailable {
			t.Errorf("second status = %d, want %d", got, http.StatusServiceUnavailable)
		}
	})
}

func TestCancellationReleasesSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, Options{Limit: 5, Weights: providerWeights, Chunks: 2, ChunkDelay: time.Minute})
		h := f.stream(t, "glm-5.3:dev")
		if got, want := f.Stats().InUse, 2.0; got != want {
			t.Fatalf("InUse while the response is open = %v, want %v", got, want)
		}

		// Cancel while the response is held: the handler sees it on the hold.
		if status, _ := h.abort(); status != 0 {
			t.Fatalf("status after cancel = %d, want a transport failure", status)
		}
		// The client sees the cancellation first; the handler records it moments
		// later, which is a channel operation inside the bubble.
		synctest.Wait()
		if got, want := f.Stats().InUse, 0.0; got != want {
			t.Fatalf("InUse after cancellation = %v, want %v", got, want)
		}
		if got, want := f.Stats().Cancelled, 1; got != want {
			t.Fatalf("Stats().Cancelled = %d, want %d", got, want)
		}
		if ev := f.LastEvent(t); !ev.Cancelled {
			t.Errorf("LastEvent().Cancelled = false, want true")
		}
	})
}

func TestRecordsRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(t, Options{Limit: 5, Weights: providerWeights, Chunks: 2})
		req, err := http.NewRequest(http.MethodPost, u.URL()+"/v1/messages?beta=true", strings.NewReader(`{"model":"glm-5.3:dev","messages":[{"content":"x"}]}`))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer test-token")
		req.Header.Set("x-slotgate-kind", "primary")
		resp, err := u.Client().Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		ev := u.LastEvent(t)
		if got, want := ev.Path, "/v1/messages"; got != want {
			t.Errorf("Path = %q, want %q", got, want)
		}
		if got, want := ev.Method, http.MethodPost; got != want {
			t.Errorf("Method = %q, want %q", got, want)
		}
		if got, want := ev.Model, "glm-5.3:dev"; got != want {
			t.Errorf("Model = %q, want %q", got, want)
		}
		if got, want := ev.Weight, 2.0; got != want {
			t.Errorf("Weight = %v, want %v", got, want)
		}
		if got, want := ev.Header.Get("Authorization"), "Bearer test-token"; got != want {
			t.Errorf("forwarded Authorization = %q, want %q", got, want)
		}
		if got, want := ev.Header.Get("x-slotgate-kind"), "primary"; got != want {
			t.Errorf("forwarded x-slotgate-kind = %q, want %q", got, want)
		}
		if got, want := ev.Chunks, 2; got != want {
			t.Errorf("Chunks = %d, want %d", got, want)
		}
		if got, want := ev.Status, http.StatusOK; got != want {
			t.Errorf("Status = %d, want %d", got, want)
		}
		if got, want := u.Stats().Accepted, 1; got != want {
			t.Errorf("Stats().Accepted = %d, want %d", got, want)
		}
	})
}

func TestStatsPeakConcurrentWeight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, Options{Limit: 5, Weights: providerWeights, Chunks: 2})
		var open []*inFlight
		for _, model := range []string{"glm-5.3:dev", "deepseek-v4.1-flash:dev", "mimo-v2.6-flash:dev"} {
			open = append(open, f.stream(t, model))
		}

		// 2 (heavy) + 1 (standard) + 1 (0.5, rounded up as the ledger does).
		if got, want := f.Stats().InUse, 4.0; got != want {
			t.Errorf("InUse = %v, want %v", got, want)
		}
		if got, want := f.Stats().Peak, 4.0; got != want {
			t.Errorf("Peak = %v, want %v", got, want)
		}
		f.release()
		for _, h := range open {
			if got, _ := h.finish(); got != http.StatusOK {
				t.Errorf("stream status = %d, want %d", got, http.StatusOK)
			}
		}
		if got, want := f.Stats().InUse, 0.0; got != want {
			t.Errorf("InUse after every request = %v, want %v", got, want)
		}
	})
}

func TestPeakIgnoresRejectedRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, Options{Limit: 2, Weights: providerWeights, Chunks: 1})
		h := f.stream(t, "glm-5.3:dev")

		status, _, _ := post(t, f.Client(), f.URL(), "glm-5.3:dev")
		if got, want := status, http.StatusTooManyRequests; got != want {
			t.Fatalf("status behind a full budget = %d, want %d", got, want)
		}
		if got, want := f.Stats().Peak, 2.0; got != want {
			t.Errorf("Peak = %v, want %v: a rejected request must not raise the peak", got, want)
		}
		if got, want := f.Stats().Rejected, 1; got != want {
			t.Errorf("Stats().Rejected = %d, want %d", got, want)
		}
		f.release()
		if got, _ := h.finish(); got != http.StatusOK {
			t.Errorf("held status = %d, want %d", got, http.StatusOK)
		}
	})
}

func TestReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(t, Options{Limit: 5, Weights: providerWeights, Chunks: 1, Faults: []Fault{{Status: http.StatusInternalServerError}}})
		_, _, _ = post(t, u.Client(), u.URL(), "glm-5.3:dev")
		u.Reset()
		if got, want := u.Stats(), (Stats{Capacity: 5}); got != want {
			t.Errorf("Stats() after Reset = %+v, want %+v", got, want)
		}
		if got := u.Events(); len(got) != 0 {
			t.Errorf("Events() after Reset = %d, want 0", len(got))
		}
		if got := u.RemainingFaults(); len(got) != 0 {
			t.Errorf("RemainingFaults() after Reset = %d, want 0", len(got))
		}
		if got, _, _ := post(t, u.Client(), u.URL(), "glm-5.3:dev"); got != http.StatusOK {
			t.Errorf("status after Reset = %d, want %d", got, http.StatusOK)
		}
	})
}

// TestFirstEventFault pins the fault mode the first-event gate is tested with
// (issue #38): the response is a normal 200 stream whose first event is the
// fault's bytes, and the rest of the stream follows it.
func TestFirstEventFault(t *testing.T) {
	tests := []struct {
		name  string
		first string
	}{
		{name: "error object", first: ErrorFirstEvent},
		{name: "malformed", first: MalformedFirstEvent},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				u := New(t, Options{Limit: 5, Chunks: 2, Faults: []Fault{{FirstEvent: tc.first}}})
				status, header, body := post(t, u.Client(), u.URL(), "glm-5.3:dev")
				if got, want := status, http.StatusOK; got != want {
					t.Fatalf("status = %d, want %d: a first-event fault is a 200 stream", got, want)
				}
				if got, want := header.Get("Content-Type"), "text/event-stream"; got != want {
					t.Errorf("Content-Type = %q, want %q", got, want)
				}
				if got, want := strings.HasPrefix(body, tc.first), true; got != want {
					t.Errorf("body starts with the fault's event = %v, want %v; body %q", got, want, body)
				}
				if got, want := strings.Count(body, "data:"), 2; got != want {
					t.Errorf("data lines = %d, want %d (the fault's event and the second chunk); body %q", got, want, body)
				}
				if got, want := u.Stats().Accepted, 1; got != want {
					t.Errorf("Stats().Accepted = %d, want %d: the request held its slot", got, want)
				}
				if got, want := u.Stats().InUse, 0.0; got != want {
					t.Errorf("InUse after the response = %v, want %v", got, want)
				}
			})
		})
	}
}

// TestFirstEventBeatsARejectionStatus pins the fault precedence: a FirstEvent
// fault is a 200 stream, so it is served even when Status is set, rather than
// being consumed as a 429 rejection before the stream branch (reviewer note on
// PR #39).
func TestFirstEventBeatsARejectionStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(t, Options{Limit: 5, Chunks: 1, Faults: []Fault{{
			Status:     http.StatusTooManyRequests,
			FirstEvent: ErrorFirstEvent,
		}}})
		status, header, body := post(t, u.Client(), u.URL(), "glm-5.3:dev")
		if got, want := status, http.StatusOK; got != want {
			t.Fatalf("status = %d, want %d: FirstEvent wins over a rejection status", got, want)
		}
		if got, want := header.Get("Content-Type"), "text/event-stream"; got != want {
			t.Errorf("Content-Type = %q, want %q", got, want)
		}
		if !strings.HasPrefix(body, ErrorFirstEvent) {
			t.Errorf("body = %q, want it to start with the fault's first event %q", body, ErrorFirstEvent)
		}
		if got, want := u.Stats().Rejected, 0; got != want {
			t.Errorf("Stats().Rejected = %d, want %d: a stream fault is not a slot rejection", got, want)
		}
		if got, want := u.Stats().Accepted, 1; got != want {
			t.Errorf("Stats().Accepted = %d, want %d: the stream held its slot", got, want)
		}
	})
}

func TestFailureBodyMatchesProvider(t *testing.T) {
	got := FailureBody(5, 2, 4, "interactive", 2)
	want := `{"error":{"code":"concurrency_limit_exceeded","limit":5,"limit_hits":2,` +
		`"message":"Concurrency limit exceeded: your plan currently allows 5 concurrent slot(s) ` +
		`(service mode: interactive). Requests to this model use 2 slot(s). ` +
		`Wait for an in-flight request to finish and retry.",` +
		`"service_mode":"interactive","slots_in_use":4,"slots_requested":2,"type":"rate_limit_exceeded"}}`
	if got != want {
		t.Errorf("FailureBody(5, 2, 4, interactive, 2) = %q, want %q", got, want)
	}
}

func TestWeightRounding(t *testing.T) {
	tests := []struct {
		name  string
		opts  Options
		model string
		want  float64
	}{
		{name: "listed", opts: Options{Weights: providerWeights}, model: "glm-5.3:dev", want: 2},
		{name: "fractional weight rounds up", opts: Options{Weights: providerWeights}, model: "mimo-v2.6-flash:dev", want: 1},
		{name: "unlisted uses the default", opts: Options{Weights: providerWeights}, model: "other:dev", want: 1},
		{name: "negative default is weightless", opts: Options{Weights: providerWeights, DefaultWeight: -1}, model: "other:dev", want: 0},
		{name: "no model uses the minimum weight", opts: Options{Weights: providerWeights, MinWeight: 0.5}, model: "", want: 1},
		{name: "negative minimum is weightless", opts: Options{Weights: providerWeights, MinWeight: -1}, model: "", want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := New(t, tc.opts)
			if got := u.Weight(tc.model); got != tc.want {
				t.Errorf("Weight(%q) = %v, want %v", tc.model, got, tc.want)
			}
		})
	}
}

func TestParallelUpstreams(t *testing.T) {
	// Each double owns its own in-memory network, so parallel tests share no
	// ledger, transport or port. Four of them at once is what -race should see.
	for i := range 4 {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				u := New(t, Options{Limit: 2, Weights: providerWeights, Chunks: 1})
				status, _, _ := post(t, u.Client(), u.URL(), "glm-5.3:dev")
				if got, want := status, http.StatusOK; got != want {
					t.Fatalf("upstream %d status = %d, want %d", i, got, want)
				}
				if got, want := u.Stats().Peak, 2.0; got != want {
					t.Errorf("upstream %d Peak = %v, want %v", i, got, want)
				}
			})
		})
	}
}

// TestUpstreamURL pins the base URL helper tests hand to a proxy config: the
// double's URL with the API prefix, and no trailing slash to double up on the
// proxied path.
func TestUpstreamURL(t *testing.T) {
	u := New(t, Options{Limit: 2})
	got := u.UpstreamURL(t)
	if want := u.URL() + "/v1"; got.String() != want {
		t.Errorf("UpstreamURL() = %q, want %q", got, want)
	}
	if got.Scheme != "http" || got.Host == "" {
		t.Errorf("UpstreamURL() = %+v, want an absolute http URL the proxy can dial", got)
	}
}
