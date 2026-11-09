package upstreamtest_test

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"

	"slotgate/internal/upstreamtest"
)

// TestReuseAsUpstream is the shape issues #12 and #13 use: a real handler talks
// to the double as its configured upstream, and the test reads the accounting
// afterwards. It exercises only the exported API, so it also checks the
// documented helpers are enough on their own.
func TestReuseAsUpstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := upstreamtest.New(t, upstreamtest.Options{
			Limit:   2,
			Weights: map[string]float64{"glm-5.3:dev": 2},
			Chunks:  2,
			Faults:  []upstreamtest.Fault{{Status: http.StatusTooManyRequests, RetryAfter: 0}},
		})

		// A client that treats the double as the provider, as slotgate will.
		upstream := u.URL() + "/v1"
		post := func(model string) (int, string) {
			t.Helper()
			resp, err := u.Client().Post(upstream+"/chat/completions", "application/json", strings.NewReader(`{"model":"`+model+`"}`))
			if err != nil {
				t.Fatalf("POST %q: %v", model, err)
			}
			defer resp.Body.Close()
			data, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read body of %q: %v", model, err)
			}
			return resp.StatusCode, string(data)
		}

		status, _ := post("glm-5.3:dev")
		if got, want := status, http.StatusTooManyRequests; got != want {
			t.Fatalf("first status = %d, want the injected %d", got, want)
		}
		status, body := post("glm-5.3:dev")
		if got, want := status, http.StatusOK; got != want {
			t.Fatalf("second status = %d, want %d", got, want)
		}

		var payloads []string
		for line := range strings.SplitSeq(body, "\n") {
			data, ok := strings.CutPrefix(line, "data: ")
			if !ok {
				continue
			}
			var chunk struct {
				Payload string `json:"payload"`
			}
			if err := json.Unmarshal([]byte(data), &chunk); err != nil {
				t.Fatalf("parse %q: %v", data, err)
			}
			payloads = append(payloads, chunk.Payload)
		}
		if want := upstreamtest.SuccessPayloads(upstreamtest.Options{Chunks: 2}); len(payloads) != len(want) {
			t.Fatalf("payloads = %v, want %v", payloads, want)
		}

		stats := u.Stats()
		if got, want := stats.Peak, 2.0; got != want {
			t.Errorf("Stats().Peak = %v, want %v", got, want)
		}
		if got, want := stats.InUse, 0.0; got != want {
			t.Errorf("Stats().InUse = %v, want %v", got, want)
		}
		if got, want := stats.Accepted, 1; got != want {
			t.Errorf("Stats().Accepted = %d, want %d", got, want)
		}
		if got, want := u.LastEvent(t).Model, "glm-5.3:dev"; got != want {
			t.Errorf("LastEvent().Model = %q, want %q", got, want)
		}
	})
}
