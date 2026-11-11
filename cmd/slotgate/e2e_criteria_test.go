//go:build e2e

package main

import (
	"context"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"slotgate/internal/config"
	"slotgate/internal/limiter"
	"slotgate/internal/upstreamtest"
)

// heavyBurst is the request count of criterion 1.
const heavyBurst = 20

// TestHeavyBurstRunsTenRoundsWithoutRejection is RESEARCH.md section 9 criterion
// 1: 20 concurrent glm-5.3:dev requests against a 5-slot provider double. Not one
// client sees a 429, at most two heavy requests are in flight at a time, and the
// wall time is about ten times a single request, because 20 requests run two at a
// time.
//
// The clock is fake: synctest advances it only when every goroutine in the bubble
// is blocked, so "about ten times" is measured exactly and costs no real time.
func TestHeavyBurstRunsTenRoundsWithoutRejection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			chunks = 2
			// chunkGap is how long one admitted request holds its slots, so it is
			// also the length of one round of the burst.
			chunkGap = 250 * time.Millisecond
		)
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:      slotCapacity,
				Weights:    map[string]float64{heavyModel: heavyWeight},
				Chunks:     chunks,
				ChunkDelay: chunkGap,
			},
			// Twenty requests start in the same instant, far past the provider's
			// 20-per-minute start budget. Criterion 1 is about the weighted queue,
			// so the bucket is given room: a start-token shortfall here would be a
			// different failure.
			Starts: config.Starts{PerMinute: 6000, Burst: 6000},
		})

		// One request first, so the comparison is against this stack's own single
		// request rather than against a constant.
		start := time.Now()
		if r := <-s.post(s.client, heavyModel); r.err != nil || r.status != http.StatusOK {
			t.Fatalf("single heavy request = %v (status %d), want a streamed 200; observed %s", r.err, r.status, s.observed(t))
		}
		single := time.Since(start)

		start = time.Now()
		results := make([]<-chan result, 0, heavyBurst)
		for range heavyBurst {
			results = append(results, s.post(s.client, heavyModel))
		}
		for i, done := range results {
			r := <-done
			if r.err != nil || r.status != http.StatusOK {
				t.Errorf("heavy request %d of the burst = %v (status %d), want a streamed 200; observed %s",
					i, r.err, r.status, s.observed(t))
				continue
			}
			if got := strings.Count(string(r.body), "event: content_block_delta"); got != chunks {
				t.Errorf("heavy request %d streamed %d chunks, want %d; observed %s", i, got, chunks, s.observed(t))
			}
		}
		elapsed := time.Since(start)

		// Two heavy requests hold 4 of the 5 slots, so a third one cannot be
		// admitted: twenty requests run in ten rounds of one single-request time.
		rounds := heavyBurst / 2
		want := time.Duration(rounds) * single
		if elapsed < want*9/10 || elapsed > want*11/10 {
			t.Errorf("20 concurrent heavy requests took %v, want about %v (%d rounds of the %v single request); observed %s",
				elapsed, want, rounds, single, s.observed(t))
		}

		stats := s.up.Stats()
		if stats.Rejected != 0 {
			t.Errorf("provider rejections = %d, want 0: the local queue must absorb every request; observed %s",
				stats.Rejected, s.observed(t))
		}
		if want := 2 * heavyWeight; stats.Peak != want {
			t.Errorf("peak concurrent weight at the provider = %v slots, want exactly %v (two heavy requests in flight); observed %s",
				stats.Peak, want, s.observed(t))
		}
		if want := heavyBurst + 1; stats.Accepted != want {
			t.Errorf("provider accepted = %d, want %d (the burst and the single request); observed %s", stats.Accepted, want, s.observed(t))
		}
		if got := s.pool.InUse(); got != 0 {
			t.Errorf("local in_use after the burst = %d, want 0; observed %s", got, s.observed(t))
		}
	})
}

// TestMixedLoadKeepsCapacityAndDoesNotStarveLights is RESEARCH.md section 9
// criterion 2: six heavy and ten light requests in one budget. No client sees a
// 429, in_use never exceeds the capacity, and the light requests are not starved
// behind a heavy request waiting at the head of the queue.
//
// The queue is built in a known order — one heavy and two lights in flight, then a
// heavy at the head — so the out-of-order admission criterion 2 is about is
// observable at an exact point instead of being inferred from timing.
func TestMixedLoadKeepsCapacityAndDoesNotStarveLights(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := newHold()
		defer hold.release()
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:   slotCapacity,
				Weights: map[string]float64{heavyModel: heavyWeight, lightModel: lightWeight},
				Chunks:  1,
				// Every admitted request is suspended after its slot is charged,
				// so the budget stays at a known occupancy while the queue builds.
				Hold: hold.released(),
			},
			Starts: config.Starts{PerMinute: 6000, Burst: 6000},
		})

		// One heavy request takes 2 of the 5 slots.
		admitted := []<-chan result{s.post(s.client, heavyModel)}
		synctest.Wait()
		if got, want := s.pool.InUse(), int64(heavyWeight*config.WeightScale); got != want {
			t.Fatalf("local in_use with one heavy request in flight = %d, want %d; observed %s", got, want, s.observed(t))
		}

		// Two light requests take 2 more, leaving one slot of remainder.
		admitted = append(admitted, s.post(s.client, lightModel), s.post(s.client, lightModel))
		synctest.Wait()
		if got, want := s.pool.InUse(), int64(4.0*config.WeightScale); got != want {
			t.Fatalf("local in_use with one heavy and two light requests in flight = %d, want %d; observed %s", got, want, s.observed(t))
		}

		// A second heavy request needs 2 slots and only 1 is free, so it queues at
		// the head.
		admitted = append(admitted, s.post(s.client, heavyModel))
		synctest.Wait()
		if got := s.pool.Waiting(); got != 1 {
			t.Fatalf("local queue depth with the second heavy request waiting = %d, want 1; observed %s", got, s.observed(t))
		}
		if got := s.slots(t).InUse; got != 8 {
			t.Errorf("GET /slots in_use = %d, want the 8 scaled slots in flight; observed %s", got, s.observed(t))
		}

		// The rest of the mixed load arrives: four more heavies and eight more
		// lights, for six heavies and ten lights in all. Only a light request fits
		// the free slot, and it must be admitted ahead of the heavy request at the
		// head — otherwise the small requests would be starved behind the heavy
		// one, which is what criterion 2 rules out.
		for range 4 {
			admitted = append(admitted, s.post(s.client, heavyModel))
		}
		for range 8 {
			admitted = append(admitted, s.post(s.client, lightModel))
		}
		synctest.Wait()

		slots := s.slots(t)
		if got, want := slots.InUse, slots.Capacity; got != want {
			t.Errorf("GET /slots in_use = %d, want the full capacity %d, never above it; observed %s",
				got, want, s.observed(t))
		}
		if got, want := slots.Models[lightModel], int64(3); got != want {
			t.Errorf("GET /slots light requests in flight = %d, want %d: a light request must take the free slot ahead of the waiting heavy one; slots = %+v",
				got, want, slots)
		}
		if got, want := slots.Models[heavyModel], int64(1); got != want {
			t.Errorf("GET /slots heavy requests in flight = %d, want %d; slots = %+v", got, want, slots)
		}
		if got := slots.Queued; got == 0 {
			t.Errorf("GET /slots queued = %d, want the requests that do not fit; slots = %+v", got, slots)
		}

		hold.release()
		for i, done := range admitted {
			if r := <-done; r.err != nil || r.status != http.StatusOK {
				t.Errorf("mixed-load request %d = %v (status %d), want a streamed 200; observed %s",
					i, r.err, r.status, s.observed(t))
			}
		}

		stats := s.up.Stats()
		if stats.Rejected != 0 {
			t.Errorf("provider rejections = %d, want 0; observed %s", stats.Rejected, s.observed(t))
		}
		if stats.Peak > stats.Capacity {
			t.Errorf("peak concurrent weight at the provider = %v slots, want at most the capacity %v; observed %s",
				stats.Peak, stats.Capacity, s.observed(t))
		}
		if got := s.pool.InUse(); got != 0 {
			t.Errorf("local in_use after the mixed load = %d, want 0; observed %s", got, s.observed(t))
		}
	})
}

// TestStreamIsByteIdenticalToTheDirectCall is RESEARCH.md section 9 criterion 3:
// the streamed body through slotgate is byte-identical to the same call made
// straight to the provider, and an admitted request's time to first byte is
// unchanged.
func TestStreamIsByteIdenticalToTheDirectCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			chunks = 3
			// delay and chunkGap give the stream a shape: headers after delay,
			// then one chunk per chunkGap.
			delay    = 100 * time.Millisecond
			chunkGap = 100 * time.Millisecond
		)
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:      slotCapacity,
				Weights:    map[string]float64{heavyModel: heavyWeight},
				Chunks:     chunks,
				Delay:      delay,
				ChunkDelay: chunkGap,
			},
		})

		// The direct call goes to the double, past slotgate.
		directTTFB, direct := call(t, s.up.Client(), s.up.URL()+"/v1/chat/completions", heavyModel)
		// The admitted call goes through the front, so it is queued, admitted and
		// proxied exactly as an OpenCode request is.
		gateTTFB, throughGate := call(t, s.client, s.front.URL+"/v1/chat/completions", heavyModel)

		if string(throughGate) != string(direct) {
			t.Errorf("streamed body through slotgate =\n%q\nwant the direct call's bytes\n%q", throughGate, direct)
		}
		if got := strings.Count(string(throughGate), "event: content_block_delta"); got != chunks {
			t.Errorf("streamed body carries %d chunks, want %d; observed %s", got, chunks, s.observed(t))
		}
		// Admission adds no wait to an admitted request: the first byte arrives
		// at the same point in the stream, one header delay after the call.
		if gateTTFB > directTTFB+time.Millisecond {
			t.Errorf("time to first byte through slotgate = %v, want the direct call's %v (criterion 3: unchanged for an admitted request); observed %s",
				gateTTFB, directTTFB, s.observed(t))
		}
		if directTTFB < delay {
			t.Errorf("time to first byte of the direct call = %v, want at least the %v header delay", directTTFB, delay)
		}
	})
}

// call measures one streamed call's time to first byte and returns its whole
// body. The direct call and the call through slotgate use the same shape, which
// is what makes their two measurements comparable.
func call(t *testing.T, client *http.Client, url, model string) (time.Duration, []byte) {
	t.Helper()
	start := time.Now()
	resp, err := client.Post(url, "application/json", strings.NewReader(chatBody(model)))
	if err != nil {
		t.Fatalf("POST %s = %v, want a response", url, err)
	}
	defer resp.Body.Close()
	if got := resp.StatusCode; got != http.StatusOK {
		t.Fatalf("POST %s status = %d, want %d", url, got, http.StatusOK)
	}
	var first [1]byte
	if _, err := io.ReadFull(resp.Body, first[:]); err != nil {
		t.Fatalf("read first byte of POST %s: %v", url, err)
	}
	ttfb := time.Since(start)
	rest, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read POST %s body: %v", url, err)
	}
	return ttfb, append(first[:], rest...)
}

// TestClientDisconnectReleasesItsSlotWithinOneSecond is RESEARCH.md section 9
// criterion 4: a client that goes away mid-stream gives its slot back within a
// second, and the provider sees its own request cancelled so its slot is freed
// too.
//
// This is the one criterion stated as a real-world deadline, so it runs on the
// real clock against a loopback front: a fake clock could not prove it.
func TestClientDisconnectReleasesItsSlotWithinOneSecond(t *testing.T) {
	s := newStack(t, spec{
		Loopback: true,
		Double: upstreamtest.Options{
			Limit:   slotCapacity,
			Weights: map[string]float64{heavyModel: heavyWeight},
			// A stream long enough that it would outlive the test: the client
			// disconnects after the first bytes instead of waiting for the end.
			Chunks:     1 << 20,
			ChunkDelay: time.Hour,
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.front.URL+"/v1/chat/completions",
		strings.NewReader(chatBody(heavyModel)))
	if err != nil {
		t.Fatalf("build client request: %v", err)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/chat/completions = %v, want a streamed response", err)
	}
	buf := make([]byte, len("event: content_block_delta\n"))
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatalf("read first SSE bytes: %v", err)
	}
	if got, want := s.pool.InUse(), int64(heavyWeight*config.WeightScale); got != want {
		t.Fatalf("local in_use while the stream is open = %d, want %d; observed %s", got, want, s.observed(t))
	}

	// The client goes away mid-stream.
	cancel()
	resp.Body.Close()

	waitWithin(t, time.Second, func() bool { return s.pool.InUse() == 0 },
		"the slot to be released after the client disconnect")
	waitWithin(t, time.Second, func() bool { return s.up.Stats().Cancelled >= 1 },
		"the provider to see the cancelled request")
	waitWithin(t, time.Second, func() bool { return s.up.Stats().InUse == 0 },
		"the provider's own ledger to be released")

	slots := s.slots(t)
	if slots.InUse != 0 || slots.Queued != 0 || len(slots.Models) != 0 {
		t.Errorf("GET /slots after the disconnect = in_use %d, queued %d, models %v; want 0, 0, none; observed %s",
			slots.InUse, slots.Queued, slots.Models, s.observed(t))
	}

	// The whole budget is usable again, which is what "released" means.
	if err := s.pool.AcquireWith(context.Background(), s.pool.Capacity(), limiter.PriorityPrimary); err != nil {
		t.Fatalf("AcquireWith(%d) after the disconnect = %v, want the whole budget back", s.pool.Capacity(), err)
	}
	s.pool.Release(s.pool.Capacity())
}

// TestTwoSessionsShareOneBudget is RESEARCH.md section 9 criterion 5: two
// concurrent client sessions behave like one budget. Two independent clients each
// send two heavy requests; four heavy requests would need 8 of the 5 slots, so a
// per-session budget would run all four at once, while a shared one runs two and
// queues two.
func TestTwoSessionsShareOneBudget(t *testing.T) {
	hold := newHold()
	defer hold.release()
	s := newStack(t, spec{
		Loopback: true,
		Starts:   config.Starts{PerMinute: 6000, Burst: 6000},
		Double: upstreamtest.Options{
			Limit:   slotCapacity,
			Weights: map[string]float64{heavyModel: heavyWeight},
			Chunks:  1,
			Hold:    hold.released(),
		},
	})

	// Two sessions: separate clients, each opening its own connections, as two
	// OpenCode sessions do.
	sessions := []*http.Client{s.newClient(t), s.newClient(t)}
	var requests []<-chan result
	for _, client := range sessions {
		for range 2 {
			requests = append(requests, s.post(client, heavyModel))
		}
	}

	// Two heavy requests fit the budget; the other two must queue, whichever
	// session they came from.
	waitWithin(t, 5*time.Second, func() bool {
		return s.pool.InUse() == int64(2*heavyWeight*config.WeightScale) && s.pool.Waiting() == 2
	}, "two of the four heavy requests to be in flight with two queued")
	slots := s.slots(t)
	if slots.InUse > slots.Capacity {
		t.Errorf("GET /slots in_use = %d, want at most the capacity %d; observed %s", slots.InUse, slots.Capacity, s.observed(t))
	}

	hold.release()
	for i, done := range requests {
		if r := <-done; r.err != nil || r.status != http.StatusOK {
			t.Errorf("session request %d = %v (status %d), want a streamed 200; observed %s",
				i, r.err, r.status, s.observed(t))
		}
	}

	stats := s.up.Stats()
	if want := 2 * heavyWeight; stats.Peak != want {
		t.Errorf("peak concurrent weight across both sessions = %v slots, want %v: two requests, one shared budget; observed %s",
			stats.Peak, want, s.observed(t))
	}
	if stats.Rejected != 0 {
		t.Errorf("provider rejections = %d, want 0; observed %s", stats.Rejected, s.observed(t))
	}
	if got := s.pool.InUse(); got != 0 {
		t.Errorf("local in_use after both sessions finished = %d, want 0; observed %s", got, s.observed(t))
	}
}

// newClient returns an independent client for the loopback front. It does not
// reuse connections: under a burst, net/http's keep-alive pool hands a fresh
// request a connection the server is closing at the same moment, which surfaces
// as a truncated body on a few percent of requests and has nothing to do with
// admission.
func (s *stack) newClient(t *testing.T) *http.Client {
	t.Helper()
	transport := s.front.Client().Transport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport}
}

// TestModelsAnswersWhileTheBudgetIsSaturated is RESEARCH.md section 9 criterion
// 6: /v1/models is not rate limited and answers quickly while every slot is held.
// The budget is saturated directly on the pool, which is the state a burst of
// heavy requests produces, at a point the test controls.
func TestModelsAnswersWhileTheBudgetIsSaturated(t *testing.T) {
	s := newStack(t, spec{
		Loopback: true,
		Double: upstreamtest.Options{
			Limit:   slotCapacity,
			Weights: map[string]float64{heavyModel: heavyWeight},
			Chunks:  1,
		},
	})
	if err := s.pool.AcquireWith(context.Background(), s.pool.Capacity(), limiter.PriorityPrimary); err != nil {
		t.Fatalf("AcquireWith(%d) = %v, want the whole budget held", s.pool.Capacity(), err)
	}
	defer s.pool.Release(s.pool.Capacity())

	start := time.Now()
	status, header, body := s.get(t, "/v1/models", 5*time.Second)
	elapsed := time.Since(start)

	if status != http.StatusOK {
		t.Fatalf("GET /v1/models while saturated status = %d, want %d; observed %s", status, http.StatusOK, s.observed(t))
	}
	if got := header.Get(upstreamtest.HeaderMarker); got == "" {
		t.Errorf("GET /v1/models came from the upstream = %q, want the provider double's marker header; observed %s", got, s.observed(t))
	}
	if !strings.Contains(string(body), upstreamtest.SSEPayload(0)) {
		t.Errorf("GET /v1/models body = %q, want the streamed payload %q; observed %s", body, upstreamtest.SSEPayload(0), s.observed(t))
	}
	// A request that went through admission would have queued behind the held
	// budget and only failed on the bound above; the bound also keeps "quickly"
	// an assertion rather than a hang.
	if elapsed > time.Second {
		t.Errorf("GET /v1/models while saturated took %v, want it to answer without queueing; observed %s", elapsed, s.observed(t))
	}

	slots := s.slots(t)
	if got, want := slots.InUse, slots.Capacity; got != want {
		t.Errorf("GET /slots in_use after the bypass = %d, want the held capacity %d; observed %s", got, want, s.observed(t))
	}
	if got := slots.Queued; got != 0 {
		t.Errorf("GET /slots queued after the bypass = %d, want 0: the bypass takes no slot; observed %s", got, s.observed(t))
	}
	if got := slots.Models[heavyModel]; got != 0 {
		t.Errorf("GET /slots models = %v, want no admitted request for %q; observed %s", slots.Models, heavyModel, s.observed(t))
	}
}

// TestQueuedRequestSucceedsAfterTenMinutes is RESEARCH.md section 9 criterion 7:
// a request that waits ten minutes in the queue still succeeds. The ten minutes
// are the criterion's own number, and the bubble's clock makes them free; every
// duration in the configuration is the documented one, so nothing here is a
// shrunken stand-in for the real setting.
func TestQueuedRequestSucceedsAfterTenMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const queueWait = 10 * time.Minute
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:   slotCapacity,
				Weights: map[string]float64{heavyModel: heavyWeight},
				Chunks:  2,
			},
		})

		// Hold the whole budget directly, so the queued request waits for exactly
		// as long as the test says and its admission is decided by the pool rather
		// than by another request's timing.
		if err := s.pool.AcquireWith(context.Background(), s.pool.Capacity(), limiter.PriorityPrimary); err != nil {
			t.Fatalf("AcquireWith(%d) = %v, want the whole budget held", s.pool.Capacity(), err)
		}
		// Every exit path must give the capacity back and cancel the queued
		// request, including a t.Fatalf: synctest.Test waits for every goroutine in
		// the bubble to exit, so an abort that left the budget held and the request
		// waiting would surface as a deadlock panic rather than a failing test. The
		// guard keeps the deferred release from double-releasing the happy path.
		requestCtx, cancelRequest := context.WithCancel(context.Background())
		defer cancelRequest()
		released := false
		release := func() {
			if released {
				return
			}
			released = true
			s.pool.Release(s.pool.Capacity())
		}
		defer release()

		done := s.postContext(requestCtx, s.client, heavyModel)
		synctest.Wait()
		if got := s.pool.Waiting(); got != 1 {
			t.Fatalf("local queue depth = %d, want the request waiting for capacity; observed %s", got, s.observed(t))
		}

		start := time.Now()
		time.Sleep(queueWait)
		synctest.Wait()
		elapsed := time.Since(start)

		// Nothing in slotgate aborts a request that waits: no deadline, no timeout,
		// no watchdog release. Only the client could give up, and it is configured
		// to wait (RESEARCH.md section 6).
		select {
		case r := <-done:
			t.Fatalf("the queued request finished after %v, want it still queued: status %d, err %v", elapsed, r.status, r.err)
		default:
		}
		if got := s.pool.Waiting(); got != 1 {
			t.Errorf("local queue depth after %v = %d, want the request still waiting; observed %s", elapsed, got, s.observed(t))
		}
		if got := s.slots(t).OldestWaitMS; got < queueWait.Milliseconds() {
			t.Errorf("GET /slots oldest_wait_ms = %d, want at least %d; observed %s", got, queueWait.Milliseconds(), s.observed(t))
		}

		// Capacity frees, and the overdue request is admitted and served.
		release()
		r := <-done
		if r.err != nil || r.status != http.StatusOK {
			t.Fatalf("the request that waited %v = %v (status %d), want a streamed 200; observed %s",
				time.Since(start), r.err, r.status, s.observed(t))
		}
		if total := time.Since(start); total < queueWait {
			t.Errorf("the request was answered after %v, want at least the %v it waited; observed %s", total, queueWait, s.observed(t))
		}
		// waited_ms is the queue wait slotgate reports: it must show the ten minutes.
		record := s.onlyRecord(t)
		waited, ok := record["waited_ms"].(float64)
		if !ok || waited < float64(queueWait.Milliseconds()) {
			t.Errorf("logged waited_ms = %v, want at least the %d it queued; observed %s", record["waited_ms"], queueWait.Milliseconds(), s.observed(t))
		}
	})
}

// TestInjected429NeverReachesTheClient is RESEARCH.md section 9 criterion 8, first
// half: a provider 429 injected by the double is absorbed by the internal retry
// and never reaches the client.
func TestInjected429NeverReachesTheClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:   slotCapacity,
				Weights: map[string]float64{heavyModel: heavyWeight},
				Chunks:  2,
				// The first attempt is rejected the way RESEARCH.md section 2.2
				// observed: 429 with code concurrency_limit_exceeded.
				Faults: []upstreamtest.Fault{{Status: http.StatusTooManyRequests}},
			},
			// A short backoff, so the retry is about absorbing the rejection, not
			// about waiting: criterion 8's second half is the Retry-After test.
			Retry: &config.Retry{Attempts: 3, BaseDelayMS: 1, MaxDelayMS: 1000},
		})

		r := <-s.post(s.client, heavyModel)
		if r.err != nil || r.status != http.StatusOK {
			t.Fatalf("request with one injected 429 = %v (status %d), want a streamed 200: the client must never see the provider's 429; observed %s",
				r.err, r.status, s.observed(t))
		}
		if !strings.Contains(string(r.body), upstreamtest.SSEPayload(0)) {
			t.Errorf("client body = %q, want the streamed payload %q", r.body, upstreamtest.SSEPayload(0))
		}
		if strings.Contains(string(r.body), "concurrency_limit_exceeded") {
			t.Errorf("client body = %q, want the streamed answer and not the provider's 429 body", r.body)
		}
		if got, want := s.attempts(), []int{2}; !slices.Equal(got, want) {
			t.Errorf("logged attempts = %v, want %v (one absorbed 429 then the answer); observed %s", got, want, s.observed(t))
		}
		if got := s.slots(t).Absorbed429; got != 1 {
			t.Errorf("GET /slots absorbed_429s = %d, want 1; observed %s", got, s.observed(t))
		}
	})
}

// TestInvalidFirstEventNeverReachesTheClient is the acceptance case of issue #38
// end to end: the provider answers 200 and leads the SSE stream with an error
// object, slotgate absorbs it, and the client receives one clean stream with the
// attempt count and the absorbed-stream counter recording what happened.
func TestInvalidFirstEventNeverReachesTheClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:   slotCapacity,
				Weights: map[string]float64{heavyModel: heavyWeight},
				Chunks:  2,
				Faults: []upstreamtest.Fault{{
					FirstEvent: "data: {\"error\":{\"message\":\"upstream failed\",\"type\":\"error\"}}\n\n",
				}},
			},
			Retry: &config.Retry{Attempts: 3, BaseDelayMS: 1, MaxDelayMS: 1000},
		})

		r := <-s.post(s.client, heavyModel)
		if r.err != nil || r.status != http.StatusOK {
			t.Fatalf("request after an error-first stream = %v (status %d), want a streamed 200: the client must never see the garbage stream; observed %s",
				r.err, r.status, s.observed(t))
		}
		if got := string(r.body); !strings.Contains(got, upstreamtest.SSEPayload(0)) {
			t.Errorf("client body = %q, want the streamed payload %q", got, upstreamtest.SSEPayload(0))
		}
		if got := string(r.body); strings.Contains(got, "upstream failed") {
			t.Errorf("client body = %q, want the absorbed error event nowhere in it", got)
		}
		if got, want := s.attempts(), []int{2}; !slices.Equal(got, want) {
			t.Errorf("logged attempts = %v, want %v (one absorbed invalid stream then the answer); observed %s", got, want, s.observed(t))
		}
		if got := s.slots(t).AbsorbedStreams; got != 1 {
			t.Errorf("GET /slots absorbed_stream_errors = %d, want 1; observed %s", got, s.observed(t))
		}
	})
}

// TestRetryAfterIsRespected is RESEARCH.md section 9 criterion 8, second half: the
// internal retry honours the provider's Retry-After instead of its own backoff.
// The header asks for 2 s while the configured backoff is 1 ms, so the wait the
// request makes is the header's, and the fake clock measures it exactly.
func TestRetryAfterIsRespected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const after = 2 * time.Second
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:   slotCapacity,
				Weights: map[string]float64{heavyModel: heavyWeight},
				Chunks:  2,
				Faults:  []upstreamtest.Fault{{Status: http.StatusTooManyRequests, RetryAfter: after}},
			},
			Retry: &config.Retry{Attempts: 3, BaseDelayMS: 1, MaxDelayMS: 1000},
		})

		start := time.Now()
		r := <-s.post(s.client, heavyModel)
		elapsed := time.Since(start)

		if r.err != nil || r.status != http.StatusOK {
			t.Fatalf("request with a Retry-After 429 = %v (status %d), want a streamed 200; observed %s",
				r.err, r.status, s.observed(t))
		}
		if elapsed < after {
			t.Errorf("the retry waited %v, want at least the Retry-After of %v; observed %s", elapsed, after, s.observed(t))
		}
		// The honoured wait is spread upward by up to half, so a burst of
		// rejections does not retry in lockstep; the backoff is not added on
		// top of it.
		if limit := after + after/2 + 100*time.Millisecond; elapsed > limit {
			t.Errorf("the retry waited %v, want at most the Retry-After of %v plus its half-jitter spread of %v; observed %s",
				elapsed, after, limit, s.observed(t))
		}
		if got, want := s.attempts(), []int{2}; !slices.Equal(got, want) {
			t.Errorf("logged attempts = %v, want %v; observed %s", got, want, s.observed(t))
		}
	})
}

// TestRequestLogCarriesTheObservabilityContract checks the per-request line that
// RESEARCH.md section 8 makes the ledger-drift contract, end to end: the fields a
// failure needs are present, and no header value or body content is logged
// (AGENTS.md: slotgate must not read the key it forwards).
func TestRequestLogCarriesTheObservabilityContract(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			token  = "Bearer TEST-KEY-MUST-NOT-BE-LOGGED"
			marker = "BODY-MARKER-MUST-NOT-BE-LOGGED"
		)
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:   slotCapacity,
				Weights: map[string]float64{heavyModel: heavyWeight},
				Chunks:  1,
			},
		})

		body := `{"model":"` + heavyModel + `","stream":true,"messages":[{"role":"user","content":"` + marker + `"}]}`
		req, err := http.NewRequest(http.MethodPost, s.front.URL+"/v1/chat/completions", strings.NewReader(body))
		if err != nil {
			t.Fatalf("build client request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", token)
		resp, err := s.client.Do(req)
		if err != nil {
			t.Fatalf("POST /v1/chat/completions = %v, want a streamed response", err)
		}
		streamed, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("read streamed body: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /v1/chat/completions status = %d, want %d; observed %s", resp.StatusCode, http.StatusOK, s.observed(t))
		}

		record := s.onlyRecord(t)
		for field, want := range map[string]any{
			"method": "POST",
			"path":   "/v1/chat/completions",
			"model":  heavyModel,
			"weight": heavyWeight * config.WeightScale,
			"status": float64(http.StatusOK),
			"bytes":  float64(len(streamed)),
			"kind":   "primary",
		} {
			if got := record[field]; got != want {
				t.Errorf("request log field %q = %v, want %v (RESEARCH.md section 8); record = %v", field, got, want, record)
			}
		}
		for _, field := range []string{"waited_ms", "upstream_ms", "attempts"} {
			if _, ok := record[field].(float64); !ok {
				t.Errorf("request log field %q = %v, want a number; record = %v", field, record[field], record)
			}
		}

		logs := s.logs.String()
		if strings.Contains(logs, token) {
			t.Error("the log contains the client's Authorization value, want it never read or logged")
		}
		if strings.Contains(logs, marker) {
			t.Error("the log contains request body content, want bodies never logged")
		}
		// The header itself is forwarded verbatim, which is the other half of the
		// contract: slotgate passes the key through without looking at it.
		if got := s.up.LastEvent(t).Header.Get("Authorization"); got != token {
			t.Errorf("upstream Authorization header = %q, want the client's %q forwarded verbatim", got, token)
		}
	})
}

// TestIntermittentOutageIsAbsorbedWithoutAClientError is issue #32's first
// acceptance criterion, driven through the binary's own defaults: the double
// fails intermittently for tens of seconds with the provider's capacity
// rejection and its burst-time server errors, and the client still receives one
// clean streamed 200. No configuration is overridden, so the documented retry
// budget is what absorbs the outage.
func TestIntermittentOutageIsAbsorbedWithoutAClientError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:   slotCapacity,
				Weights: map[string]float64{heavyModel: heavyWeight},
				Chunks:  2,
				Faults: []upstreamtest.Fault{
					{Status: http.StatusTooManyRequests},
					{Status: http.StatusServiceUnavailable},
					{Status: http.StatusTooManyRequests},
					{Status: http.StatusInternalServerError},
					{Status: http.StatusTooManyRequests},
					{Status: http.StatusBadGateway},
				},
			},
		})

		start := time.Now()
		r := <-s.post(s.client, heavyModel)
		elapsed := time.Since(start)

		if r.err != nil || r.status != http.StatusOK {
			t.Fatalf("request through a %v outage = %v (status %d), want a streamed 200: the client must never see the provider's failures; observed %s",
				elapsed, r.err, r.status, s.observed(t))
		}
		if !strings.Contains(string(r.body), upstreamtest.SSEPayload(0)) {
			t.Errorf("client body = %q, want the streamed payload %q", r.body, upstreamtest.SSEPayload(0))
		}
		if got, want := s.attempts(), []int{7}; !slices.Equal(got, want) {
			t.Errorf("logged attempts = %v, want %v (six absorbed failures then the answer); observed %s", got, want, s.observed(t))
		}
		// The default chain waits between 25.2s and 50.4s, depending on the
		// jitter: tens of seconds of provider outage, absorbed rather than
		// surfaced.
		if elapsed < 20*time.Second {
			t.Errorf("the outage was absorbed in %v, want the documented backoff chain to last tens of seconds; observed %s",
				elapsed, s.observed(t))
		}
		if elapsed > 55*time.Second {
			t.Errorf("the outage was absorbed in %v, want it inside the 50.4s capped backoff chain; observed %s",
				elapsed, s.observed(t))
		}
		if got := s.up.Stats().Rejected; got != 0 {
			t.Errorf("provider slot rejections = %d, want 0: the 429s are injected faults, not ledger rejections; observed %s",
				got, s.observed(t))
		}
	})
}

// TestAbsorbWindowIsBoundedBeforeTheClientTimeout is issue #32's second
// acceptance criterion: a provider that never recovers cannot hold the client
// past retry.max_total_ms, and the answer arrives well inside the 900 s header
// timeout OpenCode is configured with (README section "Point OpenCode at
// slotgate"). The clock is fake, so both bounds are measured exactly.
func TestAbsorbWindowIsBoundedBeforeTheClientTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			// openCodeHeaderTimeout is the client's own patience, from README
			// section "Point OpenCode at slotgate".
			openCodeHeaderTimeout = 900 * time.Second
			budget                = 60 * time.Second
		)
		faults := make([]upstreamtest.Fault, 20)
		for i := range faults {
			faults[i] = upstreamtest.Fault{Status: http.StatusServiceUnavailable}
		}
		s := newStack(t, spec{
			Double: upstreamtest.Options{
				Limit:   slotCapacity,
				Weights: map[string]float64{heavyModel: heavyWeight},
				Chunks:  1,
				Faults:  faults,
			},
			Retry: &config.Retry{Attempts: 10, BaseDelayMS: 800, MaxDelayMS: 30000, MaxTotalMS: int(budget.Milliseconds())},
		})

		// The client waits exactly as long as OpenCode does, so a request that
		// overran the absorb budget would fail here as a timeout instead of as
		// slotgate's own answer.
		ctx, cancel := context.WithTimeout(context.Background(), openCodeHeaderTimeout)
		defer cancel()
		start := time.Now()
		r := <-s.postContext(ctx, s.client, heavyModel)
		elapsed := time.Since(start)

		if r.err != nil {
			t.Fatalf("request through a permanent outage = %v, want slotgate's own answer inside the absorb budget; observed %s",
				r.err, s.observed(t))
		}
		if r.status != http.StatusServiceUnavailable {
			t.Errorf("client status = %d, want the provider's %d once the budget is spent; observed %s",
				r.status, http.StatusServiceUnavailable, s.observed(t))
		}
		if elapsed > budget {
			t.Errorf("the request answered after %v, want it inside the %v absorb budget; observed %s",
				elapsed, budget, s.observed(t))
		}
		if elapsed >= openCodeHeaderTimeout {
			t.Errorf("the request answered after %v, want it before the client's %v header timeout; observed %s",
				elapsed, openCodeHeaderTimeout, s.observed(t))
		}
	})
}
