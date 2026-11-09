# slotgate Go style

Rules for this repository. Self-contained: everything needed to write or review
code is stated here. Code that is not covered by a rule follows the closest local
convention. Rules marked `RESEARCH.md §n` are slotgate-specific and come from the
design brief in this repository.

Each rule is imperative; the line under it is the reason.

## Formatting

- **Run `gofmt` on all Go source, including generated code.** Formatting is decided
  by the tool, so review time goes to behaviour.
- **Do not enforce a line-length limit, and do not wrap to fit one.** Wrapping a
  signature or an `if` condition makes the continuation look like a code block; if a
  line is too long, refactor it (extract a variable or a function) instead.

## Naming

- **Use `MixedCaps`/`mixedCaps`, never snake_case.** The only exceptions are test
  function names (`TestFoo_Bar`) and generated identifiers.
- **Keep the package name out of exported names.** `config.Load`, not
  `config.LoadConfig`: the import path already identifies the package.
- **Name accessors as nouns.** `Capacity()`, not `GetCapacity()`: `Get` carries no
  information and Go does not use Java-style accessors.
- **Use one- or two-letter receivers, the same letter for every method of a type.**
  `func (s *Server)` / `func (c Config)`. Never `this` or `self`.
- **Keep initialisms in one case: `URL`, `ID`, `HTTP`, `SSE`.** `urlPony` is fine,
  `UrlPony` reads as a different word.
- **Error strings are lowercase and unpunctuated:** `fmt.Errorf("listen %s: %w", addr, err)`.
  They get embedded in larger messages, so they must compose.
- **Use `%q` for strings in messages and test failures.** Empty strings and control
  characters are invisible with `%s`; `""` is unambiguous.
- **Use `any`, not `interface{}`, in new code.** It is an alias, so there is no
  compatibility cost.

## Packages and structure

- **`cmd/slotgate` contains only `package main` wiring: flags, config, logger,
  server.** Command-line flags may only be defined in `main`.
- **Put reusable code under `internal/`.** Nothing outside this binary consumes it,
  so no package should accidentally become a public API.
- **Package names are short, lowercase and descriptive.** No underscores, and no
  `util`, `common`, `helper`, `model` or `testhelper`; those names force import
  renames and hide ownership.
- **Use the least mechanism that works: language construct, then standard library,
  then a new dependency.** Complexity and dependencies are easy to add and hard to
  remove.
- **Prefer plain instance types over package-level mutable state.** Package state
  makes tests order-dependent and hides dependencies; a `defaultX` wrapper is
  acceptable only as a thin proxy over the instance API, called from `main`.
- **Declare empty values with `var`, and initialized values with `:=`.** The zero
  value is ready for use and documents intent better than an explicit literal.
- **Pass values, not pointers, unless the callee mutates, the type is large, or the
  type must not be copied.** Pointer-to-string and pointer-to-interface parameters
  save nothing and add nil cases.
- **When a signature grows past about four arguments, take an options struct as the
  last parameter.** Field names make call sites self-documenting and let the struct
  grow without breaking callers. `context.Context` never goes in the options struct.
- **Use pointer receivers when a method mutates the receiver or the struct contains
  a `sync.Mutex`, `sync.WaitGroup` or similar non-copyable field.** Copying such a
  value duplicates a lock; the bug is silent until it deadlocks.

## Errors

- **`error` is the last result.** Return `nil` on success and treat other results as
  unspecified when the error is non-nil.
- **Handle every error deliberately.** Return it, handle it, or log it. Never discard
  it with `_` unless the call is documented not to fail, and put a comment saying so.
- **Add context with `%w` at the end of the message:** `fmt.Errorf("load config %s: %w", path, err)`.
  The printed chain then matches the unwrap order (`errors.Is`/`errors.As`).
- **Use `%v` only at system boundaries where callers must not unwrap**, for example
  when translating an internal error into an HTTP response.
- **Do not prefix messages with "failed to" or "unable to".** The error itself
  already says something failed; name the action that failed.
- **Give callers structure, not strings, when they must branch.** Export sentinel
  errors and check with `errors.Is`; never match on `err.Error()` text.
- **Return early on error; do not use `else` after a terminal branch.** The happy
  path stays at one indentation level and is easy to scan.
- **Do not `panic` for normal failures.** Return the error. Startup configuration
  errors are returned to `main`, printed once, and exit non-zero (RESEARCH.md §7).
  Panic is only for an impossible invariant checked at startup.
- **Wrap once, at the layer that adds information.** Re-annotating the same error at
  every level produces `a: b: c: ...` noise.

```go
func (p *Proxy) forward(ctx context.Context, req *http.Request) (*http.Response, error) {
	out, err := http.NewRequestWithContext(ctx, req.Method, p.upstream+req.URL.Path, req.Body)
	if err != nil {
		return nil, fmt.Errorf("build upstream request for %s: %w", req.URL.Path, err)
	}
	copyHeaders(out.Header, req.Header) // never copies Authorization into logs
	resp, err := p.client.Do(out)
	if err != nil {
		return nil, fmt.Errorf("call upstream %s: %w", req.URL.Path, err)
	}
	return resp, nil
}
```

## Context

- **`ctx context.Context` is the first parameter, and is never stored in a struct.**
  Cancellation and deadlines then flow explicitly through the call chain.
- **In a handler, derive from `r.Context()`.** That is what makes a client disconnect
  release the request's slot (RESEARCH.md §5.2).
- **`defer cancel()` immediately after `context.WithTimeout`/`WithCancel`.** A leaked
  cancel leaks a timer and a parent-child link.
- **If the context must outlive the function that created it, do not defer — name the
  new owner and make that owner call `cancel()` on every path.** Returning a release
  function is the usual form; the deferred rule does not apply to a hand-off.
- **Give the upstream request its own context derived from the client's.** slotgate
  must cancel upstream when the client goes away so the provider frees its slot.
- **Do not document that cancellation returns `ctx.Err()`.** That is implied. Document
  it only when the function returns something else or has a second lifetime control.

```go
// Acquire holds a slot for as long as the caller needs it, so the derived context
// outlives this call: the returned release is the new owner of cancel.
func (g *Gate) Acquire(ctx context.Context, weight int64) (release func(), err error) {
	ctx, cancel := context.WithTimeout(ctx, g.wait)
	if err := g.sem.Acquire(ctx, weight); err != nil {
		cancel() // hand-off did not happen; we still own it here
		return nil, fmt.Errorf("acquire %d slot: %w", weight, err)
	}
	// Cancelling now is safe: the token is already held, so the derived context
	// is no longer needed for the acquire itself.
	return func() { cancel(); g.sem.Release(weight) }, nil
}

// Callers own the release and must always run it, typically with defer.
func (h *handler) serve(w http.ResponseWriter, r *http.Request) {
	release, err := h.gate.Acquire(r.Context(), 2)
	if err != nil {
		http.Error(w, "queue wait cancelled", http.StatusRequestTimeout)
		return
	}
	defer release()
	// ... proxy the request ...
}
```

## Concurrency and goroutines

- **Prefer synchronous functions; return results directly.** Callers can add
  concurrency, but they cannot remove hidden concurrency.
- **Every goroutine has a clear owner and an exit condition.** It exits on
  `ctx.Done()` or channel close, and the owner waits for it before returning.
  An unexplainable goroutine lifetime becomes a leak or a race.
- **Specify channel direction in signatures (`<-chan`, `chan<-`).** The compiler then
  rejects wrong-direction sends and receives.
- **Do not poll with `time.Now` loops.** They cannot prove ordering, burn CPU, and
  cannot be faked by the test clock. Block on a channel, condition or timer.
- **Do not copy values whose methods are on the pointer type.** Slices, buffers,
  mutexes and wait groups alias or duplicate state when copied.
- **Release a concurrency slot with `defer` at the acquire site, and only after the
  response body is consumed or closed.** Releasing on headers under-counts a
  long-lived SSE stream and immediately reintroduces provider 429s
  (RESEARCH.md §5.1, §5.2).
- **Never hold a slot while waiting for a start-rate token.** Two limits apply in
  order: start token, then slot (RESEARCH.md §5.4).

```go
// Watchdog logs requests that hold a slot longer than d. It owns its goroutine:
// the goroutine exits when ctx is done, and Stop waits for it.
func (w *Watchdog) Run(ctx context.Context, d time.Duration) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		t := time.NewTicker(d)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				w.check()
			}
		}
	}()
}

func (w *Watchdog) Stop() { w.wg.Wait() }
```

## Interfaces

- **Define an interface only when a real second implementation exists or the
  consumer must be decoupled.** Do not create `Service`/`Repository` interfaces
  because the pattern has a name.
- **The consumer defines the interface; keep it unexported unless it is the product.**
  A package that uses two methods should declare exactly those two methods.
- **Accept interfaces, return concrete types.** Callers keep the full API; `error` is
  the expected exception.
- **Document the contract, not the method list.** State expected errors, concurrency
  safety, and cleanup. A single-method interface still needs its contract.
- **No test-only back doors.** Do not export a test double or an interface that exists
  only so tests can substitute. Test through the public API with a real transport
  (`httptest`); put unavoidable doubles in a dedicated `...test` package.
- **Do not use generics unless more than one type is actually instantiated.** Start
  concrete; adding polymorphism later is easier than removing it.

```go
// slotter is the slice of the limiter a handler needs. Declared by the consumer,
// so the limiter package does not export an interface nobody else uses.
type slotter interface {
	Acquire(ctx context.Context, weight int64) (release func(), err error)
}

func handle(s slotter) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		release, err := s.Acquire(r.Context(), 2)
		if err != nil {
			http.Error(w, "queue cancelled", http.StatusRequestTimeout)
			return
		}
		defer release()
	}
}
```

## Dependency choice

- **The standard library comes first, then `golang.org/x/sync` where it is the
  documented tool (the weighted semaphore in RESEARCH.md §5.1), then nothing else
  without a stated reason.** Each dependency is permanent maintenance and supply-chain
  surface, and slotgate ships as one static binary.
- **No assertion libraries, test frameworks, CLI frameworks, router packages or
  logging frameworks.** `testing`, `flag` and `log/slog` cover this binary; formatting
  and assertion libraries also produce worse failure messages.
- **No multi-tenant, multi-user or key-pooling dependency, no model routing, no web
  UI, no Kubernetes/Helm packaging.** RESEARCH.md §10 is binding; pooling provider
  keys violates the provider's terms.
- **Run `go mod tidy` when imports change, and commit `go.mod` and `go.sum`.** A
  stale module file makes builds and reviews non-reproducible.

## Logging

- **Use `log/slog` with typed fields (`slog.String`, `slog.Int64`), not formatted
  strings.** Fields stay queryable and stable when messages change.
- **Never log `Authorization`, header values, request or response bodies, or the
  provider key.** slotgate forwards the key verbatim and must not read it
  (RESEARCH.md §4, §7). Configuration holds no secrets.
- **Log each error once.** A function that returns an error does not also log it; the
  caller decides. Duplicate lines double the noise on a streamed request path.
- **`ERROR` means a human must act.** Absorbed 429s, retries and calibration mismatches
  are `WARN`; per-request detail is `INFO`/`DEBUG`.
- **Emit the per-request fields once, at completion:** `model`, `weight`, `waited_ms`,
  `status`, `upstream_ms`, `attempts`, `bytes` (RESEARCH.md §8). This is the
  observability contract that makes ledger drift debuggable.

## Tests

- **Place tests next to the code.** White-box tests use the package itself
  (`package config`); tests that only exercise the exported API use `package
  config_test`.
- **Use table-driven tests for parsers, weights, validation and retries.** Every row
  must pass when run alone with `-run`, so rows cannot depend on order.
- **Report `Func(input) = got, want want`.** Got before want: the reader sees actual
  behaviour before the expectation, and naming the function and input makes the
  failure actionable without opening the source.
- **Use `t.Error` and continue normally; use `t.Fatal` only when the rest of the test
  is meaningless.** One run should report every failing row.
- **Never call `t.Fatal`/`t.FailNow` from a goroutine.** They only work on the test
  goroutine; use `t.Error` and return instead.
- **Setup and cleanup helpers call `t.Helper()`.** Failures then point at the call
  site. Do not build assertion helpers or use assertion libraries; keep the checks in
  the test.
- **Test through a real transport:** an `httptest.Server` double for the provider and
  the production `http.Client`. Hand-written fakes of the client test the fake.
- **Use `TestMain` only when every test in the package needs the same setup with
  teardown.** Otherwise a helper is simpler and does not hide `os.Exit` interaction.
- **`go test -race ./...` must pass.** A race is a bug, not a flake to retry.

```go
func TestScaledWeight(t *testing.T) {
	tests := []struct {
		model string
		want  int64
	}{
		{model: "glm-5.3:dev", want: 4},
		{model: "deepseek-v4.1-flash:dev", want: 2},
		{model: "unlisted:dev", want: 2}, // default weight
	}
	for _, tc := range tests {
		t.Run(tc.model, func(t *testing.T) {
			if got := scaledWeight(tc.model); got != tc.want {
				t.Errorf("scaledWeight(%q) = %d, want %d", tc.model, got, tc.want)
			}
		})
	}
}
```

## Time-dependent tests

**Any test whose behaviour depends on time must run inside `synctest.Test`.** That
includes retry backoff and jitter, token-bucket refill, the starvation deadline, the
hold watchdog, `context.WithTimeout`, and any assertion that something has *not*
happened yet. A real `time.Sleep` is not synchronisation: it is slow, flaky, and
cannot prove an ordering.

`synctest.Test` runs its function in an isolated "bubble" with a fake clock starting
at 2000-01-01 UTC. Time advances only when every goroutine in the bubble is durably
blocked. `synctest.Wait()` blocks until that point, which makes "nothing else can run
now" a real assertion.

```go
// TestTokenBucketRefill is complete: newBucket/take are the code under test.
func TestTokenBucketRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBucket(20, 8) // 20 starts/minute, burst 8
		for range 8 {
			if !b.take() {
				t.Fatal("burst exhausted before the bucket was empty")
			}
		}
		if b.take() {
			t.Fatal("take() with an empty bucket = true, want false")
		}

		// Advance the fake clock by exactly one refill interval and let the
		// bucket goroutine settle; no real time passes.
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if !b.take() {
			t.Fatal("take() after one refill interval = false, want true")
		}
	})
}
```

```go
func TestHoldWatchdogFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		warned := make(chan struct{}, 1)

		// System under test: owns a goroutine that warns after the hold limit.
		go func() {
			hold := 15 * time.Minute
			time.Sleep(hold)
			warned <- struct{}{}
		}()

		// Nothing fired yet, and the bubble is quiescent.
		synctest.Wait()
		select {
		case <-warned:
			t.Fatal("watchdog fired before the hold limit, want silent")
		default:
		}

		// Advance to just past the limit: the clock jumps, no real time passes.
		time.Sleep(15*time.Minute + time.Nanosecond)
		synctest.Wait()
		select {
		case <-warned:
		default:
			t.Fatal("watchdog did not fire after the hold limit")
		}
	})
}
```

Rules inside a bubble:

- **Wait with `synctest.Wait()`, never a grace period.** `time.Sleep` only advances
  the clock when every other bubble goroutine is already durably blocked.
- **Do not block on a `sync.Mutex`, real network I/O, or syscalls in the tested path.**
  Those are not durably blocking and can hang the bubble; use `net.Pipe` or an
  in-memory double for transports.
- **One bubble per test.** `t.Run`, `t.Parallel` and `t.Deadline` must not be called
  inside the bubble function; table cases go in separate `synctest.Test` calls.
- **Keep durations realistic.** The clock is fake, so a 30 s starvation deadline or a
  15 min watchdog costs nothing; do not shrink them to microseconds in tests.

```go
func TestBackoffSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var slept []time.Duration
		start := time.Now()
		backoff := func(attempt int) {
			d := 800 * time.Millisecond << (attempt - 1) // 800ms, 1.6s, ...
			time.Sleep(d)
			slept = append(slept, time.Since(start))
		}
		backoff(1) // retry.attempts=3 means two backoffs after the first try
		backoff(2)
		want := []time.Duration{800 * time.Millisecond, 2400 * time.Millisecond}
		if !slices.Equal(slept, want) {
			t.Errorf("backoff deadlines = %v, want %v", slept, want)
		}
	})
}
```

## Sources

Provenance only; the rules above stand on their own.

- <https://google.github.io/styleguide/go/guide>
- <https://google.github.io/styleguide/go/decisions>
- <https://google.github.io/styleguide/go/best-practices>
- <https://pkg.go.dev/testing/synctest>