# slotgate Go style

Prescriptive rules for this repository only. Each rule is one line, followed by a
one-line rationale. Every rule traces to one of these sources; read them for depth:

- [Google Go Style Guide](https://google.github.io/styleguide/go/guide) — normative, canonical.
- [Google Go Style Decisions](https://google.github.io/styleguide/go/decisions) — normative detail.
- [Google Go Style Best Practices](https://google.github.io/styleguide/go/best-practices) — guidance.
- [`testing/synctest`](https://pkg.go.dev/testing/synctest) — deterministic tests for concurrent code.

Where a rule is slotgate-specific, it cites [RESEARCH.md](../RESEARCH.md).

## Formatting

- All Go source must be `gofmt` output — [guide](https://google.github.io/styleguide/go/guide#formatting).
  Formatting is settled by the tool, so review time goes to logic.
- No line-length limit; refactor instead of wrapping — [guide](https://google.github.io/styleguide/go/guide#line-length).
  Wrapped `if` conditions and signatures cause indentation confusion.

## Naming

- `MixedCaps`/`mixedCaps` only; underscores are limited to test names — [decisions](https://google.github.io/styleguide/go/decisions#underscores).
  This is the Go convention everywhere else in the codebase.
- Drop the package prefix from names: `config.Load`, not `config.LoadConfig` — [decisions](https://google.github.io/styleguide/go/decisions#repetition).
  The import already says where the code lives.
- Accessors are nouns: `Capacity()`, not `GetCapacity()` — [decisions](https://google.github.io/styleguide/go/decisions#getters).
  `Get` adds a word without adding information.
- One- or two-letter receivers, applied consistently per type; never `this` or `self` — [decisions](https://google.github.io/styleguide/go/decisions#receiver-names).
  Short consistent receivers keep method sets readable.
- Initialisms keep a single case: `URL`, `ID`, `HTTP`, `SSE` — [decisions](https://google.github.io/styleguide/go/decisions#initialisms).
  Mixed cases like `Url` read as a different word.
- Error strings are lowercase and unpunctuated — [decisions](https://google.github.io/styleguide/go/decisions#error-strings).
  Errors get embedded in larger messages, so they must compose.
- Wrap with `%w` at the end: `fmt.Errorf("listen %s: %w", addr, err)` — [best practices](https://google.github.io/styleguide/go/best-practices#placement-of-w-in-errors).
  The printed chain then matches the unwrap order.

## Packages

- `cmd/slotgate` is only `package main` wiring: flags, config, logger, server — [decisions](https://google.github.io/styleguide/go/decisions#flags).
  Flags must only be defined in a main package.
- Everything reusable lives under `internal/` — [best practices](https://google.github.io/styleguide/go/best-practices#package-size).
  slotgate is a single-user local tool, so no package needs a public API.
- Package names are short, lowercase and descriptive; no `util`, `common`, `helper` — [decisions](https://google.github.io/styleguide/go/decisions#package-names).
  Uninformative names invite import renames and import conflicts.

## Structure

- Least mechanism: language construct, then standard library, then a new dependency — [guide](https://google.github.io/styleguide/go/guide#least-mechanism).
  Every dependency is permanent maintenance cost.
- Prefer synchronous functions; document where spawned goroutines exit — [decisions](https://google.github.io/styleguide/go/decisions#goroutine-lifetimes).
  Unclear lifetimes become leaks and races.
- `context.Context` is the first parameter, never a struct field — [decisions](https://google.github.io/styleguide/go/decisions#contexts).
  Cancellation then flows explicitly through the call chain.
- Take channel directions in signatures (`<-chan`, `chan<-`) — [best practices](https://google.github.io/styleguide/go/best-practices#channel-direction).
  The compiler then catches wrong-direction misuse.
- Return early on error; no `else` after a terminal branch — [decisions](https://google.github.io/styleguide/go/decisions#indent-error-flow).
  The happy path stays unindented and scannable.
- No `panic` for normal errors; return them to `main` and print once — [decisions](https://google.github.io/styleguide/go/decisions#dont-panic).
  Invalid config must fail fast with a message, not a stack trace (RESEARCH.md §7).
- Never discard an error with `_` without a comment justifying it — [decisions](https://google.github.io/styleguide/go/decisions#handle-errors).
  A silent error turns into a silent wrong answer.

## Limiter and concurrency

- Release every acquired slot with `defer` at the acquire site — RESEARCH.md §5.2.
  A missed release permanently shrinks the budget.
- Release a slot only after the response body is consumed or closed — RESEARCH.md §5.1.
  SSE bodies stay open for minutes; releasing on headers under-counts and invites 429s.
- No `time.Now` polling loops as synchronisation — [decisions](https://google.github.io/styleguide/go/decisions#synchronous-functions).
  Polling cannot prove ordering and cannot be faked by `synctest`.
- Timeouts, backoff and deadlines read the clock only via `time.Sleep`, `time.After`,
  `time.NewTicker` or `context.WithTimeout` — [`synctest`](https://pkg.go.dev/testing/synctest#hdr-Time).
  These are fakeable; direct clock reads are not.

## Logging

- Use `log/slog` with structured fields, not formatted message strings — [decisions](https://google.github.io/styleguide/go/decisions#logging).
  Fields stay queryable and stable across log lines.
- Never log `Authorization`, header values or request bodies — RESEARCH.md §7.
  slotgate forwards the provider key and must not read or retain it.
- Log each error once: return it, or log it, but not both — [best practices](https://google.github.io/styleguide/go/best-practices#error-logging).
  Duplicate lines double the noise on a streamed request path.
- `ERROR` means actionable; absorbed 429s are `WARN` — [best practices](https://google.github.io/styleguide/go/best-practices#error-logging).
  Error level is for things a human must fix.

## Tests

- Tests sit next to the code: white-box in `package config`, black-box in
  `package config_test` when only the exported API is exercised — [decisions](https://google.github.io/styleguide/go/decisions#test-package).
  Black-box tests keep the public surface honest.
- Table-driven tests for parsers, weights and validation; rows must run alone — [decisions](https://google.github.io/styleguide/go/decisions#table-driven-tests).
  Each row is then a reproducible `-run` target.
- Failures read `Func(input) = got, want want`, got before want — [decisions](https://google.github.io/styleguide/go/decisions#got-before-want).
  The reader sees the actual behaviour before the expectation.
- `t.Error` to keep going; `t.Fatal` only when the rest of the test is meaningless — [best practices](https://google.github.io/styleguide/go/best-practices#t-error-vs-t-fatal).
  One run then reports every failing case.
- Never call `t.Fatal`/`t.FailNow` from another goroutine — [best practices](https://google.github.io/styleguide/go/best-practices#t-fatal-goroutine).
  They are only valid on the test goroutine.
- Setup and cleanup helpers call `t.Helper()`; no assertion helpers or libraries — [decisions](https://google.github.io/styleguide/go/decisions#assert).
  Failures then point at the test line, and test logic stays in the test.
- Use a real transport against an `httptest` double — [best practices](https://google.github.io/styleguide/go/best-practices#use-real-transports).
  Tests then exercise the production client code.
- `go test -race ./...` must pass — [guide](https://google.github.io/styleguide/go/guide#maintainability).
  A race is a bug, not a flake to retry.

### Time-dependent tests must use `testing/synctest`

Any test whose behaviour depends on time **must** run inside `synctest.Test`. This
includes retry backoff and jitter, token-bucket refill, the starvation deadline, the
hold-time watchdog, context timeouts, and any assertion that something has *not*
happened yet. Inside a bubble the clock only advances when every goroutine is durably
blocked, so tests are deterministic and finish instantly.

Real `time.Sleep` is not acceptable synchronisation. It is slow, flaky, and cannot
prove an ordering; `synctest.Wait()` can.

```go
func TestTokenBucketRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 20 starts per minute, burst 8.
		b := newBucket(20, 8)
		for range 8 {
			if !b.take() {
				t.Fatal("burst exhausted before the bucket was empty")
			}
		}
		if b.take() {
			t.Fatal("take() succeeded with an empty bucket, want false")
		}
		// Three seconds at 20/min refills exactly one token; no real time passes.
		synctest.Sleep(3 * time.Second)
		if !b.take() {
			t.Fatal("take() after refill = false, want true")
		}
	})
}
```

Constraints that follow from the package documentation
([`synctest`](https://pkg.go.dev/testing/synctest)):

- A `sync.Mutex` wait, real network I/O and syscalls are *not* durably blocking and can
  hang a bubble. Use `net.Pipe` or an in-memory double when a transport is needed.
- One bubble per test; `t.Run`, `t.Parallel` and `t.Deadline` must not be called inside
  the bubble function.
- Express waits as `synctest.Wait()` or `synctest.Sleep(d)`, never as an arbitrary
  grace period.
- Keep the durations realistic in config terms (backoff, thresholds). The fake clock
  makes long durations free; do not shrink them to microseconds.