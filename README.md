# slotgate

Local weighted-concurrency gate in front of an OpenAI-compatible provider
(`https://api.electronhub.ai/v1`). See [RESEARCH.md](RESEARCH.md) for the design.

Contributors: read [AGENTS.md](AGENTS.md) and the repository conventions in
[docs/go-style.md](docs/go-style.md) before changing code.

Status: **working, in daily use.** The listener, config loader, graceful shutdown, the
pass-through streaming proxy, the request-start token bucket (`internal/limiter`), the
process-wide weighted slot budget (`limiter.Pool`) with out-of-order admission and the
starvation guard, model-weight extraction from the request body, internal retries with
429 calibration and the bounded absorb window, the SSE first-event gate, the hold
watchdog, and the `/healthz` + `/slots` observability surface are implemented and
covered by the acceptance suite of RESEARCH.md section 9
(`cmd/slotgate/e2e_criteria_test.go`).

## Build and run

```sh
go build ./...
go run ./cmd/slotgate --config slotgate.example.yaml
curl -s http://127.0.0.1:8790/healthz   # ok
```

The proxy forwards `/v1/*` to the configured upstream unchanged: method, path, query
string, headers (minus hop-by-hop ones) and body, with SSE responses flushed as they
arrive instead of buffered. Admission holds the model's weight from the resolved table
until the response stream ends, admitting queued requests out of order when a later,
lighter one fits the free remainder. `/healthz` answers `ok` locally.

`GET /slots` reports slotgate's own view without consuming a slot, so it answers while
the budget is saturated:

```json
{"capacity":10,"in_use":10,"queued":2,"oldest_wait_ms":1200,"models":{"glm-5.3:dev":2},"provider_slots_in_use":0,"absorbed_429s":0,"absorbed_stream_errors":0}
```

`capacity`, `in_use`, `queued` and `oldest_wait_ms` describe the local budget (weights
are scaled by 2, so `capacity` is 10 for a 5-slot plan); `models` counts the admitted
requests in flight per model; `provider_slots_in_use` is the last `slots_in_use` a
provider 429 body reported and `absorbed_429s` the number of provider rejections retried
internally; `absorbed_stream_errors` counts 200 SSE streams retried because their first
event was invalid or missing. `/healthz` and `/slots` are never admitted.

### Retries

`429`, `500`, `502`, `503` and `504` from the upstream are retried internally, up to
`retry.attempts` total attempts (default 10) with exponential backoff from
`retry.base_delay_ms` (default 800) capped at `retry.max_delay_ms` (default 30000) and
jitter, or the wait a `Retry-After` header asks for when that is longer. The weighted
slot is given back for the whole backoff and taken again afterwards, so a request
waiting to retry does not idle capacity; a retry does not spend a second request-start
token.

`Retry-After` is a floor, never a delay of its own: it can only lengthen a wait, never
shorten the backoff. An honoured value is clamped to `max(retry.max_delay_ms, 10
minutes)`: an upstream that answers `Retry-After: 86400` costs ten minutes of
patience, not a day, and the clamp is logged at `WARN`. Raising `retry.max_delay_ms`
above ten minutes raises the ceiling with it. The honoured wait is then spread upward
by up to half, so a burst of requests the provider rejected together does not retry in
lockstep. Backoff waits are spread downward into the second half of their delay by the
same jitter source.

#### The absorb window

The retry exists so a transient provider failure never reaches OpenCode: a paused
session needs manual input to continue, so slotgate absorbs 429 capacity rejections,
5xx bursts and brief outages for as long as it can. The window is bounded twice, and
the second bound is the one that matters:

- `retry.attempts` bounds the number of upstream attempts (at most `10`);
- `retry.max_total_ms` bounds the whole window, measured from the first upstream
  attempt, including the attempts themselves. The budget is consulted twice per
  retry: a wait that would not fit the remaining budget is not made, and a slot that
  only came free after the window was spent is given back unused. So no attempt starts
  past the budget, and the request answers within the budget plus one upstream attempt
  — unless the retry itself queued for re-admission, where the answer can arrive past
  the budget, bounded only by the client's own context.

With the defaults the jittered backoff chain sums to between 70.2 s and 140.4 s
(400 ms + 800 ms + 1.6 s + 3.2 s + 6.4 s + 12.8 s + 15 s + 15 s + 15 s at the
half-jitter floor, the uncapped delays up to the 30 s cap at the ceiling), and
`retry.max_total_ms: 300000` caps the whole window at five minutes however the other
fields are set. The total time a client waits is that window **plus** its queue wait,
including any wait the retry makes for re-admission, so keep the sum below OpenCode's
`headerTimeout` (900 s in the configuration below): five minutes of absorb leaves ten
minutes of queue wait.

Two configurations cover the documented cases:

| key             | default  | outage   | effect                                        |
| --------------- | -------- | -------- | --------------------------------------------- |
| `attempts`      | `10`     | `10`     | upstream attempts, capped at 10               |
| `base_delay_ms` | `800`    | `800`    | first backoff                                 |
| `max_delay_ms`  | `30000`  | `60000`  | backoff cap, and the `Retry-After` ceiling's floor |
| `max_total_ms`  | `300000` | `600000` | hard ceiling on the whole absorb window       |

The outage row trades a longer window for a longer `headerTimeout`: 600 s of absorb
plus a queue wait needs `headerTimeout` above 900 s, for example `1800000`. It is for a
provider that is failing for minutes at a time; the defaults already cover bursts
lasting tens of seconds.

The request body is held for the life of a retried request so every attempt sends the
same bytes. That hold is bounded by the 32 MiB peek scale: a body over the bound is not
buffered at all, and the request is served with the retry disabled and its body
streamed untouched, logged at `WARN` on the first occurrence and every thousandth
afterwards. The bound applies whether or not the request queues, so the traffic the
weigher exempts from the budget cannot pin unbounded memory either.

A 429 is retried only when it is the provider's capacity rejection, carrying
`code: "concurrency_limit_exceeded"`. A 429 for another reason, such as a token or
spend rate limit, is not a capacity signal slotgate can absorb: it is forwarded to the
client unchanged, with one upstream attempt. A 429 body that does not parse, or that
carries no `code`, is still retried, because the provider documents exactly one 429
shape. A body past the 64 KiB retry bound is not decoded, but the held prefix is
scanned for the code, so an oversized 429 naming another code is forwarded whole —
prefix and live tail — rather than retried.

`400`, `402`, `403` and `404` are forwarded unchanged and never retried. Once any
response byte has reached the client the attempt is committed, so a failure after that
point is not retried.

#### The first-event gate

A 200 that is an SSE stream is the exception to releasing on headers: it is held until
its first complete event has arrived and passed a minimal validity check. Slotgate
retries the attempt when that event is an error object with no model output beside it, a
data line whose JSON does not parse, an event with no data line, or when the stream dies
before any event at all. The check is deliberately narrow — a well-formed `data:` line
whose JSON parses, and not a bare `{"error": ...}` — because full protocol conformance
is the client's job. It only catches a stream that is garbage from event one, which is
the class that surfaced as `Invalid provider/openai-compatible-chat stream event` in
OpenCode while the provider was answering 200.

The hold reuses the retry's bounded prefix buffer: only the first event is kept, never
more than the 64 KiB retry bound, and a first event that does not fit fails the gate
like any other invalid one. Once the event validates, the attempt commits and every
following byte streams untouched, so a healthy stream pays no latency beyond receiving
that first event and reaches the client byte-identical to a direct call. The invariant
from RESEARCH.md section 5.5 is unchanged: no byte reaches the client before the gate
passes, and after it passes the attempt is committed and can never be retried. A stream
that fails *after* a valid first event is therefore still passed through, logged and
released exactly as before. Absorbed streams are counted as `absorbed_stream_errors` at
`/slots`; if every attempt leads with an invalid event, the client receives one
`502` with slotgate's `slotgate_retries_exhausted` JSON error rather than a 200 it would
try to parse as SSE. The gate exists only where the retry does: with a single attempt
configured, responses stream through exactly as before.

A retryable response that is absorbed never reaches the client;
when no further attempt can be made — the attempts ran out, the absorb budget was
spent, or the next wait would not fit it — the client receives one response with the
last provider status, a slotgate JSON error naming the attempt count, and, when a wait
slotgate would have served describes one the client can act on, a `Retry-After` header
with that wait:

```json
{"error":{"type":"slotgate_retries_exhausted","attempts":10,"code":"concurrency_limit_exceeded","limit":5,"slots_requested":2,"slots_in_use":5}}
```

```http
HTTP/1.1 429
Content-Type: application/json
Retry-After: 26
```

The error type is `slotgate_retries_exhausted` when the attempt count ran out and
`slotgate_retry_budget_exhausted` when the absorb window did; both mean "slotgate
retried as long as it could". The `Retry-After` hint exists so OpenCode's own retry
chain waits the provider-driven interval instead of retrying into the same outage
immediately, which is what made an exhausted provider failure pause a session. It
carries the clamped, jittered wait slotgate itself would have made, never the
provider's raw header, and the answers that have no such wait — the retry that ran out
of budget while queued for capacity, and the retry abandoned because the client left —
carry no `Retry-After` at all.

`attempts` counts attempts, not wire requests. Each attempt rewinds the buffered body
and sets `r.GetBody`, which lets `http.Transport` transparently re-send a request whose
keep-alive connection the upstream closed (`net/http: server closed idle connection`)
inside that one attempt, so two wire requests can share one logged attempt.

A 429 body's `slots_in_use` also feeds `/slots`. A disagreement between it and
slotgate's own view of the budget is logged at `WARN`, because that is the number the
local ledger can be wrong about. The provider's `limit` is compared separately and only
at `INFO`: running below the documented limit (capacity 4 against a 5-slot plan) is the
tuning RESEARCH.md section 2.3 recommends, not drift.

Each proxied model request emits one structured log line with `model`, `weight`,
`waited_ms`, `status`, `upstream_ms`, `attempts` and `bytes`. `log.format` selects
`text` or `json` and `log.level` sets the minimum level. Logs never contain the
`Authorization` header value or request bodies.

### Cancellation, leaks and the hold watchdog

A client disconnect cancels both waits a request can be in: the queue wait for a slot,
and the upstream request, whose context is derived through `http.Request.WithContext`
from the client's. The provider therefore sees the cancellation and frees its own slot.
The slotgate slot comes back as soon as the response body has been streamed or closed,
on every exit path: a complete stream, a client disconnect mid-SSE, an upstream error, a
truncated upstream stream, or a panic in the proxy path (answered `502`, and logged with
its stack at `ERROR`). A request whose `Expect: 100-continue` offer was already answered
gets that informational `100` and then the `502`: a 1xx does not commit the response.
Nothing holds a slot after its request ends, so `/slots` is back to its expected value
within a second of a disconnect.

`hold_warn_ms` (default `900000`, i.e. 15 minutes) is the hold watchdog threshold. A
request that still holds its slot after that long logs exactly one `WARN` line with
`method`, `path`, `model`, `weight`, `held_ms` and `hold_warn_ms`. The watchdog only
reports: it never releases capacity, because a slot released while its request still
runs would over-subscribe the provider. `0` disables the warning.

## Configuration

`--config PATH` selects a YAML file; otherwise `$SLOTGATE_CONFIG` is used.
**A missing config file is not an error**: slotgate falls back to the documented
defaults from RESEARCH.md section 7 (`127.0.0.1:8790`, capacity 5, the weight table,
20 starts/min with burst 8). Unreadable files, malformed YAML, unknown keys and
invalid values are fatal, so the process fails fast with a clear message.

See [slotgate.example.yaml](slotgate.example.yaml) for every supported key.

### Weights

`weights` maps a model name to the slots one request holds. The provider documents
only a heavy/light split, so the exact values here are configuration, never
hardcoded. Fractional weights are allowed: slotgate scales `capacity`,
`default_weight` and every weight by 2 at load time and rounds up, so the limiter
runs on integers (`capacity: 5` → 10, `2` → 4, `1` → 2, `0.5` → 1) and never does
float arithmetic per request. A model missing from the table uses `default_weight`
(one slot by default).

Validation is fatal at load time: every weight and `default_weight` must be `> 0`,
`capacity` must be `> 0`, no weight and no `default_weight` may exceed `capacity`,
values must be representable as integers after scaling, and two entries that
normalize to the same model name (trimmed, case-folded) are rejected. The
`default_weight` bound matters: an unlisted model heavier than the whole capacity
could never be admitted. The resolved table is built once and handed to the
limiter and the proxy.

### Admission order

Waiters queue in arrival order, but a request does not have to wait for the head to
finish (RESEARCH.md section 5.3). When the head cannot fit the free remainder, later
requests that do fit are admitted ahead of it, so the budget is not left idle behind
one heavy request. `admission.starvation_ms` (default `30000`) bounds that bypass: once
the head has waited that long it wins as soon as its whole weight is free, and no
request behind it may take the freed slots first. `0` also means the default, and config
validation rejects a negative value, because the guard is the only thing keeping a heavy
request from being passed over indefinitely.

Admission is event-driven: waiters block on a channel and only an acquire or a release
re-runs admission, so there is no polling loop and no deadline timer. Each admitted
request logs `waited_ms`, the time it queued for capacity, and `/slots` reports the head
of the queue's wait as `oldest_wait_ms`.

### Model extraction

The weight is looked up by the top-level `model` field of the request's JSON body,
and a model missing from the table uses `default_weight`. The body is scanned as a
stream: the search stops as soon as it reaches the model field, so a chat history of
any size does not stop a late `model` from being found, and the bytes read are replayed
ahead of the untouched remainder, so the body forwarded upstream is byte-identical to
the one received. A 32 MiB peek bound remains as a backstop; a body that overruns it
before naming a model is forwarded with weight 0, and that downgrade is logged at
`WARN` with a running count (first occurrence and every thousandth). A body with no
`model` field, and a non-JSON or empty body, are forwarded with weight 0 too: slotgate
never rejects a body it does not understand, and per-request detail is `DEBUG`.

The peek has a memory cost, paid only while a request is queued: up to the 32 MiB
bound of the prefix is held in memory for replay, and each doubling step transiently
allocates the next step's buffer before the previous one can be released. Bodies whose
model sits near the front, as clients normally send it, read only one small step.

Because the weight comes from the body, a request is peeked before it is queued, and
the ordering is deliberate: an `Expect: 100-continue` offer is accepted first, so the
client uploads once, the peek that follows is bounded, and the unread remainder stays
in the socket under kernel backpressure while the request waits for a slot. A request
that is not admitted closes its connection rather than draining a body nobody will
forward. GETs, including `/v1/models`, bypass the limiter.

Env overrides (applied after the file):

| variable            | effect                       |
| ------------------- | ---------------------------- |
| `SLOTGATE_CONFIG`   | config file path             |
| `SLOTGATE_LISTEN`   | listen address               |
| `SLOTGATE_UPSTREAM` | upstream base URL            |
| `SLOTGATE_CAPACITY` | slot capacity (e.g. `4`)     |

`--print-config` prints the merged effective configuration as JSON.

slotgate forwards the client's `Authorization` header and never reads, stores or logs
it; configuration contains no secrets.

## Install as a systemd user unit

slotgate is a single-user local process: run it under your own account, not as root
(RESEARCH.md section 10). The unit in the repository is
[deploy/slotgate.service](deploy/slotgate.service).

```sh
# 1. Build and install the binary. The unit runs %h/.local/bin/slotgate.
go build -o ~/.local/bin/slotgate ./cmd/slotgate

# 2. Install the config. A missing file is not an error (the defaults apply), but
#    an installed file is where tuning lives.
mkdir -p ~/.config/slotgate
cp slotgate.example.yaml ~/.config/slotgate/config.yaml

# 3. Install and start the unit.
mkdir -p ~/.config/systemd/user
cp deploy/slotgate.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now slotgate.service

# 4. Verify. Both endpoints answer without consuming a slot.
curl -s http://127.0.0.1:8790/healthz         # ok
curl -s http://127.0.0.1:8790/slots           # JSON budget report
journalctl --user -u slotgate.service -f      # structured request logs
```

The unit takes the config path from `Environment=SLOTGATE_CONFIG=...`, which defaults
to `~/.config/slotgate/config.yaml`; pass `--config PATH` in `ExecStart=` instead if
you prefer an argv path. It restarts on failure (`Restart=on-failure`) and logs to the
journal, which collects the stderr logger. `systemctl --user enable` also needs a login
session for `--user` units, so `loginctl enable-linger "$USER"` keeps slotgate running
after logout.

The unit binds whatever `listen` the config names, and the shipped default is
`127.0.0.1:8790`. Keep it on loopback: the proxy forwards your provider key to
whatever it can reach, so anything else would expose that key path to another host.

Check the unit before enabling it:

```sh
systemd-analyze --user verify deploy/slotgate.service
```

`systemd-analyze verify` fails with `Command ... is not executable` until step 1 has
put the binary at `~/.local/bin/slotgate`; that is a missing-binary check, not a unit
error. The unit's hardening (`ProtectSystem=strict`, `ProtectHome=read-only`,
`NoNewPrivileges=yes`, the `SystemCallFilter=` allowlist) only assumes read access to
the binary and the config, because slotgate writes no files. Each of those directives
degrades when the host or a container manager refuses the setup: systemd logs that it
is ignoring the sandbox step and starts the process anyway.

### If the service fails with status=218/CAPABILITIES

On a restricted host — a container (LXC/Incus, hardened Docker or nspawn) whose
per-user systemd manager has no effective capabilities — the unit can crash-loop
instead of starting, with `Restart` counting up. Look for this in
`journalctl --user -u slotgate.service`:

```
slotgate.service: ProtectHostname=yes is configured, but UTS namespace setup is
                 prohibited (container manager?), ignoring namespace setup.
slotgate.service: Failed to drop capabilities: Operation not permitted
slotgate.service: Failed at step CAPABILITIES spawning ...: Operation not permitted
slotgate.service: Main process exited, code=exited, status=218/CAPABILITIES
```

The binary and the config are fine; only the sandbox is the problem. `ProtectKernelModules=`
and `ProtectClock=` are the two directives that cannot degrade: they make systemd drop
capabilities from the bounding set, which needs `CAP_SETPCAP` in the manager itself.
The shipped unit therefore leaves them commented out under
`# --- Optional hardening` and starts as-is on both kinds of host. If you enabled them
(or an older copy of the unit predates this split), comment the offending directives out
of `~/.config/systemd/user/slotgate.service` and run
`systemctl --user daemon-reload && systemctl --user restart slotgate.service`. The
`ProtectHostname=` line above is only a notice that the UTS namespace step was skipped,
not the cause.

## Point OpenCode at slotgate

Configure the provider in `~/.config/opencode/opencode.json`. Only the provider
settings change; slotgate speaks the same OpenAI-compatible HTTP as the provider.

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "provider": {
    "electronhub": {
      "npm": "@ai-sdk/openai-compatible",
      "name": "Electron Hub via slotgate",
      "options": {
        "baseURL": "http://127.0.0.1:8790/v1",
        // A file reference, never the key inline: slotgate forwards the
        // Authorization header verbatim, so the key stays yours and in one place.
        "apiKey": "{file:~/.config/opencode/.ehub-key}",
        // Required: headers arrive only after a queued request is admitted, and
        // the OpenCode default of 5 minutes aborts such a request. chunkTimeout
        // covers a long SSE stream that stays quiet between chunks.
        "headerTimeout": 900000,
        "chunkTimeout": 900000
      }
    }
  }
}
```

`headerTimeout` is the trap: OpenCode waits five minutes for response headers by
default (`opencode.ai/docs/providers#timeouts`) and then retries, so a request that
legitimately queued in slotgate behind a saturated budget looks hung and is aborted,
which defeats the queue. 900000 ms (15 minutes) matches the default
`hold_warn_ms`; also raise `chunkTimeout`, which aborts a stream that stays quiet
between chunks.

900 s is also what covers the internal retries: the client's patience has to outlast
the queue wait **plus** the absorb window ([The absorb window](#the-absorb-window)),
and the default window is at most five minutes, which leaves ten minutes of queue wait.
If `retry.max_total_ms` is raised for a longer outage, raise `headerTimeout` above the
sum of the two. A retry waiting for re-admission is not bounded by the window at all,
only by `headerTimeout`, so a budget squeezed against the client's timeout shows up as
a client-side abort rather than as slotgate's own answer.

Do not route a non-DevPass provider through slotgate. A local server such as
`llamacpp` (`127.0.0.1:9931`) has its own concurrency model and no provider slot
budget, so pointing it at `127.0.0.1:8790/v1` would have slotgate spend and hold slots
for requests that never touch the provider, throttling requests for no reason. Leave
those providers on their own `baseURL`.

### Optional request-kind priority

slotgate reads one optional request header, `x-slotgate-kind` (RESEARCH.md section
5.6). It is a hint for admission order only; it never changes the budget, the weights
or the response.

| value        | priority   |
| ------------ | ---------- |
| `primary`    | foreground |
| `generate`   | foreground |
| `title`      | background |
| `compaction` | background |
| absent       | foreground |
| unknown      | foreground |

Foreground requests queue exactly as before: FIFO with out-of-order admission into
the free remainder and the starvation guard. Background requests are admitted only
when no foreground request is waiting, so title generation and compaction cannot
delay an agent turn.

The starvation guard is what bounds a background wait, and it only promotes the head
of the queue:

- a background request that is the head of the queue and has waited
  `admission.starvation_ms` (default 30 s) is admitted as soon as its weight fits;
- a background request queued behind foreground requests keeps waiting while any
  foreground request is queued, even past `starvation_ms` and even when its weight
  would fit the free remainder. Its wait is bounded only by those foreground requests
  clearing, which is the same shape as the guard's existing limit: an overdue head
  that does not fit also holds everything behind it.

An absent or unknown value behaves as `primary`, and the header is forwarded
upstream unchanged like every other non-hop-by-hop header. OpenCode does not send it
today, so nothing changes for a client that ignores this section. Mixed traffic can
therefore leave capacity idle where a background request would have fitted and a
foreground request ahead of it did not; that is the intended foreground-first order.

### Serialised subagents are intended

OpenCode holds a slot only for the duration of one model HTTP response; tool calls,
including spawning subagents, run after that response completes. A queued request
therefore cannot deadlock against a pending child request. The worst case is a
serialised chain: when slots are scarce, a parent that spawns two subagents runs them
one after the other (RESEARCH.md section 6). That is expected behaviour of a shared
budget, not a bug, and slotgate deliberately does not pre-allocate slots to subagents.

Internal retries and the hold watchdog shipped together with the slot budget (the
retry behaviour is described under [Retries](#retries)). A provider 429 that is the
capacity rejection never reaches OpenCode: it is absorbed and retried, and the client
only sees an error once the attempt count or the [absorb
window](#the-absorb-window) is spent, or the request can no longer be retried — and
that answer carries a `Retry-After` hint so OpenCode's own retry waits the
provider-driven interval instead of pausing the session on an immediate one.
`hold_warn_ms` warns about a slot held far longer than an ordinary stream but never
releases capacity itself. See the notes in
[slotgate.example.yaml](slotgate.example.yaml).

## Tests

```sh
go test ./...
```

`go test -race ./...` must pass (AGENTS.md); race reports block a change.

### Acceptance suite

The eight acceptance criteria of RESEARCH.md section 9, plus the two of issue #32, are
executable as an end-to-end suite behind the `e2e` build tag:

```sh
go test -tags e2e ./...
```

The tests live next to the command (`cmd/slotgate/e2e_*_test.go`) and drive the binary's
own handler wiring: a YAML file loaded through `config.Load`, the resolved weight table,
the process-wide pool, the start bucket, the weigher, the retry layer and the streaming
proxy, assembled by `newHandlerWithTransport` exactly as the process assembles them, with
`internal/upstreamtest` as the provider, so no request reaches `api.electronhub.ai`. Each
criterion is one named test, and the suite's package comment maps them to their names.

The criteria stated as elapsed time run inside a `testing/synctest` bubble, so "20
requests in ten rounds" and "a request that waits ten minutes" are measured exactly and
cost milliseconds. The one criterion stated as a real-world deadline — a client
disconnect releasing its slot within a second — runs on the real clock against a loopback
front, because a fake clock cannot prove it.

