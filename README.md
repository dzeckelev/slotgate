# slotgate

Local weighted-concurrency gate in front of an OpenAI-compatible provider
(`https://api.electronhub.ai/v1`). See [RESEARCH.md](RESEARCH.md) for the design.

Contributors: read [AGENTS.md](AGENTS.md) and the repository conventions in
[docs/go-style.md](docs/go-style.md) before changing code.

Status: **scaffold only.** The listener, config loader, graceful shutdown, the
pass-through streaming proxy, the request-start token bucket (`internal/limiter`), the
process-wide weighted slot budget (`limiter.Pool`) with out-of-order admission and the
starvation guard, model-weight extraction from the request body, and the `/healthz` +
`/slots` observability surface exist; retries do not yet.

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
{"capacity":10,"in_use":10,"queued":2,"oldest_wait_ms":1200,"models":{"glm-5.3:dev":2},"provider_slots_in_use":0,"absorbed_429s":0}
```

`capacity`, `in_use`, `queued` and `oldest_wait_ms` describe the local budget (weights
are scaled by 2, so `capacity` is 10 for a 5-slot plan); `models` counts the admitted
requests in flight per model; `provider_slots_in_use` is the last `slots_in_use` a
provider 429 body reported and `absorbed_429s` the number of provider rejections retried
internally (both 0 until retry calibration lands). `/healthz` and `/slots` are never
admitted.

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
its stack at `ERROR`). The one exception is a request whose `Expect: 100-continue` offer
was already answered: that response has no final status yet, so the connection is
aborted instead of appending a status net/http would drop. Nothing holds a slot after
its request ends, so `/slots` is back to its expected value within a second of a
disconnect.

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

## Tests

```sh
go test ./...
```
