# slotgate

Local weighted-concurrency gate in front of an OpenAI-compatible provider
(`https://api.electronhub.ai/v1`). See [RESEARCH.md](RESEARCH.md) for the design.

Contributors: read [AGENTS.md](AGENTS.md) and the repository conventions in
[docs/go-style.md](docs/go-style.md) before changing code.

Status: **scaffold only.** The listener, config loader, graceful shutdown, the
pass-through streaming proxy, the request-start token bucket (`internal/limiter`) and
the process-wide weighted slot budget (`limiter.Pool`) with its `/slots` report exist,
including out-of-order admission, the starvation guard and model-weight extraction from
the request body; retries do not yet.

## Build and run

```sh
go build ./...
go run ./cmd/slotgate --config slotgate.example.yaml
curl -s http://127.0.0.1:8790/healthz   # ok
```

The proxy forwards `/v1/*` to the configured upstream unchanged: method, path, query
string, headers (minus hop-by-hop ones) and body, with SSE responses flushed as they
arrive instead of buffered. Admission holds the model's weight from the resolved
table until the response stream ends. `/healthz` answers `ok` locally, and `GET /slots`
reports the weighted budget (`capacity`, `in_use`, `queued`, `oldest_queued_ms`)
without consuming a slot.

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
of the queue's wait as `oldest_queued_ms`.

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
