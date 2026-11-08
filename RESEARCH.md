# slotgate — research and design brief

Status: research findings + design intent. Written before any implementation.
Audience: the architect/implementer starting work in this repository.

## 1. Problem

The user's models are served by a provider (Electron Hub, `api.electronhub.ai`) that
enforces a **global concurrency budget measured in "slots"**. Requests are not equal:
each model consumes a model-specific weight. When the sum of in-flight weights exceeds
the capacity, the provider **rejects** the new request immediately with HTTP 429 instead
of queueing it. The user wants requests to wait locally instead of being rejected, and to
keep the budget fully utilised (no idle slots, no over-subscription).

The client is OpenCode, which fans out several concurrent model calls per session
(agent loop + title generation + compaction + subagent sessions). All of them share the
same provider key and therefore the same 5-slot budget.

## 2. Provider facts (verified against the live API, not only docs)

### 2.1 Capacity and weights

Documented at `docs.electronhub.ai/billing/coding-plan` and
`docs.electronhub.ai/getting-started/rate-limits`:

- DevPass ("Coding Plan") keys (`ek-dev-` prefix) have **5 concurrency slots** on Turbo,
  2 on Lite. The user is on Turbo (observed `"limit":5`).
- "A request holds its slots until it finishes."
- Heavy-series models hold **2** slots per request; Flash and Standard hold 1.
- Separately there is a **request-start limit**: 20 requests/minute with burst 8 on
  Turbo (8/min, burst 4 on Lite), reported via `X-RateLimit-Limit`,
  `X-RateLimit-Remaining`, `X-RateLimit-Reset`.
- The plan is for one interactive human; pooling keys or building a multi-user
  production gateway violates the ToS. slotgate is a single-user local queue and must
  stay that way (do not add multi-tenant auth, do not deploy it as a shared service).

Weights the user reported for their DevPass models
(`:.dev` variants). The provider's 429 body only documents the binary
"heavy = 2, otherwise 1" split, so the sub-1 and other values are the user's
reading of the plan and must be treated as **configurable**, not hardcoded:

| model                      | weight |
| -------------------------- | ------ |
| `glm-5.3:dev`              | 2.0    |
| `deepseek-v4.1-flash:dev`  | 1.0    |
| `minimax-m2.7:dev`         | 1.0    |
| `qwen3.8-27b:dev`          | 1.0    |
| `mimo-v2.6-flash:dev`      | 0.5    |
| `glm-5.3-flash:dev`        | 0.5    |

Note the provider measures a request against `slots_in_use` (integer) and rejects when
`slots_in_use + slots_requested > limit`; in practice its accounting behaved as
"ceil(weight)" for the heavy model. See 2.3 for why the local model should use an
integer-scaled semaphore rather than trusting the exact float weights.

### 2.2 Rejection shape (observed)

Request to `glm-5.3:dev` while 4 slots were in use:

```
HTTP 429
{"error":{
  "message":"Concurrency limit exceeded: your plan currently allows 5 concurrent slot(s)
             (service mode: interactive). Requests to glm-5.3:dev use 2 slots.
             Wait for an in-flight request to finish and retry.",
  "type":"rate_limit_exceeded",
  "code":"concurrency_limit_exceeded",
  "limit":5,
  "slots_requested":2,
  "slots_in_use":4,
  "service_mode":"interactive",
  "limit_hits":2
}}
```

`limit`, `slots_requested`, `slots_in_use` are machine-readable and can be used to
re-calibrate the local weight table.

Response headers on success include:

```
x-ratelimit-limit: 20          # request-starts per minute
x-ratelimit-remaining: 6
x-ratelimit-reset: <unix ts>
x-ratelimit-daily-limit: 60000000
x-ratelimit-daily-remaining: 58770930
x-electronhub-queue: priority
x-electronhub-service-mode: interactive
```

### 2.3 The counters drift — this is a design constraint, not an edge case

Two observations from live probing:

1. 12 simultaneous `glm-5.3:dev` requests: exactly one returned 200, eleven returned 429
   with `slots_in_use: 4`. Correct limiting would have admitted two (2+2 = 4 ≤ 5).
   The provider's ledger appeared to already hold 4 slots while nothing was in flight.
2. After 20 s of idle, 6 simultaneous `glm-5.3-flash:dev` (weight 0.5–1) requests:
   three 429 with `slots_in_use: 5`, one 200, two 500. Again phantom occupancy.
3. 20 simultaneous `glm-5.3-flash:dev`: seventeen 429, one 200, two HTTP 500.
   The provider also returns 500s under burst pressure — retries must cover 500 and 502/503,
   not only 429.

Consequences for the design:

- The local semaphore is the source of truth. Provider rejections are treated as
  calibration signals, never as the primary limiter.
- Effective capacity should be **slightly below** the documented limit
  (default 5, tune down to 4) because the provider's ledger can be ahead of reality.
- The provider can also be *behind* reality (its own long-lived streams, keep-alives,
  or other machines on the same key). Therefore: internal retry with backoff and jitter
  on 429 must exist, and it must not be surfaced to OpenCode.

## 3. Why not an off-the-shelf proxy

| Option                          | Why it does not fit |
| ------------------------------- | ------------------- |
| LiteLLM router / proxy          | Has `max_parallel_requests` per deployment and rpm/tpm limits, but no **shared weighted** concurrency pool across different model names. A single model group per model does not give one global budget. Emulating weights by registering N copies overshoots (37 fake "slots" for this weight set) and still produces 429s. |
| nginx `limit_conn`              | Counts connections, not weights; no dynamic per-request cost. |
| Envoy / llm-d flow control      | Global concurrency and queuing exist, but the per-request weight is not a first-class knob and the operational cost is far higher than the problem. |
| OpenCode plugin hook alone      | `ctx.session.hook("model.request")` can add headers but has no await-acquire semantics over a shared budget across processes/sessions, and it cannot hold the slot for the whole streamed body. |
| OpenCode provider retry         | Retries are per request with no shared budget; parallel sessions produce a retry storm that makes the 429s worse. |

The problem is a ~200-line weighted semaphore in front of a streamed HTTP proxy.

## 4. Architecture

```
OpenCode (TUI / Desktop / multiple sessions / subagents)
        |
        |  OpenAI-compatible HTTP, streamed SSE, Authorization passthrough
        v
slotgate  http://127.0.0.1:8790/v1
        |  weighted semaphore (global, process-wide)
        |  request-start token bucket
        |  retry on 429/5xx
        v
https://api.electronhub.ai/v1
```

Single local process, single global budget. No API key handling: slotgate forwards the
incoming `Authorization` header verbatim, so the user's existing key file / env plumbing
in OpenCode continues to work and slotgate never stores a secret.

Must be a pass-through proxy, not a model gateway:

- proxy `/v1/*` generically (`/v1/chat/completions`, `/v1/messages`, `/v1/responses`,
  and `/v1/models` should bypass the semaphore entirely);
- forward query strings and all headers except hop-by-hop ones;
- stream responses byte-for-byte (SSE must not be buffered or re-encoded);
- unknown JSON body shapes: if the request body has no `model`, treat it as weight 0 and
  do not queue (cheap safety valve).

## 5. Limiter design

### 5.1 Weighted semaphore

- Scale weights by 2 to keep them integral: capacity `5 * 2 = 10`,
  `glm-5.3:dev = 4`, `deepseek/minimax/qwen = 2`, `mimo/glm-5.3-flash = 1`.
- Unknown model → default weight (default 2, i.e. 1 slot; configurable).
- Implement with `golang.org/x/sync/semaphore` (`Acquire(ctx, n)`) or an equivalent
  fairness-aware queue. Do **not** write a naive "poll until free" loop.
- Acquire **before** dialling upstream, release **after the response body is fully
  consumed or closed** — not when headers arrive. SSE responses stay open for minutes;
  releasing on headers would under-count and immediately reintroduce 429s.

### 5.2 Cancellation and leaks

- The acquire context must be derived from the client request context, so a client
  disconnect releases the slot.
- The upstream request gets its own context that is cancelled when the client goes away
  (`http.Request.WithContext`), so the provider sees the cancellation and frees the slot
  on their side too.
- `defer` release on every path, and a watchdog log line when a request holds a slot
  longer than a configurable threshold (default 15 min).

### 5.3 Admission order (utilisation)

Strict FIFO wastes the budget: a 4-slot request at the head blocks two 2-slot requests
that would otherwise fit. Requirements:

- keep a FIFO queue, but admit out of order when a later request fits the free remainder;
- with starvation protection: if the head has waited longer than a threshold
  (default 30 s), it wins as soon as its full weight is free;
- log `waited_ms` per request.

### 5.4 Request-start rate limit

Concurrency alone is not enough: admitting 5 requests in the same millisecond can exceed
the 20/min burst-8 start budget. Add a token bucket (default 20/min, burst 8), fed from
the actual weights table in config, and refresh from `X-RateLimit-*` headers when present.
Waiting for a token must not hold a concurrency slot.

Two limits, in order: `startToken` → `slotAcquire`. Both are blocking; no 429 is ever
returned to the client by slotgate.

### 5.5 Response handling

- On 200: proxy the stream, release on EOF.
- On 429 with `concurrency_limit_exceeded`: release the slot, parse `slots_in_use` /
  `slots_requested` / `limit`, log a calibration warning if the local view disagrees, and
  retry internally (default 3 attempts, exponential backoff with jitter, honour
  `Retry-After` if present). Do not forward the 429 unless attempts are exhausted.
- On 500/502/503/504: same internal retry path (observed 500s under burst).
- On 400/402/403/404: forward as-is, no retry.
- If the body has already started streaming to the client, it cannot be retried — log it
  and release.

### 5.6 Priority (optional, low cost)

OpenCode can add a header via `ctx.session.hook("model.request")` (for example
`x-slotgate-kind: primary | title | compaction | generate`). slotgate may then give
background kinds lower priority than `primary`. This is nice-to-have: the header
does not exist today and the proxy must work without it.

## 6. OpenCode integration

Change provider settings (no other OpenCode change needed):

```jsonc
"electronhub": {
  "package": "@opencode/ai/providers/openai-compatible",
  "settings": {
    "baseURL": "http://127.0.0.1:8790/v1",
    "apiKey": "{file:~/.config/opencode/.ehub-key}",
    // Both are mandatory. The default header timeout is 5 minutes and will abort
    // requests that are legitimately waiting in the slotgate queue.
    "headerTimeout": 900000,
    "chunkTimeout": 900000
  }
}
```

Why `headerTimeout` matters: OpenCode waits up to five minutes for response headers by
default (`opencode.ai/docs/providers#timeouts`), then retries up to three times. A queued
request looks like a hung request and gets aborted, killing the point of the queue.

Also relevant to the queue design: OpenCode holds a slot only for the duration of one
model HTTP response. Tool calls (including spawning subagents) happen after that response
completes, so a queued request cannot deadlock against a pending child request. Worst case
is a serialised chain: a parent agent that spawns two subagents will run them one after
the other when slots are scarce. That is acceptable and should be documented as expected
behaviour, not fixed with slot pre-allocation.

Local non-DevPass providers (for example `llamacpp` on `127.0.0.1:9931`) must NOT be
routed through slotgate.

## 7. Configuration

Config file plus env overrides. Suggested shape:

```yaml
listen: 127.0.0.1:8790
upstream: https://api.electronhub.ai/v1
capacity: 5                 # slots; lower to 4 if provider ledger drifts upward
weights:
  glm-5.3:dev: 2
  deepseek-v4.1-flash:dev: 1
  minimax-m2.7:dev: 1
  qwen3.8-27b:dev: 1
  mimo-v2.6-flash:dev: 0.5
  glm-5.3-flash:dev: 0.5
default_weight: 1
starts: { per_minute: 20, burst: 8 }
retry: { attempts: 3, base_delay_ms: 800, max_delay_ms: 15000 }
admission: { starvation_ms: 30000 }
hold_warn_ms: 900000
log: { format: text, level: info }
```

Env overrides: `SLOTGATE_LISTEN`, `SLOTGATE_UPSTREAM`, `SLOTGATE_CAPACITY`, `SLOTGATE_CONFIG`.

Do not read or log `Authorization` values.

## 8. Observability

- `GET /healthz` — process liveness, no state.
- `GET /slots` — JSON: `capacity`, `in_use`, `queued`, `oldest_wait_ms`, per-model
  in-flight counts, last provider `slots_in_use` seen, total 429s absorbed.
- Structured logs per request: `model`, `weight`, `waited_ms`, `status`, `upstream_ms`,
  `attempts`, `bytes`. Log line on calibration mismatch.

This is what makes the thing debuggable when the provider's ledger drifts; treat it as a
feature, not a debugging leftover.

## 9. Acceptance criteria

1. 20 concurrent `glm-5.3:dev` requests → **zero** 429 returned to the client; exactly
   two in flight at a time; total wall time ≈ 10× a single request.
2. Mixed load, e.g. 6 × `glm-5.3:dev` (2) + 10 × `mimo-v2.6-flash:dev` (0.5) →
   no 429, `in_use` never exceeds capacity, small requests are not starved behind heavies.
3. SSE streaming is byte-identical to a direct call apart from not being rejected;
   time-to-first-token of an admitted request is unchanged vs. direct.
4. Client disconnect mid-stream → slot released within 1 s (`/slots` back to expected
   value), upstream cancelled.
5. Two OpenCode sessions in parallel behave like one budget.
6. `/v1/models` is not rate limited and returns quickly while slots are saturated.
7. A request that waits 10 minutes still succeeds (no `headerTimeout` abort) once
   OpenCode is configured per section 6.
8. Provider 429 injected by a test double is absorbed by retry and never reaches the
   client; retries respect `Retry-After`.

## 10. Non-goals

- Multi-user or multi-key pooling (ToS violation).
- Model routing / fallback to a different model.
- Token accounting, cost tracking, caching.
- Rewriting request or response bodies.
- Kubernetes/Helm packaging, web UI.

## 11. Implementation sketch

- Language: Go (single static binary, `net/http/httputil.ReverseProxy` with a custom
  `Director`/`Rewrite`, `golang.org/x/sync/semaphore`). The user's machine has Go 1.27.3.
- Target size: ~200–400 LOC plus tests; no external services.
- Tests: table-driven weight/parse tests; an `httptest` upstream double that enforces the
  slot rule and can inject 429/500 and slow SSE bodies; concurrency tests asserting max
  concurrent weight observed on the double; cancellation test; admission-order test.
- Deployment: systemd `--user` unit `slotgate.service`, `Restart=on-failure`, bound to
  `127.0.0.1` only.
