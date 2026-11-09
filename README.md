# slotgate

Local weighted-concurrency gate in front of an OpenAI-compatible provider
(`https://api.electronhub.ai/v1`). See [RESEARCH.md](RESEARCH.md) for the design.

Contributors: read [AGENTS.md](AGENTS.md) and the repository conventions in
[docs/go-style.md](docs/go-style.md) before changing code.

Status: **scaffold only.** The listener, config loader, graceful shutdown and the
request-start token bucket (`internal/limiter`) exist; proxying, weighted semaphore,
retries and `/slots` do not yet.

## Build and run

```sh
go build ./...
go run ./cmd/slotgate --config slotgate.example.yaml
curl -s http://127.0.0.1:8790/healthz   # ok
```

The placeholder handler answers `/healthz` with `ok` and every other path with
`501 Not Implemented`.

## Configuration

`--config PATH` selects a YAML file; otherwise `$SLOTGATE_CONFIG` is used.
**A missing config file is not an error**: slotgate falls back to the documented
defaults from RESEARCH.md section 7 (`127.0.0.1:8790`, capacity 5, the weight table,
20 starts/min with burst 8). Unreadable files, malformed YAML, unknown keys and
invalid values are fatal, so the process fails fast with a clear message.

See [slotgate.example.yaml](slotgate.example.yaml) for every supported key.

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
