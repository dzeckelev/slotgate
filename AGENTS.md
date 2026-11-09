# AGENTS.md

Repository instructions for humans and coding agents working on slotgate.

## Required reading

Read both before changing code:

1. [docs/go-style.md](docs/go-style.md) — prescriptive Go style rules for this repo,
   with a mandatory `testing/synctest` policy for time-dependent tests.
2. [RESEARCH.md](RESEARCH.md) — why slotgate exists, the provider's concurrency
   behaviour, and the design intent. Section 10 (Non-goals) is binding.

## Non-negotiables

- **Never log, store or read secrets.** slotgate forwards the client's
  `Authorization` header verbatim (RESEARCH.md sections 4 and 7). Do not log header
  values, request bodies, or API keys, and do not add any code that reads them.
  Config contains no secrets.
- **No multi-tenant, multi-user or key-pooling features, no model routing, no web UI,
  no Kubernetes/Helm packaging.** RESEARCH.md section 10 is binding: slotgate is a
  single-user local queue. Pooling provider keys violates the provider's ToS.
- **`go test -race ./...` must pass.** Race reports block a change; fix the race, do
  not suppress it.
- `gofmt` and `go vet ./...` must be clean before a change is considered done.

## Standard checks

```sh
gofmt -l .
go vet ./...
go build ./...
go test -race -count=1 ./...
```