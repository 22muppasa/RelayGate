# RelayGate

[![Verify](https://github.com/22muppasa/RelayGate/actions/workflows/check.yml/badge.svg)](https://github.com/22muppasa/RelayGate/actions/workflows/check.yml) · [Run the demo](#run-the-demo) · [Design decisions](docs/design.md) · [Benchmarks](benchmarks/README.md) · [Local model check](benchmarks/ollama.json)

A Go gateway for sharing local language models. It routes chat requests across bounded backends, collapses duplicate requests and streams responses over HTTP. The server and demo use only the Go standard library.

**What happens when a model starts answering and then dies?** Before the first valid event, RelayGate can try one other backend. Once output begins, it ends an interrupted stream without a success marker. A client never gets half an answer from one worker stitched to an answer from another.

## Run the demo

With Go 1.26 or later, run the following. The demo starts two temporary HTTP backends and a gateway on loopback, injects an outage, verifies the real call counts and shuts everything down. No keys or GPU required.

```sh
git clone https://github.com/22muppasa/RelayGate.git
cd RelayGate
go run ./cmd/demo
```

```text
RelayGate  /  two mock backends, one injected outage
STEP                      HTTP    CACHE     UPSTREAM CALLS
First backend fails        200    miss      2
Repeat in tenant A         200    hit       2
Same input in tenant B     200    miss      3
Stream in tenant A         200    bypass    4
PASS  /  one retry, no cross-tenant hit, complete stream
```

[Demo source](cmd/demo/main.go) · [HTTP tests](internal/gateway/gateway_test.go) · [Concurrency tests](internal/gateway/concurrency_test.go)

## Three experiments

| Question | Observed result |
| --- | --- |
| What happens when slots run out? | At 500 offered requests/s, 1,482 uncached requests completed and 1,018 got HTTP 503 in a five-second Linux trial with eight slots and 25 ms mock work. [Load tests and Windows failure case](benchmarks/README.md) |
| Can a similar question reuse an answer? | Reversing a unit conversion scored 0.987 cosine similarity. Four changed-intent examples passed a 0.95 cutoff. Only exact matches are eligible in the live gateway. [36 labeled probes](benchmarks/semantic.json) |
| Does it work with a real model? | A local Qwen2.5-Coder 14B run produced a miss, an exact hit and a completed uncached stream. Three requests reached the gateway and two reached Ollama. [Smoke test](scripts/smoke.py) |

![At 500 offered requests per second mock throughput plateaus around 295 with eight slots.](docs/capacity.svg)

The chart measures mock HTTP traffic. The separate real-model check verifies protocol behavior.

## Architecture

```mermaid
flowchart LR
  A[Local client] --> B[Authenticate and admit]
  B -->|eligible| C[Tenant-scoped cache]
  C -->|hit| A
  C -->|miss| D[Shared flight]
  D --> E[Slot and circuit selection]
  B -->|stream or bypass| E
  E --> F[Backend A]
  E --> G[Backend B]
```

- [Admission](internal/gateway/policy.go) takes request credit, a work reservation and a concurrency slot under one tenant lock.
- [Coalescing](internal/gateway/cache.go) ties upstream cancellation to the last remaining waiter. A disconnected first caller cannot strand followers.
- [Routing](internal/gateway/pool.go) chooses the lowest occupied fraction. A circuit generation prevents late success from closing a newly opened breaker.
- [HTTP handling](internal/gateway/upstream.go) enforces deadlines, response limits and the streaming retry boundary.

## Start a persistent local demo

Run `go run ./cmd/mock` in one terminal. In another terminal, start the gateway with temporary keys. The example uses a POSIX shell. Run from the repository root.

```sh
export RELAY_API_KEY="$(openssl rand -hex 24)"
export RELAY_ADMIN_KEY="$(openssl rand -hex 24)"
go run ./cmd/relaygate &
```

```sh
curl -i http://127.0.0.1:8090/v1/chat/completions \
  -H "Authorization: Bearer $RELAY_API_KEY" \
  -H 'Content-Type: application/json' -H 'X-Relay-Cache: use' \
  -d '{"model":"demo","temperature":0,"max_tokens":64,"messages":[{"role":"user","content":"What is a queue?"}]}'

go run ./cmd/relaygate -watch
```

Repeat the request within 60 seconds and inspect `X-Relay-Cache`. Add `"stream":true` and use `curl -N` for SSE. The fixtures return canned text. Run `go run ./cmd/mock -fail-every 1` to keep the first backend unavailable. Stop the foreground dashboard with Ctrl+C. Use `fg` and Ctrl+C to stop the background gateway.

## Connect a local model

Use the exact tag from `ollama list`. The Python 3.11+ smoke test reads the local model digest, creates temporary keys and starts a gateway on port 18090. It sends a fixed instruction and checks nonempty output, response equality and the SSE terminator. It does not pull models.

```sh
go build -o bin/relaygate ./cmd/relaygate
python scripts/smoke.py qwen2.5-coder:14b
```

On Windows build `bin/relaygate.exe` and pass `--binary bin/relaygate.exe`. For persistent use copy [config.json](config.json) to `config.local.json`, set the actual model and revision, use one backend at `http://127.0.0.1:11434/v1/chat/completions` and run `go run ./cmd/relaygate -config config.local.json` with both keys set. Set the deadline to cover model loading. Leave `public_prompts` empty for private workloads.

## Verification and limits

```sh
go vet ./...
go test ./...
go test -race -shuffle=on -count=3 -cover ./internal/gateway
go run ./cmd/bench -seconds 5
```

The race detector needs a supported platform and C toolchain. GitHub Actions runs it on Linux.

RelayGate is a single-process, loopback-only project. It implements a text-only subset of the chat completions protocol. Quotas and cache contents reset at restart. There is no distributed coordination, TLS termination or tool execution. [Read the operational contract](docs/design.md).
