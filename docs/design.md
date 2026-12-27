# Request lifecycle

## Trust boundary

One deployment serves one configured model revision. The operator is responsible for matching weights and generation settings across backends. A tag alone cannot prove those properties.

The service accepts loopback IPs for listeners and upstream HTTP addresses. Its client ignores proxy environment variables and refuses redirects. It sends a typed JSON payload to the configured endpoint. Tenant tokens, cookies and arbitrary incoming headers stay at the gateway. Backends must be trusted because they receive prompts and their successful response bodies go to clients. The operator endpoint requires a separate credential.

The request object accepts `model`, `messages`, `max_tokens` (1–4096), optional `temperature` (0–2) and optional `stream`. Requests are limited to 64 KiB and 32 messages. A system message must be first and the last message must be from the user. Unknown fields are rejected. Go's JSON decoder accepts case-insensitive field names and later duplicate fields. Validation, cache lookup and forwarding use the same decoded structure.

## Admission

Both buckets start full and refill continuously to one minute of capacity. Each admitted request reserves one request credit plus the sum of UTF-8 content bytes, eight units per message and the requested output limit. Work units are an accounting convention. They do not predict provider billing or measure model tokens. Hits, joins, upstream failures and capacity rejections consume the same credits. A fallback takes another backend slot but no second tenant reservation. Concurrency slots return when the handler exits.

Fixed-point accounting matters at the boundary. A budget of 100 units per minute should fund 10 units after a five-second refill followed by a one-second refill. The original floating-point implementation rounded down. [The regression test](../internal/gateway/concurrency_test.go) checks this boundary and concurrent admission.

## Cache eligibility

Lookup and miss coalescing require all four conditions.

1. The caller sends a single `X-Relay-Cache: use` header.
2. The request has one user message, zero explicit temperature and no streaming.
3. The full message is on the operator's public, context-independent prompt list.
4. The configured LRU has positive capacity and a nonzero TTL.

The key combines tenant name, revision and canonical request bytes, including model and generation settings. A hit replays the original response, including its ID and usage fields. It consumes no new provider tokens. The bypass path skips both lookup and insertion. Storage requires a single stopped answer with nonempty content, no cookies, no restrictive cache directive and at most 64 KiB. Existing waiters share the result of an approved request even when its answer is unsuitable for later storage.

The shared operation has its own deadline. Cancelling one waiter detaches it. When the last waiter leaves, the flight is removed and cancelled. Completion checks object identity so an old operation cannot overwrite a new flight for the same key. Expired values cannot be served but may occupy memory until lookup or eviction. Prompts and answers exist in process memory. Never approve personalized or time-sensitive inputs.

## Scheduling and streams

The router compares occupied slots divided by configured slots. A rotating cursor resolves ties. When every backend is occupied or unavailable, callers get 503. There is no internal backlog queue.

After consecutive failures the circuit opens. After cooldown exactly one caller can probe. A failed probe reopens it. Requests from an older generation cannot reset a newer breaker. Client cancellation and non-retryable provider responses are neutral. Health checks are passive.

Transport errors, HTTP 429, 5xx and malformed upstream responses can trigger one attempt on another available endpoint after 3–12 ms of jitter within the original deadline. Other non-200 statuses yield 502 without a retry. A retry can duplicate computation if a provider completed work before losing the response.

After the first valid data frame, the gateway cannot change backends or replace the HTTP status. Interruption closes the stream without `[DONE]` and increments the interrupted counter. Callers must verify that marker. Only single-line JSON data events, comments and the terminal marker are supported. A stream has a 64 KiB line limit and an approximately 512 KiB read limit. Non-streaming replies have a 512 KiB limit.

## Operational contract

| Request or status | Meaning |
| --- | --- |
| `GET /healthz` | Process liveness. This does not indicate available model slots. |
| `GET /metrics` | Admin bearer only. JSON counters and backend state. The terminal dashboard polls once a second. |
| `POST /v1/chat/completions` | Tenant bearer only. Cache headers report `hit`, `miss`, `joined` or `bypass`. |
| 400 / 413 / 415 | Unsupported request, unreadable or oversized body, or wrong media type. |
| 401 / 404 / 405 | Authentication failed, unknown route or wrong method. |
| 429 | Tenant limit exhausted. Reduce parallelism or wait for refill. |
| 502 / 503 / 504 | Backend failure, unavailable capacity or deadline exceeded. |

Metrics exclude unauthenticated and malformed requests. Completed counts represent successful results before client acknowledgment. Snapshots can span concurrent updates. The gateway records no prompt text in metrics. It does not control inference-server logs. Protect the host before considering untrusted clients.
