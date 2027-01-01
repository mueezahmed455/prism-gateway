# Prism Gateway

Low-overhead multi-provider LLM inference gateway core in pure Rust (`std` only — zero external dependencies).

## Core Mechanics (ADR-002)
- **Zero-copy SSE framing** (`SseFramer`): yields borrowed `data:` payloads across arbitrary TCP chunk splits without buffering full completions; supports `LF` and `CRLF` delimiters and `[DONE]`.
- **Sliding-window TPM token budgets** (`TokenBudget`): atomic pre-flight reservations with post-stream reconciliation so aborted/disconnected streams never leak reserved quota. Includes companion Redis script [`scripts/tpm_sliding_window.lua`](./scripts/tpm_sliding_window.lua).
- **Circuit-breaker router with pre-TTFT failover** (`CircuitRouter`):
  - Failures **before** first token transparently fail over to the next healthy upstream.
  - Failures **after** first token **never** splice a second model — they return a structured terminal error, record partial token usage, and trip the breaker.
- **W3C `traceparent` + `gen_ai.*` spans** (`TraceContext`, `GenAiSpan`): strict validation and child span ID generation for OpenTelemetry export.

## Run & Test
```bash
cargo test
cargo run
```

## Scope Note
Ships the deterministic gateway core, companion Redis Lua script, and unit test suite. Axum/Tokio HTTP transport, live Redis/provider sockets, OTLP exporter, and k6 load tests are intentionally omitted until wired to a deployment environment.
