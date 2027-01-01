# Prism Gateway

[![CI](https://github.com/mueezahmed455/prism-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/mueezahmed455/prism-gateway/actions/workflows/ci.yml)

Low-overhead multi-provider LLM inference gateway and live HTTP/1.1 + SSE reverse proxy in pure Rust (`std` only — zero external dependencies).

## Core Mechanics (ADR-002)
- **Live HTTP/1.1 + SSE reverse proxy** (`src/server.rs`): multi-threaded `TcpListener` proxy serving `GET /health` and `POST /v1/chat/completions`, propagating W3C `traceparent` headers and streaming upstream SSE chunks without buffering full completions.
- **Zero-copy SSE framing** (`SseFramer`): yields borrowed `data:` payloads across arbitrary TCP chunk splits; supports `LF` and `CRLF` delimiters and `[DONE]`.
- **Sliding-window TPM token budgets** (`TokenBudget`): atomic pre-flight reservations (`429 Too Many Requests` + `Retry-After` on overflow) with post-stream reconciliation so aborted/disconnected streams never leak reserved quota. Includes companion Redis script [`scripts/tpm_sliding_window.lua`](./scripts/tpm_sliding_window.lua).
- **Circuit-breaker router with strict pre-TTFT failover** (`CircuitRouter`):
  - Connection errors, `429`, or `5xx` **before** first token transparently fail over to the next healthy upstream over TCP.
  - Mid-stream disconnects **after** HTTP 200 SSE headers commit **never** splice a second model — they emit `event: error\ndata: {"error":"mid_stream_disconnect"}\n\n`, reconcile `input_tokens + partial_output_tokens`, and trip the breaker.
- **W3C `traceparent` + `gen_ai.*` spans** (`TraceContext`, `GenAiSpan`): strict validation and span tracking.

## Localhost SSE Benchmark (Apple M1 Pro, `--release`)
Measured over real `127.0.0.1` TCP sockets (`cargo run --release -- --bench`, 200 requests × 3 SSE chunks):
- **Throughput:** `2,958 req/s` (`67.61 ms` wall)
- **TTFT:** `p50 = 257 µs`, `p95 = 651 µs`, `p99 = 765 µs`
- **Total request latency:** `p50 = 268 µs`, `p95 = 722 µs`, `p99 = 869 µs`

## Run & Test
```bash
cargo clippy --all-targets -- -D warnings
cargo test
cargo run --release -- --bench
```

## Scope Note
Ships the pure-`std` synchronous TCP HTTP/1.1 + SSE reverse proxy, E2E localhost proxy tests, `--bench` harness, and companion Redis Lua script. Tokio/Axum async transport, TLS termination, live Redis cluster client, and OTLP collector export are future adapters.
