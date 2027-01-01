use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::{BreakerState, GatewayError, SseFrame, SseFramer, TokenBudget, TraceContext, Upstream};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_BODY_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone)]
pub struct UpstreamTarget {
    pub name: String,
    pub model: String,
    pub addr: String,
    pub failure_threshold: u32,
    pub cooldown_ms: u64,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub upstreams: Vec<UpstreamTarget>,
    pub budget_window_ms: u64,
    pub budget_limit_tokens: u64,
    pub default_estimated_tokens: u64,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
}

impl ServerConfig {
    pub fn new(upstreams: Vec<UpstreamTarget>) -> Self {
        Self {
            upstreams,
            budget_window_ms: 60_000,
            budget_limit_tokens: 100_000,
            default_estimated_tokens: 256,
            connect_timeout: Duration::from_secs(2),
            read_timeout: Duration::from_secs(10),
        }
    }
}

struct LiveUpstream {
    breaker: Upstream,
    addr: String,
}

struct SharedState {
    budget: Mutex<TokenBudget>,
    upstreams: Mutex<Vec<LiveUpstream>>,
    config: ServerConfig,
    start: Instant,
    next_id: AtomicU64,
}

impl SharedState {
    fn now_ms(&self) -> u64 {
        // Offset by +1 so fresh entries never have timestamp 0 <= cutoff 0.
        self.start.elapsed().as_millis() as u64 + 1
    }

    fn next_span_id(&self) -> String {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        format!("{id:016x}")
    }

    fn generate_trace(&self) -> TraceContext {
        let hi = self.next_id.fetch_add(1, Ordering::Relaxed);
        let lo = self.start.elapsed().as_nanos() as u64 | 1;
        TraceContext {
            trace_id: format!("{hi:016x}{lo:016x}"),
            parent_id: format!("{hi:016x}"),
            trace_flags: 1,
        }
    }
}

/// Multi-threaded synchronous HTTP/1.1 + SSE reverse proxy on `std::net::TcpListener`.
// shortcut: thread-per-connection without TLS or keep-alive pooling; swap for async runtime when scaling past LAN/dev workloads.
pub struct PrismServer {
    listener: TcpListener,
    addr: SocketAddr,
    state: Arc<SharedState>,
}

pub struct ServerHandle {
    addr: SocketAddr,
    state: Arc<SharedState>,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
}

impl PrismServer {
    pub fn bind(addr: &str, config: ServerConfig) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        let local_addr = listener.local_addr()?;
        let upstreams = config
            .upstreams
            .iter()
            .map(|u| LiveUpstream {
                breaker: Upstream::new(&u.name, &u.model, u.failure_threshold, u.cooldown_ms),
                addr: u.addr.clone(),
            })
            .collect();
        let state = Arc::new(SharedState {
            budget: Mutex::new(TokenBudget::new(
                config.budget_window_ms,
                config.budget_limit_tokens,
            )),
            upstreams: Mutex::new(upstreams),
            config,
            start: Instant::now(),
            next_id: AtomicU64::new(1),
        });
        Ok(Self {
            listener,
            addr: local_addr,
            state,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn start(self) -> ServerHandle {
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_flag = Arc::clone(&shutdown);
        let state = Arc::clone(&self.state);
        let listener = self.listener;

        let accept_thread = thread::spawn(move || {
            for incoming in listener.incoming() {
                if shutdown_flag.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = incoming else {
                    continue;
                };
                let conn_state = Arc::clone(&state);
                thread::spawn(move || handle_connection(stream, &conn_state));
            }
        });

        ServerHandle {
            addr: self.addr,
            state: self.state,
            shutdown,
            accept_thread: Some(accept_thread),
        }
    }
}

impl ServerHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn used_tokens(&self, tenant: &str) -> u64 {
        let now = self.state.now_ms();
        let mut budget = self.state.budget.lock().expect("budget lock poisoned");
        budget.used(tenant, now)
    }

    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        if !self.shutdown.swap(true, Ordering::AcqRel) {
            let _ = TcpStream::connect(self.addr);
        }
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

struct HttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn handle_connection(mut client: TcpStream, state: &SharedState) {
    let _ = client.set_nodelay(true);
    let _ = client.set_read_timeout(Some(state.config.read_timeout));
    let _ = client.set_write_timeout(Some(state.config.read_timeout));

    let req = match read_http_request(&mut client) {
        Ok(r) => r,
        Err(msg) => {
            let _ = write_json_response(
                &mut client,
                400,
                "Bad Request",
                &[],
                &format!(r#"{{"error":"{}"}}"#, json_escape(&msg)),
            );
            return;
        }
    };

    let path = req.path.split('?').next().unwrap_or(&req.path);
    match (req.method.as_str(), path) {
        ("GET", "/health") => handle_health(&mut client, state),
        ("POST", "/v1/chat/completions") => handle_chat_completions(&mut client, &req, state),
        _ => {
            let _ = write_json_response(
                &mut client,
                404,
                "Not Found",
                &[],
                r#"{"error":"not_found"}"#,
            );
        }
    }
}

fn handle_health(client: &mut TcpStream, state: &SharedState) {
    let upstreams = state.upstreams.lock().expect("upstreams lock poisoned");
    let mut entries = String::new();
    for (i, u) in upstreams.iter().enumerate() {
        if i > 0 {
            entries.push(',');
        }
        let state_str = match u.breaker.state {
            BreakerState::Closed => "closed",
            BreakerState::Open { .. } => "open",
            BreakerState::HalfOpen => "half_open",
        };
        entries.push_str(&format!(
            r#"{{"name":"{}","model":"{}","addr":"{}","state":"{}","consecutive_failures":{}}}"#,
            json_escape(&u.breaker.name),
            json_escape(&u.breaker.model),
            json_escape(&u.addr),
            state_str,
            u.breaker.consecutive_failures,
        ));
    }
    drop(upstreams);
    let body = format!(r#"{{"status":"ok","upstreams":[{entries}]}}"#);
    let _ = write_json_response(client, 200, "OK", &[], &body);
}

fn handle_chat_completions(client: &mut TcpStream, req: &HttpRequest, state: &SharedState) {
    let tenant = req
        .headers
        .get("x-tenant-id")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or("default");

    let trace = match req.headers.get("traceparent") {
        Some(raw) => match TraceContext::parse(raw) {
            Ok(ctx) => ctx,
            Err(_) => {
                let _ = write_json_response(
                    client,
                    400,
                    "Bad Request",
                    &[],
                    r#"{"error":"invalid_traceparent"}"#,
                );
                return;
            }
        },
        None => state.generate_trace(),
    };

    let input_tokens = (req.body.len() as u64 / 4).max(1);
    let estimated_tokens = parse_json_u64(&req.body, "max_tokens")
        .map(|m| input_tokens.saturating_add(m))
        .unwrap_or(state.config.default_estimated_tokens);

    let now_ms = state.now_ms();
    let reservation = {
        let mut budget = state.budget.lock().expect("budget lock poisoned");
        match budget.reserve(tenant, estimated_tokens, now_ms) {
            Ok(r) => r,
            Err(GatewayError::BudgetExceeded {
                used,
                requested,
                limit,
                ..
            }) => {
                let retry_after_s = budget.retry_after_ms(tenant, now_ms).div_ceil(1000).max(1);
                let retry_hdr = retry_after_s.to_string();
                let body = format!(
                    r#"{{"error":"budget_exceeded","used":{used},"requested":{requested},"limit":{limit}}}"#
                );
                let _ = write_json_response(
                    client,
                    429,
                    "Too Many Requests",
                    &[("Retry-After", &retry_hdr)],
                    &body,
                );
                return;
            }
            Err(e) => {
                let _ = write_json_response(
                    client,
                    500,
                    "Internal Server Error",
                    &[],
                    &format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
                );
                return;
            }
        }
    };

    let upstream_count = state
        .upstreams
        .lock()
        .expect("upstreams lock poisoned")
        .len();
    let mut attempted = 0usize;

    for idx in 0..upstream_count {
        let target = {
            let now = state.now_ms();
            let mut upstreams = state.upstreams.lock().expect("upstreams lock poisoned");
            if !upstreams[idx].breaker.is_available(now) {
                None
            } else {
                Some((
                    upstreams[idx].breaker.name.clone(),
                    upstreams[idx].breaker.model.clone(),
                    upstreams[idx].addr.clone(),
                ))
            }
        };
        let Some((name, model, addr)) = target else {
            continue;
        };

        attempted += 1;
        let failed_over = attempted > 1;
        let span_id = state.next_span_id();
        let outgoing_traceparent = trace.format_with_span(&span_id);

        match proxy_attempt(
            client,
            &addr,
            &name,
            &model,
            failed_over,
            tenant,
            &outgoing_traceparent,
            &req.body,
            state.config.connect_timeout,
            state.config.read_timeout,
        ) {
            ProxyOutcome::Completed { output_tokens } => {
                state.upstreams.lock().expect("upstreams lock poisoned")[idx]
                    .breaker
                    .record_success();
                let mut budget = state.budget.lock().expect("budget lock poisoned");
                let _ = budget.reconcile(&reservation, input_tokens.saturating_add(output_tokens));
                return;
            }
            ProxyOutcome::ClientDisconnected { output_tokens } => {
                let mut budget = state.budget.lock().expect("budget lock poisoned");
                let _ = budget.reconcile(&reservation, input_tokens.saturating_add(output_tokens));
                return;
            }
            ProxyOutcome::FailedPreTtft => {
                let now = state.now_ms();
                state.upstreams.lock().expect("upstreams lock poisoned")[idx]
                    .breaker
                    .record_failure(now);
                continue;
            }
            ProxyOutcome::FailedMidStream { output_tokens } => {
                // ADR-002: never splice a second upstream once headers + first SSE chunk committed.
                let now = state.now_ms();
                state.upstreams.lock().expect("upstreams lock poisoned")[idx]
                    .breaker
                    .record_failure(now);
                let _ = client
                    .write_all(b"event: error\ndata: {\"error\":\"mid_stream_disconnect\"}\n\n");
                let _ = client.flush();
                let mut budget = state.budget.lock().expect("budget lock poisoned");
                let _ = budget.reconcile(&reservation, input_tokens.saturating_add(output_tokens));
                return;
            }
        }
    }

    let mut budget = state.budget.lock().expect("budget lock poisoned");
    let _ = budget.reconcile(&reservation, 0);
    drop(budget);
    let _ = write_json_response(
        client,
        503,
        "Service Unavailable",
        &[],
        r#"{"error":"no_healthy_upstream"}"#,
    );
}

enum ProxyOutcome {
    Completed { output_tokens: u64 },
    ClientDisconnected { output_tokens: u64 },
    FailedPreTtft,
    FailedMidStream { output_tokens: u64 },
}

#[allow(clippy::too_many_arguments)]
fn proxy_attempt(
    client: &mut TcpStream,
    addr: &str,
    provider: &str,
    model: &str,
    failed_over: bool,
    tenant: &str,
    traceparent: &str,
    body: &[u8],
    connect_timeout: Duration,
    read_timeout: Duration,
) -> ProxyOutcome {
    let Ok(mut addrs) = addr.to_socket_addrs() else {
        return ProxyOutcome::FailedPreTtft;
    };
    let Some(sock_addr) = addrs.next() else {
        return ProxyOutcome::FailedPreTtft;
    };
    let Ok(mut upstream) = TcpStream::connect_timeout(&sock_addr, connect_timeout) else {
        return ProxyOutcome::FailedPreTtft;
    };
    let _ = upstream.set_nodelay(true);
    let _ = upstream.set_read_timeout(Some(read_timeout));
    let _ = upstream.set_write_timeout(Some(read_timeout));

    let req_head = format!(
        "POST /v1/chat/completions HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Accept: text/event-stream\r\n\
         x-tenant-id: {tenant}\r\n\
         traceparent: {traceparent}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    if upstream.write_all(req_head.as_bytes()).is_err()
        || upstream.write_all(body).is_err()
        || upstream.flush().is_err()
    {
        return ProxyOutcome::FailedPreTtft;
    }

    let Ok(head) = read_http_response_head(&mut upstream) else {
        return ProxyOutcome::FailedPreTtft;
    };
    if head.status != 200 {
        return ProxyOutcome::FailedPreTtft;
    }

    let is_chunked = head
        .headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
    let leftover = head.leftover;

    let mut relay = StreamRelay {
        provider,
        model,
        failed_over,
        traceparent,
        is_chunked,
        framer: SseFramer::new(),
        chunked: ChunkedDecoder::new(),
        committed: false,
        saw_done: false,
        output_tokens: 0,
    };

    if !leftover.is_empty()
        && let Err(err) = relay.feed(&leftover, client)
    {
        return relay.map_failure(err);
    }

    let mut buf = [0u8; 4096];
    while !relay.saw_done {
        match upstream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if let Err(err) = relay.feed(&buf[..n], client) {
                    return relay.map_failure(err);
                }
            }
            Err(_) => return relay.map_failure(StreamFailure::Upstream),
        }
    }

    if relay.saw_done {
        ProxyOutcome::Completed {
            output_tokens: relay.output_tokens,
        }
    } else if relay.committed {
        ProxyOutcome::FailedMidStream {
            output_tokens: relay.output_tokens,
        }
    } else {
        ProxyOutcome::FailedPreTtft
    }
}

struct StreamRelay<'a> {
    provider: &'a str,
    model: &'a str,
    failed_over: bool,
    traceparent: &'a str,
    is_chunked: bool,
    framer: SseFramer,
    chunked: ChunkedDecoder,
    committed: bool,
    saw_done: bool,
    output_tokens: u64,
}

impl StreamRelay<'_> {
    fn feed(&mut self, raw: &[u8], client: &mut TcpStream) -> Result<(), StreamFailure> {
        let mut decoded = Vec::new();
        let payload_bytes = if self.is_chunked {
            self.chunked
                .decode(raw, &mut decoded)
                .map_err(|_| StreamFailure::Upstream)?;
            &decoded[..]
        } else {
            raw
        };
        if payload_bytes.is_empty() {
            return Ok(());
        }

        let mut client_write_err = false;
        let provider = self.provider;
        let model = self.model;
        let failed_over = self.failed_over;
        let traceparent = self.traceparent;
        let committed = &mut self.committed;
        let saw_done = &mut self.saw_done;
        let output_tokens = &mut self.output_tokens;

        let push_res = self.framer.push(payload_bytes, |frame| {
            if client_write_err || *saw_done {
                return;
            }
            if !*committed {
                let resp_head = format!(
                    "HTTP/1.1 200 OK\r\n\
                     Content-Type: text/event-stream\r\n\
                     Cache-Control: no-cache\r\n\
                     Connection: close\r\n\
                     x-prism-provider: {provider}\r\n\
                     x-prism-model: {model}\r\n\
                     x-prism-failed-over: {failed_over}\r\n\
                     traceparent: {traceparent}\r\n\r\n"
                );
                if client.write_all(resp_head.as_bytes()).is_err() {
                    client_write_err = true;
                    return;
                }
                *committed = true;
            }
            match frame {
                SseFrame::Data(data) => {
                    if client.write_all(b"data: ").is_err()
                        || client.write_all(data.as_bytes()).is_err()
                        || client.write_all(b"\n\n").is_err()
                        || client.flush().is_err()
                    {
                        client_write_err = true;
                        return;
                    }
                    *output_tokens += 1;
                }
                SseFrame::Done => {
                    if client.write_all(b"data: [DONE]\n\n").is_err() || client.flush().is_err() {
                        client_write_err = true;
                        return;
                    }
                    *saw_done = true;
                }
            }
        });

        if client_write_err {
            return Err(StreamFailure::Client);
        }
        if push_res.is_err() {
            return Err(StreamFailure::Upstream);
        }
        Ok(())
    }

    fn map_failure(&self, err: StreamFailure) -> ProxyOutcome {
        match err {
            StreamFailure::Client => ProxyOutcome::ClientDisconnected {
                output_tokens: self.output_tokens,
            },
            StreamFailure::Upstream => {
                if self.committed {
                    ProxyOutcome::FailedMidStream {
                        output_tokens: self.output_tokens,
                    }
                } else {
                    ProxyOutcome::FailedPreTtft
                }
            }
        }
    }
}

enum StreamFailure {
    Client,
    Upstream,
}

fn read_http_request(stream: &mut TcpStream) -> Result<HttpRequest, String> {
    let (head, mut body) = read_header_block(stream)?;
    let head_str = std::str::from_utf8(&head).map_err(|_| "invalid utf-8 headers".to_string())?;
    let mut lines = head_str.lines();
    let request_line = lines.next().ok_or_else(|| "empty request".to_string())?;
    let mut parts = request_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| "missing method".to_string())?
        .to_string();
    let path = parts
        .next()
        .ok_or_else(|| "missing path".to_string())?
        .to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let content_len = match headers.get("content-length") {
        Some(v) => v
            .parse::<usize>()
            .map_err(|_| "invalid content-length".to_string())?,
        None => 0,
    };
    if content_len > MAX_BODY_BYTES {
        return Err("body too large".to_string());
    }

    if body.len() > content_len {
        body.truncate(content_len);
    } else if body.len() < content_len {
        let missing = content_len - body.len();
        let start = body.len();
        body.resize(content_len, 0);
        stream
            .read_exact(&mut body[start..start + missing])
            .map_err(|_| "truncated body".to_string())?;
    }

    Ok(HttpRequest {
        method,
        path,
        headers,
        body,
    })
}

struct ResponseHead {
    status: u16,
    headers: HashMap<String, String>,
    leftover: Vec<u8>,
}

fn read_http_response_head(stream: &mut TcpStream) -> Result<ResponseHead, String> {
    let (head, leftover) = read_header_block(stream)?;
    let head_str = std::str::from_utf8(&head).map_err(|_| "invalid utf-8 response".to_string())?;
    let mut lines = head_str.lines();
    let status_line = lines.next().ok_or_else(|| "empty response".to_string())?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| "invalid status line".to_string())?;

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    Ok(ResponseHead {
        status,
        headers,
        leftover,
    })
}

fn read_header_block(stream: &mut TcpStream) -> Result<(Vec<u8>, Vec<u8>), String> {
    let mut buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    loop {
        if let Some((pos, delim_len)) = find_header_end(&buf) {
            let leftover = buf[pos + delim_len..].to_vec();
            buf.truncate(pos);
            return Ok((buf, leftover));
        }
        if buf.len() >= MAX_HEADER_BYTES {
            return Err("headers too large".to_string());
        }
        let n = stream
            .read(&mut tmp)
            .map_err(|_| "connection read failed".to_string())?;
        if n == 0 {
            return Err("unexpected eof".to_string());
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn find_header_end(buf: &[u8]) -> Option<(usize, usize)> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some((i, 2));
        }
        if i + 3 < buf.len()
            && buf[i] == b'\r'
            && buf[i + 1] == b'\n'
            && buf[i + 2] == b'\r'
            && buf[i + 3] == b'\n'
        {
            return Some((i, 4));
        }
        i += 1;
    }
    None
}

fn write_json_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &[(&str, &str)],
    body: &str,
) -> io::Result<()> {
    let mut resp = format!(
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        resp.push_str(&format!("{k}: {v}\r\n"));
    }
    resp.push_str("\r\n");
    resp.push_str(body);
    stream.write_all(resp.as_bytes())?;
    stream.flush()
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out
}

fn parse_json_u64(body: &[u8], key: &str) -> Option<u64> {
    let text = std::str::from_utf8(body).ok()?;
    let needle = format!("\"{key}\"");
    let pos = text.find(&needle)?;
    let rest = text[pos + needle.len()..].trim_start();
    let rest = rest.strip_prefix(':')?.trim_start();
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        None
    } else {
        digits.parse().ok()
    }
}

/// Minimal incremental HTTP/1.1 chunked transfer decoder.
struct ChunkedDecoder {
    buf: Vec<u8>,
    done: bool,
}

impl ChunkedDecoder {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            done: false,
        }
    }

    fn decode(&mut self, input: &[u8], out: &mut Vec<u8>) -> Result<(), ()> {
        if self.done {
            return Ok(());
        }
        self.buf.extend_from_slice(input);
        while let Some(crlf) = self.buf.windows(2).position(|w| w == b"\r\n") {
            let size_str = std::str::from_utf8(&self.buf[..crlf]).map_err(|_| ())?;
            let size_hex = size_str.split(';').next().unwrap_or("").trim();
            let size = usize::from_str_radix(size_hex, 16).map_err(|_| ())?;
            let data_start = crlf + 2;
            if size == 0 {
                self.done = true;
                self.buf.clear();
                break;
            }
            if self.buf.len() < data_start + size + 2 {
                break;
            }
            out.extend_from_slice(&self.buf[data_start..data_start + size]);
            self.buf.drain(..data_start + size + 2);
        }
        Ok(())
    }
}
