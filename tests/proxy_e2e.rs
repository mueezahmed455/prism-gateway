use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use prism_gateway::TraceContext;
use prism_gateway::server::{PrismServer, ServerConfig, UpstreamTarget};

struct MockUpstream {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockUpstream {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(TcpStream, String) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock upstream");
        let addr = listener.local_addr().expect("local addr");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let handler = Arc::new(handler);

        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    continue;
                };
                let _ = stream.set_nodelay(true);
                let req = read_request_raw(&mut stream);
                let h = Arc::clone(&handler);
                thread::spawn(move || h(stream, req));
            }
        });

        Self {
            addr,
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for MockUpstream {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_request_raw(stream: &mut TcpStream) -> String {
    let mut buf = Vec::with_capacity(512);
    let mut tmp = [0u8; 512];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return String::from_utf8_lossy(&buf).into_owned(),
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]);
    let content_len = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let mut remaining = content_len.saturating_sub(buf.len() - header_end);
    while remaining > 0 {
        let to_read = remaining.min(tmp.len());
        match stream.read(&mut tmp[..to_read]) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                remaining -= n;
            }
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

fn send_http(addr: SocketAddr, raw: &str) -> (String, String) {
    let mut stream = TcpStream::connect(addr).expect("connect proxy");
    stream.set_nodelay(true).expect("nodelay");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    stream.write_all(raw.as_bytes()).expect("write request");
    stream.flush().expect("flush");

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).expect("read response");
    let text = String::from_utf8(resp).expect("utf-8 response");
    let (headers, body) = text
        .split_once("\r\n\r\n")
        .expect("valid http response separator");
    (headers.to_string(), body.to_string())
}

fn extract_header(raw_http: &str, name: &str) -> Option<String> {
    raw_http.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        if k.trim().eq_ignore_ascii_case(name) {
            Some(v.trim().to_string())
        } else {
            None
        }
    })
}

#[test]
fn e2e_streaming_sse_with_traceparent_and_health() {
    let seen_traceparent = Arc::new(Mutex::new(None::<String>));
    let seen_tenant = Arc::new(Mutex::new(None::<String>));
    let tp_capture = Arc::clone(&seen_traceparent);
    let tenant_capture = Arc::clone(&seen_tenant);

    let upstream = MockUpstream::start(move |mut stream, req| {
        *tp_capture.lock().unwrap() = extract_header(&req, "traceparent");
        *tenant_capture.lock().unwrap() = extract_header(&req, "x-tenant-id");
        let _ = stream.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
        );
        // Deliberately split an SSE frame across two TCP writes.
        let _ = stream.write_all(b"data: {\"delta\":\"hel");
        let _ = stream.flush();
        thread::sleep(Duration::from_millis(5));
        let _ = stream.write_all(b"lo\"}\n\ndata: {\"delta\":\" world\"}\n\ndata: [DONE]\n\n");
        let _ = stream.flush();
    });

    let config = ServerConfig::new(vec![UpstreamTarget {
        name: "primary".into(),
        model: "claude-sonnet".into(),
        addr: upstream.addr.to_string(),
        failure_threshold: 2,
        cooldown_ms: 10_000,
    }]);
    let server = PrismServer::bind("127.0.0.1:0", config)
        .expect("bind proxy")
        .start();

    let incoming_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let body = r#"{"model":"claude-sonnet","stream":true}"#;
    let req = format!(
        "POST /v1/chat/completions HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         x-tenant-id: acme\r\n\
         traceparent: {incoming_tp}\r\n\
         Connection: close\r\n\r\n\
         {body}",
        body.len()
    );

    let (headers, resp_body) = send_http(server.addr(), &req);
    assert!(headers.starts_with("HTTP/1.1 200 OK"), "{headers}");
    assert_eq!(
        extract_header(&headers, "content-type").as_deref(),
        Some("text/event-stream")
    );
    assert_eq!(
        extract_header(&headers, "x-prism-provider").as_deref(),
        Some("primary")
    );
    assert_eq!(
        extract_header(&headers, "x-prism-failed-over").as_deref(),
        Some("false")
    );
    assert_eq!(
        resp_body,
        "data: {\"delta\":\"hello\"}\n\ndata: {\"delta\":\" world\"}\n\ndata: [DONE]\n\n"
    );

    // Verify W3C traceparent propagated to upstream with same trace_id and new child span_id.
    let propagated_raw = seen_traceparent
        .lock()
        .unwrap()
        .clone()
        .expect("upstream received traceparent");
    let propagated = TraceContext::parse(&propagated_raw).expect("valid W3C traceparent");
    assert_eq!(propagated.trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_ne!(propagated.parent_id, "00f067aa0ba902b7");
    assert_eq!(seen_tenant.lock().unwrap().as_deref(), Some("acme"));

    // Verify GET /health reports JSON status and closed circuit breaker.
    let (h_headers, h_body) = send_http(
        server.addr(),
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(h_headers.starts_with("HTTP/1.1 200 OK"), "{h_headers}");
    assert!(h_body.contains(r#""status":"ok""#), "{h_body}");
    assert!(h_body.contains(r#""name":"primary""#), "{h_body}");
    assert!(h_body.contains(r#""state":"closed""#), "{h_body}");

    server.shutdown();
}

#[test]
fn e2e_pre_ttft_failover_on_503() {
    let primary_hits = Arc::new(AtomicUsize::new(0));
    let fallback_hits = Arc::new(AtomicUsize::new(0));
    let p_hits = Arc::clone(&primary_hits);
    let f_hits = Arc::clone(&fallback_hits);

    let upstream1 = MockUpstream::start(move |mut stream, _req| {
        p_hits.fetch_add(1, Ordering::SeqCst);
        let _ = stream.write_all(
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 19\r\nConnection: close\r\n\r\n{\"error\":\"busy_up\"}",
        );
        let _ = stream.flush();
    });

    let upstream2 = MockUpstream::start(move |mut stream, _req| {
        f_hits.fetch_add(1, Ordering::SeqCst);
        let _ = stream.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
              data: {\"delta\":\"from-fallback\"}\n\ndata: [DONE]\n\n",
        );
        let _ = stream.flush();
    });

    let config = ServerConfig::new(vec![
        UpstreamTarget {
            name: "primary".into(),
            model: "model-a".into(),
            addr: upstream1.addr.to_string(),
            failure_threshold: 1,
            cooldown_ms: 30_000,
        },
        UpstreamTarget {
            name: "fallback".into(),
            model: "model-b".into(),
            addr: upstream2.addr.to_string(),
            failure_threshold: 2,
            cooldown_ms: 30_000,
        },
    ]);
    let server = PrismServer::bind("127.0.0.1:0", config)
        .expect("bind proxy")
        .start();

    let body = r#"{"stream":true}"#;
    let req = format!(
        "POST /v1/chat/completions HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Length: {}\r\n\
         x-tenant-id: failover-tenant\r\n\
         Connection: close\r\n\r\n\
         {body}",
        body.len()
    );

    let (headers, resp_body) = send_http(server.addr(), &req);
    assert!(headers.starts_with("HTTP/1.1 200 OK"), "{headers}");
    assert_eq!(
        extract_header(&headers, "x-prism-provider").as_deref(),
        Some("fallback")
    );
    assert_eq!(
        extract_header(&headers, "x-prism-failed-over").as_deref(),
        Some("true")
    );
    assert_eq!(
        resp_body,
        "data: {\"delta\":\"from-fallback\"}\n\ndata: [DONE]\n\n"
    );
    assert_eq!(primary_hits.load(Ordering::SeqCst), 1);
    assert_eq!(fallback_hits.load(Ordering::SeqCst), 1);

    // Primary breaker tripped to open after 503; /health reflects it.
    let (_, h_body) = send_http(
        server.addr(),
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        h_body.contains(r#""name":"primary","model":"model-a""#)
            && h_body.contains(r#""state":"open""#),
        "{h_body}"
    );

    server.shutdown();
}

#[test]
fn e2e_mid_stream_drop_emits_terminal_error_and_never_splices_fallback() {
    let fallback_hits = Arc::new(AtomicUsize::new(0));
    let f_hits = Arc::clone(&fallback_hits);

    let upstream1 = MockUpstream::start(move |mut stream, _req| {
        let _ = stream.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
              data: {\"delta\":\"partial-chunk\"}\n\n",
        );
        let _ = stream.flush();
        // Drop TCP connection mid-stream without sending [DONE].
    });

    let upstream2 = MockUpstream::start(move |mut stream, _req| {
        f_hits.fetch_add(1, Ordering::SeqCst);
        let _ = stream.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
              data: {\"delta\":\"SHOULD-NOT-SPLICE\"}\n\ndata: [DONE]\n\n",
        );
        let _ = stream.flush();
    });

    let mut config = ServerConfig::new(vec![
        UpstreamTarget {
            name: "primary".into(),
            model: "model-a".into(),
            addr: upstream1.addr.to_string(),
            failure_threshold: 1,
            cooldown_ms: 30_000,
        },
        UpstreamTarget {
            name: "fallback".into(),
            model: "model-b".into(),
            addr: upstream2.addr.to_string(),
            failure_threshold: 2,
            cooldown_ms: 30_000,
        },
    ]);
    config.default_estimated_tokens = 500;
    config.budget_limit_tokens = 1_000;

    let server = PrismServer::bind("127.0.0.1:0", config)
        .expect("bind proxy")
        .start();

    let body = r#"{"messages":[{"role":"user","content":"tell me a story"}]}"#;
    let expected_input_tokens = (body.len() as u64 / 4).max(1);
    let req = format!(
        "POST /v1/chat/completions HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Length: {}\r\n\
         x-tenant-id: drop-tenant\r\n\
         Connection: close\r\n\r\n\
         {body}",
        body.len()
    );

    let (headers, resp_body) = send_http(server.addr(), &req);
    assert!(headers.starts_with("HTTP/1.1 200 OK"), "{headers}");
    assert_eq!(
        resp_body,
        "data: {\"delta\":\"partial-chunk\"}\n\n\
         event: error\ndata: {\"error\":\"mid_stream_disconnect\"}\n\n"
    );
    // ADR-002: upstream #2 was NEVER called post-TTFT.
    assert_eq!(fallback_hits.load(Ordering::SeqCst), 0);
    // Partial usage (input_tokens + 1 emitted chunk) reconciled instead of keeping 500 reserved.
    assert_eq!(
        server.used_tokens("drop-tenant"),
        expected_input_tokens + 1
    );

    server.shutdown();
}

#[test]
fn e2e_budget_exceeded_returns_429_with_retry_after() {
    let upstream_hits = Arc::new(AtomicUsize::new(0));
    let u_hits = Arc::clone(&upstream_hits);

    let upstream = MockUpstream::start(move |mut stream, _req| {
        u_hits.fetch_add(1, Ordering::SeqCst);
        let _ = stream.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
              data: {\"delta\":\"one\"}\n\ndata: {\"delta\":\"two\"}\n\ndata: [DONE]\n\n",
        );
        let _ = stream.flush();
    });

    let mut config = ServerConfig::new(vec![UpstreamTarget {
        name: "primary".into(),
        model: "model-a".into(),
        addr: upstream.addr.to_string(),
        failure_threshold: 2,
        cooldown_ms: 10_000,
    }]);
    config.budget_window_ms = 60_000;
    config.budget_limit_tokens = 30;
    config.default_estimated_tokens = 20;

    let server = PrismServer::bind("127.0.0.1:0", config)
        .expect("bind proxy")
        .start();

    // 48-byte body -> 12 input tokens + 2 output chunks = 14 reconciled tokens.
    let body = r#"{"messages":[{"role":"user","content":"12345"}]}"#;
    let req = format!(
        "POST /v1/chat/completions HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Length: {}\r\n\
         x-tenant-id: tight-tenant\r\n\
         Connection: close\r\n\r\n\
         {body}",
        body.len()
    );

    let (h1, _) = send_http(server.addr(), &req);
    assert!(h1.starts_with("HTTP/1.1 200 OK"), "{h1}");
    assert_eq!(upstream_hits.load(Ordering::SeqCst), 1);

    // Second request estimates 20 tokens; 14 + 20 = 34 > 30 -> 429 with Retry-After.
    let (h2, b2) = send_http(server.addr(), &req);
    assert!(h2.starts_with("HTTP/1.1 429 Too Many Requests"), "{h2}");
    let retry_after: u64 = extract_header(&h2, "retry-after")
        .expect("Retry-After header")
        .parse()
        .expect("numeric Retry-After");
    assert!(retry_after >= 1, "retry_after={retry_after}");
    assert!(b2.contains(r#""error":"budget_exceeded""#), "{b2}");
    assert_eq!(upstream_hits.load(Ordering::SeqCst), 1);

    server.shutdown();
}

#[test]
fn e2e_pre_ttft_failover_on_connection_refused() {
    // Bind and immediately drop a listener to get a guaranteed refused localhost port.
    let dead_addr = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        listener.local_addr().expect("local addr")
    };

    let upstream2 = MockUpstream::start(move |mut stream, _req| {
        let _ = stream.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
              data: {\"delta\":\"recovered-after-refused\"}\n\ndata: [DONE]\n\n",
        );
        let _ = stream.flush();
    });

    let config = ServerConfig::new(vec![
        UpstreamTarget {
            name: "dead-primary".into(),
            model: "model-a".into(),
            addr: dead_addr.to_string(),
            failure_threshold: 1,
            cooldown_ms: 30_000,
        },
        UpstreamTarget {
            name: "healthy-fallback".into(),
            model: "model-b".into(),
            addr: upstream2.addr.to_string(),
            failure_threshold: 2,
            cooldown_ms: 30_000,
        },
    ]);
    let server = PrismServer::bind("127.0.0.1:0", config)
        .expect("bind proxy")
        .start();

    let body = r#"{"stream":true}"#;
    let req = format!(
        "POST /v1/chat/completions HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Length: {}\r\n\
         x-tenant-id: conn-refused\r\n\
         Connection: close\r\n\r\n\
         {body}",
        body.len()
    );

    let (headers, resp_body) = send_http(server.addr(), &req);
    assert!(headers.starts_with("HTTP/1.1 200 OK"), "{headers}");
    assert_eq!(
        extract_header(&headers, "x-prism-provider").as_deref(),
        Some("healthy-fallback")
    );
    assert_eq!(
        extract_header(&headers, "x-prism-failed-over").as_deref(),
        Some("true")
    );
    assert_eq!(
        resp_body,
        "data: {\"delta\":\"recovered-after-refused\"}\n\ndata: [DONE]\n\n"
    );

    server.shutdown();
}
