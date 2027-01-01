use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Instant;

use prism_gateway::server::{PrismServer, ServerConfig, UpstreamTarget};
use prism_gateway::{
    CircuitRouter, SseFrame, SseFramer, StreamAttempt, TokenBudget, TraceContext, Upstream,
};

fn main() {
    if std::env::args().any(|arg| arg == "--bench") {
        if let Err(err) = run_bench(200) {
            eprintln!("benchmark failed: {err}");
            std::process::exit(1);
        }
        return;
    }
    run_demo();
}

fn run_demo() {
    let trace = TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .expect("valid traceparent");
    let mut budget = TokenBudget::new(60_000, 10_000);
    let mut router = CircuitRouter::new(vec![
        Upstream::new("anthropic", "claude-sonnet", 1, 15_000),
        Upstream::new("vllm-local", "qwen3-8b", 2, 15_000),
    ]);

    let mut framer = SseFramer::new();
    let mut tokens = Vec::new();
    framer
        .push(b"data: hello\n\ndata: ", |f| {
            if let SseFrame::Data(d) = f {
                tokens.push(d.to_string());
            }
        })
        .unwrap();
    framer
        .push(b"world\n\ndata: [DONE]\n\n", |f| {
            if let SseFrame::Data(d) = f {
                tokens.push(d.to_string());
            }
        })
        .unwrap();

    let res = router
        .dispatch(&mut budget, "tenant-demo", 500, &trace, 1_000, |p| {
            if p == "anthropic" {
                StreamAttempt::FailedBeforeFirstToken {
                    reason: "rate_limited".into(),
                }
            } else {
                StreamAttempt::Completed {
                    chunks: tokens.clone(),
                    input_tokens: 42,
                    output_tokens: 18,
                    ttft_ms: 55,
                }
            }
        })
        .unwrap();

    println!(
        "provider={} model={} failed_over={} tokens_used={} chunks={:?} trace_id={}",
        res.provider,
        res.model,
        res.failed_over,
        budget.used("tenant-demo", 1_000),
        res.chunks,
        res.span.trace_id
    );
}

fn spawn_mock_sse_upstream() -> io::Result<(SocketAddr, Arc<AtomicBool>, thread::JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);

    let handle = thread::spawn(move || {
        let sse_response = concat!(
            "HTTP/1.1 200 OK\r\n",
            "Content-Type: text/event-stream\r\n",
            "Connection: close\r\n\r\n",
            "data: {\"delta\":\"hello\"}\n\n",
            "data: {\"delta\":\" \"}\n\n",
            "data: {\"delta\":\"world\"}\n\n",
            "data: [DONE]\n\n"
        );
        for incoming in listener.incoming() {
            if stop_flag.load(Ordering::Acquire) {
                break;
            }
            let Ok(mut stream) = incoming else {
                continue;
            };
            let _ = stream.set_nodelay(true);
            drain_http_request(&mut stream);
            let _ = stream.write_all(sse_response.as_bytes());
            let _ = stream.flush();
        }
    });

    Ok((addr, stop, handle))
}

fn drain_http_request(stream: &mut TcpStream) {
    let mut buf = Vec::with_capacity(512);
    let mut tmp = [0u8; 512];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    };
    let head = std::str::from_utf8(&buf[..header_end]).unwrap_or("");
    let content_len = head
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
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
            Ok(n) => remaining -= n,
        }
    }
}

fn run_bench(requests: usize) -> io::Result<()> {
    let (upstream_addr, stop_upstream, upstream_thread) = spawn_mock_sse_upstream()?;

    let mut config = ServerConfig::new(vec![UpstreamTarget {
        name: "mock-vllm".into(),
        model: "qwen3-8b".into(),
        addr: upstream_addr.to_string(),
        failure_threshold: 5,
        cooldown_ms: 10_000,
    }]);
    config.budget_limit_tokens = 10_000_000;

    let server = PrismServer::bind("127.0.0.1:0", config)?.start();
    let proxy_addr = server.addr();

    let body = r#"{"model":"qwen3-8b","stream":true,"messages":[{"role":"user","content":"ping"}]}"#;
    let raw_request = format!(
        "POST /v1/chat/completions HTTP/1.1\r\n\
         Host: {proxy_addr}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         x-tenant-id: bench-tenant\r\n\
         traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\r\n\
         Connection: close\r\n\r\n\
         {body}",
        body.len()
    );

    let mut ttft_us = Vec::with_capacity(requests);
    let mut total_us = Vec::with_capacity(requests);
    let wall_start = Instant::now();

    for _ in 0..requests {
        let t0 = Instant::now();
        let mut stream = TcpStream::connect(proxy_addr)?;
        stream.set_nodelay(true)?;
        stream.write_all(raw_request.as_bytes())?;
        stream.flush()?;

        let mut raw_buf = Vec::with_capacity(512);
        let mut tmp = [0u8; 1024];
        let mut headers_done = false;
        let mut framer = SseFramer::new();
        let mut first_token_us: Option<u64> = None;
        let mut saw_done = false;
        let mut chunks = 0usize;

        while !saw_done {
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                break;
            }
            if !headers_done {
                raw_buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = raw_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = std::str::from_utf8(&raw_buf[..pos]).unwrap_or("");
                    if !head.starts_with("HTTP/1.1 200") {
                        return Err(io::Error::other(format!(
                            "unexpected proxy status: {}",
                            head.lines().next().unwrap_or("")
                        )));
                    }
                    headers_done = true;
                    let leftover = &raw_buf[pos + 4..];
                    framer
                        .push(leftover, |frame| match frame {
                            SseFrame::Data(_) => {
                                chunks += 1;
                                first_token_us.get_or_insert_with(|| t0.elapsed().as_micros() as u64);
                            }
                            SseFrame::Done => saw_done = true,
                        })
                        .map_err(|e| io::Error::other(e.to_string()))?;
                }
            } else {
                framer
                    .push(&tmp[..n], |frame| match frame {
                        SseFrame::Data(_) => {
                            chunks += 1;
                            first_token_us.get_or_insert_with(|| t0.elapsed().as_micros() as u64);
                        }
                        SseFrame::Done => saw_done = true,
                    })
                    .map_err(|e| io::Error::other(e.to_string()))?;
            }
        }

        if !saw_done || chunks != 3 {
            return Err(io::Error::other(format!(
                "incomplete SSE stream: chunks={chunks} saw_done={saw_done}"
            )));
        }
        ttft_us.push(first_token_us.unwrap_or(0));
        total_us.push(t0.elapsed().as_micros() as u64);
    }

    let wall = wall_start.elapsed();
    let req_per_sec = requests as f64 / wall.as_secs_f64();

    ttft_us.sort_unstable();
    total_us.sort_unstable();

    println!(
        "prism-gateway localhost SSE benchmark (n={requests}, 3 SSE chunks/req)\n\
         throughput:  {req_per_sec:.1} req/s (wall: {:.2} ms)\n\
         TTFT (us):   p50={}  p95={}  p99={}\n\
         total (us):  p50={}  p95={}  p99={}",
        wall.as_secs_f64() * 1000.0,
        percentile(&ttft_us, 50),
        percentile(&ttft_us, 95),
        percentile(&ttft_us, 99),
        percentile(&total_us, 50),
        percentile(&total_us, 95),
        percentile(&total_us, 99),
    );

    server.shutdown();
    stop_upstream.store(true, Ordering::Release);
    let _ = TcpStream::connect(upstream_addr);
    let _ = upstream_thread.join();
    Ok(())
}

fn percentile(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (sorted.len() * pct).div_ceil(100).saturating_sub(1);
    sorted[idx.min(sorted.len() - 1)]
}
