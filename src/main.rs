use prism_gateway::{
    CircuitRouter, SseFrame, SseFramer, StreamAttempt, TokenBudget, TraceContext, Upstream,
};

fn main() {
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
