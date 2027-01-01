use std::collections::{HashMap, VecDeque};
use std::fmt;

pub mod server;

/// Zero-copy SSE framer yielding borrowed `data:` payloads across arbitrary chunk boundaries.
#[derive(Default)]
pub struct SseFramer {
    buf: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SseFrame<'a> {
    Data(&'a str),
    Done,
}

impl SseFramer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends raw chunk bytes and invokes `on_frame` for every complete event without buffering full completions.
    pub fn push<F>(&mut self, chunk: &[u8], mut on_frame: F) -> Result<(), GatewayError>
    where
        F: FnMut(SseFrame<'_>),
    {
        self.buf.extend_from_slice(chunk);
        let mut consumed = 0;

        while let Some((end, delim_len)) = find_event_delimiter(&self.buf[consumed..]) {
            let raw_event = &self.buf[consumed..consumed + end];
            consumed += end + delim_len;
            let text = std::str::from_utf8(raw_event).map_err(|_| GatewayError::InvalidUtf8)?;
            for line in text.lines() {
                if let Some(rest) = line.strip_prefix("data:") {
                    let payload = rest.strip_prefix(' ').unwrap_or(rest).trim_end_matches('\r');
                    if payload == "[DONE]" {
                        on_frame(SseFrame::Done);
                    } else if !payload.is_empty() {
                        on_frame(SseFrame::Data(payload));
                    }
                }
            }
        }

        if consumed > 0 {
            self.buf.drain(..consumed);
        }
        Ok(())
    }

    pub fn buffered_len(&self) -> usize {
        self.buf.len()
    }
}

fn find_event_delimiter(bytes: &[u8]) -> Option<(usize, usize)> {
    let mut i = 0;
    while i + 1 < bytes.len() {
        if bytes[i] == b'\n' && bytes[i + 1] == b'\n' {
            return Some((i, 2));
        }
        if i + 3 < bytes.len()
            && bytes[i] == b'\r'
            && bytes[i + 1] == b'\n'
            && bytes[i + 2] == b'\r'
            && bytes[i + 3] == b'\n'
        {
            return Some((i, 4));
        }
        i += 1;
    }
    None
}

/// Sliding-window tokens-per-minute quota with pre-flight reservation and disconnect reconciliation.
pub struct TokenBudget {
    window_ms: u64,
    limit_tokens: u64,
    next_id: u64,
    entries: HashMap<String, VecDeque<UsageEntry>>,
}

struct UsageEntry {
    id: u64,
    timestamp_ms: u64,
    tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reservation {
    pub id: u64,
    pub tenant: String,
    pub reserved_tokens: u64,
}

impl TokenBudget {
    pub fn new(window_ms: u64, limit_tokens: u64) -> Self {
        Self {
            window_ms,
            limit_tokens,
            next_id: 1,
            entries: HashMap::new(),
        }
    }

    pub fn reserve(
        &mut self,
        tenant: &str,
        estimated_tokens: u64,
        now_ms: u64,
    ) -> Result<Reservation, GatewayError> {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        let q = self.entries.entry(tenant.to_string()).or_default();
        while q.front().is_some_and(|e| e.timestamp_ms <= cutoff) {
            q.pop_front();
        }
        let used: u64 = q.iter().map(|e| e.tokens).sum();
        if used.saturating_add(estimated_tokens) > self.limit_tokens {
            return Err(GatewayError::BudgetExceeded {
                tenant: tenant.to_string(),
                used,
                requested: estimated_tokens,
                limit: self.limit_tokens,
            });
        }
        let id = self.next_id;
        self.next_id += 1;
        q.push_back(UsageEntry {
            id,
            timestamp_ms: now_ms,
            tokens: estimated_tokens,
        });
        Ok(Reservation {
            id,
            tenant: tenant.to_string(),
            reserved_tokens: estimated_tokens,
        })
    }

    /// Reconciles actual tokens (including partial usage on client abort/disconnect).
    pub fn reconcile(&mut self, reservation: &Reservation, actual_tokens: u64) -> Result<(), GatewayError> {
        let q = self
            .entries
            .get_mut(&reservation.tenant)
            .ok_or(GatewayError::UnknownReservation(reservation.id))?;
        let entry = q
            .iter_mut()
            .find(|e| e.id == reservation.id)
            .ok_or(GatewayError::UnknownReservation(reservation.id))?;
        entry.tokens = actual_tokens;
        Ok(())
    }

    /// Milliseconds until the oldest active usage entry for `tenant` expires from the window.
    pub fn retry_after_ms(&self, tenant: &str, now_ms: u64) -> u64 {
        let Some(oldest) = self.entries.get(tenant).and_then(|q| q.front()) else {
            return self.window_ms;
        };
        oldest
            .timestamp_ms
            .saturating_add(self.window_ms)
            .saturating_sub(now_ms)
            .max(1)
    }

    pub fn used(&mut self, tenant: &str, now_ms: u64) -> u64 {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        let Some(q) = self.entries.get_mut(tenant) else {
            return 0;
        };
        while q.front().is_some_and(|e| e.timestamp_ms <= cutoff) {
            q.pop_front();
        }
        q.iter().map(|e| e.tokens).sum()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    Closed,
    Open { opened_at_ms: u64 },
    HalfOpen,
}

#[derive(Debug, Clone)]
pub struct Upstream {
    pub name: String,
    pub model: String,
    pub failure_threshold: u32,
    pub cooldown_ms: u64,
    pub consecutive_failures: u32,
    pub state: BreakerState,
}

impl Upstream {
    pub fn new(
        name: impl Into<String>,
        model: impl Into<String>,
        failure_threshold: u32,
        cooldown_ms: u64,
    ) -> Self {
        Self {
            name: name.into(),
            model: model.into(),
            failure_threshold: failure_threshold.max(1),
            cooldown_ms,
            consecutive_failures: 0,
            state: BreakerState::Closed,
        }
    }

    pub(crate) fn is_available(&mut self, now_ms: u64) -> bool {
        match self.state {
            BreakerState::Closed | BreakerState::HalfOpen => true,
            BreakerState::Open { opened_at_ms } => {
                if now_ms.saturating_sub(opened_at_ms) >= self.cooldown_ms {
                    self.state = BreakerState::HalfOpen;
                    true
                } else {
                    false
                }
            }
        }
    }

    pub(crate) fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.state = BreakerState::Closed;
    }

    pub(crate) fn record_failure(&mut self, now_ms: u64) {
        self.consecutive_failures += 1;
        if self.state == BreakerState::HalfOpen
            || self.consecutive_failures >= self.failure_threshold
        {
            self.state = BreakerState::Open {
                opened_at_ms: now_ms,
            };
        }
    }
}

/// Result of attempting a stream against an upstream provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamAttempt {
    Completed {
        chunks: Vec<String>,
        input_tokens: u64,
        output_tokens: u64,
        ttft_ms: u64,
    },
    FailedBeforeFirstToken {
        reason: String,
    },
    FailedMidStream {
        emitted_chunks: Vec<String>,
        input_tokens: u64,
        partial_output_tokens: u64,
        ttft_ms: u64,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteResult {
    pub provider: String,
    pub model: String,
    pub chunks: Vec<String>,
    pub failed_over: bool,
    pub terminal_error: Option<String>,
    pub span: GenAiSpan,
}

/// Parsed W3C `traceparent` header (`00-<32hex>-<16hex>-<2hex>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceContext {
    pub trace_id: String,
    pub parent_id: String,
    pub trace_flags: u8,
}

impl TraceContext {
    pub fn parse(header: &str) -> Result<Self, GatewayError> {
        let parts: Vec<&str> = header.trim().split('-').collect();
        if parts.len() != 4 || parts[0] != "00" {
            return Err(GatewayError::InvalidTraceparent(header.to_string()));
        }
        if parts[1].len() != 32
            || parts[2].len() != 16
            || parts[3].len() != 2
            || !is_lower_hex(parts[1])
            || !is_lower_hex(parts[2])
            || !is_lower_hex(parts[3])
            || parts[1].bytes().all(|b| b == b'0')
            || parts[2].bytes().all(|b| b == b'0')
        {
            return Err(GatewayError::InvalidTraceparent(header.to_string()));
        }
        let trace_flags = u8::from_str_radix(parts[3], 16)
            .map_err(|_| GatewayError::InvalidTraceparent(header.to_string()))?;
        Ok(Self {
            trace_id: parts[1].to_string(),
            parent_id: parts[2].to_string(),
            trace_flags,
        })
    }

    pub fn format_with_span(&self, span_id: &str) -> String {
        format!("00-{}-{}-{:02x}", self.trace_id, span_id, self.trace_flags)
    }
}

fn is_lower_hex(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenAiSpan {
    pub trace_id: String,
    pub parent_span_id: String,
    pub system: String,
    pub model: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub ttft_ms: Option<u64>,
    pub failed_over: bool,
    pub error: Option<String>,
}

/// Router enforcing ADR-002: transparent failover strictly before first SSE byte.
pub struct CircuitRouter {
    upstreams: Vec<Upstream>,
}

impl CircuitRouter {
    pub fn new(upstreams: Vec<Upstream>) -> Self {
        Self { upstreams }
    }

    pub fn state(&self, provider: &str) -> Option<BreakerState> {
        self.upstreams
            .iter()
            .find(|u| u.name == provider)
            .map(|u| u.state)
    }

    pub fn dispatch<F>(
        &mut self,
        budget: &mut TokenBudget,
        tenant: &str,
        estimated_tokens: u64,
        trace: &TraceContext,
        now_ms: u64,
        mut call_provider: F,
    ) -> Result<RouteResult, GatewayError>
    where
        F: FnMut(&str) -> StreamAttempt,
    {
        let reservation = budget.reserve(tenant, estimated_tokens, now_ms)?;
        let mut attempted = 0usize;

        for idx in 0..self.upstreams.len() {
            if !self.upstreams[idx].is_available(now_ms) {
                continue;
            }
            attempted += 1;
            let name = self.upstreams[idx].name.clone();
            let model = self.upstreams[idx].model.clone();
            let failed_over = attempted > 1;

            match call_provider(&name) {
                StreamAttempt::Completed {
                    chunks,
                    input_tokens,
                    output_tokens,
                    ttft_ms,
                } => {
                    self.upstreams[idx].record_success();
                    budget.reconcile(&reservation, input_tokens.saturating_add(output_tokens))?;
                    return Ok(RouteResult {
                        provider: name.clone(),
                        model: model.clone(),
                        chunks,
                        failed_over,
                        terminal_error: None,
                        span: GenAiSpan {
                            trace_id: trace.trace_id.clone(),
                            parent_span_id: trace.parent_id.clone(),
                            system: name,
                            model,
                            input_tokens,
                            output_tokens,
                            ttft_ms: Some(ttft_ms),
                            failed_over,
                            error: None,
                        },
                    });
                }
                StreamAttempt::FailedBeforeFirstToken { reason } => {
                    self.upstreams[idx].record_failure(now_ms);
                    // Safe to retry next provider because zero SSE bytes flushed to caller.
                    let _ = reason;
                    continue;
                }
                StreamAttempt::FailedMidStream {
                    emitted_chunks,
                    input_tokens,
                    partial_output_tokens,
                    ttft_ms,
                    reason,
                } => {
                    // ADR-002: never splice completions from a second model post-TTFT.
                    self.upstreams[idx].record_failure(now_ms);
                    budget.reconcile(
                        &reservation,
                        input_tokens.saturating_add(partial_output_tokens),
                    )?;
                    return Ok(RouteResult {
                        provider: name.clone(),
                        model: model.clone(),
                        chunks: emitted_chunks,
                        failed_over,
                        terminal_error: Some(reason.clone()),
                        span: GenAiSpan {
                            trace_id: trace.trace_id.clone(),
                            parent_span_id: trace.parent_id.clone(),
                            system: name,
                            model,
                            input_tokens,
                            output_tokens: partial_output_tokens,
                            ttft_ms: Some(ttft_ms),
                            failed_over,
                            error: Some(reason),
                        },
                    });
                }
            }
        }

        // All providers unavailable or failed pre-TTFT: release reservation completely.
        budget.reconcile(&reservation, 0)?;
        Err(GatewayError::NoHealthyUpstream)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayError {
    InvalidUtf8,
    InvalidTraceparent(String),
    BudgetExceeded {
        tenant: String,
        used: u64,
        requested: u64,
        limit: u64,
    },
    UnknownReservation(u64),
    NoHealthyUpstream,
}

impl fmt::Display for GatewayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for GatewayError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_trace() -> TraceContext {
        TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").unwrap()
    }

    #[test]
    fn sse_framer_handles_split_chunks_crlf_and_done() {
        let mut framer = SseFramer::new();
        let mut events = Vec::new();
        framer
            .push(b"data: {\"delta\":\"hel", |f| events.push(f.map_str()))
            .unwrap();
        assert!(events.is_empty());
        assert!(framer.buffered_len() > 0);
        framer
            .push(b"lo\"}\n\ndata: {\"delta\":\"!\"}\r\n\r\ndata: [DONE]\n\n", |f| {
                events.push(f.map_str())
            })
            .unwrap();
        assert_eq!(
            events,
            vec![
                Some("{\"delta\":\"hello\"}".to_string()),
                Some("{\"delta\":\"!\"}".to_string()),
                None,
            ]
        );
        assert_eq!(framer.buffered_len(), 0);
    }

    impl SseFrame<'_> {
        fn map_str(self) -> Option<String> {
            match self {
                SseFrame::Data(s) => Some(s.to_string()),
                SseFrame::Done => None,
            }
        }
    }

    #[test]
    fn budget_reserves_reconciles_and_expires_sliding_window() {
        let mut b = TokenBudget::new(60_000, 1_000);
        let r1 = b.reserve("acme", 800, 1_000).unwrap();
        assert_eq!(
            b.reserve("acme", 300, 2_000).unwrap_err(),
            GatewayError::BudgetExceeded {
                tenant: "acme".into(),
                used: 800,
                requested: 300,
                limit: 1_000
            }
        );
        // Reconciling actual usage frees unused tokens immediately.
        b.reconcile(&r1, 200).unwrap();
        assert_eq!(b.used("acme", 2_000), 200);
        let _r2 = b.reserve("acme", 700, 3_000).unwrap();
        assert_eq!(b.used("acme", 61_001), 700);
    }

    #[test]
    fn pre_ttft_failover_succeeds_and_trips_breaker_after_threshold() {
        let mut budget = TokenBudget::new(60_000, 5_000);
        let mut router = CircuitRouter::new(vec![
            Upstream::new("primary", "model-a", 1, 10_000),
            Upstream::new("fallback", "model-b", 2, 10_000),
        ]);
        let res = router
            .dispatch(&mut budget, "t1", 500, &test_trace(), 1_000, |p| {
                if p == "primary" {
                    StreamAttempt::FailedBeforeFirstToken {
                        reason: "429".into(),
                    }
                } else {
                    StreamAttempt::Completed {
                        chunks: vec!["ok".into()],
                        input_tokens: 40,
                        output_tokens: 10,
                        ttft_ms: 85,
                    }
                }
            })
            .unwrap();
        assert_eq!(res.provider, "fallback");
        assert!(res.failed_over);
        assert!(res.terminal_error.is_none());
        assert_eq!(budget.used("t1", 1_000), 50);
        assert_eq!(
            router.state("primary"),
            Some(BreakerState::Open { opened_at_ms: 1_000 })
        );

        // Cooldown elapsed -> half-open probe succeeds -> closed.
        let res2 = router
            .dispatch(&mut budget, "t1", 100, &test_trace(), 12_000, |p| {
                assert_eq!(p, "primary");
                StreamAttempt::Completed {
                    chunks: vec!["recovered".into()],
                    input_tokens: 10,
                    output_tokens: 5,
                    ttft_ms: 40,
                }
            })
            .unwrap();
        assert_eq!(res2.provider, "primary");
        assert_eq!(router.state("primary"), Some(BreakerState::Closed));
    }

    #[test]
    fn mid_stream_failure_never_fails_over_and_reconciles_partial_usage() {
        let mut budget = TokenBudget::new(60_000, 5_000);
        let mut router = CircuitRouter::new(vec![
            Upstream::new("primary", "model-a", 2, 10_000),
            Upstream::new("fallback", "model-b", 2, 10_000),
        ]);
        let mut called = Vec::new();
        let res = router
            .dispatch(&mut budget, "t1", 500, &test_trace(), 1_000, |p| {
                called.push(p.to_string());
                StreamAttempt::FailedMidStream {
                    emitted_chunks: vec!["partial ".into()],
                    input_tokens: 40,
                    partial_output_tokens: 17,
                    ttft_ms: 60,
                    reason: "upstream reset".into(),
                }
            })
            .unwrap();
        assert_eq!(called, vec!["primary"]);
        assert_eq!(res.chunks, vec!["partial "]);
        assert_eq!(res.terminal_error.as_deref(), Some("upstream reset"));
        assert_eq!(res.span.input_tokens, 40);
        assert_eq!(res.span.output_tokens, 17);
        assert_eq!(budget.used("t1", 1_000), 57);
    }

    #[test]
    fn traceparent_validation() {
        assert!(TraceContext::parse("bad-header").is_err());
        assert!(
            TraceContext::parse("00-00000000000000000000000000000000-00f067aa0ba902b7-01").is_err()
        );
        let ctx = test_trace();
        assert_eq!(
            ctx.format_with_span("1111111111111111"),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-1111111111111111-01"
        );
    }
}
