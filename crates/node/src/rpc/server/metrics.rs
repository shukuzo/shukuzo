//! The SDK's RPC middleware (`sc-rpc-server` `middleware/{metrics,rate_limit,mod}.rs`) around
//! each call: its metrics under the SDK's names and labels, and its per-minute rate limit with
//! jittered retries. A method's series are resolved once, when first observed, so the exposition
//! holds the series the SDK's would for every registered method. The SDK labels a call by the name
//! it asked for, which grows a series for each name a client invents; here every name no method
//! registers shares the one label `UNKNOWN`.

use core::hash::BuildHasherDefault;
use core::num::NonZeroU32;
use core::time::Duration;
use std::collections::HashMap;
use std::hash::DefaultHasher;
#[expect(
    clippy::disallowed_types,
    reason = "a method's series is resolved on its first observation, from any connection task"
)]
use std::sync::OnceLock;
use std::time::Instant;

use substrate_prometheus_endpoint::{
    Counter, CounterVec, Histogram, HistogramOpts, HistogramVec, Opts, PrometheusError, Registry,
    U64,
};

use crate::rpc::RpcError;

const HISTOGRAM_BUCKETS: [f64; 11] = [
    5.0,
    25.0,
    100.0,
    500.0,
    1_000.0,
    2_500.0,
    10_000.0,
    25_000.0,
    100_000.0,
    1_000_000.0,
    10_000_000.0,
];
/// The `method` label of a call whose name no method registers.
pub(crate) const UNKNOWN: &str = "unknown";
const MAX_JITTER: Duration = Duration::from_millis(50);
const MAX_RETRIES: usize = 10;

/// The SDK's `protocol` label of a connection's calls.
#[derive(Clone, Copy)]
pub(crate) enum Transport {
    Http,
    Ws,
}

impl Transport {
    fn label(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Ws => "ws",
        }
    }
}

/// One registered method's series on one transport: `started`, `time` by `is_rate_limited`,
/// `finished` by `is_error` and `is_rate_limited`.
#[derive(Default)]
#[expect(
    clippy::disallowed_types,
    reason = "a method's series is resolved on its first observation, from any connection task"
)]
struct Series {
    started: OnceLock<Counter<U64>>,
    time: [OnceLock<Histogram>; 2],
    finished: [[OnceLock<Counter<U64>>; 2]; 2],
}

/// `RpcMetrics`, registered once for every endpoint.
pub(crate) struct Metrics {
    calls_time: HistogramVec,
    calls_started: CounterVec<U64>,
    calls_finished: CounterVec<U64>,
    connections_rejected: Counter<U64>,
    sessions_opened: Counter<U64>,
    sessions_closed: Counter<U64>,
    sessions_time: HistogramVec,
    /// `sessions_time`'s one series.
    #[expect(
        clippy::disallowed_types,
        reason = "the series is resolved when the first session closes, from any connection task"
    )]
    session_time: OnceLock<Histogram>,
    /// Each registered method's series and `UNKNOWN`'s, HTTP's then WebSocket's.
    methods: HashMap<&'static str, [Series; 2], BuildHasherDefault<DefaultHasher>>,
}

/// One call's metrics, from its start to its answer.
pub(crate) struct Call<'metrics> {
    metrics: &'metrics Metrics,
    transport: Transport,
    method: &'static str,
    series: Option<&'metrics Series>,
    started: Instant,
}

/// A slot of a two-element array.
#[derive(Clone, Copy)]
enum Side {
    First,
    Second,
}

/// The slot of a pair that `side` names.
fn choose<T>(side: Side, pair: &[T; 2]) -> &T {
    let [first, second] = pair;
    match side {
        Side::First => first,
        Side::Second => second,
    }
}

/// How a call was answered.
#[derive(Clone, Copy)]
pub(crate) enum Outcome {
    Success,
    Error,
}

impl Outcome {
    fn side(self) -> Side {
        match self {
            Self::Success => Side::First,
            Self::Error => Side::Second,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Success => "false",
            Self::Error => "true",
        }
    }
}

/// Whether the rate limiter refused a call.
#[derive(Clone, Copy)]
pub(crate) enum Limit {
    Passed,
    Refused,
}

impl Limit {
    fn side(self) -> Side {
        match self {
            Self::Passed => Side::First,
            Self::Refused => Side::Second,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Passed => "false",
            Self::Refused => "true",
        }
    }
}

impl Metrics {
    pub(crate) fn try_new<Methods: Iterator<Item = &'static str>>(
        registry: &Registry,
        methods: Methods,
    ) -> Result<Self, PrometheusError> {
        Ok(Self {
            calls_time: substrate_prometheus_endpoint::register(
                HistogramVec::new(
                    HistogramOpts::new(
                        "substrate_rpc_calls_time",
                        "Total time [\u{3bc}s] of processed RPC calls",
                    )
                    .buckets(Vec::from(HISTOGRAM_BUCKETS)),
                    &["protocol", "method", "is_rate_limited"],
                )?,
                registry,
            )?,
            calls_started: substrate_prometheus_endpoint::register(
                CounterVec::new(
                    Opts::new(
                        "substrate_rpc_calls_started",
                        "Number of received RPC calls (unique un-batched requests)",
                    ),
                    &["protocol", "method"],
                )?,
                registry,
            )?,
            calls_finished: substrate_prometheus_endpoint::register(
                CounterVec::new(
                    Opts::new(
                        "substrate_rpc_calls_finished",
                        "Number of processed RPC calls (unique un-batched requests)",
                    ),
                    &["protocol", "method", "is_error", "is_rate_limited"],
                )?,
                registry,
            )?,
            connections_rejected: substrate_prometheus_endpoint::register(
                Counter::new(
                    "substrate_rpc_connections_rejected",
                    "Number of RPC connections rejected at the connection limit with no idle connection to replace",
                )?,
                registry,
            )?,
            sessions_opened: substrate_prometheus_endpoint::register(
                Counter::new(
                    "substrate_rpc_sessions_opened",
                    "Number of persistent RPC sessions opened",
                )?,
                registry,
            )?,
            sessions_closed: substrate_prometheus_endpoint::register(
                Counter::new(
                    "substrate_rpc_sessions_closed",
                    "Number of persistent RPC sessions closed",
                )?,
                registry,
            )?,
            sessions_time: substrate_prometheus_endpoint::register(
                HistogramVec::new(
                    HistogramOpts::new(
                        "substrate_rpc_sessions_time",
                        "Total time [s] for each websocket session",
                    )
                    .buckets(Vec::from(HISTOGRAM_BUCKETS)),
                    &["protocol"],
                )?,
                registry,
            )?,
            #[expect(clippy::disallowed_types, reason = "the cell that `session_time` declares")]
            session_time: OnceLock::new(),
            methods: methods.chain([UNKNOWN]).map(|method| (method, Default::default())).collect(),
        })
    }

    pub(crate) fn connection_rejected(&self) {
        self.connections_rejected.inc();
    }

    /// A WebSocket session opens; its close is timed from the returned instant.
    pub(crate) fn opened(&self) -> Instant {
        self.sessions_opened.inc();
        now()
    }

    pub(crate) fn closed(&self, opened: Instant) {
        self.sessions_closed.inc();
        let seconds = crate::cast::round_u64_to_f64(elapsed(opened).as_secs());
        self.session_time
            .get_or_init(|| self.sessions_time.with_label_values(&["ws"]))
            .observe(seconds);
    }

    /// A call labelled `method`, a name of the method table or `UNKNOWN`, starts.
    pub(crate) fn started(&self, transport: Transport, method: &'static str) -> Call<'_> {
        let series = self.series(transport, method);
        let labels = [transport.label(), method];
        match series {
            Some(series) => {
                series.started.get_or_init(|| self.calls_started.with_label_values(&labels)).inc()
            }
            None => self.calls_started.with_label_values(&labels).inc(),
        }
        Call { metrics: self, transport, method, series, started: now() }
    }

    /// Resumes an already-started call from its original `started` timestamp without incrementing
    /// `calls_started` a second time.
    pub(crate) fn resume(
        &self,
        transport: Transport,
        method: &'static str,
        started: Instant,
    ) -> Call<'_> {
        let series = self.series(transport, method);
        Call { metrics: self, transport, method, series, started }
    }

    fn series(&self, transport: Transport, method: &'static str) -> Option<&Series> {
        self.methods.get(method).map(|series| {
            choose(
                match transport {
                    Transport::Http => Side::First,
                    Transport::Ws => Side::Second,
                },
                series,
            )
        })
    }
}

impl Call<'_> {
    /// Timestamp recorded when this call started.
    pub(crate) const fn started_at(&self) -> Instant {
        self.started
    }

    /// The call is answered with `outcome`.
    pub(crate) fn finished(self, outcome: Outcome, limit: Limit) {
        let Call { metrics, transport, method, series, started } = self;
        let time = [transport.label(), method, limit.label()];
        let finished = [transport.label(), method, outcome.label(), limit.label()];
        let micros = crate::cast::round_u128_to_f64(elapsed(started).as_micros());
        match series {
            Some(series) => {
                choose(limit.side(), &series.time)
                    .get_or_init(|| metrics.calls_time.with_label_values(&time))
                    .observe(micros);
                choose(limit.side(), choose(outcome.side(), &series.finished))
                    .get_or_init(|| metrics.calls_finished.with_label_values(&finished))
                    .inc();
            }
            None => {
                metrics.calls_time.with_label_values(&time).observe(micros);
                metrics.calls_finished.with_label_values(&finished).inc();
            }
        }
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the serving owner reads the clock for the SDK's call and session times only"
)]
fn now() -> Instant {
    Instant::now()
}

#[expect(
    clippy::disallowed_methods,
    reason = "the serving owner reads the clock for the SDK's call and session times only"
)]
fn elapsed(since: Instant) -> Duration {
    since.elapsed()
}

/// The SDK's `RateLimit`: one direct GCRA limiter of `n` calls a minute.
pub(crate) struct Limiter {
    limiter: governor::DefaultDirectRateLimiter,
    clock: governor::clock::QuantaClock,
}

impl Limiter {
    pub(crate) fn per_minute(calls: NonZeroU32) -> Self {
        let clock = governor::clock::QuantaClock::default();
        Self {
            limiter: governor::RateLimiter::direct_with_clock(
                governor::Quota::per_minute(calls),
                &clock,
            ),
            clock,
        }
    }

    /// Whether a call is admitted now.
    pub(crate) fn admits(&self) -> bool {
        self.limiter.check().is_ok()
    }

    /// The SDK's admission: up to `MAX_RETRIES` jittered waits; `Ok(limited)` when admitted,
    /// where `limited` tells it waited, else the SDK's refusal.
    pub(crate) async fn admit(&self) -> Result<bool, RpcError> {
        let jitter = governor::Jitter::up_to(MAX_JITTER);
        let mut limited = false;
        for _ in 0..MAX_RETRIES {
            match self.limiter.check() {
                Ok(()) => return Ok(limited),
                Err(rejected) => {
                    let wait = rejected.wait_time_from(governor::clock::Clock::now(&self.clock));
                    tokio::time::sleep(jitter + wait).await;
                }
            }
            limited = true;
        }
        Err(RpcError::RateLimited)
    }
}
