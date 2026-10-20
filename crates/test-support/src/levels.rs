//! The node's logging levels in a test process.

use std::collections::BTreeMap;
use tracing_log::{AsLog as _, NormalizeEvent as _};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt as _;

/// The node's maximum level, the hint of its default directives (`shukuzo_node::cli::logging`).
pub const LEVEL: tracing::level_filters::LevelFilter = tracing::level_filters::LevelFilter::INFO;

/// Levels this test process as the node levels itself, once per process: one global subscriber
/// whose filter holds `LEVEL`, and `LogTracer` capped at `LEVEL`. The SDK allocator's
/// per-allocation `log::trace!` is then refused by `log`'s level, and each host call's TRACE span
/// by its callsite's cached interest, as in the node. Without a global subscriber `tracing`'s `log`
/// feature records every span through `log`; with an uncapped `LogTracer` every `log` record
/// reaches the subscriber. Every test of the process shares it.
pub fn levels() {
    static LEVELS: std::sync::Once = std::sync::Once::new();
    LEVELS.call_once(|| install(tracing_subscriber::registry().with(filter())));
}

/// The node's filter.
fn filter() -> EnvFilter {
    EnvFilter::default().add_directive(LEVEL.into())
}

fn install(subscriber: impl tracing::Subscriber + Send + Sync + 'static) {
    tracing_log::LogTracer::builder()
        .with_max_level(LEVEL.as_log())
        .init()
        .expect("one LogTracer per test process");
    tracing::subscriber::set_global_default(subscriber).expect("one subscriber per test process");
}

/// Counts INFO records that the fixture Wasm emits from its Metadata or Aura export.
/// The runtime logs on any worker thread, with a distinct target for each code.
struct RuntimeCalls;

#[expect(
    clippy::disallowed_types,
    reason = "the Wasm logs and the assertions run on different threads"
)]
static CALLS: std::sync::Mutex<BTreeMap<&'static str, usize>> =
    std::sync::Mutex::new(BTreeMap::new());

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RuntimeCalls {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let Some(metadata) = event.normalized_metadata() else { return };
        if *metadata.level() == tracing::Level::INFO
            && let Some(count) =
                CALLS.lock().expect("fixture call counts").get_mut(metadata.target())
        {
            *count += 1;
        }
    }
}

/// Registers `target` before a fixture runs, or reads its count since registration.
/// Installs the node's logging levels with a subscriber for the calling test process.
pub fn logged_calls(target: &'static str) -> usize {
    static LOGGER: std::sync::Once = std::sync::Once::new();
    LOGGER.call_once(|| install(tracing_subscriber::registry().with(filter()).with(RuntimeCalls)));
    *CALLS.lock().expect("fixture call counts").entry(target).or_default()
}
