//! The executor's benchmarks: `Core_execute_block` of each recorded Finney runtime's block, over
//! the read proof of its parent state, through the executor as the node builds it; compiling,
//! loading and calling those runtimes; and the host functions a runtime calls most.

mod allocation;
#[path = "../../allocator.rs"]
mod allocator;
mod blockwork;
mod cacheinit;
#[path = "../../command.rs"]
mod command;
mod compiled;
mod concurrent;
mod corecalls;
mod digests;
mod diskload;
mod eviction;
mod hashing;
mod historical;
mod host;
mod inspection;
mod prefixes;
mod preparing;
#[path = "../../../crates/executor/tests/executor/recordings.rs"]
mod recordings;
mod recovery;
mod runtime;
mod signatures;
mod stateapi;
mod storage;
mod transactions;
mod transfer;
mod uncached;
mod versions;

use core::num::NonZeroU32;

use shukuzo_executor::HostFunctions;
use sp_runtime::traits::BlakeTwo256;

type Header = sp_runtime::generic::Header<u32, BlakeTwo256>;
type Block = sp_runtime::generic::Block<Header, sp_runtime::OpaqueExtrinsic>;

/// The node's static heap, instances alive at once and runtimes kept compiled.
const HEAP_PAGES: u32 = 60_000;
const LIVE: NonZeroU32 = NonZeroU32::new(64).expect("64 is not zero");
const KEPT: NonZeroU32 = NonZeroU32::new(2).expect("2 is not zero");

fn main() -> std::process::ExitCode {
    tracing::subscriber::set_global_default(Information).expect("the benchmark's only subscriber");
    let catalogue = shukuzo_test_utils::bench::counts::Catalogue::new(
        &[
            ("runtime", runtime::run),
            ("host", host::run),
            ("hashing", hashing::run),
            ("historical", historical::run),
            ("storage", storage::run),
            ("stateapi", stateapi::run),
            ("allocation", allocation::run),
            ("transfer", transfer::run),
            ("digests", digests::run),
            ("signatures", signatures::run),
            ("recovery", recovery::run),
            ("blockwork", blockwork::run),
            ("cacheinit", cacheinit::run),
            ("prefixes", prefixes::run),
            ("transactions", transactions::run),
            ("versions", versions::run),
            ("preparing", preparing::run),
            ("eviction", eviction::run),
            ("inspection", inspection::run),
            ("uncached", uncached::run),
            ("concurrent", concurrent::run),
            ("corecalls", corecalls::run),
        ],
        &[("diskload", diskload::run)],
    );
    command::run(&catalogue)
}

/// A subscriber at the level the node's default filter sets, information, which records nothing:
/// the SDK's per-host-call trace spans stop at their level check, as in the node. With no
/// subscriber `tracing` hands every span to `log`, and one without a level, as `NoSubscriber` is,
/// lets each span past the level check to its callsite.
struct Information;

impl tracing::Subscriber for Information {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::never()
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::INFO)
    }

    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, _: &tracing::Event<'_>) {}

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}
