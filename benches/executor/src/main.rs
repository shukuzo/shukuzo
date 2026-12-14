//! The executor's benchmarks: `Core_execute_block` of each recorded Finney runtime's block, over
//! the read proof of its parent state, through the executor as the node builds it; compiling,
//! loading and calling those runtimes; and the host functions a runtime calls most.

mod allocation;
#[path = "../../allocator.rs"]
mod allocator;
mod blockwork;
mod cacheinit;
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
use std::borrow::Cow;

use parity_scale_codec::Encode as _;
use shukuzo_executor::{Executor, HostFunctions};
use sp_core::traits::{CallContext, ReadRuntimeVersionExt, RuntimeCode, WrappedRuntimeCode};
use sp_externalities::Extensions;
use sp_runtime::traits::{BlakeTwo256, Hash};
use sp_state_machine::backend::BackendRuntimeCode;
use sp_state_machine::{OverlayedChanges, StateMachine, TrieBackend};
use sp_trie::MemoryDB;

type Header = sp_runtime::generic::Header<u32, BlakeTwo256>;
type Block = sp_runtime::generic::Block<Header, sp_runtime::OpaqueExtrinsic>;

/// The node's static heap, instances alive at once and runtimes kept compiled.
const HEAP_PAGES: u32 = 60_000;
const LIVE: NonZeroU32 = NonZeroU32::new(64).expect("64 is not zero");
const KEPT: NonZeroU32 = NonZeroU32::new(2).expect("2 is not zero");

fn main() -> std::process::ExitCode {
    tracing::subscriber::set_global_default(Information).expect("the benchmark's only subscriber");
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the arguments and opens the standard streams for the benchmark"
    )]
    let (arguments, program, output, errors) = (
        std::env::args_os().skip(1).collect::<Vec<_>>(),
        std::env::current_exe(),
        std::io::stdout().lock(),
        std::io::stderr().lock(),
    );
    let catalogue = shukuzo_test_utils::bench::counts::Catalogue::new(
        &[
            ("execute", execute),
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
        // A cache hit queues updates on Wasmtime's independent statistics worker.
        &[("diskload", diskload::run)],
    );
    shukuzo_test_utils::bench::counts::main(&arguments, program, output, errors, &catalogue)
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

/// Each recorded block, under the chain spec's substitute where it applies and without its seal.
fn execute() {
    let directory = shukuzo_test_utils::directory::scratch();
    let executor =
        Executor::try_new(HEAP_PAGES, LIVE, KEPT, Some(directory.path())).expect("executor");
    let substitutes = recordings::substitutes();
    for recorded in recordings::recordings() {
        let backend: TrieBackend<MemoryDB<BlakeTwo256>, BlakeTwo256> =
            sp_state_machine::create_proof_check_backend(
                recorded.parent.state_root,
                recorded.proof.clone(),
            )
            .expect("recorded proof");
        let code = BackendRuntimeCode::new(&backend);
        let onchain = code.runtime_code().expect("recorded :code");
        let fetcher = substitutes
            .iter()
            .find(|substitute| {
                substitute.spec == recorded.spec && recorded.parent.number >= substitute.first
            })
            .map(|substitute| WrappedRuntimeCode(Cow::Borrowed(&substitute.code)));
        let runtime = match &fetcher {
            Some(fetcher) => RuntimeCode {
                code_fetcher: fetcher,
                hash: <BlakeTwo256 as Hash>::hash(&fetcher.0).as_bytes().to_vec(),
                heap_pages: onchain.heap_pages,
            },
            None => onchain,
        };
        let mut block = recorded.block.clone();
        if matches!(block.header.digest.logs.last(), Some(sp_runtime::DigestItem::Seal(..))) {
            let _ = block.header.digest.logs.pop();
        }
        let block = block.encode();
        shukuzo_test_utils::bench::bench(
            &format!("execute block of spec {}", recorded.spec),
            10,
            || {
                let mut overlay = OverlayedChanges::default();
                let mut extensions = Extensions::default();
                extensions.register(ReadRuntimeVersionExt::new(executor.clone()));
                StateMachine::new(
                    &backend,
                    &mut overlay,
                    &executor,
                    "Core_execute_block",
                    &block,
                    &mut extensions,
                    &runtime,
                    CallContext::Onchain,
                )
                .execute()
                .expect("the recorded block executes")
            },
        );
    }
}
