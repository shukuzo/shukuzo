//! The executor's contract against the SDK's `sc_executor::WasmExecutor`, which runs beside it in
//! this one test binary over the same inputs.

mod blobs;
mod calls;
mod concurrency;
mod crafted;
mod host_panic;
mod recorded;
mod recordings;
mod storage;
mod wasm;

use core::num::NonZeroU32;
use sc_executor::{HeapAllocStrategy, WasmExecutor};
use shukuzo_executor::Executor;
use std::path::PathBuf;

/// Subtensor's host functions, as `shukuzo_store::runtime::HostFunctions` registers them.
type HostFunctions = (
    sp_io::SubstrateHostFunctions,
    frame_benchmarking::benchmarking::HostFunctions,
    sp_crypto_ec_utils::bls12_381::host_calls::HostFunctions,
    cumulus_primitives_proof_size_hostfunction::storage_proof_size::HostFunctions,
);

type Header = sp_runtime::generic::Header<u32, sp_runtime::traits::BlakeTwo256>;
type Block = sp_runtime::generic::Block<Header, sp_runtime::OpaqueExtrinsic>;

/// The node's static heap (`shukuzo_node::service::HEAP_PAGES`, Subtensor's `command.rs:369`).
const HEAP_PAGES: u32 = 60_000;

/// sc-cli's defaults the node passes through (`RuntimeParams`): instances kept per runtime, and
/// runtimes kept compiled.
const INSTANCES: usize = 8;
const RUNTIMES: u8 = 2;

/// The SDK executor's bound on instances alive at once (`sc-executor-wasmtime`'s
/// `MAX_INSTANCE_COUNT`), which the node passes to Shukuzo's, and sc-cli's runtimes kept.
const LIVE: NonZeroU32 = NonZeroU32::new(64).expect("64 is not zero");
const KEPT: NonZeroU32 = NonZeroU32::new(RUNTIMES as u32).expect("runtimes are kept");

/// The node's SDK executor (`shukuzo_node::service::executor`) with sc-cli's defaults. Compiled
/// modules persist in the SDK's cache under the build directory, as
/// `shukuzo_test_support::runtime::executor` keeps them, so each runtime compiles once per build directory.
fn sdk() -> WasmExecutor<HostFunctions> {
    sdk_with::<HostFunctions>(HEAP_PAGES)
}

fn sdk_with<H: sp_wasm_interface::HostFunctions>(heap_pages: u32) -> WasmExecutor<H> {
    let heap = HeapAllocStrategy::Static { extra_pages: heap_pages };
    WasmExecutor::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .with_max_runtime_instances(INSTANCES)
        .with_runtime_cache_size(RUNTIMES)
        .with_cache_path(cache())
        .build()
}

/// Shukuzo's executor as the node builds it, over the same cache.
fn ours() -> Executor<HostFunctions> {
    ours_with::<HostFunctions>(HEAP_PAGES, LIVE, KEPT)
}

fn ours_with<H: sp_wasm_interface::HostFunctions>(
    heap_pages: u32,
    instances: NonZeroU32,
    runtimes: NonZeroU32,
) -> Executor<H> {
    Executor::new(heap_pages, instances, runtimes, Some(&cache())).expect("executor")
}

/// The build directory's executor cache, shared with every test binary of the workspace.
fn cache() -> PathBuf {
    shukuzo_test_utils::directory::build().0.join("executor")
}
