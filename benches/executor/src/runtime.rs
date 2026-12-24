//! What the groups share: the SDK's executor beside the node's, and a call of a runtime's code.

use core::num::NonZeroU32;
use std::path::Path;

use sc_executor::{HeapAllocStrategy, WasmExecutor};
use sp_core::traits::{CallContext, CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_version::RuntimeVersion;

use crate::HostFunctions;

/// The SDK's executor as the node's SDK side builds it, over what `Executor::try_new` takes.
pub(crate) fn sdk(
    heap_pages: u32,
    kept: NonZeroU32,
    cache: Option<&Path>,
) -> WasmExecutor<HostFunctions> {
    let heap = HeapAllocStrategy::Static { extra_pages: heap_pages };
    let builder = WasmExecutor::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .with_max_runtime_instances(crate::LIVE.get() as usize)
        .with_runtime_cache_size(kept.get() as u8);
    match cache {
        Some(path) => builder.with_cache_path(path),
        None => builder,
    }
    .build()
}

/// `module` as a runtime's build leaves it, its version in custom sections.
pub(crate) fn embedded(module: &str) -> Vec<u8> {
    let wasm = wat::parse_str(module).unwrap();
    sp_version::embed::embed_runtime_version(&wasm, RuntimeVersion::default()).unwrap()
}

/// `code` as the state's `:code` with no `:heappages`.
pub(crate) fn runtime<'a>(code: &'a WrappedRuntimeCode<'_>) -> RuntimeCode<'a> {
    RuntimeCode {
        code_fetcher: code,
        hash: BlakeTwo256::hash(&code.0).as_bytes().to_vec(),
        heap_pages: None,
    }
}

pub(crate) fn call(
    executor: &impl CodeExecutor,
    ext: &mut dyn sp_externalities::Externalities,
    code: &RuntimeCode<'_>,
    method: &str,
    input: &[u8],
) -> Vec<u8> {
    executor.call(ext, code, method, input, CallContext::Offchain).0.unwrap()
}
