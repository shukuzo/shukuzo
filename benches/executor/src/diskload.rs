//! Preparation from compiled runtime files beside the SDK's cache.

use std::path::Path;

use sc_executor::{HeapAllocStrategy, RuntimeVersionOf as _, WasmExecutor};
use shukuzo_executor::Executor;
use sp_state_machine::BasicExternalities;

use crate::{HostFunctions, historical, versions};

const CALLS: u32 = 2;

pub(crate) fn run() {
    for recorded in historical::codes() {
        let temporary = tempfile::Builder::new()
            .prefix("diskload-")
            .tempdir_in(shukuzo_test_utils::directory::build())
            .unwrap();
        let cache = temporary.path();
        let code_bytes = recorded.bytes.len();
        let source = versions::Code::new(recorded.bytes);
        let code = source.runtime();
        let mut ext = BasicExternalities::new_empty();
        let warm_sdk = sdk(cache);
        let expected = warm_sdk.runtime_version(&mut ext, &code).unwrap();
        let warm =
            Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache)).unwrap();
        assert_eq!(warm.runtime_version(&mut ext, &code).unwrap(), expected);
        let name = format!(
            "prepare the recorded Finney spec {} {} runtime from {code_bytes} code bytes with {} extra heap pages",
            recorded.spec,
            recorded.form,
            crate::HEAP_PAGES
        );
        let mut owners: Vec<_> = (0..CALLS + 1).map(|_| sdk(cache)).collect();
        let prepare_sdk = || {
            let executor = owners.pop().unwrap();
            let mut ext = BasicExternalities::new_empty();
            let version = executor.runtime_version(&mut ext, &code).unwrap();
            (executor, version)
        };
        shukuzo_test_utils::bench::bench(
            &format!("{name} with a fresh SDK executor"),
            CALLS,
            prepare_sdk,
        );

        let mut owners: Vec<_> = (0..CALLS + 1)
            .map(|_| {
                Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache)).unwrap()
            })
            .collect();
        let prepare = || {
            let executor = owners.pop().unwrap();
            let mut ext = BasicExternalities::new_empty();
            let version = executor.runtime_version(&mut ext, &code).unwrap();
            (executor, version)
        };
        shukuzo_test_utils::bench::bench(
            &format!("{name} from a file with a fresh executor"),
            CALLS,
            prepare,
        );
    }
}

fn sdk(cache: &Path) -> WasmExecutor<HostFunctions> {
    let heap = HeapAllocStrategy::Static { extra_pages: crate::HEAP_PAGES };
    WasmExecutor::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .with_max_runtime_instances(crate::LIVE.get() as usize)
        .with_runtime_cache_size(crate::KEPT.get() as u8)
        .with_cache_path(cache)
        .build()
}
