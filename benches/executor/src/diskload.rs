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
        assert_eq!(expected.spec_version, recorded.spec);
        historical::check(&warm_sdk, &code, &expected);
        let warm =
            Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache)).unwrap();
        assert_eq!(warm.runtime_version(&mut ext, &code).unwrap(), expected);
        historical::check(&warm, &code, &expected);
        let name = format!(
            "prepare the recorded Finney spec {} {} runtime from {code_bytes} code bytes with {} extra heap pages",
            recorded.spec,
            recorded.form,
            crate::HEAP_PAGES
        );
        let before = source.fetches();
        let mut owners: Vec<_> = (0..CALLS + 2).map(|_| sdk(cache)).collect();
        let mut prepare_sdk = || {
            let executor = owners.pop().unwrap();
            let mut ext = BasicExternalities::new_empty();
            let version = executor.runtime_version(&mut ext, &code).unwrap();
            (executor, version)
        };
        let (prepared, version) = prepare_sdk();
        assert_eq!(version, expected);
        assert_eq!(source.fetches(), before + 1);
        historical::check(&prepared, &code, &expected);
        assert_eq!(source.fetches(), before + 1);
        shukuzo_test_utils::bench::bench(
            &format!("{name} with a fresh SDK executor"),
            CALLS,
            prepare_sdk,
        );
        assert!(owners.is_empty());
        assert_eq!(source.fetches(), before + (CALLS + 2) as usize);

        let before = source.fetches();
        let mut owners: Vec<_> = (0..CALLS + 2)
            .map(|_| {
                Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache)).unwrap()
            })
            .collect();
        let mut prepare = || {
            let executor = owners.pop().unwrap();
            let mut ext = BasicExternalities::new_empty();
            let version = executor.runtime_version(&mut ext, &code).unwrap();
            (executor, version)
        };
        let (prepared, version) = prepare();
        assert_eq!(version, expected);
        assert_eq!(source.fetches(), before);
        historical::check(&prepared, &code, &expected);
        assert_eq!(source.fetches(), before);
        shukuzo_test_utils::bench::bench(
            &format!("{name} from a file with a fresh executor"),
            CALLS,
            prepare,
        );
        assert!(owners.is_empty());
        assert_eq!(source.fetches(), before);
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
