//! Warm runtime-version reads across cache capacities and independently sized version data.

use core::cell::Cell;
use core::num::NonZeroU32;
use std::borrow::Cow;

use parity_scale_codec::Encode as _;
use sc_executor::{HeapAllocStrategy, RuntimeVersionOf, WasmExecutor};
use shukuzo_executor::Executor;
use sp_core::traits::{FetchRuntimeCode, RuntimeCode};
use sp_externalities::Externalities;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::BasicExternalities;
use sp_version::RuntimeVersion;

use crate::HostFunctions;

const CALLS: u32 = 1024;

pub(crate) const CASES: [(usize, usize, usize); 7] =
    [(0, 1, 0), (32, 1, 0), (256, 1, 0), (32, 16, 0), (32, 64, 0), (32, 1, 4096), (32, 1, 65536)];

pub(crate) fn version(
    name_bytes: usize,
    apis: usize,
    spec_version: u32,
    transaction_version: u32,
) -> RuntimeVersion {
    let mut declarations = vec![(sp_crypto_hashing::blake2_64(b"Core"), 4)];
    declarations.extend((1..apis).map(|index| ((index as u64).to_le_bytes(), index as u32)));
    RuntimeVersion {
        spec_name: "s".repeat(name_bytes).into(),
        impl_name: "i".repeat(name_bytes).into(),
        authoring_version: 3,
        spec_version,
        impl_version: 7,
        apis: declarations.into(),
        transaction_version,
        system_version: 1,
    }
}

pub(crate) struct Code {
    bytes: Vec<u8>,
    fetches: Cell<usize>,
}

impl Code {
    pub(crate) fn new(bytes: Vec<u8>) -> Self {
        Self { bytes, fetches: Cell::new(0) }
    }

    pub(crate) fn runtime(&self) -> RuntimeCode<'_> {
        RuntimeCode {
            code_fetcher: self,
            hash: BlakeTwo256::hash(&self.bytes).as_bytes().to_vec(),
            heap_pages: None,
        }
    }

    pub(crate) fn fetches(&self) -> usize {
        self.fetches.get()
    }
}

impl FetchRuntimeCode for Code {
    fn fetch_runtime_code(&self) -> Option<Cow<'_, [u8]>> {
        self.fetches.set(self.fetches.get() + 1);
        Some(Cow::Borrowed(&self.bytes))
    }
}

pub(crate) fn run() {
    for kept in [1, 4, 16] {
        for (name_bytes, apis, padding) in CASES {
            let versions: Vec<_> = (0..kept)
                .map(|index| version(name_bytes, apis, 1000 + index as u32, 11 + index as u32))
                .collect();
            let fetchers: Vec<_> = versions
                .iter()
                .map(|version| {
                    Code::new(
                        sp_version::embed::embed_runtime_version(
                            &module(version, padding),
                            version.clone(),
                        )
                        .unwrap(),
                    )
                })
                .collect();
            let codes: Vec<_> = fetchers.iter().map(Code::runtime).collect();
            let executor = Executor::try_new(
                crate::HEAP_PAGES,
                crate::LIVE,
                NonZeroU32::new(kept as u32).unwrap(),
                None,
            )
            .unwrap();
            let sdk = sdk(kept);
            let mut ext = BasicExternalities::new_empty();
            for (code, expected) in codes.iter().zip(&versions) {
                assert_eq!(executor.runtime_version(&mut ext, code).unwrap(), *expected);
                assert_eq!(sdk.runtime_version(&mut ext, code).unwrap(), *expected);
            }
            let before: Vec<_> = fetchers.iter().map(|fetcher| fetcher.fetches.get()).collect();
            let sizes = format!(
                "{kept} retained runtimes with {name_bytes} byte names and {apis} APIs and {padding} padding bytes"
            );
            for (position, index) in [("first", 0), ("last", kept - 1)] {
                if kept == 1 && position == "last" {
                    continue;
                }
                let name = format!(
                    "read the {position} cached spec {} version among {sizes}",
                    versions[index].spec_version
                );
                point(&executor, &sdk, &mut ext, &codes[index], &versions[index], &name);
            }
            if kept > 1 {
                let name = format!("read {kept} cached versions in order among {sizes}");
                let mut ours = || {
                    codes
                        .iter()
                        .map(|code| executor.runtime_version(&mut ext, code).unwrap())
                        .collect::<Vec<_>>()
                };
                assert_eq!(ours(), versions);
                shukuzo_test_utils::bench::bench(
                    &format!("{name} in the executor"),
                    CALLS / kept as u32,
                    ours,
                );
                let mut sdk_read = || {
                    codes
                        .iter()
                        .map(|code| sdk.runtime_version(&mut ext, code).unwrap())
                        .collect::<Vec<_>>()
                };
                assert_eq!(sdk_read(), versions);
                shukuzo_test_utils::bench::bench(
                    &format!("{name} with the SDK executor"),
                    CALLS / kept as u32,
                    sdk_read,
                );
                shukuzo_test_utils::bench::bench(
                    &format!("{name} by cloning versions"),
                    CALLS / kept as u32,
                    || versions.clone(),
                );
            }
            assert_eq!(
                fetchers.iter().map(|fetcher| fetcher.fetches.get()).collect::<Vec<_>>(),
                before,
                "warm reads fetch no runtime code"
            );
        }
    }
}

fn point<Sdk: RuntimeVersionOf>(
    executor: &impl RuntimeVersionOf,
    sdk: &Sdk,
    ext: &mut dyn Externalities,
    code: &RuntimeCode<'_>,
    expected: &RuntimeVersion,
    name: &str,
) {
    let mut ours = || executor.runtime_version(ext, code).unwrap();
    assert_eq!(ours(), *expected);
    shukuzo_test_utils::bench::bench(&format!("{name} in the executor"), CALLS, ours);
    let mut sdk_read = || sdk.runtime_version(ext, code).unwrap();
    assert_eq!(sdk_read(), *expected);
    shukuzo_test_utils::bench::bench(&format!("{name} with the SDK executor"), CALLS, sdk_read);
    shukuzo_test_utils::bench::bench(&format!("{name} by cloning the version"), CALLS, || {
        expected.clone()
    });
}

pub(crate) fn sdk(kept: usize) -> WasmExecutor<HostFunctions> {
    let heap = HeapAllocStrategy::Static { extra_pages: crate::HEAP_PAGES };
    WasmExecutor::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .with_max_runtime_instances(crate::LIVE.get() as usize)
        .with_runtime_cache_size(kept as u8)
        .build()
}

pub(crate) fn module(version: &RuntimeVersion, padding: usize) -> Vec<u8> {
    let answer = version.encode();
    let encoded: String = answer.iter().map(|byte| format!("\\{byte:02x}")).collect();
    let padding_bytes = "Z".repeat(padding);
    wat::parse_str(format!(
        r#"(module
        (memory (export "memory") {})
        (global (export "__heap_base") i32 (i32.const {}))
        (data (i32.const 0) "{encoded}")
        (data (i32.const 8192) "{padding_bytes}")
        (func (export "Core_version") (param i32 i32) (result i64) (i64.const {}))
        (func (export "empty") (param i32 i32) (result i64) (i64.const 0)))"#,
        (8192 + padding) / 65536 + 1,
        8192 + padding,
        (answer.len() as u64) << 32,
    ))
    .unwrap()
}
