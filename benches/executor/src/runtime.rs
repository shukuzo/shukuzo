//! The recorded Finney runtimes compiled, loaded from the compile cache and called, through the
//! executor as the node builds it and beside the SDK's executor doing the same.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;

use sc_executor::{HeapAllocStrategy, RuntimeVersionOf as _, WasmExecutor};
use sc_executor_common::runtime_blob::RuntimeBlob;
use shukuzo_executor::Executor;
use sp_core::traits::{CallContext, CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, BasicExternalities};

use crate::{HostFunctions, compiled, recordings};

/// The SDK's executor as the node's SDK side builds it, with the node's static heap.
pub(crate) fn sdk() -> WasmExecutor<HostFunctions> {
    let heap = HeapAllocStrategy::Static { extra_pages: crate::HEAP_PAGES };
    WasmExecutor::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .build()
}

pub(crate) fn run() {
    let mut codes = BTreeMap::new();
    for recorded in recordings::recordings() {
        let backend = sp_state_machine::create_proof_check_backend::<BlakeTwo256>(
            recorded.parent.state_root,
            recorded.proof,
        )
        .expect("recorded proof");
        let code = backend
            .storage(sp_core::storage::well_known_keys::CODE)
            .expect(":code")
            .expect("recorded :code");
        let _ = codes.insert(recorded.spec, WrappedRuntimeCode(Cow::Owned(code)));
    }
    let mut ext = BasicExternalities::new_empty();
    let directory = shukuzo_test_utils::directory::scratch();
    let cache = directory.path();

    shukuzo_test_utils::bench::bench("create an executor", 10, || {
        Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).expect("executor")
    });
    shukuzo_test_utils::bench::bench("create the SDK executor", 10, sdk);
    let (smallest, largest) = (codes.first_key_value(), codes.last_key_value());
    for (spec, code) in [smallest, largest].into_iter().flatten() {
        shukuzo_test_utils::bench::bench(&format!("compile the spec {spec} runtime"), 1, || {
            let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None);
            let version = executor.expect("executor").runtime_version(&mut ext, &runtime(code));
            assert_eq!(version.expect("version").spec_version, *spec);
        });
    }
    if let Some((spec, code)) = smallest {
        shukuzo_test_utils::bench::bench(
            &format!("compile the spec {spec} runtime with the SDK executor"),
            1,
            || sdk().runtime_version(&mut ext, &runtime(code)).expect("version"),
        );
    }
    if let Some((spec, code)) = largest {
        let _ = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache))
            .expect("executor")
            .runtime_version(&mut ext, &runtime(code))
            .expect("version");
        shukuzo_test_utils::bench::bench(
            &format!("load the spec {spec} runtime from the compile cache"),
            3,
            || {
                Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache))
                    .expect("executor")
                    .runtime_version(&mut ext, &runtime(code))
                    .expect("version")
            },
        );
        preparation(*spec, &code.0, cache);
    }

    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache))
        .expect("executor");
    let sdk = sdk();
    for (newest, (spec, code)) in codes.iter().rev().take(2).enumerate() {
        let code = runtime(code);
        shukuzo_test_utils::bench::bench(
            &format!("call Core_version of the spec {spec} runtime"),
            100,
            || core_version(&executor, &mut ext, &code),
        );
        if newest == 0 {
            shukuzo_test_utils::bench::bench(
                &format!("call Core_version of the spec {spec} runtime with the SDK executor"),
                100,
                || core_version(&sdk, &mut ext, &code),
            );
        }
    }
}

fn preparation(spec: u32, code: &[u8], cache: &Path) {
    shukuzo_test_utils::bench::bench(&format!("hash the spec {spec} runtime code"), 3, || {
        BlakeTwo256::hash(code)
    });
    // reason: parsing hands its trees to serialization, so their destruction is counted only
    // when serialization consumes them, rather than in both operations.
    let mut blobs = Vec::with_capacity(2);
    shukuzo_test_utils::bench::bench(&format!("parse the spec {spec} runtime"), 1, || {
        blobs.push(RuntimeBlob::uncompress_if_needed(code).expect("runtime blob"));
    });
    let mut blobs = blobs.into_iter();
    shukuzo_test_utils::bench::bench(
        &format!("prepare and serialize the spec {spec} runtime"),
        1,
        || {
            let blob = blobs.next().expect("one tree for each call");
            let version = sc_executor::read_embedded_version(&blob).expect("embedded version");
            (version, serialize(blob))
        },
    );
    let wasm = serialize(RuntimeBlob::uncompress_if_needed(code).expect("runtime blob"));
    let engine = compiled::engine(Some(cache));
    drop(wasmtime::Module::from_binary(&engine, &wasm).expect("cached module"));
    shukuzo_test_utils::bench::bench(
        &format!("load the spec {spec} compiled module without preparation"),
        3,
        || wasmtime::Module::from_binary(&engine, &wasm).expect("cached module"),
    );
}

fn serialize(mut blob: RuntimeBlob) -> Vec<u8> {
    blob.convert_memory_import_into_export().expect("memory");
    blob.setup_memory_according_to_heap_alloc_strategy(HeapAllocStrategy::Static {
        extra_pages: crate::HEAP_PAGES,
    })
    .expect("static heap");
    blob.serialize()
}

/// `code` as the state's `:code` with no `:heappages`.
pub(crate) fn runtime<'a>(code: &'a WrappedRuntimeCode<'_>) -> RuntimeCode<'a> {
    RuntimeCode {
        code_fetcher: code,
        hash: BlakeTwo256::hash(&code.0).as_bytes().to_vec(),
        heap_pages: None,
    }
}

fn core_version<E: CodeExecutor>(
    executor: &E,
    ext: &mut BasicExternalities,
    code: &RuntimeCode<'_>,
) -> Vec<u8> {
    call(executor, ext, code, "Core_version", &[])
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
