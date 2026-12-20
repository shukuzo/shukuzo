//! Calls to the recorded Finney runtimes beside the SDK executor.

use std::borrow::Cow;
use std::collections::BTreeMap;

use sc_executor::{HeapAllocStrategy, WasmExecutor};
use shukuzo_executor::Executor;
use sp_core::traits::{CallContext, CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, BasicExternalities};

use crate::{HostFunctions, recordings};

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

    shukuzo_test_utils::bench::bench("create an executor", 10, || {
        Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).expect("executor")
    });
    shukuzo_test_utils::bench::bench("create the SDK executor", 10, sdk);
    let executor =
        Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).expect("executor");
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
