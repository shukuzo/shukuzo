//! Cold preparation of every recorded runtime beside the SDK and Wasmtime compiler component.

use sc_executor::RuntimeVersionOf as _;
use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_executor_common::wasm_runtime::HeapAllocStrategy;
use shukuzo_executor::Executor;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, BasicExternalities};

use crate::{compiled, recordings, versions};

const CALLS: u32 = 1;

pub(crate) struct RecordedCode {
    pub spec: u32,
    pub form: &'static str,
    pub bytes: Vec<u8>,
}

pub(crate) fn codes() -> Vec<RecordedCode> {
    let mut output = Vec::new();
    for recorded in recordings::recordings() {
        let backend = sp_state_machine::create_proof_check_backend::<BlakeTwo256>(
            recorded.parent.state_root,
            recorded.proof,
        )
        .unwrap();
        output.push(RecordedCode {
            spec: recorded.spec,
            form: "onchain",
            bytes: backend.storage(sp_core::storage::well_known_keys::CODE).unwrap().unwrap(),
        });
    }
    for substitute in recordings::substitutes() {
        output.push(RecordedCode {
            spec: substitute.spec,
            form: "chain spec substitute",
            bytes: substitute.code,
        });
    }
    output
}

pub(crate) fn run() {
    for recorded in codes() {
        let blob = RuntimeBlob::uncompress_if_needed(&recorded.bytes).unwrap();
        let embedded = sc_executor::read_embedded_version(&blob).unwrap();
        let mut transformed = blob;
        transformed.convert_memory_import_into_export().unwrap();
        transformed
            .setup_memory_according_to_heap_alloc_strategy(HeapAllocStrategy::Static {
                extra_pages: crate::HEAP_PAGES,
            })
            .unwrap();
        let wasm = transformed.serialize();
        let code_bytes = recorded.bytes.len();
        let source = versions::Code::new(recorded.bytes);
        let code = source.runtime();
        let form = if embedded.is_some() { "embedded metadata" } else { "Core_version" };
        let name = format!(
            "prepare the recorded Finney spec {} {} runtime from {code_bytes} code bytes through {form} with {HEAP_PAGES} extra heap pages",
            recorded.spec,
            recorded.form,
            HEAP_PAGES = crate::HEAP_PAGES
        );
        let mut owners: Vec<_> =
            (0..CALLS + 2).map(|_| versions::sdk(crate::KEPT.get() as usize)).collect();
        let mut sdk_prepare = || {
            let executor = owners.pop().unwrap();
            let mut ext = BasicExternalities::new_empty();
            let version = executor.runtime_version(&mut ext, &code).unwrap();
            (executor, version)
        };
        let (_, expected) = sdk_prepare();
        assert_eq!(expected.spec_version, recorded.spec);
        shukuzo_test_utils::bench::bench(
            &format!("{name} with a fresh SDK executor"),
            CALLS,
            sdk_prepare,
        );

        let mut owners: Vec<_> = (0..CALLS + 2)
            .map(|_| Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap())
            .collect();
        let mut prepare = || {
            let executor = owners.pop().unwrap();
            let mut ext = BasicExternalities::new_empty();
            let version = executor.runtime_version(&mut ext, &code).unwrap();
            (executor, version)
        };
        let (_, version) = prepare();
        assert_eq!(version, expected);
        shukuzo_test_utils::bench::bench(&format!("{name} with a fresh executor"), CALLS, prepare);

        let mut engines: Vec<_> = (0..=CALLS).map(|_| compiled::engine()).collect();
        let compile = || {
            let engine = engines.pop().unwrap();
            let module = wasmtime::Module::new(&engine, &wasm).unwrap();
            (engine, module)
        };
        shukuzo_test_utils::bench::bench(
            &format!(
                "compile the Wasmtime module component for Finney spec {} {} in {} serialized bytes",
                recorded.spec,
                recorded.form,
                wasm.len()
            ),
            CALLS,
            compile,
        );
    }
}
