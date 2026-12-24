//! Recorded Finney state calls over their read proofs beside the SDK executor.

use std::borrow::Cow;

use parity_scale_codec::DecodeAll as _;
use sc_executor::RuntimeVersionOf as _;
use shukuzo_executor::Executor;
use shukuzo_test_utils::vectors;
use sp_core::storage::well_known_keys;
use sp_core::traits::{
    CallContext, CodeExecutor, ReadRuntimeVersionExt, RuntimeCode, WrappedRuntimeCode,
};
use sp_externalities::Extensions;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, Ext, OverlayedChanges, StateMachine, TrieBackend};
use sp_trie::{MemoryDB, StorageProof};

use crate::{Header, runtime};

const CALLS: u32 = 4;
type Recorded = (u32, String, Vec<u8>, StorageProof);
type Backend = TrieBackend<MemoryDB<BlakeTwo256>, BlakeTwo256>;

pub(crate) fn run() {
    let bytes = vectors::protected("shapes/finney/runtime.code");
    let code_hash = BlakeTwo256::hash(&bytes);
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&bytes));
    let headers =
        Vec::<Header>::decode_all(&mut vectors::protected("state-calls/headers.scale").as_slice())
            .unwrap();
    let recorded =
        Vec::<Recorded>::decode_all(&mut vectors::protected("state-calls/calls.scale").as_slice())
            .unwrap();
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk(crate::HEAP_PAGES, crate::KEPT, None);
    for (number, method, params, proof) in recorded {
        let header = headers.iter().find(|header| header.number == number).unwrap();
        let nodes = proof.iter_nodes().count();
        let proof_bytes = proof.iter_nodes().map(Vec::len).sum::<usize>();
        let backend: Backend =
            sp_state_machine::create_proof_check_backend(header.state_root, proof).unwrap();
        assert_eq!(backend.storage_hash(well_known_keys::CODE).unwrap(), Some(code_hash));
        let heap_pages = backend
            .storage(well_known_keys::HEAP_PAGES)
            .unwrap()
            .map(|pages| u64::decode_all(&mut pages.as_slice()).unwrap());
        let runtime =
            RuntimeCode { code_fetcher: &fetcher, hash: code_hash.as_bytes().to_vec(), heap_pages };
        let mut overlay = OverlayedChanges::default();
        let version = executor
            .runtime_version(&mut Ext::new(&mut overlay, &backend, None), &runtime)
            .unwrap();
        let (expected, _) =
            call(&sdk, &backend, &runtime, &method, &params, false, CallContext::Offchain);
        let name = format!(
            "call {method} of Finney spec {} at block {number} with {} argument bytes and {} answer bytes over {nodes} proof nodes in {proof_bytes} proof bytes",
            version.spec_version,
            params.len(),
            expected.len()
        );
        for machine in [false, true] {
            let through = if machine { "through StateMachine" } else { "through CodeExecutor" };
            let ours = || {
                call(
                    &executor,
                    &backend,
                    &runtime,
                    &method,
                    &params,
                    machine,
                    CallContext::Offchain,
                )
            };
            assert_eq!(ours().0, expected);
            let reference =
                || call(&sdk, &backend, &runtime, &method, &params, machine, CallContext::Offchain);
            shukuzo_test_utils::bench::bench(
                &format!("{name} {through} in the executor"),
                CALLS,
                ours,
            );
            shukuzo_test_utils::bench::bench(
                &format!("{name} {through} with the SDK executor"),
                CALLS,
                reference,
            );
        }
    }
}

pub(crate) fn call(
    executor: &impl CodeExecutor,
    backend: &Backend,
    code: &RuntimeCode<'_>,
    method: &str,
    params: &[u8],
    machine: bool,
    context: CallContext,
) -> (Vec<u8>, OverlayedChanges<BlakeTwo256>) {
    let mut overlay = OverlayedChanges::default();
    let mut extensions = Extensions::default();
    extensions.register(ReadRuntimeVersionExt::new(executor.clone()));
    let result = if machine {
        StateMachine::new(
            backend,
            &mut overlay,
            executor,
            method,
            params,
            &mut extensions,
            code,
            context,
        )
        .execute()
        .unwrap()
    } else {
        overlay.enter_runtime().unwrap();
        let result = {
            let mut ext = Ext::new(&mut overlay, backend, Some(&mut extensions));
            executor.call(&mut ext, code, method, params, context).0.unwrap()
        };
        overlay.exit_runtime().unwrap();
        result
    };
    (result, overlay)
}
