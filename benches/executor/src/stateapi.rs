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

use crate::{Header, versions};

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
    assert_eq!(headers[1].parent_hash, headers[0].hash());
    let recorded =
        Vec::<Recorded>::decode_all(&mut vectors::protected("state-calls/calls.scale").as_slice())
            .unwrap();
    assert_eq!(recorded.len(), 25);
    let answers: serde_json::Value =
        serde_json::from_slice(&vectors::protected("runtime-calls/calls.json")).unwrap();
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = versions::sdk(crate::KEPT.get() as usize);
    for (number, method, params, proof) in recorded {
        let header = headers.iter().find(|header| header.number == number).unwrap();
        let answer = answers["calls"]
            .as_array()
            .unwrap()
            .iter()
            .find(|answer| {
                answer["block_number"] == number
                    && answer["method"] == method
                    && hex_bytes(answer["params_hex"].as_str().unwrap()) == params
            })
            .unwrap();
        assert_eq!(format!("{:?}", header.hash()), answer["block_hash"].as_str().unwrap());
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
        assert_eq!(version.spec_version, 447);
        assert_eq!(
            sdk.runtime_version(&mut Ext::new(&mut overlay, &backend, None), &runtime).unwrap(),
            version
        );
        let (expected, mut changes) =
            call(&sdk, &backend, &runtime, &method, &params, false, CallContext::Offchain);
        match answer["response_hex"].as_str() {
            Some(bytes) => assert_eq!(expected, hex_bytes(bytes)),
            None => {
                assert_eq!(answer["response_bytes"], expected.len());
                assert_eq!(
                    answer["response_sha256"],
                    hex::encode(sp_crypto_hashing::sha2_256(&expected))
                );
            }
        }
        let name = format!(
            "call {method} of Finney spec {} at block {number} with {} argument bytes and {} answer bytes over {nodes} proof nodes in {proof_bytes} proof bytes",
            version.spec_version,
            params.len(),
            expected.len()
        );
        let expected_changes = effects(&mut changes);
        for machine in [false, true] {
            let through = if machine { "through StateMachine" } else { "through CodeExecutor" };
            let mut ours = || {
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
            let mut reference =
                || call(&sdk, &backend, &runtime, &method, &params, machine, CallContext::Offchain);
            let operations: [&mut dyn FnMut() -> _; 2] = [&mut ours, &mut reference];
            for operation in operations {
                let (actual, mut overlay) = operation();
                assert_eq!(actual, expected, "{method}: return bytes");
                assert_eq!(effects(&mut overlay), expected_changes, "{method}: storage changes");
            }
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

fn hex_bytes(bytes: &str) -> Vec<u8> {
    hex::decode(bytes.strip_prefix("0x").unwrap()).unwrap()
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

#[derive(Debug, PartialEq)]
pub(crate) struct Effects {
    main: sp_state_machine::StorageCollection,
    child: sp_state_machine::ChildStorageCollection,
    offchain: sp_state_machine::OffchainChangesCollection,
    indexed: String,
}

pub(crate) fn effects(overlay: &mut OverlayedChanges<BlakeTwo256>) -> Effects {
    let keys: Vec<_> = overlay.changes().map(|(key, _)| key.clone()).collect();
    let children: Vec<_> = overlay
        .children()
        .map(|(values, info)| {
            (info.clone(), values.map(|(key, _)| key.clone()).collect::<Vec<_>>())
        })
        .collect();
    let mut main = keys
        .into_iter()
        .map(|key| {
            let value = overlay.storage(&key).unwrap().map(<[u8]>::to_vec);
            (key, value)
        })
        .collect::<sp_state_machine::StorageCollection>();
    main.sort_unstable_by(|first, second| first.0.cmp(&second.0));
    let mut child = children
        .into_iter()
        .map(|(info, keys)| {
            let mut values = keys
                .into_iter()
                .map(|key| {
                    let value = overlay.child_storage(&info, &key).unwrap().map(<[u8]>::to_vec);
                    (key, value)
                })
                .collect::<sp_state_machine::StorageCollection>();
            values.sort_unstable_by(|first, second| first.0.cmp(&second.0));
            (info.storage_key().to_vec(), values)
        })
        .collect::<sp_state_machine::ChildStorageCollection>();
    child.sort_unstable_by(|first, second| first.0.cmp(&second.0));
    let mut offchain = overlay
        .offchain()
        .clone()
        .into_iter()
        .collect::<sp_state_machine::OffchainChangesCollection>();
    offchain.sort_unstable_by(|first, second| first.0.cmp(&second.0));
    Effects { main, child, offchain, indexed: format!("{:?}", overlay.transaction_index_ops()) }
}
