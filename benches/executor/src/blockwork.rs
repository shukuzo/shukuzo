//! Recorded Finney blocks over their parent proofs and code substitutes beside the SDK executor.

use std::borrow::Cow;

use parity_scale_codec::Encode;
use sc_executor::RuntimeVersionOf as _;
use shukuzo_executor::Executor;
use sp_core::traits::{CallContext, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::backend::BackendRuntimeCode;
use sp_state_machine::{Ext, OverlayedChanges, TrieBackend};
use sp_trie::MemoryDB;

use crate::{recordings, stateapi, versions};

const CALLS: u32 = 1;

pub(crate) fn run() {
    let recorded = recordings::recordings();
    assert_eq!(recorded.len(), 4);
    let substitutes = recordings::substitutes();
    assert!(recorded.iter().any(|recorded| {
        substitutes.iter().any(|substitute| {
            substitute.spec == recorded.spec && recorded.parent.number >= substitute.first
        })
    }));
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = versions::sdk(crate::KEPT.get() as usize);
    for recorded in recorded {
        let nodes = recorded.proof.iter_nodes().count();
        let proof_bytes = recorded.proof.iter_nodes().map(Vec::len).sum::<usize>();
        let backend: TrieBackend<MemoryDB<BlakeTwo256>, BlakeTwo256> =
            sp_state_machine::create_proof_check_backend(
                recorded.parent.state_root,
                recorded.proof,
            )
            .unwrap();
        let fetcher = BackendRuntimeCode::new(&backend);
        let onchain = fetcher.runtime_code().unwrap();
        let version = |runtime: &RuntimeCode<'_>| {
            let mut overlay = OverlayedChanges::default();
            let mut ext = Ext::new(&mut overlay, &backend, None);
            let version = executor.runtime_version(&mut ext, runtime).unwrap();
            assert_eq!(sdk.runtime_version(&mut ext, runtime).unwrap(), version);
            version
        };
        let onchain_version = version(&onchain);
        assert_eq!(onchain_version.spec_version, recorded.spec);
        let substitute = substitutes
            .iter()
            .find(|substitute| {
                substitute.spec == recorded.spec && recorded.parent.number >= substitute.first
            })
            .map(|substitute| WrappedRuntimeCode(Cow::Borrowed(&substitute.code)));
        let (runtime, version) = match &substitute {
            Some(fetcher) => {
                let runtime = RuntimeCode {
                    code_fetcher: fetcher,
                    hash: BlakeTwo256::hash(&fetcher.0).as_bytes().to_vec(),
                    heap_pages: onchain.heap_pages,
                };
                let version = version(&runtime);
                (runtime, version)
            }
            None => (onchain, onchain_version),
        };
        let mut block = recorded.block;
        assert_ne!(block.header.state_root, recorded.parent.state_root);
        assert_eq!(
            BlakeTwo256::ordered_trie_root(
                block.extrinsics.iter().map(Encode::encode).collect(),
                version.extrinsics_root_state_version()
            ),
            block.header.extrinsics_root
        );
        if matches!(block.header.digest.logs.last(), Some(sp_runtime::DigestItem::Seal(..))) {
            let _ = block.header.digest.logs.pop();
        }
        let encoded = block.encode();
        let placement = if substitute.is_some() {
            "the chain spec code substitute"
        } else {
            "the onchain code"
        };
        let name = format!(
            "execute Finney spec {} block {} of {} extrinsics in {} encoded bytes over {nodes} parent proof nodes in {proof_bytes} proof bytes using {placement}",
            recorded.spec,
            block.header.number,
            block.extrinsics.len(),
            encoded.len()
        );
        let (output, mut overlay) = stateapi::call(
            &sdk,
            &backend,
            &runtime,
            "Core_execute_block",
            &encoded,
            true,
            CallContext::Onchain,
        );
        assert_eq!(output, Vec::<u8>::new());
        let expected = stateapi::effects(&mut overlay);
        assert_eq!(
            overlay
                .drain_storage_changes(&backend, version.state_version())
                .unwrap()
                .transaction_storage_root,
            block.header.state_root
        );
        for machine in [false, true] {
            let through = if machine { "through StateMachine" } else { "through CodeExecutor" };
            let mut ours = || {
                stateapi::call(
                    &executor,
                    &backend,
                    &runtime,
                    "Core_execute_block",
                    &encoded,
                    machine,
                    CallContext::Onchain,
                )
            };
            let mut reference = || {
                stateapi::call(
                    &sdk,
                    &backend,
                    &runtime,
                    "Core_execute_block",
                    &encoded,
                    machine,
                    CallContext::Onchain,
                )
            };
            let operations: [&mut dyn FnMut() -> _; 2] = [&mut ours, &mut reference];
            for operation in operations {
                let (output, mut overlay) = operation();
                assert_eq!(output, Vec::<u8>::new());
                assert_eq!(stateapi::effects(&mut overlay), expected);
                assert_eq!(
                    overlay
                        .drain_storage_changes(&backend, version.state_version())
                        .unwrap()
                        .transaction_storage_root,
                    block.header.state_root
                );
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
