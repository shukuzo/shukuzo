//! Recorded Finney blocks over their parent proofs and code substitutes beside the SDK executor.

use std::borrow::Cow;

use parity_scale_codec::Encode as _;
use sc_executor::RuntimeVersionOf as _;
use shukuzo_executor::Executor;
use sp_core::traits::{CallContext, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::backend::BackendRuntimeCode;
use sp_state_machine::{Ext, OverlayedChanges, TrieBackend};
use sp_trie::MemoryDB;

use crate::{recordings, runtime, stateapi};

const CALLS: u32 = 1;

pub(crate) fn run() {
    let recorded = recordings::recordings();
    let substitutes = recordings::substitutes();
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk(crate::HEAP_PAGES, crate::KEPT, None);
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
            executor.runtime_version(&mut ext, runtime).unwrap()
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
        let (_, mut overlay) = stateapi::call(
            &executor,
            &backend,
            &runtime,
            "Core_execute_block",
            &encoded,
            true,
            CallContext::Onchain,
        );
        assert_eq!(
            overlay
                .drain_storage_changes(&backend, version.state_version())
                .unwrap()
                .transaction_storage_root,
            block.header.state_root
        );
        for machine in [false, true] {
            let through = if machine { "through StateMachine" } else { "through CodeExecutor" };
            let ours = || {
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
            let reference = || {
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
