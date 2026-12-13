//! Four Finney runtimes (`runtime-blocks`: the last block each executed, its extrinsics and the
//! read proof of its parent state) through both executors, three calls each: `Core_version`,
//! `Metadata_metadata` and `Core_execute_block`.

use std::borrow::Cow;

use parity_scale_codec::Encode;
use sc_executor::RuntimeVersionOf;
use sp_core::H256;
use sp_core::traits::{
    CallContext, CodeExecutor, ReadRuntimeVersion, ReadRuntimeVersionExt, RuntimeCode,
    WrappedRuntimeCode,
};
use sp_externalities::Extensions;
use sp_runtime::traits::{BlakeTwo256, Hash};
use sp_state_machine::backend::BackendRuntimeCode;
use sp_state_machine::{OverlayedChanges, StateMachine, TrieBackend};
use sp_trie::MemoryDB;

use crate::recordings::{Recorded, Substitute, recordings, substitutes};

/// What one call answered, which both executors must answer byte for byte: its return bytes, the
/// changes it left and their post-state root.
#[derive(Debug, PartialEq)]
struct Answer {
    result: Vec<u8>,
    changes: Changes,
    root: H256,
}

#[derive(Debug, PartialEq)]
struct Changes {
    main: sp_state_machine::StorageCollection,
    child: sp_state_machine::ChildStorageCollection,
    offchain: sp_state_machine::OffchainChangesCollection,
    indexed: String,
}

const CALLS: [&str; 3] = ["Core_version", "Metadata_metadata", "Core_execute_block"];

/// The three calls of `recorded` through `executor`, as the node's history execution runs them:
/// the chain spec's substitute when it applies, the block without its seal, the extensions the node's client registers
/// (`ExecutionExtensions::extensions`: `ReadRuntimeVersionExt` over the executor, which a block
/// setting code reads through), and each call's return bytes, changes and their post-state root.
/// The block's extrinsics root is checked under the version the block executes.
fn answer<E: CodeExecutor + RuntimeVersionOf + ReadRuntimeVersion + Clone + 'static>(
    executor: &E,
    recorded: &Recorded,
    substitutes: &[Substitute],
) -> ([Answer; 3], Option<Vec<u8>>) {
    let backend: TrieBackend<MemoryDB<BlakeTwo256>, BlakeTwo256> =
        sp_state_machine::create_proof_check_backend(
            recorded.parent.state_root,
            recorded.proof.clone(),
        )
        .expect("recorded proof");
    let code = BackendRuntimeCode::new(&backend);
    let onchain = code.runtime_code().expect("recorded :code");
    let version = |runtime: &RuntimeCode<'_>| {
        executor
            .runtime_version(
                &mut sp_state_machine::Ext::new(&mut OverlayedChanges::default(), &backend, None),
                runtime,
            )
            .expect("runtime version")
    };
    let onchain_version = version(&onchain);
    assert_eq!(onchain_version.spec_version, recorded.spec);
    let fetcher = substitutes
        .iter()
        .find(|substitute| {
            substitute.spec == recorded.spec && recorded.parent.number >= substitute.first
        })
        .map(|substitute| WrappedRuntimeCode(Cow::Borrowed(&substitute.code)));
    let (runtime, version) = match &fetcher {
        Some(fetcher) => {
            let runtime = RuntimeCode {
                code_fetcher: fetcher,
                hash: <BlakeTwo256 as Hash>::hash(&fetcher.0).as_bytes().to_vec(),
                heap_pages: onchain.heap_pages,
            };
            let version = version(&runtime);
            (runtime, version)
        }
        None => (onchain, onchain_version),
    };
    assert_eq!(
        <BlakeTwo256 as Hash>::ordered_trie_root(
            recorded.block.extrinsics.iter().map(Encode::encode).collect(),
            version.extrinsics_root_state_version(),
        ),
        recorded.block.header.extrinsics_root,
        "spec {}: extrinsics root",
        recorded.spec
    );
    let mut block = recorded.block.clone();
    if matches!(block.header.digest.logs.last(), Some(sp_runtime::DigestItem::Seal(..))) {
        let _ = block.header.digest.logs.pop();
    }
    let block = block.encode();
    let call = |method: &str, data: &[u8]| {
        let mut overlay = OverlayedChanges::default();
        let mut extensions = Extensions::default();
        extensions.register(ReadRuntimeVersionExt::new(executor.clone()));
        let mut machine = StateMachine::new(
            &backend,
            &mut overlay,
            executor,
            method,
            data,
            &mut extensions,
            &runtime,
            CallContext::Onchain,
        );
        let result = machine.execute();
        drop(machine);
        let result = match result {
            Ok(result) => result,
            Err(error) => panic!("spec {}: {method}: {error}", recorded.spec),
        };
        let changes =
            overlay.drain_storage_changes(&backend, version.state_version()).expect("call changes");
        Answer {
            result,
            root: changes.transaction_storage_root,
            changes: Changes {
                main: changes.main_storage_changes,
                child: changes.child_storage_changes,
                offchain: changes.offchain_storage_changes,
                indexed: format!("{:?}", changes.transaction_index_changes),
            },
        }
    };
    let answers = [call(CALLS[0], &[]), call(CALLS[1], &[]), call(CALLS[2], &block)];
    (answers, fetcher.as_ref().map(|_| runtime.hash))
}

/// Every recorded runtime's answers through Shukuzo's executor equal the SDK executor's, each
/// block's post-state root equal to its header's, one of them under the chain spec's substitute.
#[test]
fn runtimes_answer_as_the_sdk() {
    let substitutes = substitutes();
    let recordings = recordings();
    let mut substituted = false;
    let (sdk, ours) = (crate::sdk(), crate::ours());
    for recorded in &recordings {
        let (answers, selected) = answer(&sdk, recorded, &substitutes);
        assert_eq!(
            answers[2].root, recorded.block.header.state_root,
            "spec {}: post-state root",
            recorded.spec
        );
        if let Some(hash) = &selected {
            assert!(substitutes.iter().any(|substitute| {
                substitute.spec == recorded.spec
                    && substitute.first <= recorded.parent.number
                    && <BlakeTwo256 as Hash>::hash(&substitute.code).as_bytes() == hash.as_slice()
            }));
            substituted = true;
        }
        assert_eq!(
            answer(&ours, recorded, &substitutes),
            (answers, selected),
            "spec {}: answers",
            recorded.spec
        );
    }
    assert!(substituted, "a recorded block executes under an eligible substitute");
}
