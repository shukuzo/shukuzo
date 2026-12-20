//! The public SDK block builder over the node's client, pool and ordinary own-block import.

use std::sync::Arc;

use parity_scale_codec::Encode;
use sc_block_builder::BlockBuilderBuilder;
use sc_client_api::{
    BlockBackend as _, CallExecutor as _, ExecutorProvider as _, HeaderBackend as _,
};
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
};
use sc_transaction_pool_api::{
    ChainEvent, InPoolTransaction as _, MaintainedTransactionPool as _, TransactionPool as _,
};
use shukuzo_core::block::Block;
use shukuzo_node::service;
use shukuzo_test_support::generated::development;
use shukuzo_test_support::history;
use shukuzo_test_utils::{process, wait};
use sp_consensus::BlockOrigin;
use sp_core::traits::CallContext;
use sp_inherents::InherentDataProvider as _;
use sp_runtime::ExtrinsicInclusionMode;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::TransactionSource;
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;

use crate::node::Mortal as _;

#[derive(Clone, Copy)]
enum Change {
    HeaderRoot,
    Storage,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_proposed_block_imports_its_header_body_and_extrinsic_state() {
    shukuzo_test_support::levels::levels();
    for change in [None, Some(Change::HeaderRoot), Some(Change::Storage)] {
        for (value, timestamp) in [(37_u32, 6000_u64), (91, 12000)] {
            let directory = shukuzo_test_utils::directory::scratch();
            let (store, mut partial) =
                crate::client::start(directory.path(), &development::document());
            let standing = || {
                let info = partial.parts.client.info();
                format!("best {}, finalized {}", info.best_number, info.finalized_number)
            };
            let mut failed = async || {
                tokio::select! {
                    failure = crate::node::failed(&store) => failure,
                    ended = partial.task_manager.died() => ended,
                }
            };
            let parent = store.chain().genesis().clone();
            let parent_state = partial.parts.client.state_at(parent.hash()).unwrap();
            assert_eq!(parent_state.storage(development::VALUE).unwrap(), None);
            let before = shukuzo_store::sync::testing::counts(&store).root_updates;
            let mut built = {
                let parent = partial.parts.client.info().best_hash;
                let pool = Arc::clone(&partial.parts.transaction_pool);
                wait::value(
                    "the transaction pool maintains the proposed block's parent",
                    process::PROGRESS,
                    standing,
                    failed(),
                    pool.maintain(ChainEvent::NewBestBlock { hash: parent, tree_route: None }),
                )
                .await;
                let extrinsic = development::extrinsic(value);
                let hash = wait::value(
                    "the transaction pool accepts the proposed block's call",
                    process::PROGRESS,
                    standing,
                    failed(),
                    pool.submit_one(parent, TransactionSource::External, extrinsic.clone()),
                )
                .await
                .unwrap();
                let mut ready = wait::value(
                    "the proposed block's ready transactions are available",
                    process::PROGRESS,
                    standing,
                    failed(),
                    pool.ready_at(parent),
                )
                .await;
                let transaction = ready.next().expect("the submitted call is ready at genesis");
                assert_eq!(transaction.hash(), &hash);
                assert_eq!(transaction.data().as_ref(), &extrinsic);
                assert!(ready.next().is_none());
                let data = sp_timestamp::InherentDataProvider::new(timestamp.into())
                    .create_inherent_data()
                    .await
                    .unwrap();
                let mut builder = BlockBuilderBuilder::<Block, _>::new(&*partial.parts.client)
                    .on_parent_block(parent)
                    .fetch_parent_block_number(&*partial.parts.client)
                    .unwrap()
                    .with_inherent_digests(history::digest(timestamp / 6000))
                    .build()
                    .unwrap();
                assert_eq!(
                    builder.extrinsic_inclusion_mode(),
                    ExtrinsicInclusionMode::AllExtrinsics
                );
                let inherents = builder.create_inherents(data).unwrap();
                let timestamp_call = sp_runtime::OpaqueExtrinsic::from_bytes(
                    &[vec![0], timestamp.encode()].concat().encode(),
                )
                .unwrap();
                assert_eq!(inherents, vec![timestamp_call.clone()]);
                for inherent in inherents {
                    builder.push(inherent).unwrap();
                }
                builder.push(transaction.data().as_ref().clone()).unwrap();
                let built = builder.build().unwrap();
                assert_eq!(built.block.extrinsics, vec![timestamp_call, extrinsic]);
                assert_eq!(built.block.header.parent_hash, parent);
                assert_eq!(built.block.header.number, 1);
                assert_eq!(
                    built.block.header.extrinsics_root,
                    BlakeTwo256::ordered_trie_root(
                        built.block.extrinsics.iter().map(Encode::encode).collect(),
                        StateVersion::V0,
                    ),
                );
                assert_eq!(
                    built.storage_changes.transaction_storage_root,
                    built.block.header.state_root
                );
                let code = partial
                    .parts
                    .client
                    .state_at(parent)
                    .unwrap()
                    .storage(sp_storage::well_known_keys::CODE)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    built.block.header.state_root,
                    BlakeTwo256::trie_root(
                        vec![
                            (sp_storage::well_known_keys::CODE.to_vec(), code),
                            (development::TIMESTAMP.to_vec(), timestamp.encode()),
                            (development::VALUE.to_vec(), value.encode()),
                        ],
                        StateVersion::V1,
                    ),
                    "the runtime root commits only genesis and the two applied calls",
                );
                assert!(built.proof.is_none());
                built
            };
            assert_eq!(shukuzo_store::sync::testing::counts(&store).root_updates - before, 1);
            let original = built.block.clone();
            match change {
                Some(Change::HeaderRoot) => {
                    built.block.header.state_root = sp_core::H256::repeat_byte(42)
                }
                Some(Change::Storage) => {
                    built
                        .storage_changes
                        .main_storage_changes
                        .iter_mut()
                        .find(|(key, _)| key.as_slice() == development::VALUE)
                        .unwrap()
                        .1 = Some((value + 1).encode());
                }
                None => {}
            }
            let hash = built.block.header.hash();
            let _ = partial
                .parts
                .client
                .executor()
                .call(parent.hash(), "Core_execute_block", &original.encode(), CallContext::Onchain)
                .unwrap_err();
            let updates = shukuzo_store::sync::testing::counts(&store).root_updates;
            let import = partial.parts.consensus.clone();
            let mut params = BlockImportParams::new(BlockOrigin::Own, built.block.header);
            params.body = Some(built.block.extrinsics);
            params.state_action = StateAction::ApplyChanges(sc_consensus::StorageChanges::Changes(
                built.storage_changes,
            ));
            params.fork_choice = Some(ForkChoiceStrategy::LongestChain);
            let imported = wait::value(
                "the proposed block's import returns its result",
                process::PROGRESS,
                standing,
                failed(),
                import.import_block(params),
            )
            .await;
            drop(import);
            assert_eq!(
                shukuzo_store::sync::testing::counts(&store).root_updates - updates,
                1,
                "one store verification update per import"
            );
            assert_eq!(shukuzo_store::sync::testing::counts(&store).active_preparations, 0);
            assert_eq!(shukuzo_store::sync::testing::counts(&store).root_results_held, 0);
            if change.is_some() {
                let error = imported.unwrap_err().to_string();
                assert!(error.contains("state root at block 1"), "{error}");
                assert!(partial.parts.client.header(hash).unwrap().is_none());
                assert!(partial.parts.client.block_body(hash).unwrap().is_none());
                let _ = partial.parts.client.state_at(hash).unwrap_err();
                assert_eq!(partial.parts.client.info().best_hash, parent.hash());
            } else {
                assert!(matches!(imported.unwrap(), ImportResult::Imported(_)));
                assert_eq!(partial.parts.client.info().best_hash, hash);
                assert_eq!(
                    partial.parts.client.header(hash).unwrap(),
                    Some(original.header.clone())
                );
                assert_eq!(
                    partial.parts.client.block_body(hash).unwrap(),
                    Some(original.extrinsics)
                );
                let state = partial.parts.client.state_at(hash).unwrap();
                assert_eq!(*state.root(), original.header.state_root);
                assert_eq!(state.storage(development::VALUE).unwrap(), Some(value.encode()));
                assert_eq!(
                    state.storage(development::TIMESTAMP).unwrap(),
                    Some(timestamp.encode())
                );
            }
            assert_eq!(partial.parts.client.info().finalized_hash, parent.hash());
            assert_eq!(parent_state.storage(development::VALUE).unwrap(), None);
            assert_eq!(parent_state.storage(development::TIMESTAMP).unwrap(), None);
            assert_eq!(*parent_state.root(), parent.state_root);
            drop(parent_state);
            let service::Service { task_manager, parts } = partial;
            drop(parts);
            shukuzo_test_support::service::shutdown(task_manager).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_warp_authority_starts_before_genesis_state_and_keeps_its_worker_key() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = development::document();
    let key = sp_core::crypto::KeyTypeId(*b"drnd");
    let mut keys = Vec::new();
    for _ in 0..2 {
        let (mut config, command) = crate::node::configuration(
            &document,
            directory.path(),
            &["--sync=warp", "--state-pruning=32"],
            32,
        );
        config.role = sc_service::config::Role::Authority;
        config.offchain_worker.enabled = true;
        let (store, genesis) = crate::node::store(&config, &command, &document).unwrap();
        let closed = store.closed();
        let partial = service::new_partial(&config, store, genesis).unwrap();
        assert!(partial.parts.client.info().finalized_state.is_none());
        let keystore = partial.parts.keystore_container.keystore();
        assert_eq!(keystore.sr25519_public_keys(key), keys);
        let listeners = crate::rpc::rpc_listeners(&config, command.run());
        let width = listeners.width();
        let (serving_listeners, p2p_flag) = listeners.release();
        drop(serving_listeners);
        let (service::Started { task_manager, shutdown, network: _ }, boundary) =
            service::start(p2p_flag, width, config, partial, &service::Moment::now(), None)
                .map_err(|failure| failure.error)
                .unwrap();
        drop(boundary);
        if keys.is_empty() {
            keys = keystore.sr25519_public_keys(key);
            assert_eq!(keys.len(), 1);
        } else {
            assert_eq!(keystore.sr25519_public_keys(key), keys);
        }
        let _ = wait::completed("the authority stops", shutdown(task_manager)).await.unwrap();
        shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
    }
}
