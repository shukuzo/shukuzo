//! Transaction submission through the node's assembled JSON-RPC and transaction pool.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use parity_scale_codec::Encode as _;
use sc_block_builder::BlockBuilderBuilder;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::{Finalizer as _, HeaderBackend as _};
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
};
use sc_transaction_pool_api::{
    ChainEvent, InPoolTransaction as _, MaintainedTransactionPool as _, TransactionPool as _,
    TransactionStatus,
};
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use shukuzo_test_support::generated::development;
use shukuzo_test_support::{history, runtime};
use sp_api::ProvideRuntimeApi as _;
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_inherents::InherentDataProvider as _;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidity,
};
use sp_state_machine::{Backend as _, InMemoryBackend};
use sp_storage::{StateVersion, well_known_keys};
use sp_transaction_pool::runtime_api::TaggedTransactionQueue as _;
use substrate_prometheus_endpoint::Registry;

use crate::rpc::Node;

impl Node {
    async fn direct(&self, method: &str, params: Value) -> Value {
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
        let (answer, _) = self
            .wait(&format!("RPC {method} answers"), self.rpc.handlers().rpc_query(&request))
            .await
            .unwrap();
        serde_json::from_str(&answer).unwrap()
    }

    async fn maintain(&self, hash: H256) {
        self.wait(
            &format!("the transaction pool maintains block {hash:?}"),
            self.pool.maintain(ChainEvent::NewBestBlock { hash, tree_route: None }),
        )
        .await;
    }

    async fn include(&self, extrinsic: OpaqueExtrinsic) -> H256 {
        let info = self.client.info();
        let parent = info.best_hash;
        let slot = u64::from(info.best_number + 1);
        let timestamp = slot * 6000;
        let data = sp_timestamp::InherentDataProvider::new(timestamp.into())
            .create_inherent_data()
            .await
            .unwrap();
        let mut builder = BlockBuilderBuilder::<Block, _>::new(&*self.client)
            .on_parent_block(parent)
            .fetch_parent_block_number(&*self.client)
            .unwrap()
            .with_inherent_digests(history::digest(slot))
            .build()
            .unwrap();
        for inherent in builder.create_inherents(data).unwrap() {
            builder.push(inherent).unwrap();
        }
        builder.push(extrinsic.clone()).unwrap();
        let built = builder.build().unwrap();
        assert_eq!(built.block.extrinsics.len(), 2);
        assert_eq!(built.block.extrinsics[1], extrinsic);
        let hash = built.block.header.hash();
        let mut params = BlockImportParams::new(BlockOrigin::Own, built.block.header);
        params.body = Some(built.block.extrinsics);
        params.state_action =
            StateAction::ApplyChanges(sc_consensus::StorageChanges::Changes(built.storage_changes));
        params.fork_choice = Some(ForkChoiceStrategy::LongestChain);
        let import = self.consensus.clone();
        let imported = self
            .wait(
                &format!("the block containing the transaction is imported: {hash:?}"),
                import.import_block(params),
            )
            .await
            .unwrap();
        assert!(matches!(imported, ImportResult::Imported(_)));
        assert_eq!(self.client.info().best_hash, hash);
        hash
    }

    fn validation_block(&self, validity: TransactionValidity) -> H256 {
        let parent = self.store.chain().genesis().clone();
        let code = runtime::module(&[
            (
                "Core_version",
                runtime::version(
                    "development",
                    2,
                    1,
                    &[("Core", 5), ("Metadata", 1), ("TaggedTransactionQueue", 3)],
                )
                .encode(),
            ),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
            ("TaggedTransactionQueue_validate_transaction", validity.encode()),
        ]);
        let state = InMemoryBackend::<BlakeTwo256>::from((
            BTreeMap::from([(well_known_keys::CODE.to_vec(), development::code())]),
            StateVersion::V1,
        ));
        let (root, transaction) = state.storage_root(
            [(well_known_keys::CODE, Some(code.as_slice()))].into_iter(),
            StateVersion::V1,
        );
        let header = history::child(&parent, root);
        let hash = header.hash();
        let mut operation = self.store.begin_operation().unwrap();
        self.store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction).unwrap();
        operation
            .update_storage(vec![(well_known_keys::CODE.to_vec(), Some(code))], Vec::new())
            .unwrap();
        operation
            .set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        self.store.commit_operation(operation).unwrap();
        assert_eq!(self.client.info().best_hash, hash);
        hash
    }
}

async fn event(node: &Node, watch: &mut jsonrpsee::core::server::Subscription) -> Value {
    let (event, id) = node
        .wait("the transaction subscription reports its next status", watch.next::<Value>())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&id, watch.subscription_id());
    event
}

fn revalidations(registry: &Registry) -> u64 {
    registry
        .gather()
        .into_iter()
        .find(|family| {
            family.get_name() == "substrate_sub_txpool_view_revalidation_duration_seconds"
        })
        .unwrap()
        .get_metric()
        .iter()
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submit_extrinsic_returns_its_sdk_hash_and_pending_bytes() {
    shukuzo_test_support::levels::levels();
    let directory = shukuzo_test_utils::directory::scratch();
    let registry = Registry::new();
    let node = crate::rpc::start(
        directory.path(),
        &development::document(),
        &["--sync=full"],
        Some(registry.clone()),
    );
    let at = node.client.info().best_hash;
    assert_eq!(at, node.client.info().genesis_hash);
    node.maintain(at).await;
    let extrinsic = development::extrinsic(37);
    let validity = node
        .client
        .runtime_api()
        .validate_transaction(at, TransactionSource::External, extrinsic.clone(), at)
        .unwrap()
        .unwrap();
    assert!(validity.propagate);
    assert_eq!(validity.requires, Vec::<Vec<u8>>::new());
    assert_ne!(validity.provides, Vec::<Vec<u8>>::new());
    assert!(node.pool.status().is_empty());
    assert_eq!(
        node.direct("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": []}),
    );

    let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
    let expected = BlakeTwo256::hash_of(&extrinsic);
    assert_eq!(
        node.direct("author_submitExtrinsic", json!([bytes])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": expected}),
    );
    assert_eq!(node.pool.status().ready, 1);
    assert_eq!(node.pool.status().future, 0);
    assert_eq!(
        node.direct("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": [bytes]}),
    );
    let invalid: TransactionValidity = Err(InvalidTransaction::BadProof.into());
    let next = node.validation_block(invalid.clone());
    assert_eq!(
        node.client
            .runtime_api()
            .validate_transaction(next, TransactionSource::External, extrinsic, next)
            .unwrap(),
        invalid,
    );
    node.maintain(at).await;
    let before = revalidations(&registry);
    node.maintain(next).await;
    shukuzo_test_utils::wait::eventually(
        "transaction revalidation completed",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} revalidations; expected above {before}", revalidations(&registry)),
        node.ended.clone(),
        async || revalidations(&registry) > before,
    )
    .await;
    node.maintain(next).await;
    assert!(node.pool.status().is_empty());
    assert_eq!(
        node.direct("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": []}),
    );
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_extrinsic_returns_the_sdk_code_message_and_data() {
    shukuzo_test_support::levels::levels();
    for invalid in
        [InvalidTransaction::BadProof, InvalidTransaction::Custom(17), InvalidTransaction::Payment]
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let node =
            crate::rpc::start(directory.path(), &development::document(), &["--sync=full"], None);
        let validity: TransactionValidity = Err(invalid.into());
        let at = node.validation_block(validity.clone());
        node.maintain(at).await;
        let extrinsic = development::extrinsic(37);
        assert_eq!(
            node.client
                .runtime_api()
                .validate_transaction(at, TransactionSource::External, extrinsic.clone(), at)
                .unwrap(),
            validity,
        );
        let expected =
            jsonrpsee::types::ErrorObjectOwned::from(sc_rpc_api::author::error::Error::Pool(
                sc_transaction_pool_api::error::Error::InvalidTransaction(invalid),
            ));
        assert_eq!(expected.code(), 1010);
        assert_eq!(expected.message(), "Invalid Transaction");
        let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
        assert_eq!(
            node.direct("author_submitExtrinsic", json!([bytes])).await,
            json!({"jsonrpc": "2.0", "id": 1, "error": expected}),
        );
        assert!(node.pool.status().is_empty());
        assert_eq!(
            node.direct("author_pendingExtrinsics", json!([])).await,
            json!({"jsonrpc": "2.0", "id": 1, "result": []}),
        );
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submit_extrinsic_accepts_an_active_fork_when_best_rejects_it() {
    shukuzo_test_support::levels::levels();
    let directory = shukuzo_test_utils::directory::scratch();
    let node =
        crate::rpc::start(directory.path(), &development::document(), &["--sync=full"], None);
    let genesis = node.client.info().genesis_hash;
    let extrinsic = development::extrinsic(37);
    let valid = node
        .client
        .runtime_api()
        .validate_transaction(genesis, TransactionSource::External, extrinsic.clone(), genesis)
        .unwrap()
        .unwrap();
    let fork = node.validation_block(Ok(valid.clone()));
    node.maintain(fork).await;
    let invalid: TransactionValidity = Err(InvalidTransaction::BadProof.into());
    let best = node.validation_block(invalid.clone());
    node.maintain(best).await;
    assert_ne!(fork, best);
    assert_eq!(node.client.info().best_hash, best);
    for (at, expected) in [(fork, Ok(valid)), (best, invalid)] {
        assert_eq!(
            node.client
                .runtime_api()
                .validate_transaction(at, TransactionSource::External, extrinsic.clone(), at)
                .unwrap(),
            expected,
        );
    }

    let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
    let hash = BlakeTwo256::hash_of(&extrinsic);
    assert_eq!(
        node.direct("author_submitExtrinsic", json!([bytes])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": hash}),
    );
    let pool = Arc::clone(&node.pool);
    let mut ready =
        node.wait("the active fork's ready transactions are available", pool.ready_at(fork)).await;
    let transaction = ready.next().unwrap();
    assert_eq!(transaction.hash(), &hash);
    assert_eq!(transaction.data().as_ref(), &extrinsic);
    assert!(ready.next().is_none());
    assert_eq!(
        node.direct("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": []}),
    );
    drop((ready, transaction, pool));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_reports_ready_inclusion_and_finality_in_sdk_order() {
    shukuzo_test_support::levels::levels();
    let directory = shukuzo_test_utils::directory::scratch();
    let node =
        crate::rpc::start(directory.path(), &development::document(), &["--sync=full"], None);
    node.maintain(node.client.info().best_hash).await;
    let extrinsic = development::extrinsic(37);
    let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
    let rpc = node.rpc.handlers().handle();
    let mut watch = node
        .wait(
            "the transaction submission subscription is accepted",
            rpc.subscribe("author_submitAndWatchExtrinsic", jsonrpsee::rpc_params![bytes], 16),
        )
        .await
        .unwrap();
    let ready = event(&node, &mut watch).await;
    assert_eq!(ready, serde_json::to_value(TransactionStatus::<H256, H256>::Ready).unwrap(),);
    let hash = node.include(extrinsic).await;
    let included = event(&node, &mut watch).await;
    assert_eq!(
        included,
        serde_json::to_value(TransactionStatus::<H256, H256>::InBlock((hash, 1))).unwrap(),
    );
    node.client.finalize_block(hash, None, true).unwrap();
    let finalized = event(&node, &mut watch).await;
    assert_eq!(
        finalized,
        serde_json::to_value(TransactionStatus::<H256, H256>::Finalized((hash, 1))).unwrap(),
    );
    assert_eq!(node.client.info().finalized_hash, hash);
    assert!(
        node.wait("the finalized transaction subscription ends", watch.next::<Value>())
            .await
            .is_none(),
    );
    drop((watch, rpc));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finalized_submissions_release_their_transaction_owners() {
    shukuzo_test_support::levels::levels();
    let directory = shukuzo_test_utils::directory::scratch();
    let node =
        crate::rpc::start(directory.path(), &development::document(), &["--sync=full"], None);
    node.maintain(node.client.info().best_hash).await;
    let mut transactions: Vec<Weak<OpaqueExtrinsic>> = Vec::new();
    let owners = |transactions: &[Weak<OpaqueExtrinsic>]| -> usize {
        transactions.iter().map(Weak::strong_count).sum()
    };
    assert!(node.pool.status().is_empty());
    let rpc = node.rpc.handlers().handle();
    for value in 1..=16 {
        let extrinsic = development::extrinsic(value);
        let hash = BlakeTwo256::hash_of(&extrinsic);
        let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
        let mut watch = node
            .wait(
                "the transaction submission subscription is accepted",
                rpc.subscribe("author_submitAndWatchExtrinsic", jsonrpsee::rpc_params![bytes], 16),
            )
            .await
            .unwrap();
        let ready = event(&node, &mut watch).await;
        assert_eq!(ready, serde_json::to_value(TransactionStatus::<H256, H256>::Ready).unwrap());
        let transaction = node.pool.ready_transaction(&hash).unwrap();
        transactions.push(Arc::downgrade(transaction.data()));
        drop(transaction);
        assert_ne!(owners(&transactions), 0);
        let block = node.include(extrinsic).await;
        node.client.finalize_block(block, None, true).unwrap();
        // An update after `Ready` reaches the subscription once the serving process has taken the
        // promotion, so the next request confirms it and the ready log holds only the newest.
        while node
            .wait("the finalized transaction subscription ends", watch.next::<Value>())
            .await
            .is_some()
        {}
        shukuzo_test_utils::wait::eventually(
            "finalized transaction owners released",
            shukuzo_test_utils::wait::ANSWER,
            || format!("{} transaction owners remain; expected at most 1", owners(&transactions)),
            node.ended.clone(),
            async || node.pool.status().is_empty() && owners(&transactions) <= 1,
        )
        .await;
    }
    assert_eq!(transactions.len(), 16);
    assert_eq!(owners(&transactions[..15]), 0);
    assert_eq!(
        node.direct("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": []}),
    );
    drop(rpc);
    node.shutdown().await;
}
