//! Transaction submission through the node's assembled JSON-RPC and transaction pool.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Weak};

use futures::{FutureExt as _, StreamExt as _};
use parity_scale_codec::Encode as _;
use sc_block_builder::BlockBuilderBuilder;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::{BlockchainEvents as _, Finalizer as _, HeaderBackend as _};
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
};
use sc_transaction_pool_api::{
    ChainEvent, InPoolTransaction as _, MaintainedTransactionPool as _, TransactionPool as _,
    TransactionStatus,
};
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use shukuzo_node::service;
use shukuzo_test_support::{generated::development, history, runtime};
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
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_transaction_pool::runtime_api::TaggedTransactionQueue as _;
use substrate_prometheus_endpoint::Registry;

struct Node {
    rpc: sc_service::RpcHandlers,
    client: Arc<service::Client>,
    pool: Arc<service::TransactionPool>,
    import: service::Consensus,
    store: Arc<shukuzo_store::Store>,
    tasks: sc_service::TaskManager,
}

impl Node {
    fn start(path: &Path, registry: Option<Registry>) -> Self {
        let document = development::document();
        let (mut config, command) =
            crate::node::configuration(&document, path, &["--sync=full"], 32);
        config.prometheus_config = registry.map(|registry| sc_service::config::PrometheusConfig {
            port: "127.0.0.1:0".parse().unwrap(),
            registry,
        });
        let (store, genesis) = crate::node::store(&config, &command, &document).unwrap();
        let partial = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
        let client = Arc::clone(&partial.parts.client);
        let pool = Arc::clone(&partial.parts.transaction_pool);
        let import = partial.parts.consensus.clone();
        let service::Started { task_manager: tasks, rpc, network: _, shutdown: _ } =
            service::start(
                crate::rpc::rpc_listeners(&config),
                config,
                partial,
                None,
                &service::Moment::now(),
            )
            .map_err(|failure| failure.error)
            .unwrap();
        Self { rpc, client, pool, import, store, tasks }
    }

    async fn wait<T>(&mut self, what: &str, event: impl Future<Output = T>) -> T {
        crate::node::alive(what, &mut [("transaction pool node", self)], event).await
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
        let rpc = self.rpc.clone();
        let (answer, _) =
            self.wait(&format!("RPC {method} answers"), rpc.rpc_query(&request)).await.unwrap();
        serde_json::from_str(&answer).unwrap()
    }

    async fn maintain(&mut self, hash: H256) {
        let pool = Arc::clone(&self.pool);
        self.wait(
            &format!("the transaction pool maintains block {hash:?}"),
            pool.maintain(ChainEvent::NewBestBlock { hash, tree_route: None }),
        )
        .await;
    }

    async fn died(&mut self) -> String {
        use crate::node::Mortal as _;

        tokio::select! {
            biased;
            failed = crate::node::failed(&self.store) => failed,
            died = self.tasks.died() => died,
        }
    }

    async fn include(&mut self, extrinsic: OpaqueExtrinsic) -> H256 {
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
        let import = self.import.clone();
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
            BTreeMap::from([(CODE.to_vec(), development::code())]),
            StateVersion::V1,
        ));
        let (root, transaction) =
            state.storage_root([(CODE, Some(code.as_slice()))].into_iter(), StateVersion::V1);
        let header = history::child(&parent, root);
        let hash = header.hash();
        let mut operation = self.store.begin_operation().unwrap();
        self.store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(vec![(CODE.to_vec(), Some(code))], Vec::new()).unwrap();
        operation
            .set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        self.store.commit_operation(operation).unwrap();
        assert_eq!(self.client.info().best_hash, hash);
        hash
    }

    async fn shutdown(self) {
        let Self { rpc, client, pool, import, store, tasks } = self;
        let closed = store.closed();
        drop((rpc, client, pool, import, store));
        shukuzo_test_support::service::shutdown(tasks).await;
        shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
    }
}

impl crate::node::Mortal for Node {
    fn died(&mut self) -> core::pin::Pin<Box<dyn Future<Output = String> + Send + '_>> {
        Box::pin(Self::died(self))
    }

    fn standing(&self) -> crate::node::Standing {
        let client = Arc::clone(&self.client);
        let pool = Arc::clone(&self.pool);
        Box::new(move || {
            let info = client.info();
            format!(
                "best {}, finalized {}; pool {:?}",
                info.best_number,
                info.finalized_number,
                pool.status(),
            )
        })
    }
}

async fn event(node: &mut Node, watch: &mut jsonrpsee::core::server::Subscription) -> Value {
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
    let mut node = Node::start(directory.path(), None);
    let at = node.client.info().best_hash;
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
        node.call("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": []}),
    );

    let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
    let expected = BlakeTwo256::hash_of(&extrinsic);
    assert_eq!(
        node.call("author_submitExtrinsic", json!([bytes])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": expected}),
    );
    assert_eq!(node.pool.status().ready, 1);
    assert_eq!(node.pool.status().future, 0);
    assert_eq!(
        node.call("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": [bytes]}),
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
        let mut node = Node::start(directory.path(), None);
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
            node.call("author_submitExtrinsic", json!([bytes])).await,
            json!({"jsonrpc": "2.0", "id": 1, "error": expected}),
        );
        assert!(node.pool.status().is_empty());
        assert_eq!(
            node.call("author_pendingExtrinsics", json!([])).await,
            json!({"jsonrpc": "2.0", "id": 1, "result": []}),
        );
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submit_extrinsic_accepts_an_active_fork_when_best_rejects_it() {
    shukuzo_test_support::levels::levels();
    let directory = shukuzo_test_utils::directory::scratch();
    let mut node = Node::start(directory.path(), None);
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
        node.call("author_submitExtrinsic", json!([bytes])).await,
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
        node.call("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": []}),
    );
    drop((ready, transaction, pool));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_reports_ready_inclusion_and_finality_in_sdk_order() {
    shukuzo_test_support::levels::levels();
    let directory = shukuzo_test_utils::directory::scratch();
    let mut node = Node::start(directory.path(), None);
    node.maintain(node.client.info().best_hash).await;
    let extrinsic = development::extrinsic(37);
    let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
    let rpc = node.rpc.handle();
    let mut watch = node
        .wait(
            "the transaction submission subscription is accepted",
            rpc.subscribe("author_submitAndWatchExtrinsic", jsonrpsee::rpc_params![bytes], 16),
        )
        .await
        .unwrap();
    let ready = event(&mut node, &mut watch).await;
    assert_eq!(ready, serde_json::to_value(TransactionStatus::<H256, H256>::Ready).unwrap(),);
    let hash = node.include(extrinsic).await;
    let included = event(&mut node, &mut watch).await;
    assert_eq!(
        included,
        serde_json::to_value(TransactionStatus::<H256, H256>::InBlock((hash, 1))).unwrap(),
    );
    node.client.finalize_block(hash, None, true).unwrap();
    let finalized = event(&mut node, &mut watch).await;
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
async fn imported_runtime_invalidity_removes_the_transaction_from_ready_inventory() {
    shukuzo_test_support::levels::levels();
    let directory = shukuzo_test_utils::directory::scratch();
    let registry = Registry::new();
    let mut node = Node::start(directory.path(), Some(registry.clone()));
    let genesis = node.client.info().genesis_hash;
    node.maintain(genesis).await;
    let extrinsic = development::extrinsic(37);
    let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
    assert_eq!(
        node.call("author_submitExtrinsic", json!([bytes])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": BlakeTwo256::hash_of(&extrinsic)}),
    );
    assert_eq!(
        node.call("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": [bytes]}),
    );
    let invalid: TransactionValidity = Err(InvalidTransaction::BadProof.into());
    let at = node.validation_block(invalid.clone());
    assert_eq!(
        node.client
            .runtime_api()
            .validate_transaction(at, TransactionSource::External, extrinsic, at)
            .unwrap(),
        invalid,
    );
    node.maintain(genesis).await;
    let before = revalidations(&registry);
    node.maintain(at).await;
    shukuzo_test_utils::wait::eventually(
        "transaction revalidation completed",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} revalidations; expected above {before}", revalidations(&registry)),
        node.died(),
        async || revalidations(&registry) > before,
    )
    .await;
    node.maintain(at).await;
    assert!(node.pool.status().is_empty());
    assert_eq!(
        node.call("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": []}),
    );
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finalized_submissions_release_their_transaction_owners() {
    shukuzo_test_support::levels::levels();
    let directory = shukuzo_test_utils::directory::scratch();
    let mut node = Node::start(directory.path(), None);
    node.maintain(node.client.info().best_hash).await;
    let mut transactions: Vec<Weak<OpaqueExtrinsic>> = Vec::new();
    let live = |transactions: &[Weak<OpaqueExtrinsic>]| {
        transactions.iter().filter(|transaction| transaction.strong_count() != 0).count()
    };
    let starting = live(&transactions);
    assert_eq!(starting, 0);
    assert!(node.pool.status().is_empty());
    for value in 1..=16 {
        let extrinsic = development::extrinsic(value);
        let hash = BlakeTwo256::hash_of(&extrinsic);
        let bytes = format!("0x{}", hex::encode(extrinsic.encode()));
        assert_eq!(
            node.call("author_submitExtrinsic", json!([bytes])).await,
            json!({"jsonrpc": "2.0", "id": 1, "result": hash}),
        );
        let transaction = node.pool.ready_transaction(&hash).unwrap();
        transactions.push(Arc::downgrade(transaction.data()));
        drop(transaction);
        assert_eq!(live(&transactions), starting + 1);
        let block = node.include(extrinsic).await;
        node.client.finalize_block(block, None, true).unwrap();
        shukuzo_test_utils::wait::eventually(
            "finalized transaction owners released",
            shukuzo_test_utils::wait::ANSWER,
            || format!("{} transaction owners remain; expected {starting}", live(&transactions)),
            node.died(),
            async || live(&transactions) == starting,
        )
        .await;
        assert!(node.pool.status().is_empty());
    }
    assert_eq!(transactions.len(), 16);
    assert_eq!(live(&transactions), starting);
    assert_eq!(
        node.call("author_pendingExtrinsics", json!([])).await,
        json!({"jsonrpc": "2.0", "id": 1, "result": []}),
    );
    node.shutdown().await;
}

#[test]
fn pool_notifications_exist_before_import_and_finality_tasks_run() {
    shukuzo_test_support::levels::levels();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let directory = shukuzo_test_utils::directory::scratch();
    let document = development::document();
    let (config, command) =
        crate::node::configuration(&document, directory.path(), &["--sync=full"], 32);
    let (store, genesis) = crate::node::store(&config, &command, &document).unwrap();
    let partial = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
    let registered = (
        partial.parts.client.import_notification_sinks().lock().len(),
        partial.parts.client.finality_notification_sinks().lock().len(),
    );
    let mut imports = partial.parts.client.import_notification_stream();
    let mut finality = partial.parts.client.finality_notification_stream();

    let parent = partial.parts.client.info().best_hash;
    let built = BlockBuilderBuilder::<Block, _>::new(&*partial.parts.client)
        .on_parent_block(parent)
        .fetch_parent_block_number(&*partial.parts.client)
        .unwrap()
        .with_inherent_digests(history::digest(1))
        .build()
        .unwrap()
        .build()
        .unwrap();
    let hash = built.block.header.hash();
    let mut block = BlockImportParams::new(BlockOrigin::Own, built.block.header);
    block.body = Some(built.block.extrinsics);
    block.state_action =
        StateAction::ApplyChanges(sc_consensus::StorageChanges::Changes(built.storage_changes));
    block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
    let imported = partial
        .parts
        .client
        .import_block(block)
        .now_or_never()
        .expect("supplied changes import without polling background tasks")
        .unwrap();
    assert!(matches!(imported, ImportResult::Imported(_)));
    partial.parts.client.finalize_block(hash, None, true).unwrap();

    let queued = (
        partial.parts.client.import_notification_sinks().lock()[0].len(),
        partial.parts.client.finality_notification_sinks().lock()[0].len(),
    );
    let import = imports.next().now_or_never().unwrap().unwrap();
    let finalized = finality.next().now_or_never().unwrap().unwrap();
    assert_eq!(import.hash, hash);
    assert!(import.is_new_best);
    assert_eq!(finalized.hash, hash);
    assert!(imports.next().now_or_never().is_none());
    assert!(finality.next().now_or_never().is_none());

    drop((imports, finality, import, finalized));
    let closed = store.closed();
    drop((partial, store));
    runtime.block_on(shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)));
    assert_eq!(registered, (1, 1));
    assert_eq!(queued, (1, 1));
}
