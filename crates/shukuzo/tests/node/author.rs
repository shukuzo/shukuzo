//! The public SDK block builder over the node's client, pool and ordinary own-block import.

use parity_scale_codec::Encode;
use sc_block_builder::{BlockBuilderBuilder, BuiltBlock};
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
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_inherents::InherentDataProvider as _;
use sp_runtime::ExtrinsicInclusionMode;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::TransactionSource;
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::node::Mortal as _;

/// The runtime calls the work a test hands it made, by method, on the threads that ran that work.
#[derive(Clone, Default)]
struct Calls(Arc<parking_lot::Mutex<BTreeMap<String, usize>>>);

impl Calls {
    /// The calls `method` received.
    fn of(&self, method: &str) -> usize {
        self.0.lock().get(method).copied().unwrap_or(0)
    }

    /// The block construction calls: initialize, inherent generation, the applications of the
    /// timestamp and the value, and finalize. The development runtime traps on an application
    /// whose input or position is not the one it expects, so two applications that return are
    /// the timestamp's and then the value's.
    fn construction(&self) -> [usize; 4] {
        [
            "Core_initialize_block",
            "BlockBuilder_inherent_extrinsics",
            "BlockBuilder_apply_extrinsic",
            "BlockBuilder_finalize_block",
        ]
        .map(|method| self.of(method))
    }

    /// The replays of a block.
    fn execute(&self) -> usize {
        self.of("Core_execute_block")
    }

    /// Runs `work` on this thread and adds the runtime calls it made.
    fn sync<T>(&self, work: impl FnOnce() -> T) -> T {
        let (result, calls) = shukuzo_executor::testing::thread_calls(work);
        let mut counted = self.0.lock();
        for (method, count) in calls {
            *counted.entry(method).or_insert(0) += count;
        }
        drop(counted);
        result
    }

    /// `future`, whose polls add the runtime calls they make.
    fn counted<F: Future>(&self, future: F) -> Counted<F> {
        Counted { future: Box::pin(future), calls: self.clone() }
    }
}

/// A future whose polls add the runtime calls they make to `calls`, as a subscriber attached to
/// the future sees the events of its polls and of no task it spawns.
struct Counted<F> {
    future: core::pin::Pin<Box<F>>,
    calls: Calls,
}

impl<F: Future> Future for Counted<F> {
    type Output = F::Output;

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<F::Output> {
        let Self { future, calls } = &mut *self;
        calls.sync(|| future.as_mut().poll(cx))
    }
}

/// Waits for the partial service's work while its store and essential tasks remain live.
async fn observed<T>(
    partial: &mut service::Service,
    what: &str,
    event: impl Future<Output = T>,
) -> T {
    let client = Arc::clone(&partial.parts.client);
    let store = Arc::clone(&partial.parts.backend);
    shukuzo_test_utils::wait::value(
        what,
        shukuzo_test_utils::process::PROGRESS,
        || {
            let info = client.info();
            format!("best {}, finalized {}", info.best_number, info.finalized_number)
        },
        async {
            tokio::select! {
                failed = crate::node::failed(&store) => format!("{failed} while waiting until {what}"),
                ended = partial.task_manager.died() => format!("{ended} while waiting until {what}"),
            }
        },
        event,
    )
    .await
}

async fn build(partial: &mut service::Service, value: u32, timestamp: u64) -> BuiltBlock<Block> {
    let parent = partial.parts.client.info().best_hash;
    let pool = Arc::clone(&partial.parts.transaction_pool);
    observed(
        partial,
        "the transaction pool maintains the proposed block's parent",
        pool.maintain(ChainEvent::NewBestBlock { hash: parent, tree_route: None }),
    )
    .await;
    let extrinsic = development::extrinsic(value);
    let hash = observed(
        partial,
        "the transaction pool accepts the proposed block's call",
        pool.submit_one(parent, TransactionSource::External, extrinsic.clone()),
    )
    .await
    .unwrap();
    let mut ready = observed(
        partial,
        "the proposed block's ready transactions are available",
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
        .build()
        .unwrap();
    assert_eq!(builder.extrinsic_inclusion_mode(), ExtrinsicInclusionMode::AllExtrinsics);
    let inherents = builder.create_inherents(data).unwrap();
    let timestamp_call =
        sp_runtime::OpaqueExtrinsic::from_bytes(&[vec![0], timestamp.encode()].concat().encode())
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
    assert_eq!(built.storage_changes.transaction_storage_root, built.block.header.state_root);
    let code = partial.parts.client.state_at(parent).unwrap().storage(CODE).unwrap().unwrap();
    assert_eq!(
        built.block.header.state_root,
        BlakeTwo256::trie_root(
            vec![
                (CODE.to_vec(), code),
                (development::TIMESTAMP.to_vec(), timestamp.encode()),
                (development::VALUE.to_vec(), value.encode()),
            ],
            StateVersion::V1,
        ),
        "the runtime root commits only genesis and the two applied calls",
    );
    assert!(built.proof.is_none());
    built
}

fn params(built: BuiltBlock<Block>) -> BlockImportParams<Block> {
    let mut params = BlockImportParams::new(BlockOrigin::Own, built.block.header);
    params.body = Some(built.block.extrinsics);
    params.state_action =
        StateAction::ApplyChanges(sc_consensus::StorageChanges::Changes(built.storage_changes));
    params.fork_choice = Some(ForkChoiceStrategy::LongestChain);
    params
}

async fn shutdown(partial: service::Service) {
    let service::Service { task_manager, parts } = partial;
    drop(parts);
    shukuzo_test_support::service::shutdown(task_manager).await;
}

#[derive(Clone, Copy)]
enum Change {
    HeaderRoot,
    Storage,
}

async fn proposed_block(change: Option<Change>) {
    shukuzo_test_support::levels::levels();
    for (value, timestamp) in [(37_u32, 6000_u64), (91, 12000)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, mut partial) = crate::client::start(directory.path(), &development::document());
        let parent = store.chain().genesis().clone();
        let parent_state = partial.parts.client.state_at(parent.hash()).unwrap();
        assert_eq!(parent_state.storage(development::VALUE).unwrap(), None);
        let mut built = build(&mut partial, value, timestamp).await;
        let original = built.block.clone();
        match change {
            Some(Change::HeaderRoot) => built.block.header.state_root = H256::repeat_byte(42),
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
        let replayed = Calls::default();
        replayed.sync(|| {
            let _ = partial
                .parts
                .client
                .executor()
                .call(parent.hash(), "Core_execute_block", &original.encode(), CallContext::Onchain)
                .unwrap_err();
        });
        assert_eq!(replayed.execute(), 1, "the replay counter observes runtime calls");
        let executions = Calls::default();
        let updates = store.root_updates();
        let import = partial.parts.consensus.clone();
        let imported = observed(
            &mut partial,
            "the proposed block's import returns its result",
            executions.counted(import.import_block(params(built))),
        )
        .await;
        drop(import);
        assert_eq!(executions.execute(), 0, "own import never replays execution");
        assert_eq!(store.root_updates() - updates, 1, "one store verification update per import");
        assert_eq!(store.active_preparations(), 0);
        assert_eq!(store.root_results_held(), 0);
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
            assert_eq!(partial.parts.client.header(hash).unwrap(), Some(original.header.clone()));
            assert_eq!(partial.parts.client.block_body(hash).unwrap(), Some(original.extrinsics));
            let state = partial.parts.client.state_at(hash).unwrap();
            assert_eq!(*state.root(), original.header.state_root);
            assert_eq!(state.storage(development::VALUE).unwrap(), Some(value.encode()));
            assert_eq!(state.storage(development::TIMESTAMP).unwrap(), Some(timestamp.encode()));
        }
        assert_eq!(partial.parts.client.info().finalized_hash, parent.hash());
        assert_eq!(parent_state.storage(development::VALUE).unwrap(), None);
        assert_eq!(parent_state.storage(development::TIMESTAMP).unwrap(), None);
        assert_eq!(*parent_state.root(), parent.state_root);
        drop(parent_state);
        shutdown(partial).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_proposed_block_imports_its_header_body_and_extrinsic_state() {
    proposed_block(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_proposed_block_refuses_another_header_root() {
    proposed_block(Some(Change::HeaderRoot)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_proposed_block_refuses_altered_storage_changes() {
    proposed_block(Some(Change::Storage)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_produced_block_counts_construction_and_import() {
    shukuzo_test_support::levels::levels();
    let mut updates = Vec::new();
    for (value, timestamp) in [(37_u32, 6000_u64), (91, 12000)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, mut partial) = crate::client::start(directory.path(), &development::document());
        let calls = Calls::default();
        let before = store.root_updates();
        let built = calls.counted(build(&mut partial, value, timestamp)).await;
        assert_eq!(
            calls.construction(),
            [1, 1, 2, 1],
            "one initialize, inherent generation, timestamp application, value application and finalize"
        );
        assert_eq!(calls.execute(), 0);
        let constructed = store.root_updates();
        let import = partial.parts.consensus.clone();
        let imported = observed(
            &mut partial,
            "the SDK-produced block's import completes",
            calls.counted(import.import_block(params(built))),
        )
        .await
        .unwrap();
        drop(import);
        assert!(matches!(imported, ImportResult::Imported(_)));
        assert_eq!(calls.construction(), [1, 1, 2, 1]);
        assert_eq!(calls.execute(), 0, "construction and import never replay Core_execute_block");
        updates.push((constructed - before, store.root_updates() - constructed));
        assert_eq!(store.active_preparations(), 0);
        assert_eq!(store.root_results_held(), 0);
        shutdown(partial).await;
    }
    assert_eq!(
        updates,
        [(1, 1); 2],
        "one construction root update and one import verification update, for each payload"
    );
}
