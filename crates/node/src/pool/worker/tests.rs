use core::pin::Pin;
use core::time::Duration;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _};
use jsonrpsee::types::ErrorObjectOwned;
use parity_scale_codec::{Decode as _, Encode as _};
use sc_rpc_api::author;
use sc_service::Role;
use sc_transaction_pool::PoolLimit;
use sc_transaction_pool_api::error::{Error, IntoPoolError as _};
use sc_transaction_pool_api::{
    ChainEvent, InPoolTransaction, LocalTransactionPool as _, MaintainedTransactionPool as _,
    ReadyTransactions, TransactionPool as _, TransactionStatus, TransactionStatusStream,
    TxInvalidityReportMap,
};
use shukuzo_core::memory::Budget;
use shukuzo_test_support::generated::development;
use shukuzo_test_utils::wait;
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use sp_core::traits::SpawnNamed;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidity, TransactionValidityError,
    UnknownTransaction, ValidTransaction,
};
use substrate_prometheus_endpoint::Registry;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::boundary::wire::{PoolRemoveRequest, TxStatusOutcome};
use crate::pool::WatchMode;
use crate::pool::forks::Status;
use crate::pool::tests::sdk;
use crate::pool::validation::tests::Node;
use crate::service::TransactionPool;

type Watch = Pin<Box<TransactionStatusStream<H256, H256>>>;
/// The SDK's pool over the node's client, whose view revalidation runs within `maintain`.
type Sdk = sc_transaction_pool::ForkAwareTxPool<
    sc_transaction_pool::FullChainApi<crate::service::Client, shukuzo_core::block::Block>,
    shukuzo_core::block::Block,
>;

async fn within<T, F: Future<Output = T>>(future: F) -> T {
    tokio::time::timeout(wait::ANSWER, future).await.unwrap()
}

/// Maintains the pool at the best block `hash` and waits for that view to be published.
async fn best(pool: &TransactionPool, hash: H256) {
    within(pool.maintain(ChainEvent::NewBestBlock { hash, tree_route: None })).await;
}

async fn watch(pool: &Arc<TransactionPool>, at: H256, id: u32) -> Watch {
    let reply = within(pool.submit_boundary(
        &at,
        TransactionSource::External,
        development::extrinsic(id),
        WatchMode::Watched { generation: 1 },
    ))
    .await
    .unwrap();
    let initial = (Arc::clone(pool), reply.hash, reply.start_index, VecDeque::new(), false);
    Box::pin(futures::stream::unfold(
        initial,
        async move |(pool, hash, mut next_index, mut buffered, mut done)| {
            if let Some(status) = buffered.pop_front() {
                return Some((status, (pool, hash, next_index, buffered, done)));
            }
            if done {
                return None;
            }
            let budget = Arc::new(Budget::try_new(crate::boundary::CALL_BYTES).unwrap());
            let next_status = loop {
                let mut charge = budget.charge(0).unwrap();
                let polled = pool.poll_statuses(&[(hash, next_index)], &mut charge).unwrap();
                if let Some(record) = polled.records.into_iter().next() {
                    match record.outcome {
                        TxStatusOutcome::Missing => {
                            return None;
                        }
                        TxStatusOutcome::Entries { start_index, statuses } => {
                            next_index =
                                start_index.saturating_add(u64::try_from(statuses.len()).unwrap());
                            if statuses.last().is_some_and(|status| status.is_terminal()) {
                                done = true;
                            }
                            buffered.extend(statuses.into_iter().map(TransactionStatus::from));
                            if let Some(status) = buffered.pop_front() {
                                break status;
                            }
                        }
                    }
                }
                if pool.commands.is_closed() {
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            Some((next_status, (pool, hash, next_index, buffered, done)))
        },
    ))
}

async fn submit(pool: &TransactionPool, at: H256, id: u32) -> Result<H256, Error> {
    within(pool.submit_one(at, TransactionSource::External, development::extrinsic(id)))
        .await
        .map_err(|error| error.into_pool_error().unwrap())
}

async fn status(watch: &mut Watch) -> Option<Status> {
    within(watch.next()).await
}

fn quiet(watch: &mut Watch) -> bool {
    watch.next().now_or_never().is_none()
}

fn hash(id: u32) -> H256 {
    BlakeTwo256::hash_of(&development::extrinsic(id))
}

fn ready(pool: &TransactionPool) -> Vec<H256> {
    pool.ready().map(|transaction| *transaction.hash()).collect()
}

fn sdk_ready(pool: &Sdk) -> Vec<H256> {
    pool.ready().map(|transaction| *transaction.hash()).collect()
}

/// Maintains the SDK's pool at the best block `hash`. The second pass applies the answers of
/// the revalidation the first one ran.
async fn sdk_best(pool: &Sdk, hash: H256) {
    for _ in 0..2 {
        within(pool.maintain(ChainEvent::NewBestBlock { hash, tree_route: None })).await;
    }
}

async fn sdk_watch(pool: &Sdk, at: H256, id: u32) -> Watch {
    within(pool.submit_and_watch(at, TransactionSource::External, development::extrinsic(id)))
        .await
        .unwrap()
}

/// The answer of each pool to the same submission, as text.
async fn answers(own: &TransactionPool, theirs: &Sdk, at: H256, id: u32) -> (String, String) {
    let expected =
        within(theirs.submit_one(at, TransactionSource::External, development::extrinsic(id)))
            .await
            .map_err(|error| error.into_pool_error().unwrap());
    (format!("{:?}", submit(own, at, id).await), format!("{expected:?}"))
}

/// Waits until the pool's ready transactions are `expected`, which its task reaches between
/// its commands when checking a mempool transaction missing from the new view.
async fn becomes(node: &mut Node, pool: &TransactionPool, expected: &[H256]) {
    wait::eventually(
        "the pool's ready transactions",
        wait::ANSWER,
        || format!("{:?}; expected {expected:?}", ready(pool)),
        node.died(),
        async || ready(pool) == expected,
    )
    .await;
}

fn measured_node() -> (Node, Registry) {
    let registry = Registry::new();
    (Node::with_metrics(registry.clone()), registry)
}

async fn checks_finish(node: &mut Node, registry: &Registry, checked: u64) {
    wait::eventually(
        "the background checks finish",
        wait::ANSWER,
        || format!("{} completed checks", completed_view_checks(registry)),
        node.died(),
        async || completed_view_checks(registry) > checked,
    )
    .await;
}

/// Moves to the next block and lets a second event apply its completed view answers.
async fn checked_best(
    node: &mut Node,
    registry: &Registry,
    pool: &TransactionPool,
    former: H256,
    next: H256,
) {
    best(pool, former).await;
    let checked = completed_view_checks(registry);
    best(pool, next).await;
    checks_finish(node, registry, checked).await;
    best(pool, next).await;
}

/// Every hash `ready` gives, the transaction at position `reported` having been reported
/// invalid when it was taken, as a block's author reports one its block refuses.
fn drained<T: InPoolTransaction<Hash = H256>>(
    mut ready: Box<dyn ReadyTransactions<Item = Arc<T>> + Send>,
    reported: usize,
) -> Vec<H256> {
    let mut given = Vec::new();
    while let Some(transaction) = ready.next() {
        if given.len() == reported {
            ready.report_invalid(&transaction);
        }
        given.push(*transaction.hash());
    }
    given
}

fn hashes(ids: &[u32]) -> Vec<H256> {
    ids.iter().map(|id| hash(*id)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_linear_chain_gives_the_statuses_and_answers_of_the_sdk_pool() {
    let node = Node::new();
    let base = node.runtime_table(&[
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[10], &[20])),
    ]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    within(theirs.maintain(ChainEvent::NewBestBlock { hash: base, tree_route: None })).await;
    let mut child = watch(&own, base, 38).await;
    let mut sdk_child = within(theirs.submit_and_watch(
        base,
        TransactionSource::External,
        development::extrinsic(38),
    ))
    .await
    .unwrap();
    let mut parent = watch(&own, base, 37).await;
    let mut sdk_parent = within(theirs.submit_and_watch(
        base,
        TransactionSource::External,
        development::extrinsic(37),
    ))
    .await
    .unwrap();
    for expected in [TransactionStatus::Future, TransactionStatus::Ready] {
        assert_eq!(status(&mut sdk_child).await, Some(expected.clone()));
        assert_eq!(status(&mut child).await, Some(expected));
    }
    assert_eq!(status(&mut sdk_parent).await, Some(TransactionStatus::Ready));
    assert_eq!(status(&mut parent).await, Some(TransactionStatus::Ready));
    let duplicate =
        within(theirs.submit_one(base, TransactionSource::External, development::extrinsic(37)))
            .await
            .unwrap_err()
            .into_pool_error()
            .unwrap();
    assert!(matches!(duplicate, Error::AlreadyImported(_)));
    assert!(matches!(submit(&own, base, 37).await, Err(Error::AlreadyImported(_))));
    let expected: Vec<H256> = theirs.ready().map(|transaction| *transaction.hash()).collect();
    assert_eq!(expected, [hash(37), hash(38)]);
    assert_eq!(ready(&own), expected);
    assert_eq!((own.status().ready, own.status().future), (2, 0));
    assert_eq!((theirs.status().ready, theirs.status().future), (2, 0));

    let block = node.block(base, vec![development::extrinsic(37), development::extrinsic(38)]);
    within(theirs.maintain(ChainEvent::NewBestBlock { hash: block, tree_route: None })).await;
    best(&own, block).await;
    for (index, ours, sdk) in [(0, &mut parent, &mut sdk_parent), (1, &mut child, &mut sdk_child)] {
        let expected = TransactionStatus::InBlock((block, index));
        assert_eq!(status(sdk).await, Some(expected.clone()));
        assert_eq!(status(ours).await, Some(expected));
    }
    assert_eq!(ready(&own), Vec::<H256>::new());
    assert!(own.status().is_empty());

    let peers = vec![String::from("peer")];
    let propagated = HashMap::from([(hash(37), peers.clone())]);
    let mut admission = Vec::with_capacity(crate::pool::COMMANDS);
    for _ in 0..crate::pool::COMMANDS {
        admission.push(within(own.commands.reserve()).await.unwrap());
    }
    assert_eq!(own.commands.capacity(), 0);
    theirs.on_broadcasted(propagated.clone());
    own.on_broadcasted(propagated);
    assert_eq!(status(&mut sdk_parent).await, Some(TransactionStatus::Broadcast(peers.clone())));
    assert_eq!(status(&mut parent).await, Some(TransactionStatus::Broadcast(peers)));
    drop(admission);

    let finalized = ChainEvent::Finalized { hash: block, tree_route: Arc::from(vec![base]) };
    within(theirs.maintain(finalized)).await;
    within(own.maintain(ChainEvent::Finalized { hash: block, tree_route: Arc::from(vec![base]) }))
        .await;
    for (index, ours, sdk) in [(0, &mut parent, &mut sdk_parent), (1, &mut child, &mut sdk_child)] {
        let expected = TransactionStatus::Finalized((block, index));
        assert_eq!(status(sdk).await, Some(expected.clone()));
        assert_eq!(status(sdk).await, None);
        assert_eq!(status(ours).await, Some(expected));
        assert_eq!(status(ours).await, None);
    }
    assert!(own.status().is_empty());
    drop((child, sdk_child, parent, sdk_parent, own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_can_supply_a_future_transaction_without_the_provider_in_the_pool() {
    let node = Node::new();
    let base = node.runtime_table_with_block_validation(&[
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[10], &[20])),
    ]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    sdk_best(&theirs, base).await;
    best(&own, base).await;
    let mut actual = watch(&own, base, 38).await;
    let mut expected = sdk_watch(&theirs, base, 38).await;
    assert_eq!(status(&mut expected).await, Some(TransactionStatus::Future));
    assert_eq!(status(&mut actual).await, Some(TransactionStatus::Future));

    let block = node.block(base, vec![development::extrinsic(37)]);
    sdk_best(&theirs, block).await;
    best(&own, block).await;
    assert_eq!(sdk_ready(&theirs), [hash(38)]);
    let next: Vec<_> = within(own.ready_at(block)).await.map(|tx| *tx.hash()).collect();
    assert_eq!(next, sdk_ready(&theirs));
    assert_eq!(status(&mut expected).await, Some(TransactionStatus::Ready));
    assert_eq!(status(&mut actual).await, Some(TransactionStatus::Ready));
    drop((actual, expected, own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_enters_while_submissions_wait_for_room() {
    let node = Node::new();
    let base = node.runtime_table_with_block_validation(&[
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[10], &[20])),
        (39, sdk::validity(1, &[], &[30])),
    ]);
    let own = node.pool();
    best(&own, base).await;
    assert_eq!(submit(&own, base, 38).await.unwrap(), hash(38));
    let held = own.incoming.charge(own.incoming.remaining()).unwrap();
    let mut waiting = Box::pin(submit(&own, base, 39));
    assert!(waiting.as_mut().now_or_never().is_none());
    best(&own, node.block(base, vec![development::extrinsic(37)])).await;
    assert_eq!(ready(&own), [hash(38)]);
    drop(held);
    assert_eq!(waiting.await.unwrap(), hash(39));
    drop(own);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_external_submission_up_to_ready_total_bytes_enters() {
    let node = Node::new();
    let base = node.runtime(Some(sdk::validity(10, &[], &[10])), 3);
    let limits = crate::pool::Limits {
        ready: PoolLimit { count: 4, total_bytes: 1024 },
        future: PoolLimit { count: 0, total_bytes: 0 },
        ban_time: Duration::from_secs(1),
    };
    let (own, worker) = node.pool_within(node.spawn(), limits).unwrap();
    let worker_task = tokio::spawn(worker.run());
    best(&own, base).await;
    let xt = OpaqueExtrinsic::from_bytes(&vec![7_u8; 700].encode()).unwrap();
    assert!(xt.encoded_size() > 512 && xt.encoded_size() <= 1024);
    let expected = BlakeTwo256::hash_of(&xt);
    assert_eq!(own.hash_of(&xt), expected);
    let reply =
        within(own.submit_boundary(&base, TransactionSource::External, xt, WatchMode::Unwatched))
            .await
            .unwrap();
    assert_eq!(reply.hash, expected);
    assert_eq!(ready(&own), [expected]);
    drop(own);
    within(worker_task).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_local_submissions_keep_their_single_byte_charge() {
    let mut node = Node::new();
    let base = node.runtime_table_with_block_validation(&[
        (37, sdk::validity(1, &[], &[10])),
        (38, sdk::validity(2, &[], &[20])),
        (39, sdk::validity(3, &[], &[30])),
        (40, sdk::validity(4, &[], &[40])),
    ]);
    let size = development::extrinsic(37).encoded_size();
    let limits = crate::pool::Limits {
        ready: PoolLimit { count: 4, total_bytes: 2 * size },
        future: PoolLimit { count: 0, total_bytes: 0 },
        ban_time: Duration::from_secs(1),
    };
    let (own, mut worker) = node.pool_within(node.spawn(), limits).unwrap();
    let own = Arc::new(own);
    let first = crate::pool::Incoming::try_new(development::extrinsic(37), worker.bytes()).unwrap();
    let answered = worker
        .submit(&base, crate::pool::forks::Submission::Local, first, WatchMode::Unwatched)
        .await;
    assert_eq!(answered.result.unwrap().hash, hash(37));
    let queue = worker.forks.as_ref().unwrap().validator();
    let (entered, resume) = queue.hold_validating();
    let worker_task = tokio::spawn(worker.run());
    let local = |id| {
        let own = Arc::clone(&own);
        tokio::task::spawn_blocking(move || {
            own.submit_local(base, development::extrinsic(id)).map_err(Box::new)
        })
    };
    let first_local = local(38);
    within(entered).await.unwrap();
    let second_local = local(39);
    let third_local = local(40);
    wait::eventually(
        "queued local submissions fill self.bytes past one transaction size",
        wait::ANSWER,
        || format!("remaining {}", own.bytes.remaining()),
        node.died(),
        async || own.bytes.remaining() < size,
    )
    .await;
    resume.send(()).unwrap();
    assert_eq!(within(first_local).await.unwrap().unwrap(), hash(38));
    assert_eq!(within(second_local).await.unwrap().unwrap(), hash(39));
    assert_eq!(within(third_local).await.unwrap().unwrap(), hash(40));
    drop((queue, own));
    within(worker_task).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_events_retain_the_promoted_extrinsic_until_it_is_confirmed() {
    let node = Node::new();
    let base = node.runtime_table_with_block_validation(&[
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[10], &[20])),
    ]);
    let pool = node.pool();
    let budget = Arc::new(Budget::try_new(crate::boundary::CALL_BYTES).unwrap());
    assert_eq!(submit(&pool, base, 38).await.unwrap(), hash(38));
    let mut charge = budget.charge(0).unwrap();
    let snapshot = pool.snapshot_reply(|bytes| charge.grow(bytes)).unwrap();
    assert_eq!(snapshot.at, Some(base));
    assert_eq!(snapshot.ready.len(), 0);
    assert_eq!(snapshot.future.len(), 1);
    let queued = OpaqueExtrinsic::decode(&mut snapshot.future[0].extrinsic.as_slice()).unwrap();
    assert_eq!(queued, development::extrinsic(38));
    let entry = &snapshot.future[0];
    let tag = entry.first_provides.as_ref().unwrap();
    assert_eq!(charge.bytes(), size_of_val(entry) + entry.extrinsic.len() + tag.len());
    let before = pool.poll_ready(0, &mut charge).unwrap();
    assert_eq!(before.entries.len(), 0);
    let block = node.block(base, vec![development::extrinsic(37)]);
    best(&pool, block).await;
    let included = node.block(block, vec![development::extrinsic(38)]);
    best(&pool, included).await;
    assert!(pool.ready_transaction(&hash(38)).is_none());
    let after = pool.poll_ready(before.seq, &mut charge).unwrap();
    assert_eq!(after.entries.len(), 1);
    assert_eq!(after.entries[0].at, block);
    let promoted = OpaqueExtrinsic::decode(&mut after.entries[0].extrinsic.as_slice()).unwrap();
    assert_eq!(promoted, development::extrinsic(38));
    // An answer can be asked for again until the next one is.
    assert_eq!(pool.poll_ready(before.seq, &mut charge).unwrap(), after);
    let confirmed = pool.poll_ready(after.seq, &mut charge).unwrap();
    assert_eq!((confirmed.seq, confirmed.entries.len()), (after.seq, 0));
    assert_eq!(pool.poll_ready(before.seq, &mut charge).unwrap(), confirmed);
    drop(pool);
    node.shutdown().await;
}

#[derive(Clone)]
struct ValidationTasks(mpsc::Sender<JoinHandle<()>>);

impl SpawnNamed for ValidationTasks {
    fn spawn(&self, _: &'static str, _: Option<&'static str>, future: BoxFuture<'static, ()>) {
        self.0.try_send(tokio::spawn(future)).unwrap();
    }

    fn spawn_blocking(&self, _: &'static str, _: Option<&'static str>, _: BoxFuture<'static, ()>) {
        unreachable!("transaction validation is spawned as an async task");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finality_before_import_releases_the_former_view_and_transaction() {
    let node = Node::new();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
    let (spawned, mut validations) = mpsc::channel(1);
    let (own, worker) = node.pool_with_spawn(Arc::new(ValidationTasks(spawned))).unwrap();
    let worker = tokio::spawn(worker.run());
    assert_eq!(submit(&own, base, 37).await.unwrap(), hash(37));
    let transaction = own.ready_transaction(&hash(37)).unwrap();
    let data = Arc::downgrade(transaction.data());
    drop(transaction);

    let block = node.block(base, vec![development::extrinsic(37)]);
    let finalized = ChainEvent::Finalized { hash: block, tree_route: Arc::from(vec![base]) };
    within(own.maintain(finalized)).await;
    // reason: the validation result can reach the worker before the task releases its transaction.
    let validation = within(validations.recv()).await.unwrap();
    within(validation).await.unwrap();
    assert!(own.status().is_empty());
    let mut charge = own.bytes.charge(0).unwrap();
    let promoted = own.poll_ready(0, &mut charge).unwrap();
    assert_eq!(promoted.entries.len(), 1);
    let _ = own.poll_ready(promoted.seq, &mut charge).unwrap();
    assert!(data.upgrade().is_none(), "the pool released the finalized transaction");
    drop(own);
    within(worker).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inclusion_without_finality_times_out_after_the_sdk_block_count() {
    let node = Node::new();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
    let own = node.pool();
    best(&own, base).await;
    let mut watched = watch(&own, base, 37).await;
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::Ready));
    let included = node.block(base, vec![development::extrinsic(37)]);
    best(&own, included).await;
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::InBlock((included, 0))));

    let mut tip = included;
    for _ in 0..crate::pool::worker::FINALITY_TIMEOUT {
        tip = node.child(tip);
        best(&own, tip).await;
    }
    assert!(quiet(&mut watched));
    assert!(matches!(submit(&own, tip, 37).await, Err(Error::AlreadyImported(_))));
    tip = node.child(tip);
    best(&own, tip).await;
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::FinalityTimeout(included)));
    assert_eq!(status(&mut watched).await, None);
    assert_eq!(submit(&own, tip, 37).await.unwrap(), hash(37));
    assert_eq!(ready(&own), [hash(37)]);
    drop((watched, own));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retracted_inclusion_gives_no_status_and_the_transaction_is_included_again() {
    let mut node = Node::new();
    let valid = sdk::validity(10, &[], &[10]);
    let base = node.runtime_table(&[(37, valid.clone())]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let mut watched = watch(&own, base, 37).await;
    let mut sdk_watched = sdk_watch(&theirs, base, 37).await;
    assert_eq!(status(&mut sdk_watched).await, Some(TransactionStatus::Ready));
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::Ready));

    let first = node.block(base, vec![development::extrinsic(37)]);
    sdk_best(&theirs, first).await;
    best(&own, first).await;
    assert_eq!(status(&mut sdk_watched).await, Some(TransactionStatus::InBlock((first, 0))));
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::InBlock((first, 0))));
    assert!(own.status().is_empty());

    let other = node.runtime_table_at(base, &[(37, valid.clone()), (38, valid)]);
    assert_ne!(other, first);
    sdk_best(&theirs, other).await;
    best(&own, other).await;
    assert_eq!(sdk_ready(&theirs), [hash(37)]);
    becomes(&mut node, &own, &[hash(37)]).await;
    assert!(quiet(&mut sdk_watched), "the SDK's pool reports no retraction");
    assert!(quiet(&mut watched));

    let second = node.block(other, vec![development::extrinsic(38), development::extrinsic(37)]);
    sdk_best(&theirs, second).await;
    best(&own, second).await;
    assert_eq!(status(&mut sdk_watched).await, Some(TransactionStatus::InBlock((second, 1))));
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::InBlock((second, 1))));
    let finalized =
        || ChainEvent::Finalized { hash: second, tree_route: Arc::from(vec![base, other]) };
    within(theirs.maintain(finalized())).await;
    within(own.maintain(finalized())).await;
    for stream in [&mut sdk_watched, &mut watched] {
        assert_eq!(status(stream).await, Some(TransactionStatus::Finalized((second, 1))));
        assert_eq!(status(stream).await, None);
    }
    assert!(own.status().is_empty());
    assert!(own.ready_transaction(&hash(37)).is_none());
    drop((watched, sdk_watched, own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reorg_forgets_the_pruned_tags_of_the_retracted_block() {
    let (mut node, registry) = measured_node();
    let dependent = sdk::validity(5, &[10], &[20]);
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10])), (38, dependent.clone())]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    for id in [37, 38] {
        let (actual, expected) = answers(&own, &theirs, base, id).await;
        assert_eq!(actual, expected);
    }
    let included = node.block(base, vec![development::extrinsic(37)]);
    sdk_best(&theirs, included).await;
    best(&own, included).await;
    assert_eq!(sdk_ready(&theirs), [hash(38)]);
    becomes(&mut node, &own, &[hash(38)]).await;
    let side = node
        .runtime_table_at(base, &[(37, Err(InvalidTransaction::BadProof.into())), (38, dependent)]);
    sdk_best(&theirs, side).await;
    checked_best(&mut node, &registry, &own, included, side).await;
    assert_eq!(sdk_ready(&theirs), []);
    assert_eq!(ready(&own), []);
    let futures = |pool: &TransactionPool| {
        pool.futures().iter().map(|transaction| *transaction.hash()).collect::<Vec<_>>()
    };
    let sdk_futures: Vec<_> =
        theirs.futures().iter().map(|transaction| *transaction.hash()).collect();
    assert_eq!(sdk_futures, [hash(38)]);
    assert_eq!(futures(&own), sdk_futures);
    drop((own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reorg_starts_with_the_sdks_nearest_active_view() {
    let (mut node, registry) = measured_node();
    let common = sdk::validity(5, &[], &[20]);
    let side_only = sdk::validity(10, &[], &[10]);
    let refused = Err(InvalidTransaction::Payment.into());
    let base = node.runtime_table(&[(38, common.clone())]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let (actual, expected) = answers(&own, &theirs, base, 38).await;
    assert_eq!(actual, expected);

    let side = node.runtime_table_at(base, &[(37, side_only), (38, common.clone())]);
    sdk_best(&theirs, side).await;
    best(&own, side).await;
    let former = node.runtime_table_at(base, &[(38, common.clone()), (37, refused.clone())]);
    sdk_best(&theirs, former).await;
    best(&own, former).await;
    let (actual, expected) = answers(&own, &theirs, former, 37).await;
    assert_eq!(actual, expected);
    let side_ready: Vec<_> = within(theirs.ready_at(side)).await.map(|tx| *tx.hash()).collect();
    assert_eq!(side_ready, [hash(37), hash(38)]);

    let next = node.runtime_table_at(side, &[(37, refused), (38, common)]);
    best(&own, former).await;
    let checked = completed_view_checks(&registry);
    let mut own_view = Box::pin(own.ready_at(next));
    let mut sdk_view = Box::pin(theirs.ready_at(next));
    assert!(own_view.as_mut().now_or_never().is_none());
    assert!(sdk_view.as_mut().now_or_never().is_none());
    assert!(within(own.light(&former)).await.is_some());
    within(theirs.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None })).await;
    best(&own, next).await;
    let expected: Vec<_> = within(sdk_view).await.map(|tx| *tx.hash()).collect();
    let actual: Vec<_> = within(own_view).await.map(|tx| *tx.hash()).collect();
    assert_eq!(expected, [hash(37), hash(38)]);
    assert_eq!(actual, expected);
    sdk_best(&theirs, next).await;
    let revalidated = sdk_ready(&theirs);
    assert_eq!(revalidated, [hash(38)]);
    checks_finish(&mut node, &registry, checked).await;
    best(&own, next).await;
    assert_eq!(ready(&own), revalidated);
    drop((own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_at_includes_transactions_already_in_the_mempool() {
    let node = Node::new();
    let common = sdk::validity(5, &[], &[20]);
    let available = sdk::validity(3, &[], &[30]);
    let refused = Err(InvalidTransaction::Payment.into());
    let recoverable = sdk::validity(1, &[], &[40]);
    let base = node.runtime_table(&[(38, common.clone()), (39, available.clone())]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let (actual, expected) = answers(&own, &theirs, base, 38).await;
    assert_eq!(actual, expected);

    let side = node
        .runtime_table_at(base, &[(38, common.clone()), (39, available.clone()), (40, refused)]);
    sdk_best(&theirs, side).await;
    best(&own, side).await;
    let valid = [(38, common), (39, available), (40, recoverable)];
    let former = node.runtime_table_at(base, &valid);
    sdk_best(&theirs, former).await;
    best(&own, former).await;
    let (actual, expected) = answers(&own, &theirs, former, 39).await;
    assert_eq!(actual, expected);
    let (actual, expected) = answers(&own, &theirs, former, 40).await;
    assert_eq!(actual, expected);
    let both = [hash(38), hash(39)];
    assert_eq!(drained(within(theirs.ready_at(side)).await, usize::MAX), both);
    assert_eq!(drained(within(own.ready_at(side)).await, usize::MAX), both);

    // A momentary invalidity removes the transaction from the side view and leaves the mempool entry.
    let stale = || -> TxInvalidityReportMap<H256> {
        [(hash(39), Some(InvalidTransaction::Stale.into()))].into_iter().collect()
    };
    assert_eq!(theirs.report_invalid(Some(side), stale()).len(), 0);
    assert_eq!(own.report_invalid(Some(side), stale()).len(), 0);
    assert_eq!(drained(within(theirs.ready_at(side)).await, usize::MAX), [hash(38)]);
    assert_eq!(drained(within(own.ready_at(side)).await, usize::MAX), [hash(38)]);
    let former_ready = [hash(38), hash(39), hash(40)];
    assert_eq!(sdk_ready(&theirs), former_ready);
    assert_eq!(ready(&own), former_ready);

    // Both missing transactions are now valid. The view inherits the side's ban of 40.
    let next = node.runtime_table_at(side, &valid);
    let mut own_view = Box::pin(own.ready_at(next));
    let mut sdk_view = Box::pin(theirs.ready_at(next));
    assert!(own_view.as_mut().now_or_never().is_none());
    assert!(sdk_view.as_mut().now_or_never().is_none());
    assert!(within(own.light(&former)).await.is_some());
    within(theirs.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None })).await;
    best(&own, next).await;
    let expected: Vec<_> = within(sdk_view).await.map(|tx| *tx.hash()).collect();
    let actual: Vec<_> = within(own_view).await.map(|tx| *tx.hash()).collect();
    assert_eq!(expected, both);
    assert_eq!(actual, expected);
    drop((own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retracted_body_transaction_enters_the_authors_ready_view() {
    let node = Node::new();
    let retracted = sdk::validity(10, &[], &[10]);
    let pending = sdk::validity(5, &[], &[20]);
    let base = node.runtime_table(&[(37, retracted.clone()), (38, pending.clone())]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let (actual, expected) = answers(&own, &theirs, base, 38).await;
    assert_eq!(actual, expected);
    let included = node.block(base, vec![development::extrinsic(37)]);
    sdk_best(&theirs, included).await;
    best(&own, included).await;
    assert_eq!(sdk_ready(&theirs), [hash(38)]);
    assert_eq!(ready(&own), [hash(38)]);

    let side = node.runtime_table_at(
        base,
        &[(37, retracted), (38, pending), (39, sdk::validity(1, &[], &[30]))],
    );
    sdk_best(&theirs, side).await;
    best(&own, side).await;
    let expected: Vec<_> = within(theirs.ready_at(side)).await.map(|tx| *tx.hash()).collect();
    let actual: Vec<_> = within(own.ready_at(side)).await.map(|tx| *tx.hash()).collect();
    assert_eq!(expected, [hash(37), hash(38)]);
    assert_eq!(actual, expected);

    let reenacted = node.block(side, vec![development::extrinsic(37)]);
    sdk_best(&theirs, reenacted).await;
    best(&own, reenacted).await;
    let expected: Vec<_> = within(theirs.ready_at(reenacted)).await.map(|tx| *tx.hash()).collect();
    let actual: Vec<_> = within(own.ready_at(reenacted)).await.map(|tx| *tx.hash()).collect();
    assert_eq!(expected, [hash(38)]);
    assert_eq!(actual, expected);
    drop((own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finality_revalidates_a_future_transaction_that_view_maintenance_kept() {
    let node = Node::new();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[1], &[10]))]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let mut watched = watch(&own, base, 37).await;
    let mut sdk_watched = sdk_watch(&theirs, base, 37).await;
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::Future));
    assert_eq!(status(&mut sdk_watched).await, Some(TransactionStatus::Future));

    let mut route = vec![base];
    for _ in 0..10 {
        let parent = *route.last().unwrap();
        route.push(node.child(parent));
    }
    let last = *route.last().unwrap();
    let next = node.runtime_table_at(last, &[(37, Err(InvalidTransaction::Payment.into()))]);
    sdk_best(&theirs, next).await;
    best(&own, next).await;
    assert_eq!(theirs.status().future, 1);
    assert_eq!(own.status().future, 1);
    let route: Arc<[H256]> = route.into();
    let finalized = || ChainEvent::Finalized { hash: next, tree_route: Arc::clone(&route) };
    within(theirs.maintain(finalized())).await;
    within(own.maintain(finalized())).await;
    assert!(theirs.status().is_empty(), "SDK mempool invalidated the future transaction");
    let expected = Some(TransactionStatus::Invalid);
    let sdk_status = tokio::time::timeout(wait::ANSWER, sdk_watched.next()).await;
    assert_eq!(sdk_status.expect("SDK finalized validation sends the watch status"), expected);
    let own_status = tokio::time::timeout(wait::ANSWER, watched.next()).await;
    assert_eq!(own_status.expect("own finalized validation sends the watch status"), expected);
    assert!(own.status().is_empty());
    assert!(theirs.status().is_empty());
    drop((watched, sdk_watched, own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revalidation_on_the_best_view_keeps_transactions_held_by_another_view() {
    let (mut node, registry) = measured_node();
    let unknown: TransactionValidity = Err(UnknownTransaction::CannotLookup.into());
    let invalid: TransactionValidity = Err(InvalidTransaction::BadProof.into());
    let kept = sdk::validity(1, &[], &[30]);
    let base = node.runtime_table(&[
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[], &[20])),
        (39, kept.clone()),
    ]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let mut watches = Vec::new();
    for id in [37, 38, 39] {
        let mut ours = watch(&own, base, id).await;
        let mut sdk = sdk_watch(&theirs, base, id).await;
        assert_eq!(status(&mut sdk).await, Some(TransactionStatus::Ready));
        assert_eq!(status(&mut ours).await, Some(TransactionStatus::Ready));
        watches.push((ours, sdk));
    }

    let next = node.runtime_table_at(base, &[(37, unknown), (38, invalid), (39, kept)]);
    sdk_best(&theirs, next).await;
    checked_best(&mut node, &registry, &own, base, next).await;
    assert_eq!(sdk_ready(&theirs), [hash(39)]);
    assert_eq!(ready(&own), [hash(39)]);
    for (ours, sdk) in &mut watches {
        assert!(quiet(sdk), "the SDK's other view still holds the transaction");
        assert!(quiet(ours));
    }
    for id in [37, 38] {
        let (actual, expected) = answers(&own, &theirs, next, id).await;
        assert_eq!(actual, expected);
        assert_eq!(
            actual,
            format!("{:?}", Err::<H256, _>(Error::AlreadyImported(Box::new(hash(id)))))
        );
    }
    assert_eq!((own.status().ready, own.status().future), (1, 0));
    assert_eq!((theirs.status().ready, theirs.status().future), (1, 0));
    drop((watches, own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_view_checks_take_effect_on_the_same_event_as_the_sdk() {
    let (mut node, registry) = measured_node();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let (actual, expected) = answers(&own, &theirs, base, 37).await;
    assert_eq!(actual, expected);

    let checked = completed_view_checks(&registry);
    let next = node.runtime_table_at(base, &[(37, Err(InvalidTransaction::Payment.into()))]);
    within(theirs.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None })).await;
    best(&own, next).await;
    checks_finish(&mut node, &registry, checked).await;
    assert!(within(own.light(&next)).await.is_some());
    let expected = sdk_ready(&theirs);
    assert_eq!(expected, [hash(37)]);
    assert_eq!(ready(&own), expected);

    within(theirs.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None })).await;
    best(&own, next).await;
    assert_eq!(sdk_ready(&theirs), []);
    assert_eq!(ready(&own), []);
    drop((own, theirs));
    node.shutdown().await;
}

fn completed_view_checks(registry: &Registry) -> u64 {
    let registered = registry.gather();
    let views = registered
        .iter()
        .find(|family| {
            family.get_name() == "substrate_sub_txpool_view_revalidation_duration_seconds"
        })
        .unwrap();
    views.get_metric().iter().map(|metric| metric.get_histogram().get_sample_count()).sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_runtime_api_error_removes_the_ready_transaction_from_the_new_view() {
    let (mut node, registry) = measured_node();
    let base = node.runtime(Some(sdk::validity(10, &[], &[10])), 3);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    sdk_best(&theirs, base).await;
    best(&own, base).await;
    let (actual, expected) = answers(&own, &theirs, base, 37).await;
    assert_eq!(actual, expected);
    assert_eq!(sdk_ready(&theirs), [hash(37)]);
    assert_eq!(ready(&own), [hash(37)]);

    let next = node.runtime_at(base, None, 3);
    sdk_best(&theirs, next).await;
    checked_best(&mut node, &registry, &own, base, next).await;
    assert_eq!(sdk_ready(&theirs), []);
    assert_eq!(ready(&own), []);
    let mut admission = Vec::with_capacity(crate::pool::COMMANDS);
    for _ in 0..crate::pool::COMMANDS {
        admission.push(within(own.commands.reserve()).await.unwrap());
    }
    assert_eq!(own.commands.capacity(), 0);
    let former: Vec<_> = within(own.ready_at(base)).await.map(|tx| *tx.hash()).collect();
    let expected: Vec<_> = within(theirs.ready_at(base)).await.map(|tx| *tx.hash()).collect();
    assert_eq!(former, expected);
    assert_eq!(former, [hash(37)]);
    drop(admission);
    drop((own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_at_answers_for_its_block_and_an_author_that_cannot_wait_as_the_sdk_pool() {
    let (mut node, registry) = measured_node();
    let base = node.runtime_table(&[
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[], &[20])),
        (39, sdk::validity(1, &[10], &[30])),
    ]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    for id in [38, 39, 37] {
        let (actual, expected) = answers(&own, &theirs, base, id).await;
        assert_eq!(actual, expected);
    }
    let all = hashes(&[37, 38, 39]);
    assert_eq!(drained(within(theirs.ready_at(base)).await, usize::MAX), all);
    assert_eq!(drained(within(own.ready_at(base)).await, usize::MAX), all);
    let nowhere = H256::repeat_byte(9);
    let short = Duration::from_millis(10);
    assert_eq!(
        drained(within(theirs.ready_at_with_timeout(nowhere, short)).await, usize::MAX),
        all
    );
    assert_eq!(drained(within(own.ready_at_with_timeout(nowhere, short)).await, usize::MAX), all);

    let next = node.block(base, vec![development::extrinsic(37)]);
    let light = hashes(&[38, 39]);
    assert_eq!(drained(within(theirs.ready_at_with_timeout(next, short)).await, usize::MAX), light);
    assert_eq!(drained(within(own.ready_at_with_timeout(next, short)).await, usize::MAX), light);
    assert_eq!(ready(&own), all, "an answer ahead of the best block changes no fork");
    let mut sdk_waiting = theirs.ready_at(next);
    let mut waiting = own.ready_at(next);
    assert!(futures::poll!(&mut sdk_waiting).is_pending());
    assert!(futures::poll!(&mut waiting).is_pending());
    let checked = completed_view_checks(&registry);
    within(theirs.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None })).await;
    best(&own, next).await;
    assert_eq!(drained(within(sdk_waiting).await, usize::MAX), light);
    let answered: Vec<_> = within(waiting).await.collect();
    assert_eq!(answered.iter().map(|transaction| *transaction.hash()).collect::<Vec<_>>(), light);
    checks_finish(&mut node, &registry, checked).await;
    within(theirs.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None })).await;
    best(&own, next).await;
    assert!(own.ready().all(|transaction| transaction.at().hash == next));
    assert_eq!(ready(&own), light);
    assert_eq!(drained(within(theirs.ready_at(base)).await, usize::MAX), all);
    assert_eq!(drained(within(own.ready_at(base)).await, usize::MAX), all);

    let stale = || -> TxInvalidityReportMap<H256> {
        [(hash(38), Some(InvalidTransaction::Stale.into()))].into_iter().collect()
    };
    assert_eq!(theirs.report_invalid(Some(base), stale()).len(), 0);
    assert_eq!(own.report_invalid(Some(base), stale()).len(), 0);
    let remaining = hashes(&[37, 39]);
    assert_eq!(drained(within(theirs.ready_at(base)).await, usize::MAX), remaining);
    assert_eq!(drained(within(own.ready_at(base)).await, usize::MAX), remaining);
    let invalid = || -> TxInvalidityReportMap<H256> { [(hash(37), None)].into_iter().collect() };
    let theirs_removed = theirs.report_invalid(Some(base), invalid());
    let own_removed = own.report_invalid(Some(base), invalid());
    assert_eq!(
        theirs_removed.iter().map(|transaction| *transaction.hash()).collect::<Vec<_>>(),
        [hash(37)]
    );
    assert_eq!(
        own_removed.iter().map(|transaction| *transaction.hash()).collect::<Vec<_>>(),
        [hash(37)]
    );
    assert_eq!(
        drained(within(own.ready_at(base)).await, usize::MAX),
        drained(within(theirs.ready_at(base)).await, usize::MAX)
    );
    assert_eq!(ready(&own), light);
    drop((answered, own_removed, theirs_removed, own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reported_transactions_leave_as_they_leave_the_sdk_pool() {
    let mut node = Node::new();
    let rows = [
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[10], &[20])),
        (39, sdk::validity(1, &[], &[30])),
        (40, sdk::validity(1, &[77], &[40])),
    ];
    let base = node.runtime_table(&rows);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let mut watches = Vec::new();
    for id in [37, 38, 39] {
        let mut ours = watch(&own, base, id).await;
        let mut sdk = sdk_watch(&theirs, base, id).await;
        assert_eq!(status(&mut sdk).await, Some(TransactionStatus::Ready));
        assert_eq!(status(&mut ours).await, Some(TransactionStatus::Ready));
        watches.push((ours, sdk));
    }
    let (actual, expected) = answers(&own, &theirs, base, 40).await;
    assert_eq!(actual, expected);
    assert_eq!((own.status().ready, own.status().future), (3, 1));
    assert_eq!(own.futures()[0].hash(), &hash(40));

    let stale = || -> TxInvalidityReportMap<H256> {
        [(hash(39), Some(InvalidTransaction::Stale.into()))].into_iter().collect()
    };
    assert_eq!(theirs.report_invalid(None, stale()).len(), 0);
    assert_eq!(own.report_invalid(None, stale()).len(), 0);
    best(&own, base).await;
    assert_eq!(sdk_ready(&theirs), hashes(&[37, 38, 39]));
    assert_eq!(ready(&own), hashes(&[37, 38, 39]));
    assert_eq!(theirs.report_invalid(Some(base), stale()).len(), 0);
    assert_eq!(own.report_invalid(Some(base), stale()).len(), 0);
    best(&own, base).await;
    assert_eq!(sdk_ready(&theirs), hashes(&[37, 38]));
    assert_eq!(ready(&own), hashes(&[37, 38]), "a stale transaction leaves the reported block");
    let (actual, expected) = answers(&own, &theirs, base, 39).await;
    assert_eq!(actual, expected, "and stays in the pool");

    let report = || -> TxInvalidityReportMap<H256> {
        [(hash(37), None), (H256::repeat_byte(9), None)].into_iter().collect()
    };
    let sdk_removed = theirs.report_invalid(Some(base), report());
    let rpc_pool = Arc::clone(&own);
    let removed =
        within(tokio::task::spawn_blocking(move || rpc_pool.report_invalid(Some(base), report())))
            .await
            .unwrap();
    assert_eq!(sdk_removed.iter().map(|taken| *taken.hash()).collect::<Vec<_>>(), [hash(37)]);
    assert_eq!(removed.iter().map(|taken| *taken.hash()).collect::<Vec<_>>(), [hash(37)]);
    best(&own, base).await;
    let (ours, sdk) = &mut watches[0];
    for stream in [sdk, ours] {
        assert_eq!(status(stream).await, Some(TransactionStatus::Invalid));
        assert_eq!(status(stream).await, None);
    }
    for (ours, sdk) in watches.iter_mut().skip(1) {
        assert!(quiet(sdk), "the SDK's pool says nothing to what needed a reported transaction");
        assert!(quiet(ours));
    }
    assert_eq!(sdk_ready(&theirs), Vec::<H256>::new());
    assert_eq!(ready(&own), Vec::<H256>::new());
    for id in [37, 38] {
        let (actual, expected) = answers(&own, &theirs, base, id).await;
        assert_eq!(actual, expected, "transaction {id}");
    }

    let next = node.runtime_table_at(base, &rows);
    sdk_best(&theirs, next).await;
    best(&own, next).await;
    assert_eq!(sdk_ready(&theirs), [hash(39)]);
    becomes(&mut node, &own, &[hash(39)]).await;
    wait::eventually(
        "the transaction that needed the reported one waits again",
        wait::ANSWER,
        || format!("{:?}", own.status()),
        node.died(),
        async || own.status().future == 2,
    )
    .await;
    assert_eq!((theirs.status().ready, theirs.status().future), (1, 2));
    for (ours, sdk) in watches.iter_mut().skip(1) {
        assert!(quiet(sdk));
        assert!(quiet(ours));
    }
    drop((removed, sdk_removed, watches, own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_transactions_come_in_the_sdk_order_and_skip_what_needs_a_refused_one() {
    let (mut node, registry) = measured_node();
    let rows = [
        (1, sdk::validity(100, &[], &[10])),
        (2, sdk::validity(20, &[10], &[20])),
        (3, sdk::validity(30, &[10], &[30])),
        (4, sdk::validity(10, &[20, 30], &[40])),
        (5, sdk::validity(5, &[], &[50])),
        (6, sdk::validity(5, &[], &[60])),
        (7, sdk::validity(50, &[60], &[70])),
        (8, sdk::validity(20, &[], &[80])),
    ];
    let base = node.runtime_table(&rows);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    for id in [4, 6, 5, 3, 7, 8, 1, 2] {
        let (actual, expected) = answers(&own, &theirs, base, id).await;
        assert_eq!(actual, expected);
    }
    let order = hashes(&[1, 3, 8, 2, 4, 6, 7, 5]);
    assert_eq!(sdk_ready(&theirs), order);
    assert_eq!(ready(&own), order);
    for reported in 0..order.len() {
        let expected = drained(theirs.ready(), reported);
        assert_eq!(drained(own.ready(), reported), expected, "reported position {reported}");
        assert_eq!(drained(within(own.ready_at(base)).await, reported), expected);
    }
    assert_eq!(drained(own.ready(), 0), hashes(&[1, 8, 6, 7, 5]));
    assert_eq!(drained(own.ready(), 5), hashes(&[1, 3, 8, 2, 4, 6, 5]));

    let next = node.runtime_table_at(base, &rows);
    sdk_best(&theirs, next).await;
    checked_best(&mut node, &registry, &own, base, next).await;
    let revalidated = sdk_ready(&theirs);
    assert_ne!(revalidated, order, "the SDK's revalidation moves equal priorities");
    assert_eq!(ready(&own), revalidated);
    for reported in 0..revalidated.len() {
        let expected = drained(theirs.ready(), reported);
        assert_eq!(drained(own.ready(), reported), expected, "reported position {reported}");
    }

    let refused = || -> TxInvalidityReportMap<H256> {
        [(hash(1), Some(InvalidTransaction::BadProof.into()))].into_iter().collect()
    };
    let sdk_removed = theirs.report_invalid(Some(next), refused());
    let removed = own.report_invalid(Some(next), refused());
    assert_eq!(sdk_removed.len(), 1);
    assert_eq!(removed.len(), 1);
    best(&own, next).await;
    assert_eq!(ready(&own), sdk_ready(&theirs));
    assert_eq!(ready(&own).len(), 4);
    drop((removed, sdk_removed, own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renewed_independent_transactions_keep_the_sdk_priority_and_tie_order() {
    let (mut node, registry) = measured_node();
    let base = node.runtime_table(&[
        (1, sdk::validity(100, &[], &[10])),
        (2, sdk::validity(50, &[], &[20])),
        (3, sdk::validity(50, &[], &[30])),
    ]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    for id in [2, 3, 1] {
        let (actual, expected) = answers(&own, &theirs, base, id).await;
        assert_eq!(actual, expected);
    }
    assert_eq!(ready(&own), hashes(&[1, 2, 3]));
    let next = node.runtime_table_at(
        base,
        &[
            (1, sdk::validity(50, &[], &[10])),
            (2, sdk::validity(50, &[], &[20])),
            (3, sdk::validity(100, &[], &[30])),
        ],
    );
    sdk_best(&theirs, next).await;
    checked_best(&mut node, &registry, &own, base, next).await;
    let expected = sdk_ready(&theirs);
    assert_eq!(expected, hashes(&[3, 1, 2]));
    assert_eq!(ready(&own), expected);
    drop((own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn payment_invalid_submissions_and_retries_get_the_sdk_rpc_errors() {
    let node = Node::new();
    let unpaid = TransactionValidityError::from(InvalidTransaction::Payment);
    let base = node.runtime_table(&[(37, Err(unpaid)), (38, Err(unpaid))]);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    sdk_best(&theirs, base).await;

    for (id, expected, code) in [
        (37, Error::InvalidTransaction(InvalidTransaction::Payment), 1010),
        (37, Error::TemporarilyBanned, 1012),
        (37, Error::TemporarilyBanned, 1012),
        (38, Error::InvalidTransaction(InvalidTransaction::Payment), 1010),
        (38, Error::TemporarilyBanned, 1012),
    ] {
        let ours = submit(&own, base, id).await.unwrap_err();
        let sdk = within(theirs.submit_one(
            base,
            TransactionSource::External,
            development::extrinsic(id),
        ))
        .await
        .unwrap_err()
        .into_pool_error()
        .unwrap();
        let expected = ErrorObjectOwned::from(author::error::Error::Pool(expected));
        assert_eq!(expected.code(), code);
        assert_eq!(ErrorObjectOwned::from(author::error::Error::Pool(ours)), expected);
        assert_eq!(ErrorObjectOwned::from(author::error::Error::Pool(sdk)), expected);
        assert!(own.status().is_empty());
        assert!(theirs.status().is_empty());
    }
    drop((own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_submission_gets_the_answer_of_the_sdk_pool() {
    let node = Node::new();
    let base = node.runtime_table_for(
        TransactionSource::Local,
        &[
            (37, sdk::validity(10, &[], &[10])),
            (38, sdk::validity(5, &[77], &[20])),
            (42, sdk::validity(1, &[], &[])),
        ],
    );
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    let local = |pool: &TransactionPool, id: u32| {
        let answer = pool.submit_local(base, development::extrinsic(id));
        format!("{:?}", answer.map_err(|error| error.into_pool_error().unwrap()))
    };
    let sdk_local = |pool: &Sdk, id: u32| {
        let answer = tokio::task::block_in_place(|| {
            pool.submit_local(base, development::extrinsic(id))
                .map_err(|error| error.into_pool_error().unwrap())
        });
        format!("{answer:?}")
    };
    for (id, answer) in [
        (37, Ok(hash(37))),
        (37, Err(Error::AlreadyImported(Box::new(hash(37))))),
        (38, Ok(hash(38))),
        (41, Ok(hash(41))),
        (41, Ok(hash(41))),
        (42, Ok(hash(42))),
    ] {
        assert_eq!(sdk_local(&theirs, id), format!("{answer:?}"), "transaction {id}");
        assert_eq!(local(&own, id), format!("{answer:?}"), "transaction {id}");
    }
    best(&own, base).await;
    assert_eq!(sdk_ready(&theirs), hashes(&[37, 42]));
    assert_eq!(ready(&own), hashes(&[37, 42]));
    assert_eq!(own.ready_transaction(&hash(37)).unwrap().source(), TransactionSource::Local);
    assert_eq!((theirs.status().ready, theirs.status().future), (2, 1));
    assert_eq!((own.status().ready, own.status().future), (2, 1));
    for refused in [Error::InvalidTransaction(InvalidTransaction::Call), Error::TemporarilyBanned] {
        let (actual, expected) = answers(&own, &theirs, base, 41).await;
        assert_eq!(expected, format!("{:?}", Err::<H256, _>(refused)));
        assert_eq!(actual, expected);
    }
    drop((own, theirs));
    node.shutdown().await;
}

/// The node runtime's single worker waits for a local submission's answer while the pool's task,
/// handed to another thread, gives it.
#[test]
fn a_local_submission_answers_on_one_runtime_worker() {
    // The parent bounds the join even if the only worker cannot drive the timer.
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let node = Node::new();
                let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
                let own = node.pool();
                let submitted = tokio::spawn(async move {
                    own.submit_local(base, development::extrinsic(37)).unwrap()
                });
                assert_eq!(submitted.await.unwrap(), hash(37));
                node.shutdown().await;
            });
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_authority_can_take_a_nonpropagating_local_transaction() {
    let node = Node::with_role(&[], Role::Authority);
    let mut validity = sdk::validity(10, &[], &[10]).unwrap();
    validity.propagate = false;
    let at = node.runtime_table_for(TransactionSource::Local, &[(37, Ok(validity))]);
    let own = node.pool();
    let theirs = node.sdk(sc_transaction_pool::Options::default());
    best(&own, at).await;
    sdk_best(&theirs, at).await;

    let data = development::extrinsic(37);
    let expected = tokio::task::block_in_place(|| theirs.submit_local(at, data.clone()).unwrap());
    let actual = own.submit_local(at, data).unwrap();
    assert_eq!(actual, expected);
    let sdk = theirs.ready_transaction(&expected).unwrap();
    let ours = own.ready_transaction(&actual).unwrap();
    assert!(!sdk.is_propagable());
    assert!(!ours.is_propagable());
    assert_eq!(ready(&own), sdk_ready(&theirs));
    drop((own, theirs, sdk, ours));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revalidation_reaches_the_tail_of_the_sdks_ready_order() {
    let (mut node, registry) = measured_node();
    let count = 1088_u32;
    let mut rows: Vec<_> = (0..count)
        .map(|id| {
            let validity = ValidTransaction {
                priority: u64::from(count - id),
                requires: Vec::new(),
                provides: vec![id.encode()],
                longevity: 64,
                propagate: true,
            };
            (id, Ok(validity))
        })
        .collect();
    let base = node.runtime_table(&rows);
    let own = node.pool();
    let theirs = node.sdk_revalidation();
    best(&own, base).await;
    sdk_best(&theirs, base).await;
    for id in 0..count {
        let (actual, expected) = answers(&own, &theirs, base, id).await;
        assert_eq!(actual, expected);
    }
    let last = hash(count - 1);
    assert_eq!(sdk_ready(&theirs).last(), Some(&last));
    assert_eq!(ready(&own), sdk_ready(&theirs));
    rows.last_mut().unwrap().1 = Err(InvalidTransaction::Payment.into());

    let next = node.runtime_table_at(base, &rows);
    sdk_best(&theirs, next).await;
    checked_best(&mut node, &registry, &own, base, next).await;
    let expected = sdk_ready(&theirs);
    assert_eq!(expected.len(), usize::try_from(count).unwrap() - 1);
    assert!(!expected.contains(&last));
    assert_eq!(ready(&own), expected);
    assert!(matches!(
        submit(&own, next, count).await,
        Err(Error::InvalidTransaction(InvalidTransaction::Call))
    ));
    drop((own, theirs));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_transactions_are_announced_and_a_slow_watcher_loses_its_watch() {
    let node = Node::new();
    let base = node
        .runtime_table(&[(37, sdk::validity(10, &[], &[10])), (38, sdk::validity(5, &[], &[20]))]);
    let own = node.pool();
    let mut announcements = own.import_notification_stream();
    assert_eq!(own.submit_local(base, development::extrinsic(37)).unwrap(), hash(37));
    best(&own, base).await;
    assert!(
        own.ready_transaction(&hash(37)).is_none(),
        "the runtime only validates external transactions"
    );
    assert!(announcements.next().now_or_never().is_none());
    assert_eq!(submit(&own, base, 37).await.unwrap(), hash(37));
    assert_eq!(within(announcements.next()).await, Some(hash(37)));
    let external = own.ready_transaction(&hash(37)).unwrap();
    assert_eq!(external.source(), TransactionSource::External);

    let mut watched = watch(&own, base, 38).await;
    assert_eq!(within(announcements.next()).await, Some(hash(38)));
    assert!(announcements.next().now_or_never().is_none());
    let peers = vec![String::from("peer")];
    for _ in 0..4 {
        own.on_broadcasted(HashMap::from([(hash(38), peers.clone())]));
    }
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::Ready));
    for _ in 0..4 {
        assert_eq!(status(&mut watched).await, Some(TransactionStatus::Broadcast(peers.clone())));
    }
    // Broadcasts beyond 64 never fabricate Missing; the record stays live until terminal delivery.
    for _ in 0..70 {
        own.on_broadcasted(HashMap::from([(hash(38), peers.clone())]));
    }
    for _ in 0..70 {
        assert_eq!(status(&mut watched).await, Some(TransactionStatus::Broadcast(peers.clone())));
    }
    assert_eq!(ready(&own), [hash(37), hash(38)]);
    drop((external, watched, announcements, own));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pool_enforces_its_limits_as_the_sdk_pool_does() {
    let node = Node::new();
    let base = node.runtime_table(&[
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[], &[20])),
        (39, sdk::validity(1, &[], &[30])),
        (40, sdk::validity(20, &[], &[40])),
    ]);
    let queue = PoolLimit { count: 2, total_bytes: 1024 };
    let queued = PoolLimit { count: 0, total_bytes: 102 };
    let limits = crate::pool::Limits {
        ready: queue.clone(),
        future: queued.clone(),
        ban_time: Duration::ZERO,
    };
    let (own, worker) = node.pool_within(node.spawn(), limits).unwrap();
    let worker = tokio::spawn(worker.run());
    let theirs = node.sdk(sc_transaction_pool::Options {
        ready: queue,
        future: queued,
        reject_future_transactions: false,
        ban_time: Duration::ZERO,
    });
    best(&own, base).await;
    within(theirs.maintain(ChainEvent::NewBestBlock { hash: base, tree_route: None })).await;
    for id in [37, 38, 39, 40] {
        let expected = within(theirs.submit_one(
            base,
            TransactionSource::External,
            development::extrinsic(id),
        ))
        .await
        .map_err(|error| error.into_pool_error().unwrap());
        assert_eq!(format!("{:?}", submit(&own, base, id).await), format!("{expected:?}"));
    }
    assert!(matches!(submit(&own, base, 39).await, Err(Error::ImmediatelyDropped)));
    let expected: Vec<H256> = theirs.ready().map(|transaction| *transaction.hash()).collect();
    assert_eq!(expected, [hash(40), hash(37)]);
    assert_eq!(ready(&own), expected);
    assert_eq!((own.status().ready, own.status().future), (2, 0));

    let large = OpaqueExtrinsic::from_bytes(&vec![1_u8; 2000].encode()).unwrap();
    let refused = within(own.submit_one(base, TransactionSource::External, large))
        .await
        .map_err(|error| error.into_pool_error().unwrap());
    assert!(matches!(refused, Err(Error::ImmediatelyDropped)), "{refused:?}");

    let local = development::extrinsic(41);
    let expected = tokio::task::block_in_place(|| {
        theirs.submit_local(base, local.clone()).unwrap_err().into_pool_error().unwrap()
    });
    let actual = own.submit_local(base, local).unwrap_err().into_pool_error().unwrap();
    assert!(matches!(expected, Error::InvalidTransaction(InvalidTransaction::Call)));
    assert!(matches!(actual, Error::InvalidTransaction(InvalidTransaction::Call)));

    let remove = || -> TxInvalidityReportMap<H256> { [(hash(40), None)].into_iter().collect() };
    assert_eq!(theirs.report_invalid(None, remove()).len(), 1);
    assert_eq!(own.report_invalid(None, remove()).len(), 1);
    best(&own, base).await;
    let invalid = Error::InvalidTransaction(InvalidTransaction::Call);
    assert_eq!(
        format!("{:?}", submit(&own, base, 41).await),
        format!("{:?}", Err::<H256, _>(invalid))
    );
    assert!(matches!(submit(&own, base, 41).await, Err(Error::TemporarilyBanned)));
    let next = node.child(base);
    best(&own, next).await;
    assert!(matches!(
        submit(&own, next, 41).await,
        Err(Error::InvalidTransaction(InvalidTransaction::Call))
    ));
    drop((own, theirs));
    within(worker).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conclude_ends_superseded_queued_background_validation_without_leaking_permits() {
    let mut node = Node::new();
    let base = node.runtime_table(&[
        (37, sdk::validity(10, &[], &[10])),
        (40, sdk::validity(5, &[], &[20])),
        (41, sdk::validity(5, &[], &[30])),
    ]);
    let (own, mut worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let incoming =
        crate::pool::Incoming::try_new(development::extrinsic(37), worker.bytes()).unwrap();
    let answered = worker
        .submit(
            &base,
            crate::pool::forks::Submission::Checked(TransactionSource::External),
            incoming,
            WatchMode::Unwatched,
        )
        .await;
    assert_eq!(answered.result.unwrap().hash, hash(37));
    let next = node.child(base);
    let _ = worker.best(&next, &[], &[]);
    let queue = worker.forks.as_ref().unwrap().validator();
    let at = node.at(next);
    let mut blocked = Vec::new();
    let mut resumes = Vec::new();
    for id in [40, 41] {
        let tx = crate::pool::tests::transaction(development::extrinsic(id));
        let (entering, resume) = queue.hold_validating();
        blocked
            .push(queue.validate(&tx, TransactionSource::External, Arc::clone(&at)).await.unwrap());
        within(entering).await.unwrap();
        resumes.push(resume);
    }
    worker.step();
    assert!(worker.background.running.is_some());
    assert_eq!(queue.available_jobs(), 1);
    worker.conclude();
    assert!(worker.background.running.is_none());
    wait::eventually(
        "superseded queued validation released its permit immediately",
        wait::ANSWER,
        || format!("jobs {}", queue.available_jobs()),
        node.died(),
        async || queue.available_jobs() == 2,
    )
    .await;
    for resume in resumes {
        resume.send(()).unwrap();
    }
    for pending in blocked {
        let _ = within(crate::pool::validation::Validation::wait(pending)).await.unwrap();
    }
    wait::eventually(
        "all permits returned after running validations finished",
        wait::ANSWER,
        || format!("jobs {}; work {}", queue.available_jobs(), queue.available_work()),
        node.died(),
        async || queue.available_jobs() == 4 && queue.available_work() == 2,
    )
    .await;
    assert_eq!(
        queue.calls(),
        3,
        "superseded queued background validation never called the runtime"
    );
    drop((at, queue, worker, own));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pool_submission_waits_for_a_validation_permit_and_succeeds() {
    let mut node = Node::new();
    let base = node.runtime_table(&[
        (37, sdk::validity(10, &[], &[10])),
        (40, sdk::validity(5, &[], &[20])),
        (41, sdk::validity(5, &[], &[30])),
        (42, sdk::validity(5, &[], &[40])),
        (43, sdk::validity(5, &[], &[50])),
        (44, sdk::validity(5, &[], &[60])),
    ]);
    let (own, mut worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let initial =
        crate::pool::Incoming::try_new(development::extrinsic(37), worker.bytes()).unwrap();
    let answered = worker
        .submit(
            &base,
            crate::pool::forks::Submission::Checked(TransactionSource::External),
            initial,
            WatchMode::Unwatched,
        )
        .await;
    assert_eq!(answered.result.unwrap().hash, hash(37));
    let queue = worker.forks.as_ref().unwrap().validator();
    let at = node.at(base);
    let mut blocked = Vec::new();
    let mut resumes = Vec::new();
    for id in [40, 41] {
        let tx = crate::pool::tests::transaction(development::extrinsic(id));
        let (entering, resume) = queue.hold_validating();
        blocked
            .push(queue.validate(&tx, TransactionSource::External, Arc::clone(&at)).await.unwrap());
        within(entering).await.unwrap();
        resumes.push(resume);
    }
    for id in [42, 43] {
        let tx = crate::pool::tests::transaction(development::extrinsic(id));
        blocked
            .push(queue.validate(&tx, TransactionSource::External, Arc::clone(&at)).await.unwrap());
    }
    assert_eq!(queue.available_jobs(), 0);
    let waiting =
        crate::pool::Incoming::try_new(development::extrinsic(44), worker.bytes()).unwrap();
    let worker_task = tokio::spawn(worker.run());
    let (reply, mut answer) = tokio::sync::oneshot::channel();
    within(own.commands.send(crate::pool::Command::Submit {
        at: base,
        source: TransactionSource::External,
        transaction: waiting,
        watch: WatchMode::Unwatched,
        reply,
    }))
    .await
    .unwrap();
    wait::eventually(
        "worker popped the submission and parked on a validation permit",
        wait::ANSWER,
        || format!("commands capacity {}", own.commands.capacity()),
        node.died(),
        async || own.commands.capacity() == crate::pool::COMMANDS,
    )
    .await;
    tokio::task::yield_now().await;
    assert!(matches!(answer.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));
    assert_eq!(queue.available_jobs(), 0);
    for resume in resumes {
        resume.send(()).unwrap();
    }
    assert_eq!(within(answer).await.unwrap().unwrap().hash, hash(44));
    for pending in blocked {
        let _ = within(crate::pool::validation::Validation::wait(pending)).await.unwrap();
    }
    drop((at, queue, own));
    within(worker_task).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_author_does_not_wait_behind_queued_submissions() {
    let mut node = Node::new();
    let base = node.runtime_table(&[
        (37, sdk::validity(10, &[], &[10])),
        (38, sdk::validity(5, &[], &[20])),
        (39, sdk::validity(1, &[], &[30])),
    ]);
    let next = node.child(base);
    let (own, mut worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let own = Arc::new(own);
    let first = crate::pool::Incoming::try_new(development::extrinsic(37), worker.bytes()).unwrap();
    let checked = crate::pool::forks::Submission::Checked(TransactionSource::External);
    let answered = worker.submit(&base, checked, first, WatchMode::Unwatched).await;
    assert_eq!(answered.result.unwrap().hash, hash(37));
    let queue = worker.forks.as_ref().unwrap().validator();
    let (entered, resume_first) = queue.hold_validating();
    let (_queued, resume_second) = queue.hold_validating();
    let worker_task = tokio::spawn(worker.run());
    let submitted = |id| {
        let own = Arc::clone(&own);
        tokio::spawn(async move { submit(&own, base, id).await })
    };
    let running = submitted(38);
    within(entered).await.unwrap();
    let waiting = submitted(39);
    wait::eventually(
        "the second submission waits for the first",
        wait::ANSWER,
        || format!("commands capacity {}", own.commands.capacity()),
        node.died(),
        async || own.commands.capacity() < crate::pool::COMMANDS,
    )
    .await;
    let mut asked = Box::pin(own.light(&next));
    assert!(asked.as_mut().now_or_never().is_none());
    let report =
        PoolRemoveRequest { at: None, momentary: Vec::new(), invalid: Vec::from([hash(37)]) };
    let mut reported = Box::pin(own.remove_invalid(report));
    assert!(reported.as_mut().now_or_never().is_none());
    resume_first.send(()).unwrap();
    let light = within(asked).await.unwrap();
    assert_eq!(light.transactions().map(|tx| *tx.hash()).collect::<Vec<_>>(), hashes(&[37, 38]));
    let removed = within(reported).await.unwrap();
    assert_eq!(removed.iter().map(|tx| *tx.hash()).collect::<Vec<_>>(), [hash(37)]);
    resume_second.send(()).unwrap();
    assert_eq!(within(running).await.unwrap().unwrap(), hash(38));
    assert_eq!(within(waiting).await.unwrap().unwrap(), hash(39));
    drop((light, removed, queue, own));
    within(worker_task).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reorg_restores_a_transaction_although_an_author_asks_during_its_check() {
    let node = Node::new();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
    let retracted = node.block(base, vec![development::extrinsic(37)]);
    let side = node.runtime_table_at(base, &[(37, sdk::validity(9, &[], &[10]))]);
    let (own, mut worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let route = sp_blockchain::tree_route(&*worker.chain.client, retracted, side).unwrap();
    let event = ChainEvent::NewBestBlock { hash: side, tree_route: Some(Arc::new(route)) };
    let (done, maintained) = tokio::sync::oneshot::channel();
    worker.begin_maintenance(crate::pool::worker::Maintenance { event, done }).unwrap();
    assert!(worker.pruning.is_some());
    let (reply, light) = tokio::sync::oneshot::channel();
    worker.light(&side, reply).unwrap();
    assert_eq!(within(light).await.unwrap().transactions().len(), 0);
    let worker_task = tokio::spawn(worker.run());
    within(maintained).await.unwrap();
    assert_eq!(ready(&own), [hash(37)]);
    drop(own);
    within(worker_task).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finality_mempool_recheck_is_not_starved_by_continuous_commands() {
    let mut node = Node::new();
    let future = sdk::validity(10, &[1], &[10]);
    let base = node.runtime_table(&[(37, future.clone()), (38, future)]);
    let (own, worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let own = Arc::new(own);
    let worker_task = tokio::spawn(worker.run());
    best(&own, base).await;
    assert_eq!(submit(&own, base, 37).await.unwrap(), hash(37));

    let mut chain = vec![base];
    for step in 0..crate::pool::worker::FINALITY_BACKLOG + 1 {
        let parent = *chain.last().unwrap();
        let next = node.child(parent);
        chain.push(next);
        if step == 6 {
            best(&own, next).await;
        }
    }
    let at_eight = chain[7];
    let mut watched = watch(&own, at_eight, 38).await;
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::Future));
    let last = node.runtime_table_at(
        *chain.last().unwrap(),
        &[
            (37, Err(InvalidTransaction::Payment.into())),
            (38, Err(InvalidTransaction::Payment.into())),
        ],
    );
    chain.push(last);
    best(&own, last).await;

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let mut floods = Vec::new();
    for worker_id in 0..2_u32 {
        let flood_pool = Arc::clone(&own);
        let stop = stop_rx.clone();
        floods.push(tokio::spawn(async move {
            let mut id = 1000_u32 + worker_id * 100_000;
            while !*stop.borrow() {
                let _ = flood_pool
                    .submit_one(last, TransactionSource::External, development::extrinsic(id))
                    .await;
                id = id.wrapping_add(1);
            }
        }));
    }
    for [parent, finalized_hash] in chain.array_windows::<2>() {
        let finalized =
            ChainEvent::Finalized { hash: *finalized_hash, tree_route: Arc::from(vec![*parent]) };
        within(own.maintain(finalized)).await;
    }
    assert_eq!(status(&mut watched).await, Some(TransactionStatus::Invalid));
    wait::eventually(
        "finalized mempool recheck removed the invalidated transaction under flood",
        wait::ANSWER,
        || format!("{:?}", own.status()),
        node.died(),
        async || own.status().future == 1,
    )
    .await;
    let _ = stop_tx.send(true);
    for flood in floods {
        within(flood).await.unwrap();
    }
    drop((watched, own));
    within(worker_task).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_pruning_route_exceeding_workspace_defers_without_stopping_worker() {
    let node = Node::new();
    let base = node
        .runtime_table(&[(37, sdk::validity(10, &[], &[10])), (38, sdk::validity(5, &[], &[20]))]);
    let limits = crate::pool::Limits {
        ready: PoolLimit { count: 4, total_bytes: 1024 },
        future: PoolLimit { count: 4, total_bytes: 1024 },
        ban_time: Duration::from_secs(1),
    };
    let (own, mut worker) = node.pool_within(node.spawn(), limits).unwrap();
    let initial =
        crate::pool::Incoming::try_new(development::extrinsic(37), worker.bytes()).unwrap();
    let answered = worker
        .submit(
            &base,
            crate::pool::forks::Submission::Checked(TransactionSource::External),
            initial,
            WatchMode::Unwatched,
        )
        .await;
    assert_eq!(answered.result.unwrap().hash, hash(37));
    let workspace_remaining = worker.forks.as_ref().unwrap().workspace().remaining();
    // Build a catch-up route whose enacted extrinsic hashes exceed the entire maintenance
    // workspace budget so pruning defers instead of stopping the pool worker.
    let blocks = 12_usize;
    let per_block = workspace_remaining / (10 * size_of::<H256>()) + 1;
    let mut tip = base;
    for block_index in 0..blocks {
        let mut body = Vec::with_capacity(per_block);
        for tx_index in 0..per_block {
            let id = u32::try_from(1_000 + block_index * per_block + tx_index).unwrap();
            body.push(development::extrinsic(id));
        }
        tip = node.block(tip, body);
    }
    let store = node.store();
    let worker_task = tokio::spawn(crate::service::supervised(
        Arc::downgrade(&store),
        "transaction-pool",
        worker.run(),
    ));
    within(own.maintain(ChainEvent::NewBestBlock { hash: tip, tree_route: None })).await;
    assert!(
        store.closed().end().is_none(),
        "a catch-up route exceeding workspace budget must defer pruning without stopping the worker"
    );
    assert_eq!(submit(&own, tip, 38).await.unwrap(), hash(38));
    let after = node.child(tip);
    within(own.maintain(ChainEvent::NewBestBlock { hash: after, tree_route: None })).await;
    assert!(store.closed().end().is_none());
    assert!(ready(&own).contains(&hash(38)));
    drop((store, own));
    within(worker_task).await.unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_budget_refusal_during_advance_defers_without_stopping_worker() {
    let node = Node::new();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
    let (own, mut worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let initial =
        crate::pool::Incoming::try_new(development::extrinsic(37), worker.bytes()).unwrap();
    let answered = worker
        .submit(
            &base,
            crate::pool::forks::Submission::Checked(TransactionSource::External),
            initial,
            WatchMode::Unwatched,
        )
        .await;
    assert_eq!(answered.result.unwrap().hash, hash(37));
    let next = node.child(base);
    let after = node.child(next);
    let budget = Arc::clone(worker.forks.as_ref().unwrap().budget());
    let held = budget.charge(budget.remaining()).unwrap();
    let store = node.store();
    let worker_task = tokio::spawn(crate::service::supervised(
        Arc::downgrade(&store),
        "transaction-pool",
        worker.run(),
    ));
    within(own.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None })).await;
    assert!(
        store.closed().end().is_none(),
        "memory refusal during fork advance must defer without stopping the worker"
    );
    drop(held);
    within(own.maintain(ChainEvent::NewBestBlock { hash: after, tree_route: None })).await;
    assert!(store.closed().end().is_none());
    assert_eq!(ready(&own), [hash(37)]);
    drop((store, own));
    within(worker_task).await.unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_removal_budget_refusal_defers_and_recovers() {
    let node = Node::new();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
    let (own, mut worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let incoming =
        crate::pool::Incoming::try_new(development::extrinsic(37), worker.bytes()).unwrap();
    let answered = worker
        .submit(
            &base,
            crate::pool::forks::Submission::Checked(TransactionSource::External),
            incoming,
            WatchMode::Unwatched,
        )
        .await;
    assert_eq!(answered.result.unwrap().hash, hash(37));
    let included = node.block(base, vec![development::extrinsic(37)]);
    let measure = node.runtime_table_at(included, &[(1, sdk::validity(1, &[], &[1]))]);
    let measure2 = node.runtime_table_at(included, &[(2, sdk::validity(1, &[], &[2]))]);
    assert_ne!(measure, measure2);
    let mut tip = node.child(included);
    assert_ne!(tip, measure);
    assert_ne!(tip, measure2);
    for _ in 0..crate::pool::worker::FINALITY_TIMEOUT {
        tip = node.child(tip);
    }
    let after = node.child(tip);
    assert_eq!(worker.best(&included, &[], &[]).unwrap(), []);
    assert_eq!(worker.best(&measure, &[], &[]).unwrap(), []);
    worker.forks.as_mut().unwrap().forget(u32::MAX);
    // `measure` and `measure2` are sibling leaves with cleared `Recent` tags: advancing from
    // `measure` to `measure2` retains `measure` in `others` and keeps `inactive` empty, giving
    // the exact shared-budget cost of `advance`.
    let budget = Arc::clone(worker.forks.as_ref().unwrap().budget());
    let measure_ready = worker.forks.as_ref().unwrap().ready();
    let before = budget.remaining();
    assert_eq!(worker.best(&measure2, &[], &[]).unwrap(), []);
    let advance_cost = before - budget.remaining();
    assert!(advance_cost > 0);
    drop(measure_ready);
    // Advance from leaf `measure2` to `tip`: `measure2` stays in `others`, `inactive` stays empty,
    // so `advance` uses `advance_cost` and `forks.remove(&stalled)` sees zero remaining bytes.
    let pinned_ready = worker.forks.as_ref().unwrap().ready();
    let held = budget.charge(budget.remaining() - advance_cost).unwrap();
    assert_eq!(worker.best(&tip, &[], &[]).unwrap(), []);
    assert_eq!(
        worker.watchers.included.len(),
        1,
        "deferred stalled removal keeps the inclusion record for retry"
    );
    drop((pinned_ready, held));
    assert_eq!(worker.best(&after, &[], &[]).unwrap(), []);
    assert_eq!(worker.watchers.included.len(), 0);
    drop((worker, own));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seventeenth_ready_waiter_is_refused_by_name() {
    let node = Node::new();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
    let future_block = H256::repeat_byte(0xAA);
    assert_ne!(future_block, base);
    let (own, worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let worker_task = tokio::spawn(worker.run());
    let mut receivers = Vec::new();
    for _ in 0..crate::pool::worker::WAITING {
        let (reply, receiver) = tokio::sync::oneshot::channel();
        within(own.authors.send(crate::pool::AuthorCommand::Ready { at: future_block, reply }))
            .await
            .unwrap();
        receivers.push(receiver);
    }
    let refused = within(own.awaited(&future_block)).await;
    assert_eq!(
        refused.err(),
        Some(crate::pool::ReadyWaitError::TooManyWaiters { limit: crate::pool::worker::WAITING })
    );
    drop(own);
    for receiver in receivers {
        assert!(within(receiver).await.is_err());
    }
    within(worker_task).await.unwrap().unwrap();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn obsolete_discarded_block_event_is_skipped_without_stopping_worker() {
    let mut node = Node::new();
    let row = (37, sdk::validity(10, &[], &[10]));
    let base = node.runtime_table(core::slice::from_ref(&row));
    let side = node.block(base, vec![development::extrinsic(1)]);
    let canonical = node.runtime_table_at(base, &[row, (38, sdk::validity(5, &[], &[20]))]);
    assert_ne!(side, canonical);
    node.finalize(canonical);
    // reason: once finality is stored, the displaced block answers its number and no body.
    let store = node.store();
    wait::eventually(
        "the displaced block's header is stored",
        wait::ANSWER,
        || format!("{:?}", store.number(side)),
        node.died(),
        async || store.number(side).unwrap().is_some(),
    )
    .await;
    let unknown = H256::repeat_byte(0xBB);
    let (own, worker) = node.pool_with_spawn(node.spawn()).unwrap();
    let worker_task = tokio::spawn(crate::service::supervised(
        Arc::downgrade(&store),
        "transaction-pool",
        worker.run(),
    ));
    assert_eq!(submit(&own, canonical, 37).await.unwrap(), hash(37));
    within(own.maintain(ChainEvent::NewBestBlock { hash: side, tree_route: None })).await;
    within(own.maintain(ChainEvent::NewBestBlock { hash: unknown, tree_route: None })).await;
    let next = node.child(canonical);
    within(own.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None })).await;
    drop(own);
    within(worker_task).await.unwrap();
    // reason: a failed worker ends the store only after its last event was answered.
    assert!(
        store.closed().end().is_none(),
        "obsolete discarded or unknown block events must not stop the worker"
    );
    drop(store);
    node.shutdown().await;
}
