//! Compile-time SDK trait proofs and unit tests for remote serving-process types.

use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
#[cfg(target_os = "linux")]
use std::collections::BTreeMap;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::thread;

use futures::StreamExt as _;
use jsonrpsee::RpcModule;
use parity_scale_codec::{Decode as _, Encode as _};
use parking_lot::Mutex;
use sc_chain_spec::ChainSpec;
use sc_client_api::backend::{Backend as _, StorageProvider as _, TrieCacheContext};
use sc_client_api::notifications::StorageNotifications;
use sc_client_api::{
    BlockBackend as _, BlockchainEvents as _, CallExecutor as _, HeaderBackend as _,
    ProofProvider as _,
};
use sc_rpc::system::Health;
use sc_service::{BlocksPruning, PruningMode, SpawnTaskHandle};
use sc_transaction_pool_api::{
    InPoolTransaction as _, MaintainedTransactionPool, TransactionPool as _, TransactionStatus,
};
use sc_utils::mpsc::TracingUnboundedSender;
use shukuzo_core::block::{Block, Header};
use shukuzo_store::frame::FrameError;
use shukuzo_workers::shared_page::{self, SharedPageReader, Snapshot};
use sp_api::{Metadata, ProvideRuntimeApi};
use sp_blockchain::{BlockGap, BlockGapType, HeaderMetadata as _};
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_keystore::Keystore;
use sp_runtime::traits::BlakeTwo256;
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidityError,
};
use sp_runtime::{Digest, OpaqueExtrinsic};
use sp_session::SessionKeys;
use sp_state_machine::{Backend as _, IterArgs, StorageIterator as _, TrieBackendStorage as _};
use sp_storage::{ChildInfo, StorageKey};
use sp_trie::{KeySpacedDBMut, LayoutV1, PrefixedMemoryDB, TrieDBMutBuilder, TrieMut as _};

use crate::boundary::wire::{
    BlockChangesCursor, BlockChangesReply, InvalidityKind, PoolReadyReply, PoolSnapshotReply,
    PoolStatusesReply, PoolSubmitReply, PooledTransaction, ReadyPromotion, Request,
    StateAvailability, StateCodeReply, StatePageReply, TxStatus, TxStatusOutcome, TxStatusRecord,
    WireError, WireTransactionSource,
};
#[cfg(target_os = "linux")]
use crate::boundary::wire::{
    BlockImportRecord, ChainEventKind, ChainEventRecord, ChainEventsReply, WireBlockOrigin,
};
use crate::boundary::{
    BoundaryClient, BoundaryError, BoundaryTransport, CallLane, PendingFlightHandle,
};
use crate::rpc::remote::backend::{RemoteBackend, RemoteTrie, RemoteTrieDb};
use crate::rpc::remote::client::{self, HeadRole, ImportSync, RemoteClient};
#[cfg(target_os = "linux")]
use crate::rpc::remote::client::{ChainTracker, WakeSource};
use crate::rpc::remote::executor::{self, RemoteCallExecutor};
use crate::rpc::remote::services::{self, RemoteKeystore, RemotePool, RemoteSystem};

type Responder =
    Box<dyn FnMut(Request, CallLane) -> Result<(Vec<u8>, Option<OwnedFd>), BoundaryError> + Send>;
type ModuleBuilder = fn(
    SpawnTaskHandle,
    Arc<RemoteClient>,
    Arc<RemotePool>,
    Arc<RemoteKeystore>,
    TracingUnboundedSender<sc_rpc::system::Request<Block>>,
    &dyn ChainSpec,
    Arc<RemoteBackend>,
) -> Result<RpcModule<()>, Box<sc_service::Error>>;

struct ScriptedTransport {
    responder: Mutex<Responder>,
}

impl ScriptedTransport {
    fn new<F>(mut responder: F) -> Arc<Self>
    where
        F: FnMut(Request, CallLane) -> Result<Vec<u8>, BoundaryError> + Send + 'static,
    {
        Self::with_fd(move |request, lane| responder(request, lane).map(|bytes| (bytes, None)))
    }

    fn with_fd<F>(responder: F) -> Arc<Self>
    where
        F: FnMut(Request, CallLane) -> Result<(Vec<u8>, Option<OwnedFd>), BoundaryError>
            + Send
            + 'static,
    {
        Arc::new(Self { responder: Mutex::new(Box::new(responder)) })
    }
}

impl BoundaryTransport for ScriptedTransport {
    fn exchange(&self, encoded_request: &[u8], lane: CallLane) -> Result<Vec<u8>, BoundaryError> {
        let request = Request::decode(&mut &encoded_request[..])
            .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        let (bytes, _fd) = (self.responder.lock())(request, lane)?;
        Ok(bytes)
    }

    fn exchange_with_fd(
        &self,
        encoded_request: &[u8],
        lane: CallLane,
    ) -> Result<(Vec<u8>, OwnedFd), BoundaryError> {
        let request = Request::decode(&mut &encoded_request[..])
            .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        let (bytes, fd) = (self.responder.lock())(request, lane)?;
        let passed = fd.ok_or(BoundaryError::Frame(FrameError::Malformed))?;
        Ok((bytes, passed))
    }

    fn open_flight(
        &self,
        _encoded_request: &[u8],
    ) -> Result<Box<dyn PendingFlightHandle>, BoundaryError> {
        Err(BoundaryError::Unsupported)
    }

    fn notify_fatal(&self, _error: &BoundaryError) {}
}

fn make_reader(snapshot: &Snapshot) -> Arc<SharedPageReader> {
    #[cfg(target_os = "linux")]
    {
        let writer = shared_page::SharedPageWriter::try_new(snapshot).unwrap();
        Arc::new(writer.reader().unwrap())
    }
    #[cfg(not(target_os = "linux"))]
    {
        Arc::new(SharedPageReader::from_snapshot(snapshot))
    }
}

fn assert_tcl_bounds<TCl, TBackend, TExPool>()
where
    TBackend: sc_client_api::backend::Backend<Block> + 'static,
    TCl: ProvideRuntimeApi<Block>
        + sp_api::CallApiAt<Block>
        + sc_client_api::ExecutorProvider<Block>
        + sc_client_api::HeaderBackend<Block>
        + sp_blockchain::HeaderMetadata<Block, Error = sp_blockchain::Error>
        + sc_client_api::BlockBackend<Block>
        + sc_client_api::StorageProvider<Block, TBackend>
        + sc_client_api::ProofProvider<Block>
        + sc_client_api::BlockchainEvents<Block>
        + Send
        + Sync
        + 'static,
    <TCl as ProvideRuntimeApi<Block>>::Api: SessionKeys<Block> + Metadata<Block>,
    TExPool: MaintainedTransactionPool<Block = Block, Hash = H256> + 'static,
{
}

fn assert_keystore_bound<K: Keystore + 'static>() {}

#[expect(
    clippy::result_large_err,
    reason = "sc_service::gen_rpc_module requires an extra-RPC builder returning sc_service::Error by value"
)]
fn empty_extra_rpc(
    _executor: sc_rpc::SubscriptionTaskExecutor,
) -> Result<RpcModule<()>, sc_service::Error> {
    Ok(RpcModule::new(()))
}

fn build_remote_rpc_module(
    spawn_handle: SpawnTaskHandle,
    client: Arc<RemoteClient>,
    transaction_pool: Arc<RemotePool>,
    keystore: Arc<RemoteKeystore>,
    system_rpc_tx: TracingUnboundedSender<sc_rpc::system::Request<Block>>,
    chain_spec: &dyn ChainSpec,
    backend: Arc<RemoteBackend>,
) -> Result<RpcModule<()>, Box<sc_service::Error>> {
    let state_pruning = Some(PruningMode::ArchiveCanonical);
    sc_service::gen_rpc_module(
        spawn_handle,
        client,
        transaction_pool,
        keystore,
        system_rpc_tx,
        String::from("shukuzo"),
        String::from("0.1.0"),
        chain_spec,
        &state_pruning,
        BlocksPruning::KeepFinalized,
        backend,
        &empty_extra_rpc,
        None,
    )
    .map_err(Box::new)
}

#[test]
fn remote_types_satisfy_gen_rpc_module_bounds() {
    assert_tcl_bounds::<RemoteClient, RemoteBackend, RemotePool>();
    assert_keystore_bound::<RemoteKeystore>();
    client::assert_runtime_api_bounds::<<RemoteClient as ProvideRuntimeApi<Block>>::Api>();
    services::assert_pool_bounds::<RemotePool>();
    let _builder: ModuleBuilder = build_remote_rpc_module;
}

#[test]
fn shared_page_info_pool_status_health_and_storage_subscriber_probe_hold() {
    let transport = ScriptedTransport::new(|_request, _lane| Err(BoundaryError::Unsupported));
    let client = BoundaryClient::new(transport);
    let genesis = [0x01; 32];
    let flags = shared_page::HAS_FINALIZED_STATE
        | shared_page::SHOULD_HAVE_PEERS
        | shared_page::HAS_BLOCK_GAP;
    let mut snap = Snapshot::initial(&genesis, flags);
    snap.best_hash = [0x02; 32];
    snap.best_number = 100;
    snap.finalized_hash = [0x03; 32];
    snap.finalized_number = 95;
    snap.number_leaves = 4;
    snap.block_gap_start = 10;
    snap.block_gap_end = 20;
    snap.ready = 7;
    snap.ready_bytes = 700;
    snap.future = 2;
    snap.future_bytes = 120;
    snap.connected_peers = 15;

    let reader = make_reader(&snap);
    let backend = Arc::new(RemoteBackend::new(client.clone(), Arc::clone(&reader)));
    let info = backend.blockchain().info();
    assert_eq!(info.best_hash, H256([0x02; 32]));
    assert_eq!(info.best_number, 100);
    assert_eq!(info.finalized_hash, H256([0x03; 32]));
    assert_eq!(info.finalized_number, 95);
    assert_eq!(info.finalized_state, Some((H256([0x03; 32]), 95)));
    assert_eq!(info.number_leaves, 4);
    assert_eq!(
        info.block_gap,
        Some(BlockGap { start: 10, end: 20, gap_type: BlockGapType::MissingHeaderAndBody })
    );

    // Health and pool status are read directly from the shared page with zero IPC.
    let system = RemoteSystem::new(client.clone(), Arc::clone(&reader));
    assert_eq!(system.health(), Health { peers: 15, is_syncing: false, should_have_peers: true });

    let pool = RemotePool::new(client, reader);
    let status = pool.status();
    assert_eq!(
        (status.ready, status.ready_bytes, status.future, status.future_bytes),
        (7, 700, 2, 120)
    );

    let notifications = StorageNotifications::<Block>::new(None);
    assert!(!client::has_storage_subscribers_in(&notifications));
    let subscription = notifications.listen(None, None);
    assert!(client::has_storage_subscribers_in(&notifications));
    drop(subscription);
    assert!(!client::has_storage_subscribers_in(&notifications));
}

#[test]
fn remote_backend_pin_block_state_at_and_header_metadata_lru() {
    let available = H256::repeat_byte(0x01);
    let pruned = H256::repeat_byte(0x02);
    let unknown = H256::repeat_byte(0x03);
    let root = H256::repeat_byte(0x99);
    let header_calls = Arc::new(Mutex::new(0_usize));
    let header_counter = Arc::clone(&header_calls);

    let transport = ScriptedTransport::new(move |request, _lane| match request {
        Request::HaveState(have_request) if have_request.block == available => {
            Ok(StateAvailability::Available(root).encode())
        }
        Request::HaveState(have_request) if have_request.block == pruned => {
            Ok(StateAvailability::Discarded.encode())
        }
        Request::HaveState(_) => Ok(StateAvailability::Missing.encode()),
        Request::Header(_) => {
            *header_counter.lock() += 1;
            Ok(Some(Header {
                parent_hash: H256::zero(),
                number: 5,
                state_root: root,
                extrinsics_root: H256::zero(),
                digest: Digest::default(),
            })
            .encode())
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let snap = Snapshot::initial(&[0xAA; 32], 0);
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), make_reader(&snap)));

    // pin_block succeeds on available state and rejects pruned/unknown blocks.
    backend.pin_block(available).unwrap();
    let pruned_err = format!("{}", backend.pin_block(pruned).unwrap_err());
    assert!(pruned_err.contains("State already discarded"));
    let unknown_err = format!("{}", backend.pin_block(unknown).unwrap_err());
    assert!(!unknown_err.contains("State already discarded"));

    // state_at matches pin_block's distinction.
    assert_eq!(backend.state_at(available, TrieCacheContext::Untrusted).unwrap().root(), root);
    assert!(
        format!("{}", backend.state_at(pruned, TrieCacheContext::Untrusted).unwrap_err())
            .contains("State already discarded")
    );
    assert!(
        !format!("{}", backend.state_at(unknown, TrieCacheContext::Untrusted).unwrap_err())
            .contains("State already discarded")
    );

    // header_metadata caches in local LRU; repeated header_metadata and number() cost 0 extra IPC.
    let first = backend.blockchain().header_metadata(available).unwrap();
    let second = backend.blockchain().header_metadata(available).unwrap();
    assert_eq!(first.number, 5);
    assert_eq!(second.number, 5);
    assert_eq!(backend.blockchain().number(available).unwrap(), Some(5));
    assert_eq!(*header_calls.lock(), 1);
}

#[test]
fn remote_pool_per_tx_statuses_ready_revision_cache_and_report_invalid() {
    let first_tx = H256::repeat_byte(0x77);
    let second_tx = H256::repeat_byte(0x88);
    let missing_tx = H256::repeat_byte(0x66);
    let gap_tx = H256::repeat_byte(0x55);
    let block_at = H256::repeat_byte(0x44);
    let old_block = H256::repeat_byte(0x33);
    let extrinsic_bytes = 0_u8.encode();
    let removed_tx = PooledTransaction {
        hash: first_tx,
        extrinsic: extrinsic_bytes.clone(),
        priority: 42,
        longevity: 10,
        requires: Vec::new(),
        provides: vec![vec![1]],
        propagate: true,
        source: WireTransactionSource::External,
    };
    let removed_reply = removed_tx.clone();
    let snapshot_calls = Arc::new(AtomicUsize::new(0));
    let snapshot_counter = Arc::clone(&snapshot_calls);
    let mut submit_round = 0_u32;
    let mut poll_round = 0_u32;

    let transport = ScriptedTransport::new(move |request, lane| match request {
        Request::PoolSubmit(submit) => {
            assert_eq!(lane, CallLane::Control);
            assert!(submit.watch);
            submit_round += 1;
            let hash = match submit_round {
                1 | 2 => first_tx,
                3 => missing_tx,
                _ => gap_tx,
            };
            Ok(PoolSubmitReply { hash, start_index: 0 }.encode())
        }
        Request::PoolStatuses(statuses_request) => {
            assert_eq!(lane, CallLane::Fast);
            poll_round += 1;
            match poll_round {
                1 => {
                    assert_eq!(statuses_request.watches, vec![(first_tx, 0)]);
                    Ok(PoolStatusesReply {
                        records: vec![TxStatusRecord {
                            hash: first_tx,
                            outcome: TxStatusOutcome::Entries {
                                start_index: 0,
                                statuses: vec![TxStatus::Ready],
                            },
                        }],
                        has_more: false,
                    }
                    .encode())
                }
                2 => {
                    // Watcher 1 (closed sink!) stays active at next_index = 1; Watcher 2 is at 0 -> min 0.
                    assert_eq!(statuses_request.watches, vec![(first_tx, 0)]);
                    Ok(PoolStatusesReply {
                        records: vec![TxStatusRecord {
                            hash: first_tx,
                            outcome: TxStatusOutcome::Entries {
                                start_index: 0,
                                statuses: vec![
                                    TxStatus::Ready,
                                    TxStatus::Finalized((H256::repeat_byte(0x11), 0)),
                                ],
                            },
                        }],
                        has_more: false,
                    }
                    .encode())
                }
                3 => {
                    // Explicit Missing outcome closes watcher stream without fabricating a status.
                    assert_eq!(statuses_request.watches, vec![(missing_tx, 0)]);
                    Ok(PoolStatusesReply {
                        records: vec![TxStatusRecord {
                            hash: missing_tx,
                            outcome: TxStatusOutcome::Missing,
                        }],
                        has_more: false,
                    }
                    .encode())
                }
                _ => {
                    // Index gap (start_index = 2 when requested 0) must fail as Malformed.
                    assert_eq!(statuses_request.watches, vec![(gap_tx, 0)]);
                    Ok(PoolStatusesReply {
                        records: vec![TxStatusRecord {
                            hash: gap_tx,
                            outcome: TxStatusOutcome::Entries {
                                start_index: 2,
                                statuses: vec![TxStatus::Ready],
                            },
                        }],
                        has_more: false,
                    }
                    .encode())
                }
            }
        }
        Request::PoolReady(ready_request) => {
            assert_eq!(lane, CallLane::Fast);
            if ready_request.since_seq == 5 {
                Ok(PoolReadyReply {
                    seq: 6,
                    earliest_seq: 1,
                    entries: vec![ReadyPromotion {
                        hash: first_tx,
                        at: block_at,
                        extrinsic: extrinsic_bytes.clone(),
                    }],
                    has_more: false,
                }
                .encode())
            } else {
                assert_eq!(ready_request.since_seq, 6);
                Ok(PoolReadyReply {
                    seq: 20,
                    earliest_seq: 12,
                    entries: vec![ReadyPromotion {
                        hash: second_tx,
                        at: block_at,
                        extrinsic: extrinsic_bytes.clone(),
                    }],
                    has_more: false,
                }
                .encode())
            }
        }
        Request::PoolSnapshot(_) => {
            assert_eq!(lane, CallLane::Fast);
            let _ = snapshot_counter.fetch_add(1, Ordering::SeqCst);
            Ok(PoolSnapshotReply {
                ready_revision: 9,
                at: Some(block_at),
                ready: vec![removed_reply.clone()],
                future: Vec::new(),
            }
            .encode())
        }
        Request::PoolRemove(remove_request) => {
            assert_eq!(lane, CallLane::Control);
            assert_eq!(remove_request.at, Some(block_at));
            let mut sorted = remove_request.reports;
            sorted.sort_by_key(|(hash, _)| *hash);
            assert_eq!(
                sorted,
                vec![(first_tx, InvalidityKind::Permanent), (second_tx, InvalidityKind::Momentary),]
            );
            Ok(vec![removed_reply.clone()].encode())
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let mut snap = Snapshot::initial(&[0xAA; 32], shared_page::HAS_POOL_MAINTAINED);
    snap.best_hash = block_at.0;
    snap.pool_seq = 5;
    snap.status_seq = 12;
    snap.ready_revision = 9;
    snap.pool_maintained_number = 4;
    snap.pool_maintained_hash = block_at.0;
    let pool = RemotePool::new(BoundaryClient::new(transport), make_reader(&snap));
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    // Reject InBlock before touching transport.
    let extrinsic = OpaqueExtrinsic::from_bytes(&0_u8.encode()).unwrap();
    let in_block_err = runtime
        .block_on(pool.submit_one(H256::zero(), TransactionSource::InBlock, extrinsic.clone()))
        .unwrap_err();
    assert!(matches!(
        in_block_err,
        services::RemotePoolError::Pool(sc_transaction_pool_api::error::Error::Unactionable)
    ));

    // PoolReady delivers decoded ReadyEvent and rotates broadcast channel on lag.
    let mut eth_ready = pool.subscribe_ready();
    let mut import_stream = pool.import_notification_stream();
    let ready_outcome = pool.poll_ready().unwrap();
    assert_eq!(ready_outcome.delivered, 1);
    assert!(!ready_outcome.lagged);
    let event = eth_ready.try_recv().unwrap();
    assert_eq!((event.hash, event.at), (first_tx, block_at));
    assert_eq!(runtime.block_on(import_stream.next()), Some(first_tx));

    let lagged_outcome = pool.poll_ready().unwrap();
    assert!(lagged_outcome.lagged);
    assert!(matches!(
        eth_ready.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Closed)
    ));
    assert_eq!(runtime.block_on(import_stream.next()), Some(second_tx));

    // PoolSnapshot is cached strictly by ready_revision; ready_at(old_block) returns immediately
    // because pool_maintained already matches best_hash.
    let inventory = pool.inventory().unwrap().unwrap();
    assert_eq!((inventory.at, inventory.transactions.len()), (block_at, 1));
    let ready_iter =
        runtime.block_on(pool.ready_at_with_timeout(block_at, Duration::from_millis(50)));
    assert_eq!(ready_iter.count(), 1);
    let past_iter = runtime.block_on(pool.ready_at(old_block));
    assert_eq!(past_iter.count(), 1);
    assert_eq!(snapshot_calls.load(Ordering::SeqCst), 1);

    // Closed sink stays watched until terminal so N frees the record; concurrent watcher gets all entries.
    let mut first_stream = runtime
        .block_on(pool.submit_and_watch(
            H256::zero(),
            TransactionSource::External,
            extrinsic.clone(),
        ))
        .unwrap();
    pool.poll_statuses().unwrap();
    assert_eq!(runtime.block_on(first_stream.next()), Some(TransactionStatus::Ready));
    drop(first_stream);

    let mut second_same_hash = runtime
        .block_on(pool.submit_and_watch(
            H256::zero(),
            TransactionSource::External,
            extrinsic.clone(),
        ))
        .unwrap();
    pool.poll_statuses().unwrap();
    assert_eq!(runtime.block_on(second_same_hash.next()), Some(TransactionStatus::Ready));
    assert_eq!(
        runtime.block_on(second_same_hash.next()),
        Some(TransactionStatus::Finalized((H256::repeat_byte(0x11), 0)))
    );
    assert_eq!(runtime.block_on(second_same_hash.next()), None);

    // TxStatusOutcome::Missing closes the stream cleanly without fabricating a status.
    let mut missing_stream = runtime
        .block_on(pool.submit_and_watch(
            H256::zero(),
            TransactionSource::External,
            extrinsic.clone(),
        ))
        .unwrap();
    pool.poll_statuses().unwrap();
    assert_eq!(runtime.block_on(missing_stream.next()), None);

    // Index gap in TxStatusOutcome::Entries fails as FrameError::Malformed.
    let _gap_stream = runtime
        .block_on(pool.submit_and_watch(H256::zero(), TransactionSource::External, extrinsic))
        .unwrap();
    let gap_failure = pool.poll_statuses().unwrap_err();
    assert!(matches!(gap_failure, BoundaryError::Frame(FrameError::Malformed)));

    // report_invalid preserves `at` and momentary vs permanent invalidity classification.
    let reports = [
        (first_tx, None),
        (second_tx, Some(TransactionValidityError::Invalid(InvalidTransaction::Future))),
    ]
    .into_iter()
    .collect();
    let removed = pool.report_invalid(Some(block_at), reports);
    assert_eq!(removed.len(), 1);
    assert_eq!((*removed[0].hash(), *removed[0].priority()), (first_tx, 42));
}

#[test]
fn remote_storage_iter_malformed_empty_page_and_direct_trie_db_forwarding() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_writer = Arc::clone(&seen);
    let node_seen = Arc::new(Mutex::new(Vec::new()));
    let node_writer = Arc::clone(&node_seen);
    let child_info = ChildInfo::new_default(b"child-1");

    let transport = ScriptedTransport::new(move |request, _lane| match request {
        Request::StatePage(page_request) => {
            seen_writer.lock().push((
                page_request.start.clone(),
                page_request.values,
                page_request.max_entries,
            ));
            if page_request.prefix == b"malformed" {
                return Ok(StatePageReply { entries: Vec::new(), has_more: true }.encode());
            }
            let entries = if page_request.values {
                vec![(b"k1".to_vec(), Some(b"v1".to_vec())), (b"k2".to_vec(), Some(b"v2".to_vec()))]
            } else {
                vec![(b"k1".to_vec(), None)]
            };
            Ok(StatePageReply { entries, has_more: false }.encode())
        }
        Request::StateNode(node_request) => {
            node_writer.lock().push(node_request.prefix.0);
            Ok(Some(b"node-bytes".to_vec()).encode())
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let client = BoundaryClient::new(transport);
    let trie = RemoteTrie::new(client.clone(), &H256::zero(), &H256::zero());

    // next_storage_key passes max_entries = Some(1).
    assert_eq!(trie.next_storage_key(b"k0").unwrap(), Some(b"k1".to_vec()));

    // Pairs iterator: was_complete() stays false until the last buffered entry is yielded.
    let mut pair_args = IterArgs::default();
    pair_args.start_at = Some(b"k0");
    pair_args.start_at_exclusive = true;
    let mut pair_iter = trie.raw_iter(pair_args).unwrap();
    assert!(!pair_iter.was_complete());
    assert_eq!(pair_iter.next_pair(&trie).unwrap().unwrap(), (b"k1".to_vec(), b"v1".to_vec()));
    assert!(!pair_iter.was_complete());
    assert_eq!(pair_iter.next_pair(&trie).unwrap().unwrap(), (b"k2".to_vec(), b"v2".to_vec()));
    assert!(pair_iter.was_complete());
    assert!(pair_iter.next_pair(&trie).is_none());

    // Empty page with has_more = true fails as Malformed and leaves was_complete() == false.
    let mut bad_args = IterArgs::default();
    bad_args.prefix = Some(b"malformed");
    let mut bad_iter = trie.raw_iter(bad_args).unwrap();
    let _ = bad_iter.next_key(&trie).unwrap().unwrap_err();
    assert!(!bad_iter.was_complete());
    assert!(bad_iter.next_key(&trie).is_none());

    // RemoteTrieDb forwards raw SDK prefixes directly in one round trip.
    let db = RemoteTrieDb::new(client, &H256::zero());
    let mut prefixed = child_info.keyspace().to_vec();
    prefixed.extend_from_slice(b"abc");
    assert_eq!(db.get(&H256::zero(), (&prefixed, None)).unwrap(), Some(b"node-bytes".to_vec()));
    assert_eq!(node_seen.lock().as_slice(), &[prefixed]);
    assert_eq!(seen.lock().len(), 3);
}

const MINIMAL_WASM: [u8; 35] = [
    0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00, 0x05, 0x04, 0x01, 0x01, 0x02, 0x02, 0x07, 0x0A,
    0x01, 0x06, b'm', b'e', b'm', b'o', b'r', b'y', 0x02, 0x00, 0x0B, 0x07, 0x01, 0x00, 0x41, 0x00,
    0x0B, 0x01, 0x2A,
];

#[test]
fn point_reads_paged_block_changes_and_single_flight_state_form() {
    let head_hash = [0x11; 32];
    let historical_hash = [0x22; 32];
    let broken_hash = [0x33; 32];
    let head_block = H256::repeat_byte(0x01);
    let historical_block = H256::repeat_byte(0x02);
    let broken_block = H256::repeat_byte(0x03);
    let have_state_calls = Arc::new(AtomicUsize::new(0));
    let have_state_counter = Arc::clone(&have_state_calls);
    let state_form_calls = Arc::new(AtomicUsize::new(0));
    let state_form_counter = Arc::clone(&state_form_calls);
    let block_changes_pages = Arc::new(AtomicUsize::new(0));
    let block_changes_counter = Arc::clone(&block_changes_pages);
    let first_pending_sent = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let pending_signal = Arc::clone(&first_pending_sent);

    let cache_dir = tempfile::tempdir().unwrap();
    let one = core::num::NonZeroU32::new(1).unwrap();
    let compiler =
        shukuzo_executor::Executor::try_new(1, one, one, Some(cache_dir.path())).unwrap();
    let head_form = compiler
        .worker_form(&head_hash, || Ok(Arc::from(MINIMAL_WASM)))
        .unwrap()
        .wait(None)
        .unwrap();
    let historical_form = compiler
        .worker_form(&historical_hash, || Ok(Arc::from(MINIMAL_WASM)))
        .unwrap()
        .wait(None)
        .unwrap();
    let historical_slot = Arc::new(Mutex::new(Some(historical_form)));
    let worker =
        Arc::new(shukuzo_executor::Worker::in_process(Some((&head_hash, head_form))).unwrap());

    let transport = ScriptedTransport::with_fd(move |request, lane| match request {
        Request::HaveState(_) => {
            let _ = have_state_counter.fetch_add(1, Ordering::SeqCst);
            Ok((StateAvailability::Discarded.encode(), None))
        }
        Request::StateGet(_) => {
            assert_eq!(lane, CallLane::Fast);
            Ok((Some(b"val".to_vec()).encode(), None))
        }
        Request::StateHash(_) => {
            assert_eq!(lane, CallLane::Fast);
            Ok((Some(H256::repeat_byte(0xAA)).encode(), None))
        }
        Request::BlockChanges(changes_request) => {
            let page = block_changes_counter.fetch_add(1, Ordering::SeqCst);
            if page.is_multiple_of(2) {
                assert!(changes_request.cursor.is_none());
                Ok((
                    BlockChangesReply {
                        top: vec![(b"a".to_vec(), Some(b"1".to_vec()))],
                        children: Vec::new(),
                        next: Some(BlockChangesCursor::Top(b"a".to_vec())),
                    }
                    .encode(),
                    None,
                ))
            } else {
                assert_eq!(changes_request.cursor, Some(BlockChangesCursor::Top(b"a".to_vec())));
                Ok((
                    BlockChangesReply {
                        top: vec![(b"b".to_vec(), Some(b"2".to_vec()))],
                        children: Vec::new(),
                        next: None,
                    }
                    .encode(),
                    None,
                ))
            }
        }
        Request::StateCode(code_request) => {
            assert_eq!(lane, CallLane::Fast);
            let code_hash = match code_request.block {
                sp_runtime::generic::BlockId::Hash(hash) if hash == historical_block => {
                    historical_hash
                }
                sp_runtime::generic::BlockId::Hash(hash) if hash == broken_block => broken_hash,
                _ => head_hash,
            };
            Ok((
                StateCodeReply {
                    root: H256::zero(),
                    code_hash,
                    version: shukuzo_store::runtime::RecordedVersion(sp_version::RuntimeVersion {
                        spec_name: "node-subtensor".into(),
                        impl_name: "node-subtensor".into(),
                        authoring_version: 1,
                        spec_version: 7,
                        impl_version: 1,
                        apis: Vec::new().into(),
                        transaction_version: 1,
                        system_version: 1,
                    }),
                }
                .encode(),
                None,
            ))
        }
        Request::StateForm(form_request) => {
            assert_eq!(lane, CallLane::Control);
            if form_request.code_hash == broken_hash {
                return Err(BoundaryError::Remote(WireError::InvalidForm(String::from(
                    "invalid wasm",
                ))));
            }
            assert_eq!(form_request.code_hash, historical_hash);
            let call = state_form_counter.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                {
                    let mut sent = pending_signal.0.lock();
                    *sent = true;
                    let _ = pending_signal.1.notify_all();
                }
                Err(BoundaryError::Remote(WireError::FormPending))
            } else {
                let file = tempfile::tempfile().unwrap();
                Ok((().encode(), Some(OwnedFd::from(file))))
            }
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let snap = Snapshot::initial(&[0xAA; 32], 0);
    let reader = make_reader(&snap);
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), Arc::clone(&reader)));
    let executor = Arc::new(RemoteCallExecutor::new(
        Arc::clone(&backend),
        Arc::clone(&worker),
        Arc::new(move |_hash, _file| {
            historical_slot
                .lock()
                .take()
                .expect("single-flight StateForm invokes receive_form at most once")
        }),
        sc_client_api::execution_extensions::ExecutionExtensions::new(None, Arc::new(compiler)),
    ));
    let client = RemoteClient::new(
        Arc::clone(&backend),
        RemoteCallExecutor::new(
            Arc::clone(&backend),
            worker,
            Arc::new(|_hash, _file| panic!("unused in client")),
            sc_client_api::execution_extensions::ExecutionExtensions::new(
                None,
                Arc::new(
                    shukuzo_executor::Executor::try_new(1, one, one, Some(cache_dir.path()))
                        .unwrap(),
                ),
            ),
        ),
        reader,
    );

    // Point StorageProvider reads go directly to StateGet/StateHash without HaveState.
    assert_eq!(client.storage(head_block, &StorageKey(b"k".to_vec())).unwrap().unwrap().0, b"val");
    assert_eq!(
        client.storage_hash(head_block, &StorageKey(b"k".to_vec())).unwrap(),
        Some(H256::repeat_byte(0xAA))
    );
    assert_eq!(have_state_calls.load(Ordering::SeqCst), 0);

    // block_status uses single HaveState round-trip.
    assert_eq!(
        client.block_status(historical_block).unwrap(),
        sp_consensus::BlockStatus::InChainPruned
    );
    assert_eq!(have_state_calls.load(Ordering::SeqCst), 1);

    // Head code reuses Worker::head() directly with zero StateForm IPC.
    let head_resolved = executor.resolve_code(&head_block).unwrap();
    assert_eq!(head_resolved.version.0.spec_version, 7);
    assert_eq!(state_form_calls.load(Ordering::SeqCst), 0);
    assert_eq!(executor.cached_form_count(), 0);

    // Concurrent historical resolve_code deduplicates StateForm and wakes on notify_forms_ready.
    let exec_a = Arc::clone(&executor);
    let exec_b = Arc::clone(&executor);
    let thread_a = thread::spawn(move || {
        exec_a.resolve_code(&historical_block).unwrap().version.0.spec_version
    });
    {
        let mut sent = first_pending_sent.0.lock();
        while !*sent {
            first_pending_sent.1.wait(&mut sent);
        }
    }
    let thread_b = thread::spawn(move || {
        exec_b.resolve_code(&historical_block).unwrap().version.0.spec_version
    });
    // Bound: exits once thread_b attaches to the in-flight leader's FormLoad entry.
    while executor::tests::form_load_refs(&executor, &historical_hash) < 3 {
        thread::yield_now();
    }
    executor.notify_forms_ready(1);
    assert_eq!(thread_a.join().unwrap(), 7);
    assert_eq!(thread_b.join().unwrap(), 7);
    // 1 FormPending + 1 Ok = 2 total StateForm calls across both threads.
    assert_eq!(state_form_calls.load(Ordering::SeqCst), 2);
    assert_eq!(executor.cached_form_count(), 1);

    // FormCompileFailed propagates cleanly without looping.
    let compile_error = executor.resolve_code(&broken_block).unwrap_err();
    assert!(format!("{compile_error}").contains("invalid wasm"));

    // notify_block_import pages all BlockChanges for live side forks AND new-best blocks (matching stock),
    // while skipping MajorSync imports.
    let mut heads = client.import_notification_stream();
    let mut every_heads = client.every_import_notification_stream();
    let mut storage_stream = client.storage_changes_notification_stream(None, None).unwrap();
    let header = Header {
        parent_hash: H256::zero(),
        number: 1,
        state_root: H256::zero(),
        extrinsics_root: H256::zero(),
        digest: Digest::default(),
    };
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    // MajorSync import skips BlockChanges and delivers only to every_import_notification_stream.
    client
        .notify_block_import(
            header.clone(),
            BlockOrigin::NetworkInitialSync,
            HeadRole::NewBest,
            None,
            ImportSync::MajorSync,
        )
        .unwrap();
    assert_eq!(block_changes_pages.load(Ordering::SeqCst), 0);
    assert_eq!(runtime.block_on(every_heads.next()).unwrap().header.number, 1);

    // Live side fork DOES pull paged BlockChanges and emit storage notifications (matching stock).
    client
        .notify_block_import(
            header.clone(),
            BlockOrigin::NetworkBroadcast,
            HeadRole::Fork,
            None,
            ImportSync::Live,
        )
        .unwrap();
    assert_eq!(block_changes_pages.load(Ordering::SeqCst), 2);
    let fork_storage = runtime.block_on(storage_stream.next()).unwrap();
    assert_eq!(fork_storage.changes.iter().count(), 2);
    assert_eq!(runtime.block_on(heads.next()).unwrap().header.number, 1);

    // Live new-best block pulls paged BlockChanges before broadcasting head.
    client
        .notify_block_import(
            header,
            BlockOrigin::NetworkBroadcast,
            HeadRole::NewBest,
            None,
            ImportSync::Live,
        )
        .unwrap();
    assert_eq!(block_changes_pages.load(Ordering::SeqCst), 4);
    let best_storage = runtime.block_on(storage_stream.next()).unwrap();
    assert_eq!(best_storage.changes.iter().count(), 2);
    assert_eq!(runtime.block_on(heads.next()).unwrap().header.number, 1);
}

const READ_KEY_MODULE_V1: &str = r#"(module
    (import "env" "memory" (memory 1))
    (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
    (global (export "__heap_base") i32 (i32.const 1024))
    (data (i32.const 0) "k")
    (func (export "read_k") (param i32 i32) (result i64)
        (call $get (i64.const 0x100000000))))"#;

const UPGRADE_MODULE_V2: &str = r#"(module
    (import "env" "memory" (memory 1))
    (global (export "__heap_base") i32 (i32.const 1024))
    (data (i32.const 0) "v2")
    (func (export "version_tag") (param i32 i32) (result i64)
        (i64.const 0x200000000)))"#;

const PARALLEL_CALLERS: usize = 12;

type TrieEntry<'entry> = (&'entry [u8], &'entry [u8]);

fn build_test_trie(
    main_entries: &[TrieEntry<'_>],
    child: Option<(&ChildInfo, &[TrieEntry<'_>])>,
) -> (H256, PrefixedMemoryDB<BlakeTwo256>) {
    let mut memory_db = PrefixedMemoryDB::<BlakeTwo256>::default();
    let child_root = child.map(|(info, entries)| {
        let mut root = H256::zero();
        let mut spaced = KeySpacedDBMut::new(&mut memory_db, info.keyspace());
        let mut trie =
            TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::new(&mut spaced, &mut root).build();
        for (key, value) in entries {
            let _ = trie.insert(key, value).unwrap();
        }
        drop(trie);
        (info.prefixed_storage_key(), root)
    });
    let mut root = H256::zero();
    let mut trie =
        TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::new(&mut memory_db, &mut root).build();
    for (key, value) in main_entries {
        let _ = trie.insert(key, value).unwrap();
    }
    if let Some((prefixed_key, child_trie_root)) = child_root {
        let _ = trie.insert(prefixed_key.as_slice(), child_trie_root.as_bytes()).unwrap();
    }
    drop(trie);
    (root, memory_db)
}

fn compile_wat_form(
    compiler: &shukuzo_executor::Executor,
    source: &str,
) -> ([u8; 32], shukuzo_wasm_form::FormFile) {
    let wasm = wat::parse_str(source).unwrap();
    let hash = sp_crypto_hashing::blake2_256(&wasm);
    let form = compiler
        .worker_form(&hash, move || Ok(Arc::from(wasm.as_slice())))
        .unwrap()
        .wait(None)
        .unwrap();
    (hash, form)
}

#[cfg(target_os = "linux")]
fn build_header(parent_hash: H256, number: u32, state_root: H256) -> Header {
    Header {
        parent_hash,
        number,
        state_root,
        extrinsics_root: H256::zero(),
        digest: Digest::default(),
    }
}

struct ConcurrentTransport<F>(F);

impl<F: Fn(Request, CallLane) -> Result<(Vec<u8>, Option<OwnedFd>), BoundaryError> + Send + Sync>
    BoundaryTransport for ConcurrentTransport<F>
{
    fn exchange(&self, encoded_request: &[u8], lane: CallLane) -> Result<Vec<u8>, BoundaryError> {
        let request = Request::decode(&mut &encoded_request[..])
            .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        let (bytes, _fd) = (self.0)(request, lane)?;
        Ok(bytes)
    }

    fn exchange_with_fd(
        &self,
        encoded_request: &[u8],
        lane: CallLane,
    ) -> Result<(Vec<u8>, OwnedFd), BoundaryError> {
        let request = Request::decode(&mut &encoded_request[..])
            .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        let (bytes, fd) = (self.0)(request, lane)?;
        let Some(fd) = fd else {
            return Err(BoundaryError::Frame(FrameError::Malformed));
        };
        Ok((bytes, fd))
    }

    fn open_flight(
        &self,
        _encoded_request: &[u8],
    ) -> Result<Box<dyn PendingFlightHandle>, BoundaryError> {
        Err(BoundaryError::Unsupported)
    }

    fn notify_fatal(&self, _error: &BoundaryError) {}
}

fn build_client_bundle(
    transport: Arc<dyn BoundaryTransport>,
    reader: Arc<SharedPageReader>,
    worker: Arc<shukuzo_executor::Worker>,
    receive_form: executor::FormReceiver,
) -> (Arc<RemoteBackend>, Arc<RemoteClient>, Arc<RemotePool>) {
    let boundary = BoundaryClient::new(transport);
    let backend = Arc::new(RemoteBackend::new(boundary.clone(), Arc::clone(&reader)));
    let version_reader = Arc::clone(&worker);
    let extensions =
        sc_client_api::execution_extensions::ExecutionExtensions::new(None, version_reader);
    let remote_executor =
        RemoteCallExecutor::new(Arc::clone(&backend), worker, receive_form, extensions);
    let client =
        Arc::new(RemoteClient::new(Arc::clone(&backend), remote_executor, Arc::clone(&reader)));
    let pool = Arc::new(RemotePool::new(boundary, reader));
    (backend, client, pool)
}

const PREFIX_BYTES: usize = 32;

fn prefixed_key(suffix: &[u8]) -> Vec<u8> {
    let mut key = vec![0xAA_u8; PREFIX_BYTES];
    key.extend_from_slice(suffix);
    key
}

#[test]
fn remote_trie_adaptive_ladder_merkle_proofs_and_discarded_state() {
    let key_alpha = prefixed_key(b"1");
    let key_beta = prefixed_key(b"2");
    let key_gamma = prefixed_key(b"3");
    let child = ChildInfo::new_default(b"child");
    let (root, memory_db) = build_test_trie(
        &[
            (key_alpha.as_slice(), b"v_alpha"),
            (key_beta.as_slice(), b"v_beta"),
            (key_gamma.as_slice(), b"v_gamma"),
        ],
        Some((&child, &[(b"ck", b"cv")])),
    );
    let memory_db = Arc::new(memory_db);
    let live_block = H256::repeat_byte(0x41);
    let pruned_block = H256::repeat_byte(0x42);
    let state_gets = Arc::new(AtomicUsize::new(0));
    let state_pages = Arc::new(AtomicUsize::new(0));
    let gets_seen = Arc::clone(&state_gets);
    let pages_seen = Arc::clone(&state_pages);
    let trie_source = Arc::clone(&memory_db);
    let server_alpha = key_alpha.clone();
    let server_beta = key_beta.clone();
    let server_gamma = key_gamma.clone();

    let transport = ScriptedTransport::new(move |request, _lane| match request {
        Request::HaveState(have) => {
            let reply = if have.block == live_block {
                StateAvailability::Available(root)
            } else {
                StateAvailability::Discarded
            };
            Ok(reply.encode())
        }
        Request::StateGet(get) => {
            if get.block == pruned_block {
                return Err(BoundaryError::Remote(WireError::StateDiscarded {
                    hash: pruned_block,
                }));
            }
            // reason: test counter incremented by scripted transport.
            let _ = gets_seen.fetch_add(1, Ordering::Relaxed);
            let value = if get.key == server_alpha {
                Some(b"v_alpha".to_vec())
            } else if get.key == server_beta {
                Some(b"v_beta".to_vec())
            } else if get.key == server_gamma {
                Some(b"v_gamma".to_vec())
            } else {
                None
            };
            Ok(value.encode())
        }
        Request::StatePage(page) => {
            // reason: test counter incremented by scripted transport.
            let _ = pages_seen.fetch_add(1, Ordering::Relaxed);
            let all = [
                (server_alpha.clone(), Some(b"v_alpha".to_vec())),
                (server_beta.clone(), Some(b"v_beta".to_vec())),
                (server_gamma.clone(), Some(b"v_gamma".to_vec())),
            ];
            let start = page.start.as_deref().unwrap_or(&[]);
            let matching: Vec<_> =
                all.into_iter().filter(|(key, _)| key.as_slice() >= start).collect();
            let limit = match page.max_entries {
                Some(cap) => usize::try_from(cap).expect("entry cap fits usize"),
                None => matching.len(),
            };
            let has_more = matching.len() > limit;
            let entries: Vec<_> = matching.into_iter().take(limit).collect();
            Ok(StatePageReply { entries, has_more }.encode())
        }
        Request::StateNode(node) => {
            if node.block == pruned_block {
                return Err(BoundaryError::Remote(WireError::StateDiscarded {
                    hash: pruned_block,
                }));
            }
            let prefix = (node.prefix.0.as_slice(), node.prefix.1);
            let value = sp_trie::HashDB::get(&*trie_source, &node.node_hash, prefix);
            Ok(value.encode())
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let cache_dir = shukuzo_test_utils::directory::scratch();
    let one = core::num::NonZeroU32::MIN;
    let compiler =
        shukuzo_executor::Executor::try_new(1, one, one, Some(cache_dir.path())).unwrap();
    let (head_hash, head_form) = compile_wat_form(&compiler, READ_KEY_MODULE_V1);
    let worker =
        Arc::new(shukuzo_executor::Worker::in_process(Some((&head_hash, head_form))).unwrap());
    let reader = make_reader(&Snapshot::initial(&H256::zero().0, 0));
    let (backend, client, _pool) = build_client_bundle(
        transport,
        reader,
        worker,
        Arc::new(|_hash, _file| panic!("unused form receiver")),
    );

    // 1st miss uses StateGet and caches; 2nd miss under same 32-byte prefix promotes to StatePage.
    let trie = backend.state_at(live_block, TrieCacheContext::Untrusted).unwrap();
    assert_eq!(trie.storage(&key_alpha).unwrap(), Some(b"v_alpha".to_vec()));
    assert_eq!(trie.storage(&key_alpha).unwrap(), Some(b"v_alpha".to_vec()));
    // reason: reading scripted transport counters after synchronous reads.
    assert_eq!(state_gets.load(Ordering::Relaxed), 1);
    assert_eq!(trie.storage(&key_beta).unwrap(), Some(b"v_beta".to_vec()));
    assert_eq!(trie.storage(&key_gamma).unwrap(), Some(b"v_gamma".to_vec()));
    // reason: gamma hit the prefetched page without an extra StateGet or StatePage.
    assert_eq!(state_gets.load(Ordering::Relaxed), 1);
    // reason: single adaptive StatePage served both beta and gamma.
    assert_eq!(state_pages.load(Ordering::Relaxed), 1);

    // Point-rung next_storage_key caches both the key and its value so the following storage read costs 0 IPCs.
    let fresh_trie = RemoteTrie::new(backend.boundary().clone(), &live_block, &root);
    assert_eq!(fresh_trie.next_storage_key(&key_alpha).unwrap(), Some(key_beta.clone()));
    assert_eq!(fresh_trie.storage(&key_beta).unwrap(), Some(b"v_beta".to_vec()));
    // reason: next_storage_key retained the fetched value, so storage(&key_beta) made 0 extra StateGets.
    assert_eq!(state_gets.load(Ordering::Relaxed), 1);

    // Merkle values and read proofs verify against the committed root.
    assert!(trie.closest_merkle_value(&key_alpha).unwrap().is_some());
    assert!(trie.child_closest_merkle_value(&child, b"ck").unwrap().is_some());
    let main_proof =
        client.read_proof(live_block, &mut [key_alpha.as_slice()].into_iter()).unwrap();
    let proved_main =
        sp_state_machine::read_proof_check::<BlakeTwo256, _>(root, main_proof, [&key_alpha])
            .unwrap();
    assert_eq!(
        proved_main.get(key_alpha.as_slice()).unwrap().as_deref(),
        Some(b"v_alpha".as_slice())
    );

    let child_proof =
        client.read_child_proof(live_block, &child, &mut [b"ck".as_slice()].into_iter()).unwrap();
    let proved_child = sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
        root,
        child_proof,
        &child,
        [b"ck"],
    )
    .unwrap();
    assert_eq!(proved_child.get(b"ck".as_slice()).unwrap().as_deref(), Some(b"cv".as_slice()));

    // Mid-walk StateDiscarded preserves stock's "State already discarded for ..." error.
    let pruned_trie = RemoteTrie::new(backend.boundary().clone(), &pruned_block, &root);
    let discarded = pruned_trie.closest_merkle_value(&key_alpha).unwrap_err();
    assert!(format!("{discarded}").contains("State already discarded for"));
}

#[test]
fn remote_call_executor_runs_wasm_proofs_upgrades_and_parallel_calls() {
    let (root, memory_db) = build_test_trie(&[(b"k", b"hello")], None);
    let memory_db = Arc::new(memory_db);
    let cache_dir = shukuzo_test_utils::directory::scratch();
    let one = core::num::NonZeroU32::MIN;
    let compiler =
        shukuzo_executor::Executor::try_new(2, one, one, Some(cache_dir.path())).unwrap();
    let (v1_hash, v1_form) = compile_wat_form(&compiler, READ_KEY_MODULE_V1);
    let (v2_hash, v2_form) = compile_wat_form(&compiler, UPGRADE_MODULE_V2);
    let v2_slot = Arc::new(Mutex::new(Some(v2_form)));

    let head_block = H256::repeat_byte(0x51);
    let upgraded_block = H256::repeat_byte(0x52);
    let pruned_block = H256::repeat_byte(0x53);
    let version = shukuzo_store::runtime::RecordedVersion(sp_version::RuntimeVersion {
        spec_version: 1,
        ..sp_version::RuntimeVersion::default()
    });
    let state_form_calls = Arc::new(AtomicUsize::new(0));
    let form_calls_seen = Arc::clone(&state_form_calls);
    let peak_instances = Arc::new(AtomicUsize::new(0));
    let active_in_transport = Arc::new(AtomicUsize::new(0));
    let peak_seen = Arc::clone(&peak_instances);
    let active_seen = Arc::clone(&active_in_transport);
    let parallel_mode = Arc::new(core::sync::atomic::AtomicBool::new(false));
    let parallel_seen = Arc::clone(&parallel_mode);
    let all_callers = Arc::new(std::sync::Barrier::new(PARALLEL_CALLERS));
    let wave_barrier = Arc::clone(&all_callers);
    let trie_source = Arc::clone(&memory_db);

    let transport: Arc<dyn BoundaryTransport> =
        Arc::new(ConcurrentTransport(move |request, _lane| {
            match request {
                Request::StateCode(code) => {
                    let hash = match code.block {
                        sp_runtime::generic::BlockId::Hash(hash) if hash == upgraded_block => {
                            v2_hash
                        }
                        _ => v1_hash,
                    };
                    Ok((
                        StateCodeReply { code_hash: hash, version: version.clone(), root }.encode(),
                        None,
                    ))
                }
                Request::StateForm(form_request) => {
                    assert_eq!(form_request.code_hash, v2_hash);
                    // reason: counting StateForm fetches in test transport.
                    let _ = form_calls_seen.fetch_add(1, Ordering::Relaxed);
                    let dummy = tempfile::tempfile().unwrap();
                    Ok((().encode(), Some(OwnedFd::from(dummy))))
                }
                Request::BlockNumbers(numbers) => {
                    let reply: Vec<Option<u32>> = numbers.hashes.iter().map(|_| Some(1)).collect();
                    Ok((reply.encode(), None))
                }
                Request::StateGet(get) => {
                    if get.block == pruned_block {
                        return Err(BoundaryError::Remote(WireError::StateDiscarded {
                            hash: pruned_block,
                        }));
                    }
                    // reason: tracking concurrent callers inside runtime execution.
                    let current = active_seen.fetch_add(1, Ordering::SeqCst) + 1;
                    // reason: recording observed maximum concurrent instances in test.
                    let _ = peak_seen.fetch_max(current, Ordering::SeqCst);
                    // reason: test switch synchronizing all PARALLEL_CALLERS simultaneously.
                    if parallel_seen.load(Ordering::Acquire) {
                        let _ = wave_barrier.wait();
                    }
                    // reason: releasing active count on StateGet completion.
                    let _ = active_seen.fetch_sub(1, Ordering::SeqCst);
                    let value = (get.key.as_slice() == b"k").then(|| b"hello".to_vec());
                    Ok((value.encode(), None))
                }
                Request::StateNode(node) => {
                    let prefix = (node.prefix.0.as_slice(), node.prefix.1);
                    let value = sp_trie::HashDB::get(&*trie_source, &node.node_hash, prefix);
                    Ok((value.encode(), None))
                }
                other => panic!("unexpected request: {other:?}"),
            }
        }));

    let worker = Arc::new(shukuzo_executor::Worker::in_process(Some((&v1_hash, v1_form))).unwrap());
    let reader = make_reader(&Snapshot::initial(&H256::zero().0, 0));
    let (_backend, client, _pool) = build_client_bundle(
        transport,
        reader,
        worker,
        Arc::new(move |_hash, _file| {
            v2_slot.lock().take().expect("upgraded form receiver runs at most once")
        }),
    );

    let expected_read = Some(b"hello".to_vec()).encode();

    // Head call runs on LinkedForm::Head with 0 StateForm IPCs.
    let head_output = sc_client_api::ExecutorProvider::executor(&*client)
        .call(head_block, "read_k", &[], CallContext::Offchain)
        .unwrap();
    assert_eq!(head_output, expected_read);
    // reason: reading StateForm call count after head execution.
    assert_eq!(state_form_calls.load(Ordering::Relaxed), 0);
    assert_eq!(sc_client_api::ExecutorProvider::executor(&*client).cached_form_count(), 0);

    // call_if_present distinguishes missing vs exported methods cleanly.
    assert_eq!(
        sc_client_api::ExecutorProvider::executor(&*client)
            .call_if_present(&head_block, "missing_method", &[])
            .unwrap(),
        None
    );

    // execution_proof returns runtime output plus verifiable StorageProof.
    let (proved_output, proof) = client.execution_proof(head_block, "read_k", &[]).unwrap();
    assert_eq!(proved_output, expected_read);
    let checked =
        sp_state_machine::read_proof_check::<BlakeTwo256, _>(root, proof, [b"k"]).unwrap();
    assert_eq!(checked.get(b"k".as_slice()).unwrap().as_deref(), Some(b"hello".as_slice()));

    // Upgraded block fetches v2 form once via StateForm and invokes it on the same compiler-less Worker.
    let upgraded_output = sc_client_api::ExecutorProvider::executor(&*client)
        .call(upgraded_block, "version_tag", &[], CallContext::Offchain)
        .unwrap();
    assert_eq!(upgraded_output, b"v2");
    // reason: upgraded form was fetched exactly once.
    assert_eq!(state_form_calls.load(Ordering::Relaxed), 1);
    assert_eq!(sc_client_api::ExecutorProvider::executor(&*client).cached_form_count(), 1);

    // Mid-call StateDiscarded surfaces stock's exact discarded-state error.
    let pruned_error = sc_client_api::ExecutorProvider::executor(&*client)
        .call(pruned_block, "read_k", &[], CallContext::Offchain)
        .unwrap_err();
    assert!(format!("{pruned_error}").contains("State already discarded for"));

    // All 12 parallel callers execute simultaneously on Worker without blocking on an instance gate.
    // reason: enabling barrier sync across all PARALLEL_CALLERS threads.
    parallel_mode.store(true, Ordering::Release);
    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(PARALLEL_CALLERS);
        for _ in 0..PARALLEL_CALLERS {
            let shared_client = Arc::clone(&client);
            handles.push(scope.spawn(move || {
                sc_client_api::ExecutorProvider::executor(&*shared_client)
                    .call(head_block, "read_k", &[], CallContext::Offchain)
                    .unwrap()
            }));
        }
        for handle in handles {
            assert_eq!(handle.join().unwrap(), expected_read);
        }
    });
    // reason: verifying all PARALLEL_CALLERS ran concurrently without any artificial cap.
    assert_eq!(peak_instances.load(Ordering::SeqCst), PARALLEL_CALLERS);
}

#[cfg(target_os = "linux")]
#[test]
fn remote_client_wakeup_dispatches_chain_events_pool_forms_and_lag() {
    let header_zero = build_header(H256::zero(), 0, H256::zero());
    let hash_zero = header_zero.hash();
    let header_one = build_header(hash_zero, 1, H256::repeat_byte(0x11));
    let hash_one = header_one.hash();
    let header_fork = build_header(hash_zero, 1, H256::repeat_byte(0x22));
    let hash_fork = header_fork.hash();
    let header_two = build_header(hash_fork, 2, H256::repeat_byte(0x33));
    let hash_two = header_two.hash();
    let missing_hash = H256::repeat_byte(0x99);
    let stale_head = hash_one;

    let mut headers = BTreeMap::new();
    let _ = headers.insert(hash_zero, header_zero);
    let _ = headers.insert(hash_one, header_one);
    let _ = headers.insert(hash_fork, header_fork);
    let _ = headers.insert(hash_two, header_two);
    let headers = Arc::new(headers);
    let headers_for_server = Arc::clone(&headers);

    let chain_event_calls = Arc::new(AtomicUsize::new(0));
    let block_change_calls = Arc::new(AtomicUsize::new(0));
    let pool_ready_calls = Arc::new(AtomicUsize::new(0));
    let chain_calls_seen = Arc::clone(&chain_event_calls);
    let changes_calls_seen = Arc::clone(&block_change_calls);
    let ready_calls_seen = Arc::clone(&pool_ready_calls);

    let transport = ScriptedTransport::new(move |request, _lane| match request {
        Request::ChainEvents(events_request) => {
            // reason: counting ChainEvents polls in test transport.
            let _ = chain_calls_seen.fetch_add(1, Ordering::Relaxed);
            let reply = match events_request.since_chain_seq {
                1 => ChainEventsReply {
                    seq: 4,
                    earliest_seq: 2,
                    entries: vec![
                        ChainEventRecord {
                            seq: 2,
                            event: ChainEventKind::Imported(BlockImportRecord {
                                hash: hash_one,
                                parent: hash_zero,
                                number: 1,
                                origin: WireBlockOrigin::NetworkBroadcast,
                                is_new_best: true,
                                is_major_syncing: false,
                            }),
                        },
                        ChainEventRecord {
                            seq: 3,
                            event: ChainEventKind::Imported(BlockImportRecord {
                                hash: hash_two,
                                parent: hash_fork,
                                number: 2,
                                origin: WireBlockOrigin::NetworkBroadcast,
                                is_new_best: true,
                                is_major_syncing: false,
                            }),
                        },
                        ChainEventRecord {
                            seq: 4,
                            event: ChainEventKind::Finalized {
                                hash: hash_two,
                                number: 2,
                                stale_heads: vec![stale_head],
                            },
                        },
                    ],
                    has_more: false,
                },
                4 => ChainEventsReply {
                    seq: 5,
                    earliest_seq: 5,
                    entries: vec![ChainEventRecord {
                        seq: 5,
                        event: ChainEventKind::Imported(BlockImportRecord {
                            hash: missing_hash,
                            parent: hash_two,
                            number: 3,
                            origin: WireBlockOrigin::NetworkBroadcast,
                            is_new_best: true,
                            is_major_syncing: false,
                        }),
                    }],
                    has_more: false,
                },
                5 => ChainEventsReply {
                    seq: 6,
                    earliest_seq: 6,
                    entries: vec![ChainEventRecord {
                        seq: 6,
                        event: ChainEventKind::Finalized {
                            hash: hash_one,
                            number: 1,
                            stale_heads: Vec::new(),
                        },
                    }],
                    has_more: false,
                },
                _ => ChainEventsReply {
                    seq: 100,
                    earliest_seq: 50,
                    entries: Vec::new(),
                    has_more: false,
                },
            };
            Ok(reply.encode())
        }
        Request::Header(header_request) => {
            let reply = match header_request.block {
                sp_runtime::generic::BlockId::Hash(hash) => headers_for_server.get(&hash).cloned(),
                sp_runtime::generic::BlockId::Number(_) => None,
            };
            Ok(reply.encode())
        }
        Request::BlockChanges(_) => {
            // reason: counting BlockChanges pulls in test transport.
            let _ = changes_calls_seen.fetch_add(1, Ordering::Relaxed);
            Ok(BlockChangesReply {
                top: vec![(b"k".to_vec(), Some(b"v".to_vec()))],
                children: Vec::new(),
                next: None,
            }
            .encode())
        }
        Request::PoolReady(_) => {
            // reason: counting PoolReady polls in test transport.
            let _ = ready_calls_seen.fetch_add(1, Ordering::Relaxed);
            Ok(PoolReadyReply { seq: 1, earliest_seq: 1, entries: Vec::new(), has_more: false }
                .encode())
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let cache_dir = shukuzo_test_utils::directory::scratch();
    let one = core::num::NonZeroU32::MIN;
    let compiler =
        shukuzo_executor::Executor::try_new(1, one, one, Some(cache_dir.path())).unwrap();
    let (v1_hash, v1_form) = compile_wat_form(&compiler, READ_KEY_MODULE_V1);
    let worker = Arc::new(shukuzo_executor::Worker::in_process(Some((&v1_hash, v1_form))).unwrap());
    let mut initial = Snapshot::initial(&H256::zero().0, 0);
    initial.best_hash = hash_zero.0;
    initial.finalized_hash = hash_zero.0;
    let reader = make_reader(&initial);
    let (backend, client, pool) = build_client_bundle(
        transport,
        Arc::clone(&reader),
        worker,
        Arc::new(|_hash, _file| panic!("unused form receiver")),
    );
    let system = RemoteSystem::new(backend.boundary().clone(), reader);
    let mut tracker = ChainTracker::from_snapshot(&initial);

    // Unsubscribed chain_seq advance makes 0 ChainEvents and 0 BlockChanges IPCs.
    let mut snap_unsubscribed = initial;
    snap_unsubscribed.chain_seq = 1;
    client
        .dispatch_snapshot(&mut tracker, &snap_unsubscribed, &pool, &system, WakeSource::SharedPage)
        .unwrap();
    // reason: verifying zero ChainEvents IPCs when no subscriber exists.
    assert_eq!(chain_event_calls.load(Ordering::Relaxed), 0);
    // reason: verifying zero BlockChanges IPCs when no subscriber exists.
    assert_eq!(block_change_calls.load(Ordering::Relaxed), 0);

    // Subscribe to import, finality, and storage notifications; advance all active domains.
    let mut imports = client.import_notification_stream();
    let mut finalities = client.finality_notification_stream();
    let mut storage_stream = client.storage_changes_notification_stream(None, None).unwrap();
    let mut snap_active = snap_unsubscribed;
    snap_active.chain_seq = 4;
    snap_active.pool_seq = 1;
    snap_active.status_seq = 1;
    snap_active.forms_seq = 2;
    client
        .dispatch_snapshot(&mut tracker, &snap_active, &pool, &system, WakeSource::SharedPage)
        .unwrap();
    // reason: verifying PoolReady ran once.
    assert_eq!(pool_ready_calls.load(Ordering::Relaxed), 1);
    // reason: verifying BlockChanges pulled for both live imported blocks.
    assert_eq!(block_change_calls.load(Ordering::Relaxed), 2);

    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let first_import = runtime.block_on(imports.next()).unwrap();
    assert_eq!(first_import.hash, hash_one);
    assert!(first_import.tree_route.is_none());
    let reorg_import = runtime.block_on(imports.next()).unwrap();
    assert_eq!(reorg_import.hash, hash_two);
    let route = reorg_import.tree_route.expect("reorg computes non-empty tree route");
    assert_eq!(route.retracted().len(), 1);
    assert_eq!(route.retracted()[0].hash, hash_one);
    let finalized = runtime.block_on(finalities.next()).unwrap();
    assert_eq!(finalized.hash, hash_two);
    assert_eq!(finalized.stale_heads.as_ref(), &[stale_head]);
    assert_eq!(finalized.tree_route.as_ref(), &[hash_fork]);
    assert_eq!(runtime.block_on(storage_stream.next()).unwrap().block, hash_one);
    assert_eq!(runtime.block_on(storage_stream.next()).unwrap().block, hash_two);

    // Missing header closes active subscriptions with lag semantics instead of silently skipping.
    let mut snap_missing = snap_active;
    snap_missing.chain_seq = 5;
    snap_missing.finalized_hash = hash_two.0;
    client
        .dispatch_snapshot(&mut tracker, &snap_missing, &pool, &system, WakeSource::SharedPage)
        .unwrap();
    assert!(runtime.block_on(imports.next()).is_none());
    assert!(runtime.block_on(finalities.next()).is_none());
    assert!(runtime.block_on(storage_stream.next()).is_none());

    // Finalizing a retracted fork closes subscriptions with lag semantics instead of silently falling back.
    let mut retracted_finalities = client.finality_notification_stream();
    let mut snap_retracted = snap_missing;
    snap_retracted.chain_seq = 6;
    client
        .dispatch_snapshot(&mut tracker, &snap_retracted, &pool, &system, WakeSource::SharedPage)
        .unwrap();
    assert!(runtime.block_on(retracted_finalities.next()).is_none());

    // Lag (since_chain_seq + 1 < earliest_seq) closes all active chain and storage streams cleanly.
    let mut lag_imports = client.import_notification_stream();
    let mut lag_storage = client.storage_changes_notification_stream(None, None).unwrap();
    let mut snap_lagged = snap_retracted;
    snap_lagged.chain_seq = 100;
    client
        .dispatch_snapshot(&mut tracker, &snap_lagged, &pool, &system, WakeSource::SharedPage)
        .unwrap();
    assert!(runtime.block_on(lag_imports.next()).is_none());
    assert!(runtime.block_on(lag_storage.next()).is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn remote_client_dedicated_wakeup_thread_handles_eventfd_watcher_and_fatal() {
    let cache_dir = shukuzo_test_utils::directory::scratch();
    let one = core::num::NonZeroU32::MIN;
    let compiler =
        shukuzo_executor::Executor::try_new(2, one, one, Some(cache_dir.path())).unwrap();
    let (v1_hash, v1_form) = compile_wat_form(&compiler, READ_KEY_MODULE_V1);
    let (v2_hash, v2_form) = compile_wat_form(&compiler, UPGRADE_MODULE_V2);
    let v2_slot = Arc::new(Mutex::new(Some(v2_form)));

    let upgraded_block = H256::repeat_byte(0x61);
    let watched_hash = H256::repeat_byte(0x62);
    let bad_hash = H256::repeat_byte(0x63);
    let version = shukuzo_store::runtime::RecordedVersion(sp_version::RuntimeVersion {
        spec_version: 2,
        ..sp_version::RuntimeVersion::default()
    });
    let form_attempts = Arc::new(AtomicUsize::new(0));
    let attempts_seen = Arc::clone(&form_attempts);
    let submit_count = Arc::new(AtomicUsize::new(0));
    let submits_seen = Arc::clone(&submit_count);
    let first_pending = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let pending_signal = Arc::clone(&first_pending);

    let transport = ScriptedTransport::with_fd(move |request, _lane| match request {
        Request::StateCode(_) => Ok((
            StateCodeReply { code_hash: v2_hash, version: version.clone(), root: H256::zero() }
                .encode(),
            None,
        )),
        Request::StateForm(_) => {
            // reason: returning FormPending once before delivering the upgraded form.
            if attempts_seen.fetch_add(1, Ordering::SeqCst) == 0 {
                *pending_signal.0.lock() = true;
                let _ = pending_signal.1.notify_all();
                return Err(BoundaryError::Remote(WireError::FormPending));
            }
            let dummy = tempfile::tempfile().unwrap();
            Ok((().encode(), Some(OwnedFd::from(dummy))))
        }
        Request::PoolSubmit(_) => {
            // reason: first submit watches healthy tx, second triggers a malformed status gap.
            let hash = if submits_seen.fetch_add(1, Ordering::SeqCst) == 0 {
                watched_hash
            } else {
                bad_hash
            };
            Ok((PoolSubmitReply { hash, start_index: 0 }.encode(), None))
        }
        Request::PoolStatuses(statuses_request) => {
            let records = statuses_request
                .watches
                .iter()
                .map(|(hash, _)| {
                    if *hash == watched_hash {
                        TxStatusRecord {
                            hash: *hash,
                            outcome: TxStatusOutcome::Entries {
                                start_index: 0,
                                statuses: vec![TxStatus::Ready],
                            },
                        }
                    } else {
                        TxStatusRecord {
                            hash: *hash,
                            outcome: TxStatusOutcome::Entries {
                                start_index: 5,
                                statuses: vec![TxStatus::Ready],
                            },
                        }
                    }
                })
                .collect();
            Ok((PoolStatusesReply { records, has_more: false }.encode(), None))
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let writer =
        shared_page::SharedPageWriter::try_new(&Snapshot::initial(&H256::zero().0, 0)).unwrap();
    let reader = Arc::new(writer.reader().unwrap());
    let worker = Arc::new(shukuzo_executor::Worker::in_process(Some((&v1_hash, v1_form))).unwrap());
    let (backend, client, pool) = build_client_bundle(
        transport,
        Arc::clone(&reader),
        worker,
        Arc::new(move |_hash, _file| v2_slot.lock().take().expect("form receiver runs once")),
    );
    let system = Arc::new(RemoteSystem::new(backend.boundary().clone(), reader));
    let mut sync_watch = system.subscribe_syncing();
    assert!(!*sync_watch.borrow_and_update());

    let fatal_seen = Arc::new((Mutex::new(None::<String>), parking_lot::Condvar::new()));
    let fatal_signal = Arc::clone(&fatal_seen);
    let on_fatal: crate::boundary::OnFatal = Arc::new(move |error| {
        *fatal_signal.0.lock() = Some(format!("{error:?}"));
        let _ = fatal_signal.1.notify_all();
    });
    let wakeup_thread =
        client.spawn_wakeup_thread(Arc::clone(&pool), Arc::clone(&system), on_fatal).unwrap();

    // Shared-page sync_seq advances drive RemoteSystem's watch channel live without polling.
    writer.publish_sync(shared_page::SyncUpdate {
        is_major_syncing: true,
        is_listening: true,
        connected_peers: 1,
    });
    let single_worker =
        tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    single_worker.block_on(sync_watch.changed()).unwrap();
    assert!(*sync_watch.borrow_and_update());
    writer.publish_sync(shared_page::SyncUpdate {
        is_major_syncing: false,
        is_listening: true,
        connected_peers: 1,
    });
    single_worker.block_on(sync_watch.changed()).unwrap();
    assert!(!*sync_watch.borrow_and_update());

    // Even when a single-worker Tokio runtime blocks synchronously in FormPending, the dedicated
    // wakeup OS thread drains eventfd and calls notify_forms_ready without deadlocking.
    let client_for_call = Arc::clone(&client);
    let resolver = single_worker.spawn(async move {
        sc_client_api::ExecutorProvider::executor(&*client_for_call)
            .resolve_code(&upgraded_block)
            .unwrap()
            .version
            .0
            .spec_version
    });
    {
        let mut sent = first_pending.0.lock();
        // Bound: exits once the runtime task issues its first FormPending call.
        while !*sent {
            first_pending.1.wait(&mut sent);
        }
    }
    writer.publish_form_ready();
    assert_eq!(single_worker.block_on(resolver).unwrap(), 2);

    // Registering a watcher wakes the dedicated wakeup thread immediately without an eventfd pulse.
    let extrinsic = OpaqueExtrinsic::from_bytes(&[1_u8, 2_u8, 3_u8].as_slice().encode()).unwrap();
    let mut status_stream = single_worker
        .block_on(pool.submit_and_watch(
            H256::zero(),
            TransactionSource::External,
            extrinsic.clone(),
        ))
        .unwrap();
    let status = single_worker
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(2), status_stream.next()).await
        })
        .expect("dedicated wakeup thread delivers status promptly")
        .unwrap();
    assert!(matches!(status, TransactionStatus::Ready));

    // A non-pruning fatal dispatch error (malformed status gap) invokes on_fatal so S exits cleanly.
    let _bad_stream = single_worker
        .block_on(pool.submit_and_watch(H256::zero(), TransactionSource::External, extrinsic))
        .unwrap();
    let fatal_error = {
        let mut triggered = fatal_seen.0.lock();
        // Bound: exits once the wakeup thread hits the malformed status gap and invokes on_fatal.
        while triggered.is_none() {
            fatal_seen.1.wait(&mut triggered);
        }
        triggered.clone().unwrap()
    };
    assert!(fatal_error.contains("Malformed"), "expected Malformed fatal error, got {fatal_error}");
    let exit_error = wakeup_thread.stop().unwrap_err();
    assert!(matches!(exit_error, BoundaryError::Frame(FrameError::Malformed)));
}
