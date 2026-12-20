//! Compile-time SDK trait proofs and unit tests for remote serving-process types.

use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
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
use sc_client_api::{BlockBackend as _, BlockchainEvents as _, HeaderBackend as _};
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
use sp_keystore::Keystore;
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidityError,
};
use sp_runtime::{Digest, OpaqueExtrinsic};
use sp_session::SessionKeys;
use sp_state_machine::{Backend as _, IterArgs, StorageIterator as _, TrieBackendStorage as _};
use sp_storage::{ChildInfo, StorageKey};

use crate::boundary::wire::{
    BlockChangesCursor, BlockChangesReply, InvalidityKind, PoolReadyReply, PoolSnapshotReply,
    PoolStatusesReply, PoolSubmitReply, PooledTransaction, ReadyPromotion, Request,
    StateAvailability, StateCodeReply, StatePageReply, TxStatus, TxStatusOutcome, TxStatusRecord,
    WireError, WireTransactionSource,
};
use crate::boundary::{
    BoundaryClient, BoundaryError, BoundaryTransport, CallLane, PendingFlightHandle,
};
use crate::rpc::remote::backend::{RemoteBackend, RemoteTrie, RemoteTrieDb};
use crate::rpc::remote::client::{self, HeadRole, ImportSync, RemoteClient};
use crate::rpc::remote::executor::RemoteCallExecutor;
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
            Ok(PoolSubmitReply { hash }.encode())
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
    let worker = Arc::new(shukuzo_executor::Worker::in_process(&head_hash, head_form).unwrap());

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
        Arc::new(move |_file| {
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
            Arc::new(|_file| panic!("unused in client")),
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
    while crate::rpc::remote::executor::tests::form_load_refs(&executor, &historical_hash) < 3 {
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
