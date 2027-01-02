//! Unit tests for remote serving-process types.

use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::thread;

use futures::{FutureExt as _, StreamExt as _};
use jsonrpsee::types::{ErrorObjectOwned, Id};
use parity_scale_codec::{Decode as _, Encode};
use parking_lot::Mutex;
use sc_client_api::backend::{Backend as _, StorageProvider as _, TrieCacheContext};
use sc_client_api::{
    BlockBackend as _, BlockchainEvents as _, CallExecutor as _, HeaderBackend as _,
    ProofProvider as _,
};
use sc_rpc_api::DenyUnsafe;
use sc_transaction_pool_api::{InPoolTransaction as _, TransactionPool as _, TransactionStatus};
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_core::memory::Budget;
use shukuzo_store::SeedableRandomState;
use shukuzo_store::frame::FrameError;
use shukuzo_test_utils::wait;
use shukuzo_workers::shared_page::{self, SharedPageReader, Snapshot};
use sp_blockchain::HeaderMetadata as _;
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidityError,
};
use sp_runtime::{Digest, OpaqueExtrinsic};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, IterArgs, StorageIterator as _, TrieBackendStorage as _};
use sp_storage::{ChildInfo, StorageKey};
use sp_trie::{KeySpacedDBMut, LayoutV1, PrefixedMemoryDB, TrieDBMutBuilder, TrieMut as _};
use substrate_prometheus_endpoint::Registry;

use crate::boundary::wire::{
    BlockChangesReply, BlockImportRecord, BranchReply, ChainEventKind, ChainEventRecord,
    ChainEventsReply, PoolReadyReply, PoolSnapshotReply, PoolStatusesReply, PoolSubmitReply,
    PooledTransaction, ReadAt, ReadyPromotion, Request, StateAvailability, StateCodeReply,
    StatePageReply, StorageChangesReply, StorageWrite, TxStatus, TxStatusOutcome, TxStatusRecord,
    WireBlockOrigin, WireError,
};
use crate::boundary::{BoundaryClient, BoundaryError, BoundaryTransport, CallLane};
use crate::rpc::answer::{self, ResponseLimit};
use crate::rpc::remote::backend::{RemoteBackend, RemoteTrie, RemoteTrieDb};
use crate::rpc::remote::client::{ChainTracker, HeadRole, ImportSync, RemoteClient, WatcherPoll};
use crate::rpc::remote::executor::RemoteCallExecutor;
use crate::rpc::remote::services::{self, RemotePool, RemoteSystem};
use crate::rpc::server::call::Shape;
use crate::rpc::server::metrics::Metrics;
use crate::rpc::{Changes, QueryStorage, RpcError, Stored};

fn read_at<T: Encode>(finalized: Option<u32>, value: T) -> Vec<u8> {
    ReadAt { finalized, value }.encode()
}

/// The node's reply to a read at a block above the finalized head.
pub(crate) fn unfinalized<T: Encode>(value: T) -> Vec<u8> {
    read_at(None, value)
}

struct FnTransport<F>(F);

impl<F: Fn(Request, CallLane) -> Result<(Vec<u8>, Option<OwnedFd>), BoundaryError> + Send + Sync>
    BoundaryTransport for FnTransport<F>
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
        let passed = fd.ok_or(BoundaryError::Frame(FrameError::Malformed))?;
        Ok((bytes, passed))
    }

    fn notify_fatal(&self, _error: &BoundaryError) {}
}

pub(crate) fn scripted<F>(responder: F) -> Arc<dyn BoundaryTransport>
where
    F: FnMut(Request, CallLane) -> Result<Vec<u8>, BoundaryError> + Send + 'static,
{
    let responder = Mutex::new(responder);
    Arc::new(FnTransport(move |request, lane| {
        (responder.lock())(request, lane).map(|bytes| (bytes, None))
    }))
}

fn scripted_with_fd<F>(responder: F) -> Arc<dyn BoundaryTransport>
where
    F: FnMut(Request, CallLane) -> Result<(Vec<u8>, Option<OwnedFd>), BoundaryError>
        + Send
        + 'static,
{
    let responder = Mutex::new(responder);
    Arc::new(FnTransport(move |request, lane| (responder.lock())(request, lane)))
}

pub(crate) fn make_reader(snapshot: &Snapshot) -> Arc<SharedPageReader> {
    let writer = shared_page::SharedPageWriter::try_new(snapshot).unwrap();
    Arc::new(writer.reader().unwrap())
}

#[test]
fn remote_backend_pin_block_state_at_and_header_metadata_lru() {
    let available = H256::repeat_byte(0x01);
    let pruned = H256::repeat_byte(0x02);
    let unknown = H256::repeat_byte(0x03);
    let root = H256::repeat_byte(0x99);
    let header_calls = Arc::new(Mutex::new(0_usize));
    let header_counter = Arc::clone(&header_calls);

    let transport = scripted(move |request, _lane| match request {
        Request::HaveState(have_request) if have_request.block == available => {
            Ok(StateAvailability::Available(root).encode())
        }
        Request::HaveState(have_request) if have_request.block == pruned => {
            Ok(StateAvailability::Discarded.encode())
        }
        Request::HaveState(_) => Ok(StateAvailability::Missing.encode()),
        Request::Header(_) => {
            *header_counter.lock() += 1;
            Ok(unfinalized(Some(Header {
                parent_hash: H256::zero(),
                number: 5,
                state_root: root,
                extrinsics_root: H256::zero(),
                digest: Digest::default(),
            })))
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let mut snap = Snapshot::initial(&[0xAA; 32], 0);
    snap.best_hash = available.0;
    snap.best_number = 5;
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), make_reader(&snap)));

    // pin_block succeeds on available state and rejects pruned/unknown blocks.
    backend.pin_block(available).unwrap();
    let pruned_err = format!("{}", backend.pin_block(pruned).unwrap_err());
    assert!(pruned_err.contains("State already discarded"));
    let unknown_err = format!("{}", backend.pin_block(unknown).unwrap_err());
    assert!(!unknown_err.contains("State already discarded"));

    // state_at matches pin_block's distinction.
    assert_eq!(
        *backend.state_at(available, TrieCacheContext::Untrusted).unwrap().as_trie_backend().root(),
        root
    );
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
    let extrinsic = OpaqueExtrinsic::from_bytes(&extrinsic_bytes).unwrap();
    let removed_tx = PooledTransaction {
        hash: first_tx,
        extrinsic: extrinsic_bytes.clone(),
        first_provides: Some(vec![1]),
    };
    let removed_reply = removed_tx.clone();
    let snapshot_calls = Arc::new(AtomicUsize::new(0));
    let snapshot_counter = Arc::clone(&snapshot_calls);
    let mut submit_round = 0_u32;
    let mut poll_round = 0_u32;

    let transport = scripted(move |request, lane| match request {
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
            assert_eq!(remove_request.momentary, vec![second_tx]);
            assert_eq!(remove_request.invalid, vec![first_tx]);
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
    let pool = RemotePool::new(&memory(), BoundaryClient::new(transport), make_reader(&snap));
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    // Reject InBlock before touching transport.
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
    pool.poll_ready().unwrap();
    let event = eth_ready.try_recv().unwrap();
    assert_eq!((event.hash, event.at), (first_tx, block_at));
    assert_eq!(runtime.block_on(import_stream.next()), Some(first_tx));

    pool.poll_ready().unwrap();
    assert!(matches!(
        eth_ready.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Closed)
    ));
    assert_eq!(runtime.block_on(import_stream.next()), Some(second_tx));

    // PoolSnapshot is cached strictly by ready_revision; ready_at(old_block) returns immediately
    // because pool_maintained already matches best_hash.
    let inventory = pool.inventory().unwrap();
    assert_eq!((inventory.at, inventory.ready.len()), (Some(block_at), 1));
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
    assert_eq!((*removed[0].hash(), removed[0].provides()), (first_tx, [vec![1]].as_slice()));
}

#[test]
fn remote_storage_iter_malformed_empty_page_and_direct_trie_db_forwarding() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_writer = Arc::clone(&seen);
    let node_seen = Arc::new(Mutex::new(Vec::new()));
    let node_writer = Arc::clone(&node_seen);
    let child_info = ChildInfo::new_default(b"child-1");

    let transport = scripted(move |request, _lane| match request {
        Request::StatePage(page_request) => {
            seen_writer.lock().push((
                page_request.start.clone(),
                page_request.values,
                page_request.max_bytes,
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

    // next_storage_key passes max_bytes = 0 (single-entry page).
    assert_eq!(trie.next_storage_key(b"k0").unwrap(), Some(b"k1".to_vec()));
    assert_eq!(seen.lock()[0].2, 0);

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
    let db = RemoteTrieDb::within(client, &H256::zero(), shukuzo_store::frame::CALL_BYTES);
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
    let state_code_calls = Arc::new(AtomicUsize::new(0));
    let state_code_counter = Arc::clone(&state_code_calls);
    let state_form_calls = Arc::new(AtomicUsize::new(0));
    let state_form_counter = Arc::clone(&state_form_calls);
    let block_changes_pages = Arc::new(AtomicUsize::new(0));
    let block_changes_counter = Arc::clone(&block_changes_pages);
    let first_pending_sent = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let pending_signal = Arc::clone(&first_pending_sent);

    let cache_dir = shukuzo_test_utils::directory::scratch();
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
    let mut worker = shukuzo_executor::Worker::in_process().unwrap();
    worker.replace(&head_hash, head_form).unwrap();
    let worker = Arc::new(worker);

    let transport = scripted_with_fd(move |request, lane| match request {
        Request::HaveState(_) => {
            let _ = have_state_counter.fetch_add(1, Ordering::SeqCst);
            Ok((StateAvailability::Discarded.encode(), None))
        }
        Request::StateGet(_) => {
            assert_eq!(lane, CallLane::Fast);
            Ok((unfinalized(Some(b"val".to_vec())), None))
        }
        Request::StateHash(_) => {
            assert_eq!(lane, CallLane::Fast);
            Ok((Some(H256::repeat_byte(0xAA)).encode(), None))
        }
        Request::BlockChanges(changes_request) => {
            let page = block_changes_counter.fetch_add(1, Ordering::SeqCst);
            if page.is_multiple_of(2) {
                assert!(changes_request.after.is_none());
                Ok((
                    BlockChangesReply {
                        top: vec![(b"a".to_vec(), Some(b"1".to_vec()))],
                        has_more: true,
                    }
                    .encode(),
                    None,
                ))
            } else {
                assert_eq!(changes_request.after, Some(b"a".to_vec()));
                Ok((
                    BlockChangesReply {
                        top: vec![(b"b".to_vec(), Some(b"2".to_vec()))],
                        has_more: false,
                    }
                    .encode(),
                    None,
                ))
            }
        }
        Request::StateCode(code_request) => {
            assert_eq!(lane, CallLane::Fast);
            let _ = state_code_counter.fetch_add(1, Ordering::SeqCst);
            let code_hash = if code_request.block == historical_block {
                historical_hash
            } else if code_request.block == broken_block {
                broken_hash
            } else {
                head_hash
            };
            Ok((
                unfinalized(StateCodeReply {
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
                }),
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
    assert_eq!(head_resolved.code.version.0.spec_version, 7);
    assert_eq!(state_form_calls.load(Ordering::SeqCst), 0);

    // Concurrent historical resolve_code deduplicates StateForm and wakes on notify_forms_ready.
    let exec_a = Arc::clone(&executor);
    let exec_b = Arc::clone(&executor);
    let thread_a = thread::spawn(move || {
        exec_a.resolve_code(&historical_block).unwrap().code.version.0.spec_version
    });
    {
        let mut sent = first_pending_sent.0.lock();
        while !*sent {
            first_pending_sent.1.wait(&mut sent);
        }
    }
    let thread_b = thread::spawn(move || {
        exec_b.resolve_code(&historical_block).unwrap().code.version.0.spec_version
    });
    // Bound: exits once thread_b finishes StateCode and enters load_form.
    while state_code_calls.load(Ordering::SeqCst) < 3 {
        thread::yield_now();
    }
    executor.notify_forms_ready(1);
    assert_eq!(thread_a.join().unwrap(), 7);
    assert_eq!(thread_b.join().unwrap(), 7);
    // 1 FormPending + 1 Ok = 2 total StateForm calls across both threads; cached thereafter.
    assert_eq!(state_form_calls.load(Ordering::SeqCst), 2);
    assert_eq!(executor.resolve_code(&historical_block).unwrap().code.version.0.spec_version, 7);
    assert_eq!(state_form_calls.load(Ordering::SeqCst), 2);

    // FormCompileFailed propagates cleanly without looping.
    let compile_error = executor.resolve_code(&broken_block).unwrap_err();
    assert!(format!("{compile_error}").contains("invalid wasm"));

    // notify_block_import pages all BlockChanges for live side forks AND new-best blocks (matching stock),
    // while skipping MajorSync imports.
    let mut heads = client.import_notification_stream();
    let (_, mut best_heads) = client.subscribe_best_heads();
    let mut storage_changes = client.subscribe_storage_wildcard();
    let header = Header {
        parent_hash: H256::zero(),
        number: 1,
        state_root: H256::zero(),
        extrinsics_root: H256::zero(),
        digest: Digest::default(),
    };
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    // MajorSync import skips BlockChanges and announces only the best head.
    client
        .notify_block_import(
            header.clone(),
            BlockOrigin::NetworkInitialSync,
            HeadRole::NewBest,
            None,
            ImportSync::MajorSync,
            None,
        )
        .unwrap();
    assert_eq!(block_changes_pages.load(Ordering::SeqCst), 0);
    assert_eq!(best_heads.try_recv().unwrap(), (1, header.hash()));
    let changes =
        format!(r#"{{"block":"{:?}","changes":[["0x61","0x31"],["0x62","0x32"]]}}"#, header.hash());

    // Live side fork DOES pull paged BlockChanges and emit storage notifications (matching stock).
    client
        .notify_block_import(
            header.clone(),
            BlockOrigin::NetworkBroadcast,
            HeadRole::Fork,
            None,
            ImportSync::Live,
            None,
        )
        .unwrap();
    assert_eq!(block_changes_pages.load(Ordering::SeqCst), 2);
    assert_eq!(storage_changes.try_recv().unwrap().as_raw().get(), changes);
    assert_eq!(runtime.block_on(heads.next()).unwrap().header.number, 1);

    // Live new-best block pulls paged BlockChanges before broadcasting head.
    client
        .notify_block_import(
            header,
            BlockOrigin::NetworkBroadcast,
            HeadRole::NewBest,
            None,
            ImportSync::Live,
            None,
        )
        .unwrap();
    assert_eq!(block_changes_pages.load(Ordering::SeqCst), 4);
    assert_eq!(storage_changes.try_recv().unwrap().as_raw().get(), changes);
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

fn build_header(parent_hash: H256, number: u32, state_root: H256) -> Header {
    Header {
        parent_hash,
        number,
        state_root,
        extrinsics_root: H256::zero(),
        digest: Digest::default(),
    }
}

fn build_client_bundle(
    transport: Arc<dyn BoundaryTransport>,
    reader: Arc<SharedPageReader>,
    worker: Arc<shukuzo_executor::Worker>,
    receive_form: shukuzo_workers::serve::FormReceiver,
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
    let pool = Arc::new(RemotePool::new(&memory(), boundary, reader));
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

    let transport = scripted(move |request, _lane| match request {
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
            Ok(unfinalized(value))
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
            let limit = if page.max_bytes == 0 { 1 } else { matching.len() };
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
    let mut worker = shukuzo_executor::Worker::in_process().unwrap();
    worker.replace(&head_hash, head_form).unwrap();
    let worker = Arc::new(worker);
    let reader = make_reader(&Snapshot::initial(&H256::zero().0, 0));
    let (backend, _client, _pool) = build_client_bundle(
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

    // Merkle values come from the nodes of the committed root.
    assert!(trie.closest_merkle_value(&key_alpha).unwrap().is_some());
    assert!(trie.child_closest_merkle_value(&child, b"ck").unwrap().is_some());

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

    let transport: Arc<dyn BoundaryTransport> = Arc::new(FnTransport(move |request, _lane| {
        match request {
            Request::StateCode(code) => {
                let hash = if code.block == upgraded_block { v2_hash } else { v1_hash };
                Ok((
                    unfinalized(StateCodeReply { code_hash: hash, version: version.clone(), root }),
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
            Request::BlockNumber(_) => Ok((Some(1_u32).encode(), None)),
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
                Ok((unfinalized(value), None))
            }
            Request::StateNode(node) => {
                let prefix = (node.prefix.0.as_slice(), node.prefix.1);
                let value = sp_trie::HashDB::get(&*trie_source, &node.node_hash, prefix);
                Ok((value.encode(), None))
            }
            other => panic!("unexpected request: {other:?}"),
        }
    }));

    let mut worker = shukuzo_executor::Worker::in_process().unwrap();
    worker.replace(&v1_hash, v1_form).unwrap();
    let worker = Arc::new(worker);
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

    // Head call runs on Worker::head() with 0 StateForm IPCs.
    let head_output = sc_client_api::ExecutorProvider::executor(&*client)
        .call(head_block, "read_k", &[], CallContext::Offchain)
        .unwrap();
    assert_eq!(head_output, expected_read);
    // reason: reading StateForm call count after head execution.
    assert_eq!(state_form_calls.load(Ordering::Relaxed), 0);

    // execution_proof returns runtime output plus verifiable StorageProof.
    let (proved_output, proof) = client.execution_proof(head_block, "read_k", &[]).unwrap();
    assert_eq!(proved_output, expected_read);
    let checked =
        sp_state_machine::read_proof_check::<BlakeTwo256, _>(root, proof, [b"k"]).unwrap();
    assert_eq!(checked.get(b"k".as_slice()).unwrap().as_deref(), Some(b"hello".as_slice()));

    // Upgraded block fetches v2 form once via StateForm and caches it on the same Worker.
    let upgraded_output = sc_client_api::ExecutorProvider::executor(&*client)
        .call(upgraded_block, "version_tag", &[], CallContext::Offchain)
        .unwrap();
    assert_eq!(upgraded_output, b"v2");
    assert_eq!(
        sc_client_api::ExecutorProvider::executor(&*client)
            .call(upgraded_block, "version_tag", &[], CallContext::Offchain)
            .unwrap(),
        b"v2"
    );
    // reason: upgraded form was fetched once and reused from cache.
    assert_eq!(state_form_calls.load(Ordering::Relaxed), 1);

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
        // Readers of one block's value share its request, so each caller reads its own block.
        for block in 1..=PARALLEL_CALLERS {
            let shared_client = Arc::clone(&client);
            let block = H256::from_low_u64_be(block.try_into().unwrap());
            handles.push(scope.spawn(move || {
                sc_client_api::ExecutorProvider::executor(&*shared_client)
                    .call(block, "read_k", &[], CallContext::Offchain)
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

    let transport = scripted(move |request, _lane| match request {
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
                                code_hash: None,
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
                                code_hash: None,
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
                            code_hash: None,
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
            Ok(unfinalized(headers_for_server.get(&header_request.block).cloned()))
        }
        Request::BlockChanges(_) => {
            // reason: counting BlockChanges pulls in test transport.
            let _ = changes_calls_seen.fetch_add(1, Ordering::Relaxed);
            Ok(BlockChangesReply {
                top: vec![(b"k".to_vec(), Some(b"v".to_vec()))],
                has_more: false,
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
    let mut worker = shukuzo_executor::Worker::in_process().unwrap();
    worker.replace(&v1_hash, v1_form).unwrap();
    let worker = Arc::new(worker);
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
        .dispatch_snapshot(&mut tracker, &snap_unsubscribed, &pool, &system, WatcherPoll::OnChange)
        .unwrap();
    // reason: verifying zero ChainEvents IPCs when no subscriber exists.
    assert_eq!(chain_event_calls.load(Ordering::Relaxed), 0);
    // reason: verifying zero BlockChanges IPCs when no subscriber exists.
    assert_eq!(block_change_calls.load(Ordering::Relaxed), 0);

    // Subscribe to import, finality, and storage notifications; advance all active domains.
    let mut imports = client.import_notification_stream();
    let mut finalities = client.finality_notification_stream();
    let mut storage_changes = client.subscribe_storage_wildcard();
    let mut snap_active = snap_unsubscribed;
    snap_active.chain_seq = 4;
    snap_active.pool_seq = 1;
    snap_active.status_seq = 1;
    snap_active.forms_seq = 2;
    // A read of the first header that left before its block was committed answers nothing.
    let early = backend.read_cache().pending().headers.coalesce_sync(hash_one, |_| {
        client.dispatch_snapshot(
            &mut tracker,
            &snap_active,
            &pool,
            &system,
            WatcherPoll::OnChange,
        )?;
        Ok(None)
    });
    assert!(early.unwrap().is_none());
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
    for block in [hash_one, hash_two] {
        let changes = format!(r#"{{"block":"{block:?}","changes":[["0x6b","0x76"]]}}"#);
        assert_eq!(storage_changes.try_recv().unwrap().as_raw().get(), changes);
    }

    // Missing header closes active subscriptions with lag semantics instead of silently skipping.
    let mut snap_missing = snap_active;
    snap_missing.chain_seq = 5;
    snap_missing.finalized_hash = hash_two.0;
    client
        .dispatch_snapshot(&mut tracker, &snap_missing, &pool, &system, WatcherPoll::OnChange)
        .unwrap();
    assert!(runtime.block_on(imports.next()).is_none());
    assert!(runtime.block_on(finalities.next()).is_none());
    assert_eq!(
        storage_changes.try_recv().unwrap_err(),
        tokio::sync::broadcast::error::TryRecvError::Closed
    );

    // Finalizing a retracted fork closes subscriptions with lag semantics instead of silently falling back.
    let mut retracted_finalities = client.finality_notification_stream();
    let mut snap_retracted = snap_missing;
    snap_retracted.chain_seq = 6;
    client
        .dispatch_snapshot(&mut tracker, &snap_retracted, &pool, &system, WatcherPoll::OnChange)
        .unwrap();
    assert!(runtime.block_on(retracted_finalities.next()).is_none());

    // Lag (since_chain_seq + 1 < earliest_seq) closes all active chain and storage streams cleanly.
    let mut lag_imports = client.import_notification_stream();
    let mut lag_storage = client.subscribe_storage_wildcard();
    let mut snap_lagged = snap_retracted;
    snap_lagged.chain_seq = 100;
    client
        .dispatch_snapshot(&mut tracker, &snap_lagged, &pool, &system, WatcherPoll::OnChange)
        .unwrap();
    assert!(runtime.block_on(lag_imports.next()).is_none());
    assert_eq!(
        lag_storage.try_recv().unwrap_err(),
        tokio::sync::broadcast::error::TryRecvError::Closed
    );
}

#[test]
fn remote_client_dedicated_wakeup_thread_handles_wakeups_watcher_and_fatal() {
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

    let transport = scripted_with_fd(move |request, _lane| match request {
        Request::StateCode(_) => Ok((
            unfinalized(StateCodeReply {
                code_hash: v2_hash,
                version: version.clone(),
                root: H256::zero(),
            }),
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
    let mut worker = shukuzo_executor::Worker::in_process().unwrap();
    worker.replace(&v1_hash, v1_form).unwrap();
    let worker = Arc::new(worker);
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
    // wakeup OS thread drains the pipe and calls notify_forms_ready without deadlocking.
    let client_for_call = Arc::clone(&client);
    let resolver = single_worker.spawn(async move {
        sc_client_api::ExecutorProvider::executor(&*client_for_call)
            .resolve_code(&upgraded_block)
            .unwrap()
            .code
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

    // Registering a watcher wakes the dedicated wakeup thread immediately without a published change.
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
    drop(wakeup_thread);
}

#[test]
fn remote_trie_cache_is_lazy_and_node_cache_is_bounded() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let transport = scripted(move |request, _lane| match request {
        Request::StatePage(_) => {
            Ok(StatePageReply { entries: Vec::new(), has_more: false }.encode())
        }
        Request::StateNode(_) => {
            let _ = seen.fetch_add(1, Ordering::SeqCst);
            let node: Vec<u8> = vec![0xAA; 2048];
            Ok(Some(node).encode())
        }
        other => panic!("unexpected request: {other:?}"),
    });
    let client = BoundaryClient::new(transport);
    let trie = RemoteTrie::new(client.clone(), &H256::zero(), &H256::zero());
    assert!(!trie.has_state_cache(), "constructing RemoteTrie must not allocate StateCache");
    let mut iter = trie.raw_iter(IterArgs::default()).unwrap();
    assert!(iter.next_key(&trie).is_none());
    assert!(!trie.has_state_cache(), "raw_iter must not allocate StateCache");

    let budget = 8192;
    let db = RemoteTrieDb::within(client, &H256::zero(), budget);
    for index in 0..32_u64 {
        let key = H256::from_low_u64_be(index + 1);
        let node = db.get(&key, (&[], None)).unwrap().unwrap();
        assert_eq!(node.len(), 2048);
        assert!(
            db.cached_node_bytes() <= budget,
            "node cache {} exceeded budget {budget}",
            db.cached_node_bytes()
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 32);
}

#[test]
fn serving_read_cache_enforces_pruning_and_reorg_safety() {
    let genesis = H256::repeat_byte(0x01);
    let finalized_5 = H256::repeat_byte(0x05);
    let fork_5 = H256::repeat_byte(0xF5);
    let best_6 = H256::repeat_byte(0x06);
    let best_6_reorg = H256::repeat_byte(0x16);

    let storage_calls = Arc::new(AtomicUsize::new(0));
    let code_calls = Arc::new(AtomicUsize::new(0));
    let hash_calls = Arc::new(AtomicUsize::new(0));
    let header_calls = Arc::new(AtomicUsize::new(0));
    let storage_seen = Arc::clone(&storage_calls);
    let code_seen = Arc::clone(&code_calls);
    let hash_seen = Arc::clone(&hash_calls);
    let header_seen = Arc::clone(&header_calls);

    let version = shukuzo_store::runtime::RecordedVersion(sp_version::RuntimeVersion {
        spec_version: 9,
        ..Default::default()
    });
    let version_reply = version.clone();
    let transport = scripted(move |request, _lane| match request {
        Request::BlockHash(params) => {
            let _ = hash_seen.fetch_add(1, Ordering::SeqCst);
            let output = match params.number {
                5 => Some(finalized_5),
                6 => Some(best_6),
                _ => None,
            };
            Ok(output.encode())
        }
        Request::Header(params) => {
            let _ = header_seen.fetch_add(1, Ordering::SeqCst);
            let number = if params.block == finalized_5 || params.block == fork_5 { 5 } else { 6 };
            Ok(read_at(
                (params.block == finalized_5).then_some(5),
                Some(Header {
                    parent_hash: genesis,
                    number,
                    state_root: H256::zero(),
                    extrinsics_root: H256::zero(),
                    digest: Digest::default(),
                }),
            ))
        }
        Request::StateGet(params) => {
            let _ = storage_seen.fetch_add(1, Ordering::SeqCst);
            Ok(read_at((params.block == finalized_5).then_some(5), Some(b"value".to_vec())))
        }
        Request::StateCode(params) => {
            let _ = code_seen.fetch_add(1, Ordering::SeqCst);
            Ok(read_at(
                (params.block == finalized_5).then_some(5),
                StateCodeReply {
                    root: H256::zero(),
                    code_hash: [0x33; 32],
                    version: version_reply.clone(),
                },
            ))
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let mut snap = Snapshot::initial(
        &genesis.0,
        shared_page::HAS_FINALIZED_STATE | shared_page::HAS_STATE_FLOOR,
    );
    snap.finalized_number = 5;
    snap.finalized_hash = finalized_5.0;
    snap.best_number = 6;
    snap.best_hash = best_6.0;
    snap.first_kept_state = 1;
    let writer = shared_page::SharedPageWriter::try_new(&snap).unwrap();
    let reader = Arc::new(writer.reader().unwrap());
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), reader));

    // Finalized BlockHash(5) and Header(finalized_5) hit in memory after initial miss.
    assert_eq!(backend.blockchain().hash(5).unwrap(), Some(finalized_5));
    assert_eq!(backend.blockchain().header(finalized_5).unwrap().unwrap().number, 5);
    assert_eq!(backend.blockchain().header(finalized_5).unwrap().unwrap().number, 5);
    assert_eq!(header_calls.load(Ordering::SeqCst), 1);

    // Unpruned finalized Storage and StateCode hit with 0 extra IPC while first_kept_state <= 5.
    assert_eq!(backend.storage_sync(&finalized_5, None, b"k").unwrap().unwrap().as_ref(), b"value");
    assert_eq!(backend.storage_sync(&finalized_5, None, b"k").unwrap().unwrap().as_ref(), b"value");
    assert_eq!(storage_calls.load(Ordering::SeqCst), 1);
    assert_eq!(backend.state_code_sync(&finalized_5).unwrap().version, version);
    assert_eq!(backend.state_code_sync(&finalized_5).unwrap().version, version);
    assert_eq!(code_calls.load(Ordering::SeqCst), 1);
    assert!(backend.is_state_live(&finalized_5));

    // Unfinalized best_6 hits while best_hash == best_6.
    assert_eq!(backend.storage_sync(&best_6, None, b"k").unwrap().unwrap().as_ref(), b"value");
    assert_eq!(backend.storage_sync(&best_6, None, b"k").unwrap().unwrap().as_ref(), b"value");
    assert_eq!(storage_calls.load(Ordering::SeqCst), 2);
    assert_eq!(backend.state_code_sync(&best_6).unwrap().version, version);
    assert_eq!(backend.state_code_sync(&best_6).unwrap().version, version);
    assert_eq!(code_calls.load(Ordering::SeqCst), 2);
    assert!(backend.is_state_live(&best_6));

    // Reorg: best_hash switches to best_6_reorg; best_6 immediately misses (never serves reverted state).
    writer.publish_store_state(&shared_page::StoreStateUpdate {
        best_hash: best_6_reorg.0,
        best_number: 6,
        finalized_hash: finalized_5.0,
        finalized_number: 5,
        number_leaves: 1,
        block_gap: None,
        has_finalized_state: true,
        first_kept_state: Some(1),
    });
    assert!(!backend.is_state_live(&best_6));
    assert!(backend.try_cached_storage(&best_6, None, b"k").is_none());
    assert!(backend.try_cached_state_code(&best_6).is_none());
    let _ = backend.storage_sync(&best_6, None, b"k").unwrap();
    assert_eq!(storage_calls.load(Ordering::SeqCst), 3);

    let _ = backend.state_code_sync(&best_6).unwrap();
    assert_eq!(backend.blockchain().header(best_6).unwrap().unwrap().number, 6);
    assert_eq!(backend.blockchain().header_metadata(best_6).unwrap().number, 6);
    assert_eq!(backend.blockchain().number(best_6).unwrap(), Some(6));
    assert_eq!(header_calls.load(Ordering::SeqCst), 2);

    // Abandoned side-fork at finalized height 5 (fork_5 != finalized_5) NEVER caches as finalized canonical.
    let _ = backend.storage_sync(&fork_5, None, b"k").unwrap();
    assert!(backend.try_cached_storage(&fork_5, None, b"k").is_none());
    assert!(!backend.is_state_live(&fork_5));

    // Pruning advances first_kept_state past 5: finalized_5 state immediately misses while header stays cached.
    writer.publish_store_state(&shared_page::StoreStateUpdate {
        best_hash: best_6_reorg.0,
        best_number: 6,
        finalized_hash: finalized_5.0,
        finalized_number: 5,
        number_leaves: 1,
        block_gap: None,
        has_finalized_state: true,
        first_kept_state: Some(6),
    });
    assert!(!backend.is_state_live(&finalized_5));
    assert!(backend.try_cached_storage(&finalized_5, None, b"k").is_none());
    assert!(backend.try_cached_state_code(&finalized_5).is_none());
    assert_eq!(backend.blockchain().header(finalized_5).unwrap().unwrap().number, 5);
    assert_eq!(header_calls.load(Ordering::SeqCst), 2);
    assert_eq!(backend.blockchain().hash(5).unwrap(), Some(finalized_5));
    let _ = backend.storage_sync(&finalized_5, None, b"k").unwrap();
    let _ = backend.state_code_sync(&finalized_5).unwrap();
    assert_eq!(storage_calls.load(Ordering::SeqCst), 5);
    assert_eq!(code_calls.load(Ordering::SeqCst), 4);
    assert_eq!(hash_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn state_at_an_old_finalized_block_is_read_once() {
    let old = H256::repeat_byte(3);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let transport = scripted(move |request, _| {
        let _ = seen.fetch_add(1, Ordering::SeqCst);
        match request {
            Request::StateGet(_) => Ok(read_at(Some(3), Some(b"value".to_vec()))),
            other => panic!("unexpected request: {other:?}"),
        }
    });
    let kept = shared_page::HAS_FINALIZED_STATE | shared_page::HAS_STATE_FLOOR;
    let mut snap = Snapshot::initial(&[1; 32], kept);
    snap.finalized_number = 5;
    snap.finalized_hash = [5; 32];
    let backend = RemoteBackend::new(BoundaryClient::new(transport), make_reader(&snap));

    let trie = backend.trie(&old, &H256::zero());
    for _ in 0..2 {
        assert_eq!(backend.storage_sync(&old, None, b"k").unwrap().unwrap().as_ref(), b"value");
        assert_eq!(trie.storage(b"k").unwrap().unwrap(), b"value");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

type Signal = Arc<(Mutex<bool>, parking_lot::Condvar)>;

struct Reads {
    backend: Arc<RemoteBackend>,
    calls: Arc<AtomicUsize>,
    release: Signal,
    ok_block: H256,
    err_block: H256,
    panic_block: H256,
}

fn reads() -> Reads {
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let seen = Arc::clone(&calls);
    let release_rx = Arc::clone(&release);

    let ok_block = H256::repeat_byte(0x11);
    let err_block = H256::repeat_byte(0x22);
    let panic_block = H256::repeat_byte(0x33);

    let transport: Arc<dyn BoundaryTransport> = Arc::new(FnTransport(move |request, _lane| {
        match request {
            Request::StateGet(params) => {
                let _ = seen.fetch_add(1, Ordering::SeqCst);
                if params.block == ok_block {
                    let mut go = release_rx.0.lock();
                    // Bound: released by the test once all concurrent waiters are subscribed.
                    while !*go {
                        release_rx.1.wait(&mut go);
                    }
                    Ok((unfinalized(Some(b"coalesced".to_vec())), None))
                } else if params.block == err_block {
                    Err(BoundaryError::Remote(WireError::StateDiscarded { hash: err_block }))
                } else {
                    panic!("simulated transport panic for single-flight test")
                }
            }
            other => panic!("unexpected request: {other:?}"),
        }
    }));

    let snap = Snapshot::initial(&[0xAA; 32], 0);
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), make_reader(&snap)));

    Reads { backend, calls, release, ok_block, err_block, panic_block }
}

#[test]
fn single_flight_wakes_blocking_waiters_on_panic_and_error() {
    let Reads { backend, err_block, panic_block, .. } = reads();
    // Concurrent misses on err_block propagate the error cleanly to every waiter.
    let err_barrier = Arc::new(std::sync::Barrier::new(4));
    let mut err_handles = Vec::new();
    for _ in 0..4_usize {
        let backend = Arc::clone(&backend);
        let gate = Arc::clone(&err_barrier);
        err_handles.push(thread::spawn(move || {
            let _ = gate.wait();
            backend.storage_sync(&err_block, None, b"k").unwrap_err().into_blockchain_error()
        }));
    }
    for handle in err_handles {
        let error = handle.join().unwrap();
        assert!(format!("{error}").contains("State already discarded"));
    }

    // Panic inside leader wakes waiters cleanly instead of hanging.
    let panic_barrier = Arc::new(std::sync::Barrier::new(2));
    let mut panic_handles = Vec::new();
    for _ in 0..2_usize {
        let backend = Arc::clone(&backend);
        let gate = Arc::clone(&panic_barrier);
        panic_handles.push(thread::spawn(move || {
            let _ = gate.wait();
            std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                backend.storage_sync(&panic_block, None, b"k").is_err()
            }))
        }));
    }
    for handle in panic_handles {
        let outcome = handle.join().unwrap();
        assert!(outcome.is_err() || outcome.unwrap());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_single_flight_coalesces_misses_and_wakes_waiters_on_panic_and_error() {
    let Reads { backend, calls, release, ok_block, err_block, panic_block } = reads();
    let mut readers = Vec::new();
    for _ in 0..8_usize {
        let mut reader = Box::pin(backend.storage_async(
            crate::rpc::tests::point_permits().await,
            &ok_block,
            None,
            b"k".to_vec(),
        ));
        assert!(futures::poll!(&mut reader).is_pending());
        readers.push(reader);
    }
    {
        let mut go = release.0.lock();
        *go = true;
        let _ = release.1.notify_all();
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap().unwrap().as_ref(), b"coalesced");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let mut err_tasks = Vec::new();
    for _ in 0..4_usize {
        let backend = Arc::clone(&backend);
        err_tasks.push(tokio::spawn(async move {
            backend
                .storage_async(
                    crate::rpc::tests::point_permits().await,
                    &err_block,
                    None,
                    b"k".to_vec(),
                )
                .await
                .unwrap_err()
        }));
    }
    for task in err_tasks {
        let error = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .into_blockchain_error();
        assert!(format!("{error}").contains("State already discarded"));
    }

    let mut panic_tasks = Vec::new();
    for _ in 0..4_usize {
        let backend = Arc::clone(&backend);
        panic_tasks.push(tokio::spawn(async move {
            backend
                .storage_async(
                    crate::rpc::tests::point_permits().await,
                    &panic_block,
                    None,
                    b"k".to_vec(),
                )
                .await
        }));
    }
    for task in panic_tasks {
        let result = tokio::time::timeout(Duration::from_secs(2), task).await.unwrap().unwrap();
        let _ = result.unwrap_err();
    }
}

#[tokio::test]
async fn deferred_storage_reuses_absence_cached_during_admission() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let transport = scripted(move |request, _| {
        assert!(matches!(request, Request::StateGet(_)));
        let _ = seen.fetch_add(1, Ordering::SeqCst);
        Ok(unfinalized(None::<Vec<u8>>))
    });
    let snap = Snapshot::initial(&[0xAA; 32], 0);
    let block = H256(snap.best_hash);
    let backend = RemoteBackend::new(BoundaryClient::new(transport), make_reader(&snap));
    assert!(backend.try_cached_storage(&block, None, b"k").is_none());
    assert!(backend.storage_sync(&block, None, b"k").unwrap().is_none());
    let permits = crate::rpc::tests::point_permits().await;
    assert!(backend.storage_async(permits, &block, None, b"k".to_vec()).await.unwrap().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn state_code_keeps_frame_and_wire_errors_distinct() {
    let block = H256::repeat_byte(1);
    let transport = scripted(move |request, _| match request {
        Request::StateCode(params) if params.block == block => {
            Err(BoundaryError::Remote(WireError::StateDiscarded { hash: block }))
        }
        Request::StateCode(_) => Err(BoundaryError::Frame(FrameError::Malformed)),
        other => panic!("unexpected request: {other:?}"),
    });
    let backend = RemoteBackend::new(
        BoundaryClient::new(transport),
        make_reader(&Snapshot::initial(&[0xAA; 32], 0)),
    );
    assert!(matches!(
        backend.state_code_boundary(&block),
        Err(BoundaryError::Remote(WireError::StateDiscarded { hash })) if hash == block
    ));
    assert!(matches!(
        backend.state_code_boundary(&H256::zero()),
        Err(BoundaryError::Frame(FrameError::Malformed))
    ));
}

#[test]
fn storage_batch_uses_one_ipc_populates_cache_and_splits_on_limit() {
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&batch_calls);
    let block = H256::repeat_byte(0x44);
    let limit_block = H256::repeat_byte(0x55);

    let transport = scripted(move |request, _lane| match request {
        Request::StateGetBatch(params) => {
            let _ = seen.fetch_add(1, Ordering::SeqCst);
            if params.block == limit_block && params.keys.len() > 2 {
                return Err(BoundaryError::Remote(WireError::Limit));
            }
            let output: Vec<Option<Vec<u8>>> = params
                .keys
                .into_iter()
                .map(|mut key| {
                    key.push(0xFF);
                    Some(key)
                })
                .collect();
            Ok(unfinalized(output))
        }
        other => panic!("unexpected request: {other:?}"),
    });

    let mut snap = Snapshot::initial(&[0xAA; 32], 0);
    snap.best_hash = block.0;
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), make_reader(&snap)));

    // 100 cold keys resolve in ONE StateGetBatchRequest IPC.
    let keys: Vec<StorageKey> = (0..100_u8).map(|byte| StorageKey(vec![byte])).collect();
    let first = backend.storage_batch_sync(&block, None, &keys, &|| false).unwrap().unwrap();
    assert_eq!(first.len(), 100);
    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(first[7].as_deref(), Some(&[7_u8, 0xFF][..]));

    // Second batch for the same 100 keys hits cache with 0 IPCs, and still observes cancellation.
    let second = backend.storage_batch_sync(&block, None, &keys, &|| false).unwrap().unwrap();
    assert_eq!(second, first);
    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    assert!(backend.storage_batch_sync(&block, None, &keys, &|| true).unwrap().is_none());

    // Mixed hit + miss fetches ONLY the 2 cold keys in ONE IPC.
    let mut mixed = keys.clone();
    mixed.push(StorageKey(vec![200]));
    mixed.push(StorageKey(vec![201]));
    let third = backend.storage_batch_sync(&block, None, &mixed, &|| false).unwrap().unwrap();
    assert_eq!(third.len(), 102);
    assert_eq!(third[101].as_deref(), Some(&[201_u8, 0xFF][..]));
    assert_eq!(batch_calls.load(Ordering::SeqCst), 2);

    // WireError::Limit splits oversized chunks automatically until each sub-chunk fits.
    let order = [3_u8, 1, 3, 2, 1, 0];
    let split_keys = order.map(|byte| StorageKey(vec![byte]));
    let cancelled = backend
        .storage_batch_sync(&limit_block, None, &split_keys, &|| {
            batch_calls.load(Ordering::SeqCst) == 3
        })
        .unwrap();
    assert!(cancelled.is_none());
    let split =
        backend.storage_batch_sync(&limit_block, None, &split_keys, &|| false).unwrap().unwrap();
    assert_eq!(split.len(), 6);
    for (byte, value) in order.into_iter().zip(split) {
        assert_eq!(value.as_deref(), Some(&[byte, 0xFF][..]));
    }
}

/// A process budget that no test fills.
pub(crate) fn memory() -> Arc<Budget> {
    Arc::new(Budget::try_new(1 << 30).unwrap())
}

impl RemoteClient {
    pub(crate) fn point_client() -> Arc<Self> {
        Self::point_client_with_pool().0
    }

    pub(crate) fn point_client_with_pool() -> (Arc<Self>, Arc<RemotePool>) {
        Self::point_client_within(&memory())
    }

    /// A client whose process budget is `memory`.
    pub(crate) fn point_client_within(memory: &Arc<Budget>) -> (Arc<Self>, Arc<RemotePool>) {
        let transport = scripted(|request, _| match request {
            Request::Header(_) => {
                Ok(unfinalized(Some(build_header(H256::zero(), 0, H256::zero()))))
            }
            other => panic!("unexpected point request: {other:?}"),
        });
        let reader = make_reader(&Snapshot::initial(&[1; 32], 0));
        let boundary = BoundaryClient::new(transport);
        let backend = Arc::new(RemoteBackend::within(
            memory,
            boundary.clone(),
            Arc::clone(&reader),
            16 << 20,
            SeedableRandomState::fixed(),
        ));
        let executor =
            RemoteCallExecutor::try_new(Arc::clone(&backend), Arc::new(|_, _| panic!("unused")))
                .unwrap();
        let client = Arc::new(Self::new(backend, executor, Arc::clone(&reader)));
        (client, Arc::new(RemotePool::new(memory, boundary, reader)))
    }
}

#[test]
fn block_reads_short_circuits_on_missing_header() {
    let missing = H256::repeat_byte(0x99);
    let header_calls = Arc::new(AtomicUsize::new(0));
    let header_seen = Arc::clone(&header_calls);

    let transport = scripted(move |request, _lane| match request {
        Request::Header(params) if params.block == missing => {
            let _ = header_seen.fetch_add(1, Ordering::SeqCst);
            Ok(unfinalized(None::<Header>))
        }
        other => panic!("unexpected follow-up IPC after missing header: {other:?}"),
    });

    let snap = Snapshot::initial(&[0xAA; 32], 0);
    let reader = make_reader(&snap);
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), Arc::clone(&reader)));
    let executor =
        RemoteCallExecutor::try_new(Arc::clone(&backend), Arc::new(|_, _| panic!("unused")))
            .unwrap();
    let client = Arc::new(RemoteClient::new(backend, executor, reader));
    let reads = crate::rpc::BlockReads::new(client);
    assert!(reads.read(&missing).unwrap().is_none());
    assert_eq!(header_calls.load(Ordering::SeqCst), 1);
}

/// A caller refused unsafe methods gets what the change rows answer, and the SDK's refusal where
/// only a read of every block is left. No request reads two files' blocks.
#[tokio::test]
async fn an_open_storage_query_still_refuses_the_walk() {
    let files = shukuzo_store::chain::DEFAULT_BLOCKS_PER_FILE.get();
    let root = build_header(H256::zero(), files - 3, H256::zero());
    let first = build_header(root.hash(), files - 2, H256::zero());
    let middle = build_header(first.hash(), files - 1, H256::zero());
    let last = build_header(middle.hash(), files, H256::zero());
    let covered = StorageKey(vec![1]);
    let branch = vec![last.hash(), middle.hash(), first.hash()];
    let headers = [root, first.clone(), middle, last.clone()];
    let change = StorageWrite { number: files, block: last.hash(), value: Some(vec![0xCD]) };
    let transport = scripted(move |request, _| match request {
        Request::Header(params) => {
            Ok(unfinalized(headers.iter().find(|header| header.hash() == params.block).cloned()))
        }
        Request::Branch(_) => Ok(BranchReply { branch: branch.clone(), lowest: 0 }.encode()),
        Request::StateGet(_) => Ok(unfinalized(Some(vec![0xAB_u8]))),
        Request::StateGetBatch(params) => {
            Ok(unfinalized(params.keys.into_iter().map(Some).collect::<Vec<_>>()))
        }
        Request::StorageChanges(params) if params.key == covered.0 => {
            assert_eq!(params.first / files, params.last / files);
            let read = params.first..=params.last;
            let entries = if read.contains(&files) { vec![change.clone()] } else { Vec::new() };
            Ok(Some(StorageChangesReply { entries, has_more: false }).encode())
        }
        Request::StorageChanges(_) => Ok(None::<StorageChangesReply>.encode()),
        other => panic!("unexpected request: {other:?}"),
    });
    let reader = make_reader(&Snapshot::initial(&[0xAA; 32], 0));
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), Arc::clone(&reader)));
    let executor =
        RemoteCallExecutor::try_new(Arc::clone(&backend), Arc::new(|_, _| panic!("unused")))
            .unwrap();
    let client = Arc::new(RemoteClient::new(backend, executor, reader));
    let ask = async |open, deny, key: u8| {
        let storage = QueryStorage {
            client: Arc::clone(&client),
            hasher: SeedableRandomState::fixed(),
            open,
        };
        let mut module = answer::tests::serving(storage.entries());
        let _ = module.extensions_mut().insert(answer::tests::response(4096, &Id::Number(1)));
        let _ = module.extensions_mut().insert(deny);
        let request = json!({
            "jsonrpc": "2.0", "id": 1, "method": "state_queryStorage",
            "params": [[StorageKey(vec![key])], first.hash(), last.hash()],
        });
        let (answer, _) = module.raw_json_request(&request.to_string(), 1).await.unwrap();
        let answer = serde_json::from_str::<Value>(&answer).unwrap();
        answer.get("result").or_else(|| answer.get("error")).unwrap().clone()
    };
    let changes = json!([
        {"block": first.hash(), "changes": [["0x01", "0xab"]]},
        {"block": last.hash(), "changes": [["0x01", "0xcd"]]},
    ]);
    let refusal =
        ErrorObjectOwned::from(sc_rpc_api::state::Error::from(sc_rpc_api::UnsafeRpcError));
    let refusal = serde_json::to_value(refusal).unwrap();
    assert_eq!(ask(true, DenyUnsafe::Yes, 1).await, changes);
    assert_eq!(ask(true, DenyUnsafe::Yes, 2).await, refusal);
    assert_eq!(ask(false, DenyUnsafe::Yes, 1).await, refusal);
    assert_eq!(
        ask(true, DenyUnsafe::No, 2).await,
        json!([{"block": first.hash(), "changes": [["0x02", "0x02"]]}])
    );
}

const MAX_BATCH_BYTES: usize = 4096;

/// A batch asks the node for its entries at the same time and answers them in their order.
#[tokio::test]
async fn a_batch_reads_its_entries_together() {
    let arrived = Arc::new((Mutex::new(0_usize), parking_lot::Condvar::new()));
    let reads = Arc::clone(&arrived);
    let transport = Arc::new(FnTransport(move |request, _| {
        let Request::StateGet(params) = request else { panic!("unexpected request: {request:?}") };
        let mut count = reads.0.lock();
        *count += 1;
        let _ = reads.1.notify_all();
        let waited = reads.1.wait_while_for(&mut count, |count| *count < 3, wait::ANSWER);
        assert!(!waited.timed_out(), "a read waits for the answers before it");
        Ok((unfinalized(Some(params.key)), None))
    }));
    let reader = make_reader(&Snapshot::initial(&[0xAA; 32], 0));
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), Arc::clone(&reader)));
    let executor =
        RemoteCallExecutor::try_new(Arc::clone(&backend), Arc::new(|_, _| panic!("unused")))
            .unwrap();
    let client = Arc::new(RemoteClient::new(backend, executor, reader));
    let mut calls = crate::rpc::server::call::tests::calls(
        jsonrpsee::RpcModule::new(()),
        crate::rpc::point::entries(client),
        MAX_BATCH_BYTES,
    );
    calls.width = 3;
    calls.connection = crate::rpc::concurrency::Connection::new(
        Arc::new(crate::rpc::concurrency::Pool::new(3, None)),
        3,
    );
    let body = br#"[{"jsonrpc":"2.0","id":1,"method":"state_getStorage","params":["0x01"]},
        {"jsonrpc":"2.0","id":2,"method":"state_getStorage","params":["0x02"]},
        {"jsonrpc":"2.0","id":3,"method":"state_getStorage","params":["0x03"]},1]"#;
    let answer = calls.answer(Shape::Batch, body, None, None).await.unwrap().into_bytes();
    assert_eq!(
        serde_json::from_slice::<Value>(&answer).unwrap(),
        json!([
            {"jsonrpc": "2.0", "id": 1, "result": "0x01"},
            {"jsonrpc": "2.0", "id": 2, "result": "0x02"},
            {"jsonrpc": "2.0", "id": 3, "result": "0x03"},
            {"jsonrpc": "2.0", "id": null, "error": {"code": -32600, "message": "Invalid request"}},
        ])
    );
    drop(answer);
    assert_eq!(calls.answers.remaining(), calls.answers.limit());

    // Behind a read that is not back, cached values take no room before their turn.
    let get = |key: &str| json!({"jsonrpc": "2.0", "id": 1, "method": "state_getStorage", "params": [key]});
    let large = get(&format!("0x{}", "ab".repeat(MAX_BATCH_BYTES / 4)));
    let warm = calls.answer(Shape::Single, large.to_string().as_bytes(), None, None).await;
    assert!(warm.unwrap().into_bytes().len() > MAX_BATCH_BYTES / 2);
    let registry = Registry::new();
    let metrics = Metrics::try_new(&registry, ["state_getStorage"].into_iter()).unwrap();
    calls.metrics = Some(Arc::new(metrics));
    let body = json!([get("0x04"), large, large, large]).to_string();
    let mut answer = Box::pin(calls.answer(Shape::Batch, body.as_bytes(), None, None));
    let held = arrived.0.lock();
    assert!(answer.as_mut().now_or_never().is_none());
    drop(held);
    let used = calls.answers.limit() - calls.answers.remaining();
    assert_eq!(used, answer::SMALL_BYTES);
    // An answer too long ends the batch, and what it never reached was never a call.
    let answer = answer.await.unwrap().into_bytes();
    let answer: Value = serde_json::from_slice(&answer).unwrap();
    assert_eq!(
        answer["error"]["code"],
        ErrorObjectOwned::from(RpcError::ExceededBatch { maximum: MAX_BATCH_BYTES }).code()
    );
    let counted = |name| {
        let families = registry.gather();
        let family = families.iter().find(|family| family.get_name() == name).unwrap();
        family.get_metric().iter().map(|metric| metric.get_counter().get_value()).sum::<f64>()
    };
    assert_eq!(counted("substrate_rpc_calls_started"), 3.0);
    assert_eq!(counted("substrate_rpc_calls_finished"), 3.0);
}

#[tokio::test]
async fn storage_query_counts_the_json_it_answers() {
    let changes = [
        (0, StorageKey(vec![0xAB; 3]), Some(bytes::Bytes::from(vec![0xCD; 5]))),
        (0, StorageKey(Vec::new()), None),
        (1, StorageKey(vec![0xAB; 3]), Some(bytes::Bytes::new())),
    ];
    let record = |maximum, ext: &jsonrpsee::Extensions, owned| {
        let mut recorded =
            Changes::new(ResponseLimit::new(maximum, 0), answer::Allocation::held(ext, 0)?);
        for (number, key, value) in &changes {
            let value =
                if owned { Stored::Owned(value.clone()) } else { Stored::Held(value.clone()) };
            recorded.record(*number, &H256::from_low_u64_be(1), key, value)?;
        }
        recorded.settle(ext)?;
        let charged = recorded.room.bytes();
        Ok::<_, RpcError>((
            serde_json::to_string(&recorded.sets.values().collect::<Vec<_>>()).unwrap(),
            charged,
        ))
    };
    let mut generous = jsonrpsee::Extensions::new();
    let _ = generous.insert(answer::tests::response(1 << 20, &Id::Null));
    let (answer, owned_bytes) = record(usize::MAX, &generous, true).unwrap();
    let (held_answer, held_bytes) = record(usize::MAX, &generous, false).unwrap();
    assert_eq!(held_answer, answer);
    assert_eq!(owned_bytes - held_bytes, 5);
    assert_eq!(record(answer.len(), &generous, true).unwrap().0, answer);
    let refused = record(answer.len() - 1, &generous, true).unwrap_err();
    assert!(matches!(refused, RpcError::Exceeded { maximum } if maximum == answer.len() - 1));

    let root = Arc::new(Budget::try_new(answer::SMALL_BYTES + 256).unwrap());
    let connection = crate::rpc::concurrency::Connection::new(
        Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
        1,
    );
    let request = answer::Request::admitted(4096, 0, connection, &root).await.unwrap();
    let mut tight = jsonrpsee::Extensions::new();
    let _ = tight.insert(request.response(&Id::Null).unwrap());
    let mut big = Changes::of(&tight).unwrap();
    big.record(
        0,
        &H256::from_low_u64_be(1),
        &StorageKey(vec![0xAB; 4]),
        Stored::Owned(Some(bytes::Bytes::from(vec![0xCD; 1024]))),
    )
    .unwrap();
    assert!(matches!(big.settle(&tight), Err(RpcError::Busy)));
    drop((big, request, tight));
    assert_eq!(root.remaining(), root.limit());
}
