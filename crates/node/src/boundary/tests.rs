//! Round-trip, streaming, admission, descriptor-passing, lane isolation, and policy tests for the boundary layer.

use core::num::NonZero;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::io::{Read as _, Write as _};
use std::os::fd::AsFd as _;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::thread;

use parity_scale_codec::{Encode as _, Output as _};
use parking_lot::Mutex;
use sc_consensus::{ImportResult, ImportedAux};
use sc_consensus_manual_seal::CreatedBlock;
use sc_rpc::system::{NodeRole, PeerInfo, SyncState};
use sc_transaction_pool_api::TransactionStatus;
use sc_transaction_pool_api::error::IntoPoolError as _;
use shukuzo_core::block::Header;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::ethereum::{Lookup, Scope, Target};
use shukuzo_store::frame::{self, FrameError, Frames};
use shukuzo_store::runtime::RecordedVersion;
use sp_consensus::BlockOrigin;
use sp_consensus_babe::AuthorityId;
use sp_core::H256;
use sp_runtime::Digest;
use sp_runtime::generic::BlockId;
use sp_runtime::transaction_validity::{InvalidTransaction, TransactionSource, UnknownTransaction};
use sp_version::RuntimeVersion;
use subtensor_pq_consensus::ConsensusSchemeId;

use crate::boundary::wire::{
    AuxGetRequest, BabeClaim, BabeEpochAuthorshipRequest, BlockChangesCursor, BlockChangesReply,
    BlockChangesRequest, BlockHashesRequest, BlockImportRecord, BlockNumbersRequest,
    BodyRawRequest, ChainEventKind, ChainEventRecord, ChainEventsReply, ChainEventsRequest,
    DescriptorOperation as _, EthLookupRequest, FlightEnding, FlightExecReply, FlightExecRequest,
    FlightExit, HaveStateRequest, HeaderRequest, InvalidityKind, JustificationsRequest,
    KeystoreHasKeysRequest, KeystoreRawKeysRequest, ManualSealCreateBlockRequest, ManualSealError,
    ManualSealFinalizeBlockRequest, MetricsGatherRequest, NodeStatusRequest, Operation as _,
    PeerRecord, PoolReadyReply, PoolReadyRequest, PoolRemoveRequest, PoolSnapshotReply,
    PoolSnapshotRequest, PoolStatusesReply, PoolStatusesRequest, PoolSubmitReply,
    PoolSubmitRequest, PooledTransaction, PqGenerateKeysRequest, ReadyPromotion, Request,
    StateAvailability, StateCodeReply, StateCodeRequest, StateFormRequest, StateGetRequest,
    StateHashRequest, StateNodeRequest, StatePageReply, StatePageRequest, StorageChangesReply,
    StorageChangesRequest, SystemAddReservedPeerRequest, SystemLocalPeerIdRequest,
    SystemNetworkStateRequest, SystemPeersRequest, SystemSyncStateReply, TransitionKeysReply,
    TransitionKeysRequest, TreeLinksRequest, TxStatus, TxStatusOutcome, TxStatusRecord,
    WireBabeError, WireBlockOrigin, WireBlockchainError, WireCreatedBlock, WireError,
    WireImportResult, WireImportedAux, WireNodeRole, WirePoolError, WireRefusal,
    WireTransactionSource,
};
use crate::boundary::{
    self, BoundaryClient, BoundaryError, BoundaryPool, CallLane, LaneCounts, OnFatal, UnsafeGate,
};

fn sample_header(number: u32) -> Header {
    Header {
        parent_hash: H256::repeat_byte(0x11),
        number,
        state_root: H256::repeat_byte(0x22),
        extrinsics_root: H256::repeat_byte(0x33),
        digest: Digest::default(),
    }
}

fn sample_version() -> RecordedVersion {
    RecordedVersion(RuntimeVersion {
        spec_name: "node-subtensor".into(),
        impl_name: "node-subtensor".into(),
        authoring_version: 1,
        spec_version: 200,
        impl_version: 1,
        apis: Vec::new().into(),
        transaction_version: 1,
        system_version: 1,
    })
}

fn sample_pooled(hash: H256) -> PooledTransaction {
    PooledTransaction {
        hash,
        extrinsic: vec![1, 2],
        priority: 5,
        longevity: 64,
        requires: Vec::new(),
        provides: vec![vec![1]],
        propagate: true,
        source: WireTransactionSource::External,
    }
}

fn call_charge() -> Charge {
    Arc::new(Budget::try_new(boundary::CALL_BYTES).unwrap()).charge(0).unwrap()
}

fn noop_fatal() -> OnFatal {
    Arc::new(|_error| {})
}

fn make_pairs(count: usize) -> (Vec<UnixStream>, Vec<UnixStream>) {
    let mut clients = Vec::with_capacity(count);
    let mut servers = Vec::with_capacity(count);
    for _ in 0..count {
        let (client, server) = UnixStream::pair().unwrap();
        clients.push(client);
        servers.push(server);
    }
    (clients, servers)
}

fn make_pool_pairs(
    counts: LaneCounts,
) -> (BoundaryClient, Vec<UnixStream>, Vec<UnixStream>, Vec<UnixStream>) {
    let (fast_clients, fast_servers) = make_pairs(counts.fast.get());
    let (control_clients, control_servers) = make_pairs(counts.control.get());
    let (flight_clients, flight_servers) = make_pairs(counts.flight);
    let pool =
        BoundaryPool::try_new(fast_clients, control_clients, flight_clients, noop_fatal()).unwrap();
    (BoundaryClient::new(Arc::new(pool)), fast_servers, control_servers, flight_servers)
}

fn serve_lane<F>(servers: Vec<UnixStream>, handle: F) -> Vec<thread::JoinHandle<()>>
where
    F: FnMut(Request, &mut Frames<UnixStream>) + Send + 'static,
{
    let shared = Arc::new(Mutex::new(handle));
    servers
        .into_iter()
        .map(|stream| {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                let socket = Arc::new(stream);
                let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
                // Bound: exits when the client drops its boundary pool sockets.
                loop {
                    let mut charge = call_charge();
                    let Ok(Some(request)) = boundary::read_request(&socket, &mut charge) else {
                        break;
                    };
                    (shared.lock())(request, &mut frames);
                }
            })
        })
        .collect()
}

#[test]
fn lane_counts_scale_with_cpus_and_worker_limits() {
    let one = LaneCounts::from_cpus(NonZero::new(1).unwrap(), 2);
    assert_eq!((one.fast.get(), one.control.get(), one.flight), (1, 2, 2));
    assert_eq!(one.total(), 5);

    let sixteen = LaneCounts::from_cpus(NonZero::new(16).unwrap(), 8);
    assert_eq!((sixteen.fast.get(), sixteen.control.get(), sixteen.flight), (16, 8, 8));

    let sql_off = shukuzo_workers::pool::Limits {
        query_memory: 0,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: boundary::CALL_BYTES,
        cpus: NonZero::new(16).unwrap(),
        pre_fork: 0,
    };
    let no_flight = LaneCounts::try_from_limits(&sql_off).unwrap();
    assert_eq!((no_flight.fast.get(), no_flight.control.get(), no_flight.flight), (16, 8, 0));

    let sub_slot = shukuzo_workers::pool::Limits {
        query_memory: 1 << 20,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: boundary::CALL_BYTES,
        cpus: NonZero::new(16).unwrap(),
        pre_fork: 0,
    };
    assert_eq!(LaneCounts::try_from_limits(&sub_slot).unwrap().flight, 1);

    let tight_limits = shukuzo_workers::pool::Limits {
        query_memory: 512 << 20,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: boundary::CALL_BYTES,
        cpus: NonZero::new(16).unwrap(),
        pre_fork: 0,
    };
    let bounded = LaneCounts::try_from_limits(&tight_limits).unwrap();
    assert_eq!(bounded.fast.get(), 16);
    assert_eq!(bounded.control.get(), 8);
    assert_eq!(bounded.flight, tight_limits.max_workers().unwrap());

    // Zero Flight sockets are valid when SQL is off; open_flight fails with Unsupported.
    let (client, _fast, _control, _flight) = make_pool_pairs(no_flight);
    let failure = client.open_flight(&FlightExecRequest { head: None }).unwrap_err();
    assert!(matches!(failure, BoundaryError::Unsupported));

    // Empty fast or control lane is rejected by construction.
    assert!(matches!(
        BoundaryPool::try_new(Vec::new(), Vec::new(), Vec::new(), noop_fatal()),
        Err(BoundaryError::Frame(FrameError::Closed))
    ));
}

#[test]
fn typed_operations_route_to_fast_and_control_lanes_and_round_trip() {
    let counts = LaneCounts::from_cpus(NonZero::new(2).unwrap(), 1);
    let (client, fast_servers, control_servers, _flight_servers) = make_pool_pairs(counts);
    let hash: H256 = H256::repeat_byte(0xAA);
    let header = sample_header(7);
    let pooled = sample_pooled(hash);

    let fast_count = Arc::new(Mutex::new(0_usize));
    let fast_counter = Arc::clone(&fast_count);
    let fast_pooled = pooled.clone();
    let fast_threads = serve_lane(fast_servers, move |request, frames| {
        *fast_counter.lock() += 1;
        match &request {
            Request::StateCode(op) => boundary::reply_op(
                op,
                frames,
                Ok(&StateCodeReply {
                    root: hash,
                    code_hash: [0x55; 32],
                    version: sample_version(),
                }),
            )
            .unwrap(),
            Request::StateGet(op) => {
                boundary::reply_op(op, frames, Ok(&Some(vec![1, 2, 3]))).unwrap();
            }
            Request::StateHash(op) => {
                boundary::reply_op(op, frames, Ok(&Some(hash))).unwrap();
            }
            Request::StatePage(op) => boundary::reply_op(
                op,
                frames,
                Ok(&StatePageReply { entries: vec![(vec![1], Some(vec![2]))], has_more: true }),
            )
            .unwrap(),
            Request::StateNode(op) => {
                boundary::reply_op(op, frames, Ok(&Some(vec![9]))).unwrap();
            }
            Request::HaveState(op) => {
                boundary::reply_op(op, frames, Ok(&StateAvailability::Available(hash))).unwrap();
            }
            Request::BlockChanges(op) => boundary::reply_op(
                op,
                frames,
                Ok(&BlockChangesReply {
                    top: vec![(vec![1], Some(vec![2]))],
                    children: vec![(vec![3], vec![(vec![4], None)])],
                    next: Some(BlockChangesCursor::Top(vec![1])),
                }),
            )
            .unwrap(),
            Request::ChainEvents(op) => boundary::reply_op(
                op,
                frames,
                Ok(&ChainEventsReply {
                    seq: 4,
                    earliest_seq: 1,
                    entries: vec![
                        ChainEventRecord {
                            seq: 3,
                            event: ChainEventKind::Imported(BlockImportRecord {
                                hash,
                                parent: H256::repeat_byte(0x11),
                                number: 7,
                                origin: WireBlockOrigin::NetworkBroadcast,
                                is_new_best: false,
                                is_major_syncing: false,
                            }),
                        },
                        ChainEventRecord {
                            seq: 4,
                            event: ChainEventKind::Finalized {
                                hash,
                                number: 7,
                                stale_heads: vec![H256::repeat_byte(0xBB)],
                            },
                        },
                    ],
                    has_more: false,
                }),
            )
            .unwrap(),
            Request::StorageChanges(op) => boundary::reply_op(
                op,
                frames,
                Ok(&Some(StorageChangesReply {
                    entries: vec![(7, Some(vec![5]))],
                    has_more: false,
                })),
            )
            .unwrap(),
            Request::TransitionKeys(op) => boundary::reply_op(
                op,
                frames,
                Ok(&Some(TransitionKeysReply { keys: vec![vec![8]], has_more: false })),
            )
            .unwrap(),
            Request::Header(op) => {
                boundary::reply_op(op, frames, Ok(&Some(sample_header(7)))).unwrap();
            }
            Request::BlockNumbers(op) => {
                boundary::reply_op(op, frames, Ok(&vec![Some(7)])).unwrap();
            }
            Request::BlockHashes(op) => {
                boundary::reply_op(op, frames, Ok(&vec![Some(hash)])).unwrap();
            }
            Request::BodyRaw(op) => {
                boundary::reply_op(op, frames, Ok(&Some(vec![vec![6]]))).unwrap();
            }
            Request::Justifications(op) => {
                boundary::reply_op(op, frames, Ok(&None)).unwrap();
            }
            Request::TreeLinks(op) => {
                boundary::reply_op(op, frames, Ok(&vec![hash])).unwrap();
            }
            Request::AuxGet(op) => {
                boundary::reply_op(op, frames, Ok(&Some(vec![0x7F]))).unwrap();
            }
            Request::EthLookup(op) => boundary::reply_op(
                op,
                frames,
                Ok(&Lookup::Found { native: hash, position: Some(2) }),
            )
            .unwrap(),
            Request::PoolStatuses(op) => boundary::reply_op(
                op,
                frames,
                Ok(&PoolStatusesReply {
                    records: vec![TxStatusRecord {
                        hash,
                        outcome: TxStatusOutcome::Entries {
                            start_index: 0,
                            statuses: vec![TxStatus::Ready],
                        },
                    }],
                    has_more: false,
                }),
            )
            .unwrap(),
            Request::PoolReady(op) => boundary::reply_op(
                op,
                frames,
                Ok(&PoolReadyReply {
                    seq: 12,
                    earliest_seq: 4,
                    entries: vec![ReadyPromotion { hash, at: hash, extrinsic: vec![1, 2] }],
                    has_more: false,
                }),
            )
            .unwrap(),
            Request::PoolSnapshot(op) => boundary::reply_op(
                op,
                frames,
                Ok(&PoolSnapshotReply {
                    ready_revision: 12,
                    at: Some(hash),
                    ready: vec![fast_pooled.clone()],
                    future: Vec::new(),
                }),
            )
            .unwrap(),
            Request::NodeStatus(op) => {
                boundary::reply_op(op, frames, Ok(&b"{}".to_vec())).unwrap();
            }
            Request::MetricsGather(op) => {
                boundary::reply_op(op, frames, Ok(&b"metric 1\n".to_vec())).unwrap();
            }
            other => panic!("unexpected op on fast lane: {other:?}"),
        }
    });

    let control_count = Arc::new(Mutex::new(0_usize));
    let control_counter = Arc::clone(&control_count);
    let control_pooled = pooled.clone();
    let control_threads = serve_lane(control_servers, move |request, frames| {
        *control_counter.lock() += 1;
        match &request {
            Request::PoolSubmit(op) => {
                assert!(op.watch);
                boundary::reply_op(op, frames, Ok(&PoolSubmitReply { hash, start_index: 0 }))
                    .unwrap();
            }
            Request::PoolRemove(op) => {
                assert_eq!(op.reports, vec![(hash, InvalidityKind::Permanent)]);
                boundary::reply_op(op, frames, Ok(&vec![control_pooled.clone()])).unwrap();
            }
            Request::SystemLocalPeerId(op) => {
                boundary::reply_op(op, frames, Ok(&String::from("12D3"))).unwrap();
            }
            Request::KeystoreHasKeys(op) => {
                boundary::reply_op(op, frames, Ok(&true)).unwrap();
            }
            Request::PqGenerateKeys(op) => {
                assert_eq!(op.scheme, ConsensusSchemeId::MlDsa65);
                boundary::reply_op(op, frames, Ok(&vec![0xAB; 32])).unwrap();
            }
            Request::BabeEpochAuthorship(op) => boundary::reply_op(
                op,
                frames,
                Ok(&vec![(
                    AuthorityId::from(sp_core::sr25519::Public::from_raw([0xCD; 32])),
                    BabeClaim { primary: vec![1], secondary: vec![2], secondary_vrf: vec![3] },
                )]),
            )
            .unwrap(),
            Request::ManualSealCreateBlock(op) => {
                boundary::reply_op(
                    op,
                    frames,
                    Ok(&WireCreatedBlock {
                        hash,
                        aux: WireImportedAux::from(ImportedAux {
                            is_new_best: true,
                            ..ImportedAux::default()
                        }),
                        proof_size: 0,
                    }),
                )
                .unwrap();
            }
            Request::ManualSealFinalizeBlock(op) => {
                boundary::reply_op(op, frames, Ok(&())).unwrap();
            }
            other => panic!("unexpected op on control lane: {other:?}"),
        }
    });

    // Fast lane operations.
    assert_eq!(
        client.call(StateCodeRequest { block: BlockId::Hash(hash) }).unwrap().code_hash,
        [0x55; 32]
    );
    assert_eq!(
        client.call(StateGetRequest { block: hash, child: None, key: vec![1] }).unwrap(),
        Some(vec![1, 2, 3])
    );
    assert_eq!(
        client.call(StateHashRequest { block: hash, child: None, key: vec![1] }).unwrap(),
        Some(hash)
    );
    assert!(
        client
            .call(StatePageRequest {
                block: hash,
                child: None,
                prefix: Vec::new(),
                start: None,
                start_exclusive: false,
                values: true,
                max_bytes: 1024,
                max_entries: Some(10),
            })
            .unwrap()
            .has_more
    );
    assert_eq!(
        client
            .call(StateNodeRequest { block: hash, node_hash: hash, prefix: (Vec::new(), None) })
            .unwrap(),
        Some(vec![9])
    );
    assert_eq!(
        client.call(HaveStateRequest { block: hash }).unwrap(),
        StateAvailability::Available(hash)
    );
    assert!(client.call(BlockChangesRequest { block: hash, cursor: None }).unwrap().next.is_some());
    let events = client.call(ChainEventsRequest { since_chain_seq: 2 }).unwrap();
    assert_eq!(events.entries.len(), 2);
    assert!(matches!(
        &events.entries[1].event,
        ChainEventKind::Finalized { stale_heads, .. } if stale_heads == &[H256::repeat_byte(0xBB)]
    ));
    assert_eq!(
        client
            .call(StorageChangesRequest {
                child: None,
                key: vec![1],
                after_number: 5,
                to: hash,
                cursor: None,
            })
            .unwrap()
            .unwrap()
            .entries
            .len(),
        1
    );
    assert!(
        client
            .call(TransitionKeysRequest {
                from: hash,
                to: hash,
                ancestor: 5,
                child: None,
                prefix: vec![1],
                cursor: None,
            })
            .unwrap()
            .is_some()
    );
    assert_eq!(client.call(HeaderRequest { block: BlockId::Hash(hash) }).unwrap(), Some(header));
    assert_eq!(client.call(BlockNumbersRequest { hashes: vec![hash] }).unwrap(), vec![Some(7)]);
    assert_eq!(client.call(BlockHashesRequest { numbers: vec![7] }).unwrap(), vec![Some(hash)]);
    assert_eq!(client.call(BodyRawRequest { block: hash }).unwrap(), Some(vec![vec![6]]));
    assert_eq!(client.call(JustificationsRequest { block: hash }).unwrap(), None);
    assert_eq!(client.call(TreeLinksRequest { parent: None }).unwrap(), vec![hash]);
    assert_eq!(client.call(AuxGetRequest { key: vec![1] }).unwrap(), Some(vec![0x7F]));
    assert_eq!(
        client
            .call(EthLookupRequest { target: Target::Transaction, hash, scope: Scope::Canonical })
            .unwrap(),
        Lookup::Found { native: hash, position: Some(2) }
    );
    let statuses = client.call(PoolStatusesRequest { watches: vec![(hash, 0)] }).unwrap();
    assert_eq!(statuses.records.len(), 1);
    let ready = client.call(PoolReadyRequest { since_seq: 9 }).unwrap();
    assert_eq!(ready.entries.len(), 1);
    let snap = client.call(PoolSnapshotRequest).unwrap();
    assert_eq!((snap.ready_revision, snap.at), (12, Some(hash)));
    assert_eq!(client.call(NodeStatusRequest).unwrap(), b"{}");
    assert_eq!(client.call(MetricsGatherRequest).unwrap(), b"metric 1\n");

    // Control lane assignments and calls.
    const {
        assert!(matches!(StateCodeRequest::LANE, CallLane::Fast));
        assert!(matches!(PoolSnapshotRequest::LANE, CallLane::Fast));
        assert!(matches!(StateFormRequest::LANE, CallLane::Control));
        assert!(matches!(PoolSubmitRequest::LANE, CallLane::Control));
        assert!(matches!(PoolRemoveRequest::LANE, CallLane::Control));
        assert!(matches!(SystemLocalPeerIdRequest::LANE, CallLane::Control));
        assert!(matches!(KeystoreHasKeysRequest::LANE, CallLane::Control));
        assert!(matches!(PqGenerateKeysRequest::LANE, CallLane::Control));
        assert!(matches!(BabeEpochAuthorshipRequest::LANE, CallLane::Control));
        assert!(matches!(ManualSealCreateBlockRequest::LANE, CallLane::Control));
        assert!(matches!(ManualSealFinalizeBlockRequest::LANE, CallLane::Control));
        assert!(frame::FRAME_BYTES == boundary::FRAME_BYTES);
    }
    assert_eq!(
        client
            .call(PoolSubmitRequest {
                at: hash,
                source: WireTransactionSource::External,
                extrinsic: vec![1],
                watch: true,
            })
            .unwrap(),
        PoolSubmitReply { hash, start_index: 0 }
    );
    assert_eq!(
        client
            .call(PoolRemoveRequest { at: None, reports: vec![(hash, InvalidityKind::Permanent)] })
            .unwrap(),
        vec![pooled]
    );
    assert_eq!(client.call(SystemLocalPeerIdRequest).unwrap(), "12D3");
    assert!(client.call(KeystoreHasKeysRequest { keys: vec![(vec![1; 32], *b"babe")] }).unwrap());
    assert_eq!(
        client
            .call(PqGenerateKeysRequest {
                suri: None,
                scheme: ConsensusSchemeId::MlDsa65,
                account: [1; 32],
            })
            .unwrap()
            .len(),
        32
    );
    assert_eq!(
        client.call(BabeEpochAuthorshipRequest { best: hash, epoch_start: 10 }).unwrap().len(),
        1
    );
    assert_eq!(
        client
            .call(ManualSealCreateBlockRequest {
                create_empty: true,
                finalize: false,
                parent_hash: None,
            })
            .unwrap()
            .hash,
        hash
    );
    client.call(ManualSealFinalizeBlockRequest { hash, justification: None }).unwrap();

    drop(client);
    for handle in fast_threads.into_iter().chain(control_threads) {
        handle.join().unwrap();
    }
    assert_eq!(*fast_count.lock(), 23);
    assert_eq!(*control_count.lock(), 8);
}

#[test]
fn streaming_frames_and_midstream_error_supersede_partial_output() {
    let counts = LaneCounts::from_cpus(NonZero::new(1).unwrap(), 0);
    let (client, fast_servers, _control_servers, _flight_servers) = make_pool_pairs(counts);
    let big = vec![0x5A_u8; boundary::FRAME_BYTES * 2 + 123];
    let expected = big.clone();
    let call_index = Arc::new(Mutex::new(0_usize));
    let call_counter = Arc::clone(&call_index);

    let fast_threads = serve_lane(fast_servers, move |_request, frames| {
        let mut step = call_counter.lock();
        *step += 1;
        if *step == 1 {
            big.encode_to(frames);
            frames.finish_streamed::<WireError>(Ok(())).unwrap();
        } else {
            frames.write(&vec![0xEE_u8; boundary::FRAME_BYTES + 16]);
            frames.finish_streamed(Err(&WireError::Limit)).unwrap();
        }
    });

    let got = client.call(MetricsGatherRequest).unwrap();
    assert_eq!(got, expected);

    let failure = client.call(MetricsGatherRequest).unwrap_err();
    assert!(matches!(failure, BoundaryError::Remote(WireError::Limit)));

    // Socket stayed synchronized after a clean ERROR|LAST frame, so another call succeeds.
    let again = client.call(MetricsGatherRequest).unwrap_err();
    assert!(matches!(again, BoundaryError::Remote(WireError::Limit)));

    drop(client);
    for handle in fast_threads {
        handle.join().unwrap();
    }
}

#[test]
fn oversized_request_preserves_lane_and_frame_error_triggers_fatal_closure() {
    let (fast_clients, fast_servers) = make_pairs(1);
    let (control_clients, _control_servers) = make_pairs(1);
    let fatal_calls = Arc::new(AtomicUsize::new(0));
    let fatal_counter = Arc::clone(&fatal_calls);
    let pool = BoundaryPool::try_new(
        fast_clients,
        control_clients,
        Vec::new(),
        Arc::new(move |_error| {
            let _ = fatal_counter.fetch_add(1, Ordering::SeqCst);
        }),
    )
    .unwrap();
    let client = BoundaryClient::new(Arc::new(pool));

    let mut server = fast_servers.into_iter().next().unwrap();
    let server_thread = thread::spawn(move || {
        let socket = Arc::new(server.try_clone().unwrap());
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
        // First call succeeds cleanly (proving the earlier Oversized rejection never touched the wire).
        let mut charge = call_charge();
        if let Ok(Some(Request::NodeStatus(op))) = boundary::read_request(&socket, &mut charge) {
            boundary::reply_op(&op, &mut frames, Ok(&b"ok".to_vec())).unwrap();
        }
        // Second call writes a malformed frame header to trigger fatal transport closure.
        let mut charge = call_charge();
        if boundary::read_request(&socket, &mut charge).ok().flatten().is_some() {
            let invalid_header: u32 = (1 << 31) | 0x00FF_FFFF;
            let _ = server.write_all(&invalid_header.to_le_bytes());
        }
    });

    // Request larger than MAX_REQUEST_BYTES is rejected before checkout without tripping fatal.
    let oversized_key = vec![0xAA_u8; boundary::MAX_REQUEST_BYTES];
    let oversized = client.call(AuxGetRequest { key: oversized_key }).unwrap_err();
    assert!(matches!(oversized, BoundaryError::Frame(FrameError::Oversized)));
    assert_eq!(fatal_calls.load(Ordering::SeqCst), 0);

    // Healthy wire still serves calls after Oversized rejection.
    assert_eq!(client.call(NodeStatusRequest).unwrap(), b"ok");
    assert_eq!(fatal_calls.load(Ordering::SeqCst), 0);

    // Malformed frame triggers fatal hook and permanently closes the lane.
    let failure = client.call(NodeStatusRequest).unwrap_err();
    assert!(matches!(failure, BoundaryError::Frame(FrameError::Malformed)));
    assert_eq!(fatal_calls.load(Ordering::SeqCst), 1);

    let after = client.call(NodeStatusRequest).unwrap_err();
    assert!(matches!(after, BoundaryError::Frame(FrameError::Closed)));

    server_thread.join().unwrap();
}

#[test]
fn lane_release_hands_off_fifo_without_barging() {
    let (fast_clients, fast_servers) = make_pairs(1);
    let (control_clients, _control_servers) = make_pairs(1);
    let pool = Arc::new(
        BoundaryPool::try_new(fast_clients, control_clients, Vec::new(), noop_fatal()).unwrap(),
    );
    let cloned_pool = Arc::clone(&pool);
    let client = BoundaryClient::new(cloned_pool);

    let gate = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let gate_server = Arc::clone(&gate);
    let order = Arc::new(Mutex::new(Vec::new()));
    let order_server = Arc::clone(&order);
    let first_entered = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let first_entered_server = Arc::clone(&first_entered);

    let server_threads = serve_lane(fast_servers, move |request, frames| {
        let Request::AuxGet(op) = &request else { panic!("expected AuxGet") };
        let tag = op.key[0];
        order_server.lock().push(tag);
        if tag == 1 {
            {
                let mut entered = first_entered_server.0.lock();
                *entered = true;
                let _ = first_entered_server.1.notify_all();
            }
            let mut open = gate_server.0.lock();
            while !*open {
                gate_server.1.wait(&mut open);
            }
        }
        boundary::reply_op(op, frames, Ok(&Some(vec![tag]))).unwrap();
    });

    // Holder acquires the sole Fast socket and then tries to barge immediately upon release.
    let holder_client = client.clone();
    let holder = thread::spawn(move || {
        assert_eq!(holder_client.call(AuxGetRequest { key: vec![1] }).unwrap(), Some(vec![1]));
        assert_eq!(holder_client.call(AuxGetRequest { key: vec![9] }).unwrap(), Some(vec![9]));
    });

    {
        let mut entered = first_entered.0.lock();
        while !*entered {
            first_entered.1.wait(&mut entered);
        }
    }

    // Queue waiter 2 before releasing holder 1; FIFO handoff guarantees waiter 2 runs before holder's re-acquisition (9).
    let waiter_client = client.clone();
    let waiter = thread::spawn(move || {
        assert_eq!(waiter_client.call(AuxGetRequest { key: vec![2] }).unwrap(), Some(vec![2]));
    });
    // Bound: exits as soon as waiter 2 enters the Fast lane FIFO wait queue.
    while pool.fast.slots.lock().waiters.is_empty() {
        thread::yield_now();
    }

    {
        let mut open = gate.0.lock();
        *open = true;
        let _ = gate.1.notify_all();
    }

    holder.join().unwrap();
    waiter.join().unwrap();
    drop(client);
    drop(pool);
    for handle in server_threads {
        handle.join().unwrap();
    }

    assert_eq!(*order.lock(), vec![1, 2, 9]);
}

#[test]
fn read_request_charges_decode_allocations_before_completion() {
    let (mut client_socket, server_socket) = UnixStream::pair().unwrap();
    let request = Request::KeystoreHasKeys(KeystoreHasKeysRequest {
        keys: vec![(Vec::new(), *b"babe"); 2048],
    });
    let payload = request.encode();
    let payload_len = payload.len();
    let len = u32::try_from(payload_len).unwrap();

    let writer = thread::spawn(move || {
        client_socket.write_all(&len.to_le_bytes()).unwrap();
        client_socket.write_all(&payload).unwrap();
    });

    // Budget holds the raw wire frame (~10 KiB) but refuses the ~64 KiB decoded Vec<(Vec<u8>, [u8; 4])>.
    let mut tight = Arc::new(Budget::try_new(payload_len + 2048).unwrap()).charge(0).unwrap();
    let result = boundary::read_request(&server_socket, &mut tight);
    assert!(matches!(result, Err(FrameError::Limit)));
    writer.join().unwrap();
}

#[test]
fn state_form_descriptor_and_flight_lease_finish_and_cancel() {
    let counts = LaneCounts::from_cpus(NonZero::new(1).unwrap(), 1);
    let (client, _fast_servers, control_servers, flight_servers) = make_pool_pairs(counts);

    // StateForm on Control lane: first call returns FormPending (no FD); second returns Ok + FD.
    let form_attempt = Arc::new(AtomicUsize::new(0));
    let form_counter = Arc::clone(&form_attempt);
    let control_threads = serve_lane(control_servers, move |request, frames| {
        let Request::StateForm(state_form) = &request else {
            panic!("expected StateForm request");
        };
        if form_counter.fetch_add(1, Ordering::SeqCst) == 0 {
            boundary::reply_op_with_fd(state_form, frames, Err(&WireError::FormPending)).unwrap();
        } else {
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(b"compiled-form").unwrap();
            boundary::reply_op_with_fd(state_form, frames, Ok((&(), file.as_fd()))).unwrap();
        }
    });

    // FlightExec on Flight lane: EmptyPublication, cancel-before-Reply-1, finish, non-blocking drop + reuse.
    let (mut worker_peer, worker_end) = UnixStream::pair().unwrap();
    let (worker_peer_drop, worker_end_drop) = UnixStream::pair().unwrap();
    let flight_socket = flight_servers.into_iter().next().unwrap();
    let cancel_observed = Arc::new(AtomicUsize::new(0));
    let cancel_flag = Arc::clone(&cancel_observed);
    let flight_thread = thread::spawn(move || {
        let socket = Arc::new(flight_socket);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
        // Call 1: EmptyPublication -> no FD, socket stays open for reuse.
        let mut charge = call_charge();
        let Some(Request::FlightExec(first)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected first FlightExec");
        };
        assert!(first.head.is_none());
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();

        // Call 2: Cancel queued statement BEFORE Reply 1 -> server reads FLIGHT_CANCEL_PREFIX and replies FlightCancelled.
        let mut charge = call_charge();
        let Some(Request::FlightExec(queued)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected queued FlightExec");
        };
        assert_eq!(queued.head, Some(BlockId::Number(9)));
        let mut cancel_bytes = [0_u8; 4];
        (&*socket).read_exact(&mut cancel_bytes).unwrap();
        assert_eq!(cancel_bytes, boundary::FLIGHT_CANCEL_PREFIX);
        let _ = cancel_flag.fetch_add(1, Ordering::SeqCst);
        boundary::reply_flight_open(&mut frames, Err(&WireError::FlightCancelled)).unwrap();

        // Call 3: Active lease -> Reply 1 attaches worker FD, Reply 2 delivers Preempted ending.
        let mut charge = call_charge();
        let Some(Request::FlightExec(second)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected second FlightExec");
        };
        assert_eq!(second.head, Some(BlockId::Number(10)));
        boundary::reply_flight_open(
            &mut frames,
            Ok((&FlightExecReply { head: (10, H256::repeat_byte(0x99)) }, worker_end.as_fd())),
        )
        .unwrap();
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding {
                exit: FlightExit::Preempted,
                refusal: Some(WireRefusal {
                    asked_bytes: 64 << 20,
                    limit_bytes: 128 << 20,
                    free_bytes: 16 << 20,
                    query_memory: 1 << 30,
                }),
            },
        )
        .unwrap();

        // Call 4: Client drops FlightLease without calling finish() -> non-blocking drop writes
        // FLIGHT_CANCEL_PREFIX, server sends Reply 2, and Call 5 drains Reply 2 cleanly before reuse.
        let mut charge = call_charge();
        let Some(Request::FlightExec(_third)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected third FlightExec");
        };
        boundary::reply_flight_open(
            &mut frames,
            Ok((&FlightExecReply { head: (11, H256::repeat_byte(0xAA)) }, worker_end_drop.as_fd())),
        )
        .unwrap();
        let mut drop_cancel = [0_u8; 4];
        (&*socket).read_exact(&mut drop_cancel).unwrap();
        assert_eq!(drop_cancel, boundary::FLIGHT_CANCEL_PREFIX);
        let _ = cancel_flag.fetch_add(1, Ordering::SeqCst);
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Stopped, refusal: None },
        )
        .unwrap();
        drop(worker_peer_drop);

        // Call 5: Reuses the exact same socket after non-blocking drop drained Reply 2.
        let mut charge = call_charge();
        let Some(Request::FlightExec(fifth)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected fifth FlightExec after drain");
        };
        assert!(fifth.head.is_none());
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();
    });

    // StateForm FormPending -> then Ok + FD.
    let pending = client.call_with_fd(StateFormRequest { code_hash: [0x55; 32] }).unwrap_err();
    assert!(matches!(pending, BoundaryError::Remote(WireError::FormPending)));
    let ((), descriptor) = client.call_with_fd(StateFormRequest { code_hash: [0x55; 32] }).unwrap();
    let mut received = std::fs::File::from(descriptor);
    let mut text = Vec::new();
    assert_eq!(std::io::Seek::seek(&mut received, std::io::SeekFrom::Start(0)).unwrap(), 0);
    let _ = received.read_to_end(&mut text).unwrap();
    assert_eq!(text, b"compiled-form");

    // FlightExec call 1: EmptyPublication with no FD.
    let empty =
        client.open_flight(&FlightExecRequest { head: None }).unwrap().admitted().unwrap_err();
    assert!(matches!(empty, BoundaryError::Remote(WireError::EmptyPublication)));

    // FlightExec call 2: Cancel queued statement BEFORE Reply 1 via cancel_handle().
    let queued = client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(9)) }).unwrap();
    let cancel_queued = queued.cancel_handle();
    let canceller = thread::spawn(move || cancel_queued.cancel());
    let cancelled = queued.admitted().unwrap_err();
    canceller.join().unwrap();
    assert!(matches!(cancelled, BoundaryError::Remote(WireError::FlightCancelled)));

    // FlightExec call 3: leased worker stream + Reply 2 FlightEnding::Preempted.
    let mut lease = client
        .open_flight(&FlightExecRequest { head: Some(BlockId::Number(10)) })
        .unwrap()
        .admitted()
        .unwrap();
    assert_eq!(lease.head(), (10, H256::repeat_byte(0x99)));
    worker_peer.write_all(b"flight").unwrap();
    let mut buffer = [0_u8; 6];
    lease.worker_mut().read_exact(&mut buffer).unwrap();
    assert_eq!(&buffer, b"flight");
    let ending = lease.finish().unwrap();
    assert_eq!(ending.exit, FlightExit::Preempted);
    assert_eq!(ending.refusal.unwrap().asked_bytes, 64 << 20);

    // FlightExec call 4: drop cancels without blocking; call 5 drains Reply 2 and reuses socket cleanly.
    let drop_lease = client
        .open_flight(&FlightExecRequest { head: Some(BlockId::Number(11)) })
        .unwrap()
        .admitted()
        .unwrap();
    drop(drop_lease);
    let reused =
        client.open_flight(&FlightExecRequest { head: None }).unwrap().admitted().unwrap_err();
    assert!(matches!(reused, BoundaryError::Remote(WireError::EmptyPublication)));

    drop(client);
    flight_thread.join().unwrap();
    assert_eq!(cancel_observed.load(Ordering::SeqCst), 2);
    for handle in control_threads {
        handle.join().unwrap();
    }
}

#[test]
fn unsafe_gate_ceiling_and_lossless_error_conversions() {
    let unsafe_ops = [
        Request::StorageChanges(StorageChangesRequest {
            child: None,
            key: vec![1],
            after_number: 0,
            to: H256::zero(),
            cursor: None,
        }),
        Request::KeystoreRawKeys(KeystoreRawKeysRequest { key_type: *b"babe" }),
        Request::SystemAddReservedPeer(SystemAddReservedPeerRequest {
            peer: String::from("/ip4/127.0.0.1/tcp/30333/p2p/12D3"),
        }),
        Request::SystemPeers(SystemPeersRequest),
        Request::SystemNetworkState(SystemNetworkStateRequest),
    ];
    for request in unsafe_ops {
        assert_eq!(UnsafeGate::Deny.check(&request), Err(WireError::UnsafeDenied));
        assert_eq!(UnsafeGate::Allow.check(&request), Ok(()));
    }

    // Safe ops including PoolRemove, ManualSeal, StateCode, and StateForm pass under UnsafeGate::Deny.
    let safe_ops = [
        Request::StateCode(StateCodeRequest { block: BlockId::Number(0) }),
        Request::StateForm(StateFormRequest { code_hash: [0; 32] }),
        Request::PoolRemove(PoolRemoveRequest {
            at: None,
            reports: vec![(H256::zero(), InvalidityKind::Permanent)],
        }),
        Request::ManualSealCreateBlock(ManualSealCreateBlockRequest {
            create_empty: true,
            finalize: false,
            parent_hash: None,
        }),
        Request::ManualSealFinalizeBlock(ManualSealFinalizeBlockRequest {
            hash: H256::zero(),
            justification: None,
        }),
    ];
    for request in safe_ops {
        assert_eq!(UnsafeGate::Deny.check(&request), Ok(()));
    }

    // WireTransactionSource makes InBlock unrepresentable on the wire.
    assert_eq!(
        WireTransactionSource::try_from(TransactionSource::InBlock),
        Err(WirePoolError::Unactionable)
    );
    assert_eq!(
        TransactionSource::from(WireTransactionSource::try_from(TransactionSource::Local).unwrap()),
        TransactionSource::Local
    );

    // Transport errors stay outside pool errors (never misnamed as `InvalidBlockId`).
    let _ = crate::rpc::remote::services::RemotePoolError::from_boundary(BoundaryError::Frame(
        FrameError::Closed,
    ))
    .into_pool_error()
    .unwrap_err();
    let _ = crate::rpc::remote::services::RemotePoolError::from_boundary(BoundaryError::Remote(
        WireError::Pool(WirePoolError::TemporarilyBanned),
    ))
    .into_pool_error()
    .unwrap();

    // Blockchain, BABE, and ManualSeal error conversions preserve stock variants and codes.
    let blockchain_error = BoundaryError::Remote(WireError::Blockchain(
        WireBlockchainError::UnknownBlock(String::from("missing 42")),
    ))
    .into_blockchain_error();
    assert!(
        matches!(blockchain_error, sp_blockchain::Error::UnknownBlock(ref message) if message == "missing 42")
    );
    assert!(format!("{}", WireError::Babe(WireBabeError::MissingEpoch)).contains("epoch"));

    let empty_code = jsonrpsee::types::ErrorObjectOwned::from(
        ManualSealError::EmptyTransactionPool.into_sdk_error(),
    )
    .code();
    assert_eq!(empty_code, 12000);
    let not_found_code = jsonrpsee::types::ErrorObjectOwned::from(
        ManualSealError::BlockNotFound(String::from("0x00")).into_sdk_error(),
    )
    .code();
    assert_eq!(not_found_code, 13000);
    let import_code = jsonrpsee::types::ErrorObjectOwned::from(
        ManualSealError::BlockImport(WireImportResult::KnownBad).into_sdk_error(),
    )
    .code();
    assert_eq!(import_code, 11000);

    let _ = WirePoolError::UnknownTransaction(UnknownTransaction::CannotLookup).into_sdk_error();
    let _ = WirePoolError::InvalidTransaction(InvalidTransaction::Stale).into_sdk_error();
    let _ = WirePoolError::RejectedFutureTransaction.into_sdk_error();
    assert!(TxStatus::Finalized((H256::zero(), 0)).is_terminal());
    assert!(TxStatus::FinalityTimeout(H256::zero()).is_terminal());
    assert!(TxStatus::Usurped(H256::zero()).is_terminal());
    assert!(TxStatus::Dropped.is_terminal());
    assert!(TxStatus::Invalid.is_terminal());
    assert!(!TxStatus::Ready.is_terminal());
    assert!(!TxStatus::InBlock((H256::zero(), 0)).is_terminal());
    assert_eq!(
        TransactionStatus::from(TxStatus::from(TransactionStatus::Ready)),
        TransactionStatus::Ready
    );
    assert_eq!(
        BlockOrigin::from(WireBlockOrigin::from(BlockOrigin::ConsensusBroadcast)),
        BlockOrigin::ConsensusBroadcast
    );
    let sync = SyncState { starting_block: 1, current_block: 5, highest_block: 10 };
    assert_eq!(SyncState::from(SystemSyncStateReply::from(&sync)), sync);
    let peer = PeerInfo {
        peer_id: String::from("12D3"),
        roles: String::from("FULL"),
        best_hash: H256::zero(),
        best_number: 5,
    };
    assert_eq!(PeerInfo::from(PeerRecord::from(peer.clone())), peer);
    assert_eq!(NodeRole::from(WireNodeRole::from(NodeRole::Authority)), NodeRole::Authority);
    let created = CreatedBlock {
        hash: H256::repeat_byte(0x12),
        aux: ImportedAux { is_new_best: true, ..ImportedAux::default() },
        proof_size: 0,
    };
    assert_eq!(CreatedBlock::from(WireCreatedBlock::from(created.clone())), created);
    assert_eq!(
        ImportResult::from(WireImportResult::from(ImportResult::MissingState)),
        ImportResult::MissingState
    );
}

#[test]
fn flight_cancel_after_finish_and_admitted_error_writes_nothing() {
    let (fast_c, _fast_s) = UnixStream::pair().unwrap();
    let (ctrl_c, _ctrl_s) = UnixStream::pair().unwrap();
    let (flight_c, flight_s) = UnixStream::pair().unwrap();
    let (worker_a_peer, worker_a_end) = UnixStream::pair().unwrap();
    let (worker_b_peer, worker_b_end) = UnixStream::pair().unwrap();

    let pool = Arc::new(
        BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], vec![flight_c], noop_fatal()).unwrap(),
    );
    let client = BoundaryClient::new(pool);

    let server = thread::spawn(move || {
        let socket = Arc::new(flight_s);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);

        // Call 1: admitted() remote error.
        let mut charge = call_charge();
        let Some(Request::FlightExec(first)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected first FlightExec");
        };
        assert_eq!(first.head, Some(BlockId::Number(1)));
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();

        // Call 2: succeeds and finishes normally.
        let mut charge = call_charge();
        let Some(Request::FlightExec(second)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected second FlightExec");
        };
        assert_eq!(second.head, Some(BlockId::Number(2)));
        boundary::reply_flight_open(
            &mut frames,
            Ok((&FlightExecReply { head: (2, H256::repeat_byte(0x22)) }, worker_a_end.as_fd())),
        )
        .unwrap();
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
        )
        .unwrap();
        drop(worker_a_peer);

        // Call 3: must read the third request directly with no stray FLIGHT_CANCEL_PREFIX bytes
        // from either stale handle.
        let mut charge = call_charge();
        let Some(Request::FlightExec(third)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected third FlightExec without stray cancel prefix");
        };
        assert_eq!(third.head, Some(BlockId::Number(3)));
        boundary::reply_flight_open(
            &mut frames,
            Ok((&FlightExecReply { head: (3, H256::repeat_byte(0x33)) }, worker_b_end.as_fd())),
        )
        .unwrap();
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
        )
        .unwrap();
        drop(worker_b_peer);
    });

    // Keep cancel handle past admitted() remote error.
    let pending_err =
        client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(1)) }).unwrap();
    let stale_after_err = pending_err.cancel_handle();
    assert!(matches!(
        pending_err.admitted().unwrap_err(),
        BoundaryError::Remote(WireError::EmptyPublication)
    ));
    stale_after_err.cancel();

    // Keep cancel handle past finish().
    let lease = client
        .open_flight(&FlightExecRequest { head: Some(BlockId::Number(2)) })
        .unwrap()
        .admitted()
        .unwrap();
    let stale_after_finish = lease.cancel_handle();
    let ending = lease.finish().unwrap();
    assert_eq!(ending.exit, FlightExit::Exited(0));
    stale_after_finish.cancel();

    // Reuse the same socket and invoke both stale handles again while call 3 is open.
    let third = client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(3)) }).unwrap();
    stale_after_err.cancel();
    stale_after_finish.cancel();
    let lease3 = third.admitted().unwrap();
    assert_eq!(lease3.head(), (3, H256::repeat_byte(0x33)));
    stale_after_err.cancel();
    stale_after_finish.cancel();
    let ending3 = lease3.finish().unwrap();
    assert_eq!(ending3.exit, FlightExit::Exited(0));

    drop(client);
    server.join().unwrap();
}

#[test]
fn dropping_pending_flight_drains_admit_before_reuse() {
    let (fast_c, _fast_s) = UnixStream::pair().unwrap();
    let (ctrl_c, _ctrl_s) = UnixStream::pair().unwrap();
    let (flight_c, flight_s) = UnixStream::pair().unwrap();
    let (worker_peer, worker_end) = UnixStream::pair().unwrap();

    let pool = Arc::new(
        BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], vec![flight_c], noop_fatal()).unwrap(),
    );
    let client = BoundaryClient::new(pool);

    let server = thread::spawn(move || {
        let socket = Arc::new(flight_s);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);

        // Call 1: client drops PendingFlight before admitted(); server already admitted and sends
        // Reply 1 + worker FD, reads FLIGHT_CANCEL_PREFIX, and replies with FlightEnding.
        let mut charge = call_charge();
        let Some(Request::FlightExec(first)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected first FlightExec");
        };
        assert_eq!(first.head, Some(BlockId::Number(7)));
        boundary::reply_flight_open(
            &mut frames,
            Ok((&FlightExecReply { head: (7, H256::repeat_byte(0x77)) }, worker_end.as_fd())),
        )
        .unwrap();
        let mut cancel_bytes = [0_u8; 4];
        (&*socket).read_exact(&mut cancel_bytes).unwrap();
        assert_eq!(cancel_bytes, boundary::FLIGHT_CANCEL_PREFIX);
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Stopped, refusal: None },
        )
        .unwrap();
        drop(worker_peer);

        // Call 2: next open_flight drains PendingAdmit cleanly and reuses the socket.
        let mut charge = call_charge();
        let Some(Request::FlightExec(second)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected second FlightExec after PendingAdmit drain");
        };
        assert_eq!(second.head, Some(BlockId::Number(8)));
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();
    });

    let pending =
        client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(7)) }).unwrap();
    drop(pending);

    let second = client
        .open_flight(&FlightExecRequest { head: Some(BlockId::Number(8)) })
        .unwrap()
        .admitted()
        .unwrap_err();
    assert!(matches!(second, BoundaryError::Remote(WireError::EmptyPublication)));

    drop(client);
    server.join().unwrap();
}

#[test]
fn corrupt_reply_decode_invokes_on_fatal_and_closes_lanes() {
    let (fast_c, fast_s) = UnixStream::pair().unwrap();
    let (ctrl_c, _ctrl_s) = UnixStream::pair().unwrap();
    let fatal_count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&fatal_count);
    let on_fatal: OnFatal = Arc::new(move |error| {
        assert!(matches!(error, BoundaryError::Frame(FrameError::Malformed)));
        let _ = seen.fetch_add(1, Ordering::SeqCst);
    });
    let pool =
        Arc::new(BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], Vec::new(), on_fatal).unwrap());
    let client = BoundaryClient::new(pool);

    let server = thread::spawn(move || {
        let mut charge = call_charge();
        let fast_s = Arc::new(fast_s);
        let request = boundary::read_request(&fast_s, &mut charge).unwrap();
        assert!(matches!(request, Some(Request::StateGet(_))));
        let mut frames = Frames::new(Arc::clone(&fast_s), |sock| sock);
        // Write valid framing carrying corrupt SCALE bytes for `Option<Vec<u8>>` (tag `0xFF`).
        frames.write(&[0xFF_u8]);
        frames.finish_streamed::<WireError>(Ok(())).unwrap();
    });

    let failure = client
        .call(StateGetRequest { block: H256::zero(), child: None, key: vec![1] })
        .unwrap_err();
    assert!(matches!(failure, BoundaryError::Frame(FrameError::Malformed)));
    assert_eq!(fatal_count.load(Ordering::SeqCst), 1);

    let closed = client.call(SystemLocalPeerIdRequest).unwrap_err();
    assert!(matches!(closed, BoundaryError::Frame(FrameError::Closed)));
    server.join().unwrap();
}
