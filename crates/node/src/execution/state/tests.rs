use core::assert_matches;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::FutureExt as _;
use parity_scale_codec::{Compact, Decode as _, Encode};
use parking_lot::Mutex;
use prost_sdk::Message as _;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use sc_client_api::{CompactProof, KeyValueStates, ProofProvider};
use sc_network::config::ProtocolId;
use sc_network::request_responses::{IncomingRequest, OutboundFailure, OutgoingResponse};
use sc_network::service::traits::RequestResponseConfig as _;
use sc_network::{
    IfDisconnected, Litep2pNetworkBackend, NetworkBackend, PeerId, ProtocolName, RequestFailure,
};
use sc_network_sync::strategy::state_sync::{ImportResult, StateSync, StateSyncProvider as _};
use sc_network_sync::{StateRequest, StateResponse};
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::execution::{Pool, Response};
use shukuzo_test_utils::wait;
use sp_core::{H256, Pair as _};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, InMemoryBackend, KeyValueStorageLevel, TrieBackendBuilder};
use sp_storage::{ChildInfo, StateVersion, Storage};
use sp_trie::StorageProof;

use crate::execution::Connection;
use crate::execution::state::{
    Answer, BAD_RESPONSE, BAD_STATE, Cursor, Interval, Peers, RECEPTION_CACHE_BYTES, Ran, Reached,
    Reception, Reply, ResponseFault, protocol, received, reply, verify,
};
use shukuzo_test_support::network::{Peer, died, request_peer};

#[test]
fn compact_proof_memory_is_bounded_before_node_verification() {
    let maximum = sc_network::MAX_RESPONSE_SIZE as usize;
    let nodes = maximum / size_of::<Vec<u8>>() + 1;
    let mut proof = Encode::encode(&Compact(nodes as u32));
    proof.resize(proof.len() + nodes, 0);
    assert!(proof.len() < maximum);
    let decoded = CompactProof::decode(&mut proof.as_slice()).unwrap();
    assert_eq!(decoded.encoded_nodes.len(), nodes);
    assert!(decoded.encoded_nodes.len() * size_of::<Vec<u8>>() > maximum);
    drop(decoded);
    let response = StateResponse { entries: Vec::new(), proof };
    assert!(
        matches!(verify(&H256::zero(), &response, &Cursor::new()), Err(ResponseFault::Proof(_))),
        "proof allocation reached trie-node verification"
    );
}

#[tokio::test(start_paused = true)]
async fn a_connected_peer_becomes_eligible_again_after_a_timeout() {
    let (_directory, store, _) = starting();
    let header = store.chain().genesis().clone();
    let receiver = shukuzo_test_support::network::peer(&header.hash());
    let peer = PeerId::random();
    let connected = Mutex::new(BTreeMap::from([(peer, None)]));
    let mut served = BTreeSet::new();
    let mut reception =
        Reception::new(Pool::new(&store, header.clone(), RECEPTION_CACHE_BYTES).unwrap());
    let (interval, selected) = reception.assign(&connected.lock()).unwrap();
    assert_eq!(selected, peer);
    reception.intervals.get_mut(&interval).unwrap().peer = Some(peer);
    let mut peers = Peers {
        network: receiver.network(),
        protocol: protocol(&ProtocolId::from("execution-test"), &header.hash(), None),
        connected: &connected,
        served: &mut served,
        parallel: 1,
    };
    reception
        .answered(
            Answer {
                interval,
                start: Cursor::new(),
                peer,
                elapsed: Duration::from_secs(20),
                reply: Ok(Reply::Silent(RequestFailure::Network(OutboundFailure::Timeout))),
            },
            &mut peers,
        )
        .await
        .unwrap();
    assert!(reception.assign(&connected.lock()).is_none());
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!(reception.assign(&connected.lock()), Some((interval, peer)));
}

#[tokio::test(flavor = "current_thread")]
async fn a_state_transport_hold_wakes_its_run_without_refunding_spent_sends() {
    let (_directory, store, _) = starting();
    let header = store.chain().genesis().clone();
    let receiver = shukuzo_test_support::network::peer(&header.hash());
    let peer = PeerId::random();
    let counts = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let block = Encode::encode(&header.hash());
    for _ in 0..2 {
        assert!(counts.reserve(&peer.to_bytes(), header.number, &block, &[]).unwrap());
    }
    let connected = Mutex::new(BTreeMap::from([(peer, None)]));
    let mut served = BTreeSet::new();
    let mut peers = Peers {
        network: receiver.network(),
        protocol: protocol(&ProtocolId::from("execution-test"), &header.hash(), None),
        connected: &connected,
        served: &mut served,
        parallel: 1,
    };
    let timeout = peers.protocol.1;
    let mut reception = Reception::new(Pool::new(&store, header, RECEPTION_CACHE_BYTES).unwrap());
    reception.intervals.get_mut(&0).unwrap().peer = Some(peer);
    reception
        .answered(
            Answer {
                interval: 0,
                start: Cursor::new(),
                peer,
                elapsed: Duration::ZERO,
                reply: Ok(Reply::Silent(RequestFailure::NotConnected)),
            },
            &mut peers,
        )
        .await
        .unwrap();
    let (_wake, mut wake) = tokio::sync::watch::channel(false);
    let result = {
        let mut running = Box::pin(reception.run(&counts, &mut peers, &mut wake, &|| false));
        assert!(
            futures::poll!(running.as_mut()).is_pending(),
            "a hold is not an unserved reception"
        );
        tokio::time::pause();
        tokio::time::advance(timeout / 2).await;
        assert!(futures::poll!(running.as_mut()).is_pending());
        tokio::time::advance(timeout).await;
        tokio::time::resume();
        tokio::time::timeout(Duration::from_secs(1), running.as_mut())
            .await
            .expect("the hold itself wakes the run without a connection event")
            .unwrap()
    };
    assert_eq!(result, Ran::Exhausted);
    assert_eq!(counts.count(&peer.to_bytes(), &block, &[]).unwrap(), 2);
    assert!(served.is_empty());
}

async fn receive<const N: usize>(
    store: Arc<Store>,
    reservation: crate::execution::Reservation,
    receiver: &Peer,
    serving: [&Peer; N],
    protocol: ProtocolName,
    connected: &Mutex<BTreeMap<PeerId, Option<Duration>>>,
    served: &mut BTreeSet<PeerId>,
) -> Result<
    Option<(crate::execution::Run, Arc<shukuzo_store::execution::Backend>)>,
    crate::execution::ExecutionError,
> {
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let timeout = config(store.chain().genesis_hash()).0.request_timeout;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let span = reservation.span();
    wait::value(
        "the starting state is received",
        shukuzo_test_utils::process::PROGRESS,
        || format!("span {span:?}; connected peers: {:?}", connected.lock()),
        died(receiver, serving),
        crate::execution::state::receive(
            store,
            reservation,
            requests,
            stopped,
            Peers {
                network: receiver.network(),
                protocol: (protocol, timeout),
                connected,
                served,
                parallel: 1,
            },
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_wait_fails_with_the_serving_peers_error() {
    let (_directory, store, _) = starting();
    let genesis = store.chain().genesis_hash();
    let (serving_config, requests) = config(genesis);
    let protocol = serving_config.protocol_name().clone();
    let honest = request_peer(&genesis, &[], serving_config);
    let receiver = request_peer(&genesis, &[&honest], config(genesis).0);
    connect(&receiver, &honest, &protocol, &requests).await;
    let connected = Mutex::new(BTreeMap::from([(honest.network().local_peer_id(), None)]));
    let mut served = BTreeSet::new();
    let (_scheduler, reservation) = scheduled(&store, 0);
    let waiting = core::panic::AssertUnwindSafe(receive(
        store,
        reservation,
        &receiver,
        [&honest],
        protocol,
        &connected,
        &mut served,
    ))
    .catch_unwind();
    tokio::pin!(waiting);
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    honest.spawn("ending-serving-peer", async {});
    let error = wait::completed("the serving peer's task ends", honest.died()).await;
    let Some(result) = waiting.as_mut().now_or_never() else {
        panic!("the state wait missed the serving peer's error: {error}");
    };
    let panic = match result {
        Err(panic) => panic,
        Ok(_) => panic!("the state wait returned without the serving peer's error: {error}"),
    };
    let message = *panic.downcast::<String>().unwrap();
    assert_eq!(message, error);
}

type Config = <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::RequestResponseProtocolConfig;

pub(crate) fn config(genesis: H256) -> (Config, async_channel::Receiver<IncomingRequest>) {
    let (sender, requests) = async_channel::bounded(4);
    (
        sc_network_sync::state_request_handler::generate_protocol_config::<
            _,
            Block,
            Litep2pNetworkBackend,
        >(&ProtocolId::from("execution-test"), genesis, None, sender),
        requests,
    )
}

fn source(storage: &Storage, version: StateVersion) -> InMemoryBackend<BlakeTwo256> {
    let empty = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let (root, nodes) = empty.full_storage_root(
        storage.top.iter().map(|(key, value)| (&key[..], Some(&value[..]))),
        storage.children_default.values().map(|child| {
            (&child.child_info, child.data.iter().map(|(key, value)| (&key[..], Some(&value[..]))))
        }),
        version,
    );
    TrieBackendBuilder::new(nodes, root).build()
}

pub(crate) fn response(
    source: &InMemoryBackend<BlakeTwo256>,
    start: &[Vec<u8>],
    limit: usize,
) -> StateResponse {
    let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
        source, limit, start,
    )
    .unwrap();
    let proof = proof.into_compact_proof::<BlakeTwo256>(*source.root()).unwrap();
    StateResponse { proof: proof.encode(), entries: Vec::new() }
}

fn open() -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, Storage) {
    let mut top = vec![(
        sp_storage::well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(
            1,
            1,
            shukuzo_test_support::runtime::empty_metadata(),
        ),
    )];
    top.extend((0u32..64).map(|key| (key.to_be_bytes().to_vec(), vec![42; 128])));
    let root = <BlakeTwo256 as sp_runtime::traits::Hash>::trie_root(top.clone(), StateVersion::V1);
    let header = shukuzo_test_support::history::header(0, H256::zero(), root);
    let key =
        sp_consensus_grandpa::AuthorityPair::from_seed(&shukuzo_test_support::generated::SEED);
    let mut fork = shukuzo_test_support::spec::fork(0, (header.hash(), 0));
    fork.authorities = vec![(key.public(), 1)];
    let document = shukuzo_test_support::spec::document("execution-state", top, &[fork]);
    let (chain, storage) = Request::new(
        &serde_json::to_vec(&document).unwrap(),
        &crate::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::tests::pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: crate::service::CACHE_BYTES,
                open_files: crate::service::OPEN_FILES,
            },
        },
        None,
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
    (directory, store, storage)
}

pub(crate) fn starting()
-> (shukuzo_test_utils::directory::Scratch, Arc<Store>, InMemoryBackend<BlakeTwo256>) {
    let (directory, store, storage) = open();
    let finalized = store
        .authority_set()
        .advance(core::slice::from_ref(store.chain().genesis()), None)
        .unwrap()
        .unwrap();
    let _ = store
        .bootstrap(
            shukuzo_store::genesis::rows(storage.clone(), StateVersion::V1).map(Ok),
            &finalized,
            None,
        )
        .unwrap();
    (directory, store, source(&storage, StateVersion::V1))
}

pub(crate) async fn connect(
    receiver: &Peer,
    peer: &Peer,
    protocol: &ProtocolName,
    requests: &async_channel::Receiver<IncomingRequest>,
) {
    let connecting = receiver.network().request(
        peer.network().local_peer_id(),
        protocol.clone(),
        Vec::new(),
        None,
        IfDisconnected::TryConnect,
    );
    let responding = async {
        let request = requests.recv().await.unwrap();
        assert_eq!(request.payload, Vec::<u8>::new());
        answer(request, Ok(Vec::new()));
        Ok::<_, RequestFailure>(())
    };
    let _ = wait::value(
        "the state peer answers the connection request",
        shukuzo_test_utils::process::PROGRESS,
        || format!("peer {}; no response received", peer.network().local_peer_id()),
        died(receiver, [peer]),
        futures::future::try_join(connecting, responding),
    )
    .await
    .unwrap();
}

pub(crate) fn answer(request: IncomingRequest, result: Result<Vec<u8>, ()>) {
    request
        .pending_response
        .send(OutgoingResponse { result, reputation_changes: Vec::new(), sent_feedback: None })
        .unwrap();
}

/// The SDK client's range-proof check, for SDK `StateSync` beside the streamed reception.
struct Checking;

impl ProofProvider<Block> for Checking {
    fn verify_range_proof(
        &self,
        root: H256,
        proof: CompactProof,
        start_keys: &[Vec<u8>],
    ) -> sp_blockchain::Result<(KeyValueStates, usize)> {
        let mut nodes = sp_trie::MemoryDB::<BlakeTwo256>::new(&[]);
        let _ = sp_trie::decode_compact::<sp_trie::LayoutV0<BlakeTwo256>, _, _>(
            &mut nodes,
            proof.iter_compact_encoded_nodes(),
            Some(&root),
        )
        .map_err(|error| sp_blockchain::Error::from_state(Box::new(error)))?;
        let backend = TrieBackendBuilder::new(nodes, root).build();
        Ok(sp_state_machine::read_range_proof_check_with_child_on_proving_backend(
            &backend, start_keys,
        )?)
    }
    fn read_proof(
        &self,
        _: H256,
        _: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
    fn read_child_proof(
        &self,
        _: H256,
        _: &ChildInfo,
        _: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
    fn execution_proof(
        &self,
        _: H256,
        _: &str,
        _: &[u8],
    ) -> sp_blockchain::Result<(Vec<u8>, StorageProof)> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
    fn read_proof_collection(
        &self,
        _: H256,
        _: &[Vec<u8>],
        _: usize,
    ) -> sp_blockchain::Result<(CompactProof, u32)> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
    fn storage_collection(
        &self,
        _: H256,
        _: &[Vec<u8>],
        _: usize,
    ) -> sp_blockchain::Result<Vec<(KeyValueStorageLevel, bool)>> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
}

/// Each response advances the SDK's own cursor, and the completed reception holds exactly the pairs
/// SDK `StateSync` imports: its root for a uniform state, and for mixed V0/V1 nodes the
/// authenticated root the SDK's pair import cannot rebuild.
#[test]
fn streamed_state_matches_sdk() {
    let (_directory, store, _) = open();
    let child = ChildInfo::new_default(b"a");
    let alias = ChildInfo::new_default(b"b");
    for mixed in [false, true] {
        let mut source = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let mut main = (0u32..48)
            .map(|key| (key.to_be_bytes().to_vec(), Some(vec![7; 64])))
            .collect::<Vec<_>>();
        main.push((b"old".to_vec(), Some(vec![1; 64])));
        let children = (0u8..16).map(|key| (vec![key], Some(vec![2; 64]))).collect::<Vec<_>>();
        source.insert(
            [
                (None, main),
                (Some(child.clone()), children.clone()),
                (Some(alias.clone()), children),
            ],
            if mixed { StateVersion::V0 } else { StateVersion::V1 },
        );
        if mixed {
            source.insert([(None, vec![(b"new".to_vec(), Some(vec![3; 64]))])], StateVersion::V1);
        }
        let root = *source.root();
        let header = shukuzo_test_support::history::header(1, store.chain().genesis_hash(), root);
        let pool = Pool::new(&store, header.clone(), RECEPTION_CACHE_BYTES).unwrap();
        let mut sync =
            StateSync::<Block, _>::new(Arc::new(Checking), header.clone(), None, None, false);
        let mut cursor = Cursor::new();
        let mut requests = 0;
        let imported = loop {
            let start = sync.next_request().start;
            assert_eq!(start, cursor.to_vec());
            let response = response(&source, &start, 1);
            let (verified, rows) = verify(&root, &response, &cursor).unwrap().unwrap();
            pool.insert(&rows).unwrap();
            requests += 1;
            assert!(requests < 1000);
            match (sync.import(response), verified) {
                (ImportResult::Continue, Reached::At(next)) => cursor = next,
                (ImportResult::Import(_, _, state, _, _), Reached::End) => break state,
                (ImportResult::BadResponse, _) => panic!("valid SDK proof refused"),
                (_, verified) => panic!("reception and StateSync disagree: {verified:?}"),
            }
        };
        assert!(requests > 2);
        let received = pool.complete().unwrap();
        let main = received
            .pairs(Default::default())
            .unwrap()
            .map(Result::unwrap)
            .collect::<BTreeMap<_, _>>();
        let mut levels = imported.state.0;
        let top =
            levels.remove(levels.iter().position(|level| level.state_root.is_empty()).unwrap());
        assert_eq!(
            top.key_values.into_iter().collect::<BTreeMap<_, _>>(),
            main.iter()
                .filter(|(key, _)| !sp_storage::well_known_keys::is_child_storage_key(key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<BTreeMap<_, _>>(),
        );
        let mut storage = Storage {
            top: main
                .iter()
                .filter(|(key, _)| !sp_storage::well_known_keys::is_child_storage_key(key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            children_default: Default::default(),
        };
        let mut parents = 0;
        for level in levels {
            for parent in &level.parent_storage_keys {
                parents += 1;
                assert_eq!(main.get(parent), Some(&level.state_root));
                let child = ChildInfo::new_default(
                    parent
                        .strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                        .unwrap(),
                );
                let pairs = received
                    .pairs({
                        let mut args = sp_state_machine::IterArgs::default();
                        args.child_info = Some(child.clone());
                        args
                    })
                    .unwrap()
                    .map(Result::unwrap)
                    .collect::<Vec<_>>();
                let mut expected = level.key_values.clone();
                expected.sort();
                assert_eq!(pairs, expected);
                let _ = storage.children_default.insert(
                    child.storage_key().to_vec(),
                    sp_storage::StorageChild {
                        data: pairs.into_iter().collect(),
                        child_info: child,
                    },
                );
            }
        }
        assert_eq!(parents, 2);
        let (rebuilt, _) = sp_state_machine::new_in_mem::<BlakeTwo256>().full_storage_root(
            storage.top.iter().map(|(key, value)| (&key[..], Some(&value[..]))),
            storage.children_default.values().map(|child| {
                (
                    &child.child_info,
                    child.data.iter().map(|(key, value)| (&key[..], Some(&value[..]))),
                )
            }),
            StateVersion::V1,
        );
        assert_eq!(rebuilt == root, !mixed);
        // The received rows, each value in its received form, rebuild the root, mixed or not.
        assert_eq!(received.storage_root(core::iter::empty(), StateVersion::V1).0, root);
        assert_eq!(received.storage(b"old").unwrap(), Some(vec![1; 64]));
    }
}

/// Reading a checked proof's rows fails only locally: the reception's own error, never a
/// refusal that costs the serving peer.
#[test]
fn local_row_failure_is_not_a_peer_refusal() {
    let local = shukuzo_store::StoreError::Read(std::io::Error::other("injected"));
    assert!(reply(Ok(Err(local)), 7).is_err());
    assert!(matches!(
        reply(Err(ResponseFault::Stalled), 7),
        Ok(Reply::Fault(ResponseFault::Stalled))
    ));
    assert!(matches!(
        reply(Ok(Ok((Reached::End, Response::default()))), 7),
        Ok(Reply::Verified((Reached::End, _, 7)))
    ));
}

/// The SDK traversal order: the empty start first; for one main key its unfinished child's
/// cursors, then the main key alone, which the SDK reaches when the child finishes; past the
/// last key at the end. A credit inside one child reaches a cursor within it.
#[test]
fn reached_places_follow_the_sdk_traversal() {
    let at = |keys: &[&[u8]]| Reached::At(keys.iter().map(|key| key.to_vec()).collect());
    let ordered = [
        at(&[]),
        at(&[b"m", b""]),
        at(&[b"m", b"c0"]),
        at(&[b"m", b"c1"]),
        at(&[b"m"]),
        at(&[b"n"]),
        Reached::End,
    ];
    for pair in ordered.windows(2) {
        assert!(pair[0] < pair[1], "{pair:?}");
    }
    let mut child =
        Interval::new([b"m".to_vec(), b"c1".to_vec()].into_iter().collect(), Some(b"m".to_vec()));
    assert!(!child.finished());
    child.proven = Some(at(&[b"m"]));
    assert!(child.finished());
    assert_eq!(child.width(), 0);
    assert_eq!(child.split(), None);
}

/// With every slot busy, the first interval's verified overshoot is recorded on each busy
/// interval it passes: they cannot split or count as remaining, and each settles on the proven
/// place when its own answer arrives, whether that answer is shorter or failed. Rows already
/// written below a frontier are not written again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overshoot_is_proven_on_busy_intervals() {
    let (_directory, store, _) = open();
    let header = store.chain().genesis().clone();
    let mut reception = Reception::new(Pool::new(&store, header, RECEPTION_CACHE_BYTES).unwrap());
    let main = |key: u8| Cursor::from_vec(vec![vec![key]]);
    let busy = |cursor: Cursor, end: Option<Vec<u8>>| {
        let mut interval = Interval::new(cursor, end);
        interval.peer = Some(PeerId::random());
        interval
    };
    let mut exhausted = busy(main(0x60), Some(vec![0x80]));
    let _ = exhausted.exhausted.insert(PeerId::random());
    reception.intervals = BTreeMap::from([
        (0, busy(Cursor::new(), Some(vec![0x20]))),
        (1, busy(main(0x20), Some(vec![0x40]))),
        (2, busy(main(0x40), Some(vec![0x60]))),
        (3, exhausted),
        (4, busy(main(0x80), None)),
    ]);
    let frontiers = |reception: &Reception| {
        reception
            .intervals
            .iter()
            .map(|(id, interval)| {
                (*id, interval.frontier(), interval.width() == 0, interval.exhausted.len())
            })
            .collect::<Vec<_>>()
    };
    reception.release(0);
    reception.verified(Cursor::new(), Reached::At(main(0x70)), Response::default()).await.unwrap();
    reception.prune();
    let proven = Reached::At(main(0x70));
    assert_eq!(
        frontiers(&reception),
        [
            (1, proven.clone(), true, 0),
            (2, proven.clone(), true, 0),
            (3, proven.clone(), false, 1),
            (4, Reached::At(main(0x80)), false, 0),
        ]
    );
    assert!([1, 2].iter().all(|id| reception.intervals[id].split().is_none()));
    assert!(!reception.unwritten(&[0x65]));
    assert!(!reception.unwritten(&[0x70]));
    assert!(reception.unwritten(&[0x72]));
    assert!(reception.unwritten(&[0x90]));
    assert!(!reception.unwritten(&[0x10]));
    // A shorter answer from interval 1's own start keeps the proven place, and it leaves.
    reception.release(1);
    reception.verified(main(0x20), Reached::At(main(0x30)), Response::default()).await.unwrap();
    reception.prune();
    // A failed answer leaves interval 2 at the proven place, past its end.
    reception.release(2);
    reception.prune();
    // Interval 3's answer, verified from its original start, moves past the proven place.
    reception.release(3);
    reception.verified(main(0x60), Reached::At(main(0x75)), Response::default()).await.unwrap();
    reception.prune();
    assert_eq!(
        frontiers(&reception),
        [(3, Reached::At(main(0x75)), false, 0), (4, Reached::At(main(0x80)), false, 0),]
    );
    // The last interval's completion reaches the end of every interval at or after its start.
    reception.release(4);
    reception.verified(main(0x80), Reached::End, Response::default()).await.unwrap();
    reception.prune();
    assert_eq!(frontiers(&reception), [(3, Reached::At(main(0x75)), false, 0)]);
}

/// Splits partition `(cursor, end]` exactly at a synthetic key; the empty key stays below, a child
/// cursor and an interior-free interval never split, and an unbounded end splits at the midpoint.
#[test]
fn interval_split_partitions_overlap_empty_key_and_skew() {
    // Each case: the cursor, the end and the expected split key.
    type Case<'a> = (&'a [&'a [u8]], Option<&'a [u8]>, Option<&'a [u8]>);
    let interval = |cursor: &[&[u8]], end: Option<&[u8]>| {
        Interval::new(cursor.iter().map(|key| key.to_vec()).collect(), end.map(<[u8]>::to_vec))
    };
    let cases: [Case<'_>; 10] = [
        (&[], None, Some(&[0x80])),
        (&[&[0x26, 0xAA]], None, Some(&[0x93])),
        (&[&[0xFE]], None, Some(&[0xFF])),
        (&[&[0xFF, 0x01]], None, Some(&[0xFF, 0x01, 0x80])),
        (&[&[0x10]], Some(&[0x20]), Some(&[0x18])),
        (&[&[0x10, 0x05]], Some(&[0x11]), Some(&[0x10, 0x05, 0x80])),
        (&[&[0x10]], Some(&[0x10, 0x40]), Some(&[0x10, 0x20])),
        (&[&[0x10]], Some(&[0x10, 0x00, 0x05]), Some(&[0x10, 0x00])),
        (&[&[0x10]], Some(&[0x10, 0x00]), None),
        (&[&[0x10], &[0x01]], Some(&[0x20]), None),
    ];
    for (cursor, end, expected) in cases {
        let interval = interval(cursor, end);
        let split = interval.split().map(|(_, key)| key);
        assert_eq!(split.as_deref(), expected, "{cursor:?} {end:?}");
        if let Some(key) = split {
            if let Some(lower) = cursor.first() {
                assert!(*lower < key.as_slice());
            }
            assert!(end.is_none_or(|end| key.as_slice() < end));
        }
    }
    let widest = interval(&[], None).split().unwrap().0;
    assert!(widest.0 == 0 && widest.1 > interval(&[&[0x26]], None).split().unwrap().0.1);
    assert!(interval(&[&[0x18]], Some(&[0x18])).finished());
    assert!(!interval(&[&[0x18], &[0x01]], Some(&[0x18])).finished());
    assert!(interval(&[&[0x19], &[0x01]], Some(&[0x18])).finished());
    assert!(!interval(&[&[0x17]], Some(&[0x18])).finished());
    assert!(!interval(&[&[0xFF]], None).finished());
}

/// One bad peer serves a prefix, refuses transiently, then fails its proof; the honest peer resumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_state_sync_keeps_its_cursor_after_refusal_and_bad_peer() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (_directory, store, source) = starting();
        let header = store.chain().genesis().clone();
        let genesis = header.hash();
        let first = config(genesis);
        let protocol = first.0.protocol_name().clone();
        let bad_requests = first.1;
        let bad = request_peer(&genesis, &[], first.0);
        let honest_config = config(genesis);
        let honest_requests = honest_config.1;
        let honest = request_peer(&genesis, &[], honest_config.0);
        let receiver = request_peer(&genesis, &[&bad, &honest], config(genesis).0);
        connect(&receiver, &bad, &protocol, &bad_requests).await;
        connect(&receiver, &honest, &protocol, &honest_requests).await;
        let connected = Mutex::new(BTreeMap::from([(bad.network().local_peer_id(), None),
            (honest.network().local_peer_id(), Some(Duration::from_secs(3600)))]));
        let mut served = BTreeSet::new();
        let before = sp_blockchain::HeaderBackend::info(&*store);
        let head = store.head();
        let (scheduler, reservation) = scheduled(&store, header.number);
        let receiving = receive(Arc::clone(&store), reservation, &receiver, [&bad, &honest], protocol, &connected, &mut served);
        tokio::pin!(receiving);
        let mut cursors = Vec::new();
        let mut honest_count = 0;
        let (run, received) = loop {
            tokio::select! {
                result = &mut receiving => break result.unwrap().unwrap(),
                request = bad_requests.recv() => {
                    let request = request.unwrap();
                    let decoded = StateRequest::decode(request.payload.as_slice()).unwrap();
                    assert!(!decoded.no_proof);
                    cursors.push(decoded.start.clone());
                    let result = match cursors.len() {
                        1 => Ok(response(&source, &decoded.start, 1).encode_to_vec()),
                        2 => Err(()),
                        3 => { let mut proof = response(&source, &decoded.start, usize::MAX);
                               proof.proof[0] ^= 0xFF; Ok(proof.encode_to_vec()) },
                        _ => panic!("bad peer requested again"),
                    };
                    answer(request, result);
                }
                request = honest_requests.recv() => {
                    honest_count += 1;
                    let request = request.unwrap();
                    let decoded = StateRequest::decode(request.payload.as_slice()).unwrap();
                    assert_eq!(decoded.start, cursors[1]);
                    answer(request, Ok(response(&source, &decoded.start, usize::MAX).encode_to_vec()));
                }
            }
        };
        assert_eq!(run.span().parent(), header.number);
        assert_eq!(scheduler.status().receiving, 0);
        assert_eq!(scheduler.status().running, 1);
        assert_eq!(cursors.len(), 3);
        assert_eq!(honest_count, 1);
        assert_ne!(cursors[0], cursors[1]);
        assert_eq!(cursors[1], cursors[2]);
        assert!(receiver.network().peer_reputation(&bad.network().local_peer_id()) < -(1 << 28));
        assert_eq!(receiver.network().peer_reputation(&honest.network().local_peer_id()), 0);
        let state = received.state_at(genesis, TrieCacheContext::Trusted).unwrap();
        assert_eq!(state.root(), &header.state_root);
        assert_eq!(state.storage(&42u32.to_be_bytes()).unwrap(), Some(vec![42; 128]));
        let after = sp_blockchain::HeaderBackend::info(&*store);
        assert_eq!(before.best_hash, after.best_hash);
        assert_eq!(before.finalized_hash, after.finalized_hash);
        assert_eq!(store.head(), head);
    }).await.unwrap();
}

/// A response proving only its cursor's own path leaves the cursor where it was.
fn stalling(source: &InMemoryBackend<BlakeTwo256>, start: &[Vec<u8>]) -> StateResponse {
    let proof =
        sp_state_machine::prove_read_on_trie_backend(source, [start[0].as_slice()]).unwrap();
    StateResponse {
        proof: proof.into_compact_proof::<BlakeTwo256>(*source.root()).unwrap().encode(),
        entries: Vec::new(),
    }
}

/// A verified proof that does not advance its cursor costs its peer the SDK's bad-state change;
/// another peer resumes the same cursor and the reception completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_state_refuses_non_advancing_proof() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (_directory, store, source) = starting();
        let header = store.chain().genesis().clone();
        let genesis = header.hash();
        let first = config(genesis);
        let protocol = first.0.protocol_name().clone();
        let stalling_requests = first.1;
        let stalled = request_peer(&genesis, &[], first.0);
        let honest_config = config(genesis);
        let honest_requests = honest_config.1;
        let honest = request_peer(&genesis, &[], honest_config.0);
        let receiver = request_peer(&genesis, &[&stalled, &honest], config(genesis).0);
        connect(&receiver, &stalled, &protocol, &stalling_requests).await;
        connect(&receiver, &honest, &protocol, &honest_requests).await;
        let connected = Mutex::new(BTreeMap::from([(stalled.network().local_peer_id(), None),
            (honest.network().local_peer_id(), Some(Duration::from_secs(3600)))]));
        let mut served = BTreeSet::new();
        let (_scheduler, reservation) = scheduled(&store, header.number);
        let receiving = receive(Arc::clone(&store), reservation, &receiver, [&stalled, &honest], protocol, &connected, &mut served);
        tokio::pin!(receiving);
        let mut cursors = Vec::new();
        let mut resumed = Vec::new();
        let (_run, received) = loop {
            tokio::select! {
                result = &mut receiving => break result.unwrap().unwrap(),
                request = stalling_requests.recv() => {
                    let request = request.unwrap();
                    let decoded = StateRequest::decode(request.payload.as_slice()).unwrap();
                    cursors.push(decoded.start.clone());
                    let result = if cursors.len() == 1 {
                        response(&source, &decoded.start, 1)
                    } else {
                        stalling(&source, &decoded.start)
                    };
                    answer(request, Ok(result.encode_to_vec()));
                }
                request = honest_requests.recv() => {
                    let request = request.unwrap();
                    let decoded = StateRequest::decode(request.payload.as_slice()).unwrap();
                    resumed.push(decoded.start.clone());
                    answer(request, Ok(response(&source, &decoded.start, usize::MAX).encode_to_vec()));
                }
            }
        };
        assert_eq!(cursors.len(), 2, "the stalled peer was asked again: {cursors:?}");
        assert_ne!(cursors[1], Vec::<Vec<u8>>::new());
        assert_eq!(resumed, [cursors[1].clone()]);
        assert!(receiver.network().peer_reputation(&stalled.network().local_peer_id()) < -(1 << 28));
        assert_eq!(receiver.network().peer_reputation(&honest.network().local_peer_id()), 0);
        let state = received.state_at(genesis, TrieCacheContext::Trusted).unwrap();
        assert_eq!(state.root(), &header.state_root);
        assert_eq!(state.storage(&63u32.to_be_bytes()).unwrap(), Some(vec![42; 128]));
    }).await.unwrap();
}

/// A free peer takes the upper half of the running interval at a synthetic key, so both peers
/// serve one reception and its root is the header's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_state_splits_key_space_across_peers() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (_directory, store, source) = starting();
        let header = store.chain().genesis().clone();
        let genesis = header.hash();
        let lower_config = config(genesis);
        let protocol = lower_config.0.protocol_name().clone();
        let lower_requests = lower_config.1;
        let lower = request_peer(&genesis, &[], lower_config.0);
        let upper_config = config(genesis);
        let upper_requests = upper_config.1;
        let upper = request_peer(&genesis, &[], upper_config.0);
        let receiver = request_peer(&genesis, &[&lower, &upper], config(genesis).0);
        connect(&receiver, &lower, &protocol, &lower_requests).await;
        connect(&receiver, &upper, &protocol, &upper_requests).await;
        let connected = Mutex::new(BTreeMap::from([
            (lower.network().local_peer_id(), None),
            (
                upper.network().local_peer_id(),
                Some(Duration::from_secs(3600)),
            ),
        ]));
        let mut served = BTreeSet::new();
        let counts = Arc::new(
            shukuzo_store::execution::Requests::open(
                Arc::clone(&store),
                crate::service::STATE_REQUEST_CACHE_BYTES,
            )
            .unwrap(),
        );
        let (_stop, mut stopped) = tokio::sync::watch::channel(false);
        let mut reception =
            Reception::new(Pool::new(&store, header.clone(), RECEPTION_CACHE_BYTES).unwrap());
        let mut peers = Peers {
            network: receiver.network(),
            protocol: (protocol, config(genesis).0.request_timeout),
            connected: &connected,
            served: &mut served,
            parallel: 2,
        };
        let mut starts = (Vec::new(), Vec::new());
        {
            let mut lower_held: Option<(IncomingRequest, Vec<Vec<u8>>)> = None;
            let mut upper_held: Option<(IncomingRequest, Vec<Vec<u8>>)> = None;
            let receiving = reception.run(&counts, &mut peers, &mut stopped, &|| false);
            tokio::pin!(receiving);
            loop {
                tokio::select! {
                    result = &mut receiving => { assert_eq!(result.unwrap(), Ran::Complete); break; }
                    request = lower_requests.recv() => {
                        let request = request.unwrap();
                        let start = StateRequest::decode(request.payload.as_slice()).unwrap().start;
                        starts.0.push(start.clone());
                        // The lower peer answers only once the upper half is requested.
                        if starts.1.is_empty() {
                            lower_held = Some((request, start));
                        } else {
                            answer(request, Ok(response(&source, &start, 1).encode_to_vec()));
                        }
                        if starts.0.len() > 1 && let Some((request, start)) = upper_held.take() {
                            answer(request, Ok(response(&source, &start, usize::MAX).encode_to_vec()));
                        }
                    }
                    request = upper_requests.recv() => {
                        let request = request.unwrap();
                        let start = StateRequest::decode(request.payload.as_slice()).unwrap().start;
                        starts.1.push(start.clone());
                        // The upper peer's first answer waits for the lower peer's next request:
                        // while it is in flight, the lower peer is the only free one, so the
                        // lower interval's rest goes to it.
                        match lower_held.take() {
                            Some((lower, from)) => {
                                upper_held = Some((request, start));
                                answer(lower, Ok(response(&source, &from, 1).encode_to_vec()));
                            }
                            None => answer(
                                request,
                                Ok(response(&source, &start, usize::MAX).encode_to_vec()),
                            ),
                        }
                    }
                }
            }
        }
        assert_eq!(starts.0[0], Vec::<Vec<u8>>::new());
        assert_eq!(starts.1[0], vec![vec![0x80]]);
        assert!(starts.0.len() > 1);
        assert!(starts.0.iter().all(|start| {
            start
                .first()
                .is_none_or(|key| key.as_slice() < [0x80].as_slice())
        }));
        let completed = reception.complete().unwrap();
        let received = completed;
        assert_eq!(
            received.storage(&63u32.to_be_bytes()).unwrap(),
            Some(vec![42; 128])
        );
        assert_eq!(
            received.pairs(Default::default()).unwrap().count(),
            source.pairs(Default::default()).unwrap().count()
        );
    })
    .await
    .unwrap();
}

/// A known state server's transient refusals cannot cause the SDK's third-request ban.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn known_archive_peer_is_not_sent_a_third_identical_request() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (_directory, store, _) = starting();
        let header = store.chain().genesis().clone();
        let genesis = header.hash();
        let id = ProtocolId::from("execution-test");
        let protocol = protocol(&id, &genesis, None);
        let peer_config = config(genesis);
        let requests = peer_config.1;
        let peer = request_peer(&genesis, &[], peer_config.0);
        let receiver = request_peer(&genesis, &[&peer], config(genesis).0);
        connect(&receiver, &peer, &protocol.0, &requests).await;
        let connected = Mutex::new(BTreeMap::from([(peer.network().local_peer_id(), None)]));
        let mut served = BTreeSet::from([peer.network().local_peer_id()]);
        let mut reception =
            Reception::new(Pool::new(&store, header, RECEPTION_CACHE_BYTES).unwrap());
        let received = {
            let counts = Arc::new(shukuzo_store::execution::Requests::open(Arc::clone(&store), crate::service::STATE_REQUEST_CACHE_BYTES).unwrap());
            let (stop, mut stopped) = tokio::sync::watch::channel(false);
            let mut peers = Peers {
                network: receiver.network(),
                protocol,
                connected: &connected,
                served: &mut served,
                parallel: 1,
            };
            let mut receiving = Box::pin(reception.run(&counts, &mut peers, &mut stopped, &|| false));
            let mut received = Vec::new();
            loop {
                tokio::select! {
                    result = &mut receiving => { panic!("exhaustion discarded the reception: {result:?}") },
                    request = requests.recv() => {
                        let request = request.unwrap();
                        received.push(StateRequest::decode(request.payload.as_slice()).unwrap());
                        assert!(received.len() <= 2);
                        answer(request, Err(()));
                        if received.len() == 2 { break; }
                    }
                }
            }
            assert_eq!(receiving.await.unwrap(), Ran::Exhausted);
            // A later run keeps the cursor and sends no third identical request.
            assert_eq!(
                reception.run(&counts, &mut peers, &mut stopped, &|| false).await.unwrap(),
                Ran::Exhausted
            );
            assert_matches!(requests.try_recv(), Err(async_channel::TryRecvError::Empty));
            drop(stop);
            received
        };
        assert_eq!(received.len(), 2);
        assert_eq!(received[0], received[1]);
        assert_eq!(reception.intervals.len(), 1);
        assert!(reception.intervals[&0].cursor.is_empty());
    })
    .await
    .unwrap();
}

/// A missing authenticated boundary waits without sending a network request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receive_waits_for_unknown_boundary_before_request() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (_directory, store, _) = starting();
        let genesis = store.chain().genesis_hash();
        let peer_config = config(genesis);
        let protocol = peer_config.0.protocol_name().clone();
        let requests = peer_config.1;
        let peer = request_peer(&genesis, &[], peer_config.0);
        let receiver = request_peer(&genesis, &[&peer], config(genesis).0);
        connect(&receiver, &peer, &protocol, &requests).await;
        let connected = Mutex::new(BTreeMap::from([(peer.network().local_peer_id(), None)]));
        let mut served = BTreeSet::new();
        let number = store.chain().blocks_per_file() - 1;
        let (scheduler, reservation) = scheduled(&store, number);
        let receiving = receive(store, reservation, &receiver, [&peer], protocol, &connected, &mut served);
        tokio::select! {
            result = receiving => assert!(matches!(result, Err(crate::execution::ExecutionError::State { block, .. }) if block == number)),
            request = requests.recv() => panic!("requested state for an unknown boundary: {}", request.unwrap().payload.len()),
        }
        assert_eq!(scheduler.status().waiting, 1);
        assert_eq!(scheduler.status().refused, []);
    }).await.unwrap();
}

fn scheduled(
    store: &Store,
    parent: u32,
) -> (crate::execution::Scheduler, crate::execution::Reservation) {
    let end = if parent == 0 {
        store.chain().blocks_per_file() - 1
    } else {
        parent + store.chain().blocks_per_file()
    };
    let scheduler = crate::execution::Scheduler::new(
        core::num::NonZeroUsize::new(1).unwrap(),
        crate::execution::Span::new(store.chain(), parent, end).unwrap(),
        Arc::clone(store.chain()),
    );
    let header = shukuzo_test_support::history::header(parent, H256::zero(), H256::zero());
    let child = shukuzo_test_support::history::child(&header, H256::zero());
    scheduler.available(&[[header, child]]);
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    (scheduler, reservation)
}

/// Even a locally selected best header must be refused before requesting state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receive_waits_for_finalized_boundary_before_request() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (_directory, store, _) = starting();
        let number = store.chain().blocks_per_file() - 1;
        let header = shukuzo_test_support::history::header(number, store.chain().genesis_hash(), store.chain().genesis().state_root);
        let mut operation = store.begin_operation().unwrap();
        operation.set_block_data(header.clone(), None, None, None, NewBlockState::Best).unwrap();
        store.commit_operation(operation).unwrap();
        assert_eq!(sp_blockchain::HeaderBackend::hash(&*store, number).unwrap(), Some(header.hash()));
        assert_eq!(sp_blockchain::HeaderBackend::info(&*store).finalized_number, 0);
        let genesis = store.chain().genesis_hash();
        let peer_config = config(genesis);
        let protocol = peer_config.0.protocol_name().clone();
        let requests = peer_config.1;
        let peer = request_peer(&genesis, &[], peer_config.0);
        let receiver = request_peer(&genesis, &[&peer], config(genesis).0);
        connect(&receiver, &peer, &protocol, &requests).await;
        let connected = Mutex::new(BTreeMap::from([(peer.network().local_peer_id(), None)]));
        let mut served = BTreeSet::new();
        let (scheduler, reservation) = scheduled(&store, number);
        let receiving = receive(store, reservation, &receiver, [&peer], protocol, &connected, &mut served);
        tokio::select! {
            result = receiving => assert!(matches!(result, Err(crate::execution::ExecutionError::State { block, .. }) if block == number)),
            request = requests.recv() => panic!("requested unfinalized state: {}", request.unwrap().payload.len()),
        }
        assert_eq!(scheduler.status().waiting, 1);
        assert_eq!(scheduler.status().refused, []);
    }).await.unwrap();
}

/// An unavailable starting boundary releases its reservation without a refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receive_error_releases_reserved_boundary() {
    let (_directory, store, _) = starting();
    let number = store.chain().blocks_per_file() - 1;
    let (scheduler, reservation) = scheduled(&store, number);
    let config = config(store.chain().genesis_hash());
    let protocol = config.0.protocol_name().clone();
    let receiver = request_peer(&store.chain().genesis_hash(), &[], config.0);
    let result = receive(
        store,
        reservation,
        &receiver,
        [],
        protocol,
        &Mutex::new(BTreeMap::new()),
        &mut BTreeSet::new(),
    )
    .await;
    assert!(result.is_err());
    let status = scheduler.status();
    assert_eq!(status.receiving, 0);
    assert_eq!(status.waiting, 1);
    assert_eq!(status.refused, []);
}

/// Cancelling a real request returns its boundary to Waiting, with no deterministic refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receive_cancellation_returns_reservation_to_waiting() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (_directory, store, _) = starting();
        let genesis = store.chain().genesis_hash();
        let peer_config = config(genesis);
        let protocol = peer_config.0.protocol_name().clone();
        let requests = peer_config.1;
        let peer = request_peer(&genesis, &[], peer_config.0);
        let receiver = request_peer(&genesis, &[&peer], config(genesis).0);
        connect(&receiver, &peer, &protocol, &requests).await;
        let (scheduler, reservation) = scheduled(&store, 0);
        let connected = Mutex::new(BTreeMap::from([(peer.network().local_peer_id(), None)]));
        let mut served = BTreeSet::new();
        let mut receiving = Box::pin(receive(
            store,
            reservation,
            &receiver,
            [&peer],
            protocol,
            &connected,
            &mut served,
        ));
        let request = tokio::select! {
            request = requests.recv() => request.unwrap(),
            _ = &mut receiving => panic!("reception completed before cancellation"),
        };
        assert_eq!(scheduler.status().receiving, 1);
        drop(receiving);
        drop(request);
        assert_eq!(scheduler.status().waiting, 1);
        assert_eq!(scheduler.status().receiving, 0);
        assert_eq!(scheduler.status().refused, []);
        assert_eq!(scheduler.reserve(Connection::Connected).unwrap().span().parent(), 0);
    })
    .await
    .unwrap();
}

/// Only a root mismatch refuses reception; a task failure releases its reservation.
#[tokio::test]
async fn receive_completion_distinguishes_root_and_task_errors() {
    let (_directory, store, _) = open();
    let task = tokio::spawn(core::future::pending::<()>());
    task.abort();
    let task = wait::completed("the reception task ends", task).await.unwrap_err();
    assert!(task.is_cancelled());
    for error in [
        crate::execution::ExecutionError::State {
            block: 0,
            source: Box::new(sp_blockchain::Error::InvalidStateRoot),
        },
        crate::execution::ExecutionError::Task(task),
    ] {
        let root = matches!(
            &error,
            crate::execution::ExecutionError::State { source, .. }
                if matches!(**source, sp_blockchain::Error::InvalidStateRoot)
        );
        let (scheduler, reservation) = scheduled(&store, 0);
        assert!(received(reservation, Err(error), Duration::ZERO).is_err());
        let status = scheduler.status();
        assert_eq!(status.receiving, 0);
        assert_eq!(status.waiting, usize::from(!root));
        if root {
            assert_eq!(status.refused[0].block, 0);
            assert_ne!(status.refused[0].cause, "");
        } else {
            assert_eq!(status.refused, []);
        }
        assert_eq!(scheduler.reserve(Connection::Connected).is_none(), root);
    }
}

/// A floor past the target cancels an in-flight reception without spending another request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn obsolete_reception_stops_at_the_floor_change() {
    let (_directory, store, _) = starting();
    let genesis = store.chain().genesis_hash();
    let (configuration, inbound) = config(genesis);
    let protocol = configuration.protocol_name().clone();
    let peer = request_peer(&genesis, &[], configuration);
    let receiver = request_peer(&genesis, &[&peer], config(genesis).0);
    connect(&receiver, &peer, &protocol, &inbound).await;
    let connected = Mutex::new(BTreeMap::from([(peer.network().local_peer_id(), None)]));
    let mut served = BTreeSet::new();
    let (scheduler, reservation) = scheduled(&store, 0);
    let end = reservation.span().end();
    let counts = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let receiving = crate::execution::state::receive(
        store,
        reservation,
        counts,
        stopped,
        Peers {
            network: receiver.network(),
            protocol: (protocol, config(genesis).0.request_timeout),
            connected: &connected,
            served: &mut served,
            parallel: 1,
        },
    );
    tokio::pin!(receiving);
    let request = wait::value(
        "the reception issues the request held by the peer",
        shukuzo_test_utils::process::PROGRESS,
        || "no request received".to_owned(),
        async {
            tokio::select! {
                biased;
                error = died(&receiver, [&peer]) => error,
                result = receiving.as_mut() => format!(
                    "reception ended before its response was held: {:?}",
                    result.map(|received| received.is_some())
                ),
            }
        },
        inbound.recv(),
    )
    .await
    .unwrap();
    scheduler.floor(end + 1, end, &[]);
    let _ = stop.send_replace(false);
    assert!(matches!(futures::poll!(&mut receiving), core::task::Poll::Ready(Ok(None))));
    assert_eq!(scheduler.status().receiving, 0);
    assert_eq!(scheduler.status().waiting, 0);
    drop(request);
}

#[test]
fn state_proof_refusals_match_sdk_without_advancing_the_cursor() {
    let mut source = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let child = ChildInfo::new_default(b"a");
    source.insert(
        [
            (None, vec![(b"z".to_vec(), Some(vec![1; 128]))]),
            (
                Some(child.clone()),
                vec![
                    (b"a".to_vec(), Some(vec![2; 128])),
                    (b"b".to_vec(), Some(vec![3; 128])),
                    (b"c".to_vec(), Some(vec![4; 128])),
                ],
            ),
            (Some(ChildInfo::new_default(b"b")), vec![(b"a".to_vec(), Some(vec![5; 128]))]),
        ],
        StateVersion::V1,
    );
    let root = *source.root();
    let header = shukuzo_test_support::history::header(1, H256::zero(), root);
    let mut sync = StateSync::<Block, _>::new(Arc::new(Checking), header, None, None, false);
    let mut other = sp_state_machine::new_in_mem::<BlakeTwo256>();
    other.insert([(None, vec![(b"other".to_vec(), Some(vec![7]))])], StateVersion::V1);
    assert_ne!(root, *other.root());
    for (case, invalid) in [
        ("empty", StateResponse::default()),
        ("encoding", StateResponse { proof: vec![0xFF], entries: Vec::new() }),
        ("root", response(&other, &[], usize::MAX)),
    ] {
        let cursor = Cursor::from_vec(sync.next_request().start);
        let refused = verify(&root, &invalid, &cursor);
        assert!(
            matches!(
                (case, &refused),
                ("empty", Err(ResponseFault::Empty))
                    | ("encoding", Err(ResponseFault::Proof(_)))
                    | ("root", Err(ResponseFault::Nodes(_)))
            ),
            "{case}"
        );
        assert!(matches!(sync.import(invalid), ImportResult::BadResponse));
        assert_eq!(sync.next_request().start, cursor.to_vec());
    }

    for _ in 0..8 {
        let start = sync.next_request().start;
        if start.len() == 2 {
            break;
        }
        assert!(matches!(sync.import(response(&source, &start, 1)), ImportResult::Continue));
    }
    let cursor = Cursor::from_vec(sync.next_request().start);
    assert_eq!(cursor.len(), 2);
    assert_eq!(cursor[0], child.prefixed_storage_key().to_vec());
    let proof = sp_state_machine::prove_read_on_trie_backend(&source, [b"z".as_slice()])
        .unwrap()
        .into_compact_proof::<BlakeTwo256>(root)
        .unwrap();
    let invalid = StateResponse { proof: proof.encode(), entries: Vec::new() };
    assert!(matches!(verify(&root, &invalid, &cursor), Err(ResponseFault::Range(_))));
    assert!(matches!(sync.import(invalid), ImportResult::BadResponse));
    assert_eq!(sync.next_request().start, cursor.to_vec());
    let valid = response(&source, &cursor, usize::MAX);
    assert!(matches!(verify(&root, &valid, &cursor), Ok(Ok((Reached::End, _)))));
    assert!(matches!(sync.import(valid), ImportResult::Import(..)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_response_penalties_preserve_unrelated_peers_and_received_progress() {
    assert_matches!(StateResponse::decode([0xFF].as_slice()), Err(_));
    let (_directory, store, _) = open();
    let genesis = store.chain().genesis_hash();
    let configuration = config(genesis);
    let protocol = configuration.0.protocol_name().clone();
    let receiver = request_peer(&genesis, &[], configuration.0);
    let peer = PeerId::random();
    let honest = PeerId::random();
    let measured = Duration::from_millis(9);
    let mut source = sp_state_machine::new_in_mem::<BlakeTwo256>();
    source.insert(
        [(
            None,
            [b"a", b"b", b"c"]
                .into_iter()
                .map(|key| (key.to_vec(), Some(vec![key[0]; 128])))
                .collect::<Vec<_>>(),
        )],
        StateVersion::V1,
    );
    let root = *source.root();
    let header = shukuzo_test_support::history::header(1, genesis, root);
    let prefix = response(&source, &[], 1);
    let size = prefix.encoded_len() as u64;
    for (reply, penalty) in [
        (
            Reply::Fault(ResponseFault::Message(prost_sdk::DecodeError::new("bad response"))),
            BAD_RESPONSE,
        ),
        (Reply::Fault(ResponseFault::Empty), BAD_STATE),
        (Reply::Fault(ResponseFault::Stalled), BAD_STATE),
    ] {
        let connected = Mutex::new(BTreeMap::from([(peer, Some(measured)), (honest, None)]));
        let before = receiver.network().peer_reputation(&peer);
        let mut served = BTreeSet::new();
        let mut peers = Peers {
            network: receiver.network(),
            protocol: (protocol.clone(), config(genesis).0.request_timeout),
            connected: &connected,
            served: &mut served,
            parallel: 1,
        };
        let pool = Pool::new(&store, header.clone(), RECEPTION_CACHE_BYTES).unwrap();
        let mut reception = Reception::new(pool);
        let (verified, rows) = verify(&root, &prefix, &Cursor::new()).unwrap().unwrap();
        assert!(matches!(&verified, Reached::At(_)));
        reception.intervals.get_mut(&0).unwrap().peer = Some(honest);
        reception
            .answered(
                Answer {
                    interval: 0,
                    start: Cursor::new(),
                    peer: honest,
                    elapsed: measured,
                    reply: Ok(Reply::Verified((verified, rows, size))),
                },
                &mut peers,
            )
            .await
            .unwrap();
        let cursor = reception.intervals[&0].cursor.clone();
        assert!(!cursor.is_empty());
        let progress = *reception.progress().borrow();
        assert!(progress.percent > 0);
        assert_eq!(progress.bytes, size);
        assert!(progress.bytes > 0);
        reception.intervals.get_mut(&0).unwrap().peer = Some(peer);
        reception
            .answered(
                Answer {
                    interval: 0,
                    start: cursor.clone(),
                    peer,
                    elapsed: Duration::from_millis(1),
                    reply: Ok(reply),
                },
                &mut peers,
            )
            .await
            .unwrap();
        assert_eq!(receiver.network().peer_reputation(&peer), before + penalty.value);
        assert_eq!(receiver.network().peer_reputation(&honest), 0);
        assert_eq!(reception.excluded, BTreeSet::from([peer]));
        let interval = &reception.intervals[&0];
        assert_eq!(interval.cursor, cursor);
        assert!(interval.proven.is_none());
        assert!(interval.peer.is_none());
        assert_eq!(*reception.progress().borrow(), progress);
        assert_eq!(connected.lock()[&peer], Some(measured));
        assert_eq!(connected.lock()[&honest], Some(measured));
        assert_eq!(served, BTreeSet::from([honest]));
        assert_eq!(reception.assign(&connected.lock()), Some((0, honest)));
        assert!(reception.assign(&BTreeMap::from([(peer, Some(measured))])).is_none());
    }
}
