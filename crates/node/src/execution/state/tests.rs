use core::assert_matches;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::{Compact, Decode as _, Encode};
use parking_lot::Mutex;
use prost_sdk::Message as _;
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
use shukuzo_test_support::network::Peer;
use shukuzo_test_utils::wait;
use sp_core::{H256, Pair as _};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, InMemoryBackend, KeyValueStorageLevel, TrieBackendBuilder};
use sp_storage::{ChildInfo, StateVersion, Storage};
use sp_trie::StorageProof;

use crate::execution::state::{
    self, Answer, Cursor, Interval, Peers, Reached, Reception, Reply, ResponseFault,
};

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
        matches!(
            state::verify(&H256::zero(), &response, &Cursor::new(), 0),
            Ok(Reply::Fault(ResponseFault::Proof))
        ),
        "proof allocation reached trie-node verification"
    );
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
    let connected = Mutex::new(BTreeMap::from([(peer, crate::request::Peer::Unasked)]));
    let peers = Peers {
        network: receiver.network(),
        protocol: state::protocol(&ProtocolId::from("execution-test"), &header.hash(), None),
        known: &connected,
        parallel: 1,
    };
    let timeout = peers.protocol.1;
    let mut reception =
        Reception::new(Pool::try_new(&store, header, state::RECEPTION_CACHE_BYTES).unwrap());
    let (interval, selected, _) = reception.assign(&connected.lock()).unwrap();
    assert_eq!(selected, peer);
    for (failure, elapsed, retry) in [
        (RequestFailure::Network(OutboundFailure::Timeout), Duration::from_secs(20), true),
        (RequestFailure::NotConnected, Duration::ZERO, false),
    ] {
        reception.intervals.get_mut(&interval).unwrap().peer = Some(peer);
        reception
            .answered(
                Answer {
                    interval,
                    start: Cursor::new(),
                    peer,
                    elapsed,
                    reply: Ok(Reply::Silent(failure)),
                },
                &peers,
            )
            .await
            .unwrap();
        assert!(reception.assign(&connected.lock()).is_none());
        if retry {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(3600)).await;
            assert_eq!(reception.assign(&connected.lock()), Some((interval, peer, Vec::new())));
            tokio::time::resume();
        }
    }
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    drop(stop);
    assert_matches!(
        reception.run(&counts, &peers, &mut stopped).await,
        Err(crate::warp::WarpError::Stopped)
    );
    let (_wake, mut wake) = tokio::sync::watch::channel(false);
    let result = {
        let mut running = Box::pin(reception.run(&counts, &peers, &mut wake));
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
    assert!(!result);
    assert_eq!(counts.count(&peer.to_bytes(), &block, &[]).unwrap(), 2);
}

async fn receive<const N: usize>(
    store: Arc<Store>,
    receiver: &Peer,
    serving: [&Peer; N],
    protocol: ProtocolName,
    connected: &Mutex<BTreeMap<PeerId, crate::request::Peer>>,
) -> shukuzo_store::execution::Completed {
    let header = store.chain().genesis().clone();
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let timeout = config(store.chain().genesis_hash()).0.request_timeout;
    let (_stop, mut stopped) = tokio::sync::watch::channel(false);
    let mut reception =
        Reception::new(Pool::try_new(&store, header, state::RECEPTION_CACHE_BYTES).unwrap());
    let peers = Peers {
        network: receiver.network(),
        protocol: (protocol, timeout),
        known: connected,
        parallel: 1,
    };
    let result = wait::value(
        "the starting state is received",
        shukuzo_test_utils::process::PROGRESS,
        || format!("connected peers: {:?}", connected.lock()),
        shukuzo_test_support::network::died(receiver, serving),
        reception.run(&requests, &peers, &mut stopped),
    )
    .await
    .unwrap();
    assert!(result);
    reception.complete().unwrap()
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
    top.extend((0_u32..64).map(|key| (key.to_be_bytes().to_vec(), vec![42; 128])));
    let root = <BlakeTwo256 as sp_runtime::traits::Hash>::trie_root(top.clone(), StateVersion::V1);
    let header = shukuzo_test_support::history::header(0, H256::zero(), root);
    let key =
        sp_consensus_grandpa::AuthorityPair::from_seed(&shukuzo_test_support::generated::SEED);
    let mut fork = shukuzo_test_support::spec::fork(0, (header.hash(), 0));
    fork.authorities = vec![(key.public().into(), 1)];
    let document = shukuzo_test_support::spec::document("execution-state", top, &[fork]);
    let (chain, storage) = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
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
    let rows = shukuzo_store::genesis::rows(storage.clone(), StateVersion::V1);
    shukuzo_store::testing::bootstrap(&store, rows, &finalized);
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
        shukuzo_test_support::network::died(receiver, [peer]),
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
        let mut main = (0_u32..48)
            .map(|key| (key.to_be_bytes().to_vec(), Some(vec![7; 64])))
            .collect::<Vec<_>>();
        main.push((b"old".to_vec(), Some(vec![1; 64])));
        let children = (0_u8..16).map(|key| (vec![key], Some(vec![2; 64]))).collect::<Vec<_>>();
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
        let pool = Pool::try_new(&store, header.clone(), state::RECEPTION_CACHE_BYTES).unwrap();
        let mut sync =
            StateSync::<Block, _>::new(Arc::new(Checking), header.clone(), None, None, false);
        let mut cursor = Cursor::new();
        let mut requests = 0;
        let imported = loop {
            let start = sync.next_request().start;
            assert_eq!(start, cursor.to_vec());
            let response = response(&source, &start, 1);
            let Ok(Reply::Verified(verified)) = state::verify(&root, &response, &cursor, 0) else {
                panic!("valid SDK proof refused")
            };
            let (verified, rows, _) = *verified;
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
    assert_eq!(child.split(&BTreeSet::from([b"n".to_vec()])), None);
}

/// With every slot busy, the first interval's verified overshoot is recorded on each busy
/// interval it passes: they cannot split, and each settles on the proven
/// place when its own answer arrives, whether that answer is shorter or failed. Rows already
/// written below a frontier are not written again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overshoot_is_proven_on_busy_intervals() {
    let (_directory, store, _) = open();
    let header = store.chain().genesis().clone();
    let mut reception =
        Reception::new(Pool::try_new(&store, header, state::RECEPTION_CACHE_BYTES).unwrap());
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
                (*id, interval.frontier(), interval.finished(), interval.exhausted.len())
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
    assert!([1, 2].iter().all(|id| reception.intervals[id].split(&reception.subtrees).is_none()));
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

/// A cursor, an end and the expected split key.
type Case<'case> = (&'case [&'case [u8]], Option<&'case [u8]>, Option<&'case [u8]>);

/// Splits partition `(cursor, end]` at the start of a subtree strictly inside, the middle one of the
/// shortest; without one, or in a child, there is no split.
#[test]
fn interval_split_partitions_at_the_largest_subtrees() {
    let interval = |cursor: &[&[u8]], end: Option<&[u8]>| {
        Interval::new(cursor.iter().map(|key| key.to_vec()).collect(), end.map(<[u8]>::to_vec))
    };
    let mut subtrees: BTreeSet<_> = (1..16).map(|nibble| vec![nibble << 4]).collect();
    subtrees.extend([[0x10, 0x05], [0x12, 0x30], [0x12, 0x40]].map(Vec::from));
    let cases: [Case<'_>; 9] = [
        (&[], None, Some(&[0x80])),
        (&[&[0x26, 0xAA]], None, Some(&[0x90])),
        (&[&[0x80]], None, Some(&[0xC0])),
        (&[&[0xF0]], None, None),
        (&[&[0x0F]], Some(&[0x20]), Some(&[0x10])),
        (&[&[0x10]], Some(&[0x20]), Some(&[0x12, 0x30])),
        (&[&[0x12, 0x30]], Some(&[0x20]), Some(&[0x12, 0x40])),
        (&[&[0x12, 0x30]], Some(&[0x12, 0x40]), None),
        (&[&[0x10], &[0x01]], Some(&[0x20]), None),
    ];
    for (cursor, end, expected) in cases {
        let split = interval(cursor, end).split(&subtrees).map(|(_, _, key)| key);
        assert_eq!(split.as_deref(), expected, "{cursor:?} {end:?}");
    }
    let order = |cursor: &[u8], end| {
        let (length, count, _) = interval(&[cursor], end).split(&subtrees).unwrap();
        (length, count)
    };
    assert!(order(&[0x26], None) < order(&[0x80], None));
    assert!(order(&[0xE0], None) < order(&[0x10], Some(&[0x20])));
    assert!(interval(&[&[0x18]], Some(&[0x18])).finished());
    assert!(!interval(&[&[0x18], &[0x01]], Some(&[0x18])).finished());
    assert!(interval(&[&[0x19], &[0x01]], Some(&[0x18])).finished());
    assert!(!interval(&[&[0x17]], Some(&[0x18])).finished());
    assert!(!interval(&[&[0xFF]], None).finished());
}

/// Two state peers, the first asked before the second even where both failed, and a node connected
/// to them.
async fn two_peers(
    genesis: H256,
) -> (
    ProtocolName,
    Peer,
    async_channel::Receiver<IncomingRequest>,
    Peer,
    async_channel::Receiver<IncomingRequest>,
    Peer,
    Mutex<BTreeMap<PeerId, crate::request::Peer>>,
) {
    let protocol = config(genesis).0.protocol_name().clone();
    let mut peers = [(); 2].map(|()| {
        let (config, requests) = config(genesis);
        (shukuzo_test_support::network::request_peer(&genesis, &[], config), requests)
    });
    peers.sort_by_key(|(peer, _)| peer.network().local_peer_id());
    let [(first, first_requests), (second, second_requests)] = peers;
    let receiver = shukuzo_test_support::network::request_peer(
        &genesis,
        &[&first, &second],
        config(genesis).0,
    );
    connect(&receiver, &first, &protocol, &first_requests).await;
    connect(&receiver, &second, &protocol, &second_requests).await;
    let connected = Mutex::new(BTreeMap::from([
        (first.network().local_peer_id(), crate::request::Peer::Unasked),
        (second.network().local_peer_id(), crate::request::Peer::Failed),
    ]));
    (protocol, first, first_requests, second, second_requests, receiver, connected)
}

/// One bad peer serves a prefix, refuses transiently, then fails its proof; the honest peer resumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_state_sync_keeps_its_cursor_after_refusal_and_bad_peer() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (_directory, store, source) = starting();
        let header = store.chain().genesis().clone();
        let genesis = header.hash();
        let (protocol, bad, bad_requests, honest, honest_requests, receiver, connected) =
            two_peers(genesis).await;
        let before = sp_blockchain::HeaderBackend::info(&*store);
        let head = store.head();
        let receiving = receive(Arc::clone(&store), &receiver, [&bad, &honest], protocol, &connected);
        tokio::pin!(receiving);
        let mut cursors = Vec::new();
        let mut honest_count = 0;
        let received = loop {
            tokio::select! {
                result = &mut receiving => break result,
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
        assert_eq!(cursors.len(), 3);
        assert_eq!(honest_count, 1);
        assert_ne!(cursors[0], cursors[1]);
        assert_eq!(cursors[1], cursors[2]);
        assert!(receiver.network().peer_reputation(&bad.network().local_peer_id()) < -(1 << 28));
        assert_eq!(receiver.network().peer_reputation(&honest.network().local_peer_id()), 0);
        assert_eq!(received.header(), &header);
        assert_eq!(received.storage_root(core::iter::empty(), StateVersion::V1).0, header.state_root);
        assert_eq!(received.storage(&42_u32.to_be_bytes()).unwrap(), Some(vec![42; 128]));
        let after = sp_blockchain::HeaderBackend::info(&*store);
        assert_eq!(before.best_hash, after.best_hash);
        assert_eq!(before.finalized_hash, after.finalized_hash);
        assert_eq!(store.head(), head);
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
        let (protocol, _lower, lower_requests, _upper, upper_requests, receiver, connected) =
            two_peers(genesis).await;
        let counts = Arc::new(
            shukuzo_store::execution::Requests::open(
                Arc::clone(&store),
                crate::service::STATE_REQUEST_CACHE_BYTES,
            )
            .unwrap(),
        );
        let (_stop, mut stopped) = tokio::sync::watch::channel(false);
        let mut reception =
            Reception::new(Pool::try_new(&store, header.clone(), state::RECEPTION_CACHE_BYTES).unwrap());
        let peers = Peers {
            network: receiver.network(),
            protocol: (protocol, config(genesis).0.request_timeout),
            known: &connected,
            parallel: 2,
        };
        let mut starts = (Vec::new(), Vec::new());
        {
            let mut lower_held: Option<(IncomingRequest, Vec<Vec<u8>>)> = None;
            let mut upper_held: Option<(IncomingRequest, Vec<Vec<u8>>)> = None;
            let receiving = reception.run(&counts, &peers, &mut stopped);
            tokio::pin!(receiving);
            loop {
                tokio::select! {
                    result = &mut receiving => { assert!(result.unwrap()); break; }
                    request = lower_requests.recv() => {
                        let request = request.unwrap();
                        let start = StateRequest::decode(request.payload.as_slice()).unwrap().start;
                        starts.0.push(start.clone());
                        // The first answer waits until both halves are requested.
                        if starts.0.len() == 1 {
                            lower_held = Some((request, start));
                        } else {
                            answer(request, Ok(response(&source, &start, 1).encode_to_vec()));
                            if let Some((request, start)) = upper_held.take() {
                                answer(request, Ok(response(&source, &start, usize::MAX).encode_to_vec()));
                            }
                        }
                    }
                    request = upper_requests.recv() => {
                        let request = request.unwrap();
                        let start = StateRequest::decode(request.payload.as_slice()).unwrap().start;
                        starts.1.push(start.clone());
                        // The upper peer's first answer waits for the lower peer's next request:
                        // while it is in flight, the lower peer is the only free one, so the
                        // lower interval's rest goes to it.
                        if starts.0.len() < 2 {
                            upper_held = Some((request, start));
                        } else {
                            answer(request, Ok(response(&source, &start, usize::MAX).encode_to_vec()));
                        }
                    }
                }
                if upper_held.is_some() && let Some((request, start)) = lower_held.take() {
                    answer(request, Ok(response(&source, &start, 1).encode_to_vec()));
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
            received.storage(&63_u32.to_be_bytes()).unwrap(),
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
        let protocol = state::protocol(&id, &genesis, None);
        let peer_config = config(genesis);
        let requests = peer_config.1;
        let peer = shukuzo_test_support::network::request_peer(&genesis, &[], peer_config.0);
        let receiver = shukuzo_test_support::network::request_peer(&genesis, &[&peer], config(genesis).0);
        connect(&receiver, &peer, &protocol.0, &requests).await;
        let connected = Mutex::new(BTreeMap::from([(peer.network().local_peer_id(), crate::request::Peer::Served { latency: Duration::ZERO, allowed: 1, full: false })]));
        let mut reception =
            Reception::new(Pool::try_new(&store, header, state::RECEPTION_CACHE_BYTES).unwrap());
        let received = {
            let counts = Arc::new(shukuzo_store::execution::Requests::open(Arc::clone(&store), crate::service::STATE_REQUEST_CACHE_BYTES).unwrap());
            let (stop, mut stopped) = tokio::sync::watch::channel(false);
            let peers = Peers {
                network: receiver.network(),
                // reason: the hold after the second refusal lasts as long as a request may.
                protocol: (protocol.0, Duration::from_millis(1)),
                known: &connected,
                parallel: 1,
            };
            let mut receiving = Box::pin(reception.run(&counts, &peers, &mut stopped));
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
            assert!(!receiving.await.unwrap());
            // A later run keeps the cursor and sends no third identical request.
            assert!(!reception.run(&counts, &peers, &mut stopped).await.unwrap());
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

/// A peer that served the state is asked again however often it refuses, from starts it was sent at
/// most twice, and no key is lost. One whose answers end before the cursor is given up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_served_is_asked_from_earlier_starts() {
    let (_directory, store, _) = open();
    let keys: [&[u8]; 9] =
        [&[], &[0], &[0; 4], &[0, 1], &[7], &[7, 0], &[7, 0, 0, 0], &[7, 0, 0, 1], &[7, 1]];
    let rows = keys.map(|key| (key.to_vec(), Some([&[1; 40], key].concat()))).to_vec();
    let child = ChildInfo::new_default(b"child");
    let mut source = sp_state_machine::new_in_mem::<BlakeTwo256>();
    source.insert(
        [(None, rows.clone()), (Some(child.clone()), rows[1..].to_vec())],
        StateVersion::V1,
    );
    let header =
        shukuzo_test_support::history::header(1, store.chain().genesis_hash(), *source.root());
    let genesis = store.chain().genesis_hash();
    let (protocol, _) = state::protocol(&ProtocolId::from("execution-test"), &genesis, None);
    let (serving, requests) = config(genesis);
    let peer = shukuzo_test_support::network::request_peer(&genesis, &[], serving);
    let receiver =
        shukuzo_test_support::network::request_peer(&genesis, &[&peer], config(genesis).0);
    connect(&receiver, &peer, &protocol, &requests).await;
    let id = peer.network().local_peer_id();
    let known = Mutex::new(BTreeMap::from([(id, crate::request::Peer::Unasked)]));
    let peers = Peers {
        network: receiver.network(),
        // reason: the hold after a refusal lasts as long as a request may.
        protocol: (protocol, Duration::from_millis(1)),
        known: &known,
        parallel: 1,
    };
    let (_wake, mut wake) = tokio::sync::watch::channel(false);
    for (limit, complete) in [(1_000, true), (1, false)] {
        let (_directory, counted, _) = open();
        let counts = Arc::new(
            shukuzo_store::execution::Requests::open(
                counted,
                crate::service::STATE_REQUEST_CACHE_BYTES,
            )
            .unwrap(),
        );
        let mut reception = Reception::new(
            Pool::try_new(&store, header.clone(), state::RECEPTION_CACHE_BYTES).unwrap(),
        );
        let mut starts = Vec::new();
        let received = {
            let receiving = reception.run(&counts, &peers, &mut wake);
            tokio::pin!(receiving);
            loop {
                tokio::select! {
                    received = &mut receiving => break received.unwrap(),
                    request = requests.recv() => {
                        let request = request.unwrap();
                        let start = StateRequest::decode(request.payload.as_slice()).unwrap().start;
                        let sent = starts.iter().filter(|sent| **sent == start).count();
                        assert!(sent < 2, "{start:?} was sent a third time");
                        let result = if starts.len() % 5 == 0 {
                            Ok(response(&source, &start, limit).encode_to_vec())
                        } else {
                            Err(())
                        };
                        starts.push(start);
                        answer(request, result);
                    }
                }
            }
        };
        assert_eq!(received, complete, "{starts:?}");
        if !complete {
            continue;
        }
        assert!(starts.len() > 10, "{starts:?}");
        let received = reception.complete().unwrap();
        for child in [None, Some(&child)] {
            let args = || {
                let mut args = sp_state_machine::IterArgs::default();
                args.child_info = child.cloned();
                args
            };
            assert_eq!(
                received.pairs(args()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
                source.pairs(args()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
            );
        }
    }
}

/// The starts before one, each sent at most twice, end at the first key of the state.
#[tokio::test]
async fn the_starts_before_a_start_end_at_the_first_key() {
    let (_directory, store, _) = open();
    let peer = PeerId::random();
    let header = store.chain().genesis().clone();
    let mut reception =
        Reception::new(Pool::try_new(&store, header, state::RECEPTION_CACHE_BYTES).unwrap());
    let _ = reception.served.insert(peer);
    let counts = Arc::new(
        shukuzo_store::execution::Requests::open(store, crate::service::STATE_REQUEST_CACHE_BYTES)
            .unwrap(),
    );
    for cursor in [vec![vec![0x80]], vec![vec![7; 40], vec![1, 0]]] {
        let mut starts = Vec::new();
        while let Some(start) = reception.start(&counts, &peer, cursor.clone()).await.unwrap() {
            starts.push(start);
            assert!(starts.len() < 200, "{:?}", starts.last());
        }
        assert_eq!(starts[0], cursor);
        assert!(
            starts
                .iter()
                .rev()
                .is_sorted_by_key(|start| { Reached::At(Cursor::from_vec(start.clone())) })
        );
    }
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
        let refused = state::verify(&root, &invalid, &cursor, 0);
        assert!(
            matches!(
                (case, &refused),
                ("empty", Ok(Reply::Fault(ResponseFault::Empty)))
                    | ("encoding", Ok(Reply::Fault(ResponseFault::Proof)))
                    | ("root", Ok(Reply::Fault(ResponseFault::Nodes)))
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
    let stalled_key = child.prefixed_storage_key().to_vec();
    let stalled_proof =
        sp_state_machine::prove_read_on_trie_backend(&source, [stalled_key.as_slice()])
            .unwrap()
            .into_compact_proof::<BlakeTwo256>(root)
            .unwrap();
    let stalled = StateResponse { proof: stalled_proof.encode(), entries: Vec::new() };
    assert!(matches!(
        state::verify(&root, &stalled, &Cursor::from_vec(vec![stalled_key]), 0),
        Ok(Reply::Fault(ResponseFault::Stalled))
    ));
    let proof = sp_state_machine::prove_read_on_trie_backend(&source, [b"z".as_slice()])
        .unwrap()
        .into_compact_proof::<BlakeTwo256>(root)
        .unwrap();
    let invalid = StateResponse { proof: proof.encode(), entries: Vec::new() };
    assert!(matches!(
        state::verify(&root, &invalid, &cursor, 0),
        Ok(Reply::Fault(ResponseFault::Range(_)))
    ));
    assert!(matches!(sync.import(invalid), ImportResult::BadResponse));
    assert_eq!(sync.next_request().start, cursor.to_vec());
    let valid = response(&source, &cursor, usize::MAX);
    assert!(matches!(
        state::verify(&root, &valid, &cursor, 0),
        Ok(Reply::Verified(verified)) if matches!(&*verified, (Reached::End, _, 0))
    ));
    assert!(matches!(sync.import(valid), ImportResult::Import(..)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_response_penalties_preserve_unrelated_peers_and_received_progress() {
    assert_matches!(StateResponse::decode([0xFF].as_slice()), Err(_));
    let (_directory, store, _) = open();
    let genesis = store.chain().genesis_hash();
    let configuration = config(genesis);
    let protocol = configuration.0.protocol_name().clone();
    let receiver = shukuzo_test_support::network::request_peer(&genesis, &[], configuration.0);
    let peer = PeerId::random();
    let honest = PeerId::random();
    let measured = Duration::from_millis(9);
    let known = |allowed| crate::request::Peer::Served { latency: measured, allowed, full: false };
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
        (Reply::BadMessage, crate::request::rep::BAD_RESPONSE),
        (Reply::Fault(ResponseFault::Empty), state::BAD_STATE),
        (Reply::Fault(ResponseFault::Stalled), state::BAD_STATE),
    ] {
        let connected =
            Mutex::new(BTreeMap::from([(peer, known(1)), (honest, crate::request::Peer::Unasked)]));
        let before = receiver.network().peer_reputation(&peer);
        let peers = Peers {
            network: receiver.network(),
            protocol: (protocol.clone(), config(genesis).0.request_timeout),
            known: &connected,
            parallel: 1,
        };
        let pool = Pool::try_new(&store, header.clone(), state::RECEPTION_CACHE_BYTES).unwrap();
        let mut reception = Reception::new(pool);
        let Ok(Reply::Verified(verified)) = state::verify(&root, &prefix, &Cursor::new(), size)
        else {
            panic!("valid prefix proof refused")
        };
        let (verified, rows, _) = *verified;
        assert!(matches!(&verified, Reached::At(_)));
        reception.intervals.get_mut(&0).unwrap().peer = Some(honest);
        reception
            .answered(
                Answer {
                    interval: 0,
                    start: Cursor::new(),
                    peer: honest,
                    elapsed: measured,
                    reply: Ok(Reply::Verified(Box::new((verified, rows, size)))),
                },
                &peers,
            )
            .await
            .unwrap();
        let cursor = reception.intervals[&0].cursor.clone();
        assert!(!cursor.is_empty());
        let progress = *reception.progress().borrow();
        assert_eq!(progress, size);
        assert!(progress > 0);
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
                &peers,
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
        assert_eq!(connected.lock()[&peer], known(1));
        assert_eq!(connected.lock()[&honest], known(2));
        assert_eq!(
            reception.assign(&connected.lock()),
            Some((0, honest, Vec::from(cursor.as_slice())))
        );
        assert!(reception.assign(&BTreeMap::from([(peer, known(1))])).is_none());
    }
}

/// A refusal beside others in flight only lowers the peer's number to those, for good. One alone is
/// reported, connected or not: a peer that has served is asked again at once, and rests after the
/// next.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_beside_others_only_lowers_the_number_in_flight() {
    let (_directory, store, _) = open();
    let header = store.chain().genesis().clone();
    let receiver = shukuzo_test_support::network::peer(&header.hash());
    let peer = PeerId::random();
    let served =
        |allowed, full| crate::request::Peer::Served { latency: Duration::ZERO, allowed, full };
    let known = Mutex::new(BTreeMap::from([(peer, served(3, false))]));
    let peers = Peers {
        network: receiver.network(),
        protocol: state::protocol(&ProtocolId::from("execution-test"), &header.hash(), None),
        known: &known,
        parallel: 5,
    };
    let mut reception =
        Reception::new(Pool::try_new(&store, header, state::RECEPTION_CACHE_BYTES).unwrap());
    let mut asked = Vec::new();
    while let Some((interval, _, cursor)) = reception.assign(&known.lock()) {
        reception.intervals.get_mut(&interval).unwrap().peer = Some(peer);
        asked.push((interval, cursor));
    }
    assert_eq!(asked, [(0, vec![]), (1, vec![vec![0x80]]), (2, vec![vec![0x40]])]);
    let before = receiver.network().peer_reputation(&peer);
    for (interval, cursor) in asked.into_iter().rev() {
        let answer = Answer {
            interval,
            start: Cursor::from_vec(cursor),
            peer,
            elapsed: Duration::ZERO,
            reply: Ok(Reply::Silent(RequestFailure::Refused)),
        };
        reception.answered(answer, &peers).await.unwrap();
        if interval > 0 {
            let lowered = served(interval as usize, true);
            assert_eq!(known.lock()[&peer], lowered);
            known.lock().get_mut(&peer).unwrap().accepted(Duration::ZERO, peers.protocol.1);
            assert_eq!(known.lock()[&peer], lowered);
            assert_eq!(receiver.network().peer_reputation(&peer), before);
            assert!(reception.assign(&known.lock()).is_none());
        }
    }
    assert!(receiver.network().peer_reputation(&peer) < before);
    let (interval, _, _) = reception.assign(&known.lock()).unwrap();
    reception.intervals.get_mut(&interval).unwrap().peer = Some(peer);
    let start = reception.intervals[&interval].cursor.clone();
    let reply = Ok(Reply::Silent(RequestFailure::Refused));
    let answer = Answer { interval, start, peer, elapsed: Duration::ZERO, reply };
    reception.answered(answer, &peers).await.unwrap();
    assert!(reception.assign(&known.lock()).is_none());
    assert!(reception.holds.pending());
    let before = receiver.network().peer_reputation(&peer);
    known.lock().clear();
    reception.silent(&peer, Duration::ZERO, &RequestFailure::Refused, &peers);
    assert!(receiver.network().peer_reputation(&peer) < before);
}

/// The requests in flight at once a node allows by default.
const PARALLEL: usize = 5;

/// One peer sends a state whose keys nearly all share a long prefix, as a pallet's do, in as many
/// parts at once as it may. The parts end inside answers under way, which costs the same few
/// answers whatever the state's size.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_serving_peer_sends_the_parts_of_a_long_prefix_at_once() {
    let (_directory, store, _) = open();
    let mut source = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let hashed = |key: u32| sp_core::blake2_128(&key.to_le_bytes());
    let mut rows: Vec<_> = (0..64).map(|key| (hashed(key).to_vec(), Some(vec![1; 64]))).collect();
    let map = [hashed(100), hashed(101)].concat();
    rows.extend((0..4096).map(|key| ([&map[..], &hashed(key)].concat(), Some(vec![2; 64]))));
    source.insert([(None, rows)], StateVersion::V1);
    let root = *source.root();
    let header = shukuzo_test_support::history::header(1, store.chain().genesis_hash(), root);
    let receiver = shukuzo_test_support::network::peer(&store.chain().genesis_hash());
    let peer = PeerId::random();
    let limit = 16 * 1024;

    let mut received = Vec::new();
    for parallel in [1, PARALLEL] {
        let known = Mutex::new(BTreeMap::from([(peer, crate::request::Peer::Unasked)]));
        let peers = Peers {
            network: receiver.network(),
            protocol: state::protocol(&ProtocolId::from("execution-test"), &root, None),
            known: &known,
            parallel,
        };
        let pool = Pool::try_new(&store, header.clone(), state::RECEPTION_CACHE_BYTES).unwrap();
        let mut reception = Reception::new(pool);
        let mut flying = std::collections::VecDeque::new();
        let mut asked = BTreeSet::new();
        let (mut waited, mut bytes) = (0, 0);
        while !reception.intervals.is_empty() {
            while flying.len() < parallel
                && let Some((interval, _, cursor)) = reception.assign(&known.lock())
            {
                assert!(asked.insert(cursor.clone()), "asked twice from {cursor:?}");
                reception.intervals.get_mut(&interval).unwrap().peer = Some(peer);
                flying.push_back((interval, cursor));
            }
            waited += usize::from(flying.len() < parallel);
            let (interval, start) = flying.pop_front().unwrap();
            let response = response(&source, &start, limit);
            let start = Cursor::from_vec(start);
            let size = response.encoded_len() as u64;
            bytes += size;
            let reply = state::verify(&root, &response, &start, size);
            let answer = Answer { interval, start, peer, elapsed: Duration::ZERO, reply };
            reception.answered(answer, &peers).await.unwrap();
        }
        assert_eq!(
            reception.complete().unwrap().storage_root(core::iter::empty(), StateVersion::V1).0,
            root
        );
        received.push((asked.len(), bytes, waited));
    }
    let [(alone, bytes, _), (split, split_bytes, waited)] = received[..] else { unreachable!() };
    assert!(alone > 4 * PARALLEL);
    assert!(split < 2 * alone, "{split} requests for {alone}");
    assert!(split_bytes < 2 * bytes, "{split_bytes} bytes for {bytes}");
    assert!(waited <= 2 * PARALLEL, "{waited} answers left room");
}
