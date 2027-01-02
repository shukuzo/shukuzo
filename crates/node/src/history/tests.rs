use core::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;

use futures::channel::oneshot;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_network::PeerId;
use sc_network::config::SyncMode;
use sc_network::request_responses::{IncomingRequest, OutgoingResponse};
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::WarpSyncFragment;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::{generated, history, justification};
use sp_core::{H256, Pair as _};
use sp_storage::StateVersion;

use crate::history::{ReceivedHistory, Start};

/// The block the fixture warps to, inside range 0.
const WARPED: u32 = 29;
/// The fixture's last block, the end of range 2.
const HEAD: u32 = 95;
/// The value each fixture block writes, so that range 1's file needs two answers.
const VALUE_BYTES: usize = 80 * 1024;

/// A store at `directory` over the generated chain at 32 blocks per file, warp-synced to block
/// [`WARPED`], whose blocks through [`HEAD`] each write one key, committed final and closed: it
/// holds range 0 in part and ranges 1 and 2 whole.
fn store(directory: &Path) -> Arc<Store> {
    let (store, storage) = empty(directory, &[(generated::genesis().hash(), 0)], None);
    let mut target = store.chain().genesis().clone();
    while target.number < WARPED {
        target = history::child(&target, target.state_root);
    }
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[WarpSyncFragment {
            header: target.clone(),
            justification: justification::justification(&target, &[signer], 1, 0),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let mut parent = target;
    while parent.number < HEAD {
        let changes = vec![(b"key".to_vec(), Some(history::noise(parent.number + 1, VALUE_BYTES)))];
        let state =
            store.state_at(parent.hash(), sc_client_api::TrieCacheContext::Untrusted).unwrap();
        let (root, _) = sp_state_machine::Backend::storage_root(
            &state,
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            StateVersion::V1,
        );
        drop(state);
        let header = history::child(&parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_storage(changes, Vec::new()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        if store.chain().is_file_range_end(header.number) {
            store.close_all().unwrap();
        }
        parent = header;
    }
    store
}

/// An empty store at `directory` over the generated chain at 32 blocks per file with the hard
/// forks `forks`, keeping `states` states, and the chain's genesis storage.
pub(crate) fn empty(
    directory: &Path,
    forks: &[(H256, u32)],
    states: Option<NonZeroU32>,
) -> (Arc<Store>, sp_storage::Storage) {
    let (chain, storage) = Request::try_new(
        &generated::document(forks),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let pruning = Some(Pruning { states, blocks: None });
    let observed = shukuzo_store::sync::testing::observed;
    (shukuzo_store::testing::open(directory, chain, pruning, observed), storage)
}

/// The handler over `store` and the queue of `places` places its requests arrive on.
fn handler(store: &Arc<Store>, places: usize) -> async_channel::Sender<IncomingRequest> {
    let (queue, requests) = async_channel::bounded(places);
    drop(tokio::spawn(crate::history::serve(Arc::clone(store), requests)));
    queue
}

/// The handler's response to `payload` from `peer`, or `Canceled` when it refused by dropping it.
async fn ask(
    queue: &async_channel::Sender<IncomingRequest>,
    peer: PeerId,
    payload: &[u8],
) -> Result<OutgoingResponse, oneshot::Canceled> {
    send(queue, peer, payload).await
}

/// Queues `payload` from `peer`, and gives where the handler's response to it comes.
fn send(
    queue: &async_channel::Sender<IncomingRequest>,
    peer: PeerId,
    payload: &[u8],
) -> oneshot::Receiver<OutgoingResponse> {
    let (pending_response, response) = oneshot::channel();
    queue.try_send(IncomingRequest { peer, payload: payload.to_vec(), pending_response }).unwrap();
    response
}

/// The answer a new peer gets to `(range, offset)`.
async fn answered(
    queue: &async_channel::Sender<IncomingRequest>,
    range: u32,
    offset: u32,
) -> Vec<u8> {
    let request = parity_scale_codec::Encode::encode(&(range, offset));
    ask(queue, PeerId::random(), &request).await.unwrap().result.unwrap()
}

/// The file length an answer opens with.
fn length(answer: &[u8]) -> u32 {
    u32::from_le_bytes(answer[..4].try_into().unwrap())
}

/// The name follows the SDK's form under the genesis hash and the fork, and the key hashes it.
#[test]
fn protocol_names_the_chain() {
    let genesis = H256::repeat_byte(0xAB);
    let hex = "ab".repeat(32);
    assert_eq!(&*crate::history::protocol(&genesis, None), format!("/{hex}/shukuzo/history/1"));
    let forked = crate::history::protocol(&genesis, Some("fork"));
    assert_eq!(&*forked, format!("/{hex}/fork/shukuzo/history/1"));
    assert_eq!(
        crate::history::key(&forked),
        sc_network::KademliaKey::new(&sp_core::hashing::blake2_256(forked.as_bytes()))
    );
}

/// Answers carry at most 2 MiB each and join to the original file.
#[tokio::test]
async fn answers_are_exact_and_join_to_the_file() {
    let mib = 1024 * 1024;
    assert_eq!(crate::history::count(5 * mib, 0), 2 * 1024 * 1024);
    assert_eq!(crate::history::count(5 * mib, 4 * mib), 1024 * 1024);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store, 4);
    let file = store.history_file(1).unwrap();
    let bytes = u32::try_from(file.file().bytes()).unwrap();
    assert!(bytes > 2 * 1024 * 1024, "{bytes}");
    for offset in [0, bytes / 2, bytes - 1, bytes, u32::MAX] {
        let answer = answered(&queue, 1, offset).await;
        assert_eq!(length(&answer), bytes, "{offset}");
        let expected = bytes.saturating_sub(offset).min(2 * 1024 * 1024);
        assert_eq!(answer.len(), 4 + expected as usize, "{offset}");
    }
    let first = answered(&queue, 1, 0).await;
    let second = answered(&queue, 1, u32::try_from(first.len() - 4).unwrap()).await;
    let joined = [&first[4..], &second[4..]].concat();
    assert_eq!(H256(sp_core::hashing::blake2_256(&joined)), file.file().hash());
}

/// A range the store does not hold whole is answered with length 0 and no bytes: the partial
/// range warp sync began in, a range past the head and the last range.
#[tokio::test]
async fn a_range_not_held_whole_answers_zero() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store, 4);
    for range in [0, 3, u32::MAX] {
        assert_eq!(answered(&queue, range, 0).await, [0_u8; 4], "{range}");
    }
    assert_eq!(store.history_files(), Some(1..=2));
}

/// A peer with an answer in flight is answered again until half the places are taken, and once
/// the network reports enough answers written or dropped; other peers are answered meanwhile.
#[tokio::test]
async fn one_peer_takes_half_the_places() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store, 4);
    let request = parity_scale_codec::Encode::encode(&(1_u32, 0_u32));
    let peer = PeerId::random();
    let first = ask(&queue, peer, &request).await.unwrap();
    assert!(first.result.is_ok());
    let second = ask(&queue, peer, &request).await.unwrap();
    assert!(second.result.is_ok());
    assert_eq!(ask(&queue, peer, &request).await.unwrap_err(), oneshot::Canceled);
    let other = ask(&queue, PeerId::random(), &request).await.unwrap();
    assert!(other.result.is_ok());
    first.sent_feedback.unwrap().send(()).unwrap();
    assert_eq!(ask(&queue, peer, &request).await.unwrap_err(), oneshot::Canceled);
    drop(second);
    assert!(ask(&queue, peer, &request).await.unwrap().result.is_ok());
}

/// However many places are free, a peer has no more answers in flight than a node asks for at once.
#[tokio::test]
async fn one_peer_takes_as_many_places_as_a_node_asks_for() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store, 4 * crate::history::PARTS);
    let request = parity_scale_codec::Encode::encode(&(1_u32, 0_u32));
    let peer = PeerId::random();
    let mut answers = Vec::new();
    for _ in 0..crate::history::PARTS {
        answers.push(ask(&queue, peer, &request).await.unwrap());
    }
    assert_eq!(ask(&queue, peer, &request).await.unwrap_err(), oneshot::Canceled);
    drop(answers.pop());
    assert!(ask(&queue, peer, &request).await.unwrap().result.is_ok());
}

/// While all places are taken one request a peer waits, as many as there are places, and a free
/// place goes to the one that waits longest: a peer that asks again waits behind the others.
#[tokio::test]
async fn waiting_peers_take_turns() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store, 2);
    let request = parity_scale_codec::Encode::encode(&(1_u32, 0_u32));
    let taken = ask(&queue, PeerId::random(), &request).await.unwrap();
    let _kept = ask(&queue, PeerId::random(), &request).await.unwrap();
    let (first, second) = (PeerId::random(), PeerId::random());

    let one = send(&queue, first, &request);
    assert_eq!(ask(&queue, first, &request).await.unwrap_err(), oneshot::Canceled);
    let other = send(&queue, second, &request);
    assert_eq!(ask(&queue, PeerId::random(), &request).await.unwrap_err(), oneshot::Canceled);
    drop(taken);
    drop(one.await.unwrap());
    let mut again = send(&queue, first, &request);
    let answer = other.await.unwrap();
    assert!(again.try_recv().unwrap().is_none(), "the second peer waited longer");
    drop(answer);
    assert!(again.await.unwrap().result.is_ok());
}

/// A payload other than two SCALE `u32`s is refused.
#[tokio::test]
async fn a_request_of_another_length_is_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store, 4);
    for payload in [[0; 7].as_slice(), [0; 9].as_slice()] {
        assert_eq!(
            ask(&queue, PeerId::random(), payload).await.unwrap_err(),
            oneshot::Canceled,
            "{}",
            payload.len()
        );
    }
}

/// A file that cannot be read is refused with an error, never answered as not held, and takes
/// no place: the peer's next request is answered again.
#[tokio::test]
async fn an_unreadable_file_is_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store, 4);
    let file = store.history_file(2).unwrap().file();
    std::fs::OpenOptions::new()
        .write(true)
        .open(directory.path().join(file.name()))
        .unwrap()
        .set_len(file.bytes() - 1)
        .unwrap();
    let request = parity_scale_codec::Encode::encode(&(2_u32, 0_u32));
    let peer = PeerId::random();
    for _ in 0..2 {
        let refused = ask(&queue, peer, &request).await.unwrap();
        assert_eq!(refused.result, Err(()));
        assert!(refused.sent_feedback.is_none());
    }
}

/// A new store's start: `--sync full` syncs from genesis, and under `--sync warp` a store keeping
/// every state receives history from genesis, recording it in history's directory, one keeping
/// more than a file range's states that window, and any other warps; a chain whose first hard
/// fork follows genesis warps under either mode.
#[test]
fn a_new_store_starts_by_its_mode_and_state_count() {
    let genesis = [(generated::genesis().hash(), 0)];
    let later = [(H256::repeat_byte(1), 5)];
    let count = |states| NonZeroU32::new(states).unwrap();
    for (forks, sync, states, start) in [
        (genesis, SyncMode::Full, None, Start::Full),
        (genesis, SyncMode::Warp, None, Start::History(ReceivedHistory::Archive)),
        (
            genesis,
            SyncMode::Warp,
            Some(count(33)),
            Start::History(ReceivedHistory::Window(count(33))),
        ),
        (genesis, SyncMode::Warp, Some(count(32)), Start::Warp),
        (later, SyncMode::Full, None, Start::Warp),
        (later, SyncMode::Warp, None, Start::Warp),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let data = directory.path().join("node");
        let (store, _) = empty(directory.path(), &forks, states);
        assert_eq!(
            crate::history::start(sync, &store, &data).unwrap(),
            start,
            "{sync:?} {states:?}"
        );
        assert_eq!(
            crate::history::directory(&data).exists(),
            start == Start::History(ReceivedHistory::Archive),
            "{start:?}"
        );
    }
}

/// History's directory resumes the start it records under either mode, as the state count
/// names it.
#[test]
fn a_pending_start_resumes_under_either_mode() {
    let count = NonZeroU32::new(40).unwrap();
    for states in [None, Some(count)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let data = directory.path().join("node");
        let (store, _) = empty(directory.path(), &[(generated::genesis().hash(), 0)], states);
        std::fs::create_dir_all(crate::history::directory(&data)).unwrap();
        let start =
            Start::History(states.map(ReceivedHistory::Window).unwrap_or(ReceivedHistory::Archive));
        for sync in [SyncMode::Full, SyncMode::Warp] {
            assert_eq!(crate::history::start(sync, &store, &data).unwrap(), start, "{sync:?}");
        }
    }
}

/// A store keeping every state whose history starts after genesis syncs in full under
/// `--sync full` and is refused under `--sync warp`, with the words naming a new store.
#[test]
fn an_archive_from_after_genesis_is_refused_under_warp() {
    let directory = shukuzo_test_utils::directory::scratch();
    let data = directory.path().join("node");
    let store = store(directory.path());
    assert_eq!(crate::history::start(SyncMode::Full, &store, &data).unwrap(), Start::Full);
    assert_eq!(
        crate::history::start(SyncMode::Warp, &store, &data).unwrap_err().to_string(),
        "this store keeps history from block 30; history from block 0 needs a new store: start \
         with an empty --base-path"
    );
    assert!(!crate::history::directory(&data).exists());
}

/// A window's first block lies `blocks - 1` below the target, and at genesis for a window as long
/// as the chain or longer.
#[test]
fn a_window_starts_below_its_target() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = empty(directory.path(), &[(generated::genesis().hash(), 0)], None);
    let window =
        |blocks| crate::history::window(NonZeroU32::new(blocks).unwrap(), 100, store.chain());
    assert_eq!(window(81), Ok(20));
    assert_eq!(window(101), Ok(0));
    assert_eq!(window(u32::MAX), Ok(0));
}
