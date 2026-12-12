use core::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;

use futures::channel::oneshot;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_network::PeerId;
use sc_network::request_responses::{IncomingRequest, OutgoingResponse};
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::WarpSyncFragment;
use shukuzo_test_support::{generated, history, justification};
use sp_core::{H256, Pair as _};
use sp_storage::StateVersion;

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
    let (chain, storage) = Request::new(
        &generated::document(&[(generated::genesis().hash(), 0)]),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let store = shukuzo_store::testing::open(
        directory,
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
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

/// The handler over `store` and the queue its requests arrive on.
fn handler(store: &Arc<Store>) -> async_channel::Sender<IncomingRequest> {
    let (queue, requests) = async_channel::bounded(4);
    drop(tokio::spawn(super::serve(Arc::clone(store), requests)));
    queue
}

/// The handler's response to `payload` from `peer`, or `Canceled` when it refused by dropping it.
async fn ask(
    queue: &async_channel::Sender<IncomingRequest>,
    peer: PeerId,
    payload: &[u8],
) -> Result<OutgoingResponse, oneshot::Canceled> {
    let (pending_response, response) = oneshot::channel();
    queue
        .send(IncomingRequest { peer, payload: payload.to_vec(), pending_response })
        .await
        .unwrap();
    response.await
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
    assert_eq!(&*super::protocol(&genesis, None), format!("/{hex}/shukuzo/history/1"));
    let forked = super::protocol(&genesis, Some("fork"));
    assert_eq!(&*forked, format!("/{hex}/fork/shukuzo/history/1"));
    assert_eq!(
        super::key(&forked),
        sc_network::KademliaKey::new(&sp_core::hashing::blake2_256(forked.as_bytes()))
    );
}

/// An answer carries at most 2 MiB, and none from the end of the file on.
#[test]
fn count_is_the_rest_of_the_file_up_to_two_mebibytes() {
    let five = 5 * 1024 * 1024;
    assert_eq!(super::count(five, 0), 2 * 1024 * 1024);
    assert_eq!(super::count(five, 4 * 1024 * 1024), 1024 * 1024);
    assert_eq!(super::count(10, 9), 1);
    assert_eq!(super::count(10, 10), 0);
    assert_eq!(super::count(10, u32::MAX), 0);
}

/// Each answer is the file's length and exactly the bytes [`super::count`] gives from the
/// offset; two answers join to the file.
#[tokio::test]
async fn answers_are_exact_and_join_to_the_file() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store);
    let file = store.history_file(1).unwrap();
    let bytes = u32::try_from(file.file().bytes()).unwrap();
    assert!(bytes > 2 * 1024 * 1024, "{bytes}");
    for offset in [0, bytes / 2, bytes - 1, bytes, u32::MAX] {
        let answer = answered(&queue, 1, offset).await;
        assert_eq!(length(&answer), bytes, "{offset}");
        assert_eq!(answer.len(), 4 + super::count(bytes, offset), "{offset}");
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
    let queue = handler(&store);
    for range in [0, 3, u32::MAX] {
        assert_eq!(answered(&queue, range, 0).await, [0_u8; 4], "{range}");
    }
    assert_eq!(store.history_files(), Some(1..=2));
}

/// A peer's second request is refused while its first answer is in flight, and answered once
/// the network reports that answer written or dropped; other peers are answered meanwhile.
#[tokio::test]
async fn a_peer_has_one_answer_in_flight() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store);
    let request = parity_scale_codec::Encode::encode(&(1_u32, 0_u32));
    let peer = PeerId::random();
    let first = ask(&queue, peer, &request).await.unwrap();
    assert!(first.result.is_ok());
    assert_eq!(ask(&queue, peer, &request).await.unwrap_err(), oneshot::Canceled);
    assert!(ask(&queue, PeerId::random(), &request).await.unwrap().result.is_ok());
    first.sent_feedback.unwrap().send(()).unwrap();
    let second = ask(&queue, peer, &request).await.unwrap();
    assert!(second.result.is_ok());
    assert_eq!(ask(&queue, peer, &request).await.unwrap_err(), oneshot::Canceled);
    drop(second);
    assert!(ask(&queue, peer, &request).await.unwrap().result.is_ok());
}

/// A payload other than two SCALE `u32`s is refused.
#[tokio::test]
async fn a_request_of_another_length_is_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path());
    let queue = handler(&store);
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
    let queue = handler(&store);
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
