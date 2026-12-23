//! The fetch rules, over a network service that reaches no peer: each answer is handed to the
//! fetches as a provider's would arrive.

use std::fs;
use std::sync::Arc;

use sc_network::{PeerId, ProtocolName, RequestFailure};
use sp_core::H256;

use crate::fetch::Latencies;
use crate::history::files::{Fetching, Files, Part};

/// The genesis the history protocol of the tests' peers names.
const GENESIS: H256 = H256::zero();
/// A file longer than one answer carries.
const LONG: u32 = 3 * 1024 * 1024;
/// The most file bytes one answer carries.
const PART: usize = 2 * 1024 * 1024;

fn protocol() -> ProtocolName {
    crate::history::protocol(&GENESIS, None)
}

/// An answer naming a file of `length` bytes and carrying `bytes` bytes of it.
fn answer(length: u32, bytes: usize) -> Result<(Vec<u8>, ProtocolName), RequestFailure> {
    let mut answer = Vec::from(length.to_le_bytes());
    answer.resize(4 + bytes, 7);
    Ok((answer, protocol()))
}

fn failed() -> Result<(Vec<u8>, ProtocolName), RequestFailure> {
    Err(RequestFailure::Refused)
}

/// The providers fetching `range`, by a known provider and by a peer not yet known.
fn fetching(files: &Files, range: u32) -> (Option<PeerId>, Option<PeerId>) {
    let range = &files.ranges[&range];
    let provider = |slot: &Option<Fetching>| slot.as_ref().map(|held| held.provider);
    (provider(&range.known), provider(&range.new))
}

fn connected(peers: usize) -> Latencies {
    (0..peers).map(|_| (PeerId::random(), None)).collect()
}

/// A range a new peer fetches is joined by a known provider, a provider whose file replayed to
/// its range's end. The first complete file wins, the other fetch goes with its file, and a later
/// answer to it changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_known_provider_joins_a_new_fetch_and_the_first_file_wins() {
    let directory = shukuzo_test_utils::directory::scratch();
    let received = directory.path().join("received");
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    let mut files =
        Files::open(Arc::clone(peer.network()), &protocol(), received.clone()).await.unwrap();
    let connected = connected(3);

    files.follow(0, 1, &connected).unwrap();
    let (None, Some(first)) = fetching(&files, 0) else { panic!("range 0 has one new fetch") };
    let (None, Some(second)) = fetching(&files, 1) else { panic!("range 1 has one new fetch") };
    assert_ne!(first, second);
    files.answered(Part { range: 0, peer: first, response: answer(100, 100) }).unwrap();
    assert_eq!(files.complete(0).map(|(_, provider)| provider), Some(&first));

    files.replayed(0, &first);
    files.follow(1, 2, &connected).unwrap();
    assert_eq!(fetching(&files, 1), (Some(first), Some(second)));
    let (None, Some(third)) = fetching(&files, 2) else { panic!("range 2 has one new fetch") };
    assert!(![first, second].contains(&third));
    files.answered(Part { range: 1, peer: first, response: answer(100, 100) }).unwrap();
    assert_eq!(files.complete(1).map(|(_, provider)| provider), Some(&first));
    assert_eq!(fetching(&files, 1), (None, None));
    files.answered(Part { range: 1, peer: second, response: answer(100, 100) }).unwrap();
    assert_eq!(files.complete(1).map(|(_, provider)| provider), Some(&first));
    assert_eq!(fs::read_dir(&received).unwrap().count(), 2, "range 1's file and range 2's fetch");
}

/// A reserved node is asked first though no block-announce stream to it is open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reserved_node_is_asked_without_being_connected() {
    let directory = shukuzo_test_utils::directory::scratch();
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    let mut files =
        Files::open(Arc::clone(peer.network()), &protocol(), directory.path().join("received"))
            .await
            .unwrap();
    let reserved = PeerId::random();
    assert!(files.reserved.insert(reserved));

    files.follow(0, 1, &connected(1)).unwrap();
    assert_eq!(fetching(&files, 0), (None, Some(reserved)));
    let (None, Some(other)) = fetching(&files, 1) else { panic!("range 1 has one new fetch") };
    assert_ne!(other, reserved);
}

/// An answer of the wrong size refuses its provider for the run; a changed length, 0 included,
/// drops the fetch; a peer is asked for a range once, and a range no peer is left for is looked
/// up in the DHT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_size_refuses_and_a_changed_length_drops() {
    let directory = shukuzo_test_utils::directory::scratch();
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    let mut files =
        Files::open(Arc::clone(peer.network()), &protocol(), directory.path().join("received"))
            .await
            .unwrap();
    let connected = connected(3);

    files.follow(0, 0, &connected).unwrap();
    let (None, Some(short)) = fetching(&files, 0) else { panic!("range 0 has one new fetch") };
    let written = crate::cli::logging::tests::capture(|| {
        files.answered(Part { range: 0, peer: short, response: answer(LONG, 100) }).unwrap();
    });
    assert_eq!(
        written,
        format!(
            "      Debug shukuzo::sync: Refused history peer=\"{short}\" range=0 \
             reason=an answer of 104 bytes where 2097156 were due\n"
        )
    );
    assert!(files.refused.contains(&short));
    assert_eq!(fetching(&files, 0), (None, None));

    files.follow(0, 0, &connected).unwrap();
    let (None, Some(changed)) = fetching(&files, 0) else { panic!("range 0 has one new fetch") };
    assert_ne!(changed, short);
    files.answered(Part { range: 0, peer: changed, response: answer(LONG, PART) }).unwrap();
    assert_eq!(fetching(&files, 0), (None, Some(changed)));
    let rest = usize::try_from(LONG + 1).unwrap() - PART;
    files.answered(Part { range: 0, peer: changed, response: answer(LONG + 1, rest) }).unwrap();
    assert_eq!(fetching(&files, 0), (None, None));
    assert!(!files.refused.contains(&changed));

    files.follow(0, 0, &connected).unwrap();
    let (None, Some(empty)) = fetching(&files, 0) else { panic!("range 0 has one new fetch") };
    assert!(![short, changed].contains(&empty));
    files.answered(Part { range: 0, peer: empty, response: answer(0, 0) }).unwrap();
    assert_eq!(fetching(&files, 0), (None, None));

    files.follow(0, 0, &connected).unwrap();
    assert_eq!(fetching(&files, 0), (None, None));
    assert!(files.ranges[&0].looked_up);
}

/// A failed request is sent once more from the same offset; a second failure drops the fetch and
/// the provider's standing, and another peer takes the range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_request_is_sent_once_more() {
    let directory = shukuzo_test_utils::directory::scratch();
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    let mut files =
        Files::open(Arc::clone(peer.network()), &protocol(), directory.path().join("received"))
            .await
            .unwrap();
    let connected = connected(2);

    files.follow(0, 0, &connected).unwrap();
    let (None, Some(provider)) = fetching(&files, 0) else { panic!("range 0 has one new fetch") };
    files.answered(Part { range: 0, peer: provider, response: answer(100, 100) }).unwrap();
    files.replayed(0, &provider);
    files.follow(1, 1, &connected).unwrap();
    assert!(files.known.contains(&provider));
    assert_eq!(fetching(&files, 1), (Some(provider), None));

    files.answered(Part { range: 1, peer: provider, response: answer(LONG, PART) }).unwrap();
    files.answered(Part { range: 1, peer: provider, response: failed() }).unwrap();
    let resent = files.ranges[&1].known.as_ref().unwrap();
    assert_eq!((resent.offset, resent.resent), (u32::try_from(PART).unwrap(), true));
    assert!(files.sending.contains(&provider));

    files.answered(Part { range: 1, peer: provider, response: failed() }).unwrap();
    assert_eq!(fetching(&files, 1), (None, None));
    assert!(!files.known.contains(&provider));
    files.follow(1, 1, &connected).unwrap();
    let (None, Some(other)) = fetching(&files, 1) else { panic!("range 1 has one new fetch") };
    assert_ne!(other, provider);
}

/// A peer whose request failed twice is asked for a range after the peers not yet tried, though
/// it holds an earlier range's file. That file's replay gives it no standing, though a file it
/// completes after the failure is held first, and the replay of that later file does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_failed_twice_is_asked_after_the_untried() {
    let directory = shukuzo_test_utils::directory::scratch();
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    let mut files =
        Files::open(Arc::clone(peer.network()), &protocol(), directory.path().join("received"))
            .await
            .unwrap();
    let connected = connected(3);
    let &[first, second, third] = connected.keys().collect::<Vec<_>>().as_slice() else {
        panic!("three peers are connected")
    };

    files.follow(0, 0, &connected).unwrap();
    assert_eq!(fetching(&files, 0), (None, Some(*first)));
    files.answered(Part { range: 0, peer: *first, response: answer(100, 100) }).unwrap();
    files.follow(0, 1, &connected).unwrap();
    assert_eq!(fetching(&files, 1), (None, Some(*first)));
    files.answered(Part { range: 1, peer: *first, response: failed() }).unwrap();
    files.answered(Part { range: 1, peer: *first, response: failed() }).unwrap();
    files.replayed(0, first);
    assert!(!files.known.contains(first));

    files.follow(0, 2, &Latencies::from([(*first, None)])).unwrap();
    assert_eq!(fetching(&files, 1), (None, None));
    assert_eq!(fetching(&files, 2), (None, Some(*first)));
    files.answered(Part { range: 2, peer: *first, response: answer(100, 100) }).unwrap();
    files.replayed(0, first);
    assert!(!files.known.contains(first));

    files.follow(1, 3, &connected).unwrap();
    assert_eq!(fetching(&files, 1), (None, Some(*second)));
    assert_eq!(fetching(&files, 3), (None, Some(*third)));
    files.replayed(2, first);
    assert!(files.known.contains(first) && !files.failed.contains(first));
}
