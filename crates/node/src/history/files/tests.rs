//! The fetch rules, over a network service that reaches no peer: each answer is handed to the
//! fetches as a provider's would arrive.

use core::time::Duration;
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use futures::StreamExt as _;
use sc_network::{DhtEvent, Event, PeerId, ProtocolName, RequestFailure};
use shukuzo_test_support::network::Peer;
use sp_core::H256;
use tokio::time::Instant;

use crate::history;
use crate::history::files::{self, Files, Held, Part, Provider, Standing};

/// The genesis the history protocol of the tests' peers names.
const GENESIS: H256 = H256::zero();
/// A file longer than one answer carries.
const LONG: u32 = 3 * 1024 * 1024;
/// The most file bytes one answer carries.
const PART: u32 = 2 * 1024 * 1024;

impl Files {
    /// Applies a lookup that found `providers`.
    pub(crate) fn find(&mut self, providers: &[PeerId]) {
        let found = DhtEvent::ProvidersFound(self.key.clone(), providers.to_vec());
        self.discovered(Event::Dht(found));
    }

    /// The provider sending parts of `range`'s file.
    fn sender(&self, range: u32) -> Option<PeerId> {
        let provider = self.ranges.get(&range)?.provider()?;
        let mut sending = self.providers[&provider].sending.iter();
        sending.any(|(sent, _)| *sent == range).then_some(provider)
    }

    /// Applies `peer`'s answer, at once, to the request for the part of `range`'s file from
    /// `offset`.
    fn answer(
        &mut self,
        (range, offset): (u32, u32),
        peer: PeerId,
        response: Result<(Vec<u8>, ProtocolName), RequestFailure>,
    ) {
        let elapsed = Duration::ZERO;
        self.answered(Part { range, offset, peer, response, elapsed }).unwrap();
    }
}

/// A provider with `standing`.
fn provider(standing: Standing) -> Provider {
    Provider { standing, ..Provider::UNASKED }
}

fn protocol() -> ProtocolName {
    history::protocol(&GENESIS, None)
}

/// An answer naming a file of `length` bytes and carrying `bytes` zeros.
fn zeros(length: u32, bytes: u32) -> Result<(Vec<u8>, ProtocolName), RequestFailure> {
    let mut answer = Vec::from(length.to_le_bytes());
    answer.resize(4 + bytes as usize, 0);
    Ok((answer, protocol()))
}

/// The answer that carries the part of `file` from `offset`.
fn part(file: &[u8], offset: u32) -> Result<(Vec<u8>, ProtocolName), RequestFailure> {
    let part = file[offset as usize..].iter().take(PART as usize);
    Ok(((file.len() as u32).to_le_bytes().iter().chain(part).copied().collect(), protocol()))
}

/// A file of `length` bytes for `range` of the chain `files` receives.
fn file(files: &Files, range: u32, length: u32) -> Vec<u8> {
    let blocks = files.chain.changes_range(range).unwrap();
    shukuzo_store::testing::changes_file(&files.chain, blocks, length as usize)
}

/// No fetch yet into `received` under `directory`, and the peer whose network it asks through.
async fn files(directory: &Path) -> (Files, Peer) {
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    (open(directory, &peer).await, peer)
}

/// The fetches of an empty store at `store` under `directory` into `received` beside it.
async fn open(directory: &Path, peer: &Peer) -> Files {
    let forks = [(shukuzo_test_support::generated::genesis().hash(), 0)];
    let (store, _) = history::tests::empty(&directory.join("store"), &forks, None);
    let network = Arc::clone(peer.network());
    let chain = Arc::clone(store.chain());
    Files::open(network, &protocol(), chain, directory.join("received")).await.unwrap()
}

/// The only provider's failed request is sent again once [`files::RETRY`] has passed, for the part it
/// did not send, and its file completes. Until then the step waits for that moment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_provider_that_failed_sends_the_parts_still_missing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (mut files, _peer) = files(directory.path()).await;
    let provider = PeerId::random();
    files.find(&[provider]);

    let file = file(&files, 0, LONG);
    files.follow(0, 0).unwrap();
    assert_eq!(files.sender(0), Some(provider));
    files.answer((0, 0), provider, part(&file, 0));
    files.follow(0, 0).unwrap();
    assert_eq!(files.sender(0), Some(provider));
    files.answer((0, PART), provider, Err(RequestFailure::Refused));
    files.follow(0, 0).unwrap();
    assert_eq!(files.sending(), 0);
    let Standing::Failed(at) = files.providers[&provider].standing else { panic!("not failed") };
    assert_eq!(files.wake, Some(at + files::RETRY));

    let _ = files.providers.insert(provider, self::provider(Standing::Failed(at - files::RETRY)));
    files.follow(0, 0).unwrap();
    assert_eq!(files.sender(0), Some(provider));
    files.answer((0, PART), provider, part(&file, PART));
    let (path, from) = files.complete(0).unwrap();
    assert_eq!(*from, provider);
    assert_eq!(fs::read(path).unwrap(), file);
}

/// While no request is free a range keeps the parts of a provider that failed. Then another
/// provider sends the file from its first part.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_changes_provider_with_a_free_request() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (mut files, _peer) = files(directory.path()).await;
    let [first, second] = [PeerId::random(), PeerId::random()];
    files.find(&[first]);
    files.follow(0, 0).unwrap();
    files.answer((0, 0), first, zeros(LONG, PART));
    files.follow(0, 0).unwrap();
    files.answer((0, PART), first, Err(RequestFailure::Refused));
    files.find(&[second]);
    while files.requests.len() < history::PARTS {
        files.requests.push(Box::pin(core::future::pending()));
    }

    files.follow(0, 0).unwrap();
    assert_eq!(files.ranges[&0].provider(), Some(first));
    files.requests.clear();
    files.follow(0, 0).unwrap();
    assert_eq!(files.sender(0), Some(second));
}

/// A provider sends one part more at once with each answer, in any order, and one fewer than
/// refused: a part refused beside others is asked for again and the provider keeps the range. After
/// a failure it starts at one again. The last parts, with the footer and the directory, come
/// before those between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_provider_sends_as_many_parts_as_its_answers_allow() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (mut files, _peer) = files(directory.path()).await;
    let provider = PeerId::random();
    files.find(&[provider]);
    let mut file = file(&files, 0, 9 * PART + 1);
    for place in 1_u8..8 {
        file[usize::from(place) * PART as usize] = place;
    }
    let sending = |files: &mut Files| -> Vec<u32> {
        // The answers come from the test, so the requests of the parts end here.
        files.requests.clear();
        files.follow(0, 0).unwrap();
        files.providers[&provider].sending.iter().map(|(_, offset)| offset / PART).collect()
    };
    let answer = |files: &mut Files, place: u8| {
        let offset = u32::from(place) * PART;
        files.answer((0, offset), provider, part(&file, offset));
    };

    assert_eq!(sending(&mut files), [0]);
    answer(&mut files, 0);
    assert_eq!(sending(&mut files), [8, 9]);
    answer(&mut files, 9);
    assert_eq!(sending(&mut files), [8]);
    answer(&mut files, 8);
    assert_eq!(sending(&mut files), [1, 2, 3, 4]);
    answer(&mut files, 2);
    assert_eq!(sending(&mut files), [1, 3, 4, 5, 6]);
    files.answer((0, 3 * PART), provider, Err(RequestFailure::Refused));
    assert_eq!(sending(&mut files), [1, 4, 5, 6]);
    // Four fill its queue, so a fifth is not asked for again.
    answer(&mut files, 1);
    assert_eq!(sending(&mut files), [3, 4, 5, 6]);
    answer(&mut files, 4);
    assert_eq!(sending(&mut files), [3, 5, 6, 7]);
    files.answer((0, 5 * PART), provider, Err(RequestFailure::Obsolete));
    assert_eq!(sending(&mut files), [3, 6, 7]);
    answer(&mut files, 3);
    assert_eq!(sending(&mut files), [6, 7]);
    answer(&mut files, 6);
    assert_eq!(sending(&mut files), [5, 7]);
    answer(&mut files, 7);
    assert!(files.complete(0).is_none());
    answer(&mut files, 5);
    assert_eq!(fs::read(&files.complete(0).unwrap().0).unwrap(), file);
}

/// A start keeps the whole files a run left and removes its parts. A lookup that names this node
/// itself adds no provider.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_keeps_the_whole_files() {
    let directory = shukuzo_test_utils::directory::scratch();
    let received = directory.path().join("received");
    fs::create_dir(&received).unwrap();
    for name in [String::from("1"), format!("2-{}", PeerId::random())] {
        fs::write(received.join(name), []).unwrap();
    }
    let (mut files, peer) = files(directory.path()).await;
    let own = peer.network().local_peer_id();
    files.find(&[own]);
    files.follow(1, 2).unwrap();
    assert_eq!(files.complete(1), Some(&(received.join("1"), own)));
    assert_eq!(files.sending(), 0);
    assert_eq!(fs::read_dir(&received).unwrap().count(), 1);
}

/// The reserved nodes and the peers a lookup finds are asked, each for one range at a time: those
/// that did not fail, a reserved node first, then the one that failed first. A range the cursor has
/// left goes with its file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reserved_node_is_asked_first_and_a_failed_provider_last() {
    let directory = shukuzo_test_utils::directory::scratch();
    let received = directory.path().join("received");
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    let mut idle = [PeerId::random(), PeerId::random()];
    idle.sort_unstable();
    let [found, reserved] = idle;
    let address = format!("/ip4/127.0.0.1/tcp/1/p2p/{reserved}").parse().unwrap();
    peer.network().add_reserved_peer(address).unwrap();
    while peer.network().reserved_peers().await.unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    let mut files = open(directory.path(), &peer).await;
    let (first, second) = (PeerId::random(), PeerId::random());
    files.find(&[first, second, found]);
    let ago = |times| provider(Standing::Failed(Instant::now() - files::RETRY * times));
    files.providers.extend([(first, ago(3)), (second, ago(2))]);

    files.follow(0, 9).unwrap();
    assert_eq!([0, 1, 2].map(|range| files.sender(range)), [reserved, found, first].map(Some));
    let file = file(&files, 0, 1000);
    files.answer((0, 0), reserved, part(&file, 0));
    assert!(files.complete(0).is_some());

    files.follow(1, 9).unwrap();
    assert!(files.complete(0).is_none());
    assert_eq!([1, 2, 3].map(|range| files.sender(range)), [found, first, reserved].map(Some));
    assert_eq!(fs::read_dir(&received).unwrap().count(), 3);
}

/// An answer of the wrong size refuses its provider for the run. A provider without the file, or
/// whose file's length changed, is not asked for that range again, only for others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_size_refuses_and_a_changed_length_lacks() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (mut files, _peer) = files(directory.path()).await;
    let provider = PeerId::random();
    files.find(&[provider]);

    files.follow(0, 0).unwrap();
    files.answer((0, 0), provider, zeros(0, 0));
    files.follow(0, 1).unwrap();
    assert_eq!((files.sender(0), files.sender(1)), (None, Some(provider)));
    files.answer((1, 0), provider, zeros(LONG, PART));
    files.follow(0, 1).unwrap();
    files.answer((1, PART), provider, zeros(LONG + 1, LONG + 1 - PART));
    files.follow(0, 2).unwrap();
    assert_eq!((files.sender(1), files.sender(2)), (None, Some(provider)));
    assert!(matches!(files.ranges[&1].held, Held::Nothing));

    let written = crate::cli::logging::tests::capture(|| {
        files.answer((2, 0), provider, zeros(LONG, 100));
    });
    assert_eq!(
        written,
        format!(
            "      Debug shukuzo::sync: Refused history peer=\"{provider}\" range=2 \
             reason=an answer of 104 bytes where 2097156 were due\n"
        )
    );
    files.find(&[provider]);
    files.follow(2, 9).unwrap();
    assert_eq!(files.sending(), 0);
}

/// A file whose footer or directory is not its range's refuses its provider before its other parts
/// are asked for, and nothing of it is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_is_checked_before_the_rest_is_asked_for() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (mut files, _peer) = files(directory.path()).await;
    let length = 4 * PART + PART / 2;
    let own = file(&files, 0, length);
    let zeros = vec![0; own.len()];
    for other in [zeros, file(&files, 1, length)] {
        let provider = PeerId::random();
        files.find(&[provider]);
        files.follow(0, 0).unwrap();
        assert_eq!(files.sender(0), Some(provider));
        files.answer((0, 0), provider, part(&other, 0));
        files.follow(0, 0).unwrap();
        assert_eq!(files.providers[&provider].sending, BTreeSet::from([(0, 4 * PART)]));
        files.answer((0, 4 * PART), provider, part(&other, 4 * PART));
        assert_eq!(files.providers[&provider].standing, Standing::Refused);
        assert_eq!(fs::read_dir(directory.path().join("received")).unwrap().count(), 0);
    }
}

/// Refusing one corrupted retained file clears only that range and leaves other kept ranges intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refusing_one_retained_file_keeps_other_retained_ranges() {
    let directory = shukuzo_test_utils::directory::scratch();
    let received = directory.path().join("received");
    fs::create_dir_all(&received).unwrap();
    fs::write(received.join("0"), b"corrupt").unwrap();
    fs::write(received.join("1"), b"valid").unwrap();
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    let mut files = open(directory.path(), &peer).await;
    let local = peer.network().local_peer_id();
    assert!(files.complete(0).is_some());
    assert!(files.complete(1).is_some());

    let reason = std::io::Error::other("corrupt range 0");
    files.refuse(0, &local, &reason).unwrap();
    assert!(files.complete(0).is_none());
    assert!(files.complete(1).is_some());
    assert!(!received.join("0").exists());
    assert!(received.join("1").exists());
    assert!(!files.providers.contains_key(&local));
}

/// A range no provider is left for is looked up, once in each interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_without_a_provider_is_looked_up() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (mut files, _peer) = files(directory.path()).await;
    let opened = files.looked_up;
    files.follow(0, 2).unwrap();
    assert_eq!(files.looked_up, opened);
    files.looked_up = opened - files::LOOKUP;
    files.follow(0, 2).unwrap();
    assert!(files.looked_up > opened);
}

/// The state is asked of the providers known, then of all of them each time a lookup names a new
/// one, and a lookup is due while none does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn found_providers_are_given_once_each() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (mut files, _peer) = files(directory.path()).await;
    let [first, second] = [PeerId::random(), PeerId::random()];
    let named = |providers: &[PeerId]| {
        Event::Dht(DhtEvent::ProvidersFound(history::key(&protocol()), providers.to_vec()))
    };
    files.find(&[first]);
    files.events = Box::pin(
        futures::stream::iter([named(&[first]), named(&[second, first])])
            .chain(futures::stream::pending()),
    );
    let opened = files.looked_up;
    files.looked_up = opened - files::LOOKUP;
    {
        let mut found = core::pin::pin!(files.found());
        assert_eq!(found.next().await, Some(BTreeSet::from([first])));
        assert_eq!(found.next().await, Some(BTreeSet::from([first, second])));
        let waited = tokio::time::timeout(Duration::from_millis(10), found.next()).await;
        let _ = waited.unwrap_err();
    }
    assert!(files.looked_up > opened);
}
