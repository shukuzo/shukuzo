//! The fetch rules, over a network service that reaches no peer: each answer is handed to the
//! fetches as a provider's would arrive.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use sc_network::{DhtEvent, Event, PeerId, ProtocolName, RequestFailure};
use shukuzo_test_support::network::Peer;
use sp_core::H256;
use tokio::time::Instant;

use crate::history;
use crate::history::files::{self, Files, Held, Part, Standing};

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

    /// The provider sending a part of `range`'s file.
    fn sender(&self, range: u32) -> Option<PeerId> {
        let mut sending = self.providers.iter();
        sending
            .find(|(_, standing)| **standing == Standing::Sending(range))
            .map(|(provider, _)| *provider)
    }

    /// Applies `peer`'s answer to the request for a part of `range`'s file.
    fn answer(
        &mut self,
        range: u32,
        peer: PeerId,
        response: Result<(Vec<u8>, ProtocolName), RequestFailure>,
    ) {
        self.answered(Part { range, peer, response }).unwrap();
    }
}

fn protocol() -> ProtocolName {
    history::protocol(&GENESIS, None)
}

/// An answer naming a file of `length` bytes and carrying `bytes` bytes of it.
fn part(length: u32, bytes: u32) -> Result<(Vec<u8>, ProtocolName), RequestFailure> {
    let mut answer = Vec::from(length.to_le_bytes());
    answer.resize(4 + bytes as usize, 7);
    Ok((answer, protocol()))
}

/// No fetch yet into `received` under `directory`, and the peer whose network it asks through.
async fn files(directory: &Path) -> (Files, Peer) {
    let peer = shukuzo_test_support::network::polled_peer(&GENESIS);
    let network = Arc::clone(peer.network());
    let files = Files::open(network, &protocol(), directory.join("received")).await;
    (files.unwrap(), peer)
}

/// The only provider's failed request is sent again once a request's time has passed, from the
/// last part it sent, and its file completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_provider_that_failed_goes_on_from_its_last_part() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (mut files, _peer) = files(directory.path()).await;
    let provider = PeerId::random();
    files.find(&[provider]);

    files.follow(0, 0).unwrap();
    assert_eq!(files.sender(0), Some(provider));
    files.answer(0, provider, part(LONG, PART));
    assert_eq!(files.sender(0), Some(provider));
    files.answer(0, provider, Err(RequestFailure::Refused));
    files.follow(0, 0).unwrap();
    assert_eq!(files.sending(), 0);

    let _ = files.providers.insert(provider, Standing::Failed(Instant::now() - history::TIMEOUT));
    files.follow(0, 0).unwrap();
    assert_eq!(files.sender(0), Some(provider));
    files.answer(0, provider, part(LONG, LONG - PART));
    let (path, from) = files.complete(0).unwrap();
    assert_eq!(*from, provider);
    assert_eq!(fs::metadata(path).unwrap().len(), u64::from(LONG));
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
    let mut files =
        Files::open(Arc::clone(peer.network()), &protocol(), received.clone()).await.unwrap();
    let (first, second) = (PeerId::random(), PeerId::random());
    files.find(&[first, second, found]);
    let ago = |times| Standing::Failed(Instant::now() - history::TIMEOUT * times);
    files.providers.extend([(first, ago(3)), (second, ago(2))]);

    files.follow(0, 9).unwrap();
    assert_eq!([0, 1, 2].map(|range| files.sender(range)), [reserved, found, first].map(Some));
    files.answer(0, reserved, part(100, 100));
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
    files.answer(0, provider, part(0, 0));
    files.follow(0, 1).unwrap();
    assert_eq!((files.sender(0), files.sender(1)), (None, Some(provider)));
    files.answer(1, provider, part(LONG, PART));
    files.answer(1, provider, part(LONG + 1, LONG + 1 - PART));
    files.follow(0, 2).unwrap();
    assert_eq!((files.sender(1), files.sender(2)), (None, Some(provider)));
    assert!(matches!(files.ranges[&1].held, Held::Nothing));

    let written = crate::cli::logging::tests::capture(|| {
        files.answer(2, provider, part(LONG, 100));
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
