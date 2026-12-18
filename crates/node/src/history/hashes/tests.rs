//! Hash files over a generated chain, its headers served by an honest peer and one that forges
//! the first header of every response.

use core::num::NonZeroU32;
use core::time::Duration;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use futures::StreamExt as _;
use futures::channel::oneshot;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_network::{PeerId, ProtocolName, ReputationChange, RequestFailure};
use sc_network_common::sync::message::{BlockData, BlockRequest, Direction, FromBlock};
use sc_network_sync::SyncEvent;
use sc_network_sync::block_relay_protocol::{BlockDownloader, BlockResponseError};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::chain::Request;
use shukuzo_test_support::generated;
use tokio::sync::watch;

use crate::backfill::Handlers;
use crate::history::Peers;
use crate::history::hashes::Hashes;
use crate::request::rep;
use crate::warp::WarpError;

/// The generated chain's last block.
const TOP: u32 = 300;

/// The generated chain from genesis to [`TOP`], each block's state its parent's.
fn headers() -> Vec<Header> {
    let mut headers = vec![generated::genesis()];
    for _ in 0..TOP {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    headers
}

/// Serves the chain's headers newest first; `forger` changes each response's first header.
struct Serving {
    headers: Vec<Header>,
    forger: PeerId,
    protocol: ProtocolName,
}

impl core::fmt::Debug for Serving {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("Serving")
    }
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for Serving {
    fn protocol_name(&self) -> &ProtocolName {
        &self.protocol
    }

    async fn download_blocks(
        &self,
        who: PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled> {
        assert_eq!(request.direction, Direction::Descending);
        let FromBlock::Number(top) = request.from else { panic!("a request by number") };
        let mut headers: Vec<Header> = (0..request.max.unwrap())
            .map_while(|below| top.checked_sub(below))
            .map(|number| self.headers[number as usize].clone())
            .collect();
        if who == self.forger {
            headers[0].state_root = sp_core::H256::repeat_byte(1);
        }
        let response = sc_network_sync::BlockResponse {
            blocks: headers
                .into_iter()
                .map(|header| sc_network_sync::BlockData {
                    hash: header.hash().0.to_vec(),
                    header: header.encode(),
                    ..Default::default()
                })
                .collect(),
        };
        Ok(Ok((prost_sdk::Message::encode_to_vec(&response), self.protocol.clone())))
    }

    fn block_response_into_blocks(
        &self,
        _: &BlockRequest<Block>,
        _: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        unreachable!("history decodes its responses itself")
    }
}

/// Runs `test` with the peers a descent asks over a store at `directory`, and the reports made of
/// them: the forger connects first, so the first window is asked of it alone, then the honest peer.
async fn with_peers<T: AsyncFnOnce(&mut Peers<'_>)>(
    directory: &Path,
    headers: &[Header],
    test: T,
) -> Vec<(PeerId, ReputationChange)> {
    let (chain, _) = Request::try_new(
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
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let (honest, forger) = (PeerId::random(), PeerId::random());
    let serving = Serving { headers: headers.to_vec(), forger, protocol: "/blocks/1".into() };
    let downloader = crate::request::Downloader::new(Arc::new(serving), store, requests);
    let connected = [forger, honest].map(SyncEvent::PeerConnected);
    let reports = Mutex::new(Vec::new());
    let report = |peer: PeerId, change: ReputationChange| reports.lock().push((peer, change));
    let disconnect = |_: PeerId| {};
    let status = watch::Sender::new(None);
    let mut peers = Peers {
        downloader: &downloader,
        events: Box::pin(futures::stream::iter(connected).chain(futures::stream::pending())),
        connected: crate::fetch::Latencies::new(),
        blocks_per_request: 64,
        timeout: Duration::from_secs(60),
        ahead: 64,
        handlers: Handlers { report: &report, disconnect: &disconnect },
        status: &status,
    };
    test(&mut peers).await;
    drop(peers);
    reports.into_inner()
}

/// A descent records every block's hash down to its first block, refusing the forged headers, and
/// a restart deletes a partial file and adds one file from its new target down to the highest
/// recorded block, linked to it. An entry that is no history file refuses the directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_descent_records_every_hash_and_a_restart_tops_it_up() {
    let scratch = shukuzo_test_utils::directory::scratch();
    let directory = scratch.path().join("history");
    fs::create_dir_all(&directory).unwrap();
    let mut headers = headers();
    let forced = sp_consensus_grandpa::ConsensusLog::<u32>::ForcedChange(
        225,
        sp_consensus_grandpa::ScheduledChange { next_authorities: Vec::new(), delay: 1 },
    );
    headers[250].digest.push(sp_runtime::DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        forced.encode(),
    ));
    for number in 251..headers.len() {
        headers[number].parent_hash = headers[number - 1].hash();
    }
    let reports = with_peers(&scratch.path().join("store"), &headers, async |peers| {
        let mut hashes = Hashes::open(&directory).unwrap();
        hashes.descend(peers, &headers[200], 0, None).await.unwrap();
        let first_run = fs::read(directory.join("hashes-200")).unwrap();
        assert_eq!(first_run.len(), 201 * 32 + 8);
        assert_eq!(&first_run[201 * 32..], crate::history::hashes::TRAILER);
        drop(hashes);
        let partial = directory.join("hashes-250.partial");
        fs::write(&partial, [0; 32]).unwrap();

        let mut hashes = Hashes::open(&directory).unwrap();
        assert!(!partial.exists());
        assert_eq!(hashes.top(), Some(200));
        let below = hashes.record(200).unwrap();
        hashes.descend(peers, &headers[TOP as usize], 201, Some(&below)).await.unwrap();
        let second_run = fs::read(directory.join(format!("hashes-{TOP}"))).unwrap();
        assert_eq!(second_run.len(), 100 * 32 + 8 + 16);
        assert_eq!(&second_run[100 * 32..100 * 32 + 8], crate::history::hashes::TRAILER);
        assert_eq!(hashes.forced, [(225, 251)]);
        let hashes = Hashes::open(&directory).unwrap();
        assert_eq!(hashes.forced, [(225, 251)]);
        for header in &headers {
            assert_eq!(hashes.record(header.number).unwrap(), header.hash());
        }
        let error = hashes.record(TOP + 1).unwrap_err();
        assert_eq!(error.to_string(), format!("no hash file records block #{}", TOP + 1));
        let foreign = directory.join("foreign");
        fs::write(&foreign, []).unwrap();
        let Err(error @ WarpError::Foreign { path: _ }) = Hashes::open(&directory) else {
            panic!("an entry that is no history file refuses the directory")
        };
        assert_eq!(error.to_string(), format!("{} is not a history file", foreign.display()));
    })
    .await;
    assert_ne!(reports, []);
    assert!(reports.iter().all(|(_, change)| *change == rep::VERIFICATION_FAIL));
}

/// A descent whose first block's parent is not the hash recorded below it is refused, and its
/// partial file is deleted at the next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_descent_that_does_not_link_below_is_refused() {
    let scratch = shukuzo_test_utils::directory::scratch();
    let directory = scratch.path().join("history");
    fs::create_dir_all(&directory).unwrap();
    let headers = headers();
    let _ = with_peers(&scratch.path().join("store"), &headers, async |peers| {
        let mut hashes = Hashes::open(&directory).unwrap();
        let below = sp_core::H256::repeat_byte(9);
        let error =
            hashes.descend(peers, &headers[TOP as usize], 101, Some(&below)).await.unwrap_err();
        assert!(matches!(error, WarpError::Records { number: 100 }));
        assert_eq!(
            error.to_string(),
            "the hash files do not record block #100 as its child names it"
        );
        assert!(directory.join(format!("hashes-{TOP}.partial")).exists());
        assert_eq!(Hashes::open(&directory).unwrap().top(), None);
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);
    })
    .await;
}

#[test]
fn hash_files_refuse_missing_or_wrong_trailer() {
    for bad in [
        vec![0x11_u8; 32],
        [&[0x11_u8; 32][..], b"SZHSH000"].concat(),
        crate::history::hashes::TRAILER.to_vec(),
        vec![0x11_u8; 7],
    ] {
        let scratch = shukuzo_test_utils::directory::scratch();
        let path = scratch.path().join("hashes-0");
        fs::write(&path, &bad).unwrap();
        assert!(
            matches!(Hashes::open(scratch.path()), Err(WarpError::Foreign { path: _ })),
            "{bad:?}"
        );
    }
}
