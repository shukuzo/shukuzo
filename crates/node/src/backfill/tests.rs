/// The limits a test backfill runs with besides the protocol's request timeout.
struct Bounds {
    /// Most blocks in one request.
    blocks_per_request: u32,
    /// Most unverified justifications held at once.
    justifications: usize,
}

async fn run_backfill(
    store: Arc<Store>,
    inner: Arc<dyn BlockDownloader<Block>>,
    requests: Arc<shukuzo_store::execution::Requests>,
    subscribe: impl FnOnce() -> futures::stream::BoxStream<'static, SyncEvent>,
    watches: crate::backfill::Watches,
    bounds: Bounds,
    handlers: crate::backfill::Handlers<
        impl Fn(PeerId, ReputationChange) + Send + Sync,
        impl Fn(PeerId) + Send + Sync,
    >,
) -> Result<(), crate::backfill::BackfillError> {
    let timeout = block_timeout(&store);
    let downloader = crate::request::Downloader::new(inner, Arc::clone(&store), requests);
    let Bounds { blocks_per_request, justifications } = bounds;
    crate::backfill::backfill(
        store,
        downloader,
        subscribe,
        watches,
        crate::backfill::Limits { blocks_per_request, justifications, timeout },
        handlers,
    )
    .await
}

fn block_timeout(store: &Store) -> Duration {
    let (sender, _requests) = async_channel::bounded(1);
    sc_network_sync::block_request_handler::generate_protocol_config::<
        _,
        Block,
        sc_network::Litep2pNetworkBackend,
    >(
        &sc_network::config::ProtocolId::from("backfill-test"),
        store.chain().genesis_hash(),
        None,
        sender,
    )
    .request_timeout
}

/// The blocks each backfill request asks for, as the service passes them where the flag is
/// absent.
const BLOCKS_PER_REQUEST: u32 = crate::cli::MAX_BLOCKS_PER_REQUEST;

async fn backfill(
    store: Arc<Store>,
    downloader: Arc<dyn BlockDownloader<Block>>,
    peers: futures::stream::BoxStream<'static, SyncEvent>,
    waiting: tokio::sync::watch::Sender<Option<u32>>,
    report: impl Fn(PeerId, ReputationChange) + Send + Sync,
) -> Result<(), crate::backfill::BackfillError> {
    let counts = request_counts(&store);
    run_backfill(
        store,
        downloader,
        counts,
        move || peers,
        crate::backfill::Watches {
            waiting,
            counts: tokio::sync::watch::channel(Counts::default()).0,
        },
        Bounds {
            blocks_per_request: BLOCKS_PER_REQUEST,
            justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
        },
        crate::backfill::Handlers { report, disconnect: |_| {} },
    )
    .await
}
use core::time::Duration;
use futures::channel::oneshot;
use futures::{FutureExt as _, StreamExt as _};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode};
use parking_lot::Mutex;
use redb::{ReadableDatabase as _, ReadableTableMetadata as _, TableHandle as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_network::request_responses::OutboundFailure;
use sc_network::{PeerId, ProtocolName, ReputationChange, RequestFailure};
use sc_network_common::sync::message::{
    BlockAttributes, BlockData, BlockRequest, Direction, FromBlock,
};
use sc_network_sync::SyncEvent;
use sc_network_sync::block_relay_protocol::{BlockDownloader, BlockResponseError};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::finality::WarpSyncFragment;
use shukuzo_test_support::generated;
use shukuzo_test_utils::wait;
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::{H256, Pair as _};
use sp_runtime::OpaqueExtrinsic;
use sp_storage::StateVersion;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use crate::backfill::{Backfill, Counts, Delivery, Fetching, Proof, Required, Target, Window};
use crate::request::rep;

fn request_counts(store: &Arc<Store>) -> Arc<shukuzo_store::execution::Requests> {
    Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    )
}

/// Sync's event stream naming `peers` connected, then nothing more.
fn connected(peers: &[PeerId]) -> futures::stream::BoxStream<'static, SyncEvent> {
    let connected: Vec<_> = peers.iter().copied().map(SyncEvent::PeerConnected).collect();
    Box::pin(futures::stream::iter(connected).chain(futures::stream::pending()))
}

/// The blocks above genesis of the generated chain: three requests' worth and a shorter one.
const BLOCKS: u32 = 3 * BLOCKS_PER_REQUEST + 50;
const ANSWER: Duration = Duration::from_secs(60);

/// The generated chain from genesis, each block's state its parent's and its body empty.
fn headers() -> Vec<Header> {
    let mut headers = vec![generated::genesis()];
    for _ in 0..BLOCKS {
        let parent = &headers[headers.len() - 1];
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    headers
}

fn encoded_response(blocks: Vec<(Header, Vec<OpaqueExtrinsic>)>) -> Vec<u8> {
    prost_sdk::Message::encode_to_vec(&sc_network_sync::BlockResponse {
        blocks: blocks
            .into_iter()
            .map(|(header, body)| sc_network_sync::BlockData {
                hash: header.hash().0.to_vec(),
                header: header.encode(),
                body: body.iter().map(Encode::encode).collect(),
                receipt: Vec::new(),
                message_queue: Vec::new(),
                justification: Vec::new(),
                is_empty_justification: false,
                justifications: Vec::new(),
                indexed_body: Vec::new(),
            })
            .collect(),
    })
}

/// The store at `directory` over the generated chain finalized from genesis, as a node opens it
/// under `pruning`, and the chain's genesis storage.
fn open(
    directory: &Path,
    pruning: Option<shukuzo_store::pruning::Pruning>,
) -> (Arc<Store>, sp_storage::Storage) {
    open_with_forks(directory, pruning, &[(generated::genesis().hash(), 0)])
}

fn open_with_forks(
    directory: &Path,
    pruning: Option<shukuzo_store::pruning::Pruning>,
    forks: &[(H256, u32)],
) -> (Arc<Store>, sp_storage::Storage) {
    open_with_blocks_per_file(directory, pruning, forks, 2048)
}

fn open_with_blocks_per_file(
    directory: &Path,
    pruning: Option<shukuzo_store::pruning::Pruning>,
    forks: &[(H256, u32)],
    blocks_per_file: u32,
) -> (Arc<Store>, sp_storage::Storage) {
    let (chain, storage) = Request::new(
        &generated::document(forks),
        &crate::tests::executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
    )
    .unwrap();
    let store = Store::open(
        directory,
        chain,
        Vec::new(),
        pruning,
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
    (store, storage)
}

/// A store at `directory` over the generated chain finalized from genesis, warp-synced to the last
/// of `headers`, as the SDK's warp sync imports its target.
fn warped(
    directory: &Path,
    headers: &[Header],
    pruning: Option<shukuzo_store::pruning::Pruning>,
) -> Arc<Store> {
    warped_through(directory, headers, pruning, &[])
}

fn warped_through(
    directory: &Path,
    headers: &[Header],
    pruning: Option<shukuzo_store::pruning::Pruning>,
    fragments: &[u32],
) -> Arc<Store> {
    warped_with_blocks_per_file(directory, headers, pruning, fragments, 2048)
}

fn warped_with_blocks_per_file(
    directory: &Path,
    headers: &[Header],
    pruning: Option<shukuzo_store::pruning::Pruning>,
    fragments: &[u32],
    blocks_per_file: u32,
) -> Arc<Store> {
    let forks: Vec<_> = core::iter::once((generated::genesis().hash(), 0))
        .chain(fragments.iter().map(|number| (headers[*number as usize].hash(), *number)))
        .collect();
    let (store, storage) = open_with_blocks_per_file(directory, pruning, &forks, blocks_per_file);
    warp(&store, storage, headers, fragments);
    store
}

/// Warp-syncs `store` to the last of `headers` through the `fragments` blocks, as the SDK's warp
/// sync imports its target.
fn warp(store: &Store, storage: sp_storage::Storage, headers: &[Header], fragments: &[u32]) {
    let target = &headers[headers.len() - 1];
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let import = store.import_lock().write();
    let fragment = |header: &Header| WarpSyncFragment {
        header: header.clone(),
        justification: shukuzo_test_support::justification::justification(
            header,
            core::slice::from_ref(&key),
            1,
            0,
        ),
    };
    let fragments: Vec<_> = fragments
        .iter()
        .map(|number| fragment(&headers[*number as usize]))
        .chain(core::iter::once(fragment(target)))
        .collect();
    store.warp(&fragments).unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    drop(import);
}

mod concurrency;

/// Three peers of the generated chain behind the SDK block downloader's interface: `honest`
/// answers as the SDK's block request handler does, `invalid_link` replaces the first header of
/// every response, `invalid_body` the first body. It records the most windows below the store's
/// lowest block that were requested at once.
struct Peers {
    headers: Vec<Header>,
    honest: PeerId,
    invalid_link: PeerId,
    invalid_body: PeerId,
    protocol: ProtocolName,
    store: Arc<Store>,
    requested: Mutex<BTreeSet<u32>>,
    peak: Mutex<usize>,
}

impl core::fmt::Debug for Peers {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("Peers")
    }
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for Peers {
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
        // reason: block responses are bounded separately from a single overflowed proof.
        if request.fields
            == BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION
        {
            let lowest = self.store.lowest_block().unwrap().unwrap().number;
            assert!(top < lowest, "{top} at or above the lowest block {lowest}");
            let mut requested = self.requested.lock();
            requested.retain(|requested| *requested < lowest);
            let _ = requested.insert(top);
            let mut peak = self.peak.lock();
            *peak = (*peak).max(requested.len());
        } else {
            assert_eq!(request.fields, BlockAttributes::JUSTIFICATION);
        }
        let mut blocks: Vec<(Header, Vec<OpaqueExtrinsic>)> = (0..request.max.unwrap())
            .map_while(|below| top.checked_sub(below))
            .map(|number| (self.headers[number as usize].clone(), Vec::new()))
            .collect();
        if who == self.invalid_link {
            blocks[0].0.state_root = H256::repeat_byte(1);
        }
        if who == self.invalid_body {
            blocks[0].1 = vec![OpaqueExtrinsic::from_bytes(&vec![1u8; 4].encode()).unwrap()];
        }
        Ok(Ok((encoded_response(blocks), self.protocol.clone())))
    }

    fn block_response_into_blocks(
        &self,
        _: &BlockRequest<Block>,
        response: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        let blocks = <Vec<(Header, Vec<OpaqueExtrinsic>)>>::decode(&mut response.as_slice())
            .map_err(|error| BlockResponseError::DecodeFailed(error.to_string()))?;
        Ok(blocks
            .into_iter()
            .map(|(header, body)| BlockData::<Block> {
                hash: header.hash(),
                header: Some(header),
                body: Some(body),
                indexed_body: None,
                receipt: None,
                message_queue: None,
                justification: None,
                justifications: None,
            })
            .collect())
    }
}

/// Backfill over a generated chain from genesis: a store warp-synced to its head backfills every
/// block below it newest first from three peers, two of which forge the first block of every
/// response they serve, its header or its body. The store refuses each invalid response before
/// writing, its peer alone is reported, another peer serves the window, several windows are
/// requested at once but never more than the range holds, the store keeps every header and body
/// to genesis, and justifications settle once their sets derive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_reaches_genesis_past_invalid_peers() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers();
    let store = warped_through(directory.path(), &headers, None, &[BLOCKS / 2]);
    let peers = Arc::new(Peers {
        headers: headers.clone(),
        honest: PeerId::random(),
        invalid_link: PeerId::random(),
        invalid_body: PeerId::random(),
        protocol: ProtocolName::from("/sync/2"),
        store: Arc::clone(&store),
        requested: Mutex::new(BTreeSet::new()),
        peak: Mutex::new(0),
    });
    let (honest, invalid) = (peers.honest, [peers.invalid_link, peers.invalid_body]);
    let reports = Arc::new(Mutex::new(Vec::new()));
    tokio::time::timeout(
        ANSWER,
        backfill(
            Arc::clone(&store),
            Arc::<Peers>::clone(&peers),
            connected(&[invalid[0], invalid[1], honest]),
            tokio::sync::watch::channel(None).0,
            {
                let reports = Arc::clone(&reports);
                move |peer, change| reports.lock().push((peer, change))
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[0]));
    assert_eq!(store.justified().unwrap(), Some(1));
    assert_eq!(store.info().block_gap, None);
    for header in &headers[1..] {
        assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
        assert_eq!(
            sp_blockchain::Backend::body(&*store, header.hash()).unwrap(),
            Some(Vec::new()),
            "block {}",
            header.number
        );
    }
    let reports = reports.lock();
    assert!(
        reports
            .iter()
            .all(|(peer, change)| invalid.contains(peer) && *change == rep::VERIFICATION_FAIL),
        "{reports:?}"
    );
    for peer in invalid {
        assert!(reports.iter().any(|(reported, _)| *reported == peer), "{reports:?}");
    }
    let peak = *peers.peak.lock();
    let windows = BLOCKS.div_ceil(BLOCKS_PER_REQUEST) as usize;
    assert!((2..=windows).contains(&peak), "{peak}");
}

/// A warp target at block 1 plans one window, down to genesis, whose hash its parent hash must be,
/// and backfill ends with the chain input's genesis as the lowest block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warp_target_at_block_one_reaches_genesis() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers()[..=1].to_vec();
    let store = warped(directory.path(), &headers, None);
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[1]));
    let peers = Arc::new(Peers {
        headers: headers.clone(),
        honest: PeerId::random(),
        invalid_link: PeerId::random(),
        invalid_body: PeerId::random(),
        protocol: ProtocolName::from("/sync/2"),
        store: Arc::clone(&store),
        requested: Mutex::new(BTreeSet::new()),
        peak: Mutex::new(0),
    });
    let honest = peers.honest;
    tokio::time::timeout(
        ANSWER,
        backfill(
            Arc::clone(&store),
            Arc::<Peers>::clone(&peers),
            connected(&[honest]),
            tokio::sync::watch::channel(None).0,
            |peer, change| panic!("{peer} reported: {change:?}"),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[0]));
    assert_eq!(*peers.requested.lock(), BTreeSet::from([0]));
}

/// A request whose peer sends no response until the test allows it.
struct Asked {
    peer: PeerId,
    request: BlockRequest<Block>,
    answer: oneshot::Sender<Result<Vec<u8>, RequestFailure>>,
}

impl Asked {
    fn top(&self) -> u32 {
        match self.request.from {
            FromBlock::Number(top) => top,
            FromBlock::Hash(_) => panic!("backfill requests blocks by number"),
        }
    }

    fn response(&self, headers: &[Header], invalid: bool) -> Vec<u8> {
        let mut blocks: Vec<(Header, Vec<OpaqueExtrinsic>)> = (0..self.request.max.unwrap())
            .map_while(|below| self.top().checked_sub(below))
            .map(|number| (headers[number as usize].clone(), Vec::new()))
            .collect();
        if invalid {
            blocks[0].0.state_root = H256::repeat_byte(1);
        }
        encoded_response(blocks)
    }

    fn answer(self, headers: &[Header], invalid: bool) {
        let response = self.response(headers, invalid);
        self.answer.send(Ok(response)).unwrap();
    }

    /// No block, as the SDK's block request handler answers for a block it holds no body of
    /// (`block_request_handler.rs:402-407`).
    fn empty(self) {
        self.answer.send(Ok(Vec::new())).unwrap();
    }
}

/// The native downloader seam with response ownership in the test. Every unresolved request below
/// the authenticated frontier counts; decoded replies held behind a higher response do not.
struct PausedPeers {
    protocol: ProtocolName,
    store: std::sync::Weak<Store>,
    asked: tokio::sync::mpsc::Sender<Asked>,
    requested: Mutex<Vec<(PeerId, BlockRequest<Block>)>>,
    unlinked: Mutex<BTreeSet<u32>>,
    /// The peers with a request in flight, each at most once.
    asking: Mutex<BTreeSet<PeerId>>,
    peak: Mutex<usize>,
    decoded: core::sync::atomic::AtomicUsize,
}

/// The windows of one file range of the store `store` names.
fn store_windows(store: &std::sync::Weak<Store>) -> usize {
    store.upgrade().unwrap().chain().blocks_per_file().div_ceil(BLOCKS_PER_REQUEST) as usize
}

impl core::fmt::Debug for PausedPeers {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("PausedPeers")
    }
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for PausedPeers {
    fn protocol_name(&self) -> &ProtocolName {
        &self.protocol
    }

    async fn download_blocks(
        &self,
        who: PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled> {
        assert_eq!(request.direction, Direction::Descending);
        let FromBlock::Number(top) = request.from else {
            panic!("backfill requests blocks by number")
        };
        assert!(request.max.unwrap() <= BLOCKS_PER_REQUEST);
        if request.fields.contains(BlockAttributes::HEADER) {
            let lowest = self.store.upgrade().unwrap().lowest_block().unwrap().unwrap().number;
            if request.fields.contains(BlockAttributes::JUSTIFICATION) {
                assert!(top < lowest, "{top} at or above authenticated block {lowest}");
            } else {
                assert!(top >= lowest, "{top} below authenticated block {lowest}");
            }
            let mut unlinked = self.unlinked.lock();
            let _ = unlinked.insert(top);
            let mut peak = self.peak.lock();
            *peak = (*peak).max(unlinked.len());
            // reason: two fetched ranges of windows bound the data requests in flight.
            let windows = 2 * store_windows(&self.store);
            assert!(
                unlinked.len() <= windows,
                "{} pending requests exceed {windows}",
                unlinked.len()
            );
        } else {
            assert_eq!(request.fields, BlockAttributes::JUSTIFICATION);
        }
        self.requested.lock().push((who, request.clone()));
        assert!(self.asking.lock().insert(who), "{who} asked while asked");
        let (answer, response) = oneshot::channel();
        self.asked.send(Asked { peer: who, request, answer }).await.unwrap();
        let response = response.await;
        let _ = self.asking.lock().remove(&who);
        let _ = self.unlinked.lock().remove(&top);
        Ok(response?.map(|bytes| {
            let _ = self.decoded.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            (bytes, self.protocol.clone())
        }))
    }

    fn block_response_into_blocks(
        &self,
        request: &BlockRequest<Block>,
        response: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        let blocks = <Vec<(Header, Vec<OpaqueExtrinsic>)>>::decode(&mut response.as_slice())
            .map_err(|error| BlockResponseError::DecodeFailed(error.to_string()))?;
        Ok(blocks
            .into_iter()
            .map(|(header, body)| BlockData::<Block> {
                hash: header.hash(),
                header: Some(header),
                body: if request.fields.contains(BlockAttributes::BODY) {
                    Some(body)
                } else {
                    None
                },
                indexed_body: None,
                receipt: None,
                message_queue: None,
                justification: None,
                justifications: None,
            })
            .collect())
    }
}

fn paused(store: &Arc<Store>) -> (Arc<PausedPeers>, tokio::sync::mpsc::Receiver<Asked>) {
    // reason: every request the tests' peers have in flight fits, so none waits to be seen.
    let (asked, received) = tokio::sync::mpsc::channel(64);
    (
        Arc::new(PausedPeers {
            protocol: ProtocolName::from("/sync/2"),
            store: Arc::downgrade(store),
            asked,
            requested: Mutex::new(Vec::new()),
            unlinked: Mutex::new(BTreeSet::new()),
            asking: Mutex::new(BTreeSet::new()),
            peak: Mutex::new(0),
            decoded: core::sync::atomic::AtomicUsize::new(0),
        }),
        received,
    )
}

/// More windows than the tests' peers, so idle windows remain beside every request.
fn saturated_headers() -> Vec<Header> {
    let mut headers = headers();
    while headers.len() <= 10 * BLOCKS_PER_REQUEST as usize {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    headers
}

type Driver<'a> =
    core::pin::Pin<Box<dyn Future<Output = Result<(), crate::backfill::BackfillError>> + 'a>>;

async fn requested(
    driver: &mut Driver<'_>,
    received: &mut tokio::sync::mpsc::Receiver<Asked>,
) -> Asked {
    wait::value(
        "backfill issues its next request",
        shukuzo_test_utils::process::PROGRESS,
        || "no request received".to_owned(),
        async { format!("backfill ended before its expected request: {:?}", driver.await) },
        received.recv(),
    )
    .await
    .expect("backfill request channel closed")
}

// reason: a request's download runs as backfill polls its answer.
async fn asked(
    backfill: &mut Backfill,
    received: &mut tokio::sync::mpsc::Receiver<Asked>,
) -> Asked {
    wait::completed("the backfill request is dispatched", async {
        tokio::select! {
            _ = backfill.requests.next() => panic!("answered before asked"),
            request = received.recv() => request.unwrap(),
        }
    })
    .await
}

async fn progressed<T: core::fmt::Debug>(
    what: &str,
    driver: &mut Driver<'_>,
    read: impl Fn() -> T,
    ready: impl Fn(&T) -> bool,
) {
    wait::value(
        what,
        shukuzo_test_utils::process::PROGRESS,
        || format!("{:?}", read()),
        async { format!("backfill ended before {what}: {:?}", driver.await) },
        async {
            // reason: decoded response counts and file locks have no change notification.
            while !ready(&read()) {
                tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
            }
        },
    )
    .await;
}

/// Polls through internal self-wakes after blocking reservations reached their observed requests.
/// The frontier response has not been supplied, so only controlled replies can make progress.
fn parked(driver: &mut Driver<'_>) {
    struct Woken(core::sync::atomic::AtomicBool);
    impl std::task::Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, core::sync::atomic::Ordering::Relaxed);
        }
    }
    let woken = Arc::new(Woken(core::sync::atomic::AtomicBool::new(false)));
    let waker = core::task::Waker::from(Arc::clone(&woken));
    let mut context = core::task::Context::from_waker(&waker);
    for _ in 0..64 {
        woken.0.store(false, core::sync::atomic::Ordering::Relaxed);
        assert!(driver.as_mut().poll(&mut context).is_pending());
        if !woken.0.load(core::sync::atomic::Ordering::Relaxed) {
            return;
        }
    }
    panic!("backfill did not wait for its held frontier response");
}

async fn finish(
    driver: &mut Driver<'_>,
    received: &mut tokio::sync::mpsc::Receiver<Asked>,
    headers: &[Header],
    invalid: Option<PeerId>,
) {
    let answered = core::cell::Cell::new(0usize);
    wait::value(
        "backfill completes",
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} requests answered", answered.get()),
        core::future::pending(),
        async {
            loop {
                tokio::select! {
                    result = driver.as_mut() => {
                        result.unwrap();
                        return;
                    },
                    request = received.recv() => {
                        let request = request.expect("backfill request channel closed before completion");
                        let malicious = Some(request.peer) == invalid;
                        request.answer(headers, malicious);
                        answered.set(answered.get() + 1);
                    },
                }
            }
        },
    )
    .await;
}

fn complete(store: &Store, headers: &[Header]) {
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[0]));
    assert_eq!(store.justified().unwrap(), Some(1));
    for header in headers {
        assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
        assert_eq!(
            sp_blockchain::Backend::body(store, header.hash()).unwrap(),
            Some(Vec::new()),
            "block {}",
            header.number
        );
    }
}

/// Held replies do not consume requests: each connected peer is asked for its own nearest
/// window at once, and each answered peer, its reply held for the block above it whatever order
/// replies arrive in, is asked for the next window. A malicious highest link changes no stored
/// frontier, and its window waits for a peer that has not failed it; retrying that window with an
/// honest peer then imports the held replies and finishes at genesis.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_bounds_pending_and_held_responses() {
    tokio::time::timeout(ANSWER, async {
        const PEERS: usize = 5;
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = saturated_headers();
        let store = warped(directory.path(), &headers, None);
        let target = headers.last().unwrap().number;
        let windows = target.div_ceil(BLOCKS_PER_REQUEST) as usize;
        assert_eq!(windows, 2 * PEERS, "{windows} windows");
        let (peers, mut received) = paused(&store);
        let known: Vec<_> = (0..PEERS).map(|_| PeerId::random()).collect();
        let reports = Arc::new(Mutex::new(Vec::new()));
        let reporting = Arc::clone(&reports);

        let (published, counts) = tokio::sync::watch::channel(Counts::default());
        let mut observations = Vec::new();
        let mut driver: Driver<'_> = Box::pin(run_backfill(
            Arc::clone(&store),
            Arc::<PausedPeers>::clone(&peers),
            request_counts(&store),
            {
                let peers = connected(&known);
                move || peers
            },
            crate::backfill::Watches {
                waiting: tokio::sync::watch::channel(None).0,
                counts: published,
            },
            Bounds {
                blocks_per_request: BLOCKS_PER_REQUEST,
                justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
            },
            crate::backfill::Handlers {
                report: move |peer, change| reporting.lock().push((peer, change)),
                disconnect: |_| {},
            },
        ));
        let mut requests = Vec::new();
        for _ in 0..PEERS {
            requests.push(requested(&mut driver, &mut received).await);
        }
        parked(&mut driver);
        assert!(received.is_empty(), "a peer asked twice");
        let mut tops: Vec<_> = requests.iter().map(Asked::top).collect();
        tops.sort_unstable();
        let nearest: Vec<_> =
            (0..PEERS as u32).rev().map(|index| target - 1 - index * BLOCKS_PER_REQUEST).collect();
        assert_eq!(tops, nearest, "each peer's own nearest window");
        observations.push((
            "initial requests",
            Counts { requested: PEERS as u64, ..Default::default() },
            *counts.borrow(),
        ));
        let frontier = requests
            .remove(requests.iter().position(|request| request.top() == target - 1).unwrap());
        let invalid = frontier.peer;
        let mut bytes = 0;
        // reason: replies arrive lowest first, the reverse of the order they authenticate in.
        requests.sort_unstable_by_key(Asked::top);
        for request in requests {
            let response = request.response(&headers, false);
            bytes += response.len() as u64;
            request.answer.send(Ok(response)).unwrap();
        }
        progressed(
            "backfill decodes the held responses",
            &mut driver,
            || peers.decoded.load(core::sync::atomic::Ordering::Relaxed),
            |decoded| *decoded == PEERS - 1,
        )
        .await;
        let mut replacements = Vec::new();
        for _ in 1..PEERS {
            replacements.push(requested(&mut driver, &mut received).await);
        }
        parked(&mut driver);
        assert!(received.is_empty(), "each answered peer has one replacement");
        observations.push((
            "held replies and replacements",
            Counts {
                bytes,
                requested: (2 * PEERS - 1) as u64,
                held: (PEERS - 1) as u64,
                ..Default::default()
            },
            *counts.borrow(),
        ));
        assert_eq!(replacements.len(), PEERS - 1);
        assert_eq!(*peers.peak.lock(), PEERS);
        assert_eq!(store.lowest_block().unwrap().unwrap().number, target);
        for header in &headers[1..target as usize] {
            assert!(store.header(header.hash()).unwrap().is_none());
        }
        let response = frontier.response(&headers, true);
        bytes += response.len() as u64;
        frontier.answer.send(Ok(response)).unwrap();
        progressed(
            "backfill reports the invalid response",
            &mut driver,
            || reports.lock().clone(),
            |reports| !reports.is_empty(),
        )
        .await;
        // reason: the refused peer serves the last window, but not the one it failed, which
        // waits for a peer that has not failed it.
        let spare = requested(&mut driver, &mut received).await;
        assert_eq!(spare.peer, invalid);
        assert_eq!(spare.top(), target - 1 - (2 * PEERS as u32 - 1) * BLOCKS_PER_REQUEST);
        parked(&mut driver);
        assert!(received.is_empty(), "every peer that has not failed the frontier is busy");
        observations.push((
            "refused frontier",
            Counts { bytes, refused: 1, requested: (2 * PEERS) as u64, held: PEERS as u64 },
            *counts.borrow(),
        ));
        let mismatched: Vec<_> =
            observations.into_iter().filter(|(_, expected, actual)| actual != expected).collect();
        assert!(
            mismatched.is_empty(),
            "backfill counts (name, expected, actual) differ: {mismatched:?}"
        );
        assert_eq!(store.lowest_block().unwrap().unwrap().number, target);
        assert_eq!(&*reports.lock(), &[(invalid, rep::VERIFICATION_FAIL)]);
        let mut replacements = replacements.into_iter();
        replacements.next().unwrap().answer(&headers, false);
        let retry = requested(&mut driver, &mut received).await;
        assert_eq!(retry.top(), target - 1);
        assert_ne!(retry.peer, invalid);
        for request in replacements.chain([spare]) {
            request.answer(&headers, false);
        }
        retry.answer(&headers, false);
        finish(&mut driver, &mut received, &headers, Some(invalid)).await;
        complete(&store, &headers);
        assert_eq!(*peers.peak.lock(), PEERS);
        assert!(
            reports
                .lock()
                .iter()
                .all(|(peer, change)| *peer == invalid && *change == rep::VERIFICATION_FAIL)
        );
    })
    .await
    .unwrap();
}

/// A response can be complete when its requester stops, so a restart cannot restore its budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_keeps_lost_body_response_counts_across_restarts() {
    tokio::time::timeout(ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = headers();
        let store = warped(directory.path(), &headers, None);
        let top = headers.last().unwrap().number - 1;
        let mut identities = [PeerId::random(), PeerId::random()];
        identities.sort();
        let [spent, fresh] = identities;

        for _ in 0..2 {
            let (peers, mut received) = paused(&store);
            let mut driver: Driver<'_> = Box::pin(backfill(
                Arc::clone(&store),
                peers,
                connected(&[spent]),
                tokio::sync::watch::channel(None).0,
                |peer, change| panic!("{peer} reported: {change:?}"),
            ));
            let request = requested(&mut driver, &mut received).await;
            assert_eq!((request.peer, request.top()), (spent, top));
            let response = request.response(&headers, false);
            assert_ne!(response, Vec::<u8>::new());
            drop(driver);
            assert!(request.answer.is_canceled());
        }

        let (peers, mut received) = paused(&store);
        let mut driver: Driver<'_> = Box::pin(backfill(
            Arc::clone(&store),
            peers,
            connected(&[spent, fresh]),
            tokio::sync::watch::channel(None).0,
            |peer, change| panic!("{peer} reported: {change:?}"),
        ));
        let mut pending = Vec::new();
        loop {
            let request = requested(&mut driver, &mut received).await;
            if request.top() == top {
                assert_eq!(request.peer, fresh, "a third identical body request was sent");
                pending.push(request);
                break;
            }
            pending.push(request);
        }
        drop(driver);
        assert!(pending.iter().all(|request| request.answer.is_canceled()));
    })
    .await
    .unwrap();
}

/// Restart keeps a published range and fetches the abandoned partial range from its start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_driver_restarts_from_its_authenticated_frontier() {
    tokio::time::timeout(ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let mut headers = saturated_headers();
        let lowest = 2048;
        while headers.len() <= (lowest + BLOCKS_PER_REQUEST + 50) as usize {
            let parent = headers.last().unwrap();
            headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
        }
        let store = warped(directory.path(), &headers, None);
        let (peers, mut received) = paused(&store);

        let mut driver: Driver<'_> = Box::pin(backfill(
            Arc::clone(&store),
            Arc::<PausedPeers>::clone(&peers),
            connected(&[PeerId::random()]),
            tokio::sync::watch::channel(None).0,
            |peer, change| panic!("{peer} reported: {change:?}"),
        ));
        let abandoned = loop {
            let request = requested(&mut driver, &mut received).await;
            if request.top() == lowest - 1 {
                break request;
            }
            request.answer(&headers, false);
        };
        // reason: the range below is asked while the range above records.
        progressed(
            "backfill records the next range",
            &mut driver,
            || store.lowest_block().unwrap().unwrap().number,
            |number| *number == lowest,
        )
        .await;
        abandoned.answer(&headers, false);
        let pending = requested(&mut driver, &mut received).await;
        assert_eq!(pending.top(), lowest - 1 - BLOCKS_PER_REQUEST);
        assert_eq!(store.lowest_block().unwrap().unwrap().number, lowest);
        drop(driver);
        assert!(pending.answer.is_canceled());
        drop((pending, received, peers));
        // reason: store work the dropped driver started ends on its blocking thread.
        wait::value(
            "backfill releases its store owners",
            shukuzo_test_utils::process::PROGRESS,
            || format!("{} store owners", Arc::strong_count(&store)),
            core::future::pending(),
            async {
                // reason: Arc has no notification for its reference count changing.
                while Arc::strong_count(&store) > 1 {
                    tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
                }
            },
        )
        .await;
        drop(store);

        let store = open(directory.path(), None).0;
        assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[lowest as usize]));
        let (peers, mut received) = paused(&store);

        let mut driver: Driver<'_> = Box::pin(backfill(
            Arc::clone(&store),
            Arc::<PausedPeers>::clone(&peers),
            connected(&[PeerId::random()]),
            tokio::sync::watch::channel(None).0,
            |peer, change| panic!("{peer} reported after restart: {change:?}"),
        ));
        let first = requested(&mut driver, &mut received).await;
        assert_eq!(first.top(), lowest - 1);
        first.answer(&headers, false);
        finish(&mut driver, &mut received, &headers, None).await;
        complete(&store, &headers);
        let fetched: u32 = peers
            .requested
            .lock()
            .iter()
            .filter_map(|(_, request)| {
                if !request.fields.contains(BlockAttributes::HEADER) {
                    return None;
                }
                let FromBlock::Number(top) = request.from else { panic!("requests by number") };
                assert!(top < lowest, "published range was fetched again");
                request.max
            })
            .sum();
        assert_eq!(fetched, lowest, "restart fetches exactly the unfinished range");
    })
    .await
    .unwrap();
}

/// Backfill from two peers, one serving an invalid link in every response: the honest peer's
/// windows below the one the malicious peer was asked for are held until that window authenticates.
/// One requested reply and the remaining held replies leave request slots for replacements. The
/// malicious peer is penalised through the real network service, and its window is asked of the
/// honest one before the range publishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_peers_backfill_to_genesis_past_an_invalid_link() {
    // reason: the first peer listed takes the highest window, one request per peer, and the
    // honest peer, answered at once, takes the next three.
    const ASKED: usize = 4;
    tokio::time::timeout(ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = saturated_headers();
        let store = warped(directory.path(), &headers, None);
        let target = headers.last().unwrap().number;
        let (malicious, honest) = (PeerId::random(), PeerId::random());
        let receiver = shukuzo_test_support::network::peer(&store.chain().genesis().hash());
        let reporting_network = Arc::clone(receiver.network());
        let malicious_before = receiver.network().peer_reputation(&malicious);
        let honest_before = receiver.network().peer_reputation(&honest);
        let reports = Arc::new(Mutex::new(Vec::new()));
        let (peers, mut received) = paused(&store);
        let reporting = Arc::clone(&reports);

        let mut driver: Driver<'_> = Box::pin(backfill(
            Arc::clone(&store),
            Arc::<PausedPeers>::clone(&peers),
            connected(&[malicious, honest]),
            tokio::sync::watch::channel(None).0,
            move |peer, change| {
                reporting_network.report_peer(peer, change);
                reporting.lock().push((peer, change));
            },
        ));
        let mut frontier = None;
        for _ in 0..ASKED {
            let request = requested(&mut driver, &mut received).await;
            if request.top() == target - 1 {
                assert_eq!(request.peer, malicious);
                frontier = Some(request);
            } else {
                assert_eq!(request.peer, honest);
                request.answer(&headers, false);
            }
        }
        progressed(
            "backfill decodes the honest responses",
            &mut driver,
            || peers.decoded.load(core::sync::atomic::Ordering::Relaxed),
            |decoded| *decoded == ASKED - 1,
        )
        .await;
        let replacement = requested(&mut driver, &mut received).await;
        assert_eq!(replacement.peer, honest);
        parked(&mut driver);
        assert!(*peers.peak.lock() <= 2, "one request per peer");
        assert!(received.is_empty(), "the honest peer has one free slot");
        assert_eq!(store.lowest_block().unwrap().unwrap().number, target);
        for header in &headers[1..target as usize] {
            assert!(store.header(header.hash()).unwrap().is_none());
        }
        frontier.unwrap().answer(&headers, true);
        replacement.answer(&headers, false);
        let retry = loop {
            let request = requested(&mut driver, &mut received).await;
            if request.top() == target - 1 {
                break request;
            }
            request.answer(&headers, false);
        };
        assert_eq!(&*reports.lock(), &[(malicious, rep::VERIFICATION_FAIL)]);
        assert!(receiver.network().peer_reputation(&malicious) < malicious_before);
        assert_eq!(receiver.network().peer_reputation(&honest), honest_before);
        assert_eq!((retry.peer, retry.top()), (honest, target - 1));
        assert_eq!(store.lowest_block().unwrap().unwrap().number, target);
        retry.answer(&headers, false);
        finish(&mut driver, &mut received, &headers, Some(malicious)).await;
        complete(&store, &headers);
        let reports = reports.lock();
        assert!(!reports.is_empty(), "{reports:?}");
        assert!(
            reports.iter().all(|report| *report == (malicious, rep::VERIFICATION_FAIL)),
            "{reports:?}"
        );
        assert!(receiver.network().peer_reputation(&malicious) < malicious_before);
        assert_eq!(receiver.network().peer_reputation(&honest), honest_before);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gap_bodies_close_in_both_backfill_and_local_closing_orders() {
    const RANGE: u32 = 32;

    let target = RANGE + RANGE / 4;
    let end = 2 * RANGE - 1;
    let mut headers = headers();
    while headers.last().unwrap().number < end {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    for (local_first, kept) in
        [(false, None), (true, None), (false, Some(5000)), (true, Some(5000))]
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let pruning = kept.map(|blocks| shukuzo_store::pruning::Pruning {
            states: Some(core::num::NonZeroU32::new(blocks).unwrap()),
            blocks: Some(core::num::NonZeroU32::new(blocks).unwrap()),
        });
        let store = warped_with_blocks_per_file(
            directory.path(),
            &headers[..=target as usize],
            pruning,
            &[],
            RANGE,
        );
        let peers = Arc::new(Peers {
            headers: headers.clone(),
            honest: PeerId::random(),
            invalid_link: PeerId::random(),
            invalid_body: PeerId::random(),
            protocol: ProtocolName::from("/sync/2"),
            store: Arc::clone(&store),
            requested: Mutex::new(BTreeSet::new()),
            peak: Mutex::new(0),
        });
        let honest = peers.honest;
        let drive = async || {
            tokio::time::timeout(
                ANSWER,
                backfill(
                    Arc::clone(&store),
                    Arc::<Peers>::clone(&peers),
                    connected(&[honest]),
                    tokio::sync::watch::channel(None).0,
                    |peer, change| panic!("{peer} reported: {change:?}"),
                ),
            )
            .await
            .unwrap()
            .unwrap();
        };
        if !local_first {
            drive().await;
        }
        let proof = shukuzo_test_support::justification::justification(
            &headers[end as usize],
            core::slice::from_ref(&key),
            1,
            0,
        )
        .encode();
        let last = store
            .authority_set()
            .advance(&headers[target as usize + 1..=end as usize], Some(&proof))
            .unwrap()
            .unwrap();
        let mut finalized = vec![last];
        for number in (target + 1..end).rev() {
            let parent =
                finalized.last().unwrap().parent(headers[number as usize].clone()).unwrap();
            finalized.push(parent);
        }

        for finalized in finalized.iter().rev() {
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    shukuzo_store::Candidate {
                        changes: shukuzo_store::Unfinalized::new(
                            finalized.header().clone(),
                            Vec::new(),
                            Vec::new(),
                            StateVersion::V1,
                            shukuzo_store::Parents::seeded(
                                shukuzo_store::SeedableRandomState::fixed(),
                            ),
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V0,
                    },
                    finalized,
                )
                .unwrap();
            drop(_import);
            // reason: the node's closing worker drains each frozen generation a commit waits on.
            store.close_all().unwrap();
        }
        if local_first {
            drive().await;
        }
        assert!(store.lowest_block().unwrap().unwrap().number <= store.window().start);
        let files = store.files(Some(&[Entry::Extrinsics]), RANGE, end + 1).unwrap();
        assert!(
            files.iter().any(|shukuzo_store::testing::KeptFile { kind, from, file: _ }| *kind
                == Kind::Storage(file::Storage::Changes(Entry::Extrinsics))
                && *from == RANGE),
            "target range body prefix was not closed: local first {local_first}"
        );
        for number in [RANGE, target - 1, target, end] {
            assert_eq!(
                store.body(headers[number as usize].hash()).unwrap(),
                Some(Vec::new()),
                "block {number}, local-first {local_first}, body files {files:?}"
            );
        }
        for number in [RANGE, target - 1] {
            assert!(!store.have_state_at(headers[number as usize].hash(), number));
        }
        drop(peers);
        drop(store);
        let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let read = db.begin_read().unwrap();
        let table = read.list_tables().unwrap().find(|table| table.name() == "blocks").unwrap();
        assert_eq!(
            read.open_untyped_table(table).unwrap().len().unwrap(),
            0,
            "body rows kept: local first {local_first}, kept {kept:?}"
        );
    }
}

/// A store keeping a window of states and every body backfills below that window to genesis:
/// it keeps and serves the body of each ancestor and holds no state below the window, where a
/// store keeping as many bodies as states stops at the window's first block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_backfill_below_the_window_of_states() {
    const RANGE: u32 = 32;
    const STATES: u32 = 4;

    let target = RANGE + RANGE / 4;
    let headers = headers();
    let count = core::num::NonZeroU32::new;
    for (blocks, lowest) in [(None, 0), (count(STATES), target - STATES + 1)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = warped_with_blocks_per_file(
            directory.path(),
            &headers[..=target as usize],
            Some(shukuzo_store::pruning::Pruning { states: count(STATES), blocks }),
            &[],
            RANGE,
        );
        assert_eq!(store.window().start, target - STATES + 1);
        assert_eq!(store.window().floor(), lowest);
        let peers = Arc::new(Peers {
            headers: headers.clone(),
            honest: PeerId::random(),
            invalid_link: PeerId::random(),
            invalid_body: PeerId::random(),
            protocol: ProtocolName::from("/sync/2"),
            store: Arc::clone(&store),
            requested: Mutex::new(BTreeSet::new()),
            peak: Mutex::new(0),
        });
        tokio::time::timeout(
            ANSWER,
            backfill(
                Arc::clone(&store),
                Arc::<Peers>::clone(&peers),
                connected(&[peers.honest]),
                tokio::sync::watch::channel(None).0,
                |peer, change| panic!("{peer} reported: {change:?}"),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(store.lowest_block().unwrap().unwrap().number, lowest, "{blocks:?}");
        for number in 1..target {
            let header = &headers[number as usize];
            let kept = if number >= lowest { Some(Vec::new()) } else { None };
            assert_eq!(store.body(header.hash()).unwrap(), kept, "block {number}, {blocks:?}");
            assert!(!store.have_state_at(header.hash(), number), "block {number}, {blocks:?}");
        }
    }
}

#[test]
fn backfill_releases_held_proofs_when_no_set_can_be_derived_in_the_state_window() {
    const RANGE: u32 = 32;
    const TARGET: u32 = RANGE + 8;
    let headers = headers();
    for states in [None, core::num::NonZeroU32::new(4)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let pruning = shukuzo_store::pruning::Pruning { states, blocks: None };
        let store = warped_with_blocks_per_file(
            directory.path(),
            &headers[..=TARGET as usize],
            Some(pruning),
            &[],
            RANGE,
        );
        let _ = shukuzo_store::testing::record_ancestry(
            &store,
            headers[RANGE as usize..TARGET as usize]
                .iter()
                .rev()
                .map(|header| (header.clone(), Vec::new()))
                .collect(),
        )
        .unwrap();
        let settled_from = if states.is_some() { None } else { Some(TARGET) };
        assert_eq!(store.justification_floor().unwrap(), settled_from);
        let (peers, _received) = paused(&store);
        let peer = PeerId::random();
        let mut backfill = Backfill {
            store: Arc::clone(&store),
            downloader: crate::request::Downloader::new(
                peers,
                Arc::clone(&store),
                request_counts(&store),
            ),
            connected: Default::default(),
            held: (RANGE..=TARGET)
                .map(|number| {
                    let hash = headers[number as usize].hash();
                    (number, (hash, vec![0_u8], peer))
                })
                .collect(),
            windows: Default::default(),
            required: None,
            requests: Default::default(),
            fetching: None,
            queued: Default::default(),
            body_through: None,
            recording: false,
            settling: true,
            job: None,
            blocks_per_request: BLOCKS_PER_REQUEST,
            timeout: block_timeout(&store),
            holds: Default::default(),
            justifications: super::MAX_HELD_JUSTIFICATIONS,
        };
        assert!(backfill.start().unwrap());
        assert_eq!(backfill.next_block(), Some(RANGE - 1));
        assert!(!backfill.held.contains_key(&TARGET), "durably settled proof");

        assert_eq!(
            backfill.held.len(),
            if states.is_some() { 0 } else { (TARGET - RANGE) as usize }
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn widening_bodies_repairs_authenticated_history_across_a_restart() {
    const RANGE: u32 = 32;
    const TARGET: u32 = 2 * RANGE + 8;
    const MISSING: u32 = TARGET - 4;
    let directory = shukuzo_test_utils::directory::scratch();
    let mut headers = headers();
    let extrinsic = OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap();
    headers[MISSING as usize].extrinsics_root =
        <sp_runtime::traits::BlakeTwo256 as sp_runtime::traits::Hash>::ordered_trie_root(
            vec![extrinsic.encode()],
            StateVersion::V1,
        );
    for number in (MISSING + 1) as usize..=TARGET as usize {
        headers[number].parent_hash = headers[number - 1].hash();
    }
    let states = core::num::NonZeroU32::new(4);
    let narrow = shukuzo_store::pruning::Pruning { states, blocks: states };
    let wide = shukuzo_store::pruning::Pruning { states, blocks: None };
    let store = warped_with_blocks_per_file(
        directory.path(),
        &headers[..=TARGET as usize],
        Some(narrow),
        &[],
        RANGE,
    );
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        headers[1..TARGET as usize]
            .iter()
            .rev()
            .map(|header| {
                let body =
                    if header.number == MISSING { vec![extrinsic.encode()] } else { Vec::new() };
                (header.clone(), body)
            })
            .collect(),
    )
    .unwrap();
    let state_start = store.window().start;
    assert_eq!(store.lowest_block().unwrap().unwrap().number, 0);
    drop(store);

    let forks = [(headers[0].hash(), 0)];
    let (store, _) = open_with_blocks_per_file(directory.path(), Some(wide), &forks, RANGE);
    let missing = &headers[MISSING as usize];
    assert_eq!(state_start - 1, missing.number);
    assert_eq!(store.header(missing.hash()).unwrap().as_ref(), Some(missing));
    assert_eq!(store.body(missing.hash()).unwrap(), None);
    assert_eq!(store.body(headers[state_start as usize].hash()).unwrap(), Some(Vec::new()));
    let mut unauthenticated = store.body_hole(Some(TARGET)).unwrap().unwrap();
    assert!(matches!(
        unauthenticated.push(vec![(missing.clone(), Vec::new())]),
        Err(shukuzo_store::StoreError::ExtrinsicsRootMismatch { block: MISSING, .. })
    ));
    assert_eq!(store.body(missing.hash()).unwrap(), None);
    drop(unauthenticated);
    let (peers, mut received) = paused(&store);
    let (waiting, mut unserved) = tokio::sync::watch::channel(None);
    let mut driver: Driver<'_> = Box::pin(backfill(
        Arc::clone(&store),
        peers,
        connected(&[PeerId::random()]),
        waiting,
        |peer, change| panic!("{peer} reported: {change:?}"),
    ));
    let repair = requested(&mut driver, &mut received).await;
    assert_eq!(repair.top(), missing.number);
    assert_eq!(repair.request.fields, BlockAttributes::HEADER | BlockAttributes::BODY);
    let response = (0..repair.request.max.unwrap())
        .map(|offset| {
            let header = &headers[(MISSING - offset) as usize];
            let body = if header.number == MISSING { vec![extrinsic.clone()] } else { Vec::new() };
            (header.clone(), body)
        })
        .collect();
    repair.answer.send(Ok(encoded_response(response))).unwrap();
    let next = requested(&mut driver, &mut received).await;
    assert_eq!(next.top(), 2 * RANGE - 1);
    assert_eq!(store.body(missing.hash()).unwrap(), Some(vec![extrinsic.clone()]));
    next.empty();
    tokio::select! {
        result = &mut driver => panic!("backfill ended with a missing body: {result:?}"),
        missing = tokio::time::timeout(ANSWER, unserved.wait_for(|block| *block == Some(2 * RANGE - 1))) => {
            assert_eq!(*missing.unwrap().unwrap(), Some(2 * RANGE - 1));
        }
    }
    drop(driver);
    drop(store);

    let (store, _) = open_with_blocks_per_file(directory.path(), None, &forks, RANGE);
    assert_eq!(store.body(missing.hash()).unwrap(), Some(vec![extrinsic.clone()]));
    let (peers, mut received) = paused(&store);
    let (waiting, unserved) = tokio::sync::watch::channel(Some(2 * RANGE - 1));
    let mut driver: Driver<'_> = Box::pin(backfill(
        Arc::clone(&store),
        peers,
        connected(&[PeerId::random()]),
        waiting,
        |peer, change| panic!("{peer} reported: {change:?}"),
    ));
    let repair = requested(&mut driver, &mut received).await;
    assert_eq!(repair.top(), 2 * RANGE - 1);
    repair.answer(&headers, false);
    finish(&mut driver, &mut received, &headers, None).await;
    assert_eq!(*unserved.borrow(), None);
    assert_eq!(store.lowest_block().unwrap().unwrap().number, 0);
    assert_eq!(store.window().start, state_start);
    let head = store.finalized(None).unwrap().unwrap();
    let bodies = store.blocks(&head, MISSING - 1..=MISSING, None).unwrap();
    assert_eq!(
        bodies.bodies(MISSING - 1..=MISSING, &mut shukuzo_core::memory::Charge::default()).unwrap(),
        std::collections::BTreeMap::from([
            (MISSING - 1, Vec::new()),
            (MISSING, vec![extrinsic.encode()])
        ]),
    );
    let entry = Entry::Extrinsics;
    let captured = store
        .history(
            &head,
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: MISSING - 1..=MISSING,
            }],
            None,
        )
        .unwrap();
    let kept = captured.kept(&entry, MISSING - 1..=MISSING).unwrap();
    let [range] = kept.as_slice() else { panic!("a single repaired range") };
    assert_eq!(*range, MISSING - 1..=MISSING);

    for header in &headers[..=TARGET as usize] {
        assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
        let body = if header.number == MISSING { vec![extrinsic.clone()] } else { Vec::new() };
        assert_eq!(store.body(header.hash()).unwrap(), Some(body), "{}", header.number);
        if header.number < state_start {
            assert!(!store.have_state_at(header.hash(), header.number));
        }
    }
}

#[test]
fn gap_body_closing_preserves_the_bootstrap_boundary() {
    const RANGE: u32 = 32;
    let target = RANGE - 1;
    let mut headers = headers();
    while headers.last().unwrap().number < target {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    headers.truncate(target as usize + 1);
    for first in [target, 0] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = warped_with_blocks_per_file(directory.path(), &headers, None, &[], RANGE);
        assert!(store.chain().is_file_range_end(target));
        let _ = shukuzo_store::testing::record_ancestry(
            &store,
            headers[1..target as usize]
                .iter()
                .rev()
                .map(|header| (header.clone(), Vec::new()))
                .collect(),
        )
        .unwrap();
        assert!(matches!(
            store.settle_justifications(1, &[]).unwrap(),
            shukuzo_store::Settlement::Settled(_)
        ));
        let published = store.changed().unwrap();
        assert!(shukuzo_store::testing::close_gap_blocks(&store, first..=target).unwrap());
        assert!(
            published.now_or_never().is_some(),
            "completed block backfill wakes store listeners"
        );
        let files = store.files(Some(&[Entry::Extrinsics]), first, target + 1).unwrap();
        assert!(
            files.iter().any(|shukuzo_store::testing::KeptFile { kind, from, file: _ }| *kind
                == Kind::Storage(file::Storage::Changes(Entry::Extrinsics))
                && *from <= first.max(1)),
            "bootstrap range body file missing"
        );
        for number in [first.max(1), target] {
            assert_eq!(
                sp_blockchain::Backend::body(&*store, headers[number as usize].hash()).unwrap(),
                Some(Vec::new()),
                "the covering file holds block {number}"
            );
        }
        assert!(shukuzo_store::testing::close_gap_blocks(&store, 0..=target).unwrap());
        assert_eq!(store.close().unwrap(), None);
        let files = store.files(None, target, target + 1).unwrap();
        assert!(
            files.iter().any(|shukuzo_store::testing::KeptFile { kind, from, file: _ }| *kind
                == Kind::Storage(file::Storage::Snapshot(Entry::Main(
                    Entry::of(sp_storage::well_known_keys::CODE).into_owned()
                )))
                && *from == target),
            "bootstrap snapshot lost after backfill {first}..={target}"
        );
        let state = store
            .state_at(
                headers[target as usize].hash(),
                sc_client_api::backend::TrieCacheContext::Untrusted,
            )
            .unwrap();
        assert_eq!(
            sp_state_machine::Backend::storage_root(&state, core::iter::empty(), StateVersion::V1)
                .0,
            headers[target as usize].state_root
        );
        drop(state);
        let next = shukuzo_test_support::history::child(
            &headers[target as usize],
            headers[target as usize].state_root,
        );
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        let proof =
            shukuzo_test_support::justification::justification(&next, &[key], 1, 0).encode();
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(&next), Some(&proof))
            .unwrap()
            .unwrap();

        {
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    shukuzo_store::Candidate {
                        changes: shukuzo_store::Unfinalized::new(
                            next.clone(),
                            Vec::new(),
                            Vec::new(),
                            StateVersion::V1,
                            shukuzo_store::Parents::seeded(
                                shukuzo_store::SeedableRandomState::fixed(),
                            ),
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V0,
                    },
                    &finalized,
                )
                .unwrap();
        }
        assert_eq!(store.close().unwrap(), Some(next.number..=next.number));
        let files = store.files(None, next.number, next.number + 1).unwrap();
        assert!(
            files.iter().any(|shukuzo_store::testing::KeptFile { kind, from, file: _ }| *kind
                == Kind::Storage(file::Storage::Snapshot(Entry::Main(
                    Entry::of(sp_storage::well_known_keys::CODE).into_owned()
                )))
                && *from == next.number),
            "successor snapshot lost"
        );
        let state = store
            .state_at(next.hash(), sc_client_api::backend::TrieCacheContext::Untrusted)
            .unwrap();
        assert_eq!(
            sp_state_machine::Backend::storage_root(&state, core::iter::empty(), StateVersion::V1)
                .0,
            next.state_root
        );
        drop(state);
        drop(store);
        let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let read = db.begin_read().unwrap();
        let table = read.list_tables().unwrap().find(|table| table.name() == "blocks").unwrap();
        assert_eq!(
            read.open_untyped_table(table).unwrap().len().unwrap(),
            1,
            "only the successor without a closed header file remains"
        );
    }
}

/// Sync's event stream as the test drives it, each event sent the next one backfill reads.
fn events()
-> (futures::channel::mpsc::Sender<SyncEvent>, futures::stream::BoxStream<'static, SyncEvent>) {
    // reason: the tests queue at most two events before backfill reads them.
    let (sender, receiver) = futures::channel::mpsc::channel(2);
    (sender, Box::pin(receiver))
}

/// Drives `driver`, answering every request empty, until `waiting` names a block, and returns it.
async fn waited(
    driver: &mut Driver<'_>,
    received: &mut tokio::sync::mpsc::Receiver<Asked>,
    waiting: &mut tokio::sync::watch::Receiver<Option<u32>>,
) -> u32 {
    let state = waiting.clone();
    let answered = core::cell::Cell::new(0usize);
    wait::value(
        "backfill names the block no peer serves",
        shukuzo_test_utils::process::PROGRESS,
        || format!("waiting block: {:?}; {} empty replies", *state.borrow(), answered.get()),
        async { format!("backfill ended while no peer served: {:?}", driver.await) },
        async {
            loop {
                tokio::select! {
                    request = received.recv() => {
                        request.expect("backfill request channel closed").empty();
                        answered.set(answered.get() + 1);
                    },
                    changed = waiting.changed() => {
                        changed.expect("backfill waiting channel closed");
                        if let Some(block) = *waiting.borrow() {
                            return block;
                        }
                    },
                }
            }
        },
    )
    .await
}

/// The peer and top block of every request `peers` received.
fn peers_asked(peers: &PausedPeers) -> Vec<(PeerId, u32)> {
    peers
        .requested
        .lock()
        .iter()
        .map(|(peer, request)| match request.from {
            FromBlock::Number(top) => (*peer, top),
            FromBlock::Hash(_) => panic!("backfill requests blocks by number"),
        })
        .collect()
}

/// A store warp-synced to the generated chain's head, backfilling through `paused` peers from two
/// peers holding none of its blocks below the head, as peers warp-synced above them hold none.
struct Lacking {
    _directory: shukuzo_test_utils::directory::Scratch,
    headers: Vec<Header>,
    store: Arc<Store>,
    peers: Arc<PausedPeers>,
    received: tokio::sync::mpsc::Receiver<Asked>,
    lacking: [PeerId; 2],
    events: futures::channel::mpsc::Sender<SyncEvent>,
    waiting: tokio::sync::watch::Receiver<Option<u32>>,
    reports: Arc<Mutex<Vec<(PeerId, ReputationChange)>>>,
}

impl Lacking {
    fn new() -> (
        Self,
        futures::stream::BoxStream<'static, SyncEvent>,
        tokio::sync::watch::Sender<Option<u32>>,
    ) {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = headers();
        let store = warped(directory.path(), &headers, None);
        let (peers, received) = paused(&store);
        let lacking = [PeerId::random(), PeerId::random()];
        let (mut events, stream) = events();
        for peer in lacking {
            events.try_send(SyncEvent::PeerConnected(peer)).unwrap();
        }
        let (sender, waiting) = tokio::sync::watch::channel(None);
        (
            Self {
                headers,
                _directory: directory,
                store,
                peers,
                received,
                lacking,
                events,
                waiting,
                reports: Arc::new(Mutex::new(Vec::new())),
            },
            stream,
            sender,
        )
    }

    fn driver<'a>(
        &self,
        stream: futures::stream::BoxStream<'static, SyncEvent>,
        sender: tokio::sync::watch::Sender<Option<u32>>,
    ) -> Driver<'a> {
        let reports = Arc::clone(&self.reports);
        Box::pin(backfill(
            Arc::clone(&self.store),
            Arc::<PausedPeers>::clone(&self.peers),
            stream,
            sender,
            move |peer, change| reports.lock().push((peer, change)),
        ))
    }

    fn target(&self) -> u32 {
        self.headers.last().unwrap().number
    }
}

/// Peers warp-synced above the blocks backfill needs answer each request empty, as the SDK's block
/// request handler answers for a block it holds no body of. Once every connected peer has failed
/// the block below the store's lowest, backfill names it as the block it waits for, reports no
/// peer, and asks no peer again however long it waits; a peer sync reports connected again is
/// asked again, and still serves nothing, the block still named.
#[tokio::test(flavor = "current_thread")]
async fn backfill_waits_for_a_peer_when_none_serves_its_next_block() {
    let (mut lacking, stream, sender) = Lacking::new();
    let target = lacking.target();
    let mut driver = lacking.driver(stream, sender);
    let block = tokio::time::timeout(
        ANSWER,
        waited(&mut driver, &mut lacking.received, &mut lacking.waiting),
    )
    .await
    .unwrap();
    assert_eq!(block, target - 1);
    tokio::time::timeout(
        ANSWER,
        emptied(
            &mut driver,
            &mut lacking.received,
            &lacking.peers,
            2 * BLOCKS.div_ceil(BLOCKS_PER_REQUEST) as usize,
        ),
    )
    .await
    .unwrap();
    let before = peers_asked(&lacking.peers);
    let distinct: BTreeSet<_> = before.iter().copied().collect();
    assert_eq!(distinct.len(), before.len(), "a peer asked twice: {before:?}");
    for peer in lacking.lacking {
        assert!(distinct.contains(&(peer, target - 1)), "{before:?}");
    }
    // reason: no timer asks again, so an hour passes with backfill parked and nothing requested.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3600)).await;
    parked(&mut driver);
    tokio::time::resume();
    assert!(lacking.received.try_recv().is_err());
    assert_eq!(peers_asked(&lacking.peers), before);
    let [again, other] = lacking.lacking;
    lacking.events.try_send(SyncEvent::PeerDisconnected(again)).unwrap();
    lacking.events.try_send(SyncEvent::PeerConnected(again)).unwrap();
    let asked_again =
        tokio::time::timeout(ANSWER, requested(&mut driver, &mut lacking.received)).await.unwrap();
    assert_eq!((asked_again.peer, asked_again.top()), (again, target - 1));
    asked_again.empty();
    tokio::time::timeout(
        ANSWER,
        emptied(
            &mut driver,
            &mut lacking.received,
            &lacking.peers,
            3 * BLOCKS.div_ceil(BLOCKS_PER_REQUEST) as usize,
        ),
    )
    .await
    .unwrap();
    let after = peers_asked(&lacking.peers);
    assert!(after[before.len()..].iter().all(|(peer, _)| *peer == again), "{after:?}");
    assert!(!after[before.len()..].iter().any(|(peer, _)| *peer == other));
    assert_eq!(*lacking.waiting.borrow(), Some(target - 1));
    assert!(lacking.reports.lock().is_empty());
}

/// The tops of the windows `peer` was asked for, in the order asked.
fn asked_of(peers: &PausedPeers, peer: PeerId) -> Vec<u32> {
    peers_asked(peers).into_iter().filter(|(asked, _)| *asked == peer).map(|(_, top)| top).collect()
}

#[tokio::test(flavor = "current_thread")]
async fn a_connected_backfill_peer_retries_a_timeout_once_without_an_event() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut headers = headers();
    headers.truncate(3);
    let store = warped(directory.path(), &headers, None);
    let (peers, mut received) = paused(&store);
    let peer = PeerId::random();
    let (waiting, shown) = tokio::sync::watch::channel(None);
    let counts = request_counts(&store);
    let mut driver: Driver<'_> = Box::pin(run_backfill(
        Arc::clone(&store),
        Arc::<PausedPeers>::clone(&peers),
        Arc::clone(&counts),
        move || connected(&[peer]),
        crate::backfill::Watches {
            waiting,
            counts: tokio::sync::watch::channel(Counts::default()).0,
        },
        Bounds {
            blocks_per_request: BLOCKS_PER_REQUEST,
            justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
        },
        crate::backfill::Handlers { report: |_, _| {}, disconnect: |_| {} },
    ));
    let first = tokio::time::timeout(ANSWER, requested(&mut driver, &mut received)).await.unwrap();
    let identity = crate::request::block_key(&first.request);
    let top = first.top();
    assert_eq!((first.peer, top), (peer, 1));
    first.answer.send(Err(RequestFailure::Network(OutboundFailure::Timeout))).unwrap();
    parked(&mut driver);
    assert_eq!(*shown.borrow(), Some(top));
    assert!(received.try_recv().is_err());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3600)).await;
    tokio::time::resume();
    let second =
        tokio::time::timeout(Duration::from_secs(1), requested(&mut driver, &mut received))
            .await
            .expect("a connected peer must be retried after its timeout hold without a peer event");
    assert_eq!(second.peer, peer);
    assert_eq!(crate::request::block_key(&second.request), identity);
    second.answer.send(Err(RequestFailure::Network(OutboundFailure::Timeout))).unwrap();
    parked(&mut driver);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3600)).await;
    tokio::time::resume();
    parked(&mut driver);
    assert!(received.try_recv().is_err(), "a spent identity is never sent a third time");
    assert_eq!(peers.requested.lock().len(), 2);
    drop(driver);
    assert!(!counts.reserve_block(&peer.to_bytes(), top, &identity).unwrap());
}

#[test]
fn unrelated_headers_are_refused_before_a_window_can_be_held() {
    let mut headers = headers();
    headers[2].parent_hash = H256::repeat_byte(7);
    let bytes =
        encoded_response(vec![(headers[2].clone(), Vec::new()), (headers[1].clone(), Vec::new())]);
    let response = crate::request::block_response(&bytes, 2).unwrap();
    let checked = crate::backfill::Response::new(
        &PeerId::random(),
        response.blocks,
        crate::backfill::Occupancy { holding: 0, limit: crate::backfill::MAX_HELD_JUSTIFICATIONS },
        Duration::ZERO,
        crate::backfill::Occupancy {
            holding: 0,
            limit: crate::backfill::MAX_HELD_JUSTIFICATION_BYTES,
        },
    );
    assert!(
        matches!(checked, Err(change) if change == rep::VERIFICATION_FAIL),
        "an internally unrelated response must never become a held window"
    );
}

async fn retry_after_hold_expires_during_another_download(proof: bool) {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = &headers()[..3];
    let store = warped(directory.path(), headers, None);
    let (peers, mut received) = paused(&store);
    let mut connected = [PeerId::random(), PeerId::random()];
    connected.sort();
    let [retrying, downloading] = connected;
    let top = headers.last().unwrap().number - 1;
    let target = if proof { Target::Proof(top) } else { Target::Window(top) };
    let sends = request_counts(&store);
    let timeout = block_timeout(&store);
    let mut backfill = Backfill {
        store: Arc::clone(&store),
        downloader: crate::request::Downloader::new(
            Arc::<PausedPeers>::clone(&peers),
            Arc::clone(&store),
            Arc::clone(&sends),
        ),
        connected: connected.into_iter().map(|peer| (peer, None)).collect(),
        held: Default::default(),
        windows: if proof {
            Default::default()
        } else {
            std::collections::BTreeMap::from([(top, Window::wanted(2))])
        },
        required: if proof {
            Some(Required { number: top, state: Proof::Wanted, asked: Default::default() })
        } else {
            None
        },
        requests: Default::default(),
        fetching: Some(Fetching { ancestry: store.ancestry(0).unwrap(), start: 0 }),
        queued: Default::default(),
        body_through: None,
        recording: false,
        settling: false,
        job: None,
        blocks_per_request: BLOCKS_PER_REQUEST,
        timeout,
        holds: Default::default(),
        justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
    };
    let counts = tokio::sync::watch::channel(Counts::default()).0;
    let report = |_, _| {};
    let disconnect = |_| {};

    backfill.request(&counts).await.unwrap();
    let first = tokio::select! {
        _ = backfill.requests.next() => panic!("the first request has no answer"),
        request = received.recv() => request.unwrap(),
    };
    assert_eq!(first.peer, retrying);
    let identity = crate::request::block_key(&first.request);
    first.answer.send(Err(RequestFailure::Refused)).unwrap();
    let answer = backfill.requests.next().await.unwrap();
    assert!(answer.target == target);
    backfill.answered(
        answer,
        &counts,
        &crate::backfill::Handlers { report: &report, disconnect: &disconnect },
    );

    backfill.request(&counts).await.unwrap();
    let second = tokio::select! {
        _ = backfill.requests.next() => panic!("the replacement request has no answer"),
        request = received.recv() => request.unwrap(),
    };
    assert_eq!(second.peer, downloading);
    tokio::time::pause();
    tokio::time::advance(timeout).await;
    tokio::time::resume();
    backfill.request(&counts).await.unwrap();
    assert!(received.try_recv().is_err(), "the second peer still owns the download");
    second.answer.send(Err(RequestFailure::Network(OutboundFailure::Timeout))).unwrap();
    let answer = backfill.requests.next().await.unwrap();
    backfill.answered(
        answer,
        &counts,
        &crate::backfill::Handlers { report: &report, disconnect: &disconnect },
    );

    backfill.request(&counts).await.unwrap();
    let retry = tokio::select! {
        _ = backfill.requests.next() => panic!("the retry has no answer"),
        request = received.recv() => request.unwrap(),
    };
    assert_eq!(
        retry.peer, retrying,
        "expiry during another download must retain the first peer's retry"
    );
    assert_eq!(crate::request::block_key(&retry.request), identity);
    assert_eq!(peers.requested.lock().len(), 3);
    if !proof {
        assert!(
            !sends.reserve_block(&retrying.to_bytes(), top, &identity).unwrap(),
            "the retry consumes the second send without refreshing the first"
        );
    }
}

#[tokio::test]
async fn expired_window_holds_do_not_lose_a_peer_while_another_downloads() {
    retry_after_hold_expires_during_another_download(false).await;
}

#[tokio::test]
async fn expired_proof_holds_do_not_lose_a_peer_while_another_downloads() {
    retry_after_hold_expires_during_another_download(true).await;
}

async fn emptied(
    driver: &mut Driver<'_>,
    received: &mut tokio::sync::mpsc::Receiver<Asked>,
    peers: &PausedPeers,
    responses: usize,
) {
    while peers.decoded.load(core::sync::atomic::Ordering::Relaxed) < responses {
        tokio::select! {
            result = driver.as_mut() => panic!("backfill ended before its responses: {result:?}"),
            request = received.recv() => request.unwrap().empty(),
            () = tokio::task::yield_now() => {}
        }
    }
    parked(driver);
}

/// Empty responses leave each different window eligible. A new connection can serve every
/// window; reconnecting preserves the two-send budget for each identical request.
#[tokio::test(flavor = "current_thread")]
async fn empty_responses_exclude_only_the_requested_windows() {
    tokio::time::timeout(ANSWER, async {
        let (mut lacking, stream, sender) = Lacking::new();
        let target = lacking.target();
        let mut driver = lacking.driver(stream, sender);
        let block = waited(&mut driver, &mut lacking.received, &mut lacking.waiting).await;
        assert_eq!(block, target - 1);
        let windows = BLOCKS.div_ceil(BLOCKS_PER_REQUEST) as usize;
        emptied(&mut driver, &mut lacking.received, &lacking.peers, 2 * windows).await;
        let [first, second] = lacking.lacking;
        let tops: BTreeSet<_> =
            (0..windows).map(|window| target - 1 - window as u32 * BLOCKS_PER_REQUEST).collect();
        for peer in [first, second] {
            let requested = asked_of(&lacking.peers, peer);
            assert_eq!(requested.len(), windows);
            assert_eq!(requested.into_iter().collect::<BTreeSet<_>>(), tops);
        }
        let third = PeerId::random();
        lacking.events.try_send(SyncEvent::PeerConnected(third)).unwrap();
        let request = requested(&mut driver, &mut lacking.received).await;
        assert_eq!((request.peer, request.top()), (third, target - 1));
        request.empty();
        emptied(&mut driver, &mut lacking.received, &lacking.peers, 3 * windows).await;
        let asks = asked_of(&lacking.peers, third);
        assert_eq!(asks.len(), windows);
        assert_eq!(asks.into_iter().collect::<BTreeSet<_>>(), tops);
        lacking.events.try_send(SyncEvent::PeerDisconnected(first)).unwrap();
        lacking.events.try_send(SyncEvent::PeerConnected(first)).unwrap();
        let request = requested(&mut driver, &mut lacking.received).await;
        assert_eq!((request.peer, request.top()), (first, target - 1));
        request.empty();
        emptied(&mut driver, &mut lacking.received, &lacking.peers, 4 * windows).await;
        let requested = asked_of(&lacking.peers, first);
        assert_eq!(requested.len(), 2 * windows);
        for top in tops {
            assert_eq!(requested.iter().filter(|asked| **asked == top).count(), 2);
        }
        assert_eq!(peers_asked(&lacking.peers).len(), 4 * windows);
        assert_eq!(*lacking.waiting.borrow(), Some(target - 1));
        assert!(lacking.reports.lock().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_empty_response_above_a_peers_head_does_not_exclude_its_history() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = &headers()[..=2 * BLOCKS_PER_REQUEST as usize];
    let store = warped(directory.path(), headers, None);
    let (peers, mut received) = paused(&store);
    let [older, newer] = [PeerId::random(), PeerId::random()];
    let top = headers.last().unwrap().number - 1;
    let mut window = Window::wanted(BLOCKS_PER_REQUEST);
    window.state = Delivery::Requested(older);
    let _ = window.asked.insert(older);
    let mut backfill = Backfill {
        store: Arc::clone(&store),
        downloader: crate::request::Downloader::new(
            Arc::<PausedPeers>::clone(&peers),
            Arc::clone(&store),
            request_counts(&store),
        ),
        connected: std::collections::BTreeMap::from([(older, None), (newer, None)]),
        held: Default::default(),
        windows: std::collections::BTreeMap::from([(top, window)]),
        required: None,
        requests: Default::default(),
        fetching: Some(Fetching { ancestry: store.ancestry(0).unwrap(), start: 0 }),
        queued: Default::default(),
        body_through: None,
        recording: false,
        settling: false,
        job: None,
        blocks_per_request: BLOCKS_PER_REQUEST,
        timeout: block_timeout(&store),
        holds: Default::default(),
        justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
    };
    let counts = tokio::sync::watch::channel(Counts::default()).0;
    let report = |peer, change| panic!("{peer} reported: {change:?}");
    let disconnect = |_| panic!("no request fails");
    backfill.answered(
        crate::backfill::Answer {
            target: Target::Window(top),
            peer: older,
            response: Ok(Ok((Vec::new(), peers.protocol.clone()))),
            elapsed: Duration::ZERO,
        },
        &counts,
        &crate::backfill::Handlers { report: &report, disconnect: &disconnect },
    );
    backfill.request(&counts).await.unwrap();
    let request = tokio::select! {
        _ = backfill.requests.next() => panic!("answered before asked"),
        request = received.recv() => request.unwrap(),
    };
    assert_eq!((request.peer, request.top()), (newer, top));
    request.answer(headers, false);
    let answer = backfill.requests.next().await.unwrap();
    backfill.answered(
        answer,
        &counts,
        &crate::backfill::Handlers { report: &report, disconnect: &disconnect },
    );
    backfill.authenticate(&report).await.unwrap();
    assert_eq!(backfill.next_block(), Some(BLOCKS_PER_REQUEST - 1));
    backfill.connect(Some(SyncEvent::PeerDisconnected(newer))).unwrap();
    backfill.plan();
    backfill.request(&counts).await.unwrap();
    assert_eq!(
        backfill.requests.len(),
        1,
        "the still-connected peer can serve history below the empty response"
    );
    let request = tokio::select! {
        _ = backfill.requests.next() => panic!("answered before asked"),
        request = received.recv() => request.unwrap(),
    };
    assert_eq!((request.peer, request.top()), (older, BLOCKS_PER_REQUEST - 1));
    request.answer(headers, false);
    let answer = backfill.requests.next().await.unwrap();
    backfill.answered(
        answer,
        &counts,
        &crate::backfill::Handlers { report: &report, disconnect: &disconnect },
    );
    backfill.authenticate(&report).await.unwrap();
    assert_eq!(backfill.queued.back().unwrap().lowest().number, 0);
}

/// A peer that previously answered every window empty can serve them after reconnecting,
/// within the persistent send budget.
#[tokio::test(flavor = "current_thread")]
async fn a_peer_that_gains_blocks_is_asked_again_once_it_reconnects() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers();
    let store = warped(directory.path(), &headers, None);
    let target = headers.last().unwrap().number;
    let (peers, mut received) = paused(&store);
    let peer = PeerId::random();
    let (mut events, stream) = events();
    events.try_send(SyncEvent::PeerConnected(peer)).unwrap();
    let (sender, mut waiting) = tokio::sync::watch::channel(None);
    let mut driver: Driver<'_> = Box::pin(backfill(
        Arc::clone(&store),
        Arc::<PausedPeers>::clone(&peers),
        stream,
        sender,
        |peer, change| panic!("{peer} reported: {change:?}"),
    ));
    let block = tokio::time::timeout(ANSWER, waited(&mut driver, &mut received, &mut waiting))
        .await
        .unwrap();
    assert_eq!(block, target - 1);
    let windows = BLOCKS.div_ceil(BLOCKS_PER_REQUEST) as usize;
    tokio::time::timeout(ANSWER, emptied(&mut driver, &mut received, &peers, windows))
        .await
        .unwrap();
    assert_eq!(peers_asked(&peers).len(), windows);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3600)).await;
    parked(&mut driver);
    tokio::time::resume();
    assert!(received.try_recv().is_err());
    events.try_send(SyncEvent::PeerDisconnected(peer)).unwrap();
    events.try_send(SyncEvent::PeerConnected(peer)).unwrap();
    let again = tokio::time::timeout(ANSWER, requested(&mut driver, &mut received)).await.unwrap();
    assert_eq!((again.peer, again.top()), (peer, target - 1));
    again.answer(&headers, false);
    tokio::time::timeout(ANSWER, finish(&mut driver, &mut received, &headers, None)).await.unwrap();
    complete(&store, &headers);
    assert_eq!(*waiting.borrow(), None);
}

/// Once every connected peer has failed the block backfill waits for, a peer sync reports
/// connected is asked for it first, serves it, and backfill completes to genesis from that peer
/// while the others answer every request empty, naming no block waited for and reporting no peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_peer_serves_the_block_backfill_waits_for() {
    tokio::time::timeout(ANSWER, async {
        let (mut lacking, stream, sender) = Lacking::new();
        let target = lacking.target();
        let mut driver = lacking.driver(stream, sender);
        let block = waited(&mut driver, &mut lacking.received, &mut lacking.waiting).await;
        assert_eq!(block, target - 1);
        let serving = PeerId::random();
        lacking.events.try_send(SyncEvent::PeerConnected(serving)).unwrap();
        let first = requested(&mut driver, &mut lacking.received).await;
        assert_eq!((first.peer, first.top()), (serving, target - 1));
        first.answer(&lacking.headers, false);
        loop {
            tokio::select! {
                result = driver.as_mut() => {
                    result.unwrap();
                    break;
                },
                request = lacking.received.recv() => {
                    let request = request.unwrap();
                    if request.peer == serving {
                        request.answer(&lacking.headers, false);
                    } else {
                        request.empty();
                    }
                },
            }
        }
        drop(driver);
        complete(&lacking.store, &lacking.headers);
        assert_eq!(*lacking.waiting.borrow(), None);
        assert!(lacking.reports.lock().is_empty());
    })
    .await
    .unwrap();
}

/// Request failures use sync's penalties; losing a connection or local response owner does not
/// blame the peer. Every failed window waits for a peer change rather than retrying on a timer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_reports_failed_requests_as_sdk_sync_does() {
    let cases = [
        (
            Some(RequestFailure::Network(OutboundFailure::Timeout)),
            Some(ReputationChange::new(-(1 << 10), "Request timeout")),
        ),
        (Some(RequestFailure::Refused), Some(ReputationChange::new(-(1 << 10), "Request refused"))),
        (
            Some(RequestFailure::Network(OutboundFailure::Io(Arc::new(std::io::Error::other(
                "test request",
            ))))),
            Some(ReputationChange::new(-(1 << 10), "IO error during request")),
        ),
        (
            Some(RequestFailure::Network(OutboundFailure::UnsupportedProtocols)),
            Some(ReputationChange::new_fatal("Unsupported protocol")),
        ),
        (Some(RequestFailure::Network(OutboundFailure::DialFailure)), None),
        (Some(RequestFailure::Network(OutboundFailure::ConnectionClosed)), None),
        (Some(RequestFailure::NotConnected), None),
        (Some(RequestFailure::UnknownProtocol), None),
        (Some(RequestFailure::Obsolete), None),
        (None, None),
    ];
    for (index, (failure, penalty)) in cases.into_iter().enumerate() {
        tokio::time::timeout(ANSWER, async {
            let (mut lacking, stream, sender) = Lacking::new();
            let target = lacking.target();
            let reports = Arc::clone(&lacking.reports);
            let disconnected = Arc::new(Mutex::new(Vec::new()));
            let disconnecting = Arc::clone(&disconnected);

            let mut driver: Driver<'_> = Box::pin(run_backfill(
                Arc::clone(&lacking.store),
                Arc::<PausedPeers>::clone(&lacking.peers),
                request_counts(&lacking.store),
                move || stream,
                crate::backfill::Watches {
                    waiting: sender,
                    counts: tokio::sync::watch::channel(Counts::default()).0,
                },
                Bounds {
                    blocks_per_request: BLOCKS_PER_REQUEST,
                    justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
                },
                crate::backfill::Handlers {
                    report: move |peer, change| reports.lock().push((peer, change)),
                    disconnect: move |peer| disconnecting.lock().push(peer),
                },
            ));
            let request = requested(&mut driver, &mut lacking.received).await;
            let peer = request.peer;
            match failure {
                Some(failure) => request.answer.send(Err(failure)).unwrap(),
                None => drop(request),
            }
            let block = waited(&mut driver, &mut lacking.received, &mut lacking.waiting).await;
            assert_eq!(block, target - 1);
            let expected: Vec<_> = penalty.into_iter().map(|change| (peer, change)).collect();
            assert_eq!(*lacking.reports.lock(), expected);
            let expected_disconnect: Vec<_> =
                (if index < 7 { Some(peer) } else { None }).into_iter().collect();
            assert_eq!(*disconnected.lock(), expected_disconnect, "SDK failure case {index}");
            assert_eq!(lacking.store.lowest_block().unwrap().unwrap().number, target);
        })
        .await
        .unwrap();
    }
}

/// A refusal leaves the authenticated window to another already connected peer, without requiring
/// a reconnect or skipping any block before backfill completes to genesis.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_retries_a_refused_window_with_another_connected_peer() {
    tokio::time::timeout(ANSWER, async {
        let (mut lacking, stream, sender) = Lacking::new();
        let target = lacking.target();
        let mut driver = lacking.driver(stream, sender);
        let first = requested(&mut driver, &mut lacking.received).await;
        let peer = first.peer;
        let refused = first.request.clone();
        assert_eq!(first.top(), target - 1);
        first.answer.send(Err(RequestFailure::Refused)).unwrap();
        let retry = loop {
            let request = requested(&mut driver, &mut lacking.received).await;
            if request.top() == target - 1 {
                break request;
            }
            request.answer(&lacking.headers, false);
        };
        assert_ne!(retry.peer, peer);
        assert_eq!(retry.request.fields, refused.fields);
        assert_eq!(retry.request.max, refused.max);
        assert_eq!(retry.request.direction, refused.direction);
        assert_eq!(lacking.store.lowest_block().unwrap().unwrap().number, target);
        assert_eq!(*lacking.reports.lock(), vec![(peer, rep::REFUSED)]);
        retry.answer(&lacking.headers, false);
        finish(&mut driver, &mut lacking.received, &lacking.headers, None).await;
        complete(&lacking.store, &lacking.headers);
        assert_eq!(*lacking.waiting.borrow(), None);
        assert_eq!(*lacking.reports.lock(), vec![(peer, rep::REFUSED)]);
        assert_eq!(
            peers_asked(&lacking.peers).iter().filter(|(_, top)| *top == target - 1).count(),
            2
        );
    })
    .await
    .unwrap();
}

/// A failure from a request begun before a reconnect cannot consume that reconnect's retry.
/// Empty, invalid and refused replies all leave the window available to the reconnected peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_retries_after_a_reconnect_before_the_old_response() {
    for response in [Ok(false), Ok(true), Err(RequestFailure::Refused)] {
        tokio::time::timeout(ANSWER, async {
            let (mut lacking, stream, sender) = Lacking::new();
            let target = lacking.target();
            let observed = Arc::new(core::sync::atomic::AtomicUsize::new(0));
            let observing = Arc::clone(&observed);
            let stream = Box::pin(stream.inspect(move |_| {
                let _ = observing.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            }));
            let mut driver = lacking.driver(stream, sender);
            let first = requested(&mut driver, &mut lacking.received).await;
            let peer = first.peer;
            assert_eq!(first.top(), target - 1);
            lacking.events.try_send(SyncEvent::PeerDisconnected(peer)).unwrap();
            lacking.events.try_send(SyncEvent::PeerConnected(peer)).unwrap();
            progressed(
                "backfill observes the peer's disconnect and reconnect",
                &mut driver,
                || observed.load(core::sync::atomic::Ordering::Relaxed),
                |events| *events == 4,
            )
            .await;
            let penalty = match response {
                Ok(invalid) => {
                    if invalid {
                        first.answer(&lacking.headers, true);
                    } else {
                        first.empty();
                    }
                    if invalid { Some(rep::VERIFICATION_FAIL) } else { None }
                }
                Err(failure) => {
                    first.answer.send(Err(failure)).unwrap();
                    Some(rep::REFUSED)
                }
            };
            let retry = loop {
                let request = requested(&mut driver, &mut lacking.received).await;
                if request.peer == peer && request.top() == target - 1 {
                    break request;
                }
                request.empty();
            };
            assert_eq!(lacking.store.lowest_block().unwrap().unwrap().number, target);
            assert_eq!(
                *lacking.reports.lock(),
                penalty.into_iter().map(|change| (peer, change)).collect::<Vec<_>>()
            );
            retry.answer(&lacking.headers, false);
            finish(&mut driver, &mut lacking.received, &lacking.headers, None).await;
            complete(&lacking.store, &lacking.headers);
            assert_eq!(*lacking.waiting.borrow(), None);
        })
        .await
        .unwrap();
    }
}

#[derive(Debug)]
struct JustifiedPeers(Arc<PausedPeers>);

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for JustifiedPeers {
    fn protocol_name(&self) -> &ProtocolName {
        self.0.protocol_name()
    }

    async fn download_blocks(
        &self,
        who: PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled> {
        let response = self.0.download_blocks(who, request).await?;
        Ok(response.map(|(bytes, protocol)| {
            let mut response =
                <sc_network_sync::BlockResponse as prost_sdk::Message>::decode(bytes.as_slice())
                    .unwrap();
            let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
            for block in &mut response.blocks {
                let header = Header::decode(&mut block.header.as_slice()).unwrap();
                if [7, 129, 400, 401].contains(&header.number) {
                    let mut proof = shukuzo_test_support::justification::justification(
                        &header,
                        core::slice::from_ref(&key),
                        1,
                        0,
                    )
                    .encode();
                    if header.number == 401 {
                        proof[0] ^= 1;
                    }
                    // Both SDK response forms must survive the one pass.
                    if header.number == 129 {
                        block.justification = proof;
                    } else {
                        block.justifications =
                            sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, proof)).encode();
                    }
                }
            }
            (prost_sdk::Message::encode_to_vec(&response), protocol)
        }))
    }

    fn block_response_into_blocks(
        &self,
        request: &BlockRequest<Block>,
        response: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        self.0.block_response_into_blocks(request, response)
    }
}

/// Serves `junk`'s responses with a justification on every block, as a peer flooding backfill
/// with proofs it cannot verify does; every other peer answers as `PausedPeers` does.
#[derive(Debug)]
struct JunkPeers {
    peers: Arc<PausedPeers>,
    junk: PeerId,
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for JunkPeers {
    fn protocol_name(&self) -> &ProtocolName {
        self.peers.protocol_name()
    }

    async fn download_blocks(
        &self,
        who: PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled> {
        let response = self.peers.download_blocks(who, request).await?;
        if who != self.junk {
            return Ok(response);
        }
        Ok(response.map(|(bytes, protocol)| {
            let mut response =
                <sc_network_sync::BlockResponse as prost_sdk::Message>::decode(bytes.as_slice())
                    .unwrap();
            for block in &mut response.blocks {
                block.justifications =
                    sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, vec![0])).encode();
            }
            (prost_sdk::Message::encode_to_vec(&response), protocol)
        }))
    }

    fn block_response_into_blocks(
        &self,
        request: &BlockRequest<Block>,
        response: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        self.peers.block_response_into_blocks(request, response)
    }
}

/// Backfill completes when unsolicited justifications fill its cache; failed proof verification
/// alone costs the sender.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_bounds_unverified_justifications_and_completes() {
    tokio::time::timeout(ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = headers();
        let store = warped(directory.path(), &headers, None);
        let (peers, mut received) = paused(&store);
        let (junk, honest) = (PeerId::random(), PeerId::random());
        let reports = Arc::new(Mutex::new(Vec::new()));
        let reporting = Arc::clone(&reports);
        let mut driver: Driver<'_> = Box::pin(run_backfill(
            Arc::clone(&store),
            Arc::new(JunkPeers { peers: Arc::clone(&peers), junk }),
            request_counts(&store),
            {
                let peers = connected(&[junk, honest]);
                move || peers
            },
            crate::backfill::Watches {
                waiting: tokio::sync::watch::channel(None).0,
                counts: tokio::sync::watch::channel(Counts::default()).0,
            },
            Bounds { blocks_per_request: BLOCKS_PER_REQUEST, justifications: 4 },
            crate::backfill::Handlers {
                report: move |peer, change| reporting.lock().push((peer, change)),
                disconnect: |_| {},
            },
        ));
        finish(&mut driver, &mut received, &headers, None).await;
        complete(&store, &headers);
        let reports = reports.lock();
        assert!(!reports.is_empty(), "the junk peer was asked");
        assert!(
            reports.iter().all(|report| *report == (junk, rep::VERIFICATION_FAIL)),
            "{reports:?}"
        );
        assert!(peers.requested.lock().iter().any(|(peer, _)| *peer == honest));
    })
    .await
    .unwrap();
}

/// Optional proofs fit the remaining cache count without discarding block data.
#[test]
fn response_limits_justifications_to_the_remaining_count() {
    let bytes = encoded_response(
        headers()
            .iter()
            .rev()
            .take(2)
            .cloned()
            .map(|header| (header, Vec::<OpaqueExtrinsic>::new()))
            .collect(),
    );
    let mut blocks =
        <sc_network_sync::BlockResponse as prost_sdk::Message>::decode(bytes.as_slice())
            .unwrap()
            .blocks;
    for block in &mut blocks {
        block.justifications =
            sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, vec![0])).encode();
    }
    let held = crate::backfill::Response::new(
        &PeerId::random(),
        blocks.clone(),
        crate::backfill::Occupancy { holding: 1, limit: 3 },
        Duration::ZERO,
        crate::backfill::Occupancy { holding: 0, limit: super::MAX_HELD_JUSTIFICATION_BYTES },
    )
    .unwrap();
    assert_eq!(held.justifications.len(), 2);
    let limited = crate::backfill::Response::new(
        &PeerId::random(),
        blocks,
        crate::backfill::Occupancy { holding: 2, limit: 3 },
        Duration::ZERO,
        crate::backfill::Occupancy { holding: 0, limit: super::MAX_HELD_JUSTIFICATION_BYTES },
    )
    .unwrap();
    assert_eq!(limited.blocks.into_blocks().1.len(), 2);
    assert_eq!(limited.justifications.len(), 1);
}

#[test]
fn response_limits_justifications_to_the_remaining_bytes() {
    let parent = shukuzo_test_support::history::header(1, H256::zero(), H256::zero());
    let child = shukuzo_test_support::history::child(&parent, parent.state_root);
    let blocks = [child, parent]
        .into_iter()
        .map(|header| sc_network_sync::BlockData {
            justification: vec![0; 3 * header.number as usize],
            header: header.encode(),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let received = super::Response::new(
        &PeerId::random(),
        blocks.clone(),
        super::Occupancy { holding: 0, limit: 10 },
        Duration::ZERO,
        super::Occupancy { holding: 3, limit: 12 },
    )
    .unwrap();
    assert_eq!(received.justifications.len(), 2);
    assert_eq!(received.justifications.values().map(|(_, proof, _)| proof.len()).sum::<usize>(), 9);
    let limited = super::Response::new(
        &PeerId::random(),
        blocks,
        super::Occupancy { holding: 0, limit: 10 },
        Duration::ZERO,
        super::Occupancy { holding: 4, limit: 12 },
    )
    .unwrap();
    assert_eq!(limited.blocks.into_blocks().1.len(), 2);
    assert_eq!(super::justification_bytes(&limited.justifications), 6);
}

#[test]
fn held_and_waiting_justifications_share_the_byte_bound() {
    let peer = PeerId::random();
    let block = |number, bytes| sc_network_sync::BlockData {
        header: shukuzo_test_support::history::header(number, H256::zero(), H256::zero()).encode(),
        justification: vec![0; bytes],
        ..Default::default()
    };
    let held = std::collections::BTreeMap::from([(1, (H256::zero(), vec![0; 3], peer))]);
    let response = super::Response::new(
        &peer,
        vec![block(2, 6)],
        super::Occupancy { holding: 1, limit: 10 },
        Duration::ZERO,
        super::Occupancy { holding: 3, limit: 12 },
    )
    .unwrap();
    let mut windows = std::collections::BTreeMap::from([(
        2,
        Window { blocks: 1, state: Delivery::Held(response), asked: BTreeSet::from([peer]) },
    )]);
    let count = held.len() + super::waiting_proofs(&windows).0;
    let bytes = super::justification_bytes(&held) + super::waiting_proofs(&windows).1;
    assert_eq!((count, bytes), (2, 9));
    let incoming = super::Response::new(
        &peer,
        vec![block(3, 4)],
        super::Occupancy { holding: count, limit: 10 },
        Duration::ZERO,
        super::Occupancy { holding: bytes, limit: 12 },
    )
    .unwrap();
    assert_eq!(incoming.blocks.into_blocks().1.len(), 1);
    assert!(incoming.justifications.is_empty());
    assert_eq!(super::justification_bytes(&held) + super::waiting_proofs(&windows).1, 9);
    windows.clear();
    let bytes = super::justification_bytes(&held) + super::waiting_proofs(&windows).1;
    assert_eq!(bytes, 3);
    let _ = super::Response::new(
        &peer,
        vec![block(3, 4)],
        super::Occupancy { holding: 1, limit: 10 },
        Duration::ZERO,
        super::Occupancy { holding: bytes, limit: 12 },
    )
    .unwrap();
}

#[test]
fn speculative_proof_bytes_do_not_block_the_frontier() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers();
    let store = warped(directory.path(), &headers, None);
    let top = headers.last().unwrap().number - 1;
    let header = headers[top as usize].clone();
    let response = super::Response::new(
        &PeerId::random(),
        vec![sc_network_sync::BlockData {
            header: header.encode(),
            justification: vec![0; 2],
            ..Default::default()
        }],
        super::Occupancy { holding: 18, limit: super::MAX_HELD_JUSTIFICATIONS },
        Duration::ZERO,
        super::Occupancy { holding: 18, limit: 19 },
    )
    .expect("local speculative occupancy must not refuse an honest frontier response");
    let blocks = response.blocks.into_blocks().1;
    assert_eq!(blocks.len(), 1);
    assert!(response.justifications.is_empty());
    let mut ancestry = store.ancestry(top).unwrap();
    ancestry.push(blocks).unwrap();
    assert_eq!(ancestry.lowest(), &header);
}

#[test]
fn response_scale_headers_bound_digest_allocation() {
    let maximum = sc_network::MAX_RESPONSE_SIZE as usize;
    let items = maximum / size_of::<sp_runtime::DigestItem>() + 1;
    let mut encoded = shukuzo_test_support::history::header(1, H256::zero(), H256::zero()).encode();
    assert_eq!(encoded.pop(), Some(0));
    encoded.extend(Encode::encode(&Compact(items as u32)));
    let item = sp_runtime::DigestItem::RuntimeEnvironmentUpdated.encode();
    assert_eq!(item.len(), 1);
    encoded.resize(encoded.len() + items, item[0]);
    assert!(encoded.len() < maximum);
    let decoded = Header::decode_all(&mut encoded.as_slice()).unwrap();
    assert_eq!(decoded.digest.logs().len(), items);
    drop(decoded);
    let block = sc_network_sync::BlockData { header: encoded, ..Default::default() };
    assert_eq!(super::header(&block).err(), Some(rep::BAD_MESSAGE));
}

#[test]
fn response_scale_justifications_bound_list_allocation() {
    let maximum = sc_network::MAX_RESPONSE_SIZE as usize;
    let items = maximum / size_of::<([u8; 4], Vec<u8>)>() + 1;
    let mut encoded = Encode::encode(&Compact(items as u32));
    encoded.extend((GRANDPA_ENGINE_ID, Vec::<u8>::new()).encode().repeat(items));
    assert!(encoded.len() < maximum);
    let decoded = sp_runtime::Justifications::decode_all(&mut encoded.as_slice()).unwrap();
    assert_eq!(decoded.iter().count(), items);
    drop(decoded);
    let mut block = sc_network_sync::BlockData { justifications: encoded, ..Default::default() };
    assert_eq!(super::legacy(&mut block).err(), Some(rep::BAD_MESSAGE));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_keeps_justifications_from_its_one_block_pass() {
    tokio::time::timeout(ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = headers();
        let store = warped(directory.path(), &headers, None);
        let (peers, mut received) = paused(&store);
        let source = Arc::new(JustifiedPeers(Arc::clone(&peers)));

        let peer = PeerId::random();
        let reports = Mutex::new(Vec::new());
        let mut driver: Driver<'_> = Box::pin(run_backfill(
            Arc::clone(&store),
            source,
            request_counts(&store),
            {
                let peers = connected(&[peer]);
                move || peers
            },
            crate::backfill::Watches {
                waiting: tokio::sync::watch::channel(None).0,
                counts: tokio::sync::watch::channel(Counts::default()).0,
            },
            Bounds {
                blocks_per_request: BLOCKS_PER_REQUEST,
                justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
            },
            crate::backfill::Handlers {
                report: |peer, change| reports.lock().push((peer, change)),
                disconnect: |_| {},
            },
        ));
        requested(&mut driver, &mut received).await.answer(&headers, false);
        finish(&mut driver, &mut received, &headers, None).await;
        complete(&store, &headers);
        assert_eq!(*reports.lock(), [(peer, rep::VERIFICATION_FAIL)]);
        let requests = peers.requested.lock();
        assert_eq!(
            requests.len(),
            BLOCKS.div_ceil(BLOCKS_PER_REQUEST) as usize,
            "one block request per window, no second justification pass"
        );
        assert!(requests.iter().all(|(_, request)| request.fields
            == BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION));
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        for number in [7, 129, 400] {
            let header = &headers[number];
            assert_eq!(
                sp_blockchain::Backend::justifications(&*store, header.hash()).unwrap(),
                Some(sp_runtime::Justifications::from((
                    GRANDPA_ENGINE_ID,
                    shukuzo_test_support::justification::justification(
                        header,
                        core::slice::from_ref(&key),
                        1,
                        0
                    )
                    .encode()
                )))
            );
        }
        assert_eq!(
            sp_blockchain::Backend::justifications(&*store, headers[401].hash()).unwrap(),
            None
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_retries_its_nearest_window_after_a_short_response() {
    tokio::time::timeout(ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = saturated_headers();
        let store = warped(directory.path(), &headers, None);
        let frontier = headers.last().unwrap().number - 1;
        let (peers, mut received) = paused(&store);
        let known: Vec<_> = (0..4).map(|_| PeerId::random()).collect();
        let (mut events, changes) = events();
        let stream = Box::pin(futures::stream::iter(known.iter().copied().map(SyncEvent::PeerConnected).collect::<Vec<_>>()).chain(changes));

        let (waiting, mut status) = tokio::sync::watch::channel(None);
        let mut driver: Driver<'_> = Box::pin(backfill(Arc::clone(&store), Arc::<PausedPeers>::clone(&peers), stream, waiting,
            |peer, change| panic!("{peer} reported: {change:?}")));
        let mut failed = BTreeSet::new();
        let mut short = false;
        loop {
            tokio::select! {
                result = driver.as_mut() => panic!("backfill ended before reconnect: {result:?}"),
                request = received.recv() => {
                    let request = request.unwrap();
                    if request.top() == frontier {
                        let _ = failed.insert(request.peer);
                        request.empty();
                    } else if !short {
                        let blocks = vec![(headers[request.top() as usize].clone(), Vec::<OpaqueExtrinsic>::new())];
                        request.answer.send(Ok(encoded_response(blocks))).unwrap();
                        short = true;
                    } else { request.answer(&headers, false); }
                }
                changed = status.changed() => {
                    changed.unwrap();
                    if let Some(number) = *status.borrow() {
                        assert_eq!(number, frontier);
                        break;
                    }
                }
            }
        }
        assert!(short);
        assert_eq!(failed.len(), known.len());
        let reconnected = known[0];
        events.try_send(SyncEvent::PeerDisconnected(reconnected)).unwrap();
        events.try_send(SyncEvent::PeerConnected(reconnected)).unwrap();
        let request = requested(&mut driver, &mut received).await;
        assert_eq!((request.peer, request.top()), (reconnected, frontier));
        request.answer(&headers, false);

        finish(&mut driver, &mut received, &headers, None).await;
        complete(&store, &headers);
        assert!(*peers.peak.lock() <= known.len(), "one request per peer");
    }).await.unwrap();
}

/// A subscription that closes once the store has a head stops backfill with an error; before a
/// head there is no subscription to close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_reports_a_closed_peer_event_stream() {
    tokio::time::timeout(ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = headers();
        let store = warped(directory.path(), &headers, None);
        let (peers, _received) = paused(&store);
        let result = backfill(
            store,
            peers,
            Box::pin(futures::stream::empty()),
            tokio::sync::watch::channel(None).0,
            |peer, change| panic!("{peer} reported: {change:?}"),
        )
        .await;
        assert!(result.is_err(), "a closed subscription must not stop silently");
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_does_not_publish_waiting_for_a_queued_peer() {
    tokio::time::timeout(ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = headers();
        let store = warped(directory.path(), &headers, None);
        let (peers, mut received) = paused(&store);

        let (waiting, status) = tokio::sync::watch::channel(None);
        let mut driver: Driver<'_> = Box::pin(backfill(
            store,
            peers,
            connected(&[PeerId::random()]),
            waiting,
            |peer, change| panic!("{peer} reported: {change:?}"),
        ));
        let _request = requested(&mut driver, &mut received).await;
        assert_eq!(
            *status.borrow(),
            None,
            "the queued connected peer is already serving a request"
        );
    })
    .await
    .unwrap();
}

/// One pass asks a free peer for the wanted required proof before any wanted window, and a peer
/// asked for the proof is busy for data until it answers.
#[tokio::test]
async fn required_proof_comes_first_and_holds_its_peer() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers();
    let store = warped(directory.path(), &headers, None);
    let target = headers.last().unwrap().number;
    let (peers, _received) = paused(&store);
    let [free, fetching] = [PeerId::random(), PeerId::random()];
    let counts = tokio::sync::watch::channel(Counts::default()).0;
    for proof in [Proof::Wanted, Proof::Requested(Box::new(free))] {
        let wanted = matches!(proof, Proof::Wanted);
        let mut requested = Window::wanted(BLOCKS_PER_REQUEST);
        requested.state = Delivery::Requested(fetching);
        let mut backfill = Backfill {
            store: Arc::clone(&store),
            downloader: crate::request::Downloader::new(
                Arc::<PausedPeers>::clone(&peers),
                Arc::clone(&store),
                request_counts(&store),
            ),
            connected: std::collections::BTreeMap::from([(free, None), (fetching, None)]),
            held: Default::default(),
            windows: std::collections::BTreeMap::from([
                (target - 1, requested),
                (target - 1 - BLOCKS_PER_REQUEST, Window::wanted(BLOCKS_PER_REQUEST)),
            ]),
            required: Some(Required { number: 2, state: proof, asked: BTreeSet::new() }),
            requests: Default::default(),
            fetching: None,
            queued: Default::default(),
            body_through: None,
            recording: false,
            settling: false,
            job: None,
            blocks_per_request: BLOCKS_PER_REQUEST,
            timeout: block_timeout(&store),
            holds: Default::default(),
            justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
        };
        backfill.request(&counts).await.unwrap();
        assert_eq!(
            backfill.requests.len(),
            usize::from(wanted),
            "only a wanted proof is asked; the window waits for a free peer"
        );
        assert!(matches!(
            backfill.required.as_ref().unwrap().state,
            Proof::Requested(ref peer) if **peer == free
        ));
        assert!(matches!(
            backfill.windows[&(target - 1 - BLOCKS_PER_REQUEST)].state,
            Delivery::Wanted
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn backfill_selects_peers_by_their_response_time() {
    for measured in [true, false] {
        for empty in [false, true] {
            let directory = shukuzo_test_utils::directory::scratch();
            let headers = headers();
            let store = warped(directory.path(), &headers, None);
            let target = headers.last().unwrap().number;
            let floor = target - BLOCKS_PER_REQUEST;
            let (peers, mut received) = paused(&store);
            let mut known = [PeerId::random(), PeerId::random()];
            known.sort();
            let [slow, fast] = known;
            let previous = if measured { Some(Duration::from_millis(1)) } else { None };
            let connected = std::collections::BTreeMap::from([
                (slow, Some(Duration::from_millis(100))),
                (fast, previous),
            ]);
            let counts = tokio::sync::watch::channel(Counts::default()).0;
            let report = |peer, change| panic!("{peer} reported: {change:?}");
            let disconnect = |_| panic!("no request fails");
            let mut backfill = Backfill {
                store: Arc::clone(&store),
                downloader: crate::request::Downloader::new(
                    Arc::<PausedPeers>::clone(&peers),
                    Arc::clone(&store),
                    request_counts(&store),
                ),
                connected,
                held: Default::default(),
                windows: std::collections::BTreeMap::from([(
                    target - 1,
                    Window::wanted(target - floor),
                )]),
                required: None,
                requests: Default::default(),
                fetching: Some(Fetching { ancestry: store.ancestry(floor).unwrap(), start: 0 }),
                queued: Default::default(),
                body_through: None,
                recording: false,
                settling: false,
                job: None,
                blocks_per_request: BLOCKS_PER_REQUEST,
                timeout: block_timeout(&store),
                holds: Default::default(),
                justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
            };
            backfill.request(&counts).await.unwrap();
            let request = asked(&mut backfill, &mut received).await;
            assert_eq!(request.peer, fast, "prefer the measured fast or unmeasured peer");
            tokio::time::advance(Duration::from_millis(7)).await;
            if empty {
                request.empty();
                let answer = wait::completed(
                    "the empty backfill response returns",
                    backfill.requests.next(),
                )
                .await
                .unwrap();
                backfill.answered(
                    answer,
                    &counts,
                    &crate::backfill::Handlers { report: &report, disconnect: &disconnect },
                );
                backfill.request(&counts).await.unwrap();
                let request = asked(&mut backfill, &mut received).await;
                assert_eq!(request.peer, slow);
                tokio::time::advance(Duration::from_millis(3)).await;
                request.answer(&headers, false);
            } else {
                request.answer(&headers, false);
            }
            let answer =
                wait::completed("the backfill block response returns", backfill.requests.next())
                    .await
                    .unwrap();
            backfill.answered(
                answer,
                &counts,
                &crate::backfill::Handlers { report: &report, disconnect: &disconnect },
            );
            assert!(matches!(backfill.windows[&(target - 1)].state, Delivery::Held(..)));
            assert_eq!(backfill.connected[&fast], previous);
            assert_eq!(backfill.connected[&slow], Some(Duration::from_millis(100)));
            backfill.authenticate(&report).await.unwrap();
            let mut connected = backfill.connected;
            let elapsed = connected[&fast];
            assert_eq!(elapsed, if empty { previous } else { Some(Duration::from_millis(7)) });
            assert_eq!(connected[&slow], Some(Duration::from_millis(if empty { 3 } else { 100 })));
            let _ = crate::backfill::track(Some(SyncEvent::PeerConnected(fast)), &mut connected)
                .unwrap();
            assert_eq!(connected[&fast], elapsed, "duplicate connection preserves the sample");
            let _ = crate::backfill::track(Some(SyncEvent::PeerDisconnected(fast)), &mut connected)
                .unwrap();
            assert!(!connected.contains_key(&fast));
            let _ = crate::backfill::track(Some(SyncEvent::PeerConnected(fast)), &mut connected)
                .unwrap();
            assert_eq!(connected[&fast], None, "a new connection is unmeasured");
        }
    }
}

#[test]
fn received_headers_require_complete_scale_values() {
    let expected = generated::genesis();
    let mut block = sc_network_sync::BlockData::default();
    assert_eq!(super::header(&block).unwrap_err(), rep::BAD_RESPONSE);
    block.header = vec![1];
    assert_eq!(super::header(&block).unwrap_err(), rep::BAD_MESSAGE);
    block.header = expected.encode();
    assert_eq!(super::header(&block).unwrap(), expected);
    block.header.push(0);
    assert_eq!(super::header(&block).unwrap_err(), rep::BAD_MESSAGE);
}

#[test]
fn response_counts_are_checked_before_blocks_decode() {
    for maximum in [1, BLOCKS_PER_REQUEST] {
        let mut bytes = [0x0A, 0x00].repeat(maximum as usize);
        bytes.extend_from_slice(&[0x0A, 0x01, 0x80]);
        let peer = PeerId::random();
        let counts = tokio::sync::watch::channel(Counts::default()).0;
        let result = super::served(
            Ok(Ok((bytes, "/sync/2".into()))),
            &peer,
            maximum,
            &counts,
            &crate::backfill::Handlers {
                report: &|_, _| panic!("the caller reports malformed responses"),
                disconnect: &|_| panic!("a malformed response is not a transport failure"),
            },
        );
        assert!(
            matches!(result, super::Served::Failed(Some(change)) if change == rep::NOT_REQUESTED),
            "the excess block's malformed contents reached the decoder"
        );
    }
}

#[tokio::test]
async fn an_unanchored_response_does_not_measure_its_peer() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers();
    let store = warped(directory.path(), &headers, None);
    let top = headers.last().unwrap().number - 1;
    let (peers, _received) = paused(&store);
    let peer = PeerId::random();
    let previous = Some(Duration::from_millis(10));
    let connected = std::collections::BTreeMap::from([(peer, previous)]);
    let header =
        shukuzo_test_support::history::header(top, H256::repeat_byte(7), H256::repeat_byte(8));
    let counts = tokio::sync::watch::channel(Counts::default()).0;
    let mut backfill = Backfill {
        store: Arc::clone(&store),
        downloader: crate::request::Downloader::new(
            peers,
            Arc::clone(&store),
            request_counts(&store),
        ),
        connected,
        held: Default::default(),
        windows: std::collections::BTreeMap::from([(
            top,
            Window { blocks: 1, state: Delivery::Requested(peer), asked: BTreeSet::from([peer]) },
        )]),
        required: None,
        requests: Default::default(),
        fetching: Some(Fetching { ancestry: store.ancestry(top).unwrap(), start: 0 }),
        queued: Default::default(),
        body_through: None,
        recording: false,
        settling: false,
        job: None,
        blocks_per_request: BLOCKS_PER_REQUEST,
        timeout: block_timeout(&store),
        holds: Default::default(),
        justifications: super::MAX_HELD_JUSTIFICATIONS,
    };
    let reports = Mutex::new(Vec::new());
    let report = |peer, change| reports.lock().push((peer, change));
    backfill.answered(
        super::Answer {
            target: Target::Window(top),
            peer,
            response: Ok(Ok((encoded_response(vec![(header, Vec::new())]), "/sync/2".into()))),
            elapsed: Duration::from_millis(1),
        },
        &counts,
        &crate::backfill::Handlers {
            report: &report,
            disconnect: &|_| panic!("the response arrived"),
        },
    );
    assert!(matches!(backfill.windows[&top].state, Delivery::Held(..)));
    assert_eq!(
        backfill.connected[&peer], previous,
        "an unrelated fork changed peer selection before ancestry authentication"
    );
    backfill.authenticate(&report).await.unwrap();
    assert_eq!(backfill.connected[&peer], previous);
    assert!(matches!(backfill.windows[&top].state, Delivery::Wanted));
    assert_eq!(*reports.lock(), [(peer, rep::VERIFICATION_FAIL)]);
}

#[test]
fn received_justifications_preserve_sdk_legacy_mapping() {
    let proof = vec![1, 2, 3];
    let expected = sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, proof.clone()));
    let legacy = |justifications: Vec<u8>, justification: Vec<u8>, empty: bool| {
        super::legacy(&mut sc_network_sync::BlockData {
            justifications,
            justification,
            is_empty_justification: empty,
            ..Default::default()
        })
    };
    assert_eq!(legacy(Vec::new(), Vec::new(), false).unwrap(), None);
    assert_eq!(legacy(Vec::new(), proof.clone(), false).unwrap(), Some(expected.clone()));
    assert_eq!(legacy(expected.encode(), vec![4], false).unwrap(), Some(expected.clone()));
    assert_eq!(
        legacy(Vec::new(), Vec::new(), true).unwrap(),
        Some(sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, Vec::new())))
    );
    let mut trailing = expected.encode();
    trailing.push(0);
    for malformed in [vec![255], trailing] {
        assert_eq!(legacy(malformed, proof.clone(), false).unwrap_err(), rep::BAD_MESSAGE);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_retries_required_enactment_proofs_with_another_peer() {
    tokio::time::timeout(ANSWER, async {
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        let mut headers = vec![generated::genesis()];
        while headers.len() <= 8 {
            let parent = headers.last().unwrap();
            let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
            if header.number == 2 {
                header.digest.push(sp_runtime::DigestItem::Consensus(
                    GRANDPA_ENGINE_ID,
                    sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                        sp_consensus_grandpa::ScheduledChange {
                            next_authorities: vec![(key.public(), 1)],
                            delay: 0,
                        },
                    ).encode(),
                ));
            }
            headers.push(header);
        }
        let mut document: serde_json::Value = serde_json::from_slice(&generated::document(&[(headers[0].hash(), 0)])).unwrap();
        document["shukuzo"]["hardForks"].as_array_mut().unwrap().push(serde_json::json!({
            "setId": 1, "block": [headers[4].hash(), 4], "authorities": [[key.public(), 1]], "lastFinalized": null,
        }));
        let (chain, storage) = Request::new(&serde_json::to_vec(&document).unwrap(), &crate::tests::executor(), core::num::NonZeroU32::new(32)).unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(directory.path(), chain, Vec::new(), None, shukuzo_store::Resources { hasher: shukuzo_store::SeedableRandomState::fixed(), pools: crate::tests::pools(), budgets: shukuzo_store::Budgets { cache_bytes: crate::service::CACHE_BYTES, open_files: crate::service::OPEN_FILES } }, None, &crate::tests::RANDOMNESS).unwrap();
        let fragment = |number: usize| WarpSyncFragment { header: headers[number].clone(), justification: shukuzo_test_support::justification::justification(&headers[number], core::slice::from_ref(&key), 1, 1) };
        store.warp(&[fragment(4), fragment(8)]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation.set_block_data(headers[8].clone(), Some(Vec::new()), None, None, NewBlockState::Final).unwrap();
        store.commit_operation(operation).unwrap();
        let (peers, mut received) = paused(&store);
        let reports = Mutex::new(Vec::new());
        let mut driver: Driver<'_> = Box::pin(backfill(Arc::clone(&store), peers, connected(&[PeerId::random(), PeerId::random(), PeerId::random()]), tokio::sync::watch::channel(None).0, |peer, change| reports.lock().push((peer, change))));
        requested(&mut driver, &mut received).await.answer(&headers, false);
        let required = requested(&mut driver, &mut received).await;
        assert_eq!(required.request.fields, BlockAttributes::JUSTIFICATION);
        assert_eq!(required.request.max, Some(1));
        assert_eq!(required.top(), 2);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
        let answer = |request: Asked, set| {
            let bytes = request.response(&headers, false);
            let mut response = <sc_network_sync::BlockResponse as prost_sdk::Message>::decode(bytes.as_slice()).unwrap();
            response.blocks[0].justifications = sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, shukuzo_test_support::justification::justification(&headers[2], core::slice::from_ref(&key), 1, set).encode())).encode();
            request.answer.send(Ok(prost_sdk::Message::encode_to_vec(&response))).unwrap();
        };
        let missing = required.peer;
        required.answer(&headers, false);
        let required = requested(&mut driver, &mut received).await;
        assert_eq!(required.top(), 2);
        assert_ne!(required.peer, missing);
        assert_eq!(*reports.lock(), [(missing, rep::BAD_RESPONSE)]);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
        let invalid = required.peer;
        answer(required, 1);
        let retry = requested(&mut driver, &mut received).await;
        assert_eq!(retry.top(), 2);
        assert_ne!(retry.peer, invalid);
        assert_eq!(*reports.lock(), [(missing, rep::BAD_RESPONSE), (invalid, rep::VERIFICATION_FAIL)]);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
        assert_eq!(store.justified().unwrap(), Some(8));
        answer(retry, 0);
        driver.await.unwrap();
        complete(&store, &headers);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(8));
        assert_eq!(store.set_changes().unwrap(), [(0, 2)]);
    }).await.unwrap();
}

/// The block hash advertised beside a header is not an authenticated input to settlement.
#[test]
fn held_justifications_use_the_received_headers_hash() {
    let headers = headers();
    let header = &headers[7];
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let proof = shukuzo_test_support::justification::justification(
        header,
        core::slice::from_ref(&key),
        1,
        0,
    )
    .encode();
    let block = sc_network_sync::BlockData {
        hash: H256::repeat_byte(99).0.to_vec(),
        header: header.encode(),
        body: Vec::new(),
        receipt: Vec::new(),
        message_queue: Vec::new(),
        justification: Vec::new(),
        is_empty_justification: false,
        justifications: sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, proof)).encode(),
        indexed_body: Vec::new(),
    };
    let response = crate::backfill::Response::new(
        &PeerId::random(),
        vec![block],
        crate::backfill::Occupancy { holding: 0, limit: crate::backfill::MAX_HELD_JUSTIFICATIONS },
        Duration::ZERO,
        crate::backfill::Occupancy { holding: 0, limit: super::MAX_HELD_JUSTIFICATION_BYTES },
    )
    .unwrap();
    assert_eq!(response.justifications.get(&7).unwrap().0, header.hash());
}

/// An invalid held enactment is attributed to its ancestry sender before retrying it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_ancestry_enactment_reports_its_sender() {
    ancestry_enactment_proof(1).await;
}

/// A valid held enactment below the settlement window is consumed without a second request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_enactment_is_not_requested_again() {
    ancestry_enactment_proof(0).await;
}

async fn ancestry_enactment_proof(set: u64) {
    tokio::time::timeout(ANSWER, async {
        const FILE_BLOCKS: u32 = 32;
        let target = FILE_BLOCKS + 8;
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        let mut headers = vec![generated::genesis()];
        while headers.len() <= target as usize {
            let parent = headers.last().unwrap();
            let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
            if header.number == 2 {
                header.digest.push(sp_runtime::DigestItem::Consensus(
                    GRANDPA_ENGINE_ID,
                    sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                        sp_consensus_grandpa::ScheduledChange {
                            next_authorities: vec![(key.public(), 1)],
                            delay: 0,
                        },
                    ).encode(),
                ));
            }
            headers.push(header);
        }
        let mut document: serde_json::Value = serde_json::from_slice(&generated::document(&[(headers[0].hash(), 0)])).unwrap();
        document["shukuzo"]["hardForks"].as_array_mut().unwrap().push(serde_json::json!({
            "setId": 1, "block": [headers[4].hash(), 4], "authorities": [[key.public(), 1]], "lastFinalized": null,
        }));
        let (chain, storage) = Request::new(&serde_json::to_vec(&document).unwrap(), &crate::tests::executor(), Some(core::num::NonZeroU32::new(FILE_BLOCKS).unwrap())).unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(directory.path(), chain, Vec::new(), None, shukuzo_store::Resources { hasher: shukuzo_store::SeedableRandomState::fixed(), pools: crate::tests::pools(), budgets: shukuzo_store::Budgets { cache_bytes: crate::service::CACHE_BYTES, open_files: crate::service::OPEN_FILES } }, None, &crate::tests::RANDOMNESS).unwrap();
        let fragment = |number: usize| WarpSyncFragment { header: headers[number].clone(), justification: shukuzo_test_support::justification::justification(&headers[number], core::slice::from_ref(&key), 1, 1) };
        store.warp(&[fragment(4), fragment(target as usize)]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation.set_block_data(headers[target as usize].clone(), Some(Vec::new()), None, None, NewBlockState::Final).unwrap();
        store.commit_operation(operation).unwrap();
        let (peers, mut received) = paused(&store);
        let reports = Mutex::new(Vec::new());
        let mut driver: Driver<'_> = Box::pin(backfill(Arc::clone(&store), peers, connected(&[PeerId::random(), PeerId::random(), PeerId::random()]), tokio::sync::watch::channel(None).0, |peer, change| reports.lock().push((peer, change))));
        let mut sender = None;
        let required = loop {
            tokio::select! {
                result = &mut driver => {
                    result.unwrap();
                    assert_eq!(set, 0, "an invalid ancestry proof must require a retry");
                    complete(&store, &headers);
                    assert!(reports.lock().is_empty());
                    return;
                }
                request = received.recv() => {
                    let ancestry = request.unwrap();
                    if !ancestry.request.fields.contains(BlockAttributes::BODY) {
                        assert_ne!(set, 0, "the held valid enactment was requested again");
                        break ancestry;
                    }
                    let bytes = ancestry.response(&headers, false);
                    let mut response = <sc_network_sync::BlockResponse as prost_sdk::Message>::decode(bytes.as_slice()).unwrap();
                    if let Some(block) = response.blocks.iter_mut().find(|block| Header::decode(&mut block.header.as_slice()).unwrap().number == 2) {
                        sender = Some(ancestry.peer);
                        block.justifications = sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, shukuzo_test_support::justification::justification(&headers[2], core::slice::from_ref(&key), 1, set).encode())).encode();
                    }
                    ancestry.answer.send(Ok(prost_sdk::Message::encode_to_vec(&response))).unwrap();
                }
            }
        };
        let sender = sender.unwrap();
        assert_eq!(*reports.lock(), [(sender, rep::VERIFICATION_FAIL)]);
        assert_eq!(required.request.fields, BlockAttributes::JUSTIFICATION);
        assert_eq!(required.request.max, Some(1));
        assert_eq!(required.top(), 2);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
        let answer = |request: Asked, set| {
            let bytes = request.response(&headers, false);
            let mut response = <sc_network_sync::BlockResponse as prost_sdk::Message>::decode(bytes.as_slice()).unwrap();
            response.blocks[0].justifications = sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, shukuzo_test_support::justification::justification(&headers[2], core::slice::from_ref(&key), 1, set).encode())).encode();
            request.answer.send(Ok(prost_sdk::Message::encode_to_vec(&response))).unwrap();
        };
        let missing = required.peer;
        required.answer(&headers, false);
        let required = requested(&mut driver, &mut received).await;
        assert_eq!(required.top(), 2);
        assert_ne!(required.peer, missing);
        assert_eq!(*reports.lock(), [(sender, rep::VERIFICATION_FAIL), (missing, rep::BAD_RESPONSE)]);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
        let invalid = required.peer;
        answer(required, 1);
        let retry = requested(&mut driver, &mut received).await;
        assert_eq!(retry.top(), 2);
        assert_ne!(retry.peer, invalid);
        assert_eq!(*reports.lock(), [(sender, rep::VERIFICATION_FAIL), (missing, rep::BAD_RESPONSE), (invalid, rep::VERIFICATION_FAIL)]);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
        assert_eq!(store.justified().unwrap(), Some(target));
        answer(retry, 0);
        driver.await.unwrap();
        complete(&store, &headers);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(target));
        assert_eq!(store.set_changes().unwrap(), [(0, 2)]);
    }).await.unwrap();
}

/// The execution's SDK view exposes no gap even while its authenticated ancestry is backfilled.
#[test]
fn execution_blockchain_has_no_gap_over_a_warped_store() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = saturated_headers();
    let store = warped(directory.path(), &headers, None);
    let head = store.info();
    // reason: the node backfills the warp ancestry itself, so the SDK view reports no gap even
    // before backfill fills it.
    assert_eq!(head.block_gap, None);
    assert!(head.best_number > 0);
    let (_, storage) = Request::new(
        &generated::document(&[(generated::genesis().hash(), 0)]),
        &crate::tests::executor(),
        core::num::NonZeroU32::new(store.chain().blocks_per_file()),
    )
    .unwrap();
    let execution =
        shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
    let local = execution.blockchain().info();
    assert_eq!(local.block_gap, None);
    assert_eq!(local.best_number, 0);
    assert_eq!(local.finalized_number, 0);
    assert_ne!(local.best_hash, head.best_hash);
}

/// A required proof shares the peers with fetch: it is asked while lower ranges' data requests
/// are pending, each peer holds one request across both routes, a missing and then an invalid
/// proof are each asked again of the next peer that frees before any data window, and fetch
/// descends while the proof waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_proof_shares_peers_with_lower_range_fetch() {
    tokio::time::timeout(ANSWER, async {
        const FILE_BLOCKS: u32 = 32;
        const TARGET: u32 = 5 * FILE_BLOCKS + 8;
        const SIGNAL: u32 = 4 * FILE_BLOCKS + 6;
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        let mut headers = vec![generated::genesis()];
        while headers.len() <= TARGET as usize {
            let parent = headers.last().unwrap();
            let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
            if header.number == SIGNAL {
                header.digest.push(sp_runtime::DigestItem::Consensus(
                    GRANDPA_ENGINE_ID,
                    sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                        sp_consensus_grandpa::ScheduledChange {
                            next_authorities: vec![(key.public(), 1)],
                            delay: 0,
                        },
                    )
                    .encode(),
                ));
            }
            headers.push(header);
        }
        // reason: the first hard fork lies in the range below the warp target's, so settlement
        // reaches the signal's required proof while the ranges below it are fetched.
        let mut document: serde_json::Value =
            serde_json::from_slice(&generated::document(&[(headers[0].hash(), 0)])).unwrap();
        let fork = |set: u64, number: u32| {
            serde_json::json!({
                "setId": set,
                "block": [headers[number as usize].hash(), number],
                "authorities": [[key.public(), 1]],
                "lastFinalized": null,
            })
        };
        document["shukuzo"]["hardForks"] =
            serde_json::json!([fork(0, SIGNAL - 4), fork(1, SIGNAL + 2)]);
        let (chain, storage) = Request::new(
            &serde_json::to_vec(&document).unwrap(),
            &crate::tests::executor(),
            Some(core::num::NonZeroU32::new(FILE_BLOCKS).unwrap()),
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
        let fragment = |number: u32| WarpSyncFragment {
            header: headers[number as usize].clone(),
            justification: shukuzo_test_support::justification::justification(
                &headers[number as usize],
                core::slice::from_ref(&key),
                1,
                1,
            ),
        };
        store.warp(&[fragment(SIGNAL + 2), fragment(TARGET)]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation
            .set_block_data(
                headers[TARGET as usize].clone(),
                Some(Vec::new()),
                None,
                None,
                NewBlockState::Final,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        let (peers, mut received) = paused(&store);
        let reports = Mutex::new(Vec::new());
        let mut driver: Driver<'_> = Box::pin(backfill(
            Arc::clone(&store),
            peers,
            connected(&[PeerId::random(), PeerId::random(), PeerId::random()]),
            tokio::sync::watch::channel(None).0,
            |peer, change| reports.lock().push((peer, change)),
        ));
        let proof = |request: Asked, set| {
            let bytes = request.response(&headers, false);
            let mut response =
                <sc_network_sync::BlockResponse as prost_sdk::Message>::decode(bytes.as_slice())
                    .unwrap();
            response.blocks[0].justifications = sp_runtime::Justifications::from((
                GRANDPA_ENGINE_ID,
                shukuzo_test_support::justification::justification(
                    &headers[SIGNAL as usize],
                    core::slice::from_ref(&key),
                    1,
                    set,
                )
                .encode(),
            ))
            .encode();
            request.answer.send(Ok(prost_sdk::Message::encode_to_vec(&response))).unwrap();
        };
        // Data at and above the signal's range is answered; the ranges below it are held.
        let mut lower = std::collections::BTreeMap::new();
        let required = loop {
            let request = requested(&mut driver, &mut received).await;
            if request.request.fields == BlockAttributes::JUSTIFICATION {
                break request;
            }
            if request.top() < SIGNAL / FILE_BLOCKS * FILE_BLOCKS {
                let _ = lower.insert(request.top(), request);
            } else {
                request.answer(&headers, false);
            }
        };
        assert_eq!((required.top(), required.request.max), (SIGNAL, Some(1)));
        let (first, second) = (4 * FILE_BLOCKS - 1, 3 * FILE_BLOCKS - 1);
        assert_eq!(
            lower.keys().copied().collect::<Vec<_>>(),
            [second, first],
            "the two ranges below are pending as the proof is asked"
        );
        let peers: BTreeSet<_> =
            lower.values().map(|request| request.peer).chain([required.peer]).collect();
        assert_eq!(peers.len(), 3, "one request per peer across both routes");
        let validated = shukuzo_store::testing::finality_validated(&store).unwrap();

        // A missing proof frees its peer, which may not be asked for it again; every other peer
        // holds data, so the proof waits for the next peer to free.
        let missing = required.peer;
        required.answer(&headers, false);
        progressed(
            "backfill reports the invalid response",
            &mut driver,
            || reports.lock().clone(),
            |reports| !reports.is_empty(),
        )
        .await;
        assert_eq!(*reports.lock(), [(missing, rep::BAD_RESPONSE)]);
        assert!(received.is_empty(), "no peer is free to ask the proof of");
        let freed = lower.remove(&first).unwrap();
        let next = freed.peer;
        freed.answer(&headers, false);
        let mut asked = [
            requested(&mut driver, &mut received).await,
            requested(&mut driver, &mut received).await,
        ];
        asked.sort_by_key(|request| request.request.fields == BlockAttributes::JUSTIFICATION);
        let [descent, retry] = asked;
        assert_eq!(
            (retry.peer, retry.top(), retry.request.fields),
            (next, SIGNAL, BlockAttributes::JUSTIFICATION),
            "the freed peer is asked for the proof before the wanted window"
        );
        assert_eq!(
            (descent.peer, descent.top()),
            (missing, 2 * FILE_BLOCKS - 1),
            "fetch descends while the proof waits"
        );

        // An invalid proof is reported and asked of the next peer to free, which has not failed
        // it.
        let invalid = retry.peer;
        proof(retry, 1);
        progressed(
            "backfill reports both invalid responses",
            &mut driver,
            || reports.lock().clone(),
            |reports| reports.len() == 2,
        )
        .await;
        assert_eq!(
            *reports.lock(),
            [(missing, rep::BAD_RESPONSE), (invalid, rep::VERIFICATION_FAIL)]
        );
        assert!(received.is_empty(), "no peer is free to ask the proof of");
        let freed = lower.remove(&second).unwrap();
        let last = freed.peer;
        freed.answer(&headers, false);
        let retry = requested(&mut driver, &mut received).await;
        assert_eq!(
            (retry.peer, retry.top(), retry.request.fields),
            (last, SIGNAL, BlockAttributes::JUSTIFICATION)
        );
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), validated);
        proof(retry, 0);
        descent.answer(&headers, false);
        loop {
            tokio::select! {
                result = driver.as_mut() => {
                    result.unwrap();
                    break;
                },
                request = received.recv() => request.unwrap().answer(&headers, false),
            }
        }
        complete(&store, &headers);
        assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(TARGET));
        assert_eq!(reports.lock().len(), 2);
    })
    .await
    .unwrap();
}

/// Sync's peer events are subscribed once the store has a head, not while it waits for one, so
/// no event of a waiting warp queues unread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_subscribes_to_peer_events_once_the_store_has_a_head() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers();
    let (store, storage) = open(directory.path(), None);
    assert!(store.head().is_none());
    let subscribed = Arc::new(core::sync::atomic::AtomicBool::new(false));
    let (peers, _received) = paused(&store);
    let mut driver: Driver<'_> = Box::pin(run_backfill(
        Arc::clone(&store),
        peers,
        request_counts(&store),
        {
            let subscribed = Arc::clone(&subscribed);
            let reading = Arc::clone(&store);
            move || {
                assert!(reading.head().is_some());
                subscribed.store(true, core::sync::atomic::Ordering::SeqCst);
                connected(&[])
            }
        },
        crate::backfill::Watches {
            waiting: tokio::sync::watch::channel(None).0,
            counts: tokio::sync::watch::channel(Counts::default()).0,
        },
        Bounds {
            blocks_per_request: BLOCKS_PER_REQUEST,
            justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
        },
        crate::backfill::Handlers { report: |_, _| {}, disconnect: |_| {} },
    ));
    parked(&mut driver);
    assert!(!subscribed.load(core::sync::atomic::Ordering::SeqCst));
    warp(&store, storage, &headers, &[]);
    progressed(
        "backfill subscribes after its warp target is committed",
        &mut driver,
        || subscribed.load(core::sync::atomic::Ordering::SeqCst),
        |subscribed| *subscribed,
    )
    .await;
}

/// Backfill waiting for the warp target, while sync's peer stream stays open and silent, ends with
/// the closing worker's failure once closing fails: no commit can come, so it never waits again.
/// A wait that discards one wake's result still ends, since its next `Store::changed` returns
/// the failure.
#[tokio::test(flavor = "current_thread")]
async fn backfill_waiting_for_its_target_ends_with_the_closing_failure() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = open(directory.path(), None);
    let (peers, _received) = paused(&store);
    let (sender, _waiting) = tokio::sync::watch::channel(None);
    let mut driver: Driver<'_> = Box::pin(backfill(
        Arc::clone(&store),
        peers,
        futures::stream::pending().boxed(),
        sender,
        |_, _| {},
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), driver.as_mut()).await.is_err(),
        "backfill ended before any warp target"
    );
    let _ = store.end(shukuzo_store::End::Failed(Arc::new(crate::closing::ClosingError)));
    let ended = tokio::time::timeout(ANSWER, driver).await.expect(
        "backfill waited again after closing failed, though `Store::changed` returns the failure",
    );
    match ended {
        Err(crate::backfill::BackfillError::Store(shukuzo_store::StoreError::MissingWorker)) => {}
        other => panic!("backfill ended without the closing failure: {other:?}"),
    }
}

#[test]
fn backfill_attributes_only_source_errors_to_peers() {
    assert_eq!(crate::backfill::refused(Ok(17)).unwrap(), Ok(17));
    assert_eq!(
        crate::backfill::refused::<()>(Err(shukuzo_store::StoreError::ParentMismatch { block: 3 }))
            .unwrap(),
        Err(rep::VERIFICATION_FAIL)
    );

    let failures: [fn() -> shukuzo_store::StoreError; 4] = [
        || shukuzo_store::StoreError::Write(std::io::Error::other("database write failed")),
        || shukuzo_store::StoreError::InsufficientMemory,
        || shukuzo_store::StoreError::MissingHeader { block: 1 },
        || shukuzo_store::StoreError::MissingWarpTarget,
    ];
    for failure in failures {
        let error = failure();
        assert_ne!(error.kind(), shukuzo_store::ErrorKind::Source);
        let returned = crate::backfill::refused::<()>(Err(failure())).unwrap_err();
        let crate::backfill::BackfillError::Store(returned) = returned else {
            panic!("backfill did not preserve the store failure");
        };
        assert_eq!(returned.kind(), error.kind());
        assert_eq!(core::mem::discriminant(&returned), core::mem::discriminant(&error));
        assert_eq!(returned.file(), error.file());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_proofs_refuse_malformed_and_mismatching_block_hashes() {
    tokio::time::timeout(ANSWER, async {
        let genesis = generated::genesis();
        let header = shukuzo_test_support::history::child(&genesis, genesis.state_root);
        let target = shukuzo_test_support::history::child(&header, header.state_root);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = warped(directory.path(), &[genesis, header.clone(), target.clone()], None);
        let _ = shukuzo_store::testing::record_ancestry(&store, vec![(header.clone(), Vec::new())])
            .unwrap();
        let peer = PeerId::random();
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        let proofs = sp_runtime::Justifications::from((
            GRANDPA_ENGINE_ID,
            shukuzo_test_support::justification::justification(
                &header,
                core::slice::from_ref(&key),
                1,
                0,
            )
            .encode(),
        ));
        let before = (
            store.head(),
            store.lowest_block().unwrap(),
            store.justified().unwrap(),
            store.set_changes().unwrap(),
            sp_blockchain::Backend::justifications(&*store, header.hash()).unwrap(),
        );
        let mut trailing = header.hash().encode();
        trailing.push(0);
        let elapsed = Duration::from_millis(7);
        for hash in [
            Vec::new(),
            header.hash().encode()[..31].to_vec(),
            trailing,
            H256::repeat_byte(99).encode(),
            target.hash().encode(),
        ] {
            let response = sc_network_sync::BlockData {
                hash,
                justifications: proofs.encode(),
                ..Default::default()
            };
            let done =
                crate::backfill::verify(Arc::clone(&store), 1, &peer, vec![response], elapsed)
                    .await
                    .unwrap();
            let crate::backfill::Done::Proof { number, peer: sender, elapsed: measured, kept } =
                done
            else {
                panic!("required proof returned another operation's completion");
            };
            assert_eq!((number, sender, measured, kept), (1, peer, elapsed, Err(rep::BAD_MESSAGE)));
            assert_eq!(
                (
                    store.head(),
                    store.lowest_block().unwrap(),
                    store.justified().unwrap(),
                    store.set_changes().unwrap(),
                    sp_blockchain::Backend::justifications(&*store, header.hash()).unwrap(),
                ),
                before
            );
        }
        let response = sc_network_sync::BlockData {
            hash: header.hash().encode(),
            justifications: proofs.encode(),
            ..Default::default()
        };
        let done = crate::backfill::verify(Arc::clone(&store), 1, &peer, vec![response], elapsed)
            .await
            .unwrap();
        let crate::backfill::Done::Proof { number, peer: sender, elapsed: measured, kept } = done
        else {
            panic!("required proof returned another operation's completion");
        };
        assert_eq!((number, sender, measured, kept), (1, peer, elapsed, Ok(1)));
        assert_eq!(
            sp_blockchain::Backend::justifications(&*store, header.hash()).unwrap(),
            Some(proofs)
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn required_proofs_refuse_malformed_and_wrong_block_hashes_without_writes() {
    let mut headers = vec![generated::genesis()];
    for _ in 0..2 {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let store = warped(directory.path(), &headers, None);
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        headers[..2].iter().rev().map(|header| (header.clone(), Vec::new())).collect(),
    )
    .unwrap();
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let proof = shukuzo_test_support::justification::justification(
        &headers[1],
        core::slice::from_ref(&key),
        1,
        0,
    )
    .encode();
    let response = sc_network_sync::BlockData {
        hash: headers[1].hash().encode(),
        justifications: sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, proof)).encode(),
        ..Default::default()
    };
    let snapshot = || {
        let databases = ["store.redb", "state.redb"].map(|name| {
            shukuzo_store::File::import(
                &mut std::fs::File::open(directory.path().join(name)).unwrap(),
            )
            .unwrap()
        });
        let captured = store.capture().unwrap();
        let records = captured.records().map(|record| record.encode()).collect::<Vec<_>>();
        let authorities = store.authority_set();
        (
            databases,
            records,
            store.revision(),
            store.appended(),
            store.head(),
            store.justified().unwrap(),
            shukuzo_store::testing::finality_validated(&store).unwrap(),
            authorities.set_id(),
            authorities.head().map(|head| head.header().encode()),
        )
            .encode()
    };
    let before = snapshot();
    let elapsed = Duration::from_millis(11);
    let mut trailing = response.hash.clone();
    trailing.push(0);
    for hash in [
        response.hash[..31].to_vec(),
        trailing,
        H256::repeat_byte(7).encode(),
        headers[2].hash().encode(),
    ] {
        let mut altered = response.clone();
        altered.hash = hash;
        let peer = PeerId::random();
        let result = crate::backfill::verify(Arc::clone(&store), 1, &peer, vec![altered], elapsed)
            .await
            .unwrap();
        let crate::backfill::Done::Proof { number, peer: serving, elapsed: measured, kept } =
            result
        else {
            panic!("a required proof retains its number and serving peer")
        };
        assert_eq!((number, serving, measured), (1, peer, elapsed));
        assert_eq!(kept, Err(rep::BAD_MESSAGE));
        assert_eq!(snapshot(), before);
    }
    let peer = PeerId::random();
    let result = crate::backfill::verify(Arc::clone(&store), 1, &peer, vec![response], elapsed)
        .await
        .unwrap();
    let crate::backfill::Done::Proof { number, peer: serving, elapsed: measured, kept } = result
    else {
        panic!("a required proof retains its number and serving peer")
    };
    assert_eq!((number, serving, measured, kept), (1, peer, elapsed, Ok(1)));
}

#[test]
fn backfill_refuses_malformed_protobuf_and_unrequested_blocks() {
    let peer = PeerId::random();
    let response = |blocks| {
        prost_sdk::Message::encode_to_vec(&sc_network_sync::BlockResponse {
            blocks: core::iter::repeat_with(sc_network_sync::BlockData::default)
                .take(blocks)
                .collect(),
        })
    };
    for (bytes, expected) in [
        (vec![0xFF], Some(rep::BAD_MESSAGE)),
        (response(2), Some(rep::NOT_REQUESTED)),
        (response(1), None),
    ] {
        let size = bytes.len() as u64;
        let counts = tokio::sync::watch::channel(Counts::default()).0;
        let reports = Mutex::new(Vec::new());
        let disconnected = Mutex::new(Vec::new());
        let result = crate::backfill::served(
            Ok(Ok((bytes, ProtocolName::from("/sync/2")))),
            &peer,
            1,
            &counts,
            &crate::backfill::Handlers {
                report: &|peer, change| reports.lock().push((peer, change)),
                disconnect: &|peer| {
                    disconnected.lock().push(peer);
                },
            },
        );
        match expected {
            Some(expected) => {
                let crate::backfill::Served::Failed(Some(change)) = result else {
                    panic!("malformed or excess response was not refused");
                };
                assert_eq!(change, expected);
            }
            None => {
                let crate::backfill::Served::Blocks(blocks) = result else {
                    panic!("the requested number of blocks was refused");
                };
                assert_eq!(blocks, vec![sc_network_sync::BlockData::default()]);
            }
        }
        assert_eq!(*counts.borrow(), Counts { bytes: size, ..Default::default() });
        assert!(reports.lock().is_empty());
        assert!(disconnected.lock().is_empty());
    }
}

#[tokio::test]
async fn unsent_windows_follow_the_current_pruning_floor() {
    tokio::time::timeout(ANSWER, async {
        for (target, end, kept, blocks_per_request) in [
            (40u32, 50u32, 36u32, 128u32),
            (77, 83, 41, 16),
            (77, 112, 41, 8),
        ] {
            let headers = headers();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = warped_with_blocks_per_file(
                directory.path(),
                &headers[..=target as usize],
                Some(shukuzo_store::pruning::Pruning {
                    states: Some(core::num::NonZeroU32::new(kept).unwrap()),
                    blocks: Some(core::num::NonZeroU32::new(kept).unwrap()),
                }),
                &[],
                32,
            );
            let before = store.window().start;
            let (peers, mut received) = paused(&store);
            let peer = PeerId::random();
            let mut driver: Driver<'_> = Box::pin(run_backfill(Arc::clone(&store),
                Arc::<PausedPeers>::clone(&peers),
                request_counts(&store),
                move || connected(&[peer]), crate::backfill::Watches { waiting: tokio::sync::watch::channel(None).0, counts: tokio::sync::watch::channel(Counts::default()).0 }, Bounds { blocks_per_request, justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS }, crate::backfill::Handlers { report: |peer, change| panic!("{peer} reported: {change:?}"), disconnect: |_| {} }));
            let first = requested(&mut driver, &mut received).await;
            assert_eq!(first.top(), target - 1);
            assert_eq!(first.request.max, Some(blocks_per_request.min(target % 32)));

            let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
            let proof = shukuzo_test_support::justification::justification(
                &headers[end as usize], core::slice::from_ref(&key), 1, 0,
            ).encode();
            let last = store.authority_set()
                .advance(&headers[target as usize + 1..=end as usize], Some(&proof))
                .unwrap().unwrap();
            let mut finalized = vec![last];
            for number in (target + 1..end).rev() {
                let parent = finalized.last().unwrap().parent(headers[number as usize].clone()).unwrap();
                finalized.push(parent);
            }
            for finalized in finalized.iter().rev() {
                let import = store.import_lock().write();
                let _ = store.commit(shukuzo_store::Candidate { changes: shukuzo_store::Unfinalized::new(finalized.header().clone(), Vec::new(), Vec::new(), StateVersion::V1,
shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed())), body: shukuzo_test_support::history::empty_body(), version: StateVersion::V0 }, finalized).unwrap();
                drop(import);
                store.close_all().unwrap();
            }
            let floor = store.window().start;
            assert_eq!(floor, end + 1 - kept);
            assert!(floor > before);
            first.answer(&headers, false);
            loop {
                tokio::select! {
                    result = driver.as_mut() => { result.unwrap(); break; },
                    request = received.recv() => {
                        let request = request.unwrap();
                        if request.request.fields.contains(BlockAttributes::BODY) {
                            assert!(request.top() + 1 - request.request.max.unwrap() >= floor,
                                "new request {:?} crosses pruning floor {floor} (previously {before})", request.request);
                        }
                        request.answer(&headers, false);
                    }
                }
            }
            for header in &headers[floor as usize..target as usize] {
                assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
                assert_eq!(sp_blockchain::Backend::body(&*store, header.hash()).unwrap(), Some(Vec::new()));
            }
        }
    }).await.unwrap();
}
