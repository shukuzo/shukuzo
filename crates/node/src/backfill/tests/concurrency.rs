//! Backfill's concurrency: one request per connected peer, fetch across a range boundary while
//! the range above records, and at most three ranges of block positions at once.

use core::num::NonZeroU32;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::channel::oneshot;
use parity_scale_codec::Decode as _;
use parking_lot::Mutex;
use sc_network::{PeerId, ProtocolName, RequestFailure};
use sc_network_common::sync::message::{
    BlockAttributes, BlockData, BlockRequest, Direction, FromBlock,
};
use sc_network_sync::block_relay_protocol::{BlockDownloader, BlockResponseError};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::Store;
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_runtime::OpaqueExtrinsic;
use tokio::sync::watch;

use crate::backfill::tests::{Asked, Driver};

/// Peers whose responses the test owns, each asked at most once at a time, without reading the
/// store, so a test may hold the store's files lock while backfill fetches.
struct Controlled {
    protocol: ProtocolName,
    asked: tokio::sync::mpsc::Sender<Asked>,
    /// Each peer's request in flight, by its top block.
    pending: Mutex<BTreeMap<PeerId, u32>>,
}

impl core::fmt::Debug for Controlled {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("Controlled")
    }
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for Controlled {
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
        assert!(request.max.unwrap() <= crate::backfill::tests::BLOCKS_PER_REQUEST);
        let previous = self.pending.lock().insert(who, top);
        assert_eq!(previous, None, "{who} asked for {top} while asked for another");
        let (answer, response) = oneshot::channel();
        self.asked.send(Asked { peer: who, request, answer }).await.unwrap();
        let response = response.await;
        let _ = self.pending.lock().remove(&who);
        Ok(response?.map(|bytes| (bytes, self.protocol.clone())))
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

fn controlled() -> (Arc<Controlled>, tokio::sync::mpsc::Receiver<Asked>) {
    // reason: a request per peer and per window of the tests' ranges fits, so none waits to be
    // seen.
    let (asked, received) = tokio::sync::mpsc::channel(64);
    (
        Arc::new(Controlled {
            protocol: ProtocolName::from("/sync/2"),
            asked,
            pending: Mutex::new(BTreeMap::new()),
        }),
        received,
    )
}

/// Backfill of `store` from `peers`, connected once, through `downloader`, reporting no peer,
/// publishing the block it waits for to `waiting`.
fn driver<'a>(
    store: &Arc<Store>,
    downloader: &Arc<Controlled>,
    peers: &[PeerId],
    waiting: &watch::Sender<Option<u32>>,
) -> Driver<'a> {
    sized(store, downloader, peers, crate::backfill::tests::BLOCKS_PER_REQUEST, waiting)
}

/// `driver`, asking for `blocks` blocks per request.
fn sized<'a>(
    store: &Arc<Store>,
    downloader: &Arc<Controlled>,
    peers: &[PeerId],
    blocks: u32,
    waiting: &watch::Sender<Option<u32>>,
) -> Driver<'a> {
    Box::pin(crate::backfill::tests::run_backfill(
        Arc::clone(store),
        Arc::<Controlled>::clone(downloader),
        crate::backfill::tests::request_counts(store),
        {
            let peers = crate::backfill::tests::connected(peers);
            move || peers
        },
        crate::backfill::Watches {
            waiting: waiting.clone(),
            counts: watch::channel(crate::backfill::Counts::default()).0,
        },
        crate::backfill::tests::Bounds {
            blocks_per_request: blocks,
            justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
        },
        crate::backfill::Handlers {
            report: |peer, change| panic!("{peer} reported: {change:?}"),
            disconnect: |peer| panic!("{peer} disconnected"),
        },
    ))
}

/// The next request, which backfill must issue within `within`.
async fn asked_within(
    driver: &mut Driver<'_>,
    received: &mut tokio::sync::mpsc::Receiver<Asked>,
    within: Duration,
) -> Asked {
    shukuzo_test_utils::wait::value(
        "backfill issues its next request",
        within,
        || "no request received".to_owned(),
        async { format!("backfill ended before its expected request: {:?}", driver.await) },
        received.recv(),
    )
    .await
    .expect("backfill request channel closed")
}

/// Answers every request until backfill completes.
async fn finish(
    driver: &mut Driver<'_>,
    received: &mut tokio::sync::mpsc::Receiver<Asked>,
    headers: &[Header],
) {
    crate::backfill::tests::finish(driver, received, headers, None).await;
}

/// With more connected peers than four, each idle peer is asked at once for its own window: the
/// nearest windows, disjoint, one request per peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_connected_peer_is_asked_for_a_disjoint_window() {
    tokio::time::timeout(crate::backfill::tests::ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let headers = crate::backfill::tests::saturated_headers();
        let store = crate::backfill::tests::warped(directory.path(), &headers, None);
        let target = headers.last().unwrap().number;
        let (downloader, mut received) = controlled();
        let known: Vec<_> = (0..10).map(|_| PeerId::random()).collect();
        let mut driver = driver(&store, &downloader, &known, &watch::channel(None).0);
        let mut asked = Vec::new();
        for _ in &known {
            asked.push(asked_within(&mut driver, &mut received, Duration::from_secs(10)).await);
        }
        let peers: BTreeSet<_> = asked.iter().map(|request| request.peer).collect();
        assert_eq!(peers.len(), known.len(), "a peer asked twice");
        let mut windows: Vec<_> =
            asked.iter().map(|request| (request.top(), request.request.max.unwrap())).collect();
        windows.sort_unstable();
        let nearest: Vec<_> = (0..known.len() as u32)
            .rev()
            .map(|index| {
                (
                    target - 1 - index * crate::backfill::tests::BLOCKS_PER_REQUEST,
                    crate::backfill::tests::BLOCKS_PER_REQUEST,
                )
            })
            .collect();
        assert_eq!(windows, nearest, "the nearest disjoint windows");
        for request in asked {
            request.answer(&headers, false);
        }
        finish(&mut driver, &mut received, &headers).await;
        crate::backfill::tests::complete(&store, &headers);
    })
    .await
    .unwrap();
}

/// The file ranges of these tests, each one window: the warp target's partial range, then whole
/// ranges below it.
const RANGE: u32 = 32;

/// Fetch plans across one range boundary: the range below the warp target's is asked while that
/// range's window is pending, so a lower request is in flight as it reaches its floor. With the
/// first range recording, the second's request still pending and the third asked, no fourth
/// range is asked: one range records, two are queued or fetched, however many peers are idle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "the test holds the files lock across backfill's turns to keep a range recording"
)]
async fn a_range_boundary_is_crossed_with_a_lower_request_pending() {
    tokio::time::timeout(crate::backfill::tests::ANSWER, async {
        for peers in [1, 4] {
            let directory = shukuzo_test_utils::directory::scratch();
            let headers = crate::backfill::tests::headers();
            let target = headers.last().unwrap().number;
            let range_top = |index: u32| match index {
                0 => target - 1,
                _ => (target / RANGE - index + 1) * RANGE - 1,
            };
            let store = crate::backfill::tests::warped_with_blocks_per_file(
                directory.path(),
                &headers,
                None,
                &[],
                RANGE,
            );
            let (downloader, mut received) = controlled();
            let known: Vec<_> = (0..peers).map(|_| PeerId::random()).collect();
            let waiting = watch::channel(None).0;
            let mut driver = driver(&store, &downloader, &known, &waiting);
            let recording = store.files_lock().read();
            let second = if peers == 1 {
                for index in 0..2 {
                    let request =
                        asked_within(&mut driver, &mut received, Duration::from_secs(10)).await;
                    assert_eq!((request.peer, request.top()), (known[0], range_top(index)));
                    request.answer(&headers, false);
                }
                None
            } else {
                let mut pending = BTreeMap::new();
                for _ in 0..2 {
                    let request =
                        asked_within(&mut driver, &mut received, Duration::from_secs(10)).await;
                    let _ = pending.insert(request.top(), request);
                }
                assert_eq!(
                    pending.keys().copied().collect::<Vec<_>>(),
                    [range_top(1), range_top(0)]
                );
                // reason: one turn plans and asks every idle peer, so its requests are all received.
                assert!(received.is_empty(), "backfill asked beyond two ranges");
                pending.remove(&range_top(0)).unwrap().answer(&headers, false);
                Some(pending.remove(&range_top(1)).unwrap())
            };
            let third = asked_within(&mut driver, &mut received, Duration::from_secs(10)).await;
            assert_eq!(third.top(), range_top(2));
            if peers == 1 {
                assert_eq!(third.peer, known[0]);
            }
            // The driver clears the wait only after authenticating the last range.
            let lowest = range_top(3) + 1;
            let _ = waiting.send_replace(Some(lowest));
            for request in second.into_iter().chain([third]) {
                request.answer(&headers, false);
            }
            crate::backfill::tests::progressed(
                "backfill authenticates the range and waits for recording",
                &mut driver,
                || (*waiting.borrow(), store.files_lock().try_read().is_none()),
                |(waiting, locked)| *waiting != Some(lowest) && *locked,
            )
            .await;
            assert!(received.is_empty(), "backfill asked beyond its ranges");
            drop(recording);
            let fourth = asked_within(&mut driver, &mut received, Duration::from_secs(10)).await;
            assert_eq!(fourth.top(), range_top(3));
            fourth.answer(&headers, false);
            finish(&mut driver, &mut received, &headers).await;
            crate::backfill::tests::complete(&store, &headers);
        }
    })
    .await
    .unwrap();
}

/// Backfill asks for the blocks per request it is passed, a window shorter only where its file
/// range or the chain ends: one peer's requests, nearest first, tile every block below the warp
/// target once, in whole and in `RANGE`-block files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_ask_for_the_blocks_per_request_passed() {
    tokio::time::timeout(crate::backfill::tests::ANSWER, async {
        let all = crate::backfill::tests::headers();
        for (blocks, blocks_per_file, headers) in [
            (1, 2048, &all[..]),
            (64, 2048, &all[..]),
            (128, 2048, &all[..]),
            (64, RANGE, &all[..]),
            (crate::backfill::tests::BLOCKS_PER_REQUEST, 2048, &all[..=1]),
        ] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store =
                crate::backfill::tests::warped_with_blocks_per_file(directory.path(), headers, None, &[], blocks_per_file);
            assert_eq!(store.lowest_block().unwrap().as_ref(), headers.last());
            let (downloader, mut received) = controlled();
            let mut driver =
                sized(&store, &downloader, &[PeerId::random()], blocks, &watch::channel(None).0);
            let mut asked = Vec::new();
            loop {
                tokio::select! {
                    result = driver.as_mut() => {
                        result.unwrap();
                        // reason: the driver's final poll may enqueue a request before it completes.
                        // Its completed future needs no answer, but the observation must be retained.
                        while let Ok(request) = received.try_recv() {
                            asked.push((request.top(), request.request.max.unwrap(), request.request.fields));
                        }
                        break;
                    },
                    request = received.recv() => {
                        let request = request.unwrap();
                        asked.push((request.top(), request.request.max.unwrap(), request.request.fields));
                        request.answer(headers, false);
                    },
                }
            }
            crate::backfill::tests::complete(&store, headers);
            let mut expected = Vec::new();
            let mut below = headers.last().unwrap().number;
            while below > 0 {
                let top = below - 1;
                let window = blocks.min(top - top / blocks_per_file * blocks_per_file + 1);
                expected.push((top, window, BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION));
                below -= window;
            }
            assert!(
                blocks == 1 || expected.iter().any(|(_, window, _)| *window < blocks),
                "a short tail"
            );
            assert_eq!(asked, expected, "{blocks} blocks per request");
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "the files lock keeps started recording pending until the peer stream closes"
)]
async fn a_closed_peer_stream_waits_for_started_recording() {
    tokio::time::timeout(crate::backfill::tests::ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let mut headers = vec![shukuzo_test_support::generated::genesis()];
        for _ in 0..4 {
            let parent = headers.last().unwrap();
            headers.push(shukuzo_test_support::history::child(
                parent,
                parent.state_root,
            ));
        }
        let store = crate::backfill::tests::warped_with_blocks_per_file(directory.path(), &headers, None, &[], RANGE);
        let (downloader, mut received) = controlled();
        let empty = crate::backfill::tests::backfill(
            Arc::clone(&store),
            Arc::<Controlled>::clone(&downloader),
            Box::pin(futures::stream::empty()),
            watch::channel(None).0,
            |peer, change| panic!("{peer} reported: {change:?}"),
        ).await;
        assert!(matches!(empty, Err(crate::backfill::BackfillError::PeerEvents)));
        let peer = PeerId::random();
        let (events, mut connected) = tokio::sync::mpsc::channel(1);
        events
            .send(sc_network_sync::SyncEvent::PeerConnected(peer))
            .await
            .unwrap();
        let (closed, closure) = oneshot::channel();
        let mut closed = Some(closed);
        let peers = Box::pin(futures::stream::poll_fn(move |context| {
            let event = connected.poll_recv(context);
            if matches!(event, core::task::Poll::Ready(None))
                && let Some(closed) = closed.take()
            {
                closed.send(()).unwrap();
            }
            event
        }));
        let mut driver: Driver<'_> = Box::pin(crate::backfill::tests::run_backfill(Arc::clone(&store),
            downloader,
            crate::backfill::tests::request_counts(&store),
            move || peers, crate::backfill::Watches { waiting: watch::channel(None).0, counts: watch::channel(crate::backfill::Counts::default()).0 }, crate::backfill::tests::Bounds { blocks_per_request: crate::backfill::tests::BLOCKS_PER_REQUEST, justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS }, crate::backfill::Handlers { report: |peer, change| panic!("{peer} reported: {change:?}"), disconnect: |peer| panic!("{peer} disconnected") }));
        let recording = store.files_lock().read();
        let request = asked_within(&mut driver, &mut received, crate::backfill::tests::ANSWER).await;
        assert_eq!(
            (request.peer, request.top(), request.request.max),
            (peer, 3, Some(4))
        );
        assert_eq!(store.lowest_block().unwrap().as_ref(), headers.last());
        request.answer(&headers, false);
        crate::backfill::tests::progressed(
            "backfill starts recording its answered range",
            &mut driver,
            || store.files_lock().try_read().is_none(),
            |blocked| *blocked,
        )
        .await;

        drop(events);
        tokio::select! {
            result = driver.as_mut() => panic!("backfill ended while recording was blocked: {result:?}"),
            result = closure => result.unwrap(),
        }
        assert!(futures::poll!(driver.as_mut()).is_pending());
        drop(recording);

        assert!(matches!(
            driver.await,
            Err(crate::backfill::BackfillError::PeerEvents)
        ));
        assert_eq!(store.lowest_block().unwrap().as_ref(), headers.first());
        assert!(received.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_requests_stop_at_the_pruning_floor() {
    tokio::time::timeout(crate::backfill::tests::ANSWER, async {
        let mut headers = vec![shukuzo_test_support::generated::genesis()];
        for _ in 0..77 {
            let parent = headers.last().unwrap();
            headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
        }
        for (head, kept, first, blocks, expected) in [
            (77, 41, 37, 16, vec![(76, 13), (63, 16), (47, 11)]),
            (77, 1, 77, 16, Vec::new()),
            (40, 36, 5, crate::backfill::tests::BLOCKS_PER_REQUEST,vec![(39, 8),(31, 27)]),
            (40, 1, 40, crate::backfill::tests::BLOCKS_PER_REQUEST,Vec::new()),
        ] {
            let headers = &headers[..=head as usize];
            let directory = shukuzo_test_utils::directory::scratch();
            let store = crate::backfill::tests::warped_with_blocks_per_file(
                directory.path(),
                headers,
                Some(shukuzo_store::pruning::Pruning {
                    states: NonZeroU32::new(kept),
                    blocks: NonZeroU32::new(kept),
                }),
                &[],
                RANGE,
            );
            assert_eq!(store.window().start, first);
            let (downloader, mut received) = controlled();
            let mut driver =
                sized(&store, &downloader, &[PeerId::random()], blocks, &watch::channel(None).0);
            let mut asked = Vec::new();
            loop {
                tokio::select! {
                    result = driver.as_mut() => {
                        result.unwrap();
                        break;
                    },
                    request = received.recv() => {
                        let request = request.unwrap();
                        assert_eq!(request.request.fields, BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION);
                        let top = request.top();
                        let count = request.request.max.unwrap();
                        assert!(top + 1 - count >= first);
                        asked.push((top, count));
                        request.answer(headers, false);
                    },
                }
            }
            assert_eq!(asked, expected);
            assert!(received.is_empty());
            assert_eq!(store.lowest_block().unwrap().unwrap(), headers[first as usize]);
            assert_eq!(store.window().start, first);
            assert_eq!(store.window().head, Some(head));
            for header in &headers[first as usize..] {
                assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
                assert_eq!(store.body(header.hash()).unwrap(), Some(Vec::new()));
            }
            assert_eq!(store.header(headers[first as usize - 1].hash()).unwrap(), None);
            assert_eq!(store.body(headers[first as usize - 1].hash()).unwrap(), None);
        }
    })
    .await
    .unwrap();
}
