//! Backfill's concurrency: one request per connected peer, fetch across a range boundary while
//! the range above records, and at most three ranges of block positions at once.

use core::num::NonZeroU32;
use std::collections::BTreeMap;
use std::sync::Arc;

use futures::channel::oneshot;
use sc_network::PeerId;
use sc_network_common::sync::message::BlockAttributes;
use shukuzo_core::block::Header;
use shukuzo_store::Store;
use sp_blockchain::{Backend as _, HeaderBackend as _};
use tokio::sync::watch;

use crate::backfill::tests::{Asked, Driver, PausedPeers};

/// Backfill of `store` from `peers`, connected once, through `downloader`, reporting no peer,
/// publishing the block it waits for to `waiting`.
fn driver<'a>(
    store: &Arc<Store>,
    downloader: &Arc<PausedPeers>,
    peers: &[PeerId],
    waiting: &watch::Sender<Option<u32>>,
) -> Driver<'a> {
    sized(store, downloader, peers, crate::backfill::tests::BLOCKS_PER_REQUEST, waiting)
}

/// `driver`, asking for `blocks` blocks per request.
fn sized<'a>(
    store: &Arc<Store>,
    downloader: &Arc<PausedPeers>,
    peers: &[PeerId],
    blocks: u32,
    waiting: &watch::Sender<Option<u32>>,
) -> Driver<'a> {
    Box::pin(crate::backfill::tests::run_backfill(
        Arc::clone(store),
        Arc::<PausedPeers>::clone(downloader),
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

/// Answers every request until backfill completes.
async fn finish(
    driver: &mut Driver<'_>,
    received: &mut tokio::sync::mpsc::Receiver<Asked>,
    headers: &[Header],
) {
    crate::backfill::tests::finish(driver, received, headers, None).await;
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
            let (downloader, mut received) = crate::backfill::tests::paused_with(None);
            let known: Vec<_> = (0..peers).map(|_| PeerId::random()).collect();
            let waiting = watch::channel(None).0;
            let mut driver = driver(&store, &downloader, &known, &waiting);
            let recording = store.files_lock().read();
            let second = if peers == 1 {
                for index in 0..2 {
                    let request =
                        crate::backfill::tests::requested(&mut driver, &mut received).await;
                    assert_eq!((request.peer, request.top()), (known[0], range_top(index)));
                    request.answer(&headers, false);
                }
                None
            } else {
                let mut pending = BTreeMap::new();
                for _ in 0..2 {
                    let request =
                        crate::backfill::tests::requested(&mut driver, &mut received).await;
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
            let third = crate::backfill::tests::requested(&mut driver, &mut received).await;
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
            let fourth = crate::backfill::tests::requested(&mut driver, &mut received).await;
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
            let (downloader, mut received) = crate::backfill::tests::paused_with(None);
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
        let headers = crate::backfill::tests::headers_n(4);
        let store = crate::backfill::tests::warped_with_blocks_per_file(directory.path(), &headers, None, &[], RANGE);
        let (downloader, mut received) = crate::backfill::tests::paused_with(None);
        let empty = crate::backfill::tests::backfill(
            Arc::clone(&store),
            Arc::<PausedPeers>::clone(&downloader),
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
        let request = crate::backfill::tests::requested(&mut driver, &mut received).await;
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
        let headers = crate::backfill::tests::headers_n(77);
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
            let (downloader, mut received) = crate::backfill::tests::paused_with(None);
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
