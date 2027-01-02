use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use parking_lot::Mutex;
use substrate_prometheus_endpoint::Registry;
use substrate_prometheus_endpoint::prometheus::IntCounter;
use substrate_prometheus_endpoint::prometheus::core::{Collector, Desc};
use substrate_prometheus_endpoint::prometheus::proto::MetricFamily;
use tokio::io::AsyncWriteExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinSet;

use crate::listener::CleanClose;
use crate::rpc::concurrency::Pool;
use crate::rpc::server::prometheus::{self, Progress, Route, Scrape, Socket};
use crate::rpc::server::tests;

type Pause = (Arc<Notify>, Mutex<std::sync::mpsc::Receiver<()>>);

struct Counted {
    metric: IntCounter,
    calls: Arc<AtomicUsize>,
    pause: Option<Pause>,
}

impl Collector for Counted {
    fn desc(&self) -> Vec<&Desc> {
        self.metric.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let _ = self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some((started, held)) = &self.pause {
            started.notify_one();
            let _released = held.lock().recv();
        }
        self.metric.collect()
    }
}

fn counted(slots: usize, pause: Option<Pause>) -> (Scrape, Arc<AtomicUsize>, Arc<Pool>) {
    let registry = Registry::new();
    let metric = IntCounter::new("collections", "Completed collections").unwrap();
    metric.inc_by(7);
    let calls = Arc::new(AtomicUsize::new(0));
    registry.register(Box::new(Counted { metric, calls: Arc::clone(&calls), pause })).unwrap();
    let serving = Arc::new(Pool::new(slots, None));
    let (boundary, root) = (tests::prometheus::boundary(&[]), tests::input().unwrap());
    (Scrape::new(registry, boundary, root, Arc::clone(&serving)), calls, serving)
}

#[tokio::test]
async fn admitted_requests_keep_input_wait_disarmed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (io, _) = listener.accept().await.unwrap();
    let sockets = crate::sockets::Sockets::new(1, crate::sockets::FIRST_REQUEST);
    let progress = Arc::new(Progress::default());
    let active = progress.request(http::Version::HTTP_11);
    let mut socket = Socket {
        io,
        socket: sockets.admit().unwrap(),
        progress: Arc::clone(&progress),
        writing: None,
        closing: CleanClose::default(),
    };
    socket.flush().await.unwrap();
    tokio::time::pause();
    assert!(
        tokio::time::timeout(crate::sockets::FIRST_REQUEST, socket.socket.expired()).await.is_err(),
        "an admitted request kept an input deadline"
    );
    drop(active);
    assert_eq!(progress.active.load(Ordering::Acquire), 0);
    socket.flush().await.unwrap();
    tokio::time::timeout(crate::sockets::FIRST_REQUEST, socket.socket.expired()).await.unwrap();
    tokio::time::resume();
    drop((socket, client));
}

struct Panics(IntCounter);

impl Collector for Panics {
    fn desc(&self) -> Vec<&Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        panic!("collector");
    }
}

#[tokio::test]
async fn collection_panics_return_capacity() {
    let registry = Registry::new();
    registry
        .register(Box::new(Panics(IntCounter::new("collections", "Collections").unwrap())))
        .unwrap();
    let serving = Arc::new(Pool::new(1, None));
    let (boundary, root) = (tests::prometheus::boundary(&[]), tests::input().unwrap());
    let scrape = Scrape::new(registry, boundary, root, Arc::clone(&serving));
    let collecting = Arc::clone(&scrape.collecting);
    let work = tokio::spawn(async move { scrape.bytes(Route::Metrics).await });
    let error = tokio::time::timeout(Duration::from_secs(3), work).await.unwrap().unwrap_err();
    assert!(error.is_panic());
    assert_eq!(serving.calls().available_permits(), 1);
    assert_eq!(collecting.available_permits(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_share_the_snapshot_that_is_collected_while_they_ask() {
    let started = Arc::new(Notify::new());
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (scrape, calls, _serving) = counted(1, Some((Arc::clone(&started), Mutex::new(held))));
    let free = scrape.root.remaining();
    let asked = futures::future::join(scrape.bytes(Route::Metrics), scrape.bytes(Route::Metrics));
    let released = async {
        started.notified().await;
        release.send(()).unwrap();
    };
    let work = futures::future::join(asked, released);
    let ((first, second), ()) = tokio::time::timeout(Duration::from_secs(3), work).await.unwrap();
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_eq!(first.as_ptr(), second.as_ptr());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(scrape.root.remaining() <= free - first.len());
    drop((first, second));
    assert_eq!(scrape.root.remaining(), free);
    release.send(()).unwrap();
    let later = scrape.bytes(Route::Metrics);
    let _later = tokio::time::timeout(Duration::from_secs(3), later).await.unwrap().unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn gathering_waits_for_serving_capacity() {
    let (scrape, calls, serving) = counted(1, None);
    let occupied = serving.calls().try_acquire().unwrap();
    let bytes = scrape.bytes(Route::Metrics);
    tokio::pin!(bytes);
    assert!(futures::poll!(bytes.as_mut()).is_pending());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    drop(occupied);
    let _bytes = tokio::time::timeout(Duration::from_secs(3), bytes).await.unwrap().unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(scrape.collecting.available_permits(), 1);
}

#[tokio::test]
async fn collecting_releases_immediately_while_slow_client_reads() {
    let (scrape, calls, serving) = counted(2, None);
    let scrape = Arc::new(scrape);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (outputs, _waiting) = mpsc::channel(2);
    let mut tasks = JoinSet::new();
    let service = {
        let scrape = Arc::clone(&scrape);
        hyper::service::service_fn(move |request| {
            prometheus::answer(request, Arc::clone(&scrape), outputs.clone())
        })
    };
    let _ = tasks.spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ended = hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
            .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
            .await;
    });
    let socket = TcpStream::connect(address).await.unwrap();
    let mut builder =
        hyper::client::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new());
    let _ = builder.initial_stream_window_size(8);
    let (mut sender, connection) =
        builder.handshake(hyper_util::rt::TokioIo::new(socket)).await.unwrap();
    let _ = tasks.spawn(async move {
        let _ended = connection.await;
    });
    let request = || {
        http::Request::builder()
            .version(http::Version::HTTP_2)
            .uri(format!("http://{address}/metrics"))
            .body(Full::new(Bytes::new()))
            .unwrap()
    };
    let first = tokio::time::timeout(Duration::from_secs(3), sender.send_request(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.status(), http::StatusCode::OK);
    assert!(
        first.headers()[http::header::CONTENT_LENGTH].to_str().unwrap().parse::<usize>().unwrap()
            > 8
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(scrape.collecting.available_permits(), 1);
    assert_eq!(serving.calls().available_permits(), 2);

    // Second scrape succeeds immediately without waiting for the slow first reader to drain.
    let second = tokio::time::timeout(Duration::from_secs(3), sender.send_request(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.status(), http::StatusCode::OK);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(scrape.collecting.available_permits(), 1);

    let first = tokio::time::timeout(Duration::from_secs(3), first.into_body().collect())
        .await
        .unwrap()
        .unwrap()
        .to_bytes();
    let second = tokio::time::timeout(Duration::from_secs(3), second.into_body().collect())
        .await
        .unwrap()
        .unwrap()
        .to_bytes();
    assert_eq!(first, second);
    assert!(core::str::from_utf8(&first).unwrap().contains("\ncollections 7\n"));
    assert_eq!(serving.calls().available_permits(), 2);
    drop(sender);
    tasks.abort_all();
    while let Some(ended) = tasks.join_next().await {
        if let Err(error) = ended {
            assert!(error.is_cancelled());
        }
    }
}

#[tokio::test]
async fn not_found_returns_before_acquiring_serving_permit() {
    let (scrape, calls, serving) = counted(1, None);
    let occupied = serving.calls().try_acquire().unwrap();
    let bytes = scrape.bytes(Route::Missing);
    tokio::pin!(bytes);
    let first = futures::poll!(bytes.as_mut());
    let Poll::Ready(result) = first else {
        panic!("404 response waited for a serving permit");
    };
    let bytes = result.unwrap();
    assert_eq!(bytes.as_ref(), b"Not found.");
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(serving.calls().available_permits(), 0);
    drop(occupied);
    assert_eq!(serving.calls().available_permits(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_scrapes_keep_capacity_until_collection_ends() {
    let started = Arc::new(Notify::new());
    let (release, held) = std::sync::mpsc::sync_channel::<()>(0);
    let (scrape, calls, serving) = counted(1, Some((Arc::clone(&started), Mutex::new(held))));
    let collecting = Arc::clone(&scrape.collecting);
    let mut work = tokio::spawn(async move { scrape.bytes(Route::Metrics).await });
    tokio::time::timeout(Duration::from_secs(3), started.notified()).await.unwrap();
    work.abort();
    let ended = tokio::time::timeout(Duration::from_secs(3), &mut work).await;
    let cancelled = matches!(&ended, Ok(Err(error)) if error.is_cancelled());
    let during = (serving.calls().available_permits(), collecting.available_permits());
    drop(release);
    if ended.is_err() {
        let _ended = tokio::time::timeout(Duration::from_secs(3), work).await.unwrap();
    }
    let returned = tokio::time::timeout(Duration::from_secs(3), serving.acquire()).await.unwrap();
    drop(returned);
    let returned =
        tokio::time::timeout(Duration::from_secs(3), collecting.acquire()).await.unwrap().unwrap();
    drop(returned);
    assert!(cancelled, "cancelling the request waited for its collection worker");
    assert_eq!(during, (0, 0), "cancellation returned a running worker's capacity");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}
