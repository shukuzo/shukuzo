use core::net::SocketAddr;
use core::time::Duration;
use std::collections::HashMap;

use bytes::Bytes;
use futures::FutureExt as _;
use http_body_util::BodyExt as _;
use parity_scale_codec::Encode as _;
use sc_service::config::PrometheusConfig;
use shukuzo_test_utils::directory::Scratch;
use shukuzo_test_utils::wait;
use substrate_prometheus_endpoint::Registry;
use substrate_prometheus_endpoint::prometheus::{Histogram, HistogramOpts, IntCounter};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

use crate::rpc::server::tests;

const PATHS: [&str; 6] =
    ["/metrics", "/metrics?ignored=yes", "/metrics/", "/", "/METRICS", "/metrics%2f"];

/// The HTTP version a request is made with.
struct EmptyMetricsTransport;

impl crate::boundary::BoundaryTransport for EmptyMetricsTransport {
    fn exchange(
        &self,
        _encoded_request: &[u8],
        _lane: crate::boundary::CallLane,
    ) -> Result<Vec<u8>, crate::boundary::BoundaryError> {
        Ok(Vec::<u8>::new().encode())
    }

    fn exchange_with_fd(
        &self,
        _encoded_request: &[u8],
        _lane: crate::boundary::CallLane,
    ) -> Result<(Vec<u8>, std::os::fd::OwnedFd), crate::boundary::BoundaryError> {
        Err(crate::boundary::BoundaryError::Unsupported)
    }

    fn open_flight(
        &self,
        _encoded_request: &[u8],
    ) -> Result<Box<dyn crate::boundary::PendingFlightHandle>, crate::boundary::BoundaryError> {
        Err(crate::boundary::BoundaryError::Unsupported)
    }

    fn notify_fatal(&self, _error: &crate::boundary::BoundaryError) {}
}

#[derive(Clone, Copy)]
enum Protocol {
    Http1,
    Http2,
}

async fn answer(
    address: &SocketAddr,
    method: http::Method,
    path: &str,
    protocol: Protocol,
) -> http::Response<Result<Bytes, hyper::Error>> {
    if matches!(protocol, Protocol::Http1) {
        return tests::http(*address, method, path, "localhost", Bytes::from_static(b"ignored"))
            .await
            .map(Ok);
    }
    answer_http2(address, method, path, None).await
}

async fn answer_http2(
    address: &SocketAddr,
    method: http::Method,
    path: &str,
    window: Option<u32>,
) -> http::Response<Result<Bytes, hyper::Error>> {
    let socket = TcpStream::connect(address).await.unwrap();
    let mut builder =
        hyper::client::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new());
    let _ = builder.initial_stream_window_size(window);
    let (mut sender, connection) =
        builder.handshake(hyper_util::rt::TokioIo::new(socket)).await.unwrap();
    let connection = tokio::spawn(connection);
    let request = http::Request::builder()
        .method(method)
        .version(http::Version::HTTP_2)
        .uri(format!("http://{address}{path}"))
        .body(http_body_util::Full::new(Bytes::from_static(b"ignored")))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = body.collect().await.map(http_body_util::Collected::to_bytes);
    drop(sender);
    connection.abort();
    match connection.await {
        Ok(result) => result.unwrap(),
        Err(error) => assert!(error.is_cancelled()),
    }
    http::Response::from_parts(parts, body)
}

fn same_headers(
    actual: &http::Response<Result<Bytes, hyper::Error>>,
    expected: &http::Response<Result<Bytes, hyper::Error>>,
    label: &str,
) {
    for header in [http::header::CONTENT_TYPE, http::header::CONTENT_LENGTH] {
        assert_eq!(
            actual.headers().get(&header),
            expected.headers().get(&header),
            "{label} {header}"
        );
    }
}

/// The SDK's exporter at `reference` and the node's at `address`, with the scratch directory
/// and the tasks serving them.
struct Endpoints {
    directory: Scratch,
    reference: SocketAddr,
    address: SocketAddr,
    tasks: JoinSet<()>,
}

async fn endpoints() -> Endpoints {
    endpoints_with_timeout(crate::sockets::FIRST_REQUEST).await
}

async fn endpoints_with_timeout(first_request: Duration) -> Endpoints {
    let registry = Registry::new_custom(
        Some(String::from("shukuzo")),
        Some(HashMap::from([(String::from("chain"), String::from("generated\n\"chain\\"))])),
    )
    .unwrap();
    let counter = IntCounter::new("requests", "Completed requests").unwrap();
    counter.inc_by(7);
    registry.register(Box::new(counter)).unwrap();
    let buckets: Vec<f64> = vec![0.5, 1.0, 2.0];
    let histogram =
        Histogram::with_opts(HistogramOpts::new("sizes", "Request sizes").buckets(buckets))
            .unwrap();
    histogram.observe(1.5);
    registry.register(Box::new(histogram)).unwrap();

    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let reference = reserved.local_addr().unwrap();
    drop(reserved);
    let mut endpoint =
        Box::pin(substrate_prometheus_endpoint::init_prometheus(reference, registry.clone()));
    assert!(endpoint.as_mut().now_or_never().is_none());
    let mut tasks = JoinSet::new();
    let _ = tasks.spawn(async move { endpoint.await.unwrap() });

    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    let document = shukuzo_test_support::generated::document(&[]);
    std::fs::write(&chain, &document).unwrap();
    let (run, mut config) = crate::tests::configured(
        &document,
        &[
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--listen-addr=/ip4/127.0.0.1/tcp/0",
            "--rpc-port=0",
            "--no-prometheus",
        ],
    );
    let port = SocketAddr::from(([127, 0, 0, 1], 0));
    config.prometheus_config = Some(PrometheusConfig { port, registry });
    let (serving, _) =
        crate::rpc::reserve(&config, &run, core::num::NonZero::<usize>::MIN).unwrap().release();
    let crate::rpc::ChildListeners { rpc: rpc_listeners, prometheus: listener, registry } =
        serving.into_child_listeners();
    let listener = listener.unwrap();
    let registry = registry.unwrap();
    let address = listener.local_addr().unwrap();
    let boundary = crate::boundary::BoundaryClient::new(std::sync::Arc::new(EmptyMetricsTransport));
    let _ = tasks.spawn(async move {
        crate::rpc::server::prometheus::serve_remote(
            listener,
            registry,
            boundary,
            first_request,
            std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        )
        .await
        .unwrap();
    });
    drop(rpc_listeners);
    Endpoints { directory, reference, address, tasks }
}

fn request(address: &SocketAddr) -> http::Request<http_body_util::Full<Bytes>> {
    let mut request = scrape();
    *request.uri_mut() = format!("http://{address}/metrics").parse().unwrap();
    *request.version_mut() = http::Version::HTTP_2;
    request
}

async fn stop(tasks: &mut JoinSet<()>) {
    tasks.abort_all();
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(result) = tasks.join_next().await {
            assert!(result.unwrap_err().is_cancelled());
        }
    })
    .await
    .unwrap();
}

async fn persistent(
    address: &SocketAddr,
    clients: &mut JoinSet<()>,
) -> hyper::client::conn::http1::SendRequest<http_body_util::Full<Bytes>> {
    let socket = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap();
    let (sender, connection) = tokio::time::timeout(
        Duration::from_secs(3),
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket)),
    )
    .await
    .unwrap()
    .unwrap();
    let _ = clients.spawn(async move {
        // reason: the connection ends with an error when the test aborts its clients.
        connection.await.unwrap_or(());
    });
    sender
}

fn scrape() -> http::Request<http_body_util::Full<Bytes>> {
    http::Request::builder()
        .uri("/metrics")
        .header(http::header::HOST, "localhost")
        .body(http_body_util::Full::new(Bytes::new()))
        .unwrap()
}

#[tokio::test]
async fn socket_capacity_is_held_until_close() {
    let Endpoints { directory: _directory, address, mut tasks, reference: _ } = endpoints().await;
    let mut clients = JoinSet::new();
    let mut held = Vec::new();
    // reason: the exporter admits 64 sockets, including scrapers between requests.
    for _ in 0..64_u8 {
        let mut sender = persistent(&address, &mut clients).await;
        let response = tokio::time::timeout(Duration::from_secs(3), sender.send_request(scrape()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::OK);
        let _ = tokio::time::timeout(Duration::from_secs(3), response.into_body().collect())
            .await
            .unwrap()
            .unwrap();
        held.push(sender);
    }
    let mut extra = persistent(&address, &mut clients).await;
    let refused = tokio::time::timeout(Duration::from_secs(3), extra.send_request(scrape())).await;
    drop(held);
    drop(extra);
    clients.abort_all();
    while let Some(joined) = clients.join_next().await {
        if let Err(error) = joined {
            assert!(error.is_cancelled());
        }
    }
    stop(&mut tasks).await;
    assert!(
        matches!(refused, Ok(Err(_))),
        "unlike the SDK's unbounded exporter, a full listener closes the next socket: {refused:?}"
    );
}

#[tokio::test]
async fn listener_drop_ends_its_connections() {
    let Endpoints { directory: _directory, address, mut tasks, reference: _ } = endpoints().await;
    let mut clients = JoinSet::new();
    let mut sender = persistent(&address, &mut clients).await;
    let response = tokio::time::timeout(Duration::from_secs(3), sender.send_request(scrape()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    let _ = tokio::time::timeout(Duration::from_secs(3), response.into_body().collect())
        .await
        .unwrap()
        .unwrap();
    stop(&mut tasks).await;
    let ended = tokio::time::timeout(Duration::from_secs(3), sender.send_request(scrape())).await;
    drop(sender);
    clients.abort_all();
    while let Some(joined) = clients.join_next().await {
        if let Err(error) = joined {
            assert!(error.is_cancelled());
        }
    }
    assert!(
        matches!(ended, Ok(Err(_))),
        "dropping the exporter left a connection answering requests: {ended:?}"
    );
}

#[tokio::test]
async fn listener_drop_ends_its_http2_connections() {
    let Endpoints { directory: _directory, address, mut tasks, reference: _ } = endpoints().await;
    let socket = TcpStream::connect(address).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(socket),
    )
    .await
    .unwrap();
    let mut clients = JoinSet::new();
    let _ = clients.spawn(async move {
        // reason: the connection ends with an error when the test aborts its clients.
        connection.await.unwrap_or(());
    });
    let response =
        tokio::time::timeout(Duration::from_secs(3), sender.send_request(request(&address)))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    let _ = tokio::time::timeout(Duration::from_secs(3), response.into_body().collect())
        .await
        .unwrap()
        .unwrap();
    stop(&mut tasks).await;
    let ended =
        tokio::time::timeout(Duration::from_secs(3), sender.send_request(request(&address))).await;
    drop(sender);
    clients.abort_all();
    while let Some(joined) = clients.join_next().await {
        if let Err(error) = joined {
            assert!(error.is_cancelled());
        }
    }
    assert!(matches!(ended, Ok(Err(_))), "an HTTP/2 connection outlived its listener: {ended:?}");
}

#[tokio::test]
async fn http2_flow_control_keeps_the_output_deadline() {
    let Endpoints { directory: _directory, address, mut tasks, reference: _ } = endpoints().await;
    let socket = TcpStream::connect(address).await.unwrap();
    let mut builder =
        hyper::client::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new());
    let _ = builder.initial_stream_window_size(0);
    let (mut sender, connection) =
        builder.handshake(hyper_util::rt::TokioIo::new(socket)).await.unwrap();
    let mut clients = JoinSet::new();
    let _ = clients.spawn(async move {
        // reason: the connection ends with an error when the test aborts its clients.
        connection.await.unwrap_or(());
    });
    let response =
        tokio::time::timeout(Duration::from_secs(3), sender.send_request(request(&address)))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    assert!(
        response.headers()[http::header::CONTENT_LENGTH]
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap()
            > 0
    );

    // reason: the HTTP/2 client keeps processing control frames but grants no DATA capacity.
    tokio::time::pause();
    tokio::time::advance(crate::sockets::KEEPALIVE_TIMEOUT + Duration::from_millis(1)).await;
    tokio::time::resume();
    let ended = tokio::time::timeout(Duration::from_secs(3), response.into_body().collect()).await;
    let next =
        tokio::time::timeout(Duration::from_secs(3), sender.send_request(request(&address))).await;
    drop(sender);
    clients.abort_all();
    while let Some(joined) = clients.join_next().await {
        if let Err(error) = joined {
            assert!(error.is_cancelled());
        }
    }
    let scraped = answer(&address, http::Method::GET, "/metrics", Protocol::Http1).await;
    stop(&mut tasks).await;
    assert!(
        matches!(ended, Ok(Err(_))),
        "unlike the SDK exporter, a flow-controlled response must end at its output deadline: {ended:?}"
    );
    assert!(matches!(next, Ok(Err(_))), "an expired output kept its socket's place: {next:?}");
    assert_eq!(scraped.status(), http::StatusCode::OK);
    assert!(scraped.body().as_ref().unwrap().starts_with(b"# HELP shukuzo_requests"));
}

#[tokio::test]
async fn small_http2_window_preserves_every_response_byte() {
    let Endpoints { directory: _directory, reference, address, mut tasks } = endpoints().await;
    let expected = tokio::time::timeout(
        Duration::from_secs(3),
        answer(&reference, http::Method::GET, "/metrics", Protocol::Http2),
    )
    .await
    .unwrap();
    let actual = tokio::time::timeout(
        Duration::from_secs(3),
        answer_http2(&address, http::Method::GET, "/metrics", Some(8)),
    )
    .await
    .unwrap();
    stop(&mut tasks).await;
    assert_eq!(actual.status(), expected.status());
    for header in [http::header::CONTENT_TYPE, http::header::CONTENT_LENGTH] {
        assert_eq!(actual.headers().get(&header), expected.headers().get(&header));
    }
    assert_eq!(actual.body().as_ref().unwrap(), expected.body().as_ref().unwrap());
}

#[tokio::test]
async fn incomplete_input_and_idle_keep_alive_expire() {
    // reason: unlike the SDK exporter, incomplete input and idle HTTP/1 keep-alive cannot hold
    // a socket indefinitely.
    let Endpoints { directory: _directory, address, mut tasks, reference: _ } =
        endpoints_with_timeout(Duration::from_millis(500)).await;
    let mut quiet = TcpStream::connect(address).await.unwrap();
    let mut partial = TcpStream::connect(address).await.unwrap();
    partial.write_all(b"GET /metrics HTTP/1.1\r\nHost:").await.unwrap();
    let mut clients = JoinSet::new();
    let mut sender = persistent(&address, &mut clients).await;
    for _ in 0..2_u8 {
        let response = tokio::time::timeout(Duration::from_secs(3), sender.send_request(scrape()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::OK);
        let bytes = tokio::time::timeout(Duration::from_secs(3), response.into_body().collect())
            .await
            .unwrap()
            .unwrap()
            .to_bytes();
        assert!(bytes.starts_with(b"# HELP shukuzo_requests"));
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        let _ = quiet.read_to_end(&mut Vec::new()).await.unwrap();
        let _ = partial.read_to_end(&mut Vec::new()).await.unwrap();
        clients.join_next().await.unwrap().unwrap();
    })
    .await
    .expect("an incomplete or idle Prometheus socket held its place");
    drop(sender);
    let response = answer(&address, http::Method::GET, "/metrics", Protocol::Http1).await;
    assert_eq!(response.status(), http::StatusCode::OK);
    assert!(response.body().as_ref().unwrap().starts_with(b"# HELP shukuzo_requests"));
    stop(&mut tasks).await;
}

#[tokio::test]
async fn answers_as_the_sdk_endpoint() {
    let Endpoints { directory: _directory, reference, address, mut tasks } = endpoints().await;
    for (protocol, http2) in [(Protocol::Http1, "false"), (Protocol::Http2, "true")] {
        for method in
            ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "REPORT"]
        {
            // reason: the SDK sends DATA for HTTP/2 HEAD, whose protocol error is covered
            // separately.
            if matches!(protocol, Protocol::Http2) && method == "HEAD" {
                continue;
            }
            for path in PATHS {
                let method = http::Method::from_bytes(method.as_bytes()).unwrap();
                let expected = tokio::time::timeout(
                    Duration::from_secs(3),
                    answer(&reference, method.clone(), path, protocol),
                )
                .await
                .unwrap();
                let actual = tokio::time::timeout(
                    Duration::from_secs(3),
                    answer(&address, method.clone(), path, protocol),
                )
                .await
                .unwrap();
                assert_eq!(actual.status(), expected.status(), "{method} {path}");
                same_headers(&actual, &expected, &format!("{method} {path}"));
                let expected = match expected.body() {
                    Ok(body) => body,
                    Err(error) => panic!("SDK {method} {path} http2={http2}: {error:?}"),
                };
                let actual = match actual.body() {
                    Ok(body) => body,
                    Err(error) => panic!("mounted {method} {path} http2={http2}: {error:?}"),
                };
                assert_eq!(actual, expected, "{method} {path}");
            }
        }
    }
    stop(&mut tasks).await;
}

#[tokio::test]
async fn http2_head_completes_without_the_sdk_protocol_error() {
    let Endpoints { directory: _directory, reference, address, mut tasks } = endpoints().await;
    let mut answers = Vec::new();
    for path in PATHS {
        let expected = wait::completed(
            "the SDK answers HTTP/2 HEAD",
            answer(&reference, http::Method::HEAD, path, Protocol::Http2),
        )
        .await;
        let actual = wait::completed(
            "the node answers HTTP/2 HEAD",
            answer(&address, http::Method::HEAD, path, Protocol::Http2),
        )
        .await;
        answers.push((path, actual, expected));
    }
    stop(&mut tasks).await;
    for (path, actual, expected) in answers {
        assert_eq!(actual.status(), expected.status(), "HEAD {path}");
        same_headers(&actual, &expected, &format!("HEAD {path}"));
        assert!(
            matches!(actual.body(), Ok(body) if body.is_empty()),
            "HEAD {path} must complete without DATA instead of the SDK's HTTP/2 reset: {:?}",
            actual.body()
        );
    }
}

struct MockMetricsTransport {
    payload: Vec<u8>,
}

impl crate::boundary::BoundaryTransport for MockMetricsTransport {
    fn exchange(
        &self,
        _encoded_request: &[u8],
        lane: crate::boundary::CallLane,
    ) -> Result<Vec<u8>, crate::boundary::BoundaryError> {
        assert_eq!(lane, crate::boundary::CallLane::Fast);
        Ok(parity_scale_codec::Encode::encode(&self.payload))
    }

    fn exchange_with_fd(
        &self,
        _encoded_request: &[u8],
        _lane: crate::boundary::CallLane,
    ) -> Result<(Vec<u8>, std::os::fd::OwnedFd), crate::boundary::BoundaryError> {
        Err(crate::boundary::BoundaryError::Unsupported)
    }

    fn open_flight(
        &self,
        _encoded_request: &[u8],
    ) -> Result<Box<dyn crate::boundary::PendingFlightHandle>, crate::boundary::BoundaryError> {
        Err(crate::boundary::BoundaryError::Unsupported)
    }

    fn notify_fatal(&self, _error: &crate::boundary::BoundaryError) {}
}

#[tokio::test]
async fn serve_remote_merges_node_metrics_with_local_registry() {
    let local_registry = Registry::new();
    let local_counter = IntCounter::new("serving_rpc_calls", "Local serving counter").unwrap();
    local_counter.inc_by(11);
    local_registry.register(Box::new(local_counter)).unwrap();
    let duplicate = IntCounter::new("node_blocks_imported", "Duplicate family").unwrap();
    duplicate.inc_by(999);
    local_registry.register(Box::new(duplicate)).unwrap();

    let node_text = b"# HELP node_blocks_imported Blocks imported\n# TYPE node_blocks_imported counter\nnode_blocks_imported 42\n";
    let boundary =
        crate::boundary::BoundaryClient::new(std::sync::Arc::new(MockMetricsTransport {
            payload: node_text.to_vec(),
        }));

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let mut tasks = JoinSet::new();
    let _ = tasks.spawn(async move {
        crate::rpc::server::prometheus::serve_remote(
            listener,
            local_registry,
            boundary,
            crate::sockets::FIRST_REQUEST,
            std::sync::Arc::new(tokio::sync::Semaphore::new(2)),
        )
        .await
        .unwrap();
    });

    let response = answer(&address, http::Method::GET, "/metrics", Protocol::Http1).await;
    assert_eq!(response.status(), http::StatusCode::OK);
    let body = core::str::from_utf8(response.body().as_ref().unwrap()).unwrap();
    assert!(
        body.contains("node_blocks_imported 42"),
        "missing node metric in merged output: {body}"
    );
    assert!(body.contains("serving_rpc_calls 11"), "missing local metric in merged output: {body}");
    assert_eq!(
        body.matches("# HELP node_blocks_imported ").count(),
        1,
        "duplicate # HELP header emitted for shared metric family: {body}"
    );
    assert_eq!(
        body.matches("# TYPE node_blocks_imported ").count(),
        1,
        "duplicate # TYPE header emitted for shared metric family: {body}"
    );
    assert!(
        !body.contains("node_blocks_imported 999"),
        "duplicate local sample leaked into merged output: {body}"
    );

    let head = answer(&address, http::Method::HEAD, "/metrics", Protocol::Http1).await;
    assert_eq!(head.status(), http::StatusCode::OK);
    assert!(head.body().as_ref().unwrap().is_empty());
    assert_eq!(
        head.headers().get(http::header::CONTENT_LENGTH).unwrap().to_str().unwrap(),
        body.len().to_string()
    );
    stop(&mut tasks).await;
}
