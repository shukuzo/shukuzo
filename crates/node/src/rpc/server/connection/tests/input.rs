use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::borrow::Cow;
use std::sync::Arc;

use jsonrpsee::core::server::{ConnectionId, MethodResponse, Methods, ResponsePayload};
use jsonrpsee::types::error::ErrorCode;
use jsonrpsee::types::{ErrorObject, Id};
use jsonrpsee::{PendingSubscriptionSink, RpcModule};
use serde_json::{Value, json};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_test_utils::allocations::Peak;
use shukuzo_test_utils::wait;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

use crate::rpc::server::call::{Inline, Shape, Subscriptions};
use crate::rpc::server::connection::Connection;
use crate::rpc::server::input::Receipt;
use crate::rpc::server::{Endpoint, Shared};
use crate::sockets::Sockets;

const LISTENERS: usize = 2;
const SOCKETS: usize = 2;
const CONNECTIONS: usize = LISTENERS * SOCKETS;
const REQUESTS: usize = CONNECTIONS + LISTENERS;
const INPUT_BYTES: usize = 12 << 20;
const MAX_BODY: usize = 2 << 20;
// A deferred WebSocket call's existing per-connection bound includes its future as well as
// its body. Leave that bookkeeping room while filling every socket with parameter bytes.
const BODY_BYTES: usize = MAX_BODY - 8192;
const LARGE_ID_BYTES: usize = 14 << 20;
const TEST_ID_BYTES: usize = 256 << 10;
const MAX_BODY_BYTES: usize = 15 << 20;
const LARGE_ROOT_BYTES: usize = 96 << 20;

/// How a client reaches the server.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Transport {
    Http,
    WebSocket,
}

/// Whether a subscription ID is sent with a JSON escape.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Escaping {
    Plain,
    Escaped,
}

/// Whether the input root has room left for the sockets.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Occupancy {
    Full,
    Free,
}

#[tokio::test]
async fn half_closed_complete_request_waits_for_input_credit() {
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    let held = root.charge(INPUT_BYTES).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    let mut module = RpcModule::new(());
    let _ = module.register_method("system_name", |_, _, _| "Shukuzo").unwrap();
    connection.methods = Arc::new(Methods::from(module));
    let body = br#"{"jsonrpc":"2.0","id":1,"method":"system_name"}"#;
    let mut request = format!(
        "POST / HTTP/1.0\r\nhost: localhost\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
        body.len()
    ).into_bytes();
    request.extend_from_slice(body);
    client.write_all(&request).await.unwrap();
    client.shutdown().await.unwrap();
    // Observe the peer's write EOF before starting the server, so the test cannot pass
    // merely because byte credit was returned before the close notification arrived.
    wait::completed("the peer has half-closed its request stream", async {
        loop {
            if connection
                .stream
                .ready(tokio::io::Interest::READABLE)
                .await
                .unwrap()
                .is_read_closed()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(wait::completed("a half-closed request survives input pressure", async {
            while root.waiting() == 0 && !served.is_finished() {
                tokio::task::yield_now().await;
            }
            assert!(!served.is_finished(), "write EOF discarded the complete unread request");
            assert_eq!(root.remaining(), 0);
            drop(held);
            let mut received = Vec::new();
            assert_eq!(
                crate::rpc::server::connection::tests::answer(&mut client, &mut received).await,
                json!({"jsonrpc":"2.0", "id":1_u64, "result":"Shukuzo"})
            );
            assert_eq!(received, b"");
            assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
            served.await.unwrap();
            assert_eq!(root.remaining(), INPUT_BYTES);
            assert_eq!(root.waiting(), 0);
        }))
        .await;
}

#[tokio::test]
async fn subscription_input_credit_covers_both_sdk_id_copies() {
    subscription_id_credit(Escaping::Plain).await;
}

#[tokio::test]
async fn escaped_subscription_input_credit_covers_decoder_and_sdk_copies() {
    subscription_id_credit(Escaping::Escaped).await;
}

#[tokio::test]
async fn point_refusals_borrow_escaped_request_ids() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _client_guard = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _owner) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    let point = crate::rpc::server::call::tests::point_entry(|_, _| {
        Err(crate::rpc::RpcError::Refuse(Box::new(ErrorObject::from(ErrorCode::InvalidParams))))
    });
    Arc::get_mut(&mut connection.shared).unwrap().entries = Arc::new(vec![("point", point)]);
    let calls = connection.calls(ConnectionId(0), None, None);
    let mut id = "x".repeat(TEST_ID_BYTES - 1);
    id.push('a');
    let expected = MethodResponse::response(
        Id::Str(Cow::Borrowed(&id)),
        ResponsePayload::<()>::error(ErrorObject::from(ErrorCode::InvalidParams)),
        1 << 20,
    )
    .into_result()
    .into_bytes();
    let mut plain = Vec::from(br#"{"jsonrpc":"2.0","id":""#);
    plain.extend_from_slice(id.as_bytes());
    plain.extend_from_slice(br#"","method":"point","params":[]}"#);
    let mut escaped = Vec::from(br#"{"jsonrpc":"2.0","id":""#);
    escaped.extend_from_slice(&id.as_bytes()[..TEST_ID_BYTES - 1]);
    escaped.extend_from_slice(br#"\u0061","method":"point","params":[]}"#);
    let mut allocations = Vec::new();
    for body in [&plain, &escaped] {
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let Inline::Answered(Some(answer)) = calls.inline(Shape::Single, body, None) else {
            panic!("the point refusal answers inline");
        };
        let used = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert_eq!(answer.into_bytes().as_ref(), expected.as_slice());
        allocations.push(used);
    }
    // Escaping adds exactly one decoded field allocation. Refusal serialization borrows it,
    // just as it borrows the unescaped ID; a deep clone adds another ID-sized allocation.
    assert_eq!(allocations[1].allocations, allocations[0].allocations + 1);
    assert_eq!(
        allocations[1].bytes,
        allocations[0].bytes + u64::try_from(TEST_ID_BYTES + 5).unwrap()
    );
}

/// A module whose subscription records the credit bytes the SDK received and retains its
/// pending sink, so that its ID and the SDK response future's ID coexist even when the
/// subscription task has not been scheduled.
#[expect(clippy::disallowed_types, reason = "the callback stores the count the test reads")]
fn retaining_module(
    captured: Arc<parking_lot::Mutex<Option<PendingSubscriptionSink>>>,
    charged: Arc<AtomicUsize>,
) -> RpcModule<()> {
    let mut module = RpcModule::new(());
    let _ = module
        .register_subscription_raw(
            "chain_subscribeNewHeads",
            "chain_newHead",
            "chain_unsubscribeNewHeads",
            move |_, sink, _, extensions| {
                // reason: the count is a statistic; no other memory is published through it.
                charged.store(extensions.get::<Arc<Receipt>>().unwrap().bytes(), Ordering::Relaxed);
                *captured.lock() = Some(sink);
            },
        )
        .unwrap();
    module
}

async fn subscription_id_credit(escaping: Escaping) {
    let escaped = escaping == Escaping::Escaped;
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    let pending = Arc::new(parking_lot::Mutex::new(None));
    #[expect(clippy::disallowed_types, reason = "the callback stores the count the test reads")]
    let retained = Arc::new(AtomicUsize::new(0));
    let module = retaining_module(Arc::clone(&pending), Arc::clone(&retained));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _client_guard = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _owner) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    connection.methods = Arc::new(Methods::from(module));
    let calls = connection.calls(
        ConnectionId(0),
        Some(Subscriptions::new(
            1,
            Arc::clone(&connection.shared.ids),
            connection.endpoint.max_response,
            Arc::clone(&connection.shared.budget.root),
        )),
        None,
    );
    let mut body = Vec::from(br#"{"jsonrpc":"2.0","id":""#);
    body.resize(body.len() + TEST_ID_BYTES - 1, b'x');
    body.extend_from_slice(if escaped { br"\u0061" } else { b"a" });
    body.extend_from_slice(br#"","method":"chain_subscribeNewHeads","params":[]}"#);
    let workspace = crate::rpc::server::input::websocket_workspace(body.len());
    let mut credit = crate::rpc::server::tests::receipt(&root, workspace).await;
    let charged_peak = credit.bytes();
    let measured = shukuzo_test_utils::allocations::peak(TEST_ID_BYTES);
    let mut answering = Box::pin(calls.answer(Shape::Single, &body, None, Some(&mut credit)));
    assert!(futures::poll!(answering.as_mut()).is_pending());
    assert!(pending.lock().is_some(), "the SDK subscription callback ran");
    // reason: the count is a statistic; no other memory is published through it.
    let retained = retained.load(Ordering::Relaxed);
    let peak = measured.bytes();
    let live = usize::try_from(measured.live()).unwrap();
    drop(measured);
    drop(answering);
    assert_eq!(
        credit.bytes(),
        retained,
        "temporary decoding credit is returned before the response waits"
    );
    drop(credit);
    drop(calls);
    assert_eq!(
        root.remaining(),
        INPUT_BYTES - retained - crate::rpc::answer::tests::account_metadata(),
        "the pending SDK sink still owns its ID credit after caller cancellation"
    );
    let ended = pending.lock().take();
    drop(ended);
    wait::completed("the SDK response returns its final ID receipt", async {
        while root.remaining() != INPUT_BYTES {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        peak <= charged_peak,
        "escaped={escaped}: SDK ID allocation peak {peak} exceeds input credit peak {charged_peak}"
    );
    assert!(
        live <= retained,
        "escaped={escaped}: retained SDK IDs use {live} bytes against {retained} charged bytes"
    );
}

#[tokio::test]
async fn large_subscription_ids_wait_for_four_buffer_credit_before_serving() {
    let maximum = MAX_BODY_BYTES + crate::rpc::server::framing::HEAD_BYTES;
    let allowance = crate::rpc::server::input::websocket_completion(maximum);
    assert_eq!(allowance, 65_454_080);
    let root = Arc::new(Budget::try_new(LARGE_ROOT_BYTES).unwrap());
    // HTTP's allowance is available for the upgrade; WebSocket's larger claim must wait.
    let occupied =
        root.charge(LARGE_ROOT_BYTES - crate::rpc::server::input::completion(maximum)).unwrap();
    let pending = Arc::new(parking_lot::Mutex::new(None));
    #[expect(clippy::disallowed_types, reason = "the callback stores the count the test reads")]
    let retained = Arc::new(AtomicUsize::new(0));
    let module = retaining_module(Arc::clone(&pending), Arc::clone(&retained));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    let endpoint = Arc::get_mut(&mut connection.endpoint).unwrap();
    endpoint.max_body = MAX_BODY_BYTES;
    endpoint.max_response = MAX_BODY_BYTES;
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    connection.methods = Arc::new(Methods::from(module));
    let sockets = connection.shared.sockets.permits();
    let serving = Arc::clone(&connection.shared.pool);
    let busy = Arc::clone(serving.calls()).acquire_many_owned(4).await.unwrap();
    let mut body = Vec::from(br#"{"jsonrpc":"2.0","id":""#);
    body.resize(body.len() + LARGE_ID_BYTES - 1, b'x');
    body.extend_from_slice(br#"\u0061","method":"chain_subscribeNewHeads","params":[]}"#);
    let mut packet = Vec::from(b"GET / HTTP/1.1\r\nhost: localhost\r\nconnection: upgrade\r\nupgrade: websocket\r\nsec-websocket-version: 13\r\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n");
    packet.extend_from_slice(&[0x81, 0xFF]);
    packet.extend_from_slice(&u64::try_from(body.len()).unwrap().to_be_bytes());
    packet.extend_from_slice(&[0; 4]);
    packet.extend_from_slice(&body);
    drop(body);
    let packet = Arc::new(packet);
    let outgoing = Arc::clone(&packet);
    let (reader, mut writer) = client.into_split();
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    let sending = local.spawn_local(async move {
        writer.write_all(&outgoing).await.unwrap();
        writer
    });
    let measured = shukuzo_test_utils::allocations::peak(LARGE_ID_BYTES);
    local
        .run_until(wait::completed(
            "four-buffer subscription input retains its allocation owners",
            async {
                waits_for_credit_and_serving(&root, &sockets, &retained, &measured, occupied, busy)
                    .await;
                let charged = peak_within_credit(&retained, measured, allowance);
                cancelled_transport_keeps_receipt(
                    sending, reader, served, &sockets, &pending, &root, charged,
                )
                .await;
                assert_eq!(serving.calls().available_permits(), 4);
            },
        ))
        .await;
    drop(packet);
}

/// The first two phases of the large subscription ID: the input waits for four-buffer credit,
/// then for a place in the serving pool.
#[expect(clippy::disallowed_types, reason = "the callback stores the count this loop polls")]
async fn waits_for_credit_and_serving(
    root: &Budget,
    sockets: &Semaphore,
    retained: &AtomicUsize,
    measured: &Peak,
    occupied: Charge,
    busy: OwnedSemaphorePermit,
) {
    // reason: the count is a statistic; no other memory is published through it.
    while root.waiting() == 0
        && sockets.available_permits() == 0
        && retained.load(Ordering::Relaxed) == 0
    {
        tokio::task::yield_now().await;
    }
    assert_eq!(sockets.available_permits(), 0, "the upgraded receiver ended before byte admission");
    assert_eq!(root.waiting(), 1, "WebSocket input must wait before serving admission");
    assert_eq!(retained.load(Ordering::Relaxed), 0);
    assert_eq!(measured.bytes(), 0, "large input allocated before four-buffer credit was granted");
    drop(occupied);
    while measured.bytes() < 2 * LARGE_ID_BYTES && sockets.available_permits() == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(sockets.available_permits(), 0);
    assert_eq!(root.waiting(), 0);
    assert_eq!(retained.load(Ordering::Relaxed), 0, "the occupied serving pool prevents SDK work");
    drop(busy);
    // reason: the count is a statistic; no other memory is published through it.
    while retained.load(Ordering::Relaxed) == 0 && sockets.available_permits() == 0 {
        tokio::task::yield_now().await;
    }
}

/// Checks the retained bytes and the allocation peak of the large subscription ID against the
/// credit; returns the retained bytes.
#[expect(clippy::disallowed_types, reason = "the callback stores the count this function reads")]
fn peak_within_credit(retained: &AtomicUsize, measured: Peak, allowance: usize) -> usize {
    // reason: the count is a statistic; no other memory is published through it.
    let retained = retained.load(Ordering::Relaxed);
    assert_eq!(retained, 2 * LARGE_ID_BYTES + 2 + crate::rpc::server::input::OWNED_BYTES);
    let peak = measured.bytes();
    assert!(
        peak >= 4 * LARGE_ID_BYTES,
        "the receive buffer, decoded ID and both SDK copies must coexist: {peak}"
    );
    assert!(
        peak <= allowance,
        "input allocation peak {peak} exceeds completion credit {allowance}"
    );
    drop(measured);
    retained
}

/// The transport ends; the pending SDK sink still owns the ID's receipt until it is dropped.
async fn cancelled_transport_keeps_receipt<T>(
    sending: JoinHandle<OwnedWriteHalf>,
    reader: OwnedReadHalf,
    served: JoinHandle<T>,
    sockets: &Semaphore,
    pending: &parking_lot::Mutex<Option<PendingSubscriptionSink>>,
    root: &Budget,
    retained: usize,
) {
    let sender = sending.await.unwrap();
    drop((sender, reader));
    let _ = served.await.unwrap();
    while sockets.available_permits() != 1 {
        tokio::task::yield_now().await;
    }
    assert!(pending.lock().is_some());
    assert_eq!(
        root.remaining(),
        LARGE_ROOT_BYTES - retained - crate::rpc::answer::tests::account_metadata(),
        "cancelled transport cannot refund the SDK worker's ID receipt"
    );
    let ended = pending.lock().take();
    drop(ended);
    while root.remaining() != LARGE_ROOT_BYTES {
        tokio::task::yield_now().await;
    }
    assert_eq!(root.waiting(), 0);
}

/// A maximum-sized input, prepared before counting transport allocations. The WebSocket's
/// upgrade and its first frame share a write, exercising the HTTP-to-WebSocket handoff too.
fn request(id: usize, transport: Transport) -> (Vec<u8>, usize) {
    sized_request(id, transport, BODY_BYTES)
}

fn sized_request(id: usize, transport: Transport, body_bytes: usize) -> (Vec<u8>, usize) {
    let prefix = format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"held","params":[""#);
    let value_bytes = body_bytes - prefix.len() - 3;
    let mut body = prefix.into_bytes();
    body.resize(body_bytes - 3, b'x');
    body.extend_from_slice(b"\"]}");
    assert_eq!(body.len(), body_bytes);
    let mut request = if transport == Transport::WebSocket {
        Vec::from(
            b"GET / HTTP/1.1\r\nhost: localhost\r\nconnection: upgrade\r\n\
              upgrade: websocket\r\nsec-websocket-version: 13\r\n\
              sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        )
    } else {
        format!(
            "POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\n\
             content-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes()
    };
    if transport == Transport::WebSocket {
        let split = body.len() / 2;
        for (opcode, fragment) in [(0x01, &body[..split]), (0x80, &body[split..])] {
            if let Ok(short) = u16::try_from(fragment.len()) {
                request.extend_from_slice(&[opcode, 0xFE]);
                request.extend_from_slice(&short.to_be_bytes());
            } else {
                request.extend_from_slice(&[opcode, 0xFF]);
                request.extend_from_slice(&u64::try_from(fragment.len()).unwrap().to_be_bytes());
            }
            request.extend_from_slice(&[0; 4]);
            request.extend_from_slice(fragment);
        }
    } else {
        request.extend_from_slice(&body);
    }
    (request, value_bytes)
}

async fn upgrade(stream: &mut TcpStream) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.unwrap());
        assert!(head.len() <= 4096, "the upgrade response did not end");
    }
    assert!(head.starts_with(b"HTTP/1.1 101 "), "{head:?}");
}

async fn websocket_answer(stream: &mut TcpStream) -> Value {
    upgrade(stream).await;
    websocket_value(stream).await
}

async fn websocket_payload(stream: &mut TcpStream) -> Vec<u8> {
    loop {
        let opcode = stream.read_u8().await.unwrap();
        assert_eq!(opcode & 0x80, 0x80, "a final response frame");
        let length = stream.read_u8().await.unwrap();
        assert!(length <= 125, "a small unmasked response frame: {length}");
        let mut payload = vec![0; usize::from(length)];
        let _ = stream.read_exact(&mut payload).await.unwrap();
        match opcode & 0xF {
            1 => return payload,
            9 => {
                let mut pong = vec![0x8A, length | 0x80, 0, 0, 0, 0];
                pong.extend_from_slice(&payload);
                stream.write_all(&pong).await.unwrap();
            }
            other => panic!("unexpected WebSocket frame {other}: {payload:?}"),
        }
    }
}

pub(crate) async fn websocket_value(stream: &mut TcpStream) -> Value {
    let payload = websocket_payload(stream).await;
    let text = core::str::from_utf8(&payload).unwrap();
    serde_json::from_str(text).unwrap()
}

/// A module whose async method `held` counts its entries and answers once a permit is released.
#[expect(clippy::disallowed_types, reason = "the call counts its entries for the polling test")]
fn held_module(counted: Arc<AtomicUsize>, released: Arc<Semaphore>) -> RpcModule<()> {
    let mut module = RpcModule::new(());
    let _ = module
        .register_async_method("held", move |params, _, _| {
            let counted = Arc::clone(&counted);
            let released = Arc::clone(&released);
            async move {
                // reason: the count is a statistic; no other memory is published through it.
                let _ = counted.fetch_add(1, Ordering::Relaxed);
                released.acquire().await.unwrap().forget();
                params.one::<&str>().unwrap().len()
            }
        })
        .unwrap();
    module
}

/// Reads exactly the HTTP answer, leaving the following 101 and frames for their parser, and
/// returns its body.
async fn http_answer_body(client: &mut TcpStream) -> Vec<u8> {
    let mut answer = Vec::new();
    while !answer.ends_with(b"\r\n\r\n") {
        answer.push(client.read_u8().await.unwrap());
    }
    let mut headers = [httparse::EMPTY_HEADER; 16];
    let mut response = httparse::Response::new(&mut headers);
    assert!(response.parse(&answer).unwrap().is_complete());
    assert_eq!(response.code, Some(200));
    let length = response
        .headers
        .iter()
        .find(|header| header.name.eq_ignore_ascii_case("content-length"))
        .unwrap();
    let length = core::str::from_utf8(length.value).unwrap().parse::<usize>().unwrap();
    let mut body = vec![0; length];
    let _ = client.read_exact(&mut body).await.unwrap();
    body
}

#[tokio::test]
async fn websocket_accepts_the_last_body_byte_and_refuses_the_next() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    Arc::get_mut(&mut connection.endpoint).unwrap().max_body = MAX_BODY_BYTES;
    let mut module = RpcModule::new(());
    let _ = module.register_method("held", |_, _, _| "ok").unwrap();
    connection.methods = Arc::new(Methods::from(module));
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(wait::completed("WebSocket request size boundary", async {
            let (packet, _) = sized_request(1, Transport::WebSocket, MAX_BODY_BYTES);
            client.write_all(&packet).await.unwrap();
            assert_eq!(websocket_answer(&mut client).await["result"], "ok");
            let length = u64::try_from(MAX_BODY_BYTES + 1).unwrap();
            client.write_all(&[0x81, 0xFF]).await.unwrap();
            client.write_all(&length.to_be_bytes()).await.unwrap();
            client.write_all(&[0; 4]).await.unwrap();
            let refused = websocket_value(&mut client).await;
            assert_eq!(
                refused["error"]["code"],
                jsonrpsee::types::error::reject_too_big_request(
                    u32::try_from(MAX_BODY_BYTES).unwrap()
                )
                .code()
            );
            drop(client);
            served.await.unwrap();
        }))
        .await;
}

#[tokio::test]
async fn queued_upgrade_preserves_large_websocket_messages_after_the_pending_answer() {
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    #[expect(clippy::disallowed_types, reason = "the call counts its entries for the polling test")]
    let entered = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Semaphore::new(0));
    let counted = Arc::clone(&entered);
    let released = Arc::clone(&release);
    connection.methods = Arc::new(Methods::from(held_module(counted, released)));
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    Arc::get_mut(&mut connection.endpoint).unwrap().message_buffer = 2;
    let (first, first_value) = sized_request(1, Transport::Http, 128);
    let (mut pipeline, second_value) = sized_request(2, Transport::WebSocket, 64 << 10);
    let (third, third_value) = sized_request(3, Transport::WebSocket, 64 << 10);
    let head = third.array_windows::<4>().position(|bytes| bytes == b"\r\n\r\n").unwrap() + 4;
    pipeline.extend_from_slice(&third[head..]);
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(wait::completed("a queued upgrade preserves both framed messages", async {
            client.write_all(&first).await.unwrap();
            // reason: the count is a statistic; no other memory is published through it.
            while entered.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
            let measured =
                shukuzo_test_utils::allocations::peak(crate::rpc::server::input::READ_BYTES);
            client.write_all(&pipeline).await.unwrap();
            while measured.bytes() < crate::rpc::server::input::READ_BYTES {
                tokio::task::yield_now().await;
            }
            release.add_permits(1);
            let body = http_answer_body(&mut client).await;
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"jsonrpc":"2.0", "id":1_u64, "result":first_value})
            );
            upgrade(&mut client).await;
            // reason: the count is a statistic; no other memory is published through it.
            while entered.load(Ordering::Relaxed) != 3 {
                tokio::task::yield_now().await;
            }
            release.add_permits(2);
            let mut answers =
                vec![websocket_value(&mut client).await, websocket_value(&mut client).await];
            answers.sort_unstable_by_key(|reply| reply["id"].as_u64().unwrap());
            assert_eq!(
                answers,
                vec![
                    json!({"jsonrpc":"2.0", "id":2_u64, "result":second_value}),
                    json!({"jsonrpc":"2.0", "id":3_u64, "result":third_value})
                ]
            );
            drop(client);
            served.await.unwrap();
            while root.remaining() != INPUT_BYTES {
                tokio::task::yield_now().await;
            }
        }))
        .await;
}

/// What has arrived of an upgrade request's body belongs to the request, whole or not: the first
/// frame is the one the client sends after the handshake's answer.
#[tokio::test]
async fn a_websocket_starts_after_the_body_of_its_upgrade_request() {
    for (declared, sent) in [(10_000, 10_000), (20_000, 12_000)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (stream, peer) = listener.accept().await.unwrap();
        let (mut connection, _stop) =
            crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
        let mut module = RpcModule::new(());
        let _ = module.register_method("held", |_, _, _| "ok").unwrap();
        connection.methods = Arc::new(Methods::from(module));
        let (mut head, _) = sized_request(1, Transport::WebSocket, 64);
        let end = head.array_windows::<4>().position(|bytes| bytes == b"\r\n\r\n").unwrap() + 2;
        let frames = head.split_off(end + 2);
        head.truncate(end);
        head.extend_from_slice(format!("content-length: {declared}\r\n\r\n").as_bytes());
        head.resize(head.len() + sent, b' ');
        client.write_all(&head).await.unwrap();
        let local = tokio::task::LocalSet::new();
        let served = local.spawn_local(connection.serve());
        local
            .run_until(wait::completed("a WebSocket after a request body", async {
                upgrade(&mut client).await;
                client.write_all(&frames).await.unwrap();
                assert_eq!(websocket_value(&mut client).await["result"], "ok");
                drop(client);
                served.await.unwrap();
            }))
            .await;
    }
}

async fn acknowledge_and_probe(client: &mut TcpStream) {
    client
        .write_all(&[0x8A, 0x80, 0, 0, 0, 0, 0x89, 0x85, 0, 0, 0, 0, b'p', b'r', b'o', b'b', b'e'])
        .await
        .unwrap();
    let mut pong = [0; 7];
    let _ = client.read_exact(&mut pong).await.unwrap();
    assert_eq!(&pong, b"\x8a\x05probe");
}

#[tokio::test]
async fn idle_websocket_keepalive_uses_its_charged_control_storage_when_input_is_full() {
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) = crate::rpc::server::connection::tests::connection(
        stream,
        peer,
        crate::sockets::FIRST_REQUEST,
    );
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    let (packet, _) = request(1, Transport::WebSocket);
    let head = packet.array_windows::<4>().position(|bytes| bytes == b"\r\n\r\n").unwrap() + 4;
    client.write_all(&packet[..head]).await.unwrap();
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(wait::completed("WebSocket keepalive continues under input pressure", async {
            upgrade(&mut client).await;
            let mut ping = [0; 2];
            let _ = client.read_exact(&mut ping).await.unwrap();
            assert_eq!(ping, [0x89, 0]);
            acknowledge_and_probe(&mut client).await;
            assert_eq!(
                root.remaining(),
                INPUT_BYTES - crate::rpc::server::websocket::CONTROL_INPUT_BYTES
            );
            let occupied = root.charge(root.remaining()).unwrap();
            tokio::time::pause();
            tokio::time::advance(crate::sockets::KEEPALIVE).await;
            tokio::time::resume();
            let _ = client.read_exact(&mut ping).await.unwrap();
            assert_eq!(ping, [0x89, 0]);
            acknowledge_and_probe(&mut client).await;
            assert_eq!(root.remaining(), 0);
            assert_eq!(root.waiting(), 0);
            drop(occupied);
            drop(client);
            served.await.unwrap();
            wait::completed("the closed WebSocket returns its control allocation", async {
                while root.remaining() != INPUT_BYTES {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }))
        .await;
}

/// Both listeners fill all their socket places, alternating HTTP and WebSocket input. Their
/// callbacks keep the SDK's owned parameter strings alive until released. No client buffer
/// is created or freed inside the allocation measurement.
async fn every_socket(occupancy: Occupancy) {
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    let occupied = match occupancy {
        Occupancy::Full => Some(root.charge(INPUT_BYTES).unwrap()),
        Occupancy::Free => None,
    };
    #[expect(clippy::disallowed_types, reason = "the callbacks count entries for the polling test")]
    let entered = Arc::new(AtomicUsize::new(0));
    #[expect(clippy::disallowed_types, reason = "the callbacks count answers for the polling test")]
    let completed = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Semaphore::new(0));
    let module = checking_module(&entered, &completed, &release);
    let methods = Arc::new(Methods::from(module));
    let local = tokio::task::LocalSet::new();
    let mut serving = Vec::new();
    let mut clients = Vec::new();
    let mut stops = Vec::new();
    let mut packets = Vec::new();
    let mut shared: Option<Arc<Shared>> = None;
    for listener in 0..LISTENERS {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut endpoint = None;
        for place in 0..SOCKETS {
            let client = TcpStream::connect(socket.local_addr().unwrap()).await.unwrap();
            let (stream, peer) = socket.accept().await.unwrap();
            let (mut connection, stop) =
                crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
            share(&mut connection, &mut endpoint, &mut shared, &root);
            connection.methods = Arc::clone(&methods);
            let id = listener * SOCKETS + place + 1;
            let transport = if place == 1 { Transport::WebSocket } else { Transport::Http };
            let (mut packet, value_bytes) = request(id, transport);
            if transport == Transport::Http {
                let (next, next_value_bytes) = request(id + CONNECTIONS, Transport::Http);
                assert_eq!(next_value_bytes, value_bytes);
                packet.extend_from_slice(&next);
            }
            let packet = Arc::new(packet);
            packets.push(Arc::clone(&packet));
            serving.push(local.spawn_local(connection.serve()));
            clients.push(local.spawn_local(exchange(client, packet, transport, id, value_bytes)));
            stops.push(stop);
        }
    }
    let shared = shared.unwrap();
    assert!(shared.sockets.admit().is_none());
    let observed = shukuzo_test_utils::allocations::peak(crate::rpc::server::input::READ_BYTES);
    local
        .run_until(wait::completed("the two listeners return every admitted request", async {
            wait::completed(
                "input admission waits for live owners",
                until_admission_waits(&root, &entered, occupancy),
            )
            .await;
            admission_is_paused(&root, &entered, &observed, occupancy);
            drop(occupied);
            release_one_by_one(&release, &completed).await;
            returns_every_request(clients, serving, &root, &shared, &entered, &observed).await;
            assert_eq!(shared.sockets.permits().available_permits(), CONNECTIONS);
        }))
        .await;
    drop(observed);
    drop((stops, packets));
}

/// Gives `connection` its listener's endpoint and the one shared state, the first connection of
/// each creating them, and takes its socket place.
fn share(
    connection: &mut Connection,
    endpoint: &mut Option<Arc<Endpoint>>,
    shared: &mut Option<Arc<Shared>>,
    root: &Arc<Budget>,
) {
    match endpoint.as_ref() {
        Some(endpoint) => connection.endpoint = Arc::clone(endpoint),
        None => {
            let configuration = Arc::get_mut(&mut connection.endpoint).unwrap();
            configuration.max_body = MAX_BODY;
            *endpoint = Some(Arc::clone(&connection.endpoint));
        }
    }
    match shared.as_ref() {
        Some(shared) => connection.shared = Arc::clone(shared),
        None => {
            let state = Arc::get_mut(&mut connection.shared).unwrap();
            state.budget = crate::rpc::server::tests::budgets(Arc::clone(root));
            state.sockets = Arc::new(Sockets::new(CONNECTIONS, wait::START));
            *shared = Some(Arc::clone(&connection.shared));
        }
    }
    connection.socket = connection.shared.sockets.admit().unwrap();
    assert!(Arc::ptr_eq(&connection.shared.budget.root, root));
}

/// The state once the input root has paused admission.
#[expect(clippy::disallowed_types, reason = "the callbacks update the count that this reads")]
fn admission_is_paused(
    root: &Budget,
    entered: &AtomicUsize,
    observed: &Peak,
    occupancy: Occupancy,
) {
    // reason: the count is a statistic; no other memory is published through it.
    let calls = entered.load(Ordering::Relaxed);
    if occupancy == Occupancy::Full {
        assert_eq!(calls, 0, "an exhausted input root must pause reading");
        assert_eq!(root.waiting(), CONNECTIONS);
    } else {
        assert!(calls < CONNECTIONS, "input bytes bypassed their shared root");
        assert!(root.waiting() > 0, "unadmitted sockets must wait for bytes");
        assert!(root.remaining() < INPUT_BYTES);
    }
    assert!(
        observed.bytes() <= INPUT_BYTES,
        "transport input peak {} exceeds the {INPUT_BYTES}-byte root",
        observed.bytes()
    );
}

/// Returns one current body at a time. Every other admitted call and every paused sender must
/// still make progress, rather than deadlock on partial bodies.
#[expect(clippy::disallowed_types, reason = "the callbacks update the count that this loop polls")]
async fn release_one_by_one(release: &Semaphore, completed: &AtomicUsize) {
    for answers in 1..=REQUESTS {
        release.add_permits(1);
        wait::completed(
            "a request releases enough input for its successor",
            until_completed(completed, answers),
        )
        .await;
    }
}

/// Waits for every client and connection to end, then checks that their input and places are
/// returned.
#[expect(clippy::disallowed_types, reason = "the callbacks update the count that this reads")]
async fn returns_every_request<T>(
    clients: Vec<JoinHandle<()>>,
    serving: Vec<JoinHandle<T>>,
    root: &Budget,
    shared: &Arc<Shared>,
    entered: &AtomicUsize,
    observed: &Peak,
) {
    for client in clients {
        client.await.unwrap();
    }
    for connection in serving {
        let _ = connection.await.unwrap();
    }
    wait::completed("closed sockets return their input and admission places", async {
        while root.remaining() != INPUT_BYTES
            || shared.sockets.permits().available_permits() != CONNECTIONS
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    // reason: the count is a statistic; no other memory is published through it.
    assert_eq!(entered.load(Ordering::Relaxed), REQUESTS);
    assert_eq!(root.waiting(), 0);
    assert_eq!(root.remaining(), INPUT_BYTES);
    assert!(
        observed.bytes() <= INPUT_BYTES,
        "transport input peak {} exceeds the {INPUT_BYTES}-byte root",
        observed.bytes()
    );
}

/// A module whose async method `held` counts its entries and its answers, checks that each
/// call's input credit is drawn from `root`, and answers once a permit is released.
#[expect(
    clippy::disallowed_types,
    reason = "the callbacks count entries and answers for the polling test"
)]
fn checking_module(
    entered: &Arc<AtomicUsize>,
    completed: &Arc<AtomicUsize>,
    release: &Arc<Semaphore>,
) -> RpcModule<()> {
    let counted = Arc::clone(entered);
    let released = Arc::clone(release);
    let finished = Arc::clone(completed);
    let mut module = RpcModule::new(());
    let _ = module
        .register_async_method("held", move |params, _, extensions| {
            let counted = Arc::clone(&counted);
            let released = Arc::clone(&released);
            let finished = Arc::clone(&finished);
            async move {
                // reason: the count is a statistic; no other memory is published through it.
                let _ = counted.fetch_add(1, Ordering::Relaxed);
                let credit = extensions
                    .get::<Arc<Receipt>>()
                    .expect("SDK parameters retain their input credit");
                assert_eq!(
                    credit.bytes(),
                    params.len_bytes() + crate::rpc::server::input::OWNED_BYTES
                );
                released.acquire().await.unwrap().forget();
                let length = params.one::<&str>().unwrap().len();
                // reason: the count is a statistic; no other memory is published through it.
                let _ = finished.fetch_add(1, Ordering::Relaxed);
                length
            }
        })
        .unwrap();
    module
}

#[expect(
    clippy::rc_buffer,
    reason = "`packets` shares the one packet with the sending task, and a copy into `Arc<[u8]>` would add a client allocation"
)]
async fn exchange(
    mut client: TcpStream,
    packet: Arc<Vec<u8>>,
    transport: Transport,
    id: usize,
    value_bytes: usize,
) {
    client.write_all(&packet).await.unwrap();
    let mut received = Vec::new();
    let response = if transport == Transport::WebSocket {
        websocket_answer(&mut client).await
    } else {
        crate::rpc::server::connection::tests::answer(&mut client, &mut received).await
    };
    assert_eq!(response, json!({"jsonrpc":"2.0", "id":id, "result":value_bytes}));
    if transport == Transport::Http {
        assert_eq!(
            crate::rpc::server::connection::tests::answer(&mut client, &mut received).await,
            json!({"jsonrpc":"2.0", "id":id + CONNECTIONS, "result":value_bytes})
        );
    }
    // Kept by `packets` too, so this drop cannot subtract a client allocation
    // from the transport's live-byte count.
    drop(packet);
}

#[expect(clippy::disallowed_types, reason = "the callbacks update the count that this loop polls")]
async fn until_admission_waits(root: &Budget, entered: &AtomicUsize, occupancy: Occupancy) {
    loop {
        // reason: the count is a statistic; no other memory is published through it.
        let calls = entered.load(Ordering::Relaxed);
        let reached = if occupancy == Occupancy::Full {
            root.waiting() == CONNECTIONS || calls > 0
        } else {
            calls > 0 && (root.waiting() > 0 || calls == CONNECTIONS)
        };
        if reached {
            break;
        }
        tokio::task::yield_now().await;
    }
}

#[expect(clippy::disallowed_types, reason = "the callbacks update the count that this loop polls")]
async fn until_completed(completed: &AtomicUsize, answers: usize) {
    // reason: the count is a statistic; no other memory is published through it.
    while completed.load(Ordering::Relaxed) < answers {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn full_input_root_pauses_both_listeners_without_losing_requests() {
    every_socket(Occupancy::Full).await;
}

#[tokio::test]
async fn every_socket_shares_one_input_byte_ceiling_across_both_listeners() {
    every_socket(Occupancy::Free).await;

    let mut config = crate::rpc::server::tests::configuration();
    let endpoint = crate::rpc::server::tests::endpoint(&config, "127.0.0.1:0".parse().unwrap());
    config.addr = Some(vec![endpoint; LISTENERS]);
    let bound = crate::rpc::server::bind(&config, core::num::NonZero::<usize>::MIN).unwrap();
    let root = Arc::clone(bound.budget());
    #[expect(clippy::disallowed_types, reason = "the listener callbacks count entries and answers")]
    let (entered, completed) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let release = Arc::new(Semaphore::new(0));
    let (server, _failed) = crate::rpc::server::prepare_serving(
        bound,
        None,
        &tokio::runtime::Handle::current(),
        crate::rpc::RemoteRpc::from_parts(
            checking_module(&entered, &completed, &release),
            Vec::new(),
        ),
        None,
        Arc::new(crate::rpc::concurrency::Pool::new(2, None)),
        crate::sockets::FIRST_REQUEST,
    )
    .unwrap()
    .start();
    let [first, second] = server.listen_addrs() else { panic!("two listeners") };
    let mut http = TcpStream::connect(*first).await.unwrap();
    let mut ws = TcpStream::connect(*second).await.unwrap();
    let (packet, ws_bytes) = sized_request(1, Transport::WebSocket, 4096);
    let (post, http_bytes) = sized_request(2, Transport::Http, 8192);
    wait::completed("both listeners draw input credit and return their replies", async {
        ws.write_all(&packet).await.unwrap();
        upgrade(&mut ws).await;
        until_completed(&entered, 1).await;
        assert!(root.remaining() <= root.limit() - ws_bytes);
        http.write_all(&post).await.unwrap();
        until_completed(&entered, 2).await;
        assert!(root.remaining() <= root.limit() - ws_bytes - http_bytes);
        let large_free =
            root.remaining().saturating_sub(shukuzo_workers::budget::SMALL_RESERVE_BYTES);
        let mut grant = std::pin::pin!(root.charge_wait(large_free + 1));
        assert!(futures::poll!(grant.as_mut()).is_pending());
        release.add_permits(2);
        assert_eq!(
            websocket_value(&mut ws).await,
            json!({"jsonrpc":"2.0","id":1,"result":ws_bytes})
        );
        assert_eq!(
            crate::rpc::server::connection::tests::answer(&mut http, &mut Vec::new()).await,
            json!({"jsonrpc":"2.0","id":2,"result":http_bytes})
        );
        drop(grant.await.unwrap());
        assert_eq!(completed.load(Ordering::Relaxed), 2);
    })
    .await;
    let stopped = server.handle().clone();
    drop((http, ws, server));
    wait::completed("the RPC server stops", stopped.stopped()).await;
}

#[tokio::test]
async fn one_rate_limit_covers_the_requests_and_the_websocket_of_a_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    let endpoint = Arc::get_mut(&mut connection.endpoint).unwrap();
    endpoint.rate_limit = core::num::NonZeroU32::new(1);
    endpoint.trust_proxy_headers = true;
    endpoint.whitelist = vec!["192.0.2.0/24".parse().unwrap()];
    let mut module = RpcModule::new(());
    let _ = module.register_method("held", |_, _, _| "ok").unwrap();
    connection.methods = Arc::new(Methods::from(module));
    let (limited, _) = sized_request(1, Transport::Http, 64);
    let mut exempt = Vec::from(b"POST / HTTP/1.1\r\nx-real-ip: 192.0.2.7\r\n");
    exempt.extend_from_slice(limited.strip_prefix(b"POST / HTTP/1.1\r\n").unwrap());
    let local = tokio::task::LocalSet::new();
    let _served = local.spawn_local(connection.serve());
    local
        .run_until(async {
            let mut received = Vec::new();
            for request in [&limited, &exempt] {
                client.write_all(request).await.unwrap();
                let answer =
                    crate::rpc::server::connection::tests::answer(&mut client, &mut received);
                assert_eq!(answer.await["result"], "ok");
            }
            client.write_all(&sized_request(2, Transport::WebSocket, 64).0).await.unwrap();
            upgrade(&mut client).await;
            let answer = websocket_value(&mut client);
            let answer = tokio::time::timeout(Duration::from_millis(300), answer).await;
            assert!(answer.is_err(), "the minute's call was spent before the WebSocket");
        })
        .await;
}

/// The bytes sent at once in [`only_payload_extends_the_input_deadline`].
const PART: usize = 32 << 10;
/// The server's first frame on a WebSocket.
const PING: [u8; 2] = [0x89, 0];

/// The payload of a large body or message extends its deadline, what frames it does not.
#[tokio::test]
async fn only_payload_extends_the_input_deadline() {
    let chunked = b"POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\n\
          transfer-encoding: chunked\r\n\r\n";
    let (mut fragmented, _) = sized_request(1, Transport::WebSocket, 64);
    let head = fragmented.array_windows::<4>().position(|bytes| bytes == b"\r\n\r\n").unwrap() + 4;
    fragmented.truncate(head);
    let fragment: &[u8] = &[0x01, 0xFF, 0, 0, 0, 0, 0, 0x02, 0x80, 0, 0, 0, 0, 0];
    let continued: &[u8] = &[0, 0x80, 0, 0, 0, 0].repeat(4);
    for (request, opening, closing, framing) in [
        (&chunked[..], &b"28000\r\n"[..], &b"\r\n1"[..], &b"    "[..]),
        (&fragmented, fragment, b"", continued),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (stream, peer) = listener.accept().await.unwrap();
        let (mut connection, _owner) = crate::rpc::server::connection::tests::connection(
            stream,
            peer,
            Duration::from_millis(500),
        );
        Arc::get_mut(&mut connection.endpoint).unwrap().max_body = 8 * PART;
        let local = tokio::task::LocalSet::new();
        let _served = local.spawn_local(connection.serve());
        let sent = local.run_until(async {
            client.write_all(request).await.unwrap();
            if request == fragmented {
                upgrade(&mut client).await;
            }
            client.write_all(opening).await.unwrap();
            for _ in 0..5 {
                client.write_all(&[b' '; PART]).await.unwrap();
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            client.write_all(closing).await.unwrap();
            // An open connection has nothing to read but the server's first ping.
            let open = match client.try_read(&mut [0; PING.len()]) {
                Ok(bytes) => bytes == PING.len(),
                Err(error) => error.kind() == std::io::ErrorKind::WouldBlock,
            };
            assert!(open, "the deadline passed while payload arrived");
            while client.write_all(framing).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        let ended = tokio::time::timeout(Duration::from_secs(3), sent).await;
        ended.expect("the deadline passes without payload");
    }
}

#[derive(Clone, Copy)]
enum Finish {
    Deadline,
    Disconnect,
    Stop,
}

#[tokio::test]
async fn partial_input_returns_every_charge_on_deadline_disconnect_and_stop() {
    for transport in [Transport::Http, Transport::WebSocket] {
        for finish in [Finish::Deadline, Finish::Disconnect, Finish::Stop] {
            partial_input_finishes(transport, finish).await;
        }
    }
}

async fn partial_input_finishes(transport: Transport, finish: Finish) {
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, owner) = crate::rpc::server::connection::tests::connection(
        stream,
        peer,
        crate::sockets::FIRST_REQUEST,
    );
    Arc::get_mut(&mut connection.endpoint).unwrap().max_body = MAX_BODY;
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    let sockets = connection.shared.sockets.permits();
    let (packet, _) = request(1, transport);
    if transport == Transport::WebSocket {
        let head = packet.array_windows::<4>().position(|bytes| bytes == b"\r\n\r\n").unwrap() + 4;
        let mut partial = Vec::from(&packet[..head]);
        partial.extend_from_slice(&[0x01, 0xFE, 4, 0, 0, 0, 0, 0]);
        partial.extend_from_slice(&packet[head + 14..head + 14 + 1024]);
        client.write_all(&partial).await.unwrap();
    } else {
        client.write_all(&packet[..16384]).await.unwrap();
    }
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(wait::completed("partial input releases its allocation owner", async {
            wait::completed("partial input owns completion credit", async {
                while root.remaining() == INPUT_BYTES {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            if transport == Transport::WebSocket {
                upgrade(&mut client).await;
                let mut ping = [0; 2];
                let _ = client.read_exact(&mut ping).await.unwrap();
                assert_eq!(ping, [0x89, 0]);
                // Acknowledge keepalive, then rendezvous through a client ping. Its pong
                // proves the server processed the acknowledgement between data fragments.
                client
                    .write_all(&[
                        0x8A, 0x80, 0, 0, 0, 0, 0x89, 0x85, 0, 0, 0, 0, b'p', b'r', b'o', b'b',
                        b'e',
                    ])
                    .await
                    .unwrap();
                let mut pong = [0; 7];
                let _ = client.read_exact(&mut pong).await.unwrap();
                assert_eq!(&pong, b"\x8a\x05probe");
            }
            match finish {
                Finish::Deadline => {
                    tokio::time::pause();
                    tokio::time::advance(crate::sockets::FIRST_REQUEST).await;
                    tokio::time::resume();
                }
                Finish::Disconnect => drop(client),
                Finish::Stop => {
                    owner.stop();
                }
            }
            served.await.unwrap();
            wait::completed("the socket returns its input credit and admission place", async {
                while root.remaining() != INPUT_BYTES || sockets.available_permits() != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert_eq!(root.waiting(), 0);
        }))
        .await;
}

#[tokio::test]
async fn stopping_input_admission_cancels_its_wait_without_consuming_credit() {
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    let held = root.charge(INPUT_BYTES).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, owner) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    client.write_all(&crate::rpc::server::connection::tests::request(1)).await.unwrap();
    local
        .run_until(wait::completed("server stop cancels input admission", async {
            wait::completed("input waits without owning bytes", async {
                while root.waiting() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert_eq!(root.remaining(), 0);
            owner.stop();
            served.await.unwrap();
            assert_eq!(root.waiting(), 0);
            assert_eq!(root.remaining(), 0);
            drop(held);
            assert_eq!(root.remaining(), INPUT_BYTES);
        }))
        .await;
}

#[tokio::test]
async fn cancelled_sdk_parameters_keep_their_input_credit_until_the_worker_ends() {
    let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
    let finally = release.clone();
    let _release_guard = sp_core::defer::DeferGuard::new(move || {
        // reason: the worker may have taken its release already, or the channel is closed.
        finally.try_send(()).unwrap_or(());
    });
    let blocked = Arc::new(parking_lot::Mutex::new(blocked));
    let (entered, mut entering) = tokio::sync::mpsc::channel(1);
    let (ended, mut ending) = tokio::sync::mpsc::channel(1);
    let mut module = RpcModule::new(());
    let _ = module
        .register_async_method("held", move |params, _, extensions| {
            let input = Arc::clone(
                extensions
                    .get::<Arc<Receipt>>()
                    .expect("SDK parameters receive their allocation owner"),
            );
            let pool = Arc::clone(&pool);
            let blocked = Arc::clone(&blocked);
            let entered = entered.clone();
            let ended = ended.clone();
            async move {
                let (answer, answered) = tokio::sync::oneshot::channel();
                pool.spawn(move || {
                    entered.try_send(()).unwrap();
                    blocked.lock().recv_timeout(shukuzo_test_utils::process::PROGRESS).unwrap();
                    let length = params.one::<&str>().unwrap().len();
                    drop(params);
                    drop(input);
                    ended.try_send(()).unwrap();
                    // reason: a cancelled call no longer awaits its answer.
                    answer.send(length).unwrap_or(());
                });
                answered.await.unwrap()
            }
        })
        .unwrap();
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    Arc::get_mut(&mut connection.endpoint).unwrap().max_body = MAX_BODY;
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    connection.methods = Arc::new(Methods::from(module));
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    let (packet, value_bytes) = request(1, Transport::Http);
    local
        .run_until(wait::completed("cancelled SDK input stays with its worker", async {
            client.write_all(&packet).await.unwrap();
            entering.recv().await.unwrap();
            drop(client);
            served.await.unwrap();
            assert_eq!(
                root.remaining(),
                INPUT_BYTES - (value_bytes + 4 + crate::rpc::server::input::OWNED_BYTES)
            );
            release.send(()).unwrap();
            ending.recv().await.unwrap();
            wait::completed("the ended worker returns its input credit", async {
                while root.remaining() != INPUT_BYTES {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }))
        .await;
}

#[tokio::test]
async fn pipelined_disconnect_cancels_the_call_while_queued_input_waits_for_credit() {
    let root = Arc::new(Budget::try_new(INPUT_BYTES).unwrap());
    #[expect(clippy::disallowed_types, reason = "the call counts its entries for the polling test")]
    let entered = Arc::new(AtomicUsize::new(0));
    #[expect(clippy::disallowed_types, reason = "the guard counts cancellations for the test")]
    let cancelled = Arc::new(AtomicUsize::new(0));
    let called = Arc::clone(&entered);
    let dropped = Arc::clone(&cancelled);
    let mut module = RpcModule::new(());
    let _ = module
        .register_async_method("echo", move |_, _, _| {
            let called = Arc::clone(&called);
            let dropped = Arc::clone(&dropped);
            async move {
                let _cancelled_guard = sp_core::defer::DeferGuard::new(move || {
                    // reason: the count is a statistic; no other memory is published through it.
                    let _ = dropped.fetch_add(1, Ordering::Relaxed);
                });
                // reason: the count is a statistic; no other memory is published through it.
                let _ = called.fetch_add(1, Ordering::Relaxed);
                core::future::pending::<usize>().await
            }
        })
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) =
        crate::rpc::server::connection::tests::connection(stream, peer, wait::START);
    Arc::get_mut(&mut connection.shared).unwrap().budget =
        crate::rpc::server::tests::budgets(Arc::clone(&root));
    connection.methods = Arc::new(Methods::from(module));
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    client.write_all(&crate::rpc::server::connection::tests::request(1)).await.unwrap();
    local
        .run_until(wait::completed(
            "disconnect cancels a call whose input queue is paused",
            async {
                wait::completed("the current request is running", async {
                    // reason: the count is a statistic; no other memory is published through it.
                    while entered.load(Ordering::Relaxed) == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                let active = INPUT_BYTES - root.remaining();
                assert!(active < 8192, "a completed small body kept {active} input bytes");
                let occupied = root.charge(root.remaining()).unwrap();
                client.write_all(&crate::rpc::server::connection::tests::request(2)).await.unwrap();
                wait::completed("the queued request waits for input credit", async {
                    while root.waiting() == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                drop(client);
                served.await.unwrap();
                assert_eq!(cancelled.load(Ordering::Relaxed), 1);
                assert_eq!(root.waiting(), 0);
                assert_eq!(root.remaining(), active);
                drop(occupied);
                assert_eq!(root.remaining(), INPUT_BYTES);
            },
        ))
        .await;
}

/// Chunked uploads that together fill the input root and pause on growth must expire on the
/// first-request deadline instead of deadlocking the pool in hold-and-wait.
#[tokio::test]
async fn chunked_holders_filling_input_root_expire_instead_of_deadlocking() {
    let holders = 3_usize;
    let budget = 160_usize * 1024_usize;
    let root = Arc::new(Budget::try_new(budget).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let local = tokio::task::LocalSet::new();
    let mut clients = Vec::with_capacity(holders);
    let mut owners = Vec::with_capacity(holders);
    let mut served = Vec::with_capacity(holders);
    for _ in 0..holders {
        let client = TcpStream::connect(address).await.unwrap();
        let (stream, peer) = listener.accept().await.unwrap();
        let (mut connection, owner) = crate::rpc::server::connection::tests::connection(
            stream,
            peer,
            crate::sockets::FIRST_REQUEST,
        );
        Arc::get_mut(&mut connection.endpoint).unwrap().max_body = MAX_BODY;
        Arc::get_mut(&mut connection.shared).unwrap().budget =
            crate::rpc::server::tests::budgets(Arc::clone(&root));
        served.push(local.spawn_local(connection.serve()));
        owners.push(owner);
        clients.push(client);
    }
    let mut initial = Vec::from(
        b"POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\n\
          transfer-encoding: chunked\r\n\r\n20000\r\n",
    );
    initial.resize(initial.len() + 9000, b'x');
    let more = vec![b'x'; 40_000];
    local
        .run_until(wait::completed("chunked hold-and-wait expires cleanly", async {
            for client in &mut clients {
                client.write_all(&initial).await.unwrap();
            }
            wait::completed("all chunked holders hold initial credit", async {
                while root.remaining() > budget - 90_000 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            for client in &mut clients {
                client.write_all(&more).await.unwrap();
            }
            wait::completed("all chunked holders pause on growth", async {
                while root.waiting() < holders {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            tokio::time::pause();
            tokio::time::advance(crate::sockets::FIRST_REQUEST + Duration::from_secs(1)).await;
            tokio::time::resume();
            for task in served {
                task.await.unwrap();
            }
            assert_eq!(root.waiting(), 0);
            assert_eq!(root.remaining(), budget);
            drop(owners);
        }))
        .await;
}
