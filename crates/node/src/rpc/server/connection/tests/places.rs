//! Connection limits across HTTP request boundaries.

use core::net::{Ipv4Addr, SocketAddr};
use core::pin::Pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use std::sync::Arc;
use std::task::Wake;

use jsonrpsee::RpcModule;
use jsonrpsee::core::server::{ConnectionId, Methods};
use parking_lot::Mutex;
use serde_json::json;
use shukuzo_test_utils::wait;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::{mpsc, watch};

use crate::rpc::server::connection::{self, Chunk, Connection, Filled, Next, Output, tests};
use crate::rpc::server::{Accepted, Endpoint, Shared, Thread, framing, input};
use crate::sockets::Sockets;

struct Listener {
    address: SocketAddr,
    endpoint: Arc<Endpoint>,
    shared: Arc<Shared>,
    #[expect(dead_code, reason = "the listener keeps the methods handle alive while accepting")]
    methods: Arc<Methods>,
    open: Arc<AtomicUsize>,
    limit: usize,
    stop: watch::Sender<bool>,
    receiver: mpsc::Receiver<Accepted>,
    accepting: tokio::task::JoinHandle<Result<(), jsonrpsee::core::BoxError>>,
}

impl Listener {
    fn new(limit: usize) -> Self {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(1024).unwrap();
        socket.bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
        let listener = socket.listen(8).unwrap();
        let address = listener.local_addr().unwrap();
        let endpoint = tests::endpoint(address.port());
        let shared =
            tests::shared_with(Arc::new(Sockets::new(limit, crate::sockets::FIRST_REQUEST)));
        let mut module = RpcModule::new(());
        let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
        let methods = Arc::new(Methods::from(module));
        let open = Arc::new(AtomicUsize::new(0));
        let (stop, stopping) = watch::channel(false);
        let (sender, receiver) = mpsc::channel(8);
        let worker = Thread { sender, open: Arc::clone(&open) };
        let accepting = tokio::spawn(crate::rpc::server::accept(
            listener.into_std().unwrap(),
            Arc::clone(&endpoint),
            Arc::clone(&shared),
            Arc::downgrade(&methods),
            Arc::from([worker]),
            stopping,
        ));
        Self { address, endpoint, shared, methods, open, limit, stop, receiver, accepting }
    }

    async fn connect(&self) -> TcpStream {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(1024).unwrap();
        socket.bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
        wait::completed("the client connects", socket.connect(self.address)).await.unwrap()
    }

    async fn next(&mut self) -> Connection {
        let accepted =
            wait::completed("the listener hands over the connection", self.receiver.recv())
                .await
                .expect("the listener is open");
        let stream = TcpStream::from_std(accepted.stream).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.writable().await.unwrap();
        Connection {
            stream,
            read: input::Buffer::default(),
            output: Output::default(),
            endpoint: accepted.endpoint,
            shared: Arc::clone(&self.shared),
            methods: accepted.methods,
            peer: accepted.peer,
            stop: self.stop.subscribe(),
            parking: crate::sockets::idle::Parking::default(),
            socket: accepted.socket,
            open: accepted.open,
        }
    }

    async fn replace(
        &mut self,
        client: &TcpStream,
        serving: Pin<&mut impl Future<Output = ()>>,
    ) -> Connection {
        tokio::time::timeout(wait::ANSWER, async {
            tokio::select! {
                (_, admitted) = async { tokio::join!(serving, self.next()) } => admitted,
                readable = client.readable() => {
                    readable.unwrap();
                    let ended = client.try_read(&mut [0]);
                    panic!("the listener refused the new connection: {ended:?}");
                }
            }
        })
        .await
        .expect("the listener did not admit the new connection")
    }

    async fn stop(self) {
        let _ = self.stop.send_replace(true);
        wait::completed("the listener stops", self.accepting).await.unwrap().unwrap();
        assert_eq!(self.open.load(Ordering::Relaxed), 0);
        assert_eq!(self.shared.sockets.permits().available_permits(), self.limit);
        assert!(!self.shared.sockets.idle().close_oldest(&self.address.ip()));
        assert!(self.shared.sockets.admit().is_some());
    }
}

async fn echo(client: &mut TcpStream, mut serving: Pin<&mut impl Future<Output = ()>>, id: u32) {
    client.write_all(&tests::request(id)).await.unwrap();
    let mut bytes = Vec::new();
    let value = tokio::select! {
        value = tests::answer(client, &mut bytes) => value,
        () = serving.as_mut() => panic!("the request's connection closed"),
    };
    assert_eq!(value, json!({"jsonrpc":"2.0", "id":id, "result":"ok"}));
    // Poll the serving future after observing the whole answer. Only this test drives it.
    assert!(futures::poll!(serving).is_pending());
}

async fn eof(client: &mut TcpStream) {
    let result = wait::completed("the idle connection closes", client.read(&mut [0])).await;
    assert!(
        matches!(result, Ok(0))
            || result
                .as_ref()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionReset),
        "expected closed or reset idle socket, got {result:?}"
    );
}

async fn refused(client: &mut TcpStream) {
    let _written = client.write_all(b"POST").await;
    let mut bytes = Vec::new();
    let refused =
        wait::completed("the extra connection is refused", client.read_to_end(&mut bytes)).await;
    assert!(matches!(refused, Ok(0)) || refused.is_err(), "{refused:?}");
    assert_eq!(bytes, b"");
}

#[tokio::test]
async fn the_longest_idle_connection_gives_way_even_if_it_arrived_second() {
    let mut listener = Listener::new(2);
    let mut first = listener.connect().await;
    let mut serving_first = core::pin::pin!(listener.next().await.serve());
    echo(&mut first, serving_first.as_mut(), 1).await;
    let mut second = listener.connect().await;
    let mut serving_second = core::pin::pin!(listener.next().await.serve());
    echo(&mut second, serving_second.as_mut(), 2).await;
    echo(&mut first, serving_first.as_mut(), 3).await;

    let mut newcomer = listener.connect().await;
    let admitted = listener.replace(&newcomer, serving_second.as_mut()).await;
    eof(&mut second).await;
    let mut serving_new = core::pin::pin!(admitted.serve());
    echo(&mut newcomer, serving_new.as_mut(), 4).await;
    echo(&mut first, serving_first.as_mut(), 5).await;
    drop((first, newcomer));
    tokio::join!(serving_first, serving_new);
    listener.stop().await;
}

#[tokio::test]
async fn observed_http_input_keeps_its_place_while_waiting_for_credit() {
    let mut listener = Listener::new(2);
    let mut active = listener.connect().await;
    let mut serving_active = core::pin::pin!(listener.next().await.serve());
    echo(&mut active, serving_active.as_mut(), 1).await;
    let mut idle = listener.connect().await;
    let mut serving_idle = core::pin::pin!(listener.next().await.serve());
    echo(&mut idle, serving_idle.as_mut(), 2).await;

    let input = Arc::clone(&listener.shared.budget.root);
    let mut held = Vec::new();
    let large = input.limit().saturating_sub(shukuzo_workers::budget::SMALL_RESERVE_BYTES);
    if large > 0 {
        held.push(input.charge(large).unwrap());
    }
    while let Ok(chunk) =
        input.charge(crate::rpc::server::SMALL_CREDIT_BYTES.min(input.remaining()))
    {
        if chunk.bytes() == 0 {
            break;
        }
        held.push(chunk);
    }
    assert_eq!(input.remaining(), 0);
    active.write_all(&tests::request(3)).await.unwrap();
    wait::completed(
        "the next request is waiting for input credit",
        core::future::poll_fn(|cx| {
            assert!(serving_active.as_mut().poll(cx).is_pending());
            if input.waiting() == 1 { Poll::Ready(()) } else { Poll::Pending }
        }),
    )
    .await;

    let mut newcomer = listener.connect().await;
    let admitted = listener.replace(&newcomer, serving_idle.as_mut()).await;
    eof(&mut idle).await;
    drop(held);
    let mut bytes = Vec::new();
    let reply = tokio::select! {
        reply = tests::answer(&mut active, &mut bytes) => reply,
        () = serving_active.as_mut() => panic!("the observed request lost its connection"),
    };
    assert_eq!(reply, json!({"jsonrpc":"2.0", "id":3, "result":"ok"}));
    let mut serving_new = core::pin::pin!(admitted.serve());
    echo(&mut newcomer, serving_new.as_mut(), 4).await;
    drop((active, newcomer));
    tokio::join!(serving_active, serving_new);
    listener.stop().await;
}

async fn upgrade(ws: &mut TcpStream) {
    ws.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").await.unwrap();
    let mut response = Vec::new();
    let _ = crate::rpc::server::tests::upgraded(ws, &mut response).await;
    assert!(response.starts_with(b"HTTP/1.1 101"));
}

#[tokio::test]
async fn websocket_and_pending_output_remain_connected() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut listener = Listener::new(3);
            let mut ws = listener.connect().await;
            let websocket = local.spawn_local(listener.next().await.serve());
            upgrade(&mut ws).await;

            let slow = listener.connect().await;
            let mut writing = listener.next().await;
            writing.socket.requested();
            writing.output.push(Chunk::Bytes(vec![0; 8 * connection::WRITE_BYTES]));
            writing.output.write(&writing.stream).unwrap();
            assert!(!writing.output.is_empty());
            let mut serving_slow = core::pin::pin!(writing.serve());
            assert!(futures::poll!(serving_slow.as_mut()).is_pending());

            let mut idle = listener.connect().await;
            let mut serving_idle = core::pin::pin!(listener.next().await.serve());
            echo(&mut idle, serving_idle.as_mut(), 1).await;
            let mut newcomer = listener.connect().await;
            let admitted = listener.replace(&newcomer, serving_idle.as_mut()).await;
            eof(&mut idle).await;
            let upgraded = local.spawn_local(admitted.serve());
            upgrade(&mut newcomer).await;
            assert_eq!(listener.open.load(Ordering::Relaxed), 3);
            refused(&mut listener.connect().await).await;

            drop((newcomer, slow, ws));
            serving_slow.await;
            websocket.await.unwrap();
            upgraded.await.unwrap();
            wait::completed("the WebSocket releases its place", async {
                while listener.open.load(Ordering::Relaxed) != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            listener.stop().await;
        })
        .await;
}

#[tokio::test]
async fn replacement_waits_until_the_old_stream_and_its_places_have_closed() {
    let mut listener = Listener::new(1);
    let mut client = listener.connect().await;
    let mut serving = core::pin::pin!(listener.next().await.serve());
    echo(&mut client, serving.as_mut(), 1).await;

    let mut stop = listener.stop.subscribe();
    let addr = listener.address.ip();
    {
        let admitted = listener.shared.replace(&addr, &mut stop);
        let mut admitted = core::pin::pin!(admitted);
        assert!(futures::poll!(admitted.as_mut()).is_pending());
        assert!(
            client
                .try_read(&mut [0])
                .is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
        );
        assert!(listener.shared.sockets.admit().is_none());
        assert_eq!(listener.open.load(Ordering::Relaxed), 1);

        wait::completed("the selected connection closes", serving).await;
        eof(&mut client).await;
        let place = wait::completed("the place is available after close", admitted).await.unwrap();
        assert!(listener.shared.sockets.admit().is_none());
        assert_eq!(listener.open.load(Ordering::Relaxed), 0);
        drop(place);
    }
    listener.stop().await;
}

#[tokio::test]
async fn cancelled_idle_connections_free_capacity() {
    let mut listener = Listener::new(2);
    let mut older = listener.connect().await;
    let mut serving_older = Box::pin(listener.next().await.serve());
    echo(&mut older, serving_older.as_mut(), 1).await;
    let mut newer = listener.connect().await;
    let mut serving_newer = Box::pin(listener.next().await.serve());
    echo(&mut newer, serving_newer.as_mut(), 2).await;

    let mut stop = listener.stop.subscribe();
    let addr = listener.address.ip();
    {
        let admitted = listener.shared.replace(&addr, &mut stop);
        let mut admitted = core::pin::pin!(admitted);
        assert!(futures::poll!(admitted.as_mut()).is_pending());
        assert_eq!(listener.open.load(Ordering::Relaxed), 2);
        drop(serving_older);
        eof(&mut older).await;
        let place =
            wait::completed("a cancelled connection releases its place", admitted).await.unwrap();
        assert_eq!(listener.open.load(Ordering::Relaxed), 1);
        drop(place);
    }
    drop(serving_newer);
    eof(&mut newer).await;
    listener.stop().await;
}

#[tokio::test]
async fn stopping_during_replacement_releases_every_place() {
    let mut listener = Listener::new(2);
    let mut older = listener.connect().await;
    let mut serving_older = core::pin::pin!(listener.next().await.serve());
    echo(&mut older, serving_older.as_mut(), 1).await;
    let mut newer = listener.connect().await;
    let mut serving_newer = core::pin::pin!(listener.next().await.serve());
    echo(&mut newer, serving_newer.as_mut(), 2).await;

    let mut stop = listener.stop.subscribe();
    let addr = listener.address.ip();
    {
        let admitted = listener.shared.replace(&addr, &mut stop);
        let mut admitted = core::pin::pin!(admitted);
        assert!(futures::poll!(admitted.as_mut()).is_pending());
        let _ = listener.stop.send_replace(true);
        assert!(wait::completed("stop ends the admission wait", admitted).await.is_none());
    }
    wait::completed("stop closes both connections", async {
        tokio::join!(serving_older, serving_newer)
    })
    .await;
    eof(&mut older).await;
    eof(&mut newer).await;
    listener.stop().await;
}

#[tokio::test]
async fn input_that_arrives_as_its_connection_is_chosen_gets_no_answer() {
    let mut listener = Listener::new(1);
    let mut client = listener.connect().await;
    let mut connection = listener.next().await;
    let maximum = listener.endpoint.input_limit();
    client.write_all(&tests::request(1)).await.unwrap();
    let pending = loop {
        assert!(matches!(
            connection.fill(maximum, connection.read.http_credit(maximum)).await,
            Filled::More
        ));
        if let Some(pending) =
            framing::head(connection.read.bytes_mut(), framing::HostFilter::Off).unwrap()
        {
            break pending;
        }
    };
    let calls = connection.calls(ConnectionId(0), None, None);
    assert!(matches!(connection.request(pending, &calls).await, Next::Request));
    drop(calls);
    assert_eq!(connection.read.bytes(), b"");
    connection.read = input::Buffer::default();
    assert!(
        futures::poll!(core::pin::pin!(
            connection.fill(maximum, connection.read.http_credit(maximum))
        ))
        .is_pending()
    );
    assert_eq!(
        tests::answer(&mut client, &mut Vec::new()).await,
        json!({"jsonrpc":"2.0", "id":1, "result":"ok"})
    );

    client.write_all(&tests::request(2)).await.unwrap();
    wait::completed("the request is readable", connection.stream.readable()).await.unwrap();
    assert!(matches!(
        input::poll_peek(&connection.stream, &mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(1))
    ));
    let serving = connection.serve();

    let mut stop = listener.stop.subscribe();
    let addr = listener.address.ip();
    {
        let admitted = listener.shared.replace(&addr, &mut stop);
        let mut admitted = core::pin::pin!(admitted);
        assert!(futures::poll!(admitted.as_mut()).is_pending());
        wait::completed("the chosen connection closes", serving).await;
        let mut bytes = Vec::new();
        let ended =
            wait::completed("the client sees the close", client.read_to_end(&mut bytes)).await;
        assert!(matches!(ended, Ok(0)) || ended.is_err(), "{ended:?}");
        assert_eq!(bytes, b"");
        let place = wait::completed("the new socket takes the place", admitted).await.unwrap();
        drop(place);
    }
    listener.stop().await;
}

struct AtRelease<F, C> {
    waiting: Mutex<Option<Pin<Box<F>>>>,
    check: C,
}

impl<F: Send, C: Fn() + Send + Sync> Wake for AtRelease<F, C> {
    fn wake(self: Arc<Self>) {
        // Return the reserved permit so an arrival can take it during this same wake.
        let waiting = self.waiting.lock().take();
        drop(waiting);
        (self.check)();
    }
}

#[tokio::test]
async fn a_freed_place_admits_an_arrival_from_the_same_address() {
    for cancel in [false, true] {
        let mut listener = Listener::new(1);
        let mut client = listener.connect().await;
        let mut serving = Box::pin(listener.next().await.serve());
        echo(&mut client, serving.as_mut(), 1).await;

        let shared = Arc::clone(&listener.shared);
        let address = listener.address.ip();
        // Probe the kernel directly during the wake, before Tokio can update readiness.
        let probe = client.into_std().unwrap();
        let mut client = TcpStream::from_std(probe.try_clone().unwrap()).unwrap();
        let check = move || {
            assert!(!shared.sockets.idle().close_oldest(&address));
            assert_eq!(probe.peek(&mut [0]).unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
            assert!(
                shared.sockets.admit().is_some(),
                "the freed place refused an arrival from the same address"
            );
        };
        let shared = Arc::clone(&listener.shared);
        let mut freed = Box::pin(async move { shared.sockets.freed().await });
        let observed = Arc::new(AtRelease { waiting: Mutex::new(None), check });
        let waker = Waker::from(Arc::clone(&observed));
        assert!(freed.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
        *observed.waiting.lock() = Some(freed);
        if cancel {
            drop(serving);
        } else {
            assert!(listener.shared.sockets.idle().close_oldest(&address));
            wait::completed("the connection releases its place", serving).await;
        }
        assert!(observed.waiting.lock().take().is_none(), "release did not wake the waiter");
        eof(&mut client).await;
        listener.stop().await;
    }
}

#[tokio::test]
async fn shared_sockets_evicts_idle_http_connection_for_other_listeners() {
    let mut listener = Listener::new(1);
    let mut client = listener.connect().await;
    let mut serving = core::pin::pin!(listener.next().await.serve());
    echo(&mut client, serving.as_mut(), 1).await;

    let address = listener.address.ip();
    assert!(listener.shared.sockets.admit().is_none());
    let shared_sockets = Arc::clone(&listener.shared.sockets);
    let mut flight_accept = core::pin::pin!(shared_sockets.admit_or_replace(&address));
    assert!(futures::poll!(flight_accept.as_mut()).is_pending());
    wait::completed("the idle HTTP connection closes for the shared listener", serving).await;
    eof(&mut client).await;
    let place = wait::completed("the shared listener acquires the evicted place", flight_accept)
        .await
        .unwrap();
    drop(place);
    listener.stop().await;
}
