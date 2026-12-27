//! One client's calls beside everyone else's.

use core::cell::Cell;
use core::time::Duration;
use std::path::Path;

use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::TryStreamExt as _;
use jsonrpsee::client_transport::ws::WsTransportClientBuilder;
use jsonrpsee::core::client::{ClientBuilder, ClientT as _};
use jsonrpsee::rpc_params;
use serde_json::{Value, json};
use shukuzo_test_utils::wait;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::MissedTickBehavior;
use tonic::transport::Channel;

use crate::binary;

/// How long the clients are watched, alone and beside the one that never pauses.
const WATCHED: Duration = Duration::from_secs(4);
const CALL: Duration = Duration::from_millis(20);
const STATEMENT: Duration = Duration::from_millis(200);
const BLOCK: Duration = Duration::from_millis(200);

/// The largest request a server takes unless its options say otherwise.
const REQUEST: usize = 15 << 20;

/// `Timestamp.Now`, which every block writes.
const NOW: &str = "0xf0c365c3cf59d671eb72da0e7a4113c49f1f0515f462cdcf84e0f1d6045dfcbb";

/// A client's text frame over `body`, masked with zeros.
fn frame(body: &str) -> Vec<u8> {
    let length = u64::try_from(body.len()).unwrap().to_be_bytes();
    [&[0x81, 0xFF], &length[..], &[0; 4], body.as_bytes()].concat()
}

/// Small calls, a read of a key as long as a request may be, and a batch as long.
fn calls() -> Vec<u8> {
    let small = json!({"jsonrpc": "2.0", "id": 1, "method": "chain_getHeader"}).to_string();
    let read = |digits: usize| {
        let key = format!("0x{}", "0".repeat(digits));
        json!({"jsonrpc": "2.0", "id": 2, "method": "state_getStorage", "params": [key]})
            .to_string()
    };
    let batch = format!("[{}]", vec![small.as_str(); (REQUEST - 2) / (small.len() + 1)].join(","));
    [frame(&small).repeat(1000), frame(&read((REQUEST - 128) & !1)), frame(&batch)].concat()
}

/// Sends `calls` again and again to `address`, counting the bytes that come back.
async fn flood(address: &str, calls: &[u8], answered: &Cell<usize>) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let upgrade = format!(
        "GET / HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    stream.write_all(upgrade.as_bytes()).await.unwrap();
    let (mut answers, mut requests) = stream.split();
    let send = async {
        loop {
            requests.write_all(calls).await.unwrap();
        }
    };
    let receive = async {
        let mut bytes = vec![0; 1 << 16];
        loop {
            let read = answers.read(&mut bytes).await.unwrap();
            assert!(read > 0, "the server ended the connection of a client that only sends calls");
            answered.set(answered.get() + read);
        }
    };
    tokio::join!(send, receive);
}

/// Runs `step` once every `period` and counts it in `done`.
async fn paced(period: Duration, done: &Cell<u32>, step: impl AsyncFn()) {
    let mut timer = tokio::time::interval(period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let _ = timer.tick().await;
        step().await;
        done.set(done.get() + 1);
    }
}

/// A client that sends calls without a pause, small ones and the largest the server takes, leaves
/// another client's calls, a statement and the import of blocks their pace.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_without_a_pause_slows_nobody() {
    let directory = shukuzo_test_utils::directory::scratch();
    let sealing = format!("--sealing={}", BLOCK.as_millis());
    let (node, lines) = binary::started(
        binary::command(&["--flight-port=0", binary::LOOPBACK]),
        Path::new("dev"),
        Some(directory.path()),
        &[sealing.as_str(), "--no-prometheus", "--offchain-worker=never"],
    );
    let [rpc, flight] = binary::announced(&lines);
    // The first workers start before the head's runtime compiles; wait for the declared ones so
    // the background compile does not fall into one of the two timed windows.
    for _ in 0..2 {
        let _ = binary::announcements(&lines, [" Query memory: "]);
    }

    let (sender, receiver) = WsTransportClientBuilder::default()
        .build(format!("ws://{rpc}").parse().unwrap())
        .await
        .unwrap();
    let client = ClientBuilder::default().build_with_tokio(sender, receiver);
    let height = async || {
        let header: Value = client.request("chain_getHeader", rpc_params![]).await.unwrap();
        let number = header["number"].as_str().unwrap().strip_prefix("0x").unwrap();
        u32::from_str_radix(number, 16).unwrap()
    };
    let call = async || {
        let _ = height().await;
        let _: Value = client.request("state_getStorage", rpc_params![NOW]).await.unwrap();
    };
    let channel = Channel::from_shared(flight).unwrap().connect().await.unwrap();
    let statement = async || {
        let mut sql = FlightSqlServiceClient::new(channel.clone());
        let query = "SELECT block FROM blocks ORDER BY block DESC LIMIT 1";
        let info = sql.execute(String::from(query), None).await.unwrap();
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let batches: Vec<_> = sql.do_get(ticket).await.unwrap().try_collect().await.unwrap();
        assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
    };
    wait::completed("the node seals and answers a statement", async {
        while height().await == 0 {
            tokio::time::sleep(BLOCK).await;
        }
        statement().await;
    })
    .await;

    let paces = async || {
        let (called, stated, first) = (Cell::new(0), Cell::new(0), height().await);
        let watched = async {
            tokio::join!(paced(CALL, &called, call), paced(STATEMENT, &stated, statement));
        };
        assert!(tokio::time::timeout(WATCHED, watched).await.is_err());
        [("calls", called.get()), ("statements", stated.get()), ("blocks", height().await - first)]
    };
    let alone = paces().await;
    let (sent, answered) = (calls(), Cell::new(0));
    let beside = tokio::select! {
        () = flood(&rpc, &sent, &answered) => unreachable!(),
        beside = paces() => beside,
    };
    assert!(answered.get() > 0, "the client that sends without a pause got no answer");
    for ((what, alone), (_, beside)) in alone.into_iter().zip(beside) {
        // The tests beside this one load the machine unevenly.
        assert!(beside * 4 >= alone, "{beside} {what} in {WATCHED:?}, {alone} without the client");
    }
    drop(client);
    assert!(node.stop("-TERM", wait::STOP).success());
}
