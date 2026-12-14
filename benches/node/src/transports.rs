use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::client::conn::http1::{Connection, SendRequest};
use hyper_util::rt::TokioIo;
use jsonrpsee::core::client::{ReceivedMessage, TransportReceiverT as _, TransportSenderT as _};
use jsonrpsee::rpc_params;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::{Value, json};
use sp_core::storage::{StorageData, StorageKey};
use tokio::net::TcpStream;

use crate::{calls, network};

struct Http {
    sender: SendRequest<Full<Bytes>>,
    connection: Connection<TokioIo<TcpStream>, Full<Bytes>>,
}

impl Http {
    async fn open(authority: &str) -> Self {
        let socket = TcpStream::connect(authority).await.unwrap();
        let (sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(socket)).await.unwrap();
        Self { sender, connection }
    }

    async fn post(&mut self, authority: &str, body: Bytes) -> Bytes {
        let sender = &mut self.sender;
        let query = async {
            let request = http::Request::post("/")
                .header(http::header::HOST, authority)
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Full::new(body))
                .unwrap();
            let response = sender.send_request(request).await.unwrap();
            assert_eq!(response.status(), http::StatusCode::OK);
            response.into_body().collect().await.unwrap().to_bytes()
        };
        tokio::select! {
            answer = query => answer,
            ended = &mut self.connection => panic!("HTTP connection ended before its answer: {ended:?}"),
        }
    }

    async fn close(self) {
        let Self { sender, connection } = self;
        drop(sender);
        connection.await.unwrap();
    }
}

async fn websocket(authority: &str, request: Option<&str>) -> Option<String> {
    let (mut sender, mut receiver) =
        jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
            .connection_timeout(calls::ANSWER)
            .build(format!("ws://{authority}").parse().unwrap())
            .await
            .unwrap();
    let answer = if let Some(request) = request {
        sender.send(request.to_owned()).await.unwrap();
        let ReceivedMessage::Text(answer) = receiver.receive().await.unwrap() else {
            panic!("WebSocket response is text")
        };
        Some(answer)
    } else {
        None
    };
    sender.close().await.unwrap();
    assert!(matches!(
        receiver.receive().await,
        Err(jsonrpsee::client_transport::ws::WsError::Connection(
            soketto::connection::Error::Closed,
        )),
    ));
    answer
}

pub(crate) fn run() {
    calls::run(|calls| {
        let (state, _) = calls::state(&calls.built.client, calls::executor());
        let mut http = calls.wait(Http::open(calls.authority));
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let hash = calls.built.headers[number as usize].hash();
            for (bytes, index) in [(1, 0), (16, 1), (256, 2), (64, network::KEYS - 1)] {
                let key = StorageKey(network::key(index));
                let mut value = vec![9; bytes];
                if index == network::KEYS - 1 {
                    value[..4].copy_from_slice(&number.to_le_bytes());
                }
                let value = StorageData(value);
                assert_eq!(state.storage(key.clone(), Some(hash)).unwrap(), Some(value.clone()));
                assert_eq!(calls.built.store.value(&hash, &key.0).unwrap(), Some(value.0.clone()));
                let expected = serde_json::to_value(&value).unwrap();
                for method in ["state_getStorage", "state_getStorageAt"] {
                    let request = serde_json::to_string(&json!({
                        "jsonrpc": "2.0", "id": 1, "method": method, "params": [&key, hash],
                    }))
                    .unwrap();
                    assert_eq!(calls.call(method, rpc_params![&key, hash]), expected);
                    let local: Value = serde_json::from_str(&calls.local(&request)).unwrap();
                    assert_eq!(local["result"], expected);
                    shukuzo_test_utils::bench::bench(
                        &format!("{method} of {bytes} bytes {place}"),
                        200,
                        || calls.call(method, rpc_params![&key, hash]),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("transportless {method} of {bytes} bytes {place}"),
                        200,
                        || calls.local(&request),
                    );
                }
                let request = serde_json::to_string(&json!({"jsonrpc": "2.0", "id": 1,
                    "method": "state_getStorage", "params": [&key, hash]}))
                .unwrap();
                let body = Bytes::copy_from_slice(request.as_bytes());
                let kept = calls.wait(http.post(calls.authority, body.clone()));
                let fresh = calls.wait(async {
                    let mut http = Http::open(calls.authority).await;
                    let answer = http.post(calls.authority, body.clone()).await;
                    http.close().await;
                    answer
                });
                let ws = calls.wait(websocket(calls.authority, Some(&request))).unwrap();
                for answer in [kept.as_ref(), fresh.as_ref(), ws.as_bytes()] {
                    let answer: Value = serde_json::from_slice(answer).unwrap();
                    assert_eq!(answer["id"], 1);
                    assert_eq!(answer["result"], expected);
                }
                shukuzo_test_utils::bench::bench(
                    &format!("HTTP storage of {bytes} bytes {place}"),
                    200,
                    || calls.wait(http.post(calls.authority, body.clone())),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("fresh HTTP storage of {bytes} bytes {place}"),
                    100,
                    || {
                        calls.wait(async {
                            let mut http = Http::open(calls.authority).await;
                            let answer = http.post(calls.authority, body.clone()).await;
                            http.close().await;
                            answer
                        })
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("fresh WebSocket storage of {bytes} bytes {place}"),
                    100,
                    || calls.wait(websocket(calls.authority, Some(&request))),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("SDK storage of {bytes} bytes {place}"),
                    1_000,
                    || state.storage(key.clone(), Some(hash)).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("store read of {bytes} bytes {place}"),
                    1_000,
                    || calls.built.store.value(&hash, &key.0).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("encode {bytes} storage bytes as JSON {place}"),
                    1_000,
                    || serde_json::to_vec(&value).unwrap(),
                );
                let response =
                    serde_json::to_vec(&json!({"jsonrpc": "2.0", "id": 1, "result": expected}))
                        .unwrap();
                shukuzo_test_utils::bench::bench(
                    &format!("decode {bytes} storage bytes from JSON {place}"),
                    1_000,
                    || serde_json::from_slice::<Value>(&response).unwrap(),
                );
            }
        }
        calls.wait(http.close());
        shukuzo_test_utils::bench::bench("open and close an HTTP connection", 100, || {
            calls.wait(async { Http::open(calls.authority).await.close().await })
        });
        shukuzo_test_utils::bench::bench("open and close a WebSocket", 100, || {
            calls.wait(websocket(calls.authority, None))
        });
    });
}
