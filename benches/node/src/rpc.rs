//! JSON-RPC calls a client sends the node's server, the node and the client on one current-thread
//! runtime, over a node serving a store built from the committed slice of recorded Finney blocks.
//! A storage read is measured as a ladder on one input: a method no module registers, which the
//! server answers alone; `system_name`, a constant behind the SDK's method wrapper;
//! `state_getStorage`; and the store's value read under it, without the server. Each rung runs
//! over one kept WebSocket, over one kept HTTP/1.1 connection, and over a new connection of each
//! per call, beside a connection opened and closed with no call; and the read at the head, in
//! the open range above the last closed file range, in a closed range, at the oldest kept block
//! and at the slice's first block, of a plain value, `System.Number`, and one key of a map,
//! `System.Account`. Then the methods Bittensor's tools call and the ones the node answers from
//! the store, at each place that takes a block, over series of keys, blocks and batched calls; a
//! runtime call at a block not yet called and again from the node's memo; and a subscription to
//! its first notification. The first count covers every thread, the runtime's execution on the
//! node's blocking threads included; the calling thread's is the client's work.
use core::num::NonZeroU32;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use jsonrpsee::core::client::{ClientT as _, SubscriptionClientT as _};
use jsonrpsee::core::params::ArrayParams;
use jsonrpsee::rpc_params;
use serde_json::{Value, json};
use shukuzo_node::service;
use shukuzo_store::chain::Request;
use tokio::net::TcpStream;

use crate::slice;

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;

pub(crate) fn run() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let built = slice::build(BLOCKS_PER_FILE);
    let document = shukuzo_test_support::slice::document();
    let (_, genesis) = Request::try_from_input(
        shukuzo_store::chain::input::Input::parse(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        Some(NonZeroU32::new(BLOCKS_PER_FILE).unwrap()),
        None,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let mut config = crate::network::configuration(&document, directory.path(), &runtime);
    // reason: the chain spec's bootnodes would connect to Finney.
    config.network.boot_nodes = Vec::new();
    let partial = service::new_partial(&config, Arc::clone(&built.store), genesis).unwrap();
    let service::Started { task_manager: tasks, network: _network, rpc, shutdown: _shutdown } =
        service::start(
            crate::rpc_listeners(&config),
            config,
            partial,
            &service::Moment::now(),
            None,
        )
        .map_err(|failure| failure.error)
        .unwrap();
    let address = rpc.listen_addresses()[0].to_string();
    let parts: Vec<_> = address.split('/').collect();
    let [_, "ip4", ip, "tcp", port] = parts[..] else { panic!("{address}") };
    let authority = format!("{ip}:{port}");
    let client = runtime.block_on(websocket(&authority));
    let mut http = runtime.block_on(connect(&authority));

    let slice = shukuzo_test_support::slice::slice();
    let first = slice.first.0.number;
    let last = slice.blocks.last().unwrap().header.number;
    let open = last - (last + 1) % BLOCKS_PER_FILE + 1;
    let hash = |number: u32| match number.checked_sub(first + 1) {
        Some(index) => slice.blocks[index as usize].header.hash(),
        None => slice.first.0.hash(),
    };
    let places = [
        ("", last),
        (" open", open),
        (" closed", open - BLOCKS_PER_FILE / 2),
        (" oldest", first + 1),
        (" first", first),
    ];
    let number =
        [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Number")].concat();
    // The slice's first account by key: an account its first state holds.
    let accounts =
        [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Account")].concat();
    let account = slice.state[&None]
        .range(accounts.clone()..)
        .next()
        .map(|(key, _)| key.clone())
        .filter(|key| key.starts_with(&accounts))
        .unwrap();
    let ws = |method: &str, params: ArrayParams| {
        runtime.block_on(client.request::<Value, _>(method, params)).unwrap()
    };
    let body = |method: &str, params: Value| -> Bytes {
        serde_json::to_vec(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
            .unwrap()
            .into()
    };

    let unknown = body("shukuzo_unknown", json!([]));
    shukuzo_test_utils::bench::bench("unknown method", 2_000, || {
        runtime.block_on(client.request::<Value, _>("shukuzo_unknown", rpc_params![])).unwrap_err()
    });
    shukuzo_test_utils::bench::bench("unknown method over HTTP", 2_000, || {
        runtime.block_on(post(&mut http, &authority, unknown.clone()))
    });
    shukuzo_test_utils::bench::bench("unknown method over a new HTTP connection", 200, || {
        runtime.block_on(async {
            post(&mut connect(&authority).await, &authority, unknown.clone()).await
        })
    });
    let name = body("system_name", json!([]));
    shukuzo_test_utils::bench::bench("system_name", 2_000, || ws("system_name", rpc_params![]));
    shukuzo_test_utils::bench::bench("system_name over HTTP", 2_000, || {
        runtime.block_on(post(&mut http, &authority, name.clone()))
    });
    for (key, entry) in [(&number, ""), (&account, " Account")] {
        let key_hex = format!("0x{}", hex::encode(key));
        for (place, block) in places {
            let at = hash(block);
            let value = built.store.value(&at, key).unwrap().unwrap();
            let at_hex = format!("{at:?}");
            assert_eq!(
                ws("state_getStorage", rpc_params![&key_hex, &at_hex]),
                format!("0x{}", hex::encode(value)),
            );
            shukuzo_test_utils::bench::bench(
                &format!("state_getStorage{entry}{place}"),
                2_000,
                || ws("state_getStorage", rpc_params![&key_hex, &at_hex]),
            );
            shukuzo_test_utils::bench::bench(&format!("store value{entry}{place}"), 10_000, || {
                built.store.value(&at, key).unwrap()
            });
        }
    }
    let storage = body(
        "state_getStorage",
        json!([format!("0x{}", hex::encode(&number)), format!("{:?}", hash(last))]),
    );
    shukuzo_test_utils::bench::bench("state_getStorage over HTTP", 2_000, || {
        runtime.block_on(post(&mut http, &authority, storage.clone()))
    });
    shukuzo_test_utils::bench::bench("state_getStorage over a new HTTP connection", 200, || {
        runtime.block_on(async {
            post(&mut connect(&authority).await, &authority, storage.clone()).await
        })
    });
    let (key, at) = (format!("0x{}", hex::encode(&number)), format!("{:?}", hash(last)));
    shukuzo_test_utils::bench::bench("state_getStorage over a new WebSocket", 200, || {
        runtime.block_on(async {
            websocket(&authority)
                .await
                .request::<Value, _>("state_getStorage", rpc_params![&key, &at])
                .await
                .unwrap()
        })
    });
    // What a connection costs the server before its first request: accepted, then closed.
    shukuzo_test_utils::bench::bench("open an HTTP connection and close it", 200, || {
        runtime.block_on(connect(&authority))
    });
    shukuzo_test_utils::bench::bench("open a WebSocket and close it", 200, || {
        runtime.block_on(websocket(&authority))
    });
    // The methods Bittensor's tools call and the ones the node answers from the store, at each
    // place that takes a block, then over series of keys, blocks and batched calls.
    let accounts_hex = format!("0x{}", hex::encode(&accounts));
    let keys = |count: usize| -> Vec<String> {
        slice.state[&None]
            .range(accounts.clone()..)
            .take(count)
            .map(|(key, _)| format!("0x{}", hex::encode(key)))
            .collect()
    };
    let none = Option::<String>::None;
    for (place, block) in places {
        let at = format!("{:?}", hash(block));
        shukuzo_test_utils::bench::bench(&format!("chain_getHeader{place}"), 2_000, || {
            ws("chain_getHeader", rpc_params![&at])
        });
        shukuzo_test_utils::bench::bench(&format!("chain_getBlockHash{place}"), 2_000, || {
            ws("chain_getBlockHash", rpc_params![block])
        });
        shukuzo_test_utils::bench::bench(&format!("chain_getBlock{place}"), 200, || {
            ws("chain_getBlock", rpc_params![&at])
        });
        shukuzo_test_utils::bench::bench(&format!("state_getRuntimeVersion{place}"), 2_000, || {
            ws("state_getRuntimeVersion", rpc_params![&at])
        });
        shukuzo_test_utils::bench::bench(&format!("state_getMetadata{place}"), 10, || {
            ws("state_getMetadata", rpc_params![&at])
        });
        shukuzo_test_utils::bench::bench(&format!("state_getKeysPaged of 100{place}"), 200, || {
            ws("state_getKeysPaged", rpc_params![&accounts_hex, 100, &none, &at])
        });
        let sixteen = keys(16);
        shukuzo_test_utils::bench::bench(
            &format!("state_queryStorageAt of 16{place}"),
            200,
            || ws("state_queryStorageAt", rpc_params![&sixteen, &at]),
        );
    }
    shukuzo_test_utils::bench::bench("chain_getFinalizedHead", 2_000, || {
        ws("chain_getFinalizedHead", rpc_params![])
    });
    shukuzo_test_utils::bench::bench("chain_getHead", 2_000, || ws("chain_getHead", rpc_params![]));
    shukuzo_test_utils::bench::bench("state_getStorageAt", 2_000, || {
        ws("state_getStorageAt", rpc_params![&key, &at])
    });
    shukuzo_test_utils::bench::bench("system_health", 2_000, || ws("system_health", rpc_params![]));
    shukuzo_test_utils::bench::bench("rpc_methods", 500, || ws("rpc_methods", rpc_params![]));
    let head = format!("{:?}", hash(last));
    for count in [1, 1_000] {
        shukuzo_test_utils::bench::bench(&format!("state_getKeysPaged of {count}"), 200, || {
            ws("state_getKeysPaged", rpc_params![&accounts_hex, count, &none, &head])
        });
    }
    for count in [1, 256] {
        let keys = keys(count);
        shukuzo_test_utils::bench::bench(&format!("state_queryStorageAt of {count}"), 200, || {
            ws("state_queryStorageAt", rpc_params![&keys, &head])
        });
    }
    let numbers = vec![format!("0x{}", hex::encode(&number))];
    for span in [1, 16, 128] {
        let from = format!("{:?}", hash(last + 1 - span));
        shukuzo_test_utils::bench::bench(
            &format!("state_queryStorage over {span} blocks"),
            100,
            || ws("state_queryStorage", rpc_params![&numbers, &from, &head]),
        );
    }
    for count in [1, 16, 256] {
        let calls: Vec<Value> = (0..count)
            .map(|id| {
                json!({"jsonrpc": "2.0", "id": id, "method": "state_getStorage",
                    "params": [format!("0x{}", hex::encode(&number)), &head]})
            })
            .collect();
        let batch: Bytes = serde_json::to_vec(&calls).unwrap().into();
        shukuzo_test_utils::bench::bench(
            &format!("a batch of {count} state_getStorage over HTTP"),
            200,
            || runtime.block_on(post(&mut http, &authority, batch.clone())),
        );
    }
    // A subscription's first notification is the best head; dropping it unsubscribes.
    shukuzo_test_utils::bench::bench("chain_subscribeNewHeads", 2_000, || {
        runtime.block_on(async {
            let mut subscription = client
                .subscribe::<Value, _>(
                    "chain_subscribeNewHeads",
                    rpc_params![],
                    "chain_unsubscribeNewHeads",
                )
                .await
                .unwrap();
            subscription.next().await.unwrap().unwrap()
        })
    });
    // The node keeps a runtime call's answer per block, so each call is at a block not yet called.
    let mut blocks = slice.blocks.iter().map(|block| format!("{:?}", block.header.hash()));
    let account = format!("0x{}", hex::encode([0; 32]));
    shukuzo_test_utils::bench::bench("state_call", 100, || {
        let block = blocks.next().unwrap();
        runtime
            .block_on(client.request::<Value, _>(
                "state_call",
                rpc_params!["AccountNonceApi_account_nonce", &account, block],
            ))
            .unwrap()
    });
    // A call answered at a block answers again from the node's memo.
    for (place, block) in places {
        let at = format!("{:?}", hash(block));
        shukuzo_test_utils::bench::bench(
            &format!("state_call from the memo{place}"),
            2_000,
            || ws("state_call", rpc_params!["AccountNonceApi_account_nonce", &account, &at]),
        );
    }
    // A subscription's first notification is the finalized head; dropping it unsubscribes.
    shukuzo_test_utils::bench::bench("chain_subscribeFinalizedHeads", 2_000, || {
        runtime.block_on(async {
            let mut subscription = client
                .subscribe::<Value, _>(
                    "chain_subscribeFinalizedHeads",
                    rpc_params![],
                    "chain_unsubscribeFinalizedHeads",
                )
                .await
                .unwrap();
            subscription.next().await.unwrap().unwrap()
        })
    });
    drop((client, http, rpc));
    drop(tasks);
}

/// A new WebSocket to the server at `authority`, served by a task on the runtime.
async fn websocket(authority: &str) -> jsonrpsee::core::client::Client {
    let (sender, receiver) = jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
        .build(format!("ws://{authority}").parse().unwrap())
        .await
        .unwrap();
    jsonrpsee::core::client::ClientBuilder::default().build_with_tokio(sender, receiver)
}

/// A new HTTP/1.1 connection to the server at `authority`, served by a task on the runtime.
async fn connect(authority: &str) -> SendRequest<Full<Bytes>> {
    let stream = TcpStream::connect(authority).await.unwrap();
    let (sender, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
    drop(tokio::spawn(connection));
    sender
}

/// The answer the server at `authority` gives to a JSON-RPC request `body` over `sender`.
async fn post(sender: &mut SendRequest<Full<Bytes>>, authority: &str, body: Bytes) -> Bytes {
    let request = http::Request::post("/")
        .header(http::header::HOST, authority)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(body))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert!(response.status().is_success(), "{}", response.status());
    response.into_body().collect().await.unwrap().to_bytes()
}
