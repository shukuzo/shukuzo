use core::net::SocketAddr;
use core::time::Duration;
use std::sync::Arc;

use jsonrpsee::RpcModule;
use sc_rpc_server::RpcMethods;
use sc_service::config::{RpcBatchRequestConfig, RpcConfiguration};
use serde_json::json;

use crate::rpc::server::tests::wire::{
    Answer, Fin, PAUSE, UPGRADE, call, closed, exchange, frame, hosted, post,
};
use crate::rpc::server::{bind, start};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_no_answer() {
    let config = RpcConfiguration {
        addr: None,
        max_connections: 100,
        cors: Some(vec![String::from("http://allowed.test")]),
        methods: RpcMethods::Safe,
        max_request_size: 1,
        max_response_size: 1,
        id_provider: None,
        max_subs_per_conn: 2,
        port: 0,
        message_buffer_capacity: 64,
        batch_config: RpcBatchRequestConfig::Limit(4),
        rate_limit: None,
        rate_limit_whitelisted_ips: Vec::new(),
        rate_limit_trust_proxy_headers: false,
    };
    let mut module = RpcModule::new(());
    let hashes = [sp_core::H256::zero(), sp_core::H256::repeat_byte(1)];
    assert_eq!(hashes.len(), 2);
    let _ = module
        .register_method("chain_getBlockHash", move |params, _, _| {
            params
                .one::<usize>()
                .map(|number| hashes.get(number).copied())
                .map_err(|error| crate::rpc::RpcError::Refuse(Box::new(error)))
        })
        .unwrap();
    #[expect(
        clippy::disallowed_types,
        reason = "start takes a weak store handle; this server has no store"
    )]
    let store = std::sync::Weak::new();
    let served = start(
        &store,
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::new(tokio::sync::Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    splitting(&served.0.listen_addrs()[0]);
    let stopped = served.0.handle().clone();
    drop(served);
    stopped.stopped().await;
}

/// When a case has read all it waits for.
type Done = fn(&Answer) -> bool;

/// The next value of the xorshift64 sequence, which gives the same chunkings on every run.
fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13_u32;
    *state ^= *state >> 7_u32;
    *state ^= *state << 17_u32;
    *state
}

/// The splits of a stream of `length` bytes: at every single offset, then `seeds` seeded
/// chunkings of up to eight splits each.
fn splits(length: usize, seeds: u64) -> Vec<Vec<usize>> {
    let mut splits: Vec<Vec<usize>> = (1..length).map(|offset| vec![offset]).collect();
    for seed in 0..seeds {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let count = usize::try_from(next(&mut state) % 8).unwrap() + 1;
        let mut chosen: Vec<usize> = core::iter::repeat_with(|| {
            usize::try_from(next(&mut state)).unwrap() % (length - 1) + 1
        })
        .take(count)
        .collect();
        chosen.sort_unstable();
        chosen.dedup();
        splits.push(chosen);
    }
    splits
}

/// The server's answer at `address` to `stream` written whole, and each split of `splits` whose
/// pieces, written `pause` apart, get a different answer.
fn chunkings(
    address: &SocketAddr,
    stream: &[u8],
    splits: &[Vec<usize>],
    pause: Duration,
    done: impl Fn(&Answer) -> bool + Copy,
) -> (Answer, Vec<(Vec<usize>, Answer)>) {
    let whole = exchange(address, &[stream], pause, done);
    let mut differing = Vec::new();
    for split in splits {
        let bounds: Vec<usize> =
            core::iter::once(0).chain(split.iter().copied()).chain([stream.len()]).collect();
        let pieces: Vec<&[u8]> =
            bounds.array_windows::<2>().map(|&[from, to]| &stream[from..to]).collect();
        let answer = exchange(address, &pieces, pause, done);
        if answer != whole {
            differing.push((split.clone(), answer));
        }
    }
    (whole, differing)
}

/// Whether the WebSocket session has answered both of its messages.
fn upgraded(answer: &Answer) -> bool {
    answer.frame_count() >= 2
}

/// The pause between pieces of a chunking scan.
const SCAN: Duration = Duration::from_millis(2);

/// The node's server gives every split of these streams the answer it gives the whole stream,
/// including a body whose leading whitespace arrives in its own read, which the SDK's server
/// answers 400 (jsonrpsee-core 0.24.11 `http_helpers.rs:155-170` decides single or batch from the
/// first body frame alone), a difference kept on purpose.
fn splitting(address: &SocketAddr) {
    let block = call(&json!(1_i32), "chain_getBlockHash", &json!([1_i32]));
    let padded = format!(" {block}");
    let keep_alive = format!(
        "POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{block}",
        block.len()
    );
    let (block_head, block_tail) = block.split_at_checked(5).unwrap();
    let chunked = format!(
        "POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\n{block_head}\r\n{:x}\r\n{block_tail}\r\n0\r\n\r\n",
        block_tail.len()
    );
    let fragmented = block.as_bytes().split_at_checked(9).unwrap();
    let websocket = [
        Vec::from(UPGRADE.as_bytes()),
        frame(Fin::Final, 0x1, block.as_bytes()),
        frame(Fin::More, 0x1, fragmented.0),
        frame(Fin::Final, 0x0, fragmented.1),
    ]
    .concat();
    let streams: [(&str, Vec<u8>, Done); 6] = [
        ("single call", post(&block), closed),
        ("leading whitespace", post(&padded), closed),
        ("chunked body", chunked.into_bytes(), closed),
        ("pipelined", [keep_alive.as_bytes(), &post(&block)].concat(), closed),
        (
            "expect 100-continue",
            format!("POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n{block}", block.len()).into_bytes(),
            closed,
        ),
        ("WebSocket", websocket, upgraded),
    ];
    let mut sensitive = Vec::new();
    for (name, stream, done) in &streams {
        let stream = hosted(stream, address);
        let all = splits(stream.len(), 16);
        let (whole, differing) = chunkings(address, &stream, &all, SCAN, *done);
        assert!(whole.has_responses(), "{name}: {whole:?}");
        let head =
            stream.array_windows::<4>().position(|window| window == b"\r\n\r\n").unwrap() + 4;
        for (split, answer) in differing {
            let line = format!("{name}: split {split:?} (head ends at {head}): {answer:?}");
            sensitive.push(line);
        }
    }
    assert!(sensitive.is_empty(), "{sensitive:?}");
    let stream = hosted(&post(&padded), address);
    let head = stream.array_windows::<4>().position(|window| window == b"\r\n\r\n").unwrap() + 4;
    let split = exchange(address, &[&stream[..head + 1], &stream[head + 1..]], PAUSE, closed);
    assert_eq!(split.first_status(), 200, "{split:?}");
}
