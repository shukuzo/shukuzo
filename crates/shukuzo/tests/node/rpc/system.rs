use std::sync::Arc;

use jsonrpsee::RpcModule;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use sc_rpc_api::DenyUnsafe;
use sc_transaction_pool_api::TransactionPool as _;
use serde_json::{Value, json};
use shukuzo_test_support::{generated, history, spec};
use sp_core::crypto::AccountId32;
use sp_core::traits::CallContext;
use sp_core::{H256, Pair as _, sr25519};
use sp_runtime::generic::UncheckedExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::TransactionSource;
use sp_runtime::{ApplyExtrinsicResult, OpaqueExtrinsic};
use sp_storage::StateVersion;
use substrate_frame_rpc_system::{System, SystemApiServer};

use crate::node;
use crate::rpc::Node;

const SEQUENCE: u32 = 7;

fn signer() -> sr25519::Pair {
    sr25519::Pair::from_seed(&[13; 32])
}

pub(crate) fn signed(sequence: u32) -> OpaqueExtrinsic {
    let key = signer();
    let call = 42_u8;
    UncheckedExtrinsic::<AccountId32, u8, sr25519::Signature, u32>::new_signed(
        call,
        key.public().into(),
        key.sign(&(call, sequence).encode()),
        sequence,
    )
    .into()
}

fn start(directory: &std::path::Path) -> Node {
    // reason: validation's input starts with TransactionSource and the encoded extrinsic; its
    // four-byte nonce precedes the one-byte call.
    let offset = 1 + signed(SEQUENCE).encode().len() - 5;
    let code = generated::transactions(signer().public().into(), SEQUENCE, offset);
    start_code(directory, code)
}

pub(crate) fn code_document(code: Vec<u8>) -> Vec<u8> {
    let root = BlakeTwo256::trie_root(
        vec![(sp_storage::well_known_keys::CODE.to_vec(), code.clone())],
        StateVersion::V1,
    );
    let genesis = history::header(0, H256::zero(), root);
    let mut fork = spec::fork(0, (genesis.hash(), 0));
    fork.authorities =
        vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public().into(), 1)];
    serde_json::to_vec(&spec::document(
        "generated",
        [(sp_storage::well_known_keys::CODE.to_vec(), code)],
        &[fork],
    ))
    .unwrap()
}

pub(crate) fn start_code(directory: &std::path::Path, code: Vec<u8>) -> Node {
    let document = code_document(code);
    let (config, command) =
        node::configuration(&document, directory, &["--sync=full", "--rpc-methods=unsafe"], 32);
    crate::rpc::configured(config, command, &document)
}

fn sdk(node: &Node, deny: DenyUnsafe) -> RpcModule<()> {
    let mut module = SystemApiServer::<H256, AccountId32, u32>::into_rpc(System::new(
        Arc::clone(&node.client),
        Arc::clone(&node.pool),
    ))
    .remove_context();
    let _ = module.extensions_mut().insert(deny);
    module
}

async fn compare(node: &Node, sdk: &RpcModule<()>, method: &str, params: Value) -> Value {
    let request = json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params});
    let expected = node
        .wait(&format!("the SDK answers {method}"), sdk.raw_json_request(&request.to_string(), 1))
        .await
        .unwrap()
        .0;
    let actual = node.call(method, params).await;
    assert_eq!(actual, serde_json::from_str::<Value>(&expected).unwrap());
    actual
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_next_index_matches_sdk_ready_transactions() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path());
    let sdk = sdk(&node, DenyUnsafe::No);
    let account: AccountId32 = signer().public().into();
    let best = node.client.info().best_hash;
    for pending in 0..=3_u32 {
        if pending != 0 {
            let _ = node
                .wait(
                    "the transaction pool accepts the nonce-bearing transaction",
                    node.pool.submit_one(
                        best,
                        TransactionSource::External,
                        signed(SEQUENCE + pending - 1),
                    ),
                )
                .await
                .unwrap();
        }
        assert_eq!(node.pool.status().ready, pending as usize);
        for method in ["system_accountNextIndex", "account_nextIndex"] {
            for params in [json!([account]), json!({"account": account})] {
                let answer = compare(&node, &sdk, method, params).await;
                assert_eq!(answer["result"], SEQUENCE + pending);
            }
        }
    }
    for method in ["system_accountNextIndex", "account_nextIndex"] {
        for address in ["", "not-an-address", "0x1234"] {
            let answer = compare(&node, &sdk, method, json!([address])).await;
            assert_eq!(answer["error"]["code"], -32602);
        }
    }
    drop(sdk);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_dry_run_matches_sdk_and_runtime() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path());
    let sdk = sdk(&node, DenyUnsafe::No);
    let best = node.client.info().best_hash;
    let extrinsic = signed(SEQUENCE);
    let encoded = format!("0x{}", hex::encode(extrinsic.encode()));
    let result = node
        .client
        .executor()
        .call(best, "BlockBuilder_apply_extrinsic", &extrinsic.encode(), CallContext::Offchain)
        .unwrap();
    assert_eq!(ApplyExtrinsicResult::decode_all(&mut &result[..]).unwrap(), Ok(Ok(())));
    for method in ["system_dryRun", "system_dryRunAt"] {
        for params in [
            json!([encoded]),
            json!([encoded, null]),
            json!([encoded, best]),
            json!({"extrinsic":encoded, "at":best}),
        ] {
            let answer = compare(&node, &sdk, method, params).await;
            assert_eq!(answer["result"], format!("0x{}", hex::encode(&result)));
        }
        let malformed = compare(&node, &sdk, method, json!(["0xff"])).await;
        assert_eq!(malformed["error"]["code"], 2);
        let missing = compare(&node, &sdk, method, json!([encoded, H256::repeat_byte(99)])).await;
        assert_eq!(missing["error"]["code"], 1);
    }
    drop(sdk);
    node.shutdown().await;
}

#[derive(Clone)]
struct HoldGate {
    entered: Arc<std::sync::Barrier>,
    release: Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>,
}

impl sp_core::offchain::DbExternalities for HoldGate {
    fn local_storage_set(&mut self, _: sp_core::offchain::StorageKind, _: &[u8], _: &[u8]) {}
    fn local_storage_clear(&mut self, _: sp_core::offchain::StorageKind, _: &[u8]) {}
    fn local_storage_compare_and_set(
        &mut self,
        _: sp_core::offchain::StorageKind,
        _: &[u8],
        _: Option<&[u8]>,
        _: &[u8],
    ) -> bool {
        false
    }
    fn local_storage_get(
        &mut self,
        _: sp_core::offchain::StorageKind,
        _: &[u8],
    ) -> Option<Vec<u8>> {
        let _ = self.entered.wait();
        let (lock, condvar) = &*self.release;
        let mut released = lock.lock();
        while !*released {
            condvar.wait(&mut released);
        }
        None
    }
}

async fn send_request(address: core::net::SocketAddr, body: &str) -> tokio::net::TcpStream {
    let request = format!(
        "POST / HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    tokio::io::AsyncWriteExt::write_all(&mut socket, request.as_bytes()).await.unwrap();
    socket
}

const MAX_RESPONSE_BYTES: u64 = 64 << 10;

async fn read_http_body(socket: tokio::net::TcpStream) -> Vec<u8> {
    let mut raw = Vec::new();
    let mut bounded = tokio::io::AsyncReadExt::take(socket, MAX_RESPONSE_BYTES + 1);
    let _ = tokio::io::AsyncReadExt::read_to_end(&mut bounded, &mut raw).await.unwrap();
    assert!(raw.len() <= MAX_RESPONSE_BYTES as usize, "test HTTP response exceeded 64 KiB");
    let split = raw.windows(4).position(|window| window == b"\r\n\r\n").unwrap();
    raw.split_off(split + 4)
}

async fn read_json(socket: tokio::net::TcpStream) -> Value {
    let body = read_http_body(socket).await;
    let text = core::str::from_utf8(&body).unwrap();
    serde_json::from_str::<Value>(text).unwrap()
}

async fn post_json(address: core::net::SocketAddr, body: &str) -> Value {
    read_json(send_request(address, body).await).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_methods_under_exhausted_offchain_slots_never_freeze_serving_threads() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path());
    let executor = node.store.chain().executor().clone();
    let wasm = wat::parse_str(
        r#"(module
            (import "env" "ext_offchain_local_storage_get_version_1"
                (func $hook (param i32 i64) (result i64)))
            (memory (export "memory") 1)
            (global (export "__heap_base") i32 (i32.const 1024))
            (func (export "hold") (param i32 i32) (result i64)
                (drop (call $hook (i32.const 0) (i64.const 0)))
                (i64.const 0))
            (func (export "noop") (param i32 i32) (result i64)
                (i64.const 0))
        )"#,
    )
    .unwrap();
    let offchain_slots = executor.offchain_limit();
    let entered = Arc::new(std::sync::Barrier::new(offchain_slots + 1));
    let release = Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new()));
    let mut holders = Vec::with_capacity(offchain_slots);
    for _ in 0..offchain_slots {
        let executor = executor.clone();
        let wasm = wasm.clone();
        let gate = HoldGate { entered: Arc::clone(&entered), release: Arc::clone(&release) };
        holders.push(std::thread::spawn(move || {
            let fetcher = sp_core::traits::WrappedRuntimeCode(std::borrow::Cow::Borrowed(&wasm));
            let code = sp_core::traits::RuntimeCode {
                code_fetcher: &fetcher,
                hash: vec![1, 2, 3, 4],
                heap_pages: None,
            };
            let mut ext = sp_state_machine::BasicExternalities::default();
            ext.register_extension(sp_core::offchain::OffchainDbExt::new(gate));
            let _ = sp_core::traits::CodeExecutor::call(
                &executor,
                &mut ext,
                &code,
                "hold",
                &[],
                CallContext::Offchain,
            );
        }));
    }
    let _ = entered.wait();

    // Verify the 8th slot remains reserved for on-chain execution while all 7 off-chain slots are held.
    let onchain = {
        let executor = executor.clone();
        let wasm = wasm.clone();
        tokio::task::spawn_blocking(move || {
            let fetcher = sp_core::traits::WrappedRuntimeCode(std::borrow::Cow::Borrowed(&wasm));
            let code = sp_core::traits::RuntimeCode {
                code_fetcher: &fetcher,
                hash: vec![1, 2, 3, 4],
                heap_pages: None,
            };
            let mut ext = sp_state_machine::BasicExternalities::default();
            sp_core::traits::CodeExecutor::call(
                &executor,
                &mut ext,
                &code,
                "noop",
                &[],
                CallContext::Onchain,
            )
            .0
            .unwrap()
        })
    };
    assert_eq!(
        node.wait("on-chain call uses its reserved executor slot", onchain).await.unwrap(),
        Vec::<u8>::new()
    );

    let account: AccountId32 = signer().public().into();
    let address = node.address();
    let nonce_body =
        json!({"jsonrpc":"2.0", "id":1, "method":"system_accountNextIndex", "params":[account]})
            .to_string();
    let session_body =
        json!({"jsonrpc":"2.0", "id":2, "method":"author_hasSessionKeys", "params":["0x"]})
            .to_string();
    let remove_body = json!({
        "jsonrpc":"2.0",
        "id":5,
        "method":"author_removeExtrinsic",
        "params":[[{"hash": format!("{:#x}", H256::zero())}]]
    })
    .to_string();
    // author_removeExtrinsic runs off the serving thread (where pool::synchronous's current-thread
    // path is removed), so calling it here proves it executes on a blocking worker.
    let removed = node
        .wait(
            "author_removeExtrinsic answers on a blocking worker",
            post_json(address, &remove_body),
        )
        .await;
    assert_eq!(removed["result"], json!([]), "{removed}");
    let mut rpc_slot_permits = Vec::new();
    while let Ok(permit) = Arc::clone(node.rpc.runtime_slots()).try_acquire_owned() {
        rpc_slot_permits.push(permit);
    }
    let mut blocked = Vec::new();
    for _ in 0..4 {
        let nonce_socket = send_request(address, &nonce_body).await;
        let session_socket = send_request(address, &session_body).await;
        blocked.push(tokio::spawn(read_json(nonce_socket)));
        blocked.push(tokio::spawn(read_json(session_socket)));
    }

    // Both serving threads must keep answering system_health and system_name while runtime calls wait.
    for _ in 0..8 {
        let health = node
            .wait(
                "system_health answers while runtime calls wait on off-chain slots",
                post_json(
                    address,
                    r#"{"jsonrpc":"2.0","id":3,"method":"system_health","params":[]}"#,
                ),
            )
            .await;
        assert!(health.get("result").is_some(), "{health}");
        let name = node
            .wait(
                "system_name answers while runtime calls wait on off-chain slots",
                post_json(
                    address,
                    r#"{"jsonrpc":"2.0","id":4,"method":"system_name","params":[]}"#,
                ),
            )
            .await;
        assert!(name.get("result").is_some(), "{name}");
    }
    assert!(
        blocked.iter().all(|task| !task.is_finished()),
        "runtime calls must still be waiting on the off-chain slots"
    );

    drop(rpc_slot_permits);
    {
        let (lock, condvar) = &*release;
        *lock.lock() = true;
        let _ = condvar.notify_all();
    }
    for holder in holders {
        holder.join().unwrap();
    }
    for task in blocked {
        let answer =
            node.wait("blocked runtime RPC finishes after slots free", task).await.unwrap();
        if answer["id"] == 1 {
            assert_eq!(answer["result"], SEQUENCE);
        }
    }
    node.shutdown().await;
}
