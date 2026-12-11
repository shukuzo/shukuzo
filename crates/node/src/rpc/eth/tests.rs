use core::fmt::Write as _;
use core::ops::Range;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use futures::StreamExt as _;
use jsonrpsee::RpcModule;
use sc_network::NetworkPeers;
use sc_network_sync::service::syncing_service::ToServiceCommand;
use sc_network_sync::{SyncState, SyncStatus, SyncingService};
use sc_utils::mpsc::TracingUnboundedReceiver;
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use shukuzo_core::memory::Budget;
use sp_blockchain::HeaderBackend as _;
use sp_core::{H160, H256};
use std::sync::Arc;

use crate::rpc::RuntimeCalls;
use crate::rpc::eth::tests::peers::Peers;
use crate::rpc::eth::{module, peers_module, stateless_module};
use crate::rpc::tests::runtime_client_at_fork;
use shukuzo_test_support::network::{Peer, peer, unbound_peer};

const ANSWER: Duration = Duration::from_secs(3);

mod block;
mod occurrences;
mod peers;
mod read;
pub(crate) use read::import_storage;

pub(crate) const OVERRIDE_REQUEST_MIB: u32 = 15;

pub(crate) fn override_request_at_limit() -> (String, Range<usize>, usize) {
    const PREFIX: &str = r#"{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x0101010101010101010101010101010101010101","gas":"0x5208"},"latest","#;
    const ACCOUNT: &str = r#"{"0000000000000000000000000000000000000000":{"state":{"#;
    const SUFFIX: &str = "}}}]}";
    const SLOT_BYTES: usize = 134;
    let bytes = usize::try_from(OVERRIDE_REQUEST_MIB).unwrap() << 20;
    let slots = (bytes - PREFIX.len() - ACCOUNT.len() - SUFFIX.len() + 1) / SLOT_BYTES;
    let mut request = String::with_capacity(bytes);
    request.push_str(PREFIX);
    request.push_str(ACCOUNT);
    for slot in 0..slots {
        if slot != 0 {
            request.push(',');
        }
        write!(request, r#""{slot:064x}":"{slot:064x}""#).unwrap();
    }
    request.extend(core::iter::repeat_n(' ', bytes - request.len() - SUFFIX.len()));
    request.push_str(SUFFIX);
    assert_eq!(request.len(), bytes);
    let raw = PREFIX.len()..request.len() - 2;
    (request, raw, slots)
}

pub(crate) fn measured_input(limit: usize) -> (Arc<Budget>, Arc<AtomicUsize>) {
    let peak = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&peak);
    let budget = Budget::with_reservation(limit, move |bytes| {
        if bytes <= limit {
            let _ = observed.fetch_max(bytes, Ordering::Relaxed);
        }
        Ok(())
    })
    .unwrap();
    (Arc::new(budget), peak)
}

async fn response(module: &RpcModule<()>, method: &str, params: Value) -> Value {
    let request = json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params});
    raw_response(module, &request.to_string()).await
}

async fn raw_response(module: &RpcModule<()>, request: &str) -> Value {
    let (response, _) =
        tokio::time::timeout(ANSWER, module.raw_json_request(request, 1)).await.unwrap().unwrap();
    let response: Value = serde_json::from_str(&response).unwrap();
    assert_eq!(response["jsonrpc"], "2.0");
    assert_eq!(response["id"], 1);
    response
}

async fn waiting_http(
    address: core::net::SocketAddr,
    request: &Value,
    pool: &Arc<tokio::sync::Semaphore>,
    registry: &substrate_prometheus_endpoint::Registry,
) -> Value {
    let held = Arc::clone(pool).try_acquire_owned().unwrap();
    let started = || {
        registry
            .gather()
            .iter()
            .filter(|family| family.get_name() == "substrate_rpc_calls_started")
            .flat_map(|family| family.get_metric())
            .map(|metric| metric.get_counter().get_value())
            .sum::<f64>()
    };
    let before = started();
    let host = address.to_string();
    let mut answer = Box::pin(crate::rpc::server::tests::http(
        address,
        http::Method::POST,
        "/",
        &host,
        bytes::Bytes::from(request.to_string()),
    ));
    tokio::time::timeout(ANSWER, async {
        loop {
            assert!(
                futures::poll!(answer.as_mut()).is_pending(),
                "the read must wait while the serving permit is held"
            );
            if started() > before {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(held);
    let answer = tokio::time::timeout(ANSWER, answer).await.unwrap();
    assert_eq!(answer.status(), http::StatusCode::OK);
    serde_json::from_slice(answer.body()).unwrap()
}

async fn result(module: &RpcModule<()>, method: &str, params: Value) -> Value {
    let response = response(module, method, params).await;
    assert!(response.get("error").is_none(), "{method}: {response}");
    response["result"].clone()
}

async fn invalid(module: &RpcModule<()>, method: &str, params: Value) {
    let response = response(module, method, params).await;
    assert!(response.get("result").is_none(), "{method}: {response}");
    assert_eq!(response["error"]["code"], -32602, "{method}: {response}");
    assert_eq!(response["error"]["message"], "Invalid params");
}

fn stateless() -> RpcModule<()> {
    stateless_module().unwrap()
}

pub(crate) struct Native {
    module: RpcModule<()>,
    memo: Arc<crate::rpc::memo::Memo>,
    pub pool: Arc<tokio::sync::Semaphore>,
    client: Arc<crate::service::Client>,
    store: Arc<shukuzo_store::Store>,
    major: Arc<AtomicBool>,
    synchronizer: Arc<SyncingService<Block>>,
    commands: TracingUnboundedReceiver<ToServiceCommand<Block>>,
    peer: Peer,
    _directory: shukuzo_test_utils::directory::Scratch,
}

impl Native {
    /// The node's runtime calls, as `state_call` answers them.
    pub(crate) fn calls(&self) -> RuntimeCalls {
        RuntimeCalls {
            client: Arc::clone(&self.client),
            memo: Arc::clone(&self.memo),
            store: Arc::clone(&self.store),
        }
    }

    /// A simulation over this node's calls and pool with the default request input budget.
    pub(crate) fn simulation(&self) -> Arc<crate::rpc::eth::simulation::Simulation> {
        crate::rpc::tests::simulation(
            self.calls(),
            Arc::clone(&self.pool),
            crate::rpc::server::input().unwrap(),
        )
    }
}

pub(crate) fn native(listening: bool) -> Native {
    let (directory, store, client, finalized) = runtime_client_at_fork();
    shukuzo_store::testing::commit_empty(&store, &finalized).unwrap();
    let peer = if listening {
        peer(&store.chain().genesis_hash())
    } else {
        unbound_peer(&store.chain().genesis_hash())
    };
    let (sender, commands) = sc_utils::mpsc::tracing_unbounded("ethereum-sync", 1);
    let major = Arc::new(AtomicBool::new(false));
    let sync =
        Arc::new(SyncingService::new(sender, Arc::new(AtomicUsize::new(0)), Arc::clone(&major)));
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        1 << 20,
        Arc::clone(&pool),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let calls = RuntimeCalls {
        client: Arc::clone(&client),
        memo: Arc::clone(&memo),
        store: Arc::clone(&store),
    };
    let simulation = crate::rpc::tests::simulation(
        calls.clone(),
        Arc::clone(&pool),
        crate::rpc::server::input().unwrap(),
    );
    let mut module = module(
        &simulation,
        Arc::clone(peer.network()),
        Arc::clone(&sync),
        "Shukuzo/1".into(),
        crate::rpc::tests::clock,
    )
    .unwrap();
    module.merge(super::submit::module(calls, Arc::clone(&simulation.pool)).unwrap()).unwrap();
    Native {
        module,
        memo,
        pool,
        client,
        store,
        major,
        synchronizer: sync,
        commands,
        peer,
        _directory: directory,
    }
}

#[tokio::test]
async fn protocol_version_is_an_integer() {
    assert_eq!(result(&stateless(), "eth_protocolVersion", json!([])).await, 1);
    assert_eq!(result(&stateless(), "eth_protocolVersion", json!({})).await, 1);
}

#[tokio::test]
async fn accounts_has_no_local_signer() {
    assert_eq!(result(&stateless(), "eth_accounts", json!([])).await, json!([]));
    assert_eq!(result(&stateless(), "eth_accounts", json!({})).await, json!([]));
}

#[tokio::test]
async fn uncle_count_by_hash_is_zero_after_hash_decoding() {
    let rpc = stateless();
    assert_eq!(
        result(&rpc, "eth_getUncleCountByBlockHash", json!([H256::repeat_byte(7)])).await,
        "0x0"
    );
    assert_eq!(
        result(&rpc, "eth_getUncleCountByBlockHash", json!({"hash":H256::zero()})).await,
        "0x0"
    );
    invalid(&rpc, "eth_getUncleCountByBlockHash", json!(["0x123"])).await;
    invalid(&rpc, "eth_getUncleCountByBlockHash", json!([])).await;
}

fn selectors() -> Vec<Value> {
    vec![
        json!("latest"),
        json!("earliest"),
        json!("safe"),
        json!("finalized"),
        json!("pending"),
        json!(0),
        json!("42"),
        json!("0x2a"),
        json!({"blockNumber":"0x2a"}),
        json!({"blockHash":H256::repeat_byte(7), "requireCanonical":true}),
        json!({"blockHash":H256::zero()}),
        json!(u64::MAX),
    ]
}

#[tokio::test]
async fn uncle_count_by_number_preserves_selector_forms() {
    let rpc = stateless();
    for selector in selectors() {
        assert_eq!(result(&rpc, "eth_getUncleCountByBlockNumber", json!([selector])).await, "0x0");
    }
    for selector in [
        json!(null),
        json!(-1),
        json!(1.5),
        json!("unknown"),
        json!({}),
        json!({"blockNumber":"42"}),
    ] {
        invalid(&rpc, "eth_getUncleCountByBlockNumber", json!([selector])).await;
    }
}

#[tokio::test]
async fn uncle_by_hash_and_index_is_null_after_parameter_decoding() {
    let rpc = stateless();
    for index in [json!(0), json!("42"), json!("0x2a")] {
        assert_eq!(
            result(&rpc, "eth_getUncleByBlockHashAndIndex", json!([H256::zero(), index])).await,
            Value::Null
        );
    }
    invalid(&rpc, "eth_getUncleByBlockHashAndIndex", json!([H256::zero(), -1])).await;
    invalid(&rpc, "eth_getUncleByBlockHashAndIndex", json!(["0x00", 0])).await;
    invalid(&rpc, "eth_getUncleByBlockHashAndIndex", json!([H256::zero()])).await;
}

#[tokio::test]
async fn uncle_by_number_and_index_is_null_after_parameter_decoding() {
    let rpc = stateless();
    for selector in selectors() {
        assert_eq!(
            result(&rpc, "eth_getUncleByBlockNumberAndIndex", json!([selector, "0x0"])).await,
            Value::Null
        );
    }
    invalid(&rpc, "eth_getUncleByBlockNumberAndIndex", json!(["latest", "0xg"])).await;
    invalid(&rpc, "eth_getUncleByBlockNumberAndIndex", json!([null, 0])).await;
}

#[tokio::test]
async fn selector_and_index_objects_do_not_become_numbers() {
    let rpc = stateless();
    for parameters in [
        r#"["latest",{"$serde_json::private::Number":"1"}]"#,
        r#"[{"$serde_json::private::Number":"1"},0]"#,
    ] {
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"eth_getUncleByBlockNumberAndIndex","params":{parameters}}}"#
        );
        let answer = raw_response(&rpc, &request).await;
        assert_eq!(answer["error"]["code"], -32602, "{request}: {answer}");
        assert_eq!(answer["error"]["message"], "Invalid params");
    }
}

#[tokio::test]
async fn selectors_validate_fields_before_a_duplicate_can_replace_them() {
    let rpc = stateless();
    for selector in [
        r#"{"blockNumber":"invalid","blockNumber":"0x1"}"#,
        r#"{"blockNumber":false,"blockNumber":"0x1"}"#,
        r#"{"blockHash":"invalid","blockHash":"0x0000000000000000000000000000000000000000000000000000000000000000"}"#,
        r#"{"blockHash":"0x0000000000000000000000000000000000000000000000000000000000000000","requireCanonical":"invalid","requireCanonical":true}"#,
    ] {
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"eth_getUncleCountByBlockNumber","params":[{selector}]}}"#
        );
        let answer = raw_response(&rpc, &request).await;
        assert_eq!(answer["error"]["code"], -32602, "{request}: {answer}");
        assert_eq!(answer["error"]["message"], "Invalid params");
    }
}

#[tokio::test]
async fn selectors_reject_each_repeated_member() {
    let rpc = stateless();
    let mut observed = Vec::new();
    for (name, selector) in [
        ("blockNumber", r#"{"blockNumber":"0x1","blockNumber":"0x2"}"#),
        (
            "blockHash",
            r#"{"blockHash":"0x1111111111111111111111111111111111111111111111111111111111111111","blockHash":"0x2222222222222222222222222222222222222222222222222222222222222222"}"#,
        ),
        (
            "requireCanonical",
            r#"{"blockHash":"0x1111111111111111111111111111111111111111111111111111111111111111","requireCanonical":false,"requireCanonical":true}"#,
        ),
    ] {
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"eth_getUncleCountByBlockNumber","params":[{selector}]}}"#
        );
        let answer = raw_response(&rpc, &request).await;
        let prefix = format!("duplicate field `{name}`");
        let duplicate =
            answer["error"]["data"].as_str().is_some_and(|data| data.starts_with(&prefix));
        observed.push((name, answer["error"]["code"].as_i64(), duplicate));
    }
    assert_eq!(
        observed,
        [
            ("blockNumber", Some(-32602), true),
            ("blockHash", Some(-32602), true),
            ("requireCanonical", Some(-32602), true),
        ]
    );
}

#[tokio::test]
async fn mining_is_false() {
    assert_eq!(result(&stateless(), "eth_mining", json!([])).await, false);
    assert_eq!(result(&stateless(), "eth_mining", json!({})).await, false);
}

#[tokio::test]
async fn hashrate_is_a_zero_quantity() {
    assert_eq!(result(&stateless(), "eth_hashrate", json!([])).await, "0x0");
    assert_eq!(result(&stateless(), "eth_hashrate", json!({})).await, "0x0");
}

#[tokio::test]
async fn work_contains_exactly_three_zero_hashes() {
    assert_eq!(
        result(&stateless(), "eth_getWork", json!([])).await,
        json!([H256::zero(), H256::zero(), H256::zero()])
    );
    assert_eq!(result(&stateless(), "eth_getWork", json!({})).await.as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn submit_hashrate_decodes_quantity_and_hash_before_false() {
    let rpc = stateless();
    assert_eq!(
        result(
            &rpc,
            "eth_submitHashrate",
            json!([
                "0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
                H256::zero()
            ])
        )
        .await,
        false
    );
    assert_eq!(
        result(&rpc, "eth_submitHashrate", json!({"hashrate":"0x0","id":H256::zero()})).await,
        false
    );
    invalid(&rpc, "eth_submitHashrate", json!(["0xg", H256::zero()])).await;
    invalid(&rpc, "eth_submitHashrate", json!(["0x0", "0x0"])).await;
}

#[tokio::test]
async fn submit_work_decodes_nonce_and_hashes_before_false() {
    let rpc = stateless();
    assert_eq!(
        result(&rpc, "eth_submitWork", json!(["0x0000000000000000", H256::zero(), H256::zero()]))
            .await,
        false
    );
    assert_eq!(
        result(
            &rpc,
            "eth_submitWork",
            json!({"nonce":"0xffffffffffffffff", "pow_hash":H256::zero(),"mix_digest":H256::zero()})
        )
        .await,
        false
    );
    invalid(&rpc, "eth_submitWork", json!(["0x0", H256::zero(), H256::zero()])).await;
    invalid(&rpc, "eth_submitWork", json!(["0x0000000000000000", H256::zero()])).await;
}

#[tokio::test]
async fn send_transaction_reports_no_signer_after_request_decoding() {
    let rpc = stateless();
    for request in [
        json!({}),
        json!({"from":H160::zero(),"to":H160::zero(),"value":"0x1","nonce":"0x0", "gas":"0x5208", "gasPrice":"0x1", "data":"0x00", "input":"0x00", "unknown":true}),
        json!({"chainId":"0x1","type":"0x4", "accessList":[{"address":H160::zero(),"storageKeys":[H256::zero()]}],
            "authorizationList":[{"chainId":1,"address":H160::zero(),"nonce":"0x0","yParity":false,"r":H256::zero(),"s":H256::zero()}]}),
    ] {
        let response = response(&rpc, "eth_sendTransaction", json!([request])).await;
        assert_eq!(response["error"], json!({"code":-32603,"message":"no signer available"}));
    }
    for request in [
        json!(null),
        json!(false),
        json!({"from":"0x1"}),
        json!({"gas":"0xg"}),
        json!({"data":"0x00","input":"0x01"}),
        json!({"accessList":[{}]}),
        json!({"authorizationList":[{"chainId":"0x1"}]}),
        json!({"chainId":"0x10000000000000000"}),
    ] {
        invalid(&rpc, "eth_sendTransaction", json!([request])).await;
    }
    invalid(&rpc, "eth_sendTransaction", json!([])).await;
}

#[tokio::test]
async fn send_transaction_rejects_duplicate_fields_before_signing() {
    let rpc = stateless();
    for request in [
        r#"{"gas":"0xg","gas":"0x1"}"#,
        r#"{"gas":"0x1","gas":"0x2"}"#,
        r#"{"gas":null,"gas":"0x1"}"#,
        r#"{"gasPrice":"0x1","gasPrice":"0x2"}"#,
        r#"{"chainId":"0x1","chainId":"0x2"}"#,
        r#"{"data":"0x00","data":"0x00"}"#,
        r#"{"input":"0x00","input":"0x00"}"#,
        r#"{"accessList":[{"address":"0x0000000000000000000000000000000000000000","storageKeys":[],"storageKeys":[]}]}"#,
        r#"{"authorizationList":[{"chainId":"invalid","chainId":1,"address":"0x0000000000000000000000000000000000000000","nonce":"0x0","yParity":false,"r":"0x0000000000000000000000000000000000000000000000000000000000000000","s":"0x0000000000000000000000000000000000000000000000000000000000000000"}]}"#,
    ] {
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"eth_sendTransaction","params":[{request}]}}"#
        );
        let answer = raw_response(&rpc, &request).await;
        assert_eq!(answer["error"]["code"], -32602, "{request}: {answer}");
        assert_eq!(answer["error"]["message"], "Invalid params");
    }
}

#[tokio::test]
async fn send_transaction_preserves_chain_id_encoded_width() {
    let rpc = stateless();
    for chain_id in ["0x00000000000000001", "00000000000000001", "0x10000000000000000"] {
        invalid(&rpc, "eth_sendTransaction", json!([{"chainId":chain_id}])).await;
    }
    for chain_id in ["0x1", "0x0000000000000001", "0xffffffffffffffff", "0000000000000001"] {
        let answer = response(&rpc, "eth_sendTransaction", json!([{"chainId":chain_id}])).await;
        assert_eq!(answer["error"], json!({"code":-32603,"message":"no signer available"}));
    }
}

#[tokio::test]
async fn bad_blocks_requires_a_selector_and_returns_an_empty_array() {
    let rpc = stateless();
    for selector in selectors() {
        assert_eq!(result(&rpc, "debug_getBadBlocks", json!([selector])).await, json!([]));
    }
    invalid(&rpc, "debug_getBadBlocks", json!([])).await;
    invalid(&rpc, "debug_getBadBlocks", json!([false])).await;
}

#[tokio::test]
async fn sha3_is_keccak_of_the_supplied_bytes() {
    let rpc = stateless();
    assert_eq!(
        result(&rpc, "web3_sha3", json!(["0x"])).await,
        "0xc5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
    );
    assert_eq!(
        result(&rpc, "web3_sha3", json!({"input":"0x68656c6c6f"})).await,
        "0x1c8aff950685c2ed4bc3174f3472287b56d9517b9c948127319a09a7a36deac8"
    );
    for input in [json!(""), json!("00"), json!("0x0"), json!("0xgg"), json!([0])] {
        invalid(&rpc, "web3_sha3", json!([input])).await;
    }
}

#[tokio::test]
async fn sha3_accepts_reference_byte_whitespace() {
    let rpc = stateless();
    let expected = result(&rpc, "web3_sha3", json!(["0x0011"])).await;
    for input in ["0x00  11", "0x00\t\t11", "0x00\r\n11", "0x  0011", "0x0011  "] {
        assert_eq!(result(&rpc, "web3_sha3", json!([input])).await, expected);
    }
    assert_eq!(
        result(&rpc, "web3_sha3", json!(["0x \t\r\n"])).await,
        result(&rpc, "web3_sha3", json!(["0x"])).await
    );
    for input in ["0x00 11", "0x0  11", "0x00\u{000c}\u{000c}11", "0x00\u{00a0}11"] {
        invalid(&rpc, "web3_sha3", json!([input])).await;
    }
}

#[tokio::test]
async fn syncing_uses_native_major_sync_and_preserves_status_errors() {
    let mut native = native(false);
    assert_eq!(result(&native.module, "eth_syncing", json!([])).await, false);
    native.major.store(true, Ordering::Relaxed);
    for highest in [Some(42), None] {
        let call = result(&native.module, "eth_syncing", json!([]));
        let reply = async {
            let ToServiceCommand::Status(sender) = native.commands.next().await.unwrap() else {
                panic!("expected a synchronization status request");
            };
            sender
                .send(SyncStatus {
                    state: SyncState::Downloading { target: 42 },
                    best_seen_block: highest,
                    num_peers: 0,
                    queued_blocks: 0,
                    state_sync: None,
                    warp_sync: None,
                })
                .unwrap();
        };
        let (answer, ()) =
            tokio::time::timeout(ANSWER, futures::future::join(call, reply)).await.unwrap();
        assert_eq!(
            answer,
            json!({"startingBlock":"0x0","currentBlock":"0x1",
            "highestBlock":if highest.is_some() { "0x2a" } else { "0x1" },
            "warpChunksAmount":null,"warpChunksProcessed":null})
        );
    }
    drop(native.commands);
    assert_eq!(
        response(&native.module, "eth_syncing", json!([])).await["error"],
        json!({"code":-32603,"message":"fetch best_seen_block failed"})
    );
}

#[tokio::test]
async fn block_number_is_the_native_best_quantity() {
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _};

    let native = native(false);
    assert_eq!(result(&native.module, "eth_blockNumber", json!([])).await, "0x1");
    let parent = native.client.header(native.client.info().best_hash).unwrap().unwrap();
    let header = shukuzo_test_support::history::child(&parent, parent.state_root);
    let mut operation = native.store.begin_operation().unwrap();
    native.store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(
            header,
            Some(Vec::new()),
            None,
            None,
            sc_client_api::backend::NewBlockState::Best,
        )
        .unwrap();
    native.store.commit_operation(operation).unwrap();
    let info = native.client.info();
    assert_eq!(info.best_number, 2);
    assert_eq!(info.finalized_number, 1);
    assert_eq!(result(&native.module, "eth_blockNumber", json!([])).await, "0x2");
    assert_eq!(result(&native.module, "eth_blockNumber", json!({})).await, "0x2");
}

#[tokio::test]
async fn peer_count_is_hexadecimal_native_sync_peers() {
    let peer = unbound_peer(&H256::zero());
    let network = Arc::clone(peer.network());
    let peers = Arc::new(Peers::new(network));
    let network: Arc<dyn NetworkPeers + Send + Sync> = peers.clone();
    let rpc = peers_module(network).unwrap();
    for (connected, expected) in [
        (0, "0x0"),
        (10, "0xa"),
        (16, "0x10"),
        (26, "0x1a"),
        (255, "0xff"),
        (256, "0x100"),
        (1, "0x1"),
        (0, "0x0"),
    ] {
        peers.store(connected);
        for params in [json!([]), json!({})] {
            assert_eq!(result(&rpc, "net_peerCount", params).await, expected);
        }
    }
}

#[tokio::test]
async fn listening_uses_the_networks_current_listening_addresses() {
    let unbound = native(false);
    assert_eq!(result(&unbound.module, "net_listening", json!([])).await, false);
    let listening = native(true);
    shukuzo_test_utils::wait::eventually(
        "native listening address",
        ANSWER,
        || format!("listening addresses: {:?}", listening.peer.network().listen_addresses()),
        listening.peer.died(),
        async || !listening.peer.network().listen_addresses().is_empty(),
    )
    .await;
    assert_eq!(result(&listening.module, "net_listening", json!([])).await, true);
}

#[tokio::test]
async fn client_version_identifies_the_node_build() {
    let native = native(false);
    assert_eq!(result(&native.module, "web3_clientVersion", json!([])).await, "Shukuzo/1");
    assert_eq!(result(&native.module, "web3_clientVersion", json!({})).await, "Shukuzo/1");
}

#[tokio::test]
async fn block_selector_objects_use_the_documented_order_independent_grammar() {
    let rpc = stateless();
    let hash = H256::zero();
    for selector in [
        json!({"blockHash":hash, "blockNumber":"0x1"}),
        json!({"blockNumber":"0x1", "blockHash":hash}),
    ] {
        let answer = response(&rpc, "debug_getBadBlocks", json!([selector])).await;
        assert!(answer.get("result").is_none());
        assert_eq!(answer["error"]["code"], -32602);
        assert_eq!(answer["error"]["message"], "Invalid params");
        assert!(answer["error"]["data"].as_str().unwrap().starts_with("Invalid block selector"));
    }
    for selector in [
        json!({"blockNumber":"0x1"}),
        json!({"blockHash":hash}),
        json!({"blockNumber":"0x1", "requireCanonical":true}),
    ] {
        assert_eq!(result(&rpc, "debug_getBadBlocks", json!([selector])).await, json!([]));
    }
    for (selector, cause) in [
        (json!({}), "Invalid block selector"),
        (json!({"unknown":"0x1"}), "unknown field `unknown`"),
    ] {
        let answer = response(&rpc, "debug_getBadBlocks", json!([selector])).await;
        assert_eq!(answer["error"]["code"], -32602);
        assert_eq!(answer["error"]["message"], "Invalid params");
        assert!(answer["error"]["data"].as_str().unwrap().starts_with(cause));
    }
    let manifest: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../vectors/ethereum/manifest.json"
    )))
    .unwrap();
    assert!(
        manifest["shapes"]["BlockNumberOrHash"]["json"]
            .as_str()
            .unwrap()
            .contains("Member order is immaterial")
    );
}

#[tokio::test]
async fn malformed_uncle_indices_have_the_stock_error_prefix() {
    let answer =
        response(&stateless(), "eth_getUncleByBlockHashAndIndex", json!([H256::zero(), "bad"]))
            .await;
    assert!(answer.get("result").is_none());
    assert_eq!(
        answer["error"],
        json!({
            "code": -32602,
            "message": "Invalid params",
            "data": "Invalid index: invalid digit found in string at line 1 column 5"
        })
    );
}
