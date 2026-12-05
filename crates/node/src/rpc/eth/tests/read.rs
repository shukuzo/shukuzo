use crate::rpc::eth::tests::{Native, invalid, native, raw_response, response, result};
use crate::rpc::state_metadata_module;
use core::sync::atomic::Ordering;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, Finalizer as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_test_support::{history, runtime};
use sp_core::traits::CallContext;
use sp_core::{H160, H256, U256};
use sp_state_machine::{Backend as _, StorageCollection};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use std::sync::Arc;

fn addresses() -> [H160; 2] {
    [H160::zero(), H160::repeat_byte(0x35)]
}

fn slots() -> [U256; 2] {
    [U256::zero(), (U256::from(1) << 200) + U256::from(17)]
}

fn code(seed: u8) -> Vec<u8> {
    let exports = exports(seed, 6);
    let mut calls = vec![
        ("EthereumRuntimeRPCApi_chain_id", Vec::new(), (u64::MAX - u64::from(seed)).encode()),
        (
            "EthereumRuntimeRPCApi_gas_price",
            Vec::new(),
            ((U256::from(1) << 192) + U256::from(seed)).encode(),
        ),
    ];
    for address in addresses() {
        let nonce = (U256::from(1) << 160) + U256::from(seed) + U256::from(address[0]);
        let balance = U256::MAX - nonce;
        calls.push((
            "EthereumRuntimeRPCApi_account_basic",
            address.encode(),
            (balance, nonce).encode(),
        ));
        let bytes = if address == H160::zero() { Vec::new() } else { vec![0x60, seed, 0] };
        calls.push(("EthereumRuntimeRPCApi_account_code_at", address.encode(), bytes.encode()));
        for slot in slots() {
            let value = H256::repeat_byte(seed ^ address[0] ^ slot.low_u32() as u8);
            calls.push((
                "EthereumRuntimeRPCApi_storage_at",
                (address, slot).encode(),
                value.encode(),
            ));
        }
    }
    runtime::checking(&exports, &calls)
}

pub(crate) fn exports(seed: u8, ethereum: u32) -> [(&'static str, Vec<u8>); 2] {
    [
        (
            "Core_version",
            runtime::version(
                "ethereum",
                u32::from(seed),
                1,
                &[("Core", 4), ("Metadata", 1), ("EthereumRuntimeRPCApi", ethereum)],
            )
            .encode(),
        ),
        ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
    ]
}

pub(crate) fn import(node: &Native, code: Vec<u8>) -> Header {
    import_storage(node, vec![(CODE.to_vec(), Some(code))])
}

pub(crate) fn import_storage(node: &Native, changes: StorageCollection) -> Header {
    let parent = node.client.header(node.client.info().best_hash).unwrap().unwrap();
    import_storage_at(node, &parent, changes, Vec::new())
}

/// The changes of a block whose runtime is `code` and whose Ethereum pallet holds `values`.
pub(crate) fn committing(
    code: Vec<u8>,
    values: &[([u8; 32], Option<Vec<u8>>)],
) -> StorageCollection {
    let mut changes = vec![(CODE.to_vec(), Some(code))];
    changes.extend(values.iter().map(|(key, value)| (key.to_vec(), value.clone())));
    changes
}

/// The value at `key` in the state of block `hash`, read through the state trie.
pub(crate) fn stored(node: &Native, key: &[u8], hash: H256) -> Option<Vec<u8>> {
    node.store.state_at(hash, TrieCacheContext::Untrusted).unwrap().storage(key).unwrap()
}

pub(crate) fn import_storage_at(
    node: &Native,
    parent: &Header,
    changes: StorageCollection,
    logs: Vec<sp_runtime::DigestItem>,
) -> Header {
    let mut operation = node.store.begin_operation().unwrap();
    node.store.begin_state_operation(&mut operation, parent.hash()).unwrap();
    let (root, transaction) = operation.state().unwrap().unwrap().storage_root(
        changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    let mut header = history::child(parent, root);
    header.digest.logs = logs;
    operation.update_db_storage(transaction).unwrap();
    operation.update_storage(changes, Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    node.store.commit_operation(operation).unwrap();
    header
}

pub(crate) fn plain(node: &Native, api: &str, arguments: &[u8], hash: H256) -> Vec<u8> {
    node.client.executor().call(hash, api, arguments, CallContext::Offchain).unwrap()
}

fn expected(rpc: &str, bytes: &[u8]) -> Value {
    match rpc {
        "eth_chainId" => json!(format!("0x{:x}", u64::decode_all(&mut &bytes[..]).unwrap())),
        "net_version" => json!(u64::decode_all(&mut &bytes[..]).unwrap().to_string()),
        "eth_gasPrice" => json!(format!("0x{:x}", U256::decode_all(&mut &bytes[..]).unwrap())),
        "eth_getBalance" | "eth_getTransactionCount" => {
            assert_eq!(bytes.len(), 64);
            let field = if rpc == "eth_getBalance" { &bytes[..32] } else { &bytes[32..] };
            json!(format!("0x{:x}", U256::from_little_endian(field)))
        }
        "eth_getCode" => {
            json!(format!("0x{}", hex::encode(Vec::<u8>::decode_all(&mut &bytes[..]).unwrap())))
        }
        "eth_getStorageAt" => {
            assert_eq!(bytes.len(), 32);
            json!(format!("0x{}", hex::encode(bytes)))
        }
        _ => panic!("unknown Ethereum method {rpc}"),
    }
}

async fn best(rpc: &str, api: &str) {
    let node = native(false);
    let older = import(&node, code(1));
    let before = expected(rpc, &plain(&node, api, &[], older.hash()));
    assert_eq!(result(&node.module, rpc, json!([])).await, before);
    let head = import(&node, code(2));
    let after = expected(rpc, &plain(&node, api, &[], head.hash()));
    assert_ne!(before, after);
    assert_eq!(result(&node.module, rpc, json!([])).await, after);
    assert_eq!(result(&node.module, rpc, json!({})).await, after);
}

async fn state(rpc: &str, api: &str) {
    let node = native(false);
    let older = import(&node, code(1));
    let head = import(&node, code(2));
    node.client.finalize_block(older.hash(), None, true).unwrap();
    assert_eq!(node.client.info().finalized_hash, older.hash());
    assert_eq!(node.client.info().best_hash, head.hash());
    for address in addresses() {
        for slot in slots() {
            let (arguments, parameters) = if rpc == "eth_getStorageAt" {
                ((address, slot).encode(), vec![json!(address), json!(slot)])
            } else {
                (address.encode(), vec![json!(address)])
            };
            let earlier = expected(rpc, &plain(&node, api, &arguments, older.hash()));
            let latest = expected(rpc, &plain(&node, api, &arguments, head.hash()));
            if rpc != "eth_getCode" || address != H160::zero() {
                assert_ne!(earlier, latest);
            }
            assert_eq!(result(&node.module, rpc, json!(parameters)).await, latest);
            for selector in [
                json!(null),
                json!("latest"),
                json!(head.number),
                json!({"blockNumber":format!("0x{:x}",head.number)}),
            ] {
                let mut parameters = parameters.clone();
                parameters.push(selector);
                assert_eq!(result(&node.module, rpc, json!(parameters)).await, latest);
            }
            for selector in [
                json!(older.number),
                json!(older.number.to_string()),
                json!(format!("0x{:x}", older.number)),
                json!({"blockNumber":format!("0x{:x}",older.number)}),
                json!("safe"),
                json!("finalized"),
            ] {
                let mut parameters = parameters.clone();
                parameters.push(selector);
                assert_eq!(result(&node.module, rpc, json!(parameters)).await, earlier);
            }
        }
    }
}

#[tokio::test]
async fn chain_id_matches_the_selected_runtime_at_each_best_block() {
    best("eth_chainId", "EthereumRuntimeRPCApi_chain_id").await;
}

#[tokio::test]
async fn network_version_matches_the_selected_runtime_at_each_best_block() {
    best("net_version", "EthereumRuntimeRPCApi_chain_id").await;
}

#[tokio::test]
async fn gas_price_matches_the_selected_runtime_at_each_best_block() {
    best("eth_gasPrice", "EthereumRuntimeRPCApi_gas_price").await;
}

#[tokio::test]
async fn balance_matches_the_runtime_at_the_head_and_an_older_kept_block() {
    state("eth_getBalance", "EthereumRuntimeRPCApi_account_basic").await;
}

#[tokio::test]
async fn nonce_matches_the_runtime_at_the_head_and_an_older_kept_block() {
    state("eth_getTransactionCount", "EthereumRuntimeRPCApi_account_basic").await;
}

#[tokio::test]
async fn code_matches_the_runtime_at_the_head_and_an_older_kept_block() {
    state("eth_getCode", "EthereumRuntimeRPCApi_account_code_at").await;
}

#[tokio::test]
async fn storage_matches_the_runtime_at_the_head_and_an_older_kept_block() {
    state("eth_getStorageAt", "EthereumRuntimeRPCApi_storage_at").await;
}

#[tokio::test]
async fn direct_reads_share_the_state_call_memo() {
    let mut node = native(false);
    let head = import(&node, code(1));
    let calls = node.calls();
    node.module.merge(state_metadata_module(calls).unwrap()).unwrap();
    let address = addresses()[1];
    let api = "EthereumRuntimeRPCApi_account_basic";
    let raw = plain(&node, api, &address.encode(), head.hash());
    assert_eq!(
        result(
            &node.module,
            "state_call",
            json!([api, format!("0x{}", hex::encode(address.encode())), head.hash()])
        )
        .await,
        json!(format!("0x{}", hex::encode(&raw)))
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 1);
    for rpc in ["eth_getBalance", "eth_getTransactionCount"] {
        assert_eq!(
            result(&node.module, rpc, json!([address, head.number])).await,
            expected(rpc, &raw)
        );
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 1);
    }
    for rpc in ["eth_chainId", "net_version"] {
        let raw = plain(&node, "EthereumRuntimeRPCApi_chain_id", &[], head.hash());
        assert_eq!(result(&node.module, rpc, json!([])).await, expected(rpc, &raw));
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    }
}

#[tokio::test]
async fn unsupported_selectors_and_invalid_heights_do_not_execute() {
    let node = native(false);
    let head = import(&node, code(1));
    for rpc in ["eth_getBalance", "eth_getTransactionCount", "eth_getCode", "eth_getStorageAt"] {
        let parameters = if rpc == "eth_getStorageAt" {
            vec![json!(addresses()[0]), json!(slots()[0])]
        } else {
            vec![json!(addresses()[0])]
        };
        for (selector, code, message) in [
            (json!("pending"), -32001, "pending state is unavailable; select latest or finalized"),
            (json!({"blockHash":head.hash()}), -32000, "header not found"),
            (json!({"blockHash":head.hash(),"requireCanonical":true}), -32000, "header not found"),
        ]
        .into_iter()
        .filter(|(selector, _, _)| rpc != "eth_getTransactionCount" || selector != "pending")
        {
            let mut parameters = parameters.clone();
            parameters.push(selector);
            let answer = response(&node.module, rpc, json!(parameters)).await;
            assert_eq!(answer["error"], json!({"code":code,"message":message}), "{rpc}: {answer}");
            assert!(answer.get("result").is_none());
        }
        for selector in [
            json!(u64::MAX),
            json!("0x100000000"),
            json!(-1),
            json!({"blockNumber":"2"}),
            json!({"blockHash":head.hash(),"requireCanonical":"true"}),
        ] {
            let mut parameters = parameters.clone();
            parameters.push(selector);
            invalid(&node.module, rpc, json!(parameters)).await;
        }
        let mut future = parameters;
        future.push(json!(head.number + 1));
        assert_eq!(response(&node.module, rpc, json!(future)).await["error"]["code"], -32000);
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn pending_nonce_reads_best_without_a_consensus_api() {
    let node = native(false);
    let _ = import(&node, code(1));
    assert_eq!(
        result(&node.module, "eth_getTransactionCount", json!([addresses()[0], "pending"])).await,
        "0x10000000000000000000000000000000000000001",
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn invalid_raw_selectors_do_not_execute() {
    let node = native(false);
    let head = import(&node, code(1));
    let address = addresses()[0];
    for selector in [
        format!(r#"{{"blockNumber":"invalid","blockNumber":"0x{:x}"}}"#, head.number),
        format!(r#"{{"$serde_json::private::Number":"{}"}}"#, head.number),
    ] {
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["{address:?}",{selector}]}}"#
        );
        let answer = raw_response(&node.module, &request).await;
        assert_eq!(answer["error"]["code"], -32602, "{request}: {answer}");
        assert_eq!(answer["error"]["message"], "Invalid params");
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn direct_reads_refuse_runtime_failures_and_incomplete_answers() {
    let node = native(false);
    for (rpc, params) in [
        ("eth_chainId", json!([])),
        ("net_version", json!([])),
        ("eth_gasPrice", json!([])),
        ("eth_getBalance", json!([addresses()[0]])),
        ("eth_getTransactionCount", json!([addresses()[0]])),
        ("eth_getCode", json!([addresses()[0]])),
        ("eth_getStorageAt", json!([addresses()[0], slots()[0]])),
    ] {
        let answer = response(&node.module, rpc, params).await;
        assert_eq!(answer["error"]["code"], -32603, "{rpc}: {answer}");
        assert!(answer.get("result").is_none());
    }
    let valid = import(&node, code(1));
    for (rpc, api, params, arguments) in [
        ("eth_chainId", "EthereumRuntimeRPCApi_chain_id", json!([]), Vec::new()),
        ("eth_gasPrice", "EthereumRuntimeRPCApi_gas_price", json!([]), Vec::new()),
        (
            "eth_getBalance",
            "EthereumRuntimeRPCApi_account_basic",
            json!([addresses()[0]]),
            addresses()[0].encode(),
        ),
        (
            "eth_getCode",
            "EthereumRuntimeRPCApi_account_code_at",
            json!([addresses()[1]]),
            addresses()[1].encode(),
        ),
        (
            "eth_getStorageAt",
            "EthereumRuntimeRPCApi_storage_at",
            json!([addresses()[0], slots()[0]]),
            (addresses()[0], slots()[0]).encode(),
        ),
    ] {
        let bytes = plain(&node, api, &arguments, valid.hash());
        let mut trailing = bytes.clone();
        trailing.push(0);
        for malformed in [bytes[..bytes.len() - 1].to_vec(), trailing] {
            let mut exported = exports(3, 6).to_vec();
            exported.push((api, malformed));
            let _ = import(&node, runtime::module(&exported));
            let answer = response(&node.module, rpc, params.clone()).await;
            assert_eq!(answer["error"]["code"], -32603, "{rpc}: {answer}");
            assert!(answer.get("result").is_none());
        }
    }
}

#[tokio::test]
async fn a_memo_hit_cannot_read_below_the_kept_window() {
    let node = native(false);
    let earlier = import(&node, code(1));
    let head = import(&node, code(2));
    node.client.finalize_block(head.hash(), None, true).unwrap();
    let parameters = json!([addresses()[0], earlier.number]);
    let expected = expected(
        "eth_getBalance",
        &plain(
            &node,
            "EthereumRuntimeRPCApi_account_basic",
            &addresses()[0].encode(),
            earlier.hash(),
        ),
    );
    assert_eq!(result(&node.module, "eth_getBalance", parameters.clone()).await, expected);
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 1);
    node.store.record_first_kept_test(head.number).unwrap();
    let answer = response(&node.module, "eth_getBalance", parameters).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(
        answer["error"]["message"]
            .as_str()
            .unwrap()
            .contains(&format!("no history is kept at block {}", earlier.number)),
        "{answer}"
    );
    assert!(answer.get("result").is_none());
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn direct_reads_answer_uncached_with_one_serving_permit() {
    let node = native(false);
    let configuration = crate::rpc::server::tests::configuration();
    let handle = tokio::runtime::Handle::current();
    let names = [
        "eth_chainId",
        "net_version",
        "eth_gasPrice",
        "eth_getBalance",
        "eth_getTransactionCount",
        "eth_getCode",
        "eth_getStorageAt",
    ];
    let (server, methods) = crate::rpc::server::start(
        &Arc::downgrade(&node.store),
        crate::rpc::server::bind(&configuration, &handle).unwrap(),
        None,
        &handle,
        crate::rpc::answer::memo(node.module.clone(), &names),
        Vec::new(),
        None,
        Arc::clone(&node.pool),
        1,
        crate::sockets::FIRST_REQUEST,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    for (index, (rpc, api, params, arguments)) in [
        ("eth_chainId", "EthereumRuntimeRPCApi_chain_id", json!([]), Vec::new()),
        ("net_version", "EthereumRuntimeRPCApi_chain_id", json!([]), Vec::new()),
        ("eth_gasPrice", "EthereumRuntimeRPCApi_gas_price", json!([]), Vec::new()),
        (
            "eth_getBalance",
            "EthereumRuntimeRPCApi_account_basic",
            json!([addresses()[0]]),
            addresses()[0].encode(),
        ),
        (
            "eth_getTransactionCount",
            "EthereumRuntimeRPCApi_account_basic",
            json!([addresses()[0]]),
            addresses()[0].encode(),
        ),
        (
            "eth_getCode",
            "EthereumRuntimeRPCApi_account_code_at",
            json!([addresses()[1]]),
            addresses()[1].encode(),
        ),
        (
            "eth_getStorageAt",
            "EthereumRuntimeRPCApi_storage_at",
            json!([addresses()[0], slots()[0]]),
            (addresses()[0], slots()[0]).encode(),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let head = import(&node, code(1));
        let expected = expected(rpc, &plain(&node, api, &arguments, head.hash()));
        let request = json!({"jsonrpc":"2.0","id":1,"method":rpc,"params":params}).to_string();
        let answer = tokio::time::timeout(
            crate::rpc::eth::tests::ANSWER,
            crate::rpc::server::tests::http(
                address,
                http::Method::POST,
                "/",
                &address.to_string(),
                bytes::Bytes::from(request),
            ),
        )
        .await
        .unwrap();
        assert_eq!(answer.status(), http::StatusCode::OK);
        let answer: Value = serde_json::from_slice(answer.body()).unwrap();
        assert_eq!(answer["result"], expected, "{rpc}: {answer}");
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), index + 1);
        assert_eq!(node.pool.available_permits(), 1);
    }
    drop((server, methods));
}

#[tokio::test]
async fn net_version_reports_the_stock_error_when_chain_id_is_unavailable() {
    let node = native(false);
    let _ = import(&node, runtime::checking(&exports(1, 6), &[]));
    let answer = response(&node.module, "net_version", json!([])).await;
    assert!(answer.get("result").is_none());
    assert_eq!(answer["error"], json!({"code":-32603,"message":"fetch runtime chain id failed"}));
}
