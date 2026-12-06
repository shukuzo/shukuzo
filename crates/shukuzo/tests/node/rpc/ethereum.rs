use crate::rpc::system::start_code;
use crate::rpc::writes;
use jsonrpsee::core::client::SubscriptionClientT as _;
use parity_scale_codec::Encode as _;
use sc_client_api::{HeaderBackend as _, backend::NewBlockState};
use sc_transaction_pool_api::{ChainEvent, MaintainedTransactionPool as _};
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_store::ethereum::{Lookup, Scope, Target, lookup};
use shukuzo_test_support::generated;
use sp_core::H256;
use sp_runtime::transaction_validity::{TransactionSource, TransactionValidity, ValidTransaction};
use sp_runtime::{Digest, DigestItem, traits::BlakeTwo256};
use sp_state_machine::InMemoryBackend;
use sp_storage::{StateVersion, well_known_keys::CODE};
use std::collections::BTreeMap;

/// A node whose best block runs an Ethereum runtime that admits the Finney vector's signed
/// envelope to the pool, with the vector, that block and its state.
async fn admitting(
    directory: &std::path::Path,
) -> (crate::rpc::Node, Value, Header, InMemoryBackend<BlakeTwo256>) {
    let vector: Value = serde_json::from_str(include_str!(
        "../../../../../vectors/finney/8867449-ethereum-transaction.json"
    ))
    .unwrap();
    let native =
        hex::decode(vector["extrinsic"].as_str().unwrap().strip_prefix("0x").unwrap()).unwrap();
    // Two SCALE length bytes, followed by unsigned version 4 and the Ethereum.transact call.
    assert_eq!(&native[..5], &[0x25, 0x0C, 4, 21, 0]);
    let mut validation = TransactionSource::Local.encode();
    validation.extend_from_slice(&native);
    let filter = "EthereumRuntimeRPCApi_extrinsic_filter";
    let mut filter_input = vec![4];
    filter_input.extend_from_slice(&native);
    let mut filter_output = vec![4];
    filter_output.extend_from_slice(&native[5..]);
    let code = generated::runtime_calls(
        &[
            ("ConvertTransactionRuntimeApi", 2),
            ("TaggedTransactionQueue", 2),
            ("EthereumRuntimeRPCApi", 6),
        ],
        &[
            (filter, vec![0], vec![0]),
            (filter, filter_input, filter_output),
            (
                "ConvertTransactionRuntimeApi_convert_transaction",
                native[5..].to_vec(),
                native.clone(),
            ),
            (
                "TaggedTransactionQueue_validate_transaction",
                validation,
                TransactionValidity::Ok(ValidTransaction {
                    provides: vec![vec![1]],
                    ..ValidTransaction::default()
                })
                .encode(),
            ),
        ],
    );
    let genesis_code = generated::code();
    let node = start_code(directory, genesis_code.clone());
    let genesis = node.client.header(node.client.info().genesis_hash).unwrap().unwrap();
    let mut state = InMemoryBackend::<BlakeTwo256>::from((
        BTreeMap::from([(CODE.to_vec(), genesis_code)]),
        StateVersion::V1,
    ));
    let digest = Digest {
        logs: vec![DigestItem::Consensus(
            *b"fron",
            (1_u8, H256::repeat_byte(1), Vec::<H256>::new()).encode(),
        )],
    };
    let best = node.import_block(
        &genesis,
        &mut state,
        writes(None, &[(CODE, Some(&code))]),
        NewBlockState::Best,
        Vec::new(),
        digest,
    );
    node.pool.maintain(ChainEvent::NewBestBlock { hash: best.hash(), tree_route: None }).await;
    (node, vector, best, state)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_ethereum_submission_returns_its_envelope_hash_only_after_native_admission() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (node, vector, _, _) = admitting(directory.path()).await;
    let raw = vector["envelope"].as_str().unwrap();
    for (input, message) in [
        ("0x".to_owned(), "transaction data is empty"),
        ("0xff".to_owned(), "decode transaction failed"),
        (format!("{raw}00"), "decode transaction failed"),
    ] {
        let answer = node.call("eth_sendRawTransaction", json!([input])).await;
        assert_eq!(answer["error"]["code"], -32603);
        assert_eq!(answer["error"]["message"], message);
    }
    let empty = node.call("eth_pendingTransactions", json!([])).await;
    assert_eq!(empty["result"], json!([]), "{empty}");
    let ws = crate::rpc::websocket(&node).await;
    let mut events = ws
        .subscribe::<Value, _>(
            "eth_subscribe",
            jsonrpsee::rpc_params!["newPendingTransactions"],
            "eth_unsubscribe",
        )
        .await
        .unwrap();
    let mut syncing = ws
        .subscribe::<Value, _>(
            "eth_subscribe",
            jsonrpsee::rpc_params!["syncing"],
            "eth_unsubscribe",
        )
        .await
        .unwrap();
    let synced =
        shukuzo_test_utils::wait::completed("the initial native sync status", syncing.next())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(synced, false);
    syncing.unsubscribe().await.unwrap();
    let new_filter = node.call("eth_newPendingTransactionFilter", json!([])).await;
    let filter_id = new_filter["result"].as_str().unwrap();
    let changes = node.call("eth_getFilterChanges", json!([filter_id])).await;
    assert_eq!(changes["result"], json!([]));
    let accepted = node.call("eth_sendRawTransaction", json!({"bytes":raw})).await;
    assert_eq!(accepted["result"], vector["transactionHash"], "{accepted}");
    let notified = shukuzo_test_utils::wait::completed(
        "the original Ethereum ready transaction",
        events.next(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(notified, vector["transactionHash"]);
    events.unsubscribe().await.unwrap();
    let pending = node.call("author_pendingExtrinsics", json!([])).await;
    assert_eq!(pending["result"], json!([vector["extrinsic"]]));
    let ethereum = node.call("eth_pendingTransactions", json!([])).await;
    let pending = ethereum["result"].as_array().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["hash"], vector["transactionHash"]);
    assert_eq!(pending[0]["from"], vector["sender"]);
    for field in ["blockHash", "blockNumber", "transactionIndex"] {
        assert_eq!(pending[0].get(field), Some(&Value::Null));
    }
    let by_hash = node.call("eth_getTransactionByHash", json!([vector["transactionHash"]])).await;
    assert_eq!(by_hash["result"], pending[0], "{by_hash}");
    let changes = node.call("eth_getFilterChanges", json!({"index":filter_id})).await;
    assert_eq!(changes["result"], json!([vector["transactionHash"]]), "{changes}");
    let changes = node.call("eth_getFilterChanges", json!([filter_id])).await;
    assert_eq!(changes["result"], json!([]));
    let removed = node.call("eth_uninstallFilter", json!([filter_id])).await;
    assert_eq!(removed["result"], true, "{removed}");
    let missing = node.call("eth_uninstallFilter", json!([filter_id])).await;
    assert_eq!(missing["error"]["code"], -32603);
    let duplicate = node.call("eth_sendRawTransaction", json!([raw])).await;
    assert_eq!(duplicate["error"]["message"], "already known");
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hashes_outside_the_kept_history_answer_from_the_pool_or_null() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (node, vector, best, mut state) = admitting(directory.path()).await;
    let hash = &vector["transactionHash"];
    let accepted = node.call("eth_sendRawTransaction", json!([vector["envelope"]])).await;
    assert_eq!(accepted["result"], *hash, "{accepted}");
    let pending = shukuzo_test_utils::wait::completed("the pooled Ethereum transaction", async {
        loop {
            let answer = node.call("eth_pendingTransactions", json!([])).await;
            if let Some(found) = answer["result"].get(0) {
                break found.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    // An Ethereum block without a Frontier digest leaves the hash index without a proof of
    // absence, as the blocks below a warp start do until they are fetched.
    let _ = node.import_block(
        &best,
        &mut state,
        Vec::new(),
        NewBlockState::Best,
        Vec::new(),
        Digest::default(),
    );
    let unknown = H256::repeat_byte(0xAB);
    for target in [Target::Block, Target::Transaction] {
        let found = lookup(&node.store, target, &unknown, Scope::Canonical).unwrap();
        assert_eq!(found, Lookup::Incomplete);
    }
    let by_hash = node.call("eth_getTransactionByHash", json!([hash])).await;
    assert_eq!(by_hash["result"], pending, "{by_hash}");
    for (method, params) in [
        ("eth_getTransactionReceipt", json!([hash])),
        ("eth_getTransactionByHash", json!([unknown])),
        ("eth_getTransactionReceipt", json!([unknown])),
    ] {
        let answer = node.call(method, params).await;
        assert_eq!(answer.get("result"), Some(&Value::Null), "{method} {answer}");
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_transaction_reports_the_missing_signer_before_chain_id_validation() {
    let vector: Value = serde_json::from_str(include_str!(
        "../../../../../vectors/finney/ethereum-signing-disabled.json"
    ))
    .unwrap();
    let code = generated::runtime_calls(
        &[("EthereumRuntimeRPCApi", 6)],
        &[("EthereumRuntimeRPCApi_chain_id", Vec::new(), 964_u64.encode())],
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start_code(directory.path(), code);
    let chain = node.call("eth_chainId", json!([])).await;
    assert_eq!(chain["result"], vector["chainId"]);
    assert_ne!(vector["params"][0]["chainId"], vector["chainId"]);
    let answer = node.call("eth_sendTransaction", vector["params"].clone()).await;
    assert_eq!(answer["error"], vector["shukuzo"]["error"], "{answer}");
    assert!(answer.get("result").is_none(), "{answer}");
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ethereum_manifest_matches_registered_methods() {
    let manifest: Value =
        serde_json::from_str(include_str!("../../../../../vectors/ethereum/manifest.json"))
            .unwrap();
    let expected: std::collections::BTreeSet<_> = manifest["methods"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["served"] == true)
        .map(|row| row["method"].as_str().unwrap())
        .collect();
    let directory = shukuzo_test_utils::directory::scratch();
    let node = crate::rpc::start(directory.path(), crate::rpc::genesis(), &["--sync=full"], None);
    let answer = node.call("rpc_methods", json!([])).await;
    let served = answer["result"]["methods"]
        .as_array()
        .unwrap()
        .iter()
        .map(|method| method.as_str().unwrap())
        .filter(|method| {
            ["eth_", "debug_", "net_", "web3_"].iter().any(|prefix| method.starts_with(prefix))
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(served, expected);
    assert!(!served.contains("eth_getProof"));
    node.shutdown().await;
}

/// The public Finney vectors run over the HTTP listener of a node with its real historical
/// runtime, including pending finalization, isolated gas probes and rollback after overrides.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simulation_serves_the_finney_vectors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _files_guard) = crate::committed::build(32).into_store();
    let (config, _) = crate::node::configuration(
        &shukuzo_test_support::slice::document(),
        directory.path(),
        &["--sync=full", "--reserved-only"],
        32,
    );
    let node = super::configured_store(config, store, crate::committed::chain(32).1.clone(), 2);
    let file: Value = serde_json::from_str(include_str!(
        "../../../../../vectors/finney/ethereum-simulation.json"
    ))
    .unwrap();
    for call in file["calls"].as_array().unwrap() {
        let reply = node.call(call["method"].as_str().unwrap(), call["params"].clone()).await;
        assert_eq!(reply.get("error"), call.get("error"), "{call}: {reply}");
        assert_eq!(reply.get("result"), call.get("result"), "{call}: {reply}");
    }
    node.shutdown().await;
}
