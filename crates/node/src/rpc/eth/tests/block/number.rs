use crate::rpc::eth::tests::block::{block, code, transaction};
use crate::rpc::eth::tests::read::{exports, import, import_state, plain};
use crate::rpc::eth::tests::{Native, invalid, native, raw_response, response, result};
use core::sync::atomic::Ordering;
use ethereum::{BlockV0, BlockV3, PartialHeader, TransactionV3};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::{Finalizer as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_core::block::{Block, Header};
use shukuzo_test_support::{history, runtime};
use sp_core::{H256, U256};
use sp_runtime::DigestItem;
use sp_runtime::generic::BlockId;
use std::sync::Arc;

const METHOD: &str = "eth_getBlockTransactionCountByNumber";

pub(crate) fn populated(seed: u8, count: u64) -> BlockV3 {
    BlockV3::new(
        PartialHeader::from(block(seed).header),
        (0..count).map(|nonce| TransactionV3::Legacy(transaction(nonce))).collect(),
        Vec::new(),
    )
}

fn expected(node: &Native, hash: H256) -> Value {
    let raw = plain(node, "EthereumRuntimeRPCApi_current_block", &[], hash);
    let block = Option::<BlockV3>::decode_all(&mut &raw[..]).unwrap().unwrap();
    json!(format!("0x{:x}", block.transactions.len()))
}

pub(crate) fn append(node: &Native, logs: Vec<DigestItem>) -> Header {
    let parent = node.client.header(node.client.info().best_hash).unwrap().unwrap();
    let mut header = history::child(&parent, parent.state_root);
    header.digest.logs = logs;
    let mut operation = node.store.begin_operation().unwrap();
    node.store.begin_state_operation(&mut operation, parent.hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    node.store.commit_operation(operation).unwrap();
    header
}

#[tokio::test]
async fn count_matches_runtime_at_the_head_and_an_older_kept_block() {
    let node = native(false);
    let older = import(&node, code(1, 6, Some(populated(1, 4)).encode()));
    let head = import(&node, code(2, 6, Some(populated(2, 17)).encode()));
    node.client.finalize_block(older.hash(), None, true).unwrap();
    let earlier = expected(&node, older.hash());
    let latest = expected(&node, head.hash());
    assert_eq!(earlier, "0x4");
    assert_eq!(latest, "0x11");
    for selector in [
        json!("latest"),
        json!(head.number),
        json!(head.number.to_string()),
        json!(format!("0x{:x}", head.number)),
        json!({"blockNumber":format!("0x{:x}",head.number)}),
    ] {
        assert_eq!(result(&node.module, METHOD, json!([selector])).await, latest);
    }
    for selector in [
        json!(older.number),
        json!(format!("0x{:x}", older.number)),
        json!("safe"),
        json!("finalized"),
    ] {
        assert_eq!(result(&node.module, METHOD, json!([selector])).await, earlier);
    }
    assert_eq!(result(&node.module, METHOD, json!({"number_or_hash":"latest"})).await, latest);
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
    let _ = result(&node.module, "eth_coinbase", json!([])).await;
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn count_decodes_the_original_block_without_tagged_transactions() {
    let node = native(false);
    let original = BlockV0 {
        header: block(3).header,
        transactions: (0..3).map(transaction).collect(),
        ommers: Vec::new(),
    };
    let head = import(&node, code(3, 1, Some(original).encode()));
    let raw = plain(&node, "EthereumRuntimeRPCApi_current_block", &[], head.hash());
    let original = Option::<BlockV0>::decode_all(&mut &raw[..]).unwrap().unwrap();
    assert_eq!(
        result(&node.module, METHOD, json!([head.number])).await,
        json!(format!("0x{:x}", original.transactions.len()))
    );
}

#[tokio::test]
async fn count_distinguishes_absent_empty_and_malformed_runtime_blocks() {
    let node = native(false);
    let _ = import(&node, code(1, 6, None::<BlockV3>.encode()));
    assert_eq!(result(&node.module, METHOD, json!(["latest"])).await, Value::Null);
    let valid = Some(populated(2, 0)).encode();
    let _ = import(&node, code(2, 6, valid.clone()));
    assert_eq!(result(&node.module, METHOD, json!(["latest"])).await, "0x0");
    let mut trailing = valid.clone();
    trailing.push(0);
    for bytes in [valid[..valid.len() - 1].to_vec(), trailing] {
        let _ = import(&node, code(3, 6, bytes));
        let answer = response(&node.module, METHOD, json!(["latest"])).await;
        assert_eq!(answer["error"]["code"], -32603, "{answer}");
        assert!(answer.get("result").is_none());
    }
}

#[tokio::test]
async fn count_uses_complete_digests_below_the_state_window_without_runtime_calls() {
    let node = native(false);
    let block = populated(1, 17);
    let _ = import(&node, code(1, 6, Some(block.clone()).encode()));
    for (log, count) in [
        (
            DigestItem::Consensus(
                *b"fron",
                (1_u8, H256::repeat_byte(3), vec![H256::repeat_byte(4); 17]).encode(),
            ),
            "0x11",
        ),
        (DigestItem::Consensus(*b"fron", (2_u8, &block).encode()), "0x11"),
        (DigestItem::PreRuntime(*b"fron", (3_u8, &block).encode()), "0x11"),
        (
            DigestItem::Consensus(
                *b"fron",
                (1_u8, H256::repeat_byte(3), Vec::<H256>::new()).encode(),
            ),
            "0x0",
        ),
    ] {
        let selected = append(&node, vec![log]);
        let head = append(&node, Vec::new());
        node.client.finalize_block(head.hash(), None, true).unwrap();
        node.store.record_first_kept_test(head.number).unwrap();
        let _ = node.client.state_at(selected.hash()).unwrap_err();
        assert_eq!(result(&node.module, METHOD, json!([selected.number])).await, count);
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn count_requires_kept_state_for_a_hash_only_digest_even_after_a_memo_hit() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(populated(1, 17)).encode()));
    let selected =
        append(&node, vec![DigestItem::Consensus(*b"fron", (3_u8, H256::repeat_byte(7)).encode())]);
    assert_eq!(result(&node.module, METHOD, json!([selected.number])).await, "0x11");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    let head = append(&node, Vec::new());
    node.client.finalize_block(head.hash(), None, true).unwrap();
    node.store.record_first_kept_test(head.number).unwrap();
    let answer = response(&node.module, METHOD, json!([selected.number])).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(answer.get("result").is_none());
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn count_rejects_malformed_or_ambiguous_digests_without_runtime_substitution() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(populated(1, 17)).encode()));
    let valid = (1_u8, H256::repeat_byte(3), vec![H256::repeat_byte(4); 17]).encode();
    let mut trailing = valid.clone();
    trailing.push(0);
    for logs in [
        vec![DigestItem::Consensus(*b"fron", valid[..valid.len() - 1].to_vec())],
        vec![DigestItem::Consensus(*b"fron", trailing)],
        vec![DigestItem::Consensus(*b"fron", vec![0])],
        vec![
            DigestItem::Consensus(*b"fron", valid),
            DigestItem::Consensus(*b"fron", (3_u8, H256::repeat_byte(5)).encode()),
        ],
    ] {
        let selected = append(&node, logs);
        let answer = response(&node.module, METHOD, json!([selected.number])).await;
        assert_eq!(answer["error"]["code"], -32603, "{answer}");
        assert!(answer.get("result").is_none());
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn count_preserves_selector_forms_and_reference_height_errors() {
    let node = native(false);
    let head = import(&node, code(1, 6, Some(populated(1, 17)).encode()));
    let pending = response(&node.module, METHOD, json!(["pending"])).await;
    assert_eq!(pending.get("result"), Some(&json!("0x0")));
    assert!(pending.get("error").is_none());
    let answer =
        response(&node.module, METHOD, json!([{"blockHash":head.hash(),"requireCanonical":true}]))
            .await;
    assert_eq!(answer["error"], json!({"code":-32000,"message":"header not found"}));
    assert!(answer.get("result").is_none());
    for selector in [json!(u64::MAX), json!("0x100000000"), json!(-1)] {
        invalid(&node.module, METHOD, json!([selector])).await;
    }
    invalid(&node.module, METHOD, json!([])).await;
    let future = BlockId::<Block>::Number(head.number + 1);
    let answer = response(&node.module, METHOD, json!([head.number + 1])).await;
    assert_eq!(
        answer["error"],
        json!({"code":-32603,"message":format!("Expect block number from id: {future}")})
    );
    for selector in [
        r#"{"blockNumber":"invalid","blockNumber":"0x2"}"#,
        r#"{"$serde_json::private::Number":"2"}"#,
    ] {
        let request =
            format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{METHOD}","params":[{selector}]}}"#);
        let answer = raw_response(&node.module, &request).await;
        assert_eq!(answer["error"]["code"], -32602, "{answer}");
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn count_admits_header_and_runtime_reads_with_one_serving_permit() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(populated(1, 17)).encode()));
    let complete = append(
        &node,
        vec![DigestItem::Consensus(
            *b"fron",
            (1_u8, H256::repeat_byte(3), vec![H256::repeat_byte(4); 17]).encode(),
        )],
    );
    let configuration = crate::rpc::server::tests::configuration();
    let handle = tokio::runtime::Handle::current();
    let registry = substrate_prometheus_endpoint::Registry::new();
    let (server, methods) = crate::rpc::server::start(
        &Arc::downgrade(&node.store),
        crate::rpc::server::bind(&configuration, &handle).unwrap(),
        Some(&registry),
        &handle,
        node.module.clone(),
        Vec::new(),
        None,
        Arc::clone(&node.pool),
        1,
        crate::sockets::FIRST_REQUEST,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    for (selector, executions) in [(json!(complete.number), 0), (json!("latest"), 2)] {
        if executions != 0 {
            let _ = append(&node, Vec::new());
        }
        let request = json!({"jsonrpc":"2.0","id":1,"method":METHOD,"params":[selector]});
        let answer = tokio::time::timeout(
            crate::rpc::eth::tests::ANSWER,
            crate::rpc::server::tests::http(
                address,
                http::Method::POST,
                "/",
                &address.to_string(),
                bytes::Bytes::from(request.to_string()),
            ),
        )
        .await
        .unwrap();
        assert_eq!(answer.status(), http::StatusCode::OK);
        let answer: Value = serde_json::from_slice(answer.body()).unwrap();
        assert_eq!(answer["result"], "0x11", "{answer}");
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), executions);
        assert_eq!(node.pool.available_permits(), 1);
    }
    let request = json!({"jsonrpc":"2.0","id":1,"method":METHOD,"params":[complete.number]});
    let answer =
        crate::rpc::eth::tests::waiting_http(address, &request, &node.pool, &registry).await;
    assert_eq!(answer["result"], "0x11", "{answer}");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    assert_eq!(node.pool.available_permits(), 1);
    drop((server, methods));
}

#[tokio::test]
async fn hash_lookup_verifies_candidates_across_finality_and_refuses_duplicate_occurrences() {
    let node = native(false);
    let first_hash = H256::from_low_u64_be(1);
    let collision = H256::from_low_u64_be(2);
    let log = |hash: H256, count: usize| {
        DigestItem::Consensus(*b"fron", (1_u8, hash, vec![H256::repeat_byte(3); count]).encode())
    };
    let first = append(&node, vec![log(first_hash, 2)]);
    let second = append(&node, vec![log(collision, 3)]);
    let method = "eth_getBlockTransactionCountByHash";
    assert_eq!(result(&node.module, method, json!([first_hash])).await, json!("0x2"));
    node.client.finalize_block(second.hash(), None, true).unwrap();
    assert_eq!(result(&node.module, method, json!([collision])).await, json!("0x3"));
    assert_eq!(result(&node.module, method, json!([first_hash])).await, json!("0x2"));
    assert_ne!(first.hash(), first_hash);
    let _ = append(&node, vec![log(first_hash, 4)]);
    let answer = response(&node.module, method, json!([first_hash])).await;
    assert!(answer["error"]["message"].as_str().unwrap().contains("multiple"));
}

#[tokio::test]
async fn api_v1_block_base_fee_uses_the_parent_for_both_selectors() {
    let node = native(false);
    let block = BlockV0 { header: block(1).header, transactions: Vec::new(), ommers: Vec::new() };
    let code = |quote: u64| {
        runtime::checking(
            &exports(1, 1),
            &[
                ("EthereumRuntimeRPCApi_current_block", Vec::new(), Some(&block).encode()),
                ("EthereumRuntimeRPCApi_gas_price", Vec::new(), U256::from(quote).encode()),
            ],
        )
    };
    let parent = import(&node, code(9));
    let hash = block.header.hash();
    let selected = import_state(
        &node,
        &parent,
        code(11),
        vec![DigestItem::Consensus(*b"fron", (1_u8, hash, Vec::<H256>::new()).encode())],
    );
    let by_number =
        result(&node.module, "eth_getBlockByNumber", json!([selected.number, false])).await;
    assert_eq!(by_number["baseFeePerGas"], "0x9");
    let by_hash = result(&node.module, "eth_getBlockByHash", json!([hash, false])).await;
    assert_eq!(by_hash, by_number);
}
