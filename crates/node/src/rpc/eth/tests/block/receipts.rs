use crate::rpc::eth::receipt::{LogInclusion, logs};
use crate::rpc::eth::tests::block::number::append;
use crate::rpc::eth::tests::block::{block, transaction, transactions};
use crate::rpc::eth::tests::read::{exports, import, import_state, plain};
use crate::rpc::eth::tests::{Native, invalid, native, raw_response, response, result};
use crate::rpc::state_metadata_module;
use core::sync::atomic::Ordering;
use ethereum::{
    BlockV0, BlockV3, EIP658ReceiptData, EnvelopedDecodable, EnvelopedEncodable, Log, ReceiptV0,
    ReceiptV4,
};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::Finalizer as _;
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use shukuzo_test_support::runtime;
use sp_core::{Bytes, H160, H256, U256};
use sp_runtime::DigestItem;
use sp_runtime::generic::BlockId;
use std::sync::Arc;

const METHOD: &str = "debug_getRawReceipts";
const API: &str = "EthereumRuntimeRPCApi_current_receipts";

fn code(seed: u8, version: u32, bytes: Vec<u8>) -> Vec<u8> {
    runtime::checking(&exports(seed, version), &[(API, Vec::new(), bytes)])
}

pub(crate) fn receipts(seed: u8) -> Vec<ReceiptV4> {
    let variants: [fn(EIP658ReceiptData) -> ReceiptV4; 4] =
        [ReceiptV4::Legacy, ReceiptV4::EIP2930, ReceiptV4::EIP1559, ReceiptV4::EIP7702];
    variants
        .into_iter()
        .enumerate()
        .map(|(index, variant)| {
            variant(EIP658ReceiptData {
                status_code: (index % 2) as u8,
                used_gas: (U256::from(1) << 72)
                    + U256::from(seed)
                    + U256::from((index + 1) * 21_000),
                logs_bloom: Default::default(),
                logs: vec![Log {
                    address: H160::repeat_byte(seed + index as u8),
                    topics: vec![H256::repeat_byte(seed), H256::repeat_byte(index as u8)],
                    data: vec![0, seed, index as u8],
                }],
            })
        })
        .collect()
}

fn current(node: &Native, at: H256) -> Vec<ReceiptV4> {
    let raw = plain(node, API, &[], at);
    Option::<Vec<ReceiptV4>>::decode_all(&mut &raw[..]).unwrap().unwrap()
}

fn expected(receipts: &[ReceiptV4]) -> Value {
    json!(
        receipts
            .iter()
            .map(|receipt| Bytes(EnvelopedEncodable::encode(receipt).to_vec()))
            .collect::<Vec<_>>()
    )
}

#[tokio::test]
async fn raw_receipts_match_runtime_envelopes_at_the_head_and_an_older_kept_block() {
    for version in 4..=6 {
        let node = native(false);
        let older = import(&node, code(1, version, Some(receipts(1)).encode()));
        let head = import(&node, code(2, version, Some(receipts(2)).encode()));
        node.client.finalize_block(older.hash(), None, true).unwrap();
        let earlier = expected(&current(&node, older.hash()));
        let committed = current(&node, head.hash());
        let latest = expected(&committed);
        assert_ne!(earlier, latest);
        for selector in [
            json!("latest"),
            json!(head.number),
            json!(head.number.to_string()),
            json!(format!("0x{:x}", head.number)),
            json!({"blockNumber":format!("0x{:x}",head.number)}),
        ] {
            assert_eq!(result(&node.module, METHOD, json!([selector])).await, latest);
        }
        for selector in [json!(older.number), json!("safe"), json!("finalized")] {
            assert_eq!(result(&node.module, METHOD, json!([selector])).await, earlier);
        }
        let answer = result(&node.module, METHOD, json!({"number":"latest"})).await;
        assert_eq!(answer, latest);
        let bytes: Vec<Bytes> = serde_json::from_value(answer).unwrap();
        assert_eq!(bytes.len(), 4);
        assert!(bytes[0].0[0] >= 0xC0);
        assert_eq!(bytes[1].0[0], 1);
        assert_eq!(bytes[2].0[0], 2);
        assert_eq!(bytes[3].0[0], 4);
        for (bytes, receipt) in bytes.iter().zip(&committed) {
            assert_eq!(<ReceiptV4 as EnvelopedDecodable>::decode(&bytes.0).unwrap(), *receipt);
        }
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
    }
}

#[tokio::test]
async fn raw_receipts_distinguish_an_authenticated_empty_set_from_missing_or_malformed_sources() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(Vec::<ReceiptV4>::new()).encode()));
    assert_eq!(result(&node.module, METHOD, json!(["latest"])).await, json!([]));
    let valid = Some(receipts(2)).encode();
    let mut trailing = valid.clone();
    trailing.push(0);
    for bytes in
        [None::<Vec<ReceiptV4>>.encode(), vec![2], valid[..valid.len() - 1].to_vec(), trailing]
    {
        let _ = import(&node, code(2, 6, bytes));
        let answer = response(&node.module, METHOD, json!(["latest"])).await;
        assert_eq!(answer["error"]["code"], -32603, "{answer}");
        assert!(answer.get("result").is_none());
    }
    let _ = import(&node, runtime::checking(&exports(3, 6), &[(API, vec![1], valid)]));
    let answer = response(&node.module, METHOD, json!(["latest"])).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(answer.get("result").is_none());
}

#[tokio::test]
async fn raw_receipts_convert_historical_roots_and_refuse_unknown_versions() {
    let legacy = ReceiptV0 {
        state_root: H256::repeat_byte(0x35),
        used_gas: 21_000.into(),
        logs_bloom: Default::default(),
        logs: Vec::new(),
    };
    let converted = ReceiptV4::Legacy(EIP658ReceiptData {
        status_code: 0x35,
        used_gas: legacy.used_gas,
        logs_bloom: legacy.logs_bloom,
        logs: Vec::new(),
    });
    for version in 1..=3 {
        let node = native(false);
        let state = import(&node, code(1, version, Some(vec![&legacy]).encode()));
        let raw = plain(&node, API, &[], state.hash());
        assert_eq!(raw, Some(vec![&legacy]).encode());
        let answer = result(&node.module, METHOD, json!(["latest"])).await;
        assert_eq!(answer, expected(core::slice::from_ref(&converted)));
    }
    let node = native(false);
    let _ = import(&node, code(1, 7, Some(receipts(1)).encode()));
    let answer = response(&node.module, METHOD, json!(["latest"])).await;
    assert_eq!(answer["error"]["code"], -32001, "{answer}");
    assert!(answer.get("result").is_none());
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 1);
    let node = native(false);
    let answer = response(&node.module, METHOD, json!(["latest"])).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(answer.get("result").is_none());
}

#[tokio::test]
async fn raw_receipts_share_named_runtime_answers_with_state_call() {
    let mut node = native(false);
    let head = import(&node, code(1, 6, Some(receipts(1)).encode()));
    let calls = node.calls();
    node.module.merge(state_metadata_module(calls).unwrap()).unwrap();
    for api in ["Core_version", API] {
        let raw = plain(&node, api, &[], head.hash());
        assert_eq!(
            result(&node.module, "state_call", json!([api, "0x", head.hash()])).await,
            json!(Bytes(raw))
        );
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    assert_eq!(
        result(&node.module, METHOD, json!(["latest"])).await,
        expected(&current(&node, head.hash()))
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn raw_receipts_require_kept_state_even_with_a_complete_block_digest_and_a_memo_hit() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(receipts(1)).encode()));
    let selected = append(&node, vec![DigestItem::Consensus(*b"fron", (2_u8, block(7)).encode())]);
    assert_eq!(
        result(&node.module, METHOD, json!([selected.number])).await,
        expected(&current(&node, selected.hash()))
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    let head = append(&node, Vec::new());
    node.client.finalize_block(head.hash(), None, true).unwrap();
    node.store.record_first_kept_test(head.number).unwrap();
    let _ = node.client.state_at(selected.hash()).unwrap_err();
    let answer = response(&node.module, METHOD, json!([selected.number])).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(answer.get("result").is_none());
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn raw_receipts_do_not_read_unrelated_block_digests() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(receipts(1)).encode()));
    let selected = append(&node, vec![DigestItem::Consensus(*b"fron", vec![u8::MAX])]);
    assert_eq!(
        result(&node.module, METHOD, json!([selected.number])).await,
        expected(&current(&node, selected.hash()))
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn raw_receipts_preserve_selector_validation_and_reference_height_errors() {
    let node = native(false);
    let head = import(&node, code(1, 6, Some(receipts(1)).encode()));
    assert_eq!(result(&node.module, METHOD, json!(["pending"])).await, json!([]));
    let answer =
        response(&node.module, METHOD, json!([{"blockHash":head.hash(),"requireCanonical":true}]))
            .await;
    assert_eq!(answer["error"], json!({"code":-32000,"message":"header not found"}));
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
async fn raw_receipts_admit_block_resolution_and_runtime_reads_with_one_serving_permit() {
    let node = native(false);
    let head = import(&node, code(1, 6, Some(receipts(1)).encode()));
    let expected = expected(&current(&node, head.hash()));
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
    let request = json!({"jsonrpc":"2.0","id":1,"method":METHOD,"params":["latest"]});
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
    assert_eq!(answer["result"], expected, "{answer}");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    assert_eq!(node.pool.available_permits(), 1);
    let answer =
        crate::rpc::eth::tests::waiting_http(address, &request, &node.pool, &registry).await;
    assert_eq!(answer["result"], expected, "{answer}");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    assert_eq!(node.pool.available_permits(), 1);
    drop((server, methods));
}

#[tokio::test]
async fn logs_keep_block_and_transaction_indices_when_a_receipt_has_no_logs() {
    let node = native(false);
    let block = super::raw::typed(1);
    let mut original = receipts(1);
    let ReceiptV4::Legacy(first) = &mut original[0] else { unreachable!() };
    let extra = first.logs[0].clone();
    first.logs.push(extra);
    let ReceiptV4::EIP2930(second) = &mut original[1] else { unreachable!() };
    second.logs.clear();
    let head = import(
        &node,
        runtime::checking(
            &exports(1, 6),
            &[
                ("EthereumRuntimeRPCApi_current_block", Vec::new(), Some(&block).encode()),
                (API, Vec::new(), Some(original).encode()),
            ],
        ),
    );
    let calls = node.calls();
    let mut values = Vec::new();
    logs(&calls, &jsonrpsee::Extensions::new(), &head.hash(), |log| {
        values.push(log.json(LogInclusion::Included));
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(values.len(), 4);
    for (value, (tx, first, local)) in
        values.iter().zip([(0, 0, 0), (0, 1, 1), (2, 2, 0), (3, 3, 0)])
    {
        assert_eq!(value["blockHash"], json!(block.header.hash()));
        assert_eq!(value["blockNumber"], json!(block.header.number));
        assert_eq!(value["transactionHash"], json!(block.transactions[tx].hash()));
        assert_eq!(value["transactionIndex"], json!(U256::from(tx)));
        assert_eq!(value["logIndex"], json!(U256::from(first)));
        assert_eq!(value["transactionLogIndex"], json!(U256::from(local)));
        assert_eq!(value["removed"], false);
    }
}

#[tokio::test]
async fn formatted_and_raw_receipts_convert_a_v0_root_to_status() {
    let mut root = H256::repeat_byte(0xAB);
    root.0[31] = 1;
    let old = ReceiptV0 {
        state_root: root,
        used_gas: U256::from(21_000),
        logs_bloom: Default::default(),
        logs: Vec::new(),
    };
    let converted = ReceiptV4::Legacy(EIP658ReceiptData {
        status_code: 1,
        used_gas: old.used_gas,
        logs_bloom: old.logs_bloom,
        logs: Vec::new(),
    });
    let original =
        BlockV0 { header: block(1).header, transactions: vec![transaction(1)], ommers: Vec::new() };
    let block = BlockV3::from(original.clone());
    let hash = block.transactions[0].hash();
    for version in 1..=3 {
        let node = native(false);
        let current = if version == 1 { Some(&original).encode() } else { Some(&block).encode() };
        let code = runtime::checking(
            &exports(1, version),
            &[
                (API, Vec::new(), Some(vec![&old]).encode()),
                ("EthereumRuntimeRPCApi_current_block", Vec::new(), current),
                (
                    "EthereumRuntimeRPCApi_current_transaction_statuses",
                    Vec::new(),
                    Some(transactions::statuses(1, &block)).encode(),
                ),
                ("EthereumRuntimeRPCApi_gas_price", Vec::new(), U256::from(7).encode()),
            ],
        );
        let parent = import(&node, code.clone());
        let selected = import_state(
            &node,
            &parent,
            code,
            vec![DigestItem::Consensus(*b"fron", (1_u8, block.header.hash(), vec![hash]).encode())],
        );
        let receipt = result(&node.module, "eth_getTransactionReceipt", json!([hash])).await;
        assert_eq!(receipt["status"], "0x1", "API {version}: {receipt}");
        assert!(receipt.get("root").is_none(), "API {version}: {receipt}");
        assert_eq!(receipt["gasUsed"], "0x5208");
        let receipts = result(&node.module, "eth_getBlockReceipts", json!([selected.number])).await;
        assert_eq!(receipts, json!([receipt]));
        let raw = result(&node.module, METHOD, json!([selected.number])).await;
        assert_eq!(raw, expected(core::slice::from_ref(&converted)));
    }
}
