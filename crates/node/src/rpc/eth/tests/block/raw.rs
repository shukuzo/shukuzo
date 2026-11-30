use crate::rpc::eth::tests::block::number::append;
use crate::rpc::eth::tests::block::{block, code, transaction};
use crate::rpc::eth::tests::read::{import, plain};
use crate::rpc::eth::tests::{Native, invalid, native, raw_response, response, result};
use core::sync::atomic::Ordering;
use ethereum::eip2930::{MalleableTransactionSignature, TransactionSignature};
use ethereum::{
    AccessListItem, AuthorizationListItem, BlockV0, BlockV3, EIP1559Transaction,
    EIP2930Transaction, EIP7702Transaction, PartialHeader, TransactionAction, TransactionV3,
};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::{Finalizer as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use sp_core::{Bytes, H160, H256};
use sp_runtime::DigestItem;
use sp_runtime::generic::BlockId;
use std::sync::Arc;

const HEADER: &str = "debug_getRawHeader";
const BLOCK: &str = "debug_getRawBlock";

fn current(node: &Native, at: H256) -> BlockV3 {
    let raw = plain(node, "EthereumRuntimeRPCApi_current_block", &[], at);
    Option::<BlockV3>::decode_all(&mut &raw[..]).unwrap().unwrap()
}

pub(crate) fn typed(seed: u8) -> BlockV3 {
    let signature =
        TransactionSignature::new(true, H256::from_low_u64_be(1), H256::from_low_u64_be(2))
            .unwrap();
    let access_list = vec![AccessListItem {
        address: H160::repeat_byte(seed),
        storage_keys: vec![H256::repeat_byte(seed)],
    }];
    BlockV3::new(
        PartialHeader::from(block(seed).header),
        vec![
            TransactionV3::Legacy(transaction(u64::from(seed))),
            TransactionV3::EIP2930(EIP2930Transaction {
                chain_id: 945,
                nonce: u64::from(seed).into(),
                gas_price: 10.into(),
                gas_limit: 30_000.into(),
                action: TransactionAction::Create,
                value: 7.into(),
                input: vec![0x60, seed],
                access_list: access_list.clone(),
                signature: signature.clone(),
            }),
            TransactionV3::EIP1559(EIP1559Transaction {
                chain_id: 945,
                nonce: u64::from(seed).into(),
                max_priority_fee_per_gas: 2.into(),
                max_fee_per_gas: 20.into(),
                gas_limit: 40_000.into(),
                action: TransactionAction::Call(H160::repeat_byte(seed)),
                value: 8.into(),
                input: vec![0x61, seed],
                access_list: access_list.clone(),
                signature: signature.clone(),
            }),
            TransactionV3::EIP7702(EIP7702Transaction {
                chain_id: 945,
                nonce: u64::from(seed).into(),
                max_priority_fee_per_gas: 3.into(),
                max_fee_per_gas: 30.into(),
                gas_limit: 50_000.into(),
                destination: TransactionAction::Call(H160::repeat_byte(seed)),
                value: 9.into(),
                data: vec![0x62, seed],
                access_list,
                authorization_list: vec![AuthorizationListItem {
                    chain_id: 945,
                    address: H160::repeat_byte(seed ^ 0x11),
                    nonce: 4.into(),
                    signature: MalleableTransactionSignature {
                        odd_y_parity: true,
                        r: H256::from_low_u64_be(1),
                        s: H256::from_low_u64_be(2),
                    },
                }],
                signature,
            }),
        ],
        Vec::new(),
    )
}

#[tokio::test]
async fn header_matches_runtime_rlp_at_the_head_and_an_older_kept_block() {
    let node = native(false);
    let older = import(&node, code(1, 6, Some(block(1)).encode()));
    let head = import(&node, code(2, 6, Some(block(2)).encode()));
    node.client.finalize_block(older.hash(), None, true).unwrap();
    let earlier = json!(Bytes(rlp::encode(&current(&node, older.hash()).header).to_vec()));
    let latest = json!(Bytes(rlp::encode(&current(&node, head.hash()).header).to_vec()));
    assert_ne!(earlier, latest);
    for selector in [
        json!("latest"),
        json!(head.number),
        json!(head.number.to_string()),
        json!(format!("0x{:x}", head.number)),
        json!({"blockNumber":format!("0x{:x}",head.number)}),
    ] {
        assert_eq!(result(&node.module, HEADER, json!([selector])).await, latest);
    }
    for selector in [json!(older.number), json!("safe"), json!("finalized")] {
        assert_eq!(result(&node.module, HEADER, json!([selector])).await, earlier);
    }
    assert_eq!(result(&node.module, HEADER, json!({"number":"latest"})).await, latest);
    let bytes: Bytes = serde_json::from_value(latest).unwrap();
    let decoded: ethereum::Header = rlp::decode(&bytes.0).unwrap();
    assert_eq!(decoded.state_root, block(2).header.state_root);
    assert_ne!(decoded.state_root, head.state_root);
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
    let _ = result(&node.module, "eth_coinbase", json!([])).await;
    let _ = result(&node.module, "eth_getBlockTransactionCountByNumber", json!(["latest"])).await;
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn block_matches_runtime_rlp_and_envelopes_at_the_head_and_an_older_kept_block() {
    let node = native(false);
    let older = import(&node, code(1, 6, Some(typed(1)).encode()));
    let head = import(&node, code(2, 6, Some(typed(2)).encode()));
    node.client.finalize_block(older.hash(), None, true).unwrap();
    let earlier = json!(Bytes(rlp::encode(&current(&node, older.hash())).to_vec()));
    let committed = current(&node, head.hash());
    let latest = json!(Bytes(rlp::encode(&committed).to_vec()));
    assert_ne!(earlier, latest);
    for selector in [
        json!("latest"),
        json!(head.number),
        json!(head.number.to_string()),
        json!(format!("0x{:x}", head.number)),
        json!({"blockNumber":format!("0x{:x}",head.number)}),
    ] {
        assert_eq!(result(&node.module, BLOCK, json!([selector])).await, latest);
    }
    for selector in [json!(older.number), json!("safe"), json!("finalized")] {
        assert_eq!(result(&node.module, BLOCK, json!([selector])).await, earlier);
    }
    let answer = result(&node.module, BLOCK, json!({"number":"latest"})).await;
    assert_eq!(answer, latest);
    let bytes: Bytes = serde_json::from_value(answer).unwrap();
    let decoded: BlockV3 = rlp::decode(&bytes.0).unwrap();
    assert_eq!(decoded, committed);
    assert_eq!(decoded.transactions.len(), 4);
    assert_ne!(decoded.header.state_root, head.state_root);
    let envelopes: Vec<Vec<u8>> = rlp::Rlp::new(&bytes.0).list_at(1).unwrap();
    assert!(envelopes[0][0] >= 0xC0);
    assert_eq!(envelopes[1][0], 1);
    assert_eq!(envelopes[2][0], 2);
    assert_eq!(envelopes[3][0], 4);
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
    assert_eq!(
        result(&node.module, HEADER, json!(["latest"])).await,
        json!(Bytes(rlp::encode(&committed.header).to_vec()))
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn reads_decode_the_original_runtime_block_encoding() {
    let node = native(false);
    let original =
        BlockV0 { header: block(3).header, transactions: vec![transaction(7)], ommers: Vec::new() };
    let head = import(&node, code(3, 1, Some(original).encode()));
    let raw = plain(&node, "EthereumRuntimeRPCApi_current_block", &[], head.hash());
    let original = Option::<BlockV0>::decode_all(&mut &raw[..]).unwrap().unwrap();
    assert_eq!(original.transactions.len(), 1);
    for (method, expected) in [
        (HEADER, json!(Bytes(rlp::encode(&original.header).to_vec()))),
        (BLOCK, json!(Bytes(rlp::encode(&original).to_vec()))),
    ] {
        assert_eq!(result(&node.module, method, json!([head.number])).await, expected);
    }
}

#[tokio::test]
async fn reads_use_post_block_digests_below_the_state_window_without_runtime_calls() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(block(1)).encode()));
    let bytes = (2_u8, typed(4)).encode();
    let committed = BlockV3::decode_all(&mut &bytes[1..]).unwrap();
    let selected = append(&node, vec![DigestItem::Consensus(*b"fron", bytes)]);
    let head = append(&node, Vec::new());
    node.client.finalize_block(head.hash(), None, true).unwrap();
    node.store.record_first_kept_test(head.number).unwrap();
    let _ = node.client.state_at(selected.hash()).unwrap_err();
    for (method, expected) in [
        (HEADER, json!(Bytes(rlp::encode(&committed.header).to_vec()))),
        (BLOCK, json!(Bytes(rlp::encode(&committed).to_vec()))),
    ] {
        assert_eq!(result(&node.module, method, json!([selected.number])).await, expected);
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn reads_take_pre_block_headers_from_finalized_runtime_output() {
    for transactions in [false, true] {
        let node = native(false);
        let mut committed = if transactions { typed(2) } else { block(2) };
        committed.header.number = (node.client.info().best_number + 2).into();
        let mut supplied = committed.clone();
        supplied.header.number = 999.into();
        supplied.header.state_root = H256::repeat_byte(0xFF);
        supplied.header.receipts_root = H256::repeat_byte(0xFE);
        let _ = import(&node, code(2, 6, Some(&committed).encode()));
        let selected =
            append(&node, vec![DigestItem::PreRuntime(*b"fron", (3_u8, &supplied).encode())]);
        let finalized = current(&node, selected.hash());
        assert_eq!(finalized.header.number, selected.number.into());
        assert_ne!(finalized.header.hash(), supplied.header.hash());
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
        for (method, expected) in [
            (HEADER, json!(Bytes(rlp::encode(&finalized.header).to_vec()))),
            (BLOCK, json!(Bytes(rlp::encode(&finalized).to_vec()))),
        ] {
            assert_eq!(result(&node.module, method, json!([selected.number])).await, expected);
        }
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
        let head = append(&node, Vec::new());
        node.client.finalize_block(head.hash(), None, true).unwrap();
        node.store.record_first_kept_test(head.number).unwrap();
        for method in [HEADER, BLOCK] {
            let answer = response(&node.module, method, json!([selected.number])).await;
            assert_eq!(answer["error"]["code"], -32603, "{answer}");
            assert!(answer.get("result").is_none());
        }
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    }
}

#[tokio::test]
async fn reads_require_kept_state_for_digest_hashes_even_after_a_memo_hit() {
    for bytes in [
        (1_u8, H256::repeat_byte(3), vec![H256::repeat_byte(4); 2]).encode(),
        (3_u8, H256::repeat_byte(7)).encode(),
    ] {
        let node = native(false);
        let _ = import(&node, code(1, 6, Some(block(1)).encode()));
        let selected = append(&node, vec![DigestItem::Consensus(*b"fron", bytes)]);
        let expected = current(&node, selected.hash());
        for (method, expected) in [
            (HEADER, json!(Bytes(rlp::encode(&expected.header).to_vec()))),
            (BLOCK, json!(Bytes(rlp::encode(&expected).to_vec()))),
        ] {
            assert_eq!(result(&node.module, method, json!([selected.number])).await, expected);
        }
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
        let head = append(&node, Vec::new());
        node.client.finalize_block(head.hash(), None, true).unwrap();
        node.store.record_first_kept_test(head.number).unwrap();
        for method in [HEADER, BLOCK] {
            let answer = response(&node.module, method, json!([selected.number])).await;
            assert_eq!(answer["error"]["code"], -32603, "{answer}");
            assert!(answer.get("result").is_none());
        }
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    }
}

#[tokio::test]
async fn reads_preserve_absence_and_refuse_invalid_runtime_answers() {
    let node = native(false);
    let _ = import(&node, code(1, 6, None::<BlockV3>.encode()));
    for method in [HEADER, BLOCK] {
        assert_eq!(result(&node.module, method, json!(["latest"])).await, Value::Null);
    }
    let valid = Some(block(2)).encode();
    let _ = import(&node, code(2, 6, valid.clone()));
    for (method, expected) in [
        (HEADER, json!(Bytes(rlp::encode(&block(2).header).to_vec()))),
        (BLOCK, json!(Bytes(rlp::encode(&block(2)).to_vec()))),
    ] {
        assert_eq!(result(&node.module, method, json!(["latest"])).await, expected);
    }
    let mut trailing = valid.clone();
    trailing.push(0);
    for bytes in [vec![2], valid[..valid.len() - 1].to_vec(), trailing] {
        let _ = import(&node, code(2, 6, bytes));
        for method in [HEADER, BLOCK] {
            let answer = response(&node.module, method, json!(["latest"])).await;
            assert_eq!(answer["error"]["code"], -32603, "{answer}");
            assert!(answer.get("result").is_none());
        }
    }
    let _ = import(&node, code(3, 7, valid));
    for method in [HEADER, BLOCK] {
        let answer = response(&node.module, method, json!(["latest"])).await;
        assert_eq!(answer["error"]["code"], -32001, "{answer}");
        assert!(answer.get("result").is_none());
    }
}

#[tokio::test]
async fn reads_reject_malformed_or_ambiguous_digests_without_runtime_substitution() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(block(1)).encode()));
    let valid = (2_u8, block(4)).encode();
    let mut trailing = valid.clone();
    trailing.push(0);
    for logs in [
        vec![DigestItem::Consensus(*b"fron", valid[..valid.len() - 1].to_vec())],
        vec![DigestItem::Consensus(*b"fron", trailing)],
        vec![DigestItem::Consensus(*b"fron", vec![0])],
        vec![
            DigestItem::Consensus(*b"fron", valid),
            DigestItem::PreRuntime(*b"fron", (3_u8, block(5)).encode()),
        ],
    ] {
        let selected = append(&node, logs);
        for method in [HEADER, BLOCK] {
            let answer = response(&node.module, method, json!([selected.number])).await;
            assert_eq!(answer["error"]["code"], -32603, "{answer}");
            assert!(answer.get("result").is_none());
        }
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn reads_preserve_selector_validation_and_reference_height_errors() {
    let node = native(false);
    let head = import(&node, code(1, 6, Some(block(1)).encode()));
    for method in [HEADER, BLOCK] {
        assert_eq!(result(&node.module, method, json!(["pending"])).await, Value::Null);
        let answer = response(
            &node.module,
            method,
            json!([{"blockHash":head.hash(),"requireCanonical":true}]),
        )
        .await;
        assert_eq!(answer["error"], json!({"code":-32000,"message":"header not found"}));
        for selector in [json!(u64::MAX), json!("0x100000000"), json!(-1)] {
            invalid(&node.module, method, json!([selector])).await;
        }
        invalid(&node.module, method, json!([])).await;
        let future = BlockId::<Block>::Number(head.number + 1);
        let answer = response(&node.module, method, json!([head.number + 1])).await;
        assert_eq!(
            answer["error"],
            json!({"code":-32603,"message":format!("Expect block number from id: {future}")})
        );
        for selector in [
            r#"{"blockNumber":"invalid","blockNumber":"0x2"}"#,
            r#"{"$serde_json::private::Number":"2"}"#,
        ] {
            let request =
                format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":[{selector}]}}"#);
            let answer = raw_response(&node.module, &request).await;
            assert_eq!(answer["error"]["code"], -32602, "{answer}");
        }
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn reads_admit_digest_and_runtime_reads_with_one_serving_permit() {
    for (method, header) in [(HEADER, true), (BLOCK, false)] {
        let node = native(false);
        let head = import(&node, code(1, 6, Some(typed(1)).encode()));
        let encode = |block: &BlockV3| {
            if header { rlp::encode(&block.header).to_vec() } else { rlp::encode(block).to_vec() }
        };
        let runtime = json!(Bytes(encode(&current(&node, head.hash()))));
        let committed = typed(4);
        let encoded = json!(Bytes(encode(&committed)));
        let complete =
            append(&node, vec![DigestItem::Consensus(*b"fron", (2_u8, committed).encode())]);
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
        for (selector, expected, executions) in
            [(json!(complete.number), encoded.clone(), 0), (json!("latest"), runtime, 2)]
        {
            if executions != 0 {
                let _ = append(&node, Vec::new());
            }
            let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":[selector]});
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
            assert_eq!(node.memo.executions().load(Ordering::Relaxed), executions);
            assert_eq!(node.pool.available_permits(), 1);
        }
        let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":[complete.number]});
        let answer =
            crate::rpc::eth::tests::waiting_http(address, &request, &node.pool, &registry).await;
        assert_eq!(answer["result"], encoded, "{answer}");
        assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
        assert_eq!(node.pool.available_permits(), 1);
        drop((server, methods));
    }
}

#[tokio::test]
async fn native_header_notification_uses_seconds_and_the_original_ethereum_hash() {
    let node = native(false);
    let block = typed(5);
    let head = import(&node, code(1, 6, Some(&block).encode()));
    let calls = node.calls();
    let ext = jsonrpsee::Extensions::new();
    let header = crate::rpc::eth::block::header(&calls, &ext, &head.hash()).await.unwrap();
    let hash = crate::rpc::eth::block::ethereum_hash(&calls, &ext, &head.hash()).await.unwrap();
    assert_eq!(hash, block.header.hash());
    assert_eq!(header["hash"], json!(hash));
    assert_eq!(header["timestamp"], json!(sp_core::U256::from(block.header.timestamp / 1000)));
    assert_eq!(header["size"], json!(sp_core::U256::from(rlp::encode(&block.header).len())));
}
