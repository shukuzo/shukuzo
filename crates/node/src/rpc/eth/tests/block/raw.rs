use std::sync::Arc;

use ethereum::eip2930::{MalleableTransactionSignature, TransactionSignature};
use ethereum::{
    AccessListItem, AuthorizationListItem, BlockV3, EIP1559Transaction, EIP2930Transaction,
    EIP7702Transaction, PartialHeader, TransactionAction, TransactionV3,
};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::{Finalizer as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use sp_core::{Bytes, H256};
use sp_runtime::DigestItem;
use sp_runtime::generic::BlockId;

use crate::rpc::eth::tests::block::{self, number, receipts, transactions};
use crate::rpc::eth::tests::{self, Native};

const HEADER: &str = "debug_getRawHeader";
const BLOCK: &str = "debug_getRawBlock";

fn current(node: &Native, at: H256) -> BlockV3 {
    let raw = tests::read::stored(node, &shukuzo_core::block::ethereum::CURRENT_BLOCK, at).unwrap();
    BlockV3::decode_all(&mut &raw[..]).unwrap()
}

pub(crate) fn typed(seed: u8) -> BlockV3 {
    let signature =
        TransactionSignature::new(true, H256::from_low_u64_be(1), H256::from_low_u64_be(2))
            .unwrap();
    let access_list = vec![AccessListItem {
        address: sp_core::H160::repeat_byte(seed),
        storage_keys: vec![H256::repeat_byte(seed)],
    }];
    BlockV3::new(
        PartialHeader::from(block::block(seed).header),
        vec![
            TransactionV3::Legacy(block::transaction(u64::from(seed))),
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
                action: TransactionAction::Call(sp_core::H160::repeat_byte(seed)),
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
                destination: TransactionAction::Call(sp_core::H160::repeat_byte(seed)),
                value: 9.into(),
                data: vec![0x62, seed],
                access_list,
                authorization_list: vec![AuthorizationListItem {
                    chain_id: 945,
                    address: sp_core::H160::repeat_byte(seed ^ 0x11),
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
    let node = tests::native(false);
    let older = tests::read::import_storage(&node, block::code(1, Some(block::block(1).encode())));
    let head = tests::read::import_storage(&node, block::code(2, Some(block::block(2).encode())));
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
        assert_eq!(tests::result(&node.module, HEADER, json!([selector])).await, latest);
    }
    for selector in [json!(older.number), json!("safe"), json!("finalized")] {
        assert_eq!(tests::result(&node.module, HEADER, json!([selector])).await, earlier);
    }
    assert_eq!(tests::result(&node.module, HEADER, json!({"number":"latest"})).await, latest);
    let bytes: Bytes = serde_json::from_value(latest).unwrap();
    let decoded: ethereum::Header = rlp::decode(&bytes.0).unwrap();
    assert_eq!(decoded.state_root, block::block(2).header.state_root);
    assert_ne!(decoded.state_root, head.state_root);
    assert_eq!(node.memo.executions(), 0);
}

#[tokio::test]
async fn block_matches_runtime_rlp_and_envelopes_at_the_head_and_an_older_kept_block() {
    let node = tests::native(false);
    let older = tests::read::import_storage(&node, block::code(1, Some(typed(1).encode())));
    let head = tests::read::import_storage(&node, block::code(2, Some(typed(2).encode())));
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
        assert_eq!(tests::result(&node.module, BLOCK, json!([selector])).await, latest);
    }
    for selector in [json!(older.number), json!("safe"), json!("finalized")] {
        assert_eq!(tests::result(&node.module, BLOCK, json!([selector])).await, earlier);
    }
    let answer = tests::result(&node.module, BLOCK, json!({"number":"latest"})).await;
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
    assert_eq!(
        tests::result(&node.module, HEADER, json!(["latest"])).await,
        json!(Bytes(rlp::encode(&committed.header).to_vec()))
    );
    assert_eq!(node.memo.executions(), 0);
}

#[tokio::test]
async fn reads_use_post_block_digests_below_the_state_window_without_runtime_calls() {
    let node = tests::native(false);
    let _ = tests::read::import_storage(&node, block::code(1, Some(block::block(1).encode())));
    let bytes = (2_u8, typed(4)).encode();
    let committed = BlockV3::decode_all(&mut &bytes[1..]).unwrap();
    let selected = number::append(&node, vec![DigestItem::Consensus(*b"fron", bytes)]);
    let head = number::append(&node, Vec::new());
    node.client.finalize_block(head.hash(), None, true).unwrap();
    node.store.record_first_kept_test(head.number).unwrap();
    let _ = node.client.state_at(selected.hash()).unwrap_err();
    for (method, expected) in [
        (HEADER, json!(Bytes(rlp::encode(&committed.header).to_vec()))),
        (BLOCK, json!(Bytes(rlp::encode(&committed).to_vec()))),
    ] {
        assert_eq!(tests::result(&node.module, method, json!([selected.number])).await, expected);
    }
    assert_eq!(node.memo.executions(), 0);
}

#[tokio::test]
async fn reads_take_pre_block_headers_from_finalized_runtime_output() {
    for transactions in [false, true] {
        let node = tests::native(false);
        let mut committed = if transactions { typed(2) } else { block::block(2) };
        committed.header.number = (node.client.info().best_number + 2).into();
        let mut supplied = committed.clone();
        supplied.header.number = 999.into();
        supplied.header.state_root = H256::repeat_byte(0xFF);
        supplied.header.receipts_root = H256::repeat_byte(0xFE);
        let _ = tests::read::import_storage(&node, block::code(2, Some(committed.encode())));
        let selected = number::append(
            &node,
            vec![DigestItem::PreRuntime(*b"fron", (3_u8, &supplied).encode())],
        );
        let finalized = current(&node, selected.hash());
        assert_eq!(finalized.header.number, selected.number.into());
        assert_ne!(finalized.header.hash(), supplied.header.hash());
        assert_eq!(node.memo.executions(), 0);
        for (method, expected) in [
            (HEADER, json!(Bytes(rlp::encode(&finalized.header).to_vec()))),
            (BLOCK, json!(Bytes(rlp::encode(&finalized).to_vec()))),
        ] {
            assert_eq!(
                tests::result(&node.module, method, json!([selected.number])).await,
                expected
            );
        }
        let head = number::append(&node, Vec::new());
        node.client.finalize_block(head.hash(), None, true).unwrap();
        node.store.record_first_kept_test(head.number).unwrap();
        for method in [HEADER, BLOCK] {
            let answer = tests::response(&node.module, method, json!([selected.number])).await;
            assert_eq!(answer["error"]["code"], -32603, "{answer}");
            assert!(answer.get("result").is_none());
        }
        assert_eq!(node.memo.executions(), 0);
    }
}

#[tokio::test]
async fn reads_require_kept_state_for_digest_hashes() {
    for bytes in [
        (1_u8, H256::repeat_byte(3), vec![H256::repeat_byte(4); 2]).encode(),
        (3_u8, H256::repeat_byte(7)).encode(),
    ] {
        let node = tests::native(false);
        let _ = tests::read::import_storage(&node, block::code(1, Some(block::block(1).encode())));
        let selected = number::append(&node, vec![DigestItem::Consensus(*b"fron", bytes)]);
        let expected = current(&node, selected.hash());
        for (method, expected) in [
            (HEADER, json!(Bytes(rlp::encode(&expected.header).to_vec()))),
            (BLOCK, json!(Bytes(rlp::encode(&expected).to_vec()))),
        ] {
            assert_eq!(
                tests::result(&node.module, method, json!([selected.number])).await,
                expected
            );
        }
        let head = number::append(&node, Vec::new());
        node.client.finalize_block(head.hash(), None, true).unwrap();
        node.store.record_first_kept_test(head.number).unwrap();
        for method in [HEADER, BLOCK] {
            let answer = tests::response(&node.module, method, json!([selected.number])).await;
            assert_eq!(answer["error"]["code"], -32603, "{answer}");
            assert!(answer.get("result").is_none());
        }
        assert_eq!(node.memo.executions(), 0);
    }
}

#[tokio::test]
async fn reads_preserve_absence_and_refuse_invalid_stored_blocks() {
    let node = tests::native(false);
    let _ = tests::read::import_storage(&node, block::code(1, None));
    for method in [HEADER, BLOCK] {
        assert_eq!(tests::result(&node.module, method, json!(["latest"])).await, Value::Null);
    }
    let valid = block::block(2).encode();
    let _ = tests::read::import_storage(&node, block::code(2, Some(valid.clone())));
    for (method, expected) in [
        (HEADER, json!(Bytes(rlp::encode(&block::block(2).header).to_vec()))),
        (BLOCK, json!(Bytes(rlp::encode(&block::block(2)).to_vec()))),
    ] {
        assert_eq!(tests::result(&node.module, method, json!(["latest"])).await, expected);
    }
    let header = block::block(2).header.encode().len();
    let mut trailing = valid.clone();
    trailing.push(0);
    for (bytes, methods) in [
        (vec![2], &[HEADER, BLOCK][..]),
        (valid[..header - 1].to_vec(), &[HEADER, BLOCK]),
        (valid[..valid.len() - 1].to_vec(), &[BLOCK]),
        (trailing, &[BLOCK]),
    ] {
        let _ = tests::read::import_storage(&node, block::code(2, Some(bytes)));
        for method in methods {
            let answer = tests::response(&node.module, method, json!(["latest"])).await;
            assert_eq!(answer["error"]["code"], -32603, "{answer}");
            assert!(answer.get("result").is_none());
        }
    }
}

#[tokio::test]
async fn reads_reject_malformed_or_ambiguous_digests_without_runtime_substitution() {
    for (methods, block, valid, conflict) in [
        (
            &[HEADER, BLOCK][..],
            block::block(1),
            (2_u8, block::block(4)).encode(),
            DigestItem::PreRuntime(*b"fron", (3_u8, block::block(5)).encode()),
        ),
        (
            &[number::METHOD][..],
            number::populated(1, 17),
            (1_u8, H256::repeat_byte(3), vec![H256::repeat_byte(4); 17]).encode(),
            DigestItem::Consensus(*b"fron", (3_u8, H256::repeat_byte(5)).encode()),
        ),
    ] {
        let node = tests::native(false);
        let _ = tests::read::import_storage(&node, block::code(1, Some(block.encode())));
        let mut trailing = valid.clone();
        trailing.push(0);
        for logs in [
            vec![DigestItem::Consensus(*b"fron", valid[..valid.len() - 1].to_vec())],
            vec![DigestItem::Consensus(*b"fron", trailing)],
            vec![DigestItem::Consensus(*b"fron", vec![0])],
            vec![DigestItem::Consensus(*b"fron", valid), conflict],
        ] {
            let selected = number::append(&node, logs);
            for method in methods {
                let answer = tests::response(&node.module, method, json!([selected.number])).await;
                assert_eq!(answer["error"]["code"], -32603, "{answer}");
                assert!(answer.get("result").is_none());
            }
            assert_eq!(node.memo.executions(), 0);
        }
    }
}

#[tokio::test]
async fn reads_preserve_selector_validation_and_reference_height_errors() {
    for (method, storage, pending) in [
        (number::METHOD, block::code(1, Some(number::populated(1, 17).encode())), json!("0x0")),
        (HEADER, block::code(1, Some(block::block(1).encode())), Value::Null),
        (BLOCK, block::code(1, Some(block::block(1).encode())), Value::Null),
        (receipts::METHOD, receipts::code(1, Some(receipts::receipts(1).encode())), json!([])),
        (transactions::METHOD, transactions::holding(1, &typed(1)), Value::Null),
    ] {
        let node = tests::native(false);
        let head = tests::read::import_storage(&node, storage);
        let indexed = method == transactions::METHOD;
        let params =
            |selector: Value| if indexed { json!([selector, 0]) } else { json!([selector]) };
        let answer = tests::response(&node.module, method, params(json!("pending"))).await;
        assert_eq!(answer.get("result"), Some(&pending), "{answer}");
        assert!(answer.get("error").is_none());
        let answer = tests::response(
            &node.module,
            method,
            params(json!({"blockHash":head.hash(),"requireCanonical":true})),
        )
        .await;
        assert_eq!(answer["error"], json!({"code":-32000,"message":"header not found"}));
        assert!(answer.get("result").is_none());
        for selector in [json!(u64::MAX), json!("0x100000000"), json!(-1)] {
            tests::invalid(&node.module, method, params(selector)).await;
        }
        tests::invalid(&node.module, method, json!([])).await;
        if indexed {
            tests::invalid(&node.module, method, json!(["latest"])).await;
            for index in [
                json!(-1),
                json!(1.5),
                json!("0xg"),
                json!("0x10000000000000000"),
                json!({"$serde_json::private::Number":"1"}),
            ] {
                tests::invalid(&node.module, method, json!(["latest", index])).await;
            }
        }
        let future = BlockId::<Block>::Number(head.number + 1);
        let answer = tests::response(&node.module, method, params(json!(head.number + 1))).await;
        assert_eq!(
            answer["error"],
            json!({"code":-32603,"message":format!("Expect block number from id: {future}")})
        );
        let index = if indexed { ",0" } else { "" };
        for selector in [
            r#"{"blockNumber":"invalid","blockNumber":"0x2"}"#,
            r#"{"$serde_json::private::Number":"2"}"#,
        ] {
            let request = format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":[{selector}{index}]}}"#
            );
            let answer = tests::raw_response(&node.module, &request).await;
            assert_eq!(answer["error"]["code"], -32602, "{answer}");
        }
        assert_eq!(node.memo.executions(), 0);
    }
}

#[tokio::test]
async fn reads_admit_digest_and_runtime_reads_with_one_serving_permit() {
    for method in
        [HEADER, BLOCK, number::METHOD, receipts::METHOD, transactions::METHOD, "eth_coinbase"]
    {
        let node = tests::native(false);
        let (params, expected, digest) = match method {
            HEADER | BLOCK => {
                let head =
                    tests::read::import_storage(&node, block::code(1, Some(typed(1).encode())));
                let encode = |block: &BlockV3| {
                    if method == HEADER {
                        rlp::encode(&block.header).to_vec()
                    } else {
                        rlp::encode(block).to_vec()
                    }
                };
                let runtime = json!(Bytes(encode(&current(&node, head.hash()))));
                let committed = typed(4);
                let encoded = json!(Bytes(encode(&committed)));
                let complete = number::append(
                    &node,
                    vec![DigestItem::Consensus(*b"fron", (2_u8, committed).encode())],
                );

                (json!([complete.number]), encoded, Some(runtime))
            }
            number::METHOD => {
                let _ = tests::read::import_storage(
                    &node,
                    block::code(1, Some(number::populated(1, 17).encode())),
                );
                let complete = number::append(
                    &node,
                    vec![DigestItem::Consensus(
                        *b"fron",
                        (1_u8, H256::repeat_byte(3), vec![H256::repeat_byte(4); 17]).encode(),
                    )],
                );
                (json!([complete.number]), json!("0x11"), Some(json!("0x11")))
            }
            receipts::METHOD => {
                let head = tests::read::import_storage(
                    &node,
                    receipts::code(1, Some(receipts::receipts(1).encode())),
                );
                (
                    json!(["latest"]),
                    receipts::expected(&receipts::current(&node, head.hash())),
                    None,
                )
            }
            transactions::METHOD => {
                let head = tests::read::import_storage(&node, transactions::holding(1, &typed(1)));
                let (block, statuses) = transactions::current(&node, head.hash());
                (json!(["latest", 1]), transactions::expected(&block, &statuses, 1), None)
            }
            "eth_coinbase" => {
                let head = tests::read::import_storage(
                    &node,
                    block::code(1, Some(block::block(1).encode())),
                );
                (json!([]), block::beneficiary(&node, head.hash()), None)
            }
            _ => unreachable!(),
        };
        let configuration = crate::rpc::server::tests::configuration();
        let handle = tokio::runtime::Handle::current();
        let registry = substrate_prometheus_endpoint::Registry::new();
        let (server, _failed) = crate::rpc::server::start_serving(
            crate::rpc::server::bind(&configuration, core::num::NonZero::<usize>::MIN).unwrap(),
            Some(&registry),
            &handle,
            crate::rpc::RemoteRpc::from_parts(node.module.clone(), Vec::new()),
            None,
            Arc::clone(&node.pool),
            crate::sockets::FIRST_REQUEST,
        )
        .unwrap();
        let methods = Arc::clone(server.methods());
        let address = server.listen_addrs()[0];
        let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let check = async |request: &Value, expected: &Value| {
            let answer = tokio::time::timeout(
                tests::ANSWER,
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
            assert_eq!(&answer["result"], expected, "{answer}");
            assert_eq!(node.memo.executions(), 0);
            assert_eq!(node.pool.available_permits(), 1);
        };
        check(&request, &expected).await;
        if let Some(runtime) = digest {
            let _ = number::append(&node, Vec::new());
            check(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":["latest"]}), &runtime)
                .await;
        }
        if method != "eth_coinbase" {
            let held = Arc::clone(&node.pool).try_acquire_owned().unwrap();
            let started = || {
                registry
                    .gather()
                    .iter()
                    .filter(|family| family.get_name() == "substrate_rpc_calls_started")
                    .flat_map(
                        substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric,
                    )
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
            tokio::time::timeout(tests::ANSWER, async {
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
            let answer = tokio::time::timeout(tests::ANSWER, answer).await.unwrap();
            assert_eq!(answer.status(), http::StatusCode::OK);
            let answer: Value = serde_json::from_slice(answer.body()).unwrap();
            assert_eq!(answer["result"], expected, "{answer}");
            assert_eq!(node.memo.executions(), 0);
            assert_eq!(node.pool.available_permits(), 1);
        }
        drop((server, methods));
    }
}
