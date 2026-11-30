use crate::rpc::eth::tests::block::number::append;
use crate::rpc::eth::tests::block::raw::typed;
use crate::rpc::eth::tests::block::{block, transaction};
use crate::rpc::eth::tests::read::{exports, import, plain};
use crate::rpc::eth::tests::{Native, invalid, native, raw_response, response, result};
use crate::rpc::memo::{Answer, Key};
use crate::rpc::state_metadata_module;
use core::sync::atomic::Ordering;
use ethereum::legacy::TransactionSignature;
use ethereum::{BlockV0, BlockV3, Log, TransactionAction, TransactionV3};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::{BlockBackend as _, Finalizer as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use shukuzo_test_support::runtime;
use sp_core::{Bytes, H160, H256, Pair as _, U256};
use sp_runtime::DigestItem;
use sp_runtime::generic::BlockId;
use std::sync::Arc;

const METHOD: &str = "eth_getTransactionByBlockNumberAndIndex";
const BLOCK: &str = "EthereumRuntimeRPCApi_current_block";
const STATUSES: &str = "EthereumRuntimeRPCApi_current_transaction_statuses";

type Status = (H256, u32, H160, Option<H160>, Option<H160>, Vec<Log>, [u8; 256]);

fn code(seed: u8, version: u32, block: Vec<u8>, statuses: Vec<u8>) -> Vec<u8> {
    runtime::checking(
        &exports(seed, version),
        &[(BLOCK, Vec::new(), block), (STATUSES, Vec::new(), statuses)],
    )
}

pub(crate) fn statuses(seed: u8, block: &BlockV3) -> Vec<Status> {
    block
        .transactions
        .iter()
        .enumerate()
        .map(|(index, transaction)| {
            let action = match transaction {
                TransactionV3::Legacy(transaction) => transaction.action,
                TransactionV3::EIP2930(transaction) => transaction.action,
                TransactionV3::EIP1559(transaction) => transaction.action,
                TransactionV3::EIP7702(transaction) => transaction.destination,
            };
            let (to, created) = match action {
                TransactionAction::Call(to) => (Some(to), None),
                TransactionAction::Create => (None, Some(H160::repeat_byte(seed ^ 0x55))),
            };
            (
                transaction.hash(),
                index as u32,
                H160::repeat_byte(seed ^ 0x80),
                to,
                created,
                Vec::new(),
                [0; 256],
            )
        })
        .collect()
}

fn expected(block: &BlockV3, statuses: &[Status], index: usize) -> Value {
    let status = &statuses[index];
    let mut answer = match &block.transactions[index] {
        TransactionV3::Legacy(transaction) => {
            let mut answer = json!({
                "type":"0x0", "hash":transaction.hash(), "nonce":transaction.nonce,
                "from":status.2, "to":status.3, "value":transaction.value,
                "gas":transaction.gas_limit, "gasPrice":transaction.gas_price,
                "input":Bytes(transaction.input.clone()), "creates":status.4,
                "v":U256::from(transaction.signature.v()),
                "r":U256::from_big_endian(transaction.signature.r().as_bytes()),
                "s":U256::from_big_endian(transaction.signature.s().as_bytes())
            });
            if let Some(chain) = transaction.signature.chain_id() {
                answer["chainId"] = json!(format!("0x{chain:x}"));
            }
            answer
        }
        TransactionV3::EIP2930(transaction) => json!({
            "type":"0x1", "hash":transaction.hash(), "nonce":transaction.nonce,
            "from":status.2, "to":status.3, "value":transaction.value,
            "gas":transaction.gas_limit, "gasPrice":transaction.gas_price,
            "input":Bytes(transaction.input.clone()), "creates":status.4,
            "chainId":format!("0x{:x}",transaction.chain_id),
            "accessList":transaction.access_list.iter().map(|item|json!({
                "address":item.address,"storage_keys":item.storage_keys
            })).collect::<Vec<_>>(),
            "yParity":U256::from(u8::from(transaction.signature.odd_y_parity())),
            "v":U256::from(u8::from(transaction.signature.odd_y_parity())),
            "r":U256::from_big_endian(transaction.signature.r().as_bytes()),
            "s":U256::from_big_endian(transaction.signature.s().as_bytes())
        }),
        TransactionV3::EIP1559(_) | TransactionV3::EIP7702(_) => {
            panic!("the included execution price is unavailable")
        }
    };
    answer["blockHash"] = json!(block.header.hash());
    answer["blockNumber"] = json!(block.header.number);
    answer["transactionIndex"] = json!(U256::from(status.1));
    answer
}

fn current(node: &Native, at: H256) -> (BlockV3, Vec<Status>) {
    let block =
        Option::<BlockV3>::decode_all(&mut &plain(node, BLOCK, &[], at)[..]).unwrap().unwrap();
    let statuses = Option::<Vec<Status>>::decode_all(&mut &plain(node, STATUSES, &[], at)[..])
        .unwrap()
        .unwrap();
    (block, statuses)
}

#[tokio::test]
async fn transaction_by_number_matches_runtime_blocks_and_statuses_at_the_head_and_an_older_block()
{
    let node = native(false);
    let previous = typed(1);
    let older =
        import(&node, code(1, 6, Some(&previous).encode(), Some(statuses(1, &previous)).encode()));
    let committed = typed(2);
    let head = import(
        &node,
        code(2, 6, Some(&committed).encode(), Some(statuses(2, &committed)).encode()),
    );
    node.client.finalize_block(older.hash(), None, true).unwrap();
    for (hash, selectors) in [
        (
            head.hash(),
            vec![
                json!("latest"),
                json!(head.number),
                json!(head.number.to_string()),
                json!(format!("0x{:x}", head.number)),
                json!({"blockNumber":format!("0x{:x}",head.number)}),
            ],
        ),
        (older.hash(), vec![json!(older.number), json!("safe"), json!("finalized")]),
    ] {
        let (block, statuses) = current(&node, hash);
        for selector in selectors {
            for index in 0..2 {
                for position in
                    [json!(index), json!(index.to_string()), json!(format!("0x{index:x}"))]
                {
                    assert_eq!(
                        result(&node.module, METHOD, json!([selector, position])).await,
                        expected(&block, &statuses, index)
                    );
                }
            }
        }
    }
    let (block, statuses) = current(&node, head.hash());
    assert_eq!(
        result(&node.module, METHOD, json!({"number_or_hash":"latest","index":"0x1"})).await,
        expected(&block, &statuses, 1)
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 6);
}

#[tokio::test]
async fn transaction_by_number_decodes_original_blocks_and_protected_legacy_signatures() {
    let node = native(false);
    let mut signed = transaction(9);
    signed.signature =
        TransactionSignature::new(1925, H256::from_low_u64_be(1), H256::from_low_u64_be(2))
            .unwrap();
    let original =
        BlockV0 { header: block(3).header, transactions: vec![signed], ommers: Vec::new() };
    let committed = BlockV3::from(original.clone());
    let head =
        import(&node, code(3, 1, Some(original).encode(), Some(statuses(3, &committed)).encode()));
    let original = Option::<BlockV0>::decode_all(&mut &plain(&node, BLOCK, &[], head.hash())[..])
        .unwrap()
        .unwrap();
    let status =
        Option::<Vec<Status>>::decode_all(&mut &plain(&node, STATUSES, &[], head.hash())[..])
            .unwrap()
            .unwrap();
    let expected = expected(&BlockV3::from(original), &status, 0);
    assert_eq!(expected["chainId"], "0x3b1");
    assert_eq!(expected["v"], "0x785");
    assert_eq!(result(&node.module, METHOD, json!([head.number, 0])).await, expected);
}

#[tokio::test]
async fn transaction_by_number_uses_finalized_coordinates_for_pre_block() {
    let node = native(false);
    let mut committed = typed(1);
    committed.header.number = (node.client.info().best_number + 2).into();
    let mut supplied = committed.clone();
    supplied.header.number = 999.into();
    supplied.header.state_root = H256::repeat_byte(0xFF);
    let _ = import(
        &node,
        code(1, 6, Some(&committed).encode(), Some(statuses(1, &committed)).encode()),
    );
    let selected =
        append(&node, vec![DigestItem::PreRuntime(*b"fron", (3_u8, &supplied).encode())]);
    let (finalized, statuses) = current(&node, selected.hash());
    assert_eq!(finalized.header.number, selected.number.into());
    assert_ne!(finalized.header.hash(), supplied.header.hash());
    for index in 0..2 {
        let answer = result(&node.module, METHOD, json!([selected.number, index])).await;
        assert_eq!(answer, expected(&finalized, &statuses, index));
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 3);
    assert_eq!(node.client.block_body(selected.hash()).unwrap(), Some(Vec::new()));

    let hash = supplied.transactions[0].hash();
    for finalize in [false, true] {
        if finalize {
            node.client.finalize_block(selected.hash(), None, true).unwrap();
        }
        let included = result(&node.module, "eth_getTransactionByHash", json!([hash])).await;
        assert_eq!(included, expected(&finalized, &statuses, 0));
        for transaction in &supplied.transactions {
            let hash = transaction.hash();
            let answer = result(&node.module, "debug_getRawTransaction", json!([hash])).await;
            assert_eq!(
                answer,
                json!(Bytes(ethereum::EnvelopedEncodable::encode(transaction).to_vec()))
            );
        }
    }
}

#[tokio::test]
async fn transaction_by_number_returns_null_for_absent_positions_without_reading_statuses() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(typed(1)).encode(), vec![2]));
    for index in [json!(4), json!(100), json!(u64::MAX), json!("0xffffffffffffffff")] {
        assert_eq!(result(&node.module, METHOD, json!(["latest", index])).await, Value::Null);
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    let _ = import(&node, code(2, 6, None::<BlockV3>.encode(), vec![2]));
    assert_eq!(result(&node.module, METHOD, json!(["latest", 0])).await, Value::Null);
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn transaction_by_number_refuses_missing_fee_sources_and_unknown_status_versions() {
    let node = native(false);
    let _ = import(&node, code(1, 6, Some(typed(1)).encode(), vec![2]));
    for index in [2, 3] {
        let answer = response(&node.module, METHOD, json!(["latest", index])).await;
        assert_eq!(answer["error"]["code"], -32001, "{answer}");
        assert_eq!(answer["error"]["message"], "Ethereum fee source is unavailable");
        assert!(answer.get("result").is_none());
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    let node = native(false);
    let committed = typed(7);
    let _ = import(
        &node,
        code(7, 7, Some(&committed).encode(), Some(statuses(7, &committed)).encode()),
    );
    let selected =
        append(&node, vec![DigestItem::Consensus(*b"fron", (2_u8, &committed).encode())]);
    let answer = response(&node.module, METHOD, json!([selected.number, 0])).await;
    assert_eq!(answer["error"]["code"], -32001, "{answer}");
    assert!(answer.get("result").is_none());
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn transaction_by_number_refuses_missing_malformed_or_mismatched_statuses() {
    let node = native(false);
    let block = typed(1);
    let valid = Some(statuses(1, &block)).encode();
    let mut trailing = valid.clone();
    trailing.push(0);
    let mut wrong_hash = statuses(1, &block);
    wrong_hash[0].0 = H256::repeat_byte(0xFF);
    let mut wrong_index = statuses(1, &block);
    wrong_index[0].1 = 1;
    for bytes in [
        None::<Vec<Status>>.encode(),
        Some(Vec::<Status>::new()).encode(),
        vec![2],
        valid[..valid.len() - 1].to_vec(),
        trailing,
        Some(wrong_hash).encode(),
        Some(wrong_index).encode(),
    ] {
        let _ = import(&node, code(1, 6, Some(&block).encode(), bytes));
        let answer = response(&node.module, METHOD, json!(["latest", 0])).await;
        assert_eq!(answer["error"]["code"], -32603, "{answer}");
        assert!(answer.get("result").is_none());
    }
}

#[tokio::test]
async fn transaction_by_number_cannot_reuse_statuses_below_the_state_window() {
    let node = native(false);
    let committed = typed(1);
    let _ = import(
        &node,
        code(1, 6, Some(&committed).encode(), Some(statuses(1, &committed)).encode()),
    );
    let selected =
        append(&node, vec![DigestItem::Consensus(*b"fron", (2_u8, &committed).encode())]);
    let (block, statuses) = current(&node, selected.hash());
    assert_eq!(
        result(&node.module, METHOD, json!([selected.number, 0])).await,
        expected(&block, &statuses, 0)
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    let head = append(&node, Vec::new());
    node.client.finalize_block(head.hash(), None, true).unwrap();
    node.store.record_first_kept_test(head.number).unwrap();
    let answer = response(&node.module, METHOD, json!([selected.number, 0])).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(answer.get("result").is_none());
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
    for index in [4, usize::MAX] {
        assert_eq!(
            result(&node.module, METHOD, json!([selected.number, index])).await,
            Value::Null
        );
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
}

/// A drain while the request waits on another request's block answer leaves its statuses call
/// reading the state the request captured, so its answer is that block's.
#[tokio::test]
async fn transaction_by_number_keeps_its_state_across_block_and_status_calls() {
    let node = native(false);
    let committed = typed(1);
    let older = import(
        &node,
        code(1, 6, Some(&committed).encode(), Some(statuses(1, &committed)).encode()),
    );
    let later = typed(2);
    let head = import(&node, code(2, 6, Some(&later).encode(), Some(statuses(2, &later)).encode()));
    node.client.finalize_block(head.hash(), None, true).unwrap();
    let (block, statuses) = current(&node, older.hash());
    let expected = expected(&block, &statuses, 0);
    let raw = plain(&node, BLOCK, &[], older.hash());
    let calls = node.calls();
    let extensions = jsonrpsee::Extensions::new();
    let version = Bytes(Vec::new());
    drop(calls.execute(&extensions, "Core_version".into(), version, Some(&older.hash())).await);
    let (release, enter) = std::sync::mpsc::sync_channel(1);
    let store = Arc::clone(&node.store);
    let producer = node.memo.call(
        Key { block: older.hash(), method: BLOCK.into(), arguments: Vec::new() },
        None,
        move |_| {
            enter.recv_timeout(crate::rpc::eth::tests::ANSWER).unwrap();
            store.record_first_kept_test(head.number).unwrap();
            Ok(Answer::Bytes(raw.into()))
        },
    );
    tokio::pin!(producer);
    assert!(futures::poll!(producer.as_mut()).is_pending());
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": METHOD, "params": [older.number, 0]})
        .to_string();
    let answer = node.module.raw_json_request(&request, 1);
    tokio::pin!(answer);
    assert!(futures::poll!(answer.as_mut()).is_pending());
    release.send(()).unwrap();
    let (produced, answer) = tokio::time::timeout(crate::rpc::eth::tests::ANSWER, async {
        tokio::join!(producer.as_mut(), answer.as_mut())
    })
    .await
    .unwrap();
    drop(produced.unwrap());
    let answer: Value = serde_json::from_str(&answer.unwrap().0).unwrap();
    assert_eq!(answer["result"], expected, "{answer}");
}

#[tokio::test]
async fn transaction_by_number_shares_named_runtime_answers_with_state_call() {
    let mut node = native(false);
    let block = typed(1);
    let head = import(&node, code(1, 6, Some(&block).encode(), Some(statuses(1, &block)).encode()));
    let calls = node.calls();
    node.module.merge(state_metadata_module(calls).unwrap()).unwrap();
    for api in ["Core_version", BLOCK, STATUSES] {
        assert_eq!(
            result(&node.module, "state_call", json!([api, "0x", head.hash()])).await,
            json!(Bytes(plain(&node, api, &[], head.hash())))
        );
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 3);
    let (block, statuses) = current(&node, head.hash());
    assert_eq!(
        result(&node.module, METHOD, json!(["latest", 1])).await,
        expected(&block, &statuses, 1)
    );
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn transaction_by_number_preserves_selector_and_index_validation() {
    let node = native(false);
    let block = typed(1);
    let head = import(&node, code(1, 6, Some(&block).encode(), Some(statuses(1, &block)).encode()));
    let pending = response(&node.module, METHOD, json!(["pending", 0])).await;
    assert_eq!(pending.get("result"), Some(&Value::Null));
    assert!(pending.get("error").is_none());
    let answer = response(
        &node.module,
        METHOD,
        json!([{"blockHash":head.hash(),"requireCanonical":true}, 0]),
    )
    .await;
    assert_eq!(answer["error"], json!({"code":-32000,"message":"header not found"}));
    assert!(answer.get("result").is_none());
    for index in [
        json!(-1),
        json!(1.5),
        json!("0xg"),
        json!("0x10000000000000000"),
        json!({"$serde_json::private::Number":"1"}),
    ] {
        invalid(&node.module, METHOD, json!(["latest", index])).await;
    }
    for params in [json!([]), json!(["latest"]), json!([u64::MAX, 0])] {
        invalid(&node.module, METHOD, params).await;
    }
    let future = BlockId::<Block>::Number(head.number + 1);
    let answer = response(&node.module, METHOD, json!([head.number + 1, 0])).await;
    assert_eq!(
        answer["error"],
        json!({"code":-32603,"message":format!("Expect block number from id: {future}")})
    );
    let request = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"{METHOD}","params":[{{"blockNumber":"invalid","blockNumber":"0x2"}},0]}}"#
    );
    let answer = raw_response(&node.module, &request).await;
    assert_eq!(answer["error"]["code"], -32602, "{answer}");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn transaction_by_number_admits_header_and_status_reads_with_one_serving_permit() {
    let node = native(false);
    let block = typed(1);
    let head = import(&node, code(1, 6, Some(&block).encode(), Some(statuses(1, &block)).encode()));
    let (block, statuses) = current(&node, head.hash());
    let expected = expected(&block, &statuses, 1);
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
    let request = json!({"jsonrpc":"2.0","id":1,"method":METHOD,"params":["latest",1]});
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
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 3);
    assert_eq!(node.pool.available_permits(), 1);
    let answer =
        crate::rpc::eth::tests::waiting_http(address, &request, &node.pool, &registry).await;
    assert_eq!(answer["result"], expected, "{answer}");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 3);
    assert_eq!(node.pool.available_permits(), 1);
    drop((server, methods));
}

#[test]
fn pending_recovers_each_signed_envelope_and_has_no_inclusion_coordinates() {
    let mut secret = [0_u8; 32];
    secret[31] = 1;
    let key = sp_core::ecdsa::Pair::from_seed(&secret);
    let signer = json!("0x7e5f4552091a69125d5dfcb7b8c2659029395bdf");
    for mut transaction in typed(1).transactions {
        let message = match &transaction {
            TransactionV3::Legacy(envelope) => envelope.clone().to_message().hash(),
            TransactionV3::EIP2930(envelope) => envelope.clone().to_message().hash(),
            TransactionV3::EIP1559(envelope) => envelope.clone().to_message().hash(),
            TransactionV3::EIP7702(envelope) => envelope.clone().to_message().hash(),
        };
        let sig = key.sign_prehashed(&message.0);
        let signature_r = H256::from_slice(&sig.0[..32]);
        let signature_s = H256::from_slice(&sig.0[32..64]);
        let parity = sig.0[64];
        let typed = || {
            ethereum::eip2930::TransactionSignature::new(parity != 0, signature_r, signature_s)
                .unwrap()
        };
        let price = match &mut transaction {
            TransactionV3::Legacy(envelope) => {
                envelope.signature =
                    TransactionSignature::new(27 + u64::from(parity), signature_r, signature_s)
                        .unwrap();
                envelope.gas_price
            }
            TransactionV3::EIP2930(envelope) => {
                envelope.signature = typed();
                envelope.gas_price
            }
            TransactionV3::EIP1559(envelope) => {
                envelope.signature = typed();
                envelope.max_fee_per_gas
            }
            TransactionV3::EIP7702(envelope) => {
                envelope.signature = typed();
                envelope.max_fee_per_gas
            }
        };
        let hash = transaction.hash();
        let answer = crate::rpc::eth::transaction::pending(transaction).unwrap();
        assert_eq!(answer["from"], signer);
        assert_eq!(answer["hash"], json!(hash));
        assert_eq!(answer["gasPrice"], json!(price));
        for field in ["blockNumber", "blockHash", "transactionIndex", "creates"] {
            assert_eq!(answer.get(field), Some(&Value::Null));
        }
    }
}

#[tokio::test]
async fn transaction_hash_resolves_the_committed_native_occurrence_and_status() {
    let node = native(false);
    let block = typed(3);
    let statuses = statuses(3, &block);
    let _ = import(&node, code(3, 6, Some(&block).encode(), Some(&statuses).encode()));
    let hashes: Vec<_> = block.transactions.iter().map(TransactionV3::hash).collect();
    let _ = append(
        &node,
        vec![DigestItem::Consensus(*b"fron", (1_u8, block.header.hash(), hashes).encode())],
    );
    let answer = crate::rpc::eth::transaction::by_hash(
        &node.calls(),
        &jsonrpsee::Extensions::new(),
        &block.transactions[1].hash(),
    )
    .await
    .unwrap();
    assert_eq!(answer, Some(expected(&block, &statuses, 1)));
}
