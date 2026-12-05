use crate::rpc::eth::tests::read::{committing, exports, import_storage, plain, stored};
use crate::rpc::eth::tests::{Native, native, response, result};
use core::sync::atomic::Ordering;
use ethereum::legacy::TransactionSignature;
use ethereum::{BlockV3, LegacyTransaction, PartialHeader, TransactionAction};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::{Finalizer as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_core::block::ethereum::CURRENT_BLOCK;
use shukuzo_test_support::runtime;
use sp_core::{H160, H256, U256};
use sp_state_machine::StorageCollection;
use std::sync::Arc;

mod fees;
mod logs;
mod number;
mod pending;
mod pending_calls;
mod pending_resource;
mod raw;
mod receipts;
mod simulation;
mod transactions;

fn transaction(nonce: u64) -> LegacyTransaction {
    LegacyTransaction {
        nonce: nonce.into(),
        gas_price: 10.into(),
        gas_limit: 21_000.into(),
        action: TransactionAction::Call(H160::repeat_byte(4)),
        value: 0.into(),
        input: vec![1, 2, 3],
        signature: TransactionSignature::new(
            27,
            H256::from_low_u64_be(1),
            H256::from_low_u64_be(2),
        )
        .unwrap(),
    }
}

fn block(seed: u8) -> BlockV3 {
    BlockV3::new(
        PartialHeader {
            parent_hash: H256::repeat_byte(seed),
            beneficiary: H160::repeat_byte(seed),
            state_root: H256::repeat_byte(seed ^ 0x11),
            receipts_root: H256::repeat_byte(seed ^ 0x22),
            logs_bloom: Default::default(),
            difficulty: 0.into(),
            number: u64::from(seed).into(),
            gas_limit: 30_000_000.into(),
            gas_used: 0.into(),
            timestamp: u64::from(seed) * 12_000,
            extra_data: vec![seed; 3],
            mix_hash: H256::repeat_byte(seed ^ 0x33),
            nonce: Default::default(),
        },
        Vec::new(),
        Vec::new(),
    )
}

/// A block whose Ethereum pallet holds `block`, under a runtime with an author of its own.
fn code(seed: u8, block: Option<Vec<u8>>) -> StorageCollection {
    let author = ("EthereumRuntimeRPCApi_author", Vec::new(), H160::repeat_byte(0xFE).encode());
    committing(runtime::checking(&exports(seed, 6), &[author]), &[(CURRENT_BLOCK, block)])
}

fn beneficiary(node: &Native, hash: H256) -> Value {
    let bytes = stored(node, &CURRENT_BLOCK, hash).unwrap();
    let block = BlockV3::decode_all(&mut &bytes[..]).unwrap();
    json!(format!("0x{}", hex::encode(block.header.beneficiary.as_bytes())))
}

#[tokio::test]
async fn coinbase_matches_the_committed_block_at_each_best_head() {
    let node = native(false);
    let older = import_storage(&node, code(1, Some(block(1).encode())));
    let earlier = beneficiary(&node, older.hash());
    assert_eq!(result(&node.module, "eth_coinbase", json!([])).await, earlier);
    let head = import_storage(&node, code(2, Some(block(2).encode())));
    node.client.finalize_block(older.hash(), None, true).unwrap();
    assert_eq!(node.client.info().finalized_hash, older.hash());
    assert_eq!(node.client.info().best_hash, head.hash());
    let latest = beneficiary(&node, head.hash());
    assert_ne!(earlier, latest);
    assert_eq!(beneficiary(&node, older.hash()), earlier);
    let author =
        H160::decode_all(&mut &plain(&node, "EthereumRuntimeRPCApi_author", &[], head.hash())[..])
            .unwrap();
    assert_ne!(latest, json!(format!("0x{}", hex::encode(author.as_bytes()))));
    for params in [json!([]), json!({})] {
        assert_eq!(result(&node.module, "eth_coinbase", params).await, latest);
    }
}

#[tokio::test]
async fn coinbase_refuses_missing_or_malformed_blocks_and_preserves_zero() {
    let node = native(false);
    let answer = response(&node.module, "eth_coinbase", json!([])).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    let valid = block(0).encode();
    let header = block(0).header.encode();
    for bytes in [None, Some(vec![2]), Some(header[..header.len() - 1].to_vec())] {
        let missing = bytes.is_none();
        let _ = import_storage(&node, code(0, bytes));
        let answer = response(&node.module, "eth_coinbase", json!([])).await;
        assert_eq!(answer["error"]["code"], -32603, "{answer}");
        assert!(answer.get("result").is_none());
        if missing {
            assert_eq!(
                answer["error"],
                json!({"code":-32603,"message":"fetching author through override failed"})
            );
        }
    }
    let _ = import_storage(&node, code(0, Some(valid)));
    assert_eq!(
        result(&node.module, "eth_coinbase", json!([])).await,
        json!(format!("0x{}", hex::encode(H160::zero().as_bytes())))
    );
}

#[tokio::test]
async fn coinbase_reads_the_stored_block_without_executing_the_runtime() {
    let node = native(false);
    let head = import_storage(&node, code(1, Some(block(1).encode())));
    let author = plain(&node, "EthereumRuntimeRPCApi_author", &[], head.hash());
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
    let answer = result(&node.module, "eth_coinbase", json!([])).await;
    assert_eq!(answer, beneficiary(&node, head.hash()));
    assert_ne!(answer, json!(format!("0x{}", hex::encode(&author))));
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn coinbase_answers_uncached_with_one_serving_permit() {
    let node = native(false);
    let head = import_storage(&node, code(1, Some(block(1).encode())));
    let expected = beneficiary(&node, head.hash());
    let configuration = crate::rpc::server::tests::configuration();
    let handle = tokio::runtime::Handle::current();
    let (server, methods) = crate::rpc::server::start(
        &Arc::downgrade(&node.store),
        crate::rpc::server::bind(&configuration, &handle).unwrap(),
        None,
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
    let request = json!({"jsonrpc":"2.0","id":1,"method":"eth_coinbase","params":[]});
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
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
    assert_eq!(node.pool.available_permits(), 1);
    drop((server, methods));
}

#[tokio::test]
async fn empty_fee_history_preserves_full_width_parent_and_next_quotes() {
    let node = native(false);
    let block = block(4);
    let price = (U256::one() << 127) + U256::from(17);
    let code = runtime::checking(
        &exports(4, 6),
        &[("EthereumRuntimeRPCApi_gas_price", Vec::new(), price.encode())],
    );
    let _ = import_storage(&node, committing(code, &[(CURRENT_BLOCK, Some(block.encode()))]));
    let head = number::append(&node, Vec::new());
    let fees =
        result(&node.module, "eth_feeHistory", json!([0, "latest", [0.0, 59.5, 100.0]])).await;
    assert_eq!(
        fees,
        json!({"oldestBlock":U256::from(head.number),"baseFeePerGas":[price,price],
        "gasUsedRatio":[0.0],"reward":[["0x0","0x0","0x0"]]})
    );
    let answer = result(&node.module, "eth_getBlockByNumber", json!([head.number, false])).await;
    assert_eq!(answer["baseFeePerGas"], json!(price));
    assert_eq!(answer["transactions"], json!([]));
    for arguments in [
        json!([1025, "latest"]),
        json!(["0x10000000000000001", "latest"]),
        json!([1, "latest", [-1.0]]),
        json!([1, "latest", [50.0, 49.0]]),
        json!([1, "latest", [101.0]]),
    ] {
        super::invalid(&node.module, "eth_feeHistory", arguments).await;
    }
}

#[tokio::test]
async fn raw_transaction_uses_the_original_digested_envelope_without_execution_or_receipts() {
    use sp_runtime::DigestItem;
    let node = native(false);
    let block = raw::typed(2);
    let _ = number::append(&node, vec![DigestItem::Consensus(*b"fron", (2_u8, &block).encode())]);
    for tx in &block.transactions {
        let raw = result(&node.module, "debug_getRawTransaction", json!([tx.hash()])).await;
        let envelope = ethereum::EnvelopedEncodable::encode(tx);
        assert_eq!(raw, json!(sp_core::Bytes(envelope.to_vec())));
    }
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 0);
}
