use ethereum::{BlockV3, PartialHeader, TransactionV3};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::{Finalizer as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_test_support::{history, runtime};
use sp_core::H256;
use sp_runtime::DigestItem;

use crate::rpc::eth::tests::{self, Native, block, read};

pub(crate) const METHOD: &str = "eth_getBlockTransactionCountByNumber";

pub(crate) fn populated(seed: u8, count: u64) -> BlockV3 {
    BlockV3::new(
        PartialHeader::from(block::block(seed).header),
        (0..count).map(|nonce| TransactionV3::Legacy(block::transaction(nonce))).collect(),
        Vec::new(),
    )
}

fn expected(node: &Native, hash: H256) -> Value {
    let raw = read::stored(node, &shukuzo_core::block::ethereum::CURRENT_BLOCK, hash).unwrap();
    let block = BlockV3::decode_all(&mut &raw[..]).unwrap();
    json!(format!("0x{:x}", block.transactions.len()))
}

pub(crate) fn append(node: &Native, logs: Vec<DigestItem>) -> Header {
    let parent = node.client.header(node.client.info().best_hash).unwrap().unwrap();
    let mut header = history::child(&parent, parent.state_root);
    header.digest.logs.extend(logs);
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
    let node = tests::native(false);
    let older = read::import_storage(&node, block::code(1, Some(populated(1, 4).encode())));
    let head = read::import_storage(&node, block::code(2, Some(populated(2, 17).encode())));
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
        assert_eq!(tests::result(&node.module, METHOD, json!([selector])).await, latest);
    }
    for selector in [
        json!(older.number),
        json!(format!("0x{:x}", older.number)),
        json!("safe"),
        json!("finalized"),
    ] {
        assert_eq!(tests::result(&node.module, METHOD, json!([selector])).await, earlier);
    }
    assert_eq!(
        tests::result(&node.module, METHOD, json!({"number_or_hash":"latest"})).await,
        latest
    );
    assert_eq!(node.memo.executions(), 0);
}

#[tokio::test]
async fn count_distinguishes_absent_empty_and_malformed_runtime_blocks() {
    let node = tests::native(false);
    let _ = read::import_storage(&node, block::code(1, None));
    assert_eq!(tests::result(&node.module, METHOD, json!(["latest"])).await, Value::Null);
    let valid = populated(2, 0).encode();
    let _ = read::import_storage(&node, block::code(2, Some(valid.clone())));
    assert_eq!(tests::result(&node.module, METHOD, json!(["latest"])).await, "0x0");
    let mut trailing = valid.clone();
    trailing.push(0);
    for bytes in [valid[..valid.len() - 1].to_vec(), trailing] {
        let _ = read::import_storage(&node, block::code(3, Some(bytes)));
        let answer = tests::response(&node.module, METHOD, json!(["latest"])).await;
        assert_eq!(answer["error"]["code"], -32603, "{answer}");
        assert!(answer.get("result").is_none());
    }
}

#[tokio::test]
async fn count_uses_complete_digests_below_the_state_window_without_runtime_calls() {
    let node = tests::native(false);
    let block = populated(1, 17);
    let _ = read::import_storage(&node, block::code(1, Some(block.encode())));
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
        assert_eq!(tests::result(&node.module, METHOD, json!([selected.number])).await, count);
        assert_eq!(node.memo.executions(), 0);
    }
}

#[tokio::test]
async fn count_requires_kept_state_for_a_hash_only_digest() {
    let node = tests::native(false);
    let _ = read::import_storage(&node, block::code(1, Some(populated(1, 17).encode())));
    let selected =
        append(&node, vec![DigestItem::Consensus(*b"fron", (3_u8, H256::repeat_byte(7)).encode())]);
    assert_eq!(tests::result(&node.module, METHOD, json!([selected.number])).await, "0x11");
    let head = append(&node, Vec::new());
    node.client.finalize_block(head.hash(), None, true).unwrap();
    node.store.record_first_kept_test(head.number).unwrap();
    let answer = tests::response(&node.module, METHOD, json!([selected.number])).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(answer.get("result").is_none());
    assert_eq!(node.memo.executions(), 0);
}

#[tokio::test]
async fn hash_lookup_verifies_candidates_across_finality_and_refuses_duplicate_occurrences() {
    let node = tests::native(false);
    let first_hash = H256::from_low_u64_be(1);
    let collision = H256::from_low_u64_be(2);
    let log = |hash: H256, count: usize| {
        DigestItem::Consensus(*b"fron", (1_u8, hash, vec![H256::repeat_byte(3); count]).encode())
    };
    let first = append(&node, vec![log(first_hash, 2)]);
    let second = append(&node, vec![log(collision, 3)]);
    let method = "eth_getBlockTransactionCountByHash";
    assert_eq!(tests::result(&node.module, method, json!([first_hash])).await, json!("0x2"));
    node.client.finalize_block(second.hash(), None, true).unwrap();
    assert_eq!(tests::result(&node.module, method, json!([collision])).await, json!("0x3"));
    assert_eq!(tests::result(&node.module, method, json!([first_hash])).await, json!("0x2"));
    assert_ne!(first.hash(), first_hash);
    let _ = append(&node, vec![log(first_hash, 4)]);
    let answer = tests::response(&node.module, method, json!([first_hash])).await;
    assert_eq!(
        answer,
        json!({
            "jsonrpc": "2.0", "id": 1,
            "error": {
                "code": -32001,
                "message": "Ethereum hash has multiple retained occurrences",
                "data": first_hash
            }
        })
    );
}

#[tokio::test]
async fn block_base_fee_uses_the_parent_for_both_selectors() {
    let node = tests::native(false);
    let block = block::block(1);
    let code = |quote: u64| {
        let price =
            ("EthereumRuntimeRPCApi_gas_price", Vec::new(), sp_core::U256::from(quote).encode());
        let code = runtime::checking(&read::exports(1, 6), &[price]);
        read::committing(
            code,
            &[(shukuzo_core::block::ethereum::CURRENT_BLOCK, Some(block.encode()))],
        )
    };
    let parent = read::import_storage(&node, code(9));
    let hash = block.header.hash();
    let selected = read::import_storage_at(
        &node,
        &parent,
        code(11),
        vec![DigestItem::Consensus(*b"fron", (1_u8, hash, Vec::<H256>::new()).encode())],
    );
    let by_number =
        tests::result(&node.module, "eth_getBlockByNumber", json!([selected.number, false])).await;
    assert_eq!(by_number["baseFeePerGas"], "0x9");
    let by_hash = tests::result(&node.module, "eth_getBlockByHash", json!([hash, false])).await;
    assert_eq!(by_hash, by_number);
}
