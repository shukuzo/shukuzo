use ethereum::{EIP658ReceiptData, EnvelopedDecodable, EnvelopedEncodable, Log, ReceiptV4};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::Finalizer as _;
use serde_json::{Value, json};
use shukuzo_test_support::runtime;
use sp_core::{Bytes, H256};
use sp_runtime::DigestItem;
use sp_state_machine::StorageCollection;

use crate::rpc::eth::tests::block::{self, number};
use crate::rpc::eth::tests::{self, Native, read};

pub(crate) const METHOD: &str = "debug_getRawReceipts";

pub(crate) fn code(seed: u8, receipts: Option<Vec<u8>>) -> StorageCollection {
    read::committing(
        runtime::checking(&read::exports(seed, 6), &[]),
        &[(shukuzo_core::block::ethereum::CURRENT_RECEIPTS, receipts)],
    )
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
                used_gas: (sp_core::U256::from(1) << 72)
                    + sp_core::U256::from(seed)
                    + sp_core::U256::from((index + 1) * 21_000),
                logs_bloom: Default::default(),
                logs: vec![Log {
                    address: sp_core::H160::repeat_byte(seed + index as u8),
                    topics: vec![H256::repeat_byte(seed), H256::repeat_byte(index as u8)],
                    data: vec![0, seed, index as u8],
                }],
            })
        })
        .collect()
}

pub(crate) fn current(node: &Native, at: H256) -> Vec<ReceiptV4> {
    let raw = read::stored(node, &shukuzo_core::block::ethereum::CURRENT_RECEIPTS, at).unwrap();
    Vec::<ReceiptV4>::decode_all(&mut &raw[..]).unwrap()
}

pub(crate) fn expected(receipts: &[ReceiptV4]) -> Value {
    json!(
        receipts
            .iter()
            .map(|receipt| Bytes(EnvelopedEncodable::encode(receipt).to_vec()))
            .collect::<Vec<_>>()
    )
}

#[tokio::test]
async fn raw_receipts_match_stored_envelopes_at_the_head_and_an_older_kept_block() {
    let node = tests::native(false);
    let older = read::import_storage(&node, code(1, Some(receipts(1).encode())));
    let head = read::import_storage(&node, code(2, Some(receipts(2).encode())));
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
        assert_eq!(tests::result(&node.module, METHOD, json!([selector])).await, latest);
    }
    for selector in [json!(older.number), json!("safe"), json!("finalized")] {
        assert_eq!(tests::result(&node.module, METHOD, json!([selector])).await, earlier);
    }
    let answer = tests::result(&node.module, METHOD, json!({"number":"latest"})).await;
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
    assert_eq!(node.memo.executions(), 0);
}

#[tokio::test]
async fn raw_receipts_distinguish_an_authenticated_empty_set_from_missing_or_malformed_sources() {
    let node = tests::native(false);
    let answer = tests::response(&node.module, METHOD, json!(["latest"])).await;
    assert_eq!(
        answer["error"],
        json!({"code":-32603,"message":"Ethereum runtime API is unavailable"})
    );
    let _ = read::import_storage(&node, code(1, Some(Vec::<ReceiptV4>::new().encode())));
    assert_eq!(tests::result(&node.module, METHOD, json!(["latest"])).await, json!([]));
    let valid = receipts(2).encode();
    let mut trailing = valid.clone();
    trailing.push(0);
    for bytes in [None, Some(vec![2]), Some(valid[..valid.len() - 1].to_vec()), Some(trailing)] {
        let _ = read::import_storage(&node, code(2, bytes));
        let answer = tests::response(&node.module, METHOD, json!(["latest"])).await;
        assert_eq!(answer["error"]["code"], -32603, "{answer}");
        assert!(answer.get("result").is_none());
    }
}

#[tokio::test]
async fn raw_receipts_require_kept_state_even_with_a_complete_block_digest() {
    let node = tests::native(false);
    let _ = read::import_storage(&node, code(1, Some(receipts(1).encode())));
    let selected = number::append(
        &node,
        vec![DigestItem::Consensus(*b"fron", (2_u8, block::block(7)).encode())],
    );
    assert_eq!(
        tests::result(&node.module, METHOD, json!([selected.number])).await,
        expected(&current(&node, selected.hash()))
    );
    let head = number::append(&node, Vec::new());
    node.client.finalize_block(head.hash(), None, true).unwrap();
    node.store.record_first_kept_test(head.number).unwrap();
    let _ = node.client.state_at(selected.hash()).unwrap_err();
    let answer = tests::response(&node.module, METHOD, json!([selected.number])).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(answer.get("result").is_none());
    assert_eq!(node.memo.executions(), 0);
}

#[tokio::test]
async fn raw_receipts_do_not_read_unrelated_block_digests() {
    let node = tests::native(false);
    let _ = read::import_storage(&node, code(1, Some(receipts(1).encode())));
    let selected = number::append(&node, vec![DigestItem::Consensus(*b"fron", vec![u8::MAX])]);
    assert_eq!(
        tests::result(&node.module, METHOD, json!([selected.number])).await,
        expected(&current(&node, selected.hash()))
    );
    assert_eq!(node.memo.executions(), 0);
}
