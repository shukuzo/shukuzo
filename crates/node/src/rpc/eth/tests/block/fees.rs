use crate::rpc::eth::fee::Prices;
use crate::rpc::eth::tests::block::{raw, receipts, transactions};
use crate::rpc::eth::tests::read::{committing, import, import_storage};
use crate::rpc::eth::tests::{native, response, result};
use ethereum::{BlockV3, ReceiptV4, TransactionV3};
use parity_scale_codec::Encode as _;
use serde_json::{Value, json};
use shukuzo_core::block::ethereum::{CURRENT_BLOCK, CURRENT_RECEIPTS, CURRENT_STATUSES};
use shukuzo_test_support::runtime;
use sp_core::U256;
use sp_state_machine::StorageCollection;
use sp_version::RuntimeVersion;

mod finney;

fn version(spec: u32) -> RuntimeVersion {
    runtime::version(
        "ethereum",
        spec,
        1,
        &[("Core", 4), ("Metadata", 1), ("EthereumRuntimeRPCApi", 6)],
    )
}

#[test]
fn charged_prices_cover_zero_caps_capped_tips_and_all_envelopes_at_the_fork() {
    let base = U256::from(10);
    let before = Prices::new(&base, 372);
    let after = Prices::new(&base, 373);
    let block = raw::typed(1);
    for (cap, tip, previous) in [(0, 0, 0), (10, 0, 10), (20, 3, 13), (12, 8, 12)] {
        let cap = U256::from(cap);
        let tip = U256::from(tip);
        for mut envelope in block.transactions.clone() {
            let charged_before = match &mut envelope {
                TransactionV3::Legacy(legacy) => {
                    legacy.gas_price = cap;
                    cap
                }
                TransactionV3::EIP2930(access) => {
                    access.gas_price = cap;
                    cap
                }
                TransactionV3::EIP1559(dynamic) => {
                    dynamic.max_fee_per_gas = cap;
                    dynamic.max_priority_fee_per_gas = tip;
                    U256::from(previous)
                }
                TransactionV3::EIP7702(set_code) => {
                    set_code.max_fee_per_gas = cap;
                    set_code.max_priority_fee_per_gas = tip;
                    U256::from(previous)
                }
            };
            assert_eq!(before.charged(&envelope), charged_before);
            let charged_after = if cap.is_zero() { cap } else { base };
            assert_eq!(after.charged(&envelope), charged_after);
        }
    }
}

fn code(spec: u32, base: u64, block: &BlockV3, seed: u8) -> StorageCollection {
    let statuses = transactions::statuses(seed, block);
    let mut receipts = receipts::receipts(seed);
    for (index, receipt) in receipts.iter_mut().enumerate() {
        let fields = match receipt {
            ReceiptV4::Legacy(fields)
            | ReceiptV4::EIP2930(fields)
            | ReceiptV4::EIP1559(fields)
            | ReceiptV4::EIP7702(fields) => fields,
        };
        fields.used_gas = U256::from((index + 1) * 21_000);
    }
    let code = runtime::checking(
        &[
            ("Core_version", version(spec).encode()),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ],
        &[("EthereumRuntimeRPCApi_gas_price", Vec::new(), U256::from(base).encode())],
    );
    committing(
        code,
        &[
            (CURRENT_BLOCK, Some(block.encode())),
            (CURRENT_RECEIPTS, Some(receipts.encode())),
            (CURRENT_STATUSES, Some(statuses.encode())),
        ],
    )
}

#[tokio::test]
async fn mined_prices_and_fee_history_follow_the_parent_across_the_tip_boundary() {
    let node = native(false);
    let mut block = raw::typed(1);
    block.header.gas_used = U256::from(84_000);
    let _ = import_storage(&node, code(372, 7, &block, 1));
    let upgrade = import_storage(&node, code(373, 8, &block, 1));
    let after = import_storage(&node, code(373, 9, &block, 1));
    for (height, base, prices, bids) in [
        (upgrade.number, 7, [10, 10, 9, 10], [10, 10, 9, 10]),
        (after.number, 8, [8, 8, 8, 8], [10, 10, 8, 8]),
    ] {
        let answer = result(&node.module, "eth_getBlockByNumber", json!([height, true])).await;
        assert_eq!(answer["baseFeePerGas"], json!(U256::from(base)));
        let receipts = result(&node.module, "eth_getBlockReceipts", json!([height])).await;
        for index in 0..prices.len() {
            assert_eq!(receipts[index]["effectiveGasPrice"], json!(U256::from(prices[index])));
            let transaction = result(
                &node.module,
                "eth_getTransactionByBlockNumberAndIndex",
                json!([height, index]),
            )
            .await;
            assert_eq!(transaction["gasPrice"], json!(U256::from(bids[index])));
            assert_eq!(answer["transactions"][index], transaction);
        }
    }
    let history =
        result(&node.module, "eth_feeHistory", json!([2, after.number, [0, 50, 100]])).await;
    assert_eq!(history["oldestBlock"], json!(U256::from(upgrade.number)));
    assert_eq!(history["baseFeePerGas"], json!(["0x7", "0x8", "0x9"]));
    assert_eq!(history["reward"], json!([["0x2", "0x3", "0x3"], ["0x0", "0x0", "0x0"]]));
    assert_eq!(result(&node.module, "eth_maxPriorityFeePerGas", json!([])).await, "0x0");
    assert_eq!(result(&node.module, "eth_gasPrice", json!([])).await, "0x9");
    let absent = result(&node.module, "eth_feeHistory", json!([1, after.number])).await;
    assert_eq!(absent["reward"], Value::Null);
}

#[tokio::test]
async fn a_failed_parent_quote_makes_the_mined_fee_unavailable() {
    let node = native(false);
    let block = raw::typed(1);
    let parent = runtime::checking(
        &[
            ("Core_version", version(373).encode()),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ],
        &[],
    );
    let _ = import(&node, parent);
    let selected = import_storage(&node, code(373, 8, &block, 1));
    let answer =
        response(&node.module, "eth_getBlockByNumber", json!([selected.number, false])).await;
    assert!(answer.get("result").is_none());
    assert_eq!(answer["error"]["code"], -32001, "{answer}");
    assert_eq!(answer["error"]["message"], "Ethereum fee source is unavailable");
    assert!(
        answer["error"]["data"]["message"]
            .as_str()
            .unwrap()
            .starts_with("Fetch Ethereum gas price failed"),
        "{answer}"
    );
}

#[tokio::test]
async fn max_priority_fee_uses_the_lowest_paid_percentile_in_twenty_blocks() {
    let node = native(false);
    let mut block = raw::typed(1);
    block.header.gas_used = U256::from(84_000);
    let _ = import_storage(&node, code(372, 9, &block, 1));
    let common = code(372, 7, &block, 1);
    for _ in 0..20 {
        let _ = import_storage(&node, common.clone());
    }
    assert_eq!(result(&node.module, "eth_maxPriorityFeePerGas", json!([])).await, "0x2");
    let _ = import_storage(&node, common);
    assert_eq!(result(&node.module, "eth_maxPriorityFeePerGas", json!([])).await, "0x3");
}

#[tokio::test]
async fn fee_history_omits_rewards_for_absent_null_and_empty_percentiles() {
    let node = native(false);
    let mut block = raw::typed(1);
    block.header.gas_used = U256::from(84_000);
    let _ = import_storage(&node, code(373, 7, &block, 1));
    let selected = import_storage(&node, code(373, 8, &block, 1));
    let omitted = result(&node.module, "eth_feeHistory", json!([1, selected.number])).await;
    assert!(omitted.as_object().unwrap()["reward"].is_null());
    assert_eq!(omitted["baseFeePerGas"], json!(["0x7", "0x8"]));
    for percentiles in [Value::Null, json!([])] {
        let fee_history =
            result(&node.module, "eth_feeHistory", json!([1, selected.number, percentiles])).await;
        assert_eq!(fee_history, omitted);
    }
}
