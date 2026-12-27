use ethereum::{BlockV3, PartialHeader, ReceiptV4, TransactionV3};
use parity_scale_codec::Encode as _;
use serde_json::{Value, json};
use shukuzo_core::block;
use shukuzo_test_support::runtime;
use sp_state_machine::StorageCollection;
use sp_version::RuntimeVersion;

use crate::rpc::eth::fee::Prices;
use crate::rpc::eth::tests::block::{raw, receipts, transactions};
use crate::rpc::eth::tests::{self, read};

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
    let base = sp_core::U256::from(10);
    let before = Prices::new(&base, 372);
    let after = Prices::new(&base, 373);
    let block = raw::typed(1);
    for (cap, tip, previous) in [(0, 0, 0), (10, 0, 10), (20, 3, 13), (12, 8, 12)] {
        let cap = sp_core::U256::from(cap);
        let tip = sp_core::U256::from(tip);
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
                    sp_core::U256::from(previous)
                }
                TransactionV3::EIP7702(set_code) => {
                    set_code.max_fee_per_gas = cap;
                    set_code.max_priority_fee_per_gas = tip;
                    sp_core::U256::from(previous)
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
        fields.used_gas = sp_core::U256::from((index + 1) * 21_000);
    }
    let code = runtime::checking(
        &[
            ("Core_version", version(spec).encode()),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ],
        &[("EthereumRuntimeRPCApi_gas_price", Vec::new(), sp_core::U256::from(base).encode())],
    );
    read::committing(
        code,
        &[
            (block::ethereum::CURRENT_BLOCK, Some(block.encode())),
            (block::ethereum::CURRENT_RECEIPTS, Some(receipts.encode())),
            (block::ethereum::CURRENT_STATUSES, Some(statuses.encode())),
        ],
    )
}

#[tokio::test]
async fn mined_prices_and_fee_history_follow_the_parent_across_the_tip_boundary() {
    let node = tests::native();
    let mut block = raw::typed(1);
    block.header.gas_used = sp_core::U256::from(84_000);
    let _ = read::import_storage(&node, code(372, 7, &block, 1));
    let upgrade = read::import_storage(&node, code(373, 8, &block, 1));
    let after = read::import_storage(&node, code(373, 9, &block, 1));
    for (height, base, prices, bids) in [
        (upgrade.number, 7, [10, 10, 9, 10], [10, 10, 9, 10]),
        (after.number, 8, [8, 8, 8, 8], [10, 10, 8, 8]),
    ] {
        let answer =
            tests::result(&node.module, "eth_getBlockByNumber", json!([height, true])).await;
        assert_eq!(answer["baseFeePerGas"], json!(sp_core::U256::from(base)));
        let receipts = tests::result(&node.module, "eth_getBlockReceipts", json!([height])).await;
        for index in 0..prices.len() {
            assert_eq!(
                receipts[index]["effectiveGasPrice"],
                json!(sp_core::U256::from(prices[index]))
            );
            let transaction = tests::result(
                &node.module,
                "eth_getTransactionByBlockNumberAndIndex",
                json!([height, index]),
            )
            .await;
            assert_eq!(transaction["gasPrice"], json!(sp_core::U256::from(bids[index])));
            assert_eq!(answer["transactions"][index], transaction);
        }
        let omitted = tests::result(&node.module, "eth_feeHistory", json!([1, height])).await;
        assert!(omitted.as_object().unwrap()["reward"].is_null());
        assert_eq!(
            omitted["baseFeePerGas"],
            json!([sp_core::U256::from(base), sp_core::U256::from(base + 1)])
        );
        for percentiles in [Value::Null, json!([])] {
            let fee_history =
                tests::result(&node.module, "eth_feeHistory", json!([1, height, percentiles]))
                    .await;
            assert_eq!(fee_history, omitted);
        }
    }
    let history =
        tests::result(&node.module, "eth_feeHistory", json!([2, after.number, [0, 50, 100]])).await;
    assert_eq!(history["oldestBlock"], json!(sp_core::U256::from(upgrade.number)));
    assert_eq!(history["baseFeePerGas"], json!(["0x7", "0x8", "0x9"]));
    assert_eq!(history["reward"], json!([["0x2", "0x3", "0x3"], ["0x0", "0x0", "0x0"]]));
    assert_eq!(tests::result(&node.module, "eth_maxPriorityFeePerGas", json!([])).await, "0x0");
    assert_eq!(tests::result(&node.module, "eth_gasPrice", json!([])).await, "0x9");
}

#[tokio::test]
async fn a_failed_parent_quote_makes_the_mined_fee_unavailable() {
    let node = tests::native();
    let block = raw::typed(1);
    let parent = runtime::checking(
        &[
            ("Core_version", version(373).encode()),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ],
        &[],
    );
    let _ = read::import(&node, parent);
    let selected = read::import_storage(&node, code(373, 8, &block, 1));
    let answer =
        tests::response(&node.module, "eth_getBlockByNumber", json!([selected.number, false]))
            .await;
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
    let node = tests::native();
    let mut block = raw::typed(1);
    block.header.gas_used = sp_core::U256::from(84_000);
    let _ = read::import_storage(&node, code(372, 9, &block, 1));
    let common = code(372, 7, &block, 1);
    for _ in 0..20 {
        let _ = read::import_storage(&node, common.clone());
    }
    assert_eq!(tests::result(&node.module, "eth_maxPriorityFeePerGas", json!([])).await, "0x2");
    let _ = read::import_storage(&node, common);
    assert_eq!(tests::result(&node.module, "eth_maxPriorityFeePerGas", json!([])).await, "0x3");
}

#[tokio::test]
async fn fee_history_rejects_non_canonical_blocks_oversized_preflight_and_bad_gas_ratios() {
    let node = tests::native();
    let make_block = |number: u8, gas_used: u64, gas_limit: u64| {
        BlockV3::new(
            PartialHeader {
                parent_hash: sp_core::H256::repeat_byte(number),
                beneficiary: sp_core::H160::zero(),
                state_root: sp_core::H256::zero(),
                receipts_root: sp_core::H256::zero(),
                logs_bloom: Default::default(),
                difficulty: sp_core::U256::zero(),
                number: sp_core::U256::from(number),
                gas_limit: sp_core::U256::from(gas_limit),
                gas_used: sp_core::U256::from(gas_used),
                timestamp: u64::from(number) * 12_000,
                extra_data: Vec::new(),
                mix_hash: sp_core::H256::zero(),
                nonce: Default::default(),
            },
            Vec::new(),
            Vec::new(),
        )
    };
    let runtime_code = runtime::checking(
        &read::exports(1, 6),
        &[("EthereumRuntimeRPCApi_gas_price", Vec::new(), sp_core::U256::from(10).encode())],
    );
    let common = read::import_storage(
        &node,
        read::committing(
            runtime_code.clone(),
            &[(block::ethereum::CURRENT_BLOCK, Some(make_block(1, 0, 30_000_000).encode()))],
        ),
    );

    // Build a 2-block canonical branch and a 1-block non-canonical side fork off `common`.
    let side_eth = make_block(2, 0, 30_000_000);
    let side_digest = sp_runtime::DigestItem::Consensus(
        *b"fron",
        (1_u8, side_eth.header.hash(), Vec::<sp_core::H256>::new()).encode(),
    );
    let _side = read::import_storage_at(
        &node,
        &common,
        read::committing(
            runtime_code.clone(),
            &[(block::ethereum::CURRENT_BLOCK, Some(side_eth.encode()))],
        ),
        vec![side_digest],
    );
    let canon1 = read::import_storage_at(
        &node,
        &common,
        read::committing(
            runtime_code.clone(),
            &[(block::ethereum::CURRENT_BLOCK, Some(make_block(3, 0, 30_000_000).encode()))],
        ),
        Vec::new(),
    );
    let _canon2 = read::import_storage_at(
        &node,
        &canon1,
        read::committing(
            runtime_code,
            &[(block::ethereum::CURRENT_BLOCK, Some(make_block(4, 100, 50).encode()))],
        ),
        Vec::new(),
    );

    // Non-canonical block hash is refused before sampling.
    let non_canon = tests::response(
        &node.module,
        "eth_feeHistory",
        json!([1, {"blockHash": side_eth.header.hash(), "requireCanonical": false}]),
    )
    .await;
    assert_eq!(
        non_canon["error"],
        json!({"code": -32603, "message": "fee history requires a canonical block"})
    );

    // `gas_used > gas_limit` is refused with an invalid gas ratio error.
    let bad_ratio = tests::response(&node.module, "eth_feeHistory", json!([1, "latest"])).await;
    assert_eq!(
        bad_ratio["error"],
        json!({"code": -32603, "message": "invalid Ethereum block gas ratio"})
    );

    // ResponseLimit preflight rejects before reading blocks when `count * percentiles * 5 > max`.
    let mut small = node.module.clone();
    let _ = small
        .extensions_mut()
        .insert(crate::rpc::answer::tests::response(64, &jsonrpsee::types::Id::Null));
    let percentiles: Vec<f64> = (0..20).map(f64::from).collect();
    let oversized =
        tests::response(&small, "eth_feeHistory", json!([2, "latest", percentiles])).await;
    assert_eq!(oversized["error"]["code"], -32008, "{oversized}");
}
