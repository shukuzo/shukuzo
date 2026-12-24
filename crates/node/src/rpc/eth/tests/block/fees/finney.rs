use ethereum::eip2930::TransactionSignature;
use ethereum::{
    BlockV3, EIP658ReceiptData, EIP1559Transaction, EIP2930Transaction, Header, LegacyTransaction,
    Log, ReceiptV4, TransactionAction, TransactionV3, legacy,
};
use parity_scale_codec::Encode as _;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use shukuzo_test_support::runtime;
use sp_core::{Bytes, H160, H256, U256};
use sp_runtime::DigestItem;
use sp_state_machine::StorageCollection;

use crate::rpc::eth::logs::RawFilter;
use crate::rpc::eth::tests::block::{Status, block};
use crate::rpc::eth::tests::{self, Native, read};

const STOCK: &str = "https://archive.sub.latent.to";
const WEI_PER_RAO: u64 = 1_000_000_000;
const VECTORS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../vectors/finney/ethereum-fees");

#[derive(Deserialize)]
struct Exchange {
    endpoint: String,
    request: String,
    response: String,
}

fn exchanges(vector: u32) -> Vec<(Value, Value)> {
    let raw = std::fs::read_to_string(format!("{VECTORS}/V{vector}.ndjson")).unwrap();
    raw.lines()
        .map(|line| serde_json::from_str::<Exchange>(line).unwrap())
        .filter(|row| row.endpoint == STOCK)
        .map(|row| {
            let request: Value = serde_json::from_str(&row.request).unwrap();
            let response: Value = serde_json::from_str(&row.response).unwrap();
            assert_eq!(response["id"], request["id"]);
            assert_eq!(response["jsonrpc"], "2.0");
            (request, response.as_object().unwrap()["result"].clone())
        })
        .collect()
}

fn decode<T: DeserializeOwned>(value: &Value) -> T {
    serde_json::from_value(value.clone()).unwrap()
}

fn quantity(value: &Value) -> U256 {
    decode(value)
}

fn signature_part(value: &Value) -> H256 {
    H256::from(quantity(value).to_big_endian())
}

fn envelope(row: &Value) -> TransactionV3 {
    let nonce = quantity(&row["nonce"]);
    let gas_limit = quantity(&row["gas"]);
    let action = decode::<Option<H160>>(&row["to"])
        .map_or(TransactionAction::Create, TransactionAction::Call);
    let value = quantity(&row["value"]);
    let input = decode::<Bytes>(&row["input"]).0;
    let signature_r = signature_part(&row["r"]);
    let signature_s = signature_part(&row["s"]);
    let kind = row["type"].as_str().unwrap();
    if kind == "0x0" {
        let signature = legacy::TransactionSignature::new(
            quantity(&row["v"]).as_u64(),
            signature_r,
            signature_s,
        )
        .unwrap();
        return TransactionV3::Legacy(LegacyTransaction {
            nonce,
            gas_limit,
            action,
            value,
            input,
            signature,
            gas_price: quantity(&row["gasPrice"]),
        });
    }
    let signature = TransactionSignature::new(
        quantity(&row["yParity"]) == U256::one(),
        signature_r,
        signature_s,
    )
    .unwrap();
    let chain_id = quantity(&row["chainId"]).as_u64();
    let access_list = decode(&row["accessList"]);
    match kind {
        "0x1" => TransactionV3::EIP2930(EIP2930Transaction {
            chain_id,
            nonce,
            gas_limit,
            action,
            value,
            input,
            access_list,
            signature,
            gas_price: quantity(&row["gasPrice"]),
        }),
        "0x2" => TransactionV3::EIP1559(EIP1559Transaction {
            chain_id,
            nonce,
            gas_limit,
            action,
            value,
            input,
            access_list,
            signature,
            max_fee_per_gas: quantity(&row["maxFeePerGas"]),
            max_priority_fee_per_gas: quantity(&row["maxPriorityFeePerGas"]),
        }),
        _ => panic!("unexpected Finney vector transaction type {kind}"),
    }
}

fn header(row: &Value) -> Header {
    Header {
        parent_hash: decode(&row["parentHash"]),
        ommers_hash: decode(&row["sha3Uncles"]),
        beneficiary: decode(&row["miner"]),
        state_root: decode(&row["stateRoot"]),
        transactions_root: decode(&row["transactionsRoot"]),
        receipts_root: decode(&row["receiptsRoot"]),
        logs_bloom: decode(&row["logsBloom"]),
        difficulty: quantity(&row["difficulty"]),
        number: quantity(&row["number"]),
        gas_limit: quantity(&row["gasLimit"]),
        gas_used: quantity(&row["gasUsed"]),
        timestamp: quantity(&row["timestamp"]).as_u64() * 1000,
        extra_data: decode::<Bytes>(&row["extraData"]).0,
        mix_hash: H256::zero(),
        nonce: decode(&row["nonce"]),
    }
}

fn block_from(row: &Value) -> BlockV3 {
    assert_eq!(row["uncles"], json!([]));
    let transactions = row["transactions"].as_array().unwrap().iter().map(|row| {
        let transaction = envelope(row);
        assert_eq!(json!(transaction.hash()), row["hash"]);
        transaction
    });
    BlockV3 { header: header(row), transactions: transactions.collect(), ommers: Vec::new() }
}

fn logs(row: &Value) -> Vec<Log> {
    row["logs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|log| Log {
            address: decode(&log["address"]),
            topics: decode(&log["topics"]),
            data: decode::<Bytes>(&log["data"]).0,
        })
        .collect()
}

fn receipts(transactions: &[Value], index: usize, row: &Value, gas_used: U256) -> Vec<ReceiptV4> {
    let target = EIP658ReceiptData {
        status_code: quantity(&row["status"]).as_u32() as u8,
        used_gas: quantity(&row["cumulativeGasUsed"]),
        logs_bloom: decode(&row["logsBloom"]),
        logs: logs(row),
    };
    let preceding_gas = target.used_gas - quantity(&row["gasUsed"]);
    let preceding_logs = row["logs"].get(0).map_or(0, |log| quantity(&log["logIndex"]).as_usize());
    transactions
        .iter()
        .enumerate()
        .map(|(position, transaction)| {
            // Only the selected receipt is recorded. The other rows supply its gas and log prefixes.
            let fields = if position == index {
                target.clone()
            } else {
                let logs = if position == 0 && index != 0 {
                    vec![
                        Log { address: H160::zero(), topics: Vec::new(), data: Vec::new() };
                        preceding_logs
                    ]
                } else {
                    Vec::new()
                };
                EIP658ReceiptData {
                    status_code: 1,
                    used_gas: if position < index { preceding_gas } else { gas_used },
                    logs_bloom: Default::default(),
                    logs,
                }
            };
            match transaction["type"].as_str().unwrap() {
                "0x0" => ReceiptV4::Legacy(fields),
                "0x1" => ReceiptV4::EIP2930(fields),
                "0x2" => ReceiptV4::EIP1559(fields),
                kind => panic!("unexpected Finney vector receipt type {kind}"),
            }
        })
        .collect()
}

fn statuses(transactions: &[Value]) -> Vec<Status> {
    transactions
        .iter()
        .map(|row| {
            (
                decode(&row["hash"]),
                quantity(&row["transactionIndex"]).as_u32(),
                decode(&row["from"]),
                decode(&row["to"]),
                decode(&row["creates"]),
                Vec::new(),
                [0; 256],
            )
        })
        .collect()
}

fn code(
    spec: u32,
    quote: U256,
    block: &BlockV3,
    calls: &[(&str, Vec<u8>, Vec<u8>)],
) -> StorageCollection {
    let mut exports = vec![("EthereumRuntimeRPCApi_gas_price", Vec::new(), quote.encode())];
    exports.extend_from_slice(calls);
    let code = runtime::checking(
        &[
            ("Core_version", tests::block::fees::version(spec).encode()),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ],
        &exports,
    );
    read::committing(code, &[(shukuzo_core::block::ethereum::CURRENT_BLOCK, Some(block.encode()))])
}

async fn mined_price(vector: u32, spec: u32, expected_price: u64) {
    let rows = exchanges(vector);
    let [
        (tx_req, transaction),
        (receipt_req, receipt),
        (_, mined),
        (_, parent),
        (before_req, before),
        (after_req, after),
    ] = rows.as_slice()
    else {
        panic!("expected six stock responses for V{vector}")
    };
    let block = block_from(mined);
    let transactions = mined["transactions"].as_array().unwrap();
    let index = quantity(&transaction["transactionIndex"]).as_usize();
    assert_eq!(&transactions[index], transaction, "V{vector}");
    let sender: H160 = decode(&transaction["from"]);
    let before_balance = quantity(before);
    let after_balance = quantity(after);
    let node = tests::native();
    let older = read::import_storage(
        &node,
        code(
            spec,
            quantity(&parent["baseFeePerGas"]),
            &BlockV3 { header: header(parent), transactions: Vec::new(), ommers: Vec::new() },
            &[(
                "EthereumRuntimeRPCApi_account_basic",
                sender.encode(),
                (before_balance, U256::zero()).encode(),
            )],
        ),
    );
    let mut changes = code(
        spec,
        quantity(&mined["baseFeePerGas"]),
        &block,
        &[(
            "EthereumRuntimeRPCApi_account_basic",
            sender.encode(),
            (after_balance, U256::zero()).encode(),
        )],
    );
    let receipts = receipts(transactions, index, receipt, block.header.gas_used);
    changes.push((
        shukuzo_core::block::ethereum::CURRENT_STATUSES.to_vec(),
        Some(statuses(transactions).encode()),
    ));
    changes
        .push((shukuzo_core::block::ethereum::CURRENT_RECEIPTS.to_vec(), Some(receipts.encode())));
    let selected = read::import_storage_at(
        &node,
        &older,
        changes,
        vec![DigestItem::Consensus(*b"fron", (2_u8, &block).encode())],
    );

    // Stock exposes timestamps only at second precision. Bind the fixture's block coordinates
    // to the reconstructed header and preserve all other recorded transaction and receipt fields.
    let hash = json!(block.header.hash());
    let mut expected_tx = transaction.clone();
    expected_tx["blockHash"] = hash.clone();
    if transaction["type"] == "0x2" {
        expected_tx["gasPrice"] = json!(U256::from(expected_price));
    }
    let by_hash =
        tests::result(&node.module, tx_req["method"].as_str().unwrap(), tx_req["params"].clone())
            .await;
    assert_eq!(by_hash, expected_tx, "V{vector}");
    assert_eq!(
        tests::result(&node.module, "eth_getTransactionByBlockHashAndIndex", json!([hash, index]))
            .await,
        expected_tx,
        "V{vector}"
    );
    assert_eq!(
        tests::result(
            &node.module,
            "eth_getTransactionByBlockNumberAndIndex",
            json!([selected.number, index])
        )
        .await,
        expected_tx,
        "V{vector}"
    );
    let rich =
        tests::result(&node.module, "eth_getBlockByNumber", json!([selected.number, true])).await;
    assert_eq!(rich["baseFeePerGas"], parent["baseFeePerGas"], "V{vector}");
    assert_eq!(rich["transactions"][index], expected_tx, "V{vector}");

    let actual_receipt = tests::result(
        &node.module,
        receipt_req["method"].as_str().unwrap(),
        receipt_req["params"].clone(),
    )
    .await;
    let mut expected_receipt = receipt.clone();
    expected_receipt["blockHash"] = hash.clone();
    for log in expected_receipt["logs"].as_array_mut().unwrap() {
        log["blockHash"] = hash.clone();
    }
    expected_receipt["effectiveGasPrice"] = json!(U256::from(expected_price));
    assert_eq!(actual_receipt, expected_receipt, "V{vector}");
    let all = tests::result(&node.module, "eth_getBlockReceipts", json!([selected.number])).await;
    assert_eq!(all[index], actual_receipt, "V{vector}");

    let before = balance(&node, before_req, older.number).await;
    let after = balance(&node, after_req, selected.number).await;
    assert_eq!((before, after), (before_balance, after_balance), "V{vector}");
    let gas = quantity(&actual_receipt["gasUsed"]);
    let price = quantity(&actual_receipt["effectiveGasPrice"]);
    let value = quantity(&transaction["value"]);
    let unit = U256::from(WEI_PER_RAO);
    assert_eq!(before - after, (price * gas / unit + value / unit) * unit, "V{vector}");
}

async fn balance(node: &Native, request: &Value, height: u32) -> U256 {
    quantity(
        &tests::result(
            &node.module,
            request["method"].as_str().unwrap(),
            json!([request["params"][0], height]),
        )
        .await,
    )
}

#[tokio::test]
async fn mined_prices_match_finney_sender_balances_and_signed_bids() {
    for (vector, spec, paid) in [
        (1, 497, 5_000_000_000),
        (2, 497, 5_000_000_000),
        (3, 372, 12_000_000_000),
        (4, 373, 10_000_000_000),
        (5, 372, 12_000_000_000),
        (6, 372, 11_500_000_000),
        (7, 374, 10_000_000_000),
        (8, 467, 10_000_000_000),
        (9, 467, 9_265_780_000),
        (10, 467, 9_265_780_000),
        (11, 447, 10_000_000_000),
        (12, 277, 12_000_000_000),
        (15, 372, 11_078_161_087),
        (16, 372, 12_000_000_000),
        (17, 365, 10_000_000_000),
        (18, 373, 10_000_000_000),
        (19, 218, 12_000_000_000),
    ] {
        mined_price(vector, spec, paid).await;
    }
}

#[tokio::test]
async fn block_headers_follow_the_parent_through_finney_base_fee_motion() {
    let mut rows = exchanges(13);
    rows.sort_by_key(|(_, row)| quantity(&row["number"]));
    let node = tests::native();
    let ((_, parent), blocks) = rows.split_first().unwrap();
    assert_eq!(blocks.len(), 3);
    let predecessor =
        BlockV3 { header: header(parent), transactions: Vec::new(), ommers: Vec::new() };
    let mut previous = quantity(&parent["baseFeePerGas"]);
    let _ = read::import_storage(&node, code(497, previous, &predecessor, &[]));
    for (_, row) in blocks {
        let quote = quantity(&row["baseFeePerGas"]);
        let selected = read::import_storage(&node, code(497, quote, &block_from(row), &[]));
        let actual =
            tests::result(&node.module, "eth_getBlockByNumber", json!([selected.number, true]))
                .await;
        assert_eq!(actual["baseFeePerGas"], json!(previous), "{}", row["number"]);
        assert_eq!(actual["number"], row["number"]);
        assert_eq!(actual["gasUsed"], row["gasUsed"]);
        previous = quote;
    }
}

#[tokio::test]
async fn fee_history_shifts_quotes_and_reports_paid_rewards() {
    let raw = std::fs::read_to_string(format!("{VECTORS}/V14.jsonl")).unwrap();
    let rows: Vec<_> = raw
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row["endpoint"] == STOCK && row["method"] == "eth_feeHistory")
        .collect();
    assert_eq!(rows.len(), 2);
    for row in rows {
        let node = tests::native();
        let stock = &row["response"]["result"];
        let stock_fees = stock["baseFeePerGas"].as_array().unwrap();
        let ratios = stock["gasUsedRatio"].as_array().unwrap();
        let points = row["params"][2].as_array().unwrap();
        let mut sample = block(1);
        sample.header.gas_limit = U256::from(75_000_000);
        let floor = U256::from(5_000_000_000_u64);
        let _ = read::import_storage(&node, code(497, floor, &sample, &[]));
        let mut height = 0;
        for (quote, ratio) in stock_fees.iter().zip(ratios) {
            sample.header.gas_used =
                U256::from((ratio.as_f64().unwrap() * 75_000_000.0).round() as u64);
            height = read::import_storage(&node, code(497, quantity(quote), &sample, &[])).number;
        }
        let count = ratios.len();
        let actual = tests::result(
            &node.module,
            "eth_feeHistory",
            json!([row["params"][0], height, points]),
        )
        .await;
        assert_eq!(actual["oldestBlock"], json!(U256::from(height + 1 - count as u32)));
        assert_eq!(actual["gasUsedRatio"], stock["gasUsedRatio"]);
        let mut fees = vec![json!(floor)];
        fees.extend_from_slice(&stock_fees[..count]);
        assert_eq!(actual["baseFeePerGas"], json!(fees));
        assert_ne!(actual["baseFeePerGas"][count], stock_fees[count]);
        assert_eq!(actual["baseFeePerGas"][count], json!(floor));
        assert_ne!(actual["reward"], stock["reward"]);
        assert_eq!(actual["reward"], json!(vec![vec!["0x0"; points.len()]; count]));
    }
}

#[test]
fn recorded_blooms_admit_every_log_their_block_and_receipt_accrue() {
    let bloom = |row: &Value| -> [u8; 256] {
        let digits = row["logsBloom"].as_str().unwrap().strip_prefix("0x").unwrap();
        hex::decode(digits).unwrap().try_into().unwrap()
    };
    let admits = |filter: Value, bloom: &[u8; 256]| {
        serde_json::from_str::<RawFilter>(&filter.to_string())
            .unwrap()
            .into_filter()
            .unwrap()
            .bloom()
            .admits(bloom)
    };
    let (mut checked, mut empty) = (0, 0);
    for vector in (1..=19).filter(|vector| *vector != 14) {
        let rows = exchanges(vector);
        let receipts = rows.iter().filter(|(_, row)| row["logs"].is_array());
        for (_, receipt) in receipts {
            let blocks = rows.iter().filter(|(_, row)| {
                row["transactions"].is_array() && row["hash"] == receipt["blockHash"]
            });
            let blooms: Vec<_> =
                core::iter::once(bloom(receipt)).chain(blocks.map(|(_, row)| bloom(row))).collect();
            let logs = receipt["logs"].as_array().unwrap();
            if logs.is_empty() {
                assert!(blooms[0].iter().all(|byte| *byte == 0), "V{vector}");
                assert!(!admits(json!({"address": H160::repeat_byte(1)}), &blooms[0]));
                assert!(admits(json!({}), &blooms[0]));
                empty += 1;
            } else {
                for bloom in &blooms {
                    assert!(
                        !admits(
                            json!({
                                "address": H160::repeat_byte(0xFE),
                                "topics": [H256::repeat_byte(0xFE)]
                            }),
                            bloom,
                        ),
                        "V{vector}: non-empty bloom must reject absent address and topic"
                    );
                }
            }
            for log in logs {
                let topics = log["topics"].as_array().unwrap();
                let mut wildcard = topics.clone();
                if let Some(first) = wildcard.first_mut() {
                    *first = Value::Null;
                }
                for bloom in &blooms {
                    for filter in [
                        json!({"address": log["address"], "topics": topics}),
                        json!({"address": [H160::zero(), log["address"]]}),
                        json!({"topics": wildcard}),
                    ] {
                        assert!(admits(filter, bloom), "V{vector}: {log}");
                    }
                }
                checked += 1;
            }
        }
    }
    assert!(checked >= 10 && empty >= 1, "{checked} logs, {empty} empty receipts");
}
