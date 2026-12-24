//! Mined receipts, with cumulative gas and block-wide log positions retained at full width.
use ethereum::EnvelopedEncodable as _;
use jsonrpsee::Extensions;
use serde_json::{Map, Value, json};
use sp_core::{H256, U256};

use crate::rpc::eth::receipt::{self, Log, LogInclusion};
use crate::rpc::eth::{EthError, fee, stored, transaction};
use crate::rpc::{RpcError, RuntimeCalls};

struct LoadedReceipts {
    block: ethereum::BlockV3,
    receipts: Vec<ethereum::ReceiptV4>,
    statuses: Vec<transaction::Status>,
}

fn load_receipts(
    calls: &RuntimeCalls,
    native_hash: &H256,
) -> Result<Option<LoadedReceipts>, RpcError> {
    let Some(block) = stored::block(calls, native_hash)? else { return Ok(None) };
    let receipts = stored::receipts(calls, native_hash)?;
    let statuses = if block.transactions.is_empty() {
        Vec::new()
    } else {
        stored::statuses(calls, native_hash)?
    };
    Ok(Some(LoadedReceipts { block, receipts, statuses }))
}

/// Formats either every included receipt or the single requested occurrence. Prefixes
/// still include all receipts before the selected one, even where their logs are omitted.
pub(crate) async fn at(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
    only: Option<(usize, &H256)>,
) -> Result<Option<Vec<Value>>, RpcError> {
    let native_hash = *native;
    let loaded = calls.read(extensions, move |calls| load_receipts(&calls, &native_hash)).await?;
    let Some(LoadedReceipts { block, receipts, statuses }) = loaded else { return Ok(None) };
    if let Some((index, hash)) = only
        && statuses.get(index).is_none_or(|status| status.hash != *hash)
    {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum receipt occurrence does not match the committed block",
        )));
    }
    if block.transactions.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let prices = fee::at(calls, extensions, native).await?;
    let block_hash = block.header.hash();
    let mut total = U256::zero();
    let mut offset: u64 = 0;
    let mut answers = Vec::with_capacity(if only.is_some() { 1 } else { receipts.len() });
    // reason: pallet-ethereum writes the transactions, statuses and receipts together in block order.
    let entries = block.transactions.iter().zip(&statuses).zip(&receipts);
    for (index, ((transaction, status), receipt)) in entries.enumerate() {
        let gas = receipt::gas_used(receipt, &mut total)?;
        let row = receipt::data(receipt);
        let rows = &row.logs;
        let first = offset;
        offset += u64::try_from(rows.len()).expect("a SCALE vector count fits in u64");
        if only.is_some_and(|(found, _)| found != index) {
            continue;
        }
        let logs = formatted_logs(rows, status, &block_hash, &block.header.number, first);
        let fields = Map::from_iter([
            (String::from("status"), json!(U256::from(row.status_code))),
            (String::from("logsBloom"), json!(row.logs_bloom)),
            (String::from("type"), json!(U256::from(receipt.type_id().unwrap_or(0)))),
            (String::from("transactionHash"), json!(status.hash)),
            (String::from("transactionIndex"), json!(U256::from(status.position))),
            (String::from("blockHash"), json!(block_hash)),
            (String::from("blockNumber"), json!(block.header.number)),
            (String::from("from"), json!(status.from)),
            (String::from("to"), json!(status.to)),
            (String::from("contractAddress"), json!(status.created)),
            (String::from("effectiveGasPrice"), json!(prices.charged(transaction))),
            (String::from("gasUsed"), json!(gas)),
            (String::from("cumulativeGasUsed"), json!(total)),
            (String::from("logs"), Value::Array(logs)),
        ]);
        answers.push(Value::Object(fields));
        if only.is_some() {
            break;
        }
    }
    Ok(Some(answers))
}

fn formatted_logs(
    rows: &[ethereum::Log],
    status: &transaction::Status,
    block_hash: &H256,
    block_number: &U256,
    first: u64,
) -> Vec<Value> {
    let mut logs = Vec::with_capacity(rows.len());
    for (local, source) in rows.iter().enumerate() {
        let local = u32::try_from(local).expect("a SCALE vector position fits in u32");
        logs.push(
            Log {
                source,
                transaction_hash: status.hash,
                transaction_index: status.position,
                log_index: first + u64::from(local),
                transaction_log_index: local,
                block_hash: *block_hash,
                block_number: *block_number,
            }
            .json(LogInclusion::Included),
        );
    }
    logs
}
