//! Mined receipts, with cumulative gas and block-wide log positions retained at full width.
use jsonrpsee::Extensions;
use serde_json::{Value, json};
use sp_core::{H256, U256};

use crate::rpc::eth::receipt::{Log, LogInclusion, fields};
use crate::rpc::eth::{EthError, fee, stored, transaction};
use crate::rpc::{RpcError, RuntimeCalls};

struct LoadedReceipts {
    block: ethereum::BlockV3,
    receipts: Vec<ethereum::ReceiptV4>,
    statuses: Vec<transaction::Status>,
    count: usize,
}

fn load_receipts(
    calls: &RuntimeCalls,
    native_hash: &H256,
    only_owned: Option<&(usize, H256)>,
) -> Result<Option<LoadedReceipts>, RpcError> {
    let Some(block) = stored::block(calls, native_hash)? else { return Ok(None) };
    let transaction_count = block.transactions.len();
    let receipts = stored::receipts(calls, native_hash)?;
    if receipts.len() != transaction_count {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum receipt count does not match the committed block",
        )));
    }
    let count =
        selected_count(&block.transactions, only_owned.map(|(index, hash)| (*index, hash)))?;
    if count == 0 {
        return Ok(Some(LoadedReceipts { block, receipts, statuses: Vec::new(), count: 0 }));
    }
    let statuses = stored::statuses(calls, native_hash)?;
    if statuses.len() != transaction_count {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum status count does not match the committed block",
        )));
    }
    Ok(Some(LoadedReceipts { block, receipts, statuses, count }))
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
    let only_owned = only.map(|(index, hash)| (index, *hash));
    let loaded =
        calls.read(move |calls| load_receipts(&calls, &native_hash, only_owned.as_ref())).await?;
    let Some(LoadedReceipts { block, receipts, statuses, count }) = loaded else { return Ok(None) };
    if count == 0 {
        return Ok(Some(Vec::new()));
    }
    let prices = fee::at(calls, extensions, native).await?;
    let block_hash = block.header.hash();
    let mut total = U256::zero();
    let mut offset: u64 = 0;
    let mut answers = Vec::with_capacity(if only.is_some() { 1 } else { count });
    // reason: the checks above require both lengths to equal the block's transaction count.
    for (index, (status, receipt)) in statuses.iter().zip(&receipts).take(count).enumerate() {
        let (gas, cumulative) = crate::rpc::eth::receipt::gas_used(&receipts, index, &total)?;
        total = cumulative;
        let rows = &crate::rpc::eth::receipt::data(receipt).logs;
        let first = offset;
        offset += u64::try_from(rows.len()).expect("a SCALE vector count fits in u64");
        if only.is_some_and(|(found, _)| found != index) {
            continue;
        }
        let transaction = block.transactions.get(index).ok_or(EthError::Internal(
            "Ethereum receipt occurrence does not match the committed block",
        ))?;
        status.check(transaction, index)?;
        let logs = formatted_logs(rows, status, &block_hash, &block.header.number, first);
        let mut answer = fields(receipt);
        let fields = answer.as_object_mut().expect("receipt fields are an object");
        fields.extend([
            (String::from("transactionHash"), json!(status.hash())),
            (String::from("transactionIndex"), json!(U256::from(status.position()))),
            (String::from("blockHash"), json!(block_hash)),
            (String::from("blockNumber"), json!(block.header.number)),
            (String::from("from"), json!(status.sender())),
            (String::from("to"), json!(status.destination())),
            (String::from("contractAddress"), json!(status.created())),
            (String::from("effectiveGasPrice"), json!(prices.charged(transaction))),
            (String::from("gasUsed"), json!(gas)),
            (String::from("cumulativeGasUsed"), json!(total)),
            (String::from("logs"), Value::Array(logs)),
        ]);
        answers.push(answer);
    }
    Ok(Some(answers))
}

fn selected_count(
    transactions: &[ethereum::TransactionV3],
    only: Option<(usize, &H256)>,
) -> Result<usize, EthError> {
    let Some((index, hash)) = only else { return Ok(transactions.len()) };
    if transactions.get(index).is_none_or(|transaction| transaction.hash() != *hash) {
        return Err(EthError::Internal(
            "Ethereum receipt occurrence does not match the committed block",
        ));
    }
    Ok(index + 1)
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
                transaction_hash: status.hash(),
                transaction_index: status.position(),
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
