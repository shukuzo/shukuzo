//! Mined receipts, with cumulative gas and block-wide log positions retained at full width.
use ethereum::EnvelopedEncodable as _;
use jsonrpsee::Extensions;
use serde::Serialize;
use serde_json::value::RawValue;
use sp_core::{H160, H256, U256};

use crate::rpc::eth::receipt::{self, Log, LogInclusion, LogRow};
use crate::rpc::eth::transaction::Status;
use crate::rpc::eth::{EthError, fee, stored};
use crate::rpc::{Hex, RpcError, RuntimeCalls};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Row<'block> {
    status: U256,
    logs_bloom: Hex<&'block [u8]>,
    #[serde(rename = "type")]
    kind: U256,
    transaction_hash: &'block H256,
    transaction_index: U256,
    block_hash: &'block H256,
    block_number: &'block U256,
    from: &'block H160,
    to: Option<&'block H160>,
    contract_address: Option<&'block H160>,
    effective_gas_price: U256,
    gas_used: U256,
    cumulative_gas_used: U256,
    logs: Vec<LogRow<'block>>,
}

/// Formats either every included receipt or the single requested occurrence. Prefixes
/// still include all receipts before the selected one, even where their logs are omitted.
pub(crate) async fn at(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
    only: Option<(usize, &H256)>,
) -> Result<Option<Vec<Box<RawValue>>>, RpcError> {
    let native_hash = *native;
    let stored = calls
        .read(extensions, move |calls| stored::block_and_receipts(&calls, &native_hash))
        .await?;
    let Some(stored::Receipted { block, receipts, statuses }) = stored else { return Ok(None) };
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
    let (_, prices) = fee::at(calls, extensions, native).await?;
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
        let answer = Row {
            status: U256::from(row.status_code),
            logs_bloom: Hex(&row.logs_bloom.0),
            kind: U256::from(receipt.type_id().unwrap_or(0)),
            transaction_hash: &status.hash,
            transaction_index: U256::from(status.position),
            block_hash: &block_hash,
            block_number: &block.header.number,
            from: &status.from,
            to: status.to.as_ref(),
            contract_address: status.created.as_ref(),
            effective_gas_price: prices.charged(transaction),
            gas_used: gas,
            cumulative_gas_used: total,
            logs,
        };
        answers.push(serde_json::value::to_raw_value(&answer).map_err(RpcError::Encode)?);
        if only.is_some() {
            break;
        }
    }
    Ok(Some(answers))
}

fn formatted_logs<'block>(
    rows: &'block [ethereum::Log],
    status: &Status,
    block_hash: &H256,
    block_number: &U256,
    first: u64,
) -> Vec<LogRow<'block>> {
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
