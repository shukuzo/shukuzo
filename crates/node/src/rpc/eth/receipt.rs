//! The original receipt envelopes and their positions in the committed Ethereum block.
use crate::rpc::concurrency::subscription_read;
use crate::rpc::eth::EthError;
use crate::rpc::eth::block::{VERSION_FAILED, current, version};
use crate::rpc::eth::read::{call, capture};
use crate::rpc::{Captured, RpcError, RuntimeCalls};
use ethereum::{EIP658ReceiptData, EnvelopedEncodable as _, ReceiptV0, ReceiptV4};
use jsonrpsee::Extensions;
use serde_json::{Value, json};
use sp_core::{Bytes, H256, U256};

pub(crate) mod format;

pub(crate) enum Receipts {
    Legacy(Vec<ReceiptV0>),
    Typed(Vec<ReceiptV4>),
}

impl Receipts {
    pub(crate) fn encoded(self) -> Vec<Bytes> {
        match self {
            Self::Legacy(rows) => rows.into_iter().map(legacy_envelope).collect(),
            Self::Typed(rows) => rows.iter().map(encoded_envelope).collect(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Legacy(receipts) => receipts.len(),
            Self::Typed(receipts) => receipts.len(),
        }
    }

    fn logs(&self, index: usize) -> Result<&[ethereum::Log], EthError> {
        match self {
            Self::Legacy(rows) => rows.get(index).map(|row| row.logs.as_slice()),
            Self::Typed(rows) => rows.get(index).map(|row| typed_data(row).logs.as_slice()),
        }
        .ok_or(EthError::Internal("Ethereum receipt position is unavailable"))
    }

    pub(crate) fn gas_used(
        &self,
        index: usize,
        total: &U256,
        accounting: GasAccounting,
    ) -> Result<(U256, U256), EthError> {
        let used = match self {
            Self::Legacy(rows) => rows.get(index).map(|row| row.used_gas),
            Self::Typed(rows) => rows.get(index).map(|row| typed_data(row).used_gas),
        }
        .ok_or(EthError::Internal("Ethereum receipt position is unavailable"))?;
        match accounting {
            GasAccounting::PerTransaction => {
                let cumulative = total
                    .checked_add(used)
                    .ok_or(EthError::Internal("Ethereum gas prefix overflow"))?;
                Ok((used, cumulative))
            }
            GasAccounting::Cumulative => {
                let gas = used
                    .checked_sub(*total)
                    .ok_or(EthError::Internal("Ethereum cumulative gas decreased"))?;
                Ok((gas, used))
            }
        }
    }

    fn fields(&self, index: usize) -> Result<Value, EthError> {
        match self {
            Self::Legacy(rows) => rows.get(index).map(|row| {
                json!({"status":U256::from(legacy_status(row)), "logsBloom":row.logs_bloom,
                    "type":U256::zero()})
            }),
            Self::Typed(rows) => rows.get(index).map(typed_fields),
        }
        .ok_or(EthError::Internal("Ethereum receipt position is unavailable"))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum GasAccounting {
    PerTransaction,
    Cumulative,
}

fn typed_data(receipt: &ReceiptV4) -> &EIP658ReceiptData {
    match receipt {
        ReceiptV4::Legacy(row)
        | ReceiptV4::EIP2930(row)
        | ReceiptV4::EIP1559(row)
        | ReceiptV4::EIP7702(row) => row,
    }
}

fn typed_fields(receipt: &ReceiptV4) -> Value {
    let row = typed_data(receipt);
    json!({"status":U256::from(row.status_code), "logsBloom":row.logs_bloom,
        "type":U256::from(receipt.type_id().unwrap_or(0))})
}

fn legacy_status(receipt: &ReceiptV0) -> u8 {
    receipt.state_root.0[31]
}

fn legacy_envelope(receipt: ReceiptV0) -> Bytes {
    encoded_envelope(&ReceiptV4::Legacy(EIP658ReceiptData {
        status_code: legacy_status(&receipt),
        used_gas: receipt.used_gas,
        logs_bloom: receipt.logs_bloom,
        logs: receipt.logs,
    }))
}

fn encoded_envelope(receipt: &ReceiptV4) -> Bytes {
    Bytes(Vec::from(receipt.encode()))
}

pub(crate) async fn read(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    at: &Captured,
) -> Result<Receipts, RpcError> {
    const METHOD: &str = "EthereumRuntimeRPCApi_current_receipts";
    const MESSAGE: &str = "Fetch Ethereum receipts failed";
    let receipts = match version(calls, extensions, at).await? {
        1..=3 => call::<Option<Vec<ReceiptV0>>>(calls, extensions, METHOD, Vec::new(), at, MESSAGE)
            .await?
            .map(Receipts::Legacy),
        4..=6 => call::<Option<Vec<ReceiptV4>>>(calls, extensions, METHOD, Vec::new(), at, MESSAGE)
            .await?
            .map(Receipts::Typed),
        version @ (0 | 7..=u32::MAX) => {
            return Err(RpcError::from(EthError::UnavailableReceipts { version }));
        }
    };
    Ok(receipts.ok_or(EthError::Internal("Ethereum receipts are unavailable"))?)
}

/// An original receipt log and its positions at inclusion. Filters borrow its topics and data.
pub(crate) struct Log<'block> {
    pub source: &'block ethereum::Log,
    pub transaction_hash: H256,
    pub transaction_index: u32,
    pub log_index: u64,
    pub transaction_log_index: u32,
    pub block_hash: H256,
    pub block_number: U256,
}

/// Whether the log is being included or removed from a filter's chain.
#[derive(Clone, Copy)]
pub(crate) enum LogInclusion {
    Included,
    Removed,
}

impl LogInclusion {
    pub(crate) fn removed(self) -> bool {
        matches!(self, Self::Removed)
    }
}

impl Log<'_> {
    pub(crate) fn json(&self, inclusion: LogInclusion) -> Value {
        let removed = inclusion.removed();
        json!({
            "address":self.source.address, "topics":self.source.topics,
            "data":sp_core::bytes::to_hex(&self.source.data, false), "blockHash":self.block_hash,
            "blockNumber":self.block_number, "transactionHash":self.transaction_hash,
            "transactionIndex":U256::from(self.transaction_index), "logIndex":U256::from(self.log_index),
            "transactionLogIndex":U256::from(self.transaction_log_index), "removed":removed,
        })
    }
}

/// Visits logs in block order, with their original positions before filtering.
/// A visitor may return an error to stop at its request limit.
pub(crate) async fn logs(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
    mut visit: impl FnMut(Log<'_>) -> Result<(), RpcError>,
) -> Result<(), RpcError> {
    let at = subscription_read(extensions, || capture(calls, native, VERSION_FAILED)).await?;
    let block = current(calls, extensions, &at)
        .await?
        .ok_or(EthError::Internal("Ethereum block is unavailable"))?
        .either(ethereum::BlockV3::from, core::convert::identity);
    let receipts = read(calls, extensions, &at).await?;
    if block.transactions.len() != receipts.len() {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum receipt count does not match the committed block",
        )));
    }
    let block_hash = block.header.hash();
    let mut log_index = 0_u64;
    for (index, transaction) in block.transactions.iter().enumerate() {
        let rows = receipts.logs(index)?;
        if rows.is_empty() {
            continue;
        }
        let transaction_hash = transaction.hash();
        let transaction_index = u32::try_from(index).expect("a SCALE vector position fits in u32");
        for (local, source) in rows.iter().enumerate() {
            let transaction_log_index =
                u32::try_from(local).expect("a SCALE vector position fits in u32");
            visit(Log {
                source,
                transaction_hash,
                transaction_index,
                log_index,
                transaction_log_index,
                block_hash,
                block_number: block.header.number,
            })?;
            log_index += 1;
        }
    }
    Ok(())
}
