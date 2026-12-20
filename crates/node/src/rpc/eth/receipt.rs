//! The original receipt envelopes and their positions in the committed Ethereum block.
use ethereum::{EIP658ReceiptData, ReceiptV4};
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use sp_core::{H256, U256};

use crate::rpc::eth::logs::Bloom;
use crate::rpc::eth::{EthError, stored};
use crate::rpc::{RpcError, RuntimeCalls};

pub(crate) mod format;

pub(crate) fn data(receipt: &ReceiptV4) -> &EIP658ReceiptData {
    match receipt {
        ReceiptV4::Legacy(row)
        | ReceiptV4::EIP2930(row)
        | ReceiptV4::EIP1559(row)
        | ReceiptV4::EIP7702(row) => row,
    }
}

pub(crate) fn gas_used(receipt: &ReceiptV4, total: &mut U256) -> Result<U256, EthError> {
    let used = data(receipt).used_gas;
    let previous = core::mem::replace(total, used);
    used.checked_sub(previous).ok_or(EthError::Internal("Ethereum cumulative gas decreased"))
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

const UNAVAILABLE: EthError = EthError::Internal("Ethereum block is unavailable");
/// Visits the logs of the block after `header` in block order, with their original positions
/// before filtering. A block whose digest commits no transaction, or whose logs bloom rules out
/// every log the filter of `bloom` matches, is not read. A visitor may return an error
/// to stop at its request limit.
pub(crate) fn logs<F: FnMut(Log<'_>) -> Result<(), RpcError>>(
    calls: &RuntimeCalls,
    native: &H256,
    native_header: &Header,
    bloom: &Bloom,
    mut visit: F,
) -> Result<(), RpcError> {
    let digest = crate::rpc::eth::block::source(native_header)?;
    let (block_hash, header, transactions) = match digest {
        // A digest without transactions answers before any state is read.
        Some(shukuzo_core::block::ethereum::Log::Hashes { block: _, transactions: [] }) => {
            return Ok(());
        }
        Some(shukuzo_core::block::ethereum::Log::Hashes { block, transactions }) => {
            let header = stored::header(calls, native)?.ok_or(UNAVAILABLE)?;
            (block, header, transactions.iter().map(|hash| H256(*hash)).collect())
        }
        Some(shukuzo_core::block::ethereum::Log::Block(block)) => included(*block),
        Some(
            shukuzo_core::block::ethereum::Log::PreBlock(_)
            | shukuzo_core::block::ethereum::Log::Hash(_),
        )
        | None => included(stored::block(calls, native)?.ok_or(UNAVAILABLE)?),
    };
    let number = header.number;
    if transactions.is_empty() || !bloom.admits(&header.logs_bloom.0) {
        return Ok(());
    }
    let receipts = stored::receipts(calls, native)?;
    let mut log_index: u64 = 0;
    // reason: pallet-ethereum writes one receipt per committed transaction, in order.
    for (index, (transaction_hash, receipt)) in transactions.into_iter().zip(&receipts).enumerate()
    {
        let rows = &data(receipt).logs;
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
                block_number: number,
            })?;
            log_index += 1;
        }
    }
    Ok(())
}

fn hashes(block: &ethereum::BlockV3) -> Vec<H256> {
    block.transactions.iter().map(ethereum::TransactionV3::hash).collect()
}

/// The block's hash, header and transaction hashes.
fn included(block: ethereum::BlockV3) -> (H256, ethereum::Header, Vec<H256>) {
    let transactions = hashes(&block);
    (block.header.hash(), block.header, transactions)
}
