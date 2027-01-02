//! The original receipt envelopes and their positions in the committed Ethereum block.
use std::sync::Arc;

use ethereum::{EIP658ReceiptData, ReceiptV4};
use serde::Serialize;
use shukuzo_core::block::Header;
use sp_core::{H160, H256, U256};

use crate::rpc::eth::logs::Bloom;
use crate::rpc::eth::{EthError, stored};
use crate::rpc::{Hex, RpcError, RuntimeCalls};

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

/// A log in an answer.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogRow<'block> {
    address: &'block H160,
    topics: &'block [H256],
    data: Hex<&'block [u8]>,
    block_hash: H256,
    block_number: U256,
    transaction_hash: H256,
    transaction_index: U256,
    log_index: U256,
    transaction_log_index: U256,
    removed: bool,
}

impl<'block> Log<'block> {
    pub(crate) fn json(&self, inclusion: LogInclusion) -> LogRow<'block> {
        LogRow {
            address: &self.source.address,
            topics: &self.source.topics,
            data: Hex(&self.source.data),
            block_hash: self.block_hash,
            block_number: self.block_number,
            transaction_hash: self.transaction_hash,
            transaction_index: U256::from(self.transaction_index),
            log_index: U256::from(self.log_index),
            transaction_log_index: U256::from(self.transaction_log_index),
            removed: inclusion.removed(),
        }
    }
}

/// Lightweight committed Ethereum block metadata checked before reading receipts.
pub(crate) struct BlockMeta {
    pub ethereum_hash: H256,
    pub bloom: [u8; crate::rpc::eth::BLOOM_BYTES],
    pub block_number: U256,
    pub transactions: Arc<[H256]>,
}

const UNAVAILABLE: EthError = EthError::Internal("Ethereum block is unavailable");

/// Resolves committed Ethereum block identity, bloom, number, and transaction hashes from
/// `native_header` without reading receipts.
pub(crate) fn block_meta(
    calls: &RuntimeCalls,
    native: &H256,
    native_header: &Header,
) -> Result<BlockMeta, RpcError> {
    let digest = crate::rpc::eth::block::source(native_header)?;
    match digest {
        // A digest without transactions answers before any state is read.
        Some(shukuzo_core::block::ethereum::Log::Hashes { block, transactions: [] }) => {
            Ok(BlockMeta {
                ethereum_hash: block,
                bloom: [0; crate::rpc::eth::BLOOM_BYTES],
                block_number: U256::zero(),
                transactions: Arc::from([]),
            })
        }
        Some(shukuzo_core::block::ethereum::Log::Hashes { block, transactions }) => {
            let header = stored::header(calls, native)?.ok_or(UNAVAILABLE)?;
            let hashes: Arc<[H256]> = transactions.iter().map(|hash| H256(*hash)).collect();
            Ok(BlockMeta {
                ethereum_hash: block,
                bloom: header.logs_bloom.0,
                block_number: header.number,
                transactions: hashes,
            })
        }
        Some(shukuzo_core::block::ethereum::Log::Block(block)) => Ok(included(&block)),
        Some(
            shukuzo_core::block::ethereum::Log::PreBlock(_)
            | shukuzo_core::block::ethereum::Log::Hash(_),
        )
        | None => Ok(included(&stored::block(calls, native)?.ok_or(UNAVAILABLE)?)),
    }
}

/// Reads stored receipts for `native` and visits every log in block order using `meta`.
pub(crate) fn visit_logs<F: FnMut(Log<'_>) -> Result<(), RpcError>>(
    calls: &RuntimeCalls,
    native: &H256,
    meta: &BlockMeta,
    mut visit: F,
) -> Result<(), RpcError> {
    let receipts = stored::receipts(calls, native)?;
    let mut log_index: u64 = 0;
    // reason: pallet-ethereum writes one receipt per committed transaction, in order.
    for (index, (transaction_hash, receipt)) in
        meta.transactions.iter().copied().zip(&receipts).enumerate()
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
                block_hash: meta.ethereum_hash,
                block_number: meta.block_number,
            })?;
            log_index += 1;
        }
    }
    Ok(())
}

/// Visits the logs of the block after `header` in block order, with their original positions
/// before filtering. A block whose digest commits no transaction, or whose logs bloom rules out
/// every log the filter of `bloom` matches, is not read. A visitor may return an error
/// to stop at its request limit.
pub(crate) fn logs<F: FnMut(Log<'_>) -> Result<(), RpcError>>(
    calls: &RuntimeCalls,
    native: &H256,
    native_header: &Header,
    bloom: &Bloom,
    visit: F,
) -> Result<(), RpcError> {
    let meta = block_meta(calls, native, native_header)?;
    if meta.transactions.is_empty() || !bloom.admits(&meta.bloom) {
        return Ok(());
    }
    visit_logs(calls, native, &meta, visit)
}

fn hashes(block: &ethereum::BlockV3) -> Arc<[H256]> {
    block.transactions.iter().map(ethereum::TransactionV3::hash).collect()
}

/// The block's hash, header metadata, and transaction hashes.
fn included(block: &ethereum::BlockV3) -> BlockMeta {
    let transactions = hashes(block);
    BlockMeta {
        ethereum_hash: block.header.hash(),
        bloom: block.header.logs_bloom.0,
        block_number: block.header.number,
        transactions,
    }
}
