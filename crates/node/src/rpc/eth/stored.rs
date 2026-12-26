//! pallet-ethereum's values in the state after a native block, read as Frontier's storage
//! override reads them: the stored bytes, decoded once with storage schema V3's types, which every
//! Finney block that holds them was written with.
use std::sync::Arc;

use ethereum::{BlockV3, ReceiptV4};
use parity_scale_codec::{Decode as _, DecodeAll};
use sc_client_api::{CallExecutor as _, ExecutorProvider as _};
use shukuzo_core::block;
use sp_core::H256;
use sp_core::storage::StorageKey;

use crate::rpc::eth::EthError;
use crate::rpc::eth::transaction::{Status, Transacted};
use crate::rpc::remote::cache::StorageBytes;
use crate::rpc::{RpcError, RuntimeCalls};

const BLOCK_FAILED: &str = "Fetch Ethereum block failed";
/// The message of a request's first read, which a refused state carries.
const VERSION_FAILED: &str = "Fetch runtime version failed";

/// The committed Ethereum block, or none where the block's runtime has the Ethereum API but no
/// block was stored.
pub(crate) fn block(calls: &RuntimeCalls, native: &H256) -> Result<Option<BlockV3>, RpcError> {
    let bytes = value(calls, native, &block::ethereum::CURRENT_BLOCK)?;
    decoded(calls, native, bytes, BLOCK_FAILED)
}

/// The committed block with the statuses of its transactions, read in one request.
pub(crate) fn block_and_statuses(
    calls: &RuntimeCalls,
    native: &H256,
) -> Result<Option<Transacted>, RpcError> {
    let [block, statuses] = values(
        calls,
        native,
        [&block::ethereum::CURRENT_BLOCK, &block::ethereum::CURRENT_STATUSES],
    )?;
    let Some(block) = decoded::<BlockV3>(calls, native, block, BLOCK_FAILED)? else {
        return Ok(None);
    };
    let statuses = decoded_statuses(calls, native, &block, statuses);
    Ok(Some(Transacted { block, statuses }))
}

/// A committed block with what its transactions left.
pub(crate) struct Receipted {
    pub block: BlockV3,
    pub receipts: Vec<ReceiptV4>,
    pub statuses: Vec<Status>,
}

/// The committed block with its transactions' receipts and statuses, read in one request.
pub(crate) fn block_and_receipts(
    calls: &RuntimeCalls,
    native: &H256,
) -> Result<Option<Receipted>, RpcError> {
    let [block, receipts, statuses] = values(
        calls,
        native,
        [
            &block::ethereum::CURRENT_BLOCK,
            &block::ethereum::CURRENT_RECEIPTS,
            &block::ethereum::CURRENT_STATUSES,
        ],
    )?;
    let Some(block) = decoded::<BlockV3>(calls, native, block, BLOCK_FAILED)? else {
        return Ok(None);
    };
    let receipts = decoded_receipts(calls, native, receipts)?;
    let statuses = decoded_statuses(calls, native, &block, statuses)?;
    Ok(Some(Receipted { block, receipts, statuses }))
}

/// The committed Ethereum header, the leading field of the stored block.
pub(crate) fn header(
    calls: &RuntimeCalls,
    native: &H256,
) -> Result<Option<ethereum::Header>, RpcError> {
    let Some(bytes) = value(calls, native, &block::ethereum::CURRENT_BLOCK)? else {
        absent(calls, native)?;
        return Ok(None);
    };
    let header = ethereum::Header::decode(&mut bytes.as_ref())
        .map_err(|source| EthError::Stored { message: BLOCK_FAILED, source })?;
    Ok(Some(header))
}

/// The receipts of the committed block's transactions, in block order.
pub(crate) fn receipts(calls: &RuntimeCalls, native: &H256) -> Result<Vec<ReceiptV4>, RpcError> {
    let bytes = value(calls, native, &block::ethereum::CURRENT_RECEIPTS)?;
    decoded_receipts(calls, native, bytes)
}

fn decoded_receipts(
    calls: &RuntimeCalls,
    native: &H256,
    bytes: StorageBytes,
) -> Result<Vec<ReceiptV4>, RpcError> {
    let receipts = decoded(calls, native, bytes, "Fetch Ethereum receipts failed")?;
    Ok(receipts.ok_or(EthError::Internal("Ethereum receipts are unavailable"))?)
}

/// The statuses of the transactions of `block`, in block order.
pub(crate) fn statuses(
    calls: &RuntimeCalls,
    native: &H256,
    block: &BlockV3,
) -> Result<Vec<Status>, RpcError> {
    if block.transactions.is_empty() {
        return Ok(Vec::new());
    }
    let bytes = value(calls, native, &block::ethereum::CURRENT_STATUSES)?;
    decoded_statuses(calls, native, block, bytes)
}

fn decoded_statuses(
    calls: &RuntimeCalls,
    native: &H256,
    block: &BlockV3,
    bytes: StorageBytes,
) -> Result<Vec<Status>, RpcError> {
    if block.transactions.is_empty() {
        return Ok(Vec::new());
    }
    let statuses = decoded(calls, native, bytes, "Fetch Ethereum transaction statuses failed")?;
    Ok(statuses.ok_or(EthError::Internal("Ethereum transaction statuses are unavailable"))?)
}

fn decoded<T: DecodeAll>(
    calls: &RuntimeCalls,
    native: &H256,
    bytes: StorageBytes,
    message: &'static str,
) -> Result<Option<T>, RpcError> {
    let Some(bytes) = bytes else {
        absent(calls, native)?;
        return Ok(None);
    };
    let decoded = T::decode_all(&mut bytes.as_ref())
        .map_err(|source| EthError::Stored { message, source })?;
    Ok(Some(decoded))
}

/// The stored value, as `state_getStorage` reads it at the block.
fn value(calls: &RuntimeCalls, native: &H256, key: &[u8]) -> Result<StorageBytes, RpcError> {
    let read = calls.client.backend().storage_sync(native, None, key);
    read.map_err(|error| unread(error.into_blockchain_error()))
}

/// The stored values of `keys`, read in one request.
fn values<const N: usize>(
    calls: &RuntimeCalls,
    native: &H256,
    keys: [&[u8]; N],
) -> Result<[StorageBytes; N], RpcError> {
    let keys = keys.map(|key| StorageKey(Vec::from(key)));
    let values = calls
        .client
        .backend()
        .storage_batch_sync(native, None, &keys, &|| false)
        .map_err(|error| unread(error.into_blockchain_error()))?
        .expect("uncancellable storage batch always returns values");
    Ok(<[StorageBytes; N]>::try_from(values).expect("one value per key"))
}

fn unread(source: sp_blockchain::Error) -> RpcError {
    RpcError::from(EthError::Call { message: VERSION_FAILED, source: Arc::new(source) })
}

/// A block without a stored Ethereum value answers none only where its runtime has the
/// Ethereum API, as the runtime's own read of the value does.
fn absent(calls: &RuntimeCalls, native: &H256) -> Result<(), RpcError> {
    api(calls, native).map(drop)
}

/// The Ethereum API version of the runtime that answers calls on `at`.
pub(crate) fn api(calls: &RuntimeCalls, at: &H256) -> Result<u32, RpcError> {
    let version = api_version(calls, at, crate::rpc::eth::API, VERSION_FAILED)?;
    Ok(version.ok_or(EthError::Internal("Ethereum runtime API is unavailable"))?)
}

/// The version of runtime API `id` that the code answering calls on `at` declares; `message`
/// names a failed code selection.
pub(crate) fn api_version(
    calls: &RuntimeCalls,
    at: &H256,
    id: sp_version::ApiId,
    message: &'static str,
) -> Result<Option<u32>, RpcError> {
    let version = calls
        .client
        .executor()
        .runtime_version(*at)
        .map_err(|source| EthError::Call { message, source: Arc::new(source) })?;
    Ok(version.api_version(&id))
}
