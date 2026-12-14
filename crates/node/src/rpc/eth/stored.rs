//! pallet-ethereum's values in the state after a native block, read as Frontier's storage
//! override reads them: the stored bytes, decoded once with storage schema V3's types, which every
//! Finney block that holds them was written with.
use std::sync::Arc;

use ethereum::{BlockV3, ReceiptV4};
use parity_scale_codec::{Decode as _, DecodeAll};
use sp_core::H256;
use sp_core::traits::CallContext;

use crate::rpc::eth::EthError;
use crate::rpc::eth::transaction::Status;
use crate::rpc::{Captured, RpcError, RuntimeCalls};

const BLOCK_FAILED: &str = "Fetch Ethereum block failed";

/// The committed Ethereum block, or none where the block's runtime has the Ethereum API but no
/// block was stored.
pub(crate) fn block(calls: &RuntimeCalls, native: &H256) -> Result<Option<BlockV3>, RpcError> {
    stored(calls, native, &shukuzo_core::block::ethereum::CURRENT_BLOCK, BLOCK_FAILED)
}

/// The committed Ethereum header, the leading field of the stored block.
pub(crate) fn header(
    calls: &RuntimeCalls,
    native: &H256,
) -> Result<Option<ethereum::Header>, RpcError> {
    let Some(bytes) = value(calls, native, &shukuzo_core::block::ethereum::CURRENT_BLOCK)? else {
        absent(calls, native)?;
        return Ok(None);
    };
    let header = ethereum::Header::decode(&mut bytes.as_slice())
        .map_err(|source| EthError::Stored { message: BLOCK_FAILED, source })?;
    Ok(Some(header))
}

/// The receipts of the committed block's transactions, in block order.
pub(crate) fn receipts(calls: &RuntimeCalls, native: &H256) -> Result<Vec<ReceiptV4>, RpcError> {
    let receipts = stored(
        calls,
        native,
        &shukuzo_core::block::ethereum::CURRENT_RECEIPTS,
        "Fetch Ethereum receipts failed",
    )?;
    Ok(receipts.ok_or(EthError::Internal("Ethereum receipts are unavailable"))?)
}

/// The statuses of the committed block's transactions, in block order.
pub(crate) fn statuses(calls: &RuntimeCalls, native: &H256) -> Result<Vec<Status>, RpcError> {
    let statuses = stored(
        calls,
        native,
        &shukuzo_core::block::ethereum::CURRENT_STATUSES,
        "Fetch Ethereum transaction statuses failed",
    )?;
    Ok(statuses.ok_or(EthError::Internal("Ethereum transaction statuses are unavailable"))?)
}

fn stored<T: DecodeAll>(
    calls: &RuntimeCalls,
    native: &H256,
    key: &[u8],
    message: &'static str,
) -> Result<Option<T>, RpcError> {
    let Some(bytes) = value(calls, native, key)? else {
        absent(calls, native)?;
        return Ok(None);
    };
    let decoded = T::decode_all(&mut bytes.as_slice())
        .map_err(|source| EthError::Stored { message, source })?;
    Ok(Some(decoded))
}

/// The stored value, as `state_getStorage` reads it at the block.
pub(crate) fn value(
    calls: &RuntimeCalls,
    native: &H256,
    key: &[u8],
) -> Result<Option<Vec<u8>>, RpcError> {
    calls.store.value(native, key).map_err(|source| {
        RpcError::from(EthError::Call {
            message: crate::rpc::eth::block::VERSION_FAILED,
            source: Arc::new(sp_blockchain::Error::from(source)),
        })
    })
}

/// A block without a stored Ethereum value answers none only where its runtime has the
/// Ethereum API, as the runtime's own read of the value does.
fn absent(calls: &RuntimeCalls, native: &H256) -> Result<(), RpcError> {
    api(&crate::rpc::eth::read::capture(calls, native, crate::rpc::eth::block::VERSION_FAILED)?)
        .map(drop)
}

/// The Ethereum API version of the runtime that answers calls on `at`.
pub(crate) fn api(at: &Captured) -> Result<u32, RpcError> {
    let version = api_version(at, crate::rpc::eth::API, crate::rpc::eth::block::VERSION_FAILED)?;
    Ok(version.ok_or(EthError::Internal("Ethereum runtime API is unavailable"))?)
}

/// The version of runtime API `id` that the code answering calls on `at` declares; `message`
/// names a failed code selection.
pub(crate) fn api_version(
    at: &Captured,
    id: sp_version::ApiId,
    message: &'static str,
) -> Result<Option<u32>, RpcError> {
    let selection = at.state.execution_code(CallContext::Offchain).map_err(|source| {
        EthError::Call { message, source: Arc::new(sp_blockchain::Error::from(source)) }
    })?;
    Ok(selection.code().version().api_version(&id))
}
