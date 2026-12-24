//! pallet-ethereum's values in the state after a native block, read as Frontier's storage
//! override reads them: the stored bytes, decoded once with storage schema V3's types, which every
//! Finney block that holds them was written with.
use std::sync::Arc;

use ethereum::{BlockV3, ReceiptV4};
use parity_scale_codec::{Decode as _, DecodeAll};
use sc_client_api::{CallExecutor as _, ExecutorProvider as _};
use sp_core::H256;

use crate::boundary::wire::StateGetRequest;
use crate::rpc::eth::EthError;
use crate::rpc::eth::transaction::Status;
use crate::rpc::{RpcError, RuntimeCalls};

const BLOCK_FAILED: &str = "Fetch Ethereum block failed";
/// The message of a request's first read, which a refused state carries.
const VERSION_FAILED: &str = "Fetch runtime version failed";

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
fn value(calls: &RuntimeCalls, native: &H256, key: &[u8]) -> Result<Option<Vec<u8>>, RpcError> {
    calls
        .client
        .backend()
        .boundary()
        .call(StateGetRequest { block: *native, child: None, key: Vec::from(key) })
        .map_err(|source| {
            RpcError::from(EthError::Call {
                message: VERSION_FAILED,
                source: Arc::new(source.into_blockchain_error()),
            })
        })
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
