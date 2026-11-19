use super::{VERSION_FAILED, digest, header_json};
use crate::pool::Snapshot;
use crate::rpc::eth::read::{capture, decode_bytes};
use crate::rpc::eth::simulation::Simulation;
use crate::rpc::eth::{EthError, fee, transaction};
use crate::rpc::{RpcError, RuntimeCalls, call_at, memo};
use either::Either;
use ethereum::{BlockV3, TransactionV3};
use jsonrpsee::Extensions;
use parity_scale_codec::{Compact, DecodeAll as _, Encode as _};
use sc_transaction_pool_api::InPoolTransaction as _;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sp_blockchain::HeaderBackend as _;
use sp_core::traits::CallContext;
use sp_core::{H256, U256};
use sp_state_machine::OverlayedChanges;
use std::sync::Arc;

#[derive(Clone, Copy, Deserialize)]
#[serde(from = "bool")]
pub(crate) enum Transactions {
    Hashes,
    Full,
}

impl From<bool> for Transactions {
    fn from(full: bool) -> Self {
        if full { Self::Full } else { Self::Hashes }
    }
}

/// Builds a mined block from the original envelopes and their shared execution context.
pub(crate) async fn included(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
    complete: Option<digest::Block>,
    detail: Transactions,
) -> Result<Option<Value>, RpcError> {
    let at = capture(calls, native, VERSION_FAILED)?;
    let block = match complete {
        Some(Either::Right(block)) => block,
        Some(Either::Left(_)) | None => {
            let Some(block) = super::current(calls, extensions, &at).await? else {
                return Ok(None);
            };
            block.either(BlockV3::from, core::convert::identity)
        }
    };
    let mut answer = fields(&block);
    let block_hash = block.header.hash();
    let prices = fee::at(calls, extensions, native).await?;
    let transactions = if matches!(detail, Transactions::Full) && !block.transactions.is_empty() {
        let statuses = transaction::statuses(calls, extensions, &at).await?;
        if statuses.len() != block.transactions.len() {
            return Err(RpcError::from(EthError::Internal(
                "Ethereum status count does not match the committed block",
            )));
        }
        let mut transactions = Vec::with_capacity(statuses.len());
        // reason: the status count was checked against the original block above.
        for (index, (transaction, status)) in block.transactions.iter().zip(statuses).enumerate() {
            status.check(transaction, index)?;
            transactions.push(status.transaction(
                transaction,
                &block_hash,
                &block.header.number,
                &prices.charged(transaction),
            ));
        }
        Value::Array(transactions)
    } else {
        json!(block.transactions.iter().map(TransactionV3::hash).collect::<Vec<_>>())
    };
    answer.extend([
        (String::from("totalDifficulty"), json!(U256::zero())),
        (String::from("transactions"), transactions),
        (String::from("baseFeePerGas"), json!(prices.base())),
    ]);
    Ok(Some(Value::Object(answer)))
}

fn fields(block: &BlockV3) -> Map<String, Value> {
    let Value::Object(mut answer) = header_json(&block.header) else {
        unreachable!("the header fields are an object");
    };
    answer.extend([
        (
            String::from("uncles"),
            json!(block.ommers.iter().map(ethereum::Header::hash).collect::<Vec<_>>()),
        ),
        (String::from("size"), json!(U256::from(rlp::encode(block).len()))),
    ]);
    answer
}

/// Samples the best block and pool when the pending request is admitted.
pub(crate) async fn speculative(
    simulation: &Simulation,
    extensions: &Extensions,
    detail: Transactions,
) -> Result<Option<Value>, RpcError> {
    let permits = simulation.permits(extensions).await?;
    let calls = simulation.calls.clone();
    let pool = Arc::clone(&simulation.pool);
    tokio::task::spawn_blocking(move || {
        let _permits_guard = permits;
        let best = calls.client.info().best_hash;
        let snapshot = pool.snapshot();
        pending_at(&calls, &best, &snapshot, detail)
    })
    .await
    .map_err(|cause| RpcError::Call(memo::Failure::Join(Arc::new(cause))))?
}

fn pending_at(
    calls: &RuntimeCalls,
    best: &H256,
    pool: &Snapshot,
    detail: Transactions,
) -> Result<Option<Value>, RpcError> {
    const CAPTURE_FAILED: &str = "Fetch pending Ethereum state failed";
    const BLOCK_FAILED: &str = "Fetch pending Ethereum block failed";
    const PENDING_BLOCK: &str = "EthereumRuntimeRPCApi_pending_block";

    let at = capture(calls, best, CAPTURE_FAILED)?;
    let state = &at.state;
    let selection =
        state.execution_code(CallContext::Offchain).map_err(|source| EthError::Call {
            message: CAPTURE_FAILED,
            source: Arc::new(sp_blockchain::Error::from(source)),
        })?;
    let (count, bytes) = pool
        .status()
        .map(|status| (status.ready + status.future, status.ready_bytes + status.future_bytes))
        .unwrap_or((0, 0));
    let Ok(count) = u32::try_from(count) else {
        return Err(RpcError::from(EthError::Internal(
            "Pending Ethereum block has too many extrinsics",
        )));
    };
    let count = Compact(count);
    let mut input = Vec::with_capacity(count.encoded_size() + bytes);
    count.encode_to(&mut input);
    for transaction in pool.transactions() {
        transaction.data().encode_to(&mut input);
    }
    let mut changes = OverlayedChanges::default();
    let executor = calls.store.chain().executor();
    let block = call_at(
        &calls.client,
        executor,
        state,
        best,
        &selection,
        &(PENDING_BLOCK, &input),
        &mut changes,
    )
    .map_err(|source| EthError::Call { message: BLOCK_FAILED, source: Arc::from(source) })?;
    let (block, statuses): (Option<BlockV3>, Option<Vec<transaction::Status>>) =
        decode_bytes(PENDING_BLOCK, &block, BLOCK_FAILED)?;
    let quote = call_at(
        &calls.client,
        executor,
        state,
        best,
        &selection,
        &("EthereumRuntimeRPCApi_gas_price", &[]),
        &mut changes,
    )
    .ok()
    .and_then(|encoded_quote| U256::decode_all(&mut encoded_quote.as_slice()).ok());
    let (Some(block), Some(statuses)) = (block, statuses) else { return Ok(None) };
    Ok(Some(pending_fields(&block, statuses, quote.as_ref(), detail)?))
}

fn pending_fields(
    block: &BlockV3,
    statuses: Vec<transaction::Status>,
    quote: Option<&U256>,
    detail: Transactions,
) -> Result<Value, RpcError> {
    let mut answer = fields(block);
    for key in ["hash", "miner", "nonce", "totalDifficulty"] {
        drop(answer.insert(String::from(key), Value::Null));
    }
    let transactions = if matches!(detail, Transactions::Full) {
        let base = quote.copied().unwrap_or(U256::zero());
        if statuses.len() != block.transactions.len() {
            return Err(RpcError::from(EthError::Internal(
                "Ethereum status count does not match the pending block",
            )));
        }
        let hash = block.header.hash();
        let mut transactions = Vec::with_capacity(statuses.len());
        // reason: the runtime returns one status per transaction, in block order.
        for (index, (transaction, status)) in block.transactions.iter().zip(statuses).enumerate() {
            status.check(transaction, index)?;
            let price = match transaction {
                TransactionV3::Legacy(bid) => bid.gas_price,
                TransactionV3::EIP2930(bid) => bid.gas_price,
                TransactionV3::EIP1559(bid) => {
                    base.saturating_add(bid.max_priority_fee_per_gas).min(bid.max_fee_per_gas)
                }
                TransactionV3::EIP7702(bid) => bid.max_fee_per_gas,
            };
            transactions.push(status.transaction(transaction, &hash, &block.header.number, &price));
        }
        Value::Array(transactions)
    } else {
        json!(block.transactions.iter().map(TransactionV3::hash).collect::<Vec<_>>())
    };
    if let Some(quote) = quote {
        drop(answer.insert(String::from("baseFeePerGas"), json!(quote)));
    }
    drop(answer.insert(String::from("transactions"), transactions));
    Ok(Value::Object(answer))
}
