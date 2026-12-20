use std::sync::Arc;

use either::Either;
use ethereum::{BlockV3, TransactionV3};
use jsonrpsee::Extensions;
use parity_scale_codec::{Compact, Encode as _};
use sc_transaction_pool_api::InPoolTransaction as _;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sp_blockchain::HeaderBackend as _;
use sp_core::{H256, U256};

use crate::rpc::eth::block::digest;
use crate::rpc::eth::runtime::Execution;
use crate::rpc::eth::simulation::Simulation;
use crate::rpc::eth::transaction::Status;
use crate::rpc::eth::{EthError, fee, stored};
use crate::rpc::remote::services::PoolInventory;
use crate::rpc::{RpcError, RuntimeCalls, memo};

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
    let native_hash = *native;
    let block = match complete {
        Some(Either::Right(block)) => block,
        Some(Either::Left(_)) | None => {
            let Some(block) = calls.read(move |calls| stored::block(&calls, &native_hash)).await?
            else {
                return Ok(None);
            };
            block
        }
    };
    let block_hash = block.header.hash();
    let mut answer = fields(&block, &block_hash);
    let prices = fee::at(calls, extensions, native).await?;
    let transactions = if matches!(detail, Transactions::Full) && !block.transactions.is_empty() {
        let statuses = calls.read(move |calls| stored::statuses(&calls, &native_hash)).await?;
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

fn fields(block: &BlockV3, hash: &H256) -> Map<String, Value> {
    let Value::Object(mut answer) =
        crate::rpc::eth::block::header_json(&block.header, hash, rlp::encode(block).len())
    else {
        unreachable!("the header fields are an object");
    };
    let uncles: Vec<_> = block.ommers.iter().map(ethereum::Header::hash).collect();
    drop(answer.insert(String::from("uncles"), json!(uncles)));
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
    crate::blocking::run(move || {
        let _permits_guard = permits;
        let best = calls.client.info().best_hash;
        let inventory = pool.inventory().map_err(crate::rpc::eth::runtime::error)?;
        pending_at(&calls, &best, inventory.as_ref(), detail)
    })
    .await
    .map_err(|cause| RpcError::Call(memo::Failure::Join(Arc::new(cause))))?
}

const PENDING_BLOCK: &str = "EthereumRuntimeRPCApi_pending_block";

fn pending_at(
    calls: &RuntimeCalls,
    best: &H256,
    inventory: Option<&PoolInventory>,
    detail: Transactions,
) -> Result<Option<Value>, RpcError> {
    let mut state = Execution::try_new(calls, best)?;
    let txs = inventory.map(|inv| inv.transactions.as_slice()).unwrap_or(&[]);
    let Ok(count) = u32::try_from(txs.len()) else {
        return Err(RpcError::from(EthError::Internal(
            "Pending Ethereum block has too many extrinsics",
        )));
    };
    let count = Compact(count);
    let mut input = Vec::with_capacity(count.encoded_size());
    count.encode_to(&mut input);
    for transaction in txs {
        transaction.data().encode_to(&mut input);
    }
    let (block, statuses): (Option<BlockV3>, Option<Vec<Status>>) =
        state.execute(PENDING_BLOCK, &input).map_err(pending_block_error)?;
    let quote: Option<U256> = state.execute("EthereumRuntimeRPCApi_gas_price", &[]).ok();
    let (Some(block), Some(statuses)) = (block, statuses) else { return Ok(None) };
    Ok(Some(pending_fields(&block, statuses, quote.as_ref(), detail)?))
}

fn pending_block_error(failure: RpcError) -> RpcError {
    if let RpcError::Refuse(object) = failure {
        crate::rpc::eth::runtime::error(format!(
            "Fetch pending Ethereum block failed: {}",
            object.message()
        ))
    } else {
        failure
    }
}

fn pending_fields(
    block: &BlockV3,
    statuses: Vec<Status>,
    quote: Option<&U256>,
    detail: Transactions,
) -> Result<Value, RpcError> {
    let hash = block.header.hash();
    let mut answer = fields(block, &hash);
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
