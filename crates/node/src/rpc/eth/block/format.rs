use std::sync::Arc;

use ethereum::{BlockV3, TransactionV3};
use jsonrpsee::Extensions;
use parity_scale_codec::{Compact, Encode as _};
use sc_transaction_pool_api::InPoolTransaction as _;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sp_blockchain::HeaderBackend as _;
use sp_core::{H256, U256};

use crate::rpc::eth::block::{HeaderRow, Selected};
use crate::rpc::eth::runtime::Execution;
use crate::rpc::eth::simulation::Simulation;
use crate::rpc::eth::transaction::{Row, Status};
use crate::rpc::eth::{EthError, fee};
use crate::rpc::remote::services::PoolInventory;
use crate::rpc::{RpcError, RuntimeCalls, concurrency};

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

#[derive(Serialize)]
#[serde(untagged)]
enum Rows<'block> {
    Hashes(Vec<H256>),
    Full(Vec<Row<'block>>),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Mined<'block> {
    #[serde(flatten)]
    header: HeaderRow<'block>,
    uncles: Vec<H256>,
    total_difficulty: U256,
    transactions: Rows<'block>,
    base_fee_per_gas: U256,
}

/// The pending block names its base fee before its transactions, and only where the runtime
/// quotes one.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Pending<'block> {
    #[serde(flatten)]
    header: HeaderRow<'block>,
    uncles: Vec<H256>,
    total_difficulty: Option<U256>,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_fee_per_gas: Option<U256>,
    transactions: Rows<'block>,
}

/// Builds a mined block from the original envelopes and their shared execution context.
pub(crate) async fn included(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selected: Selected,
) -> Result<Option<Box<RawValue>>, RpcError> {
    let Selected { native, block, statuses } = selected;
    let block_hash = block.header.hash();
    let (_, prices) = fee::at(calls, extensions, &native).await?;
    let statuses = statuses.transpose()?;
    let transactions =
        transactions(&block, &block_hash, statuses, |transaction| match fee::fixed(transaction) {
            Some(bid) => bid,
            None => prices.charged(transaction),
        });
    let answer = Mined {
        header: header(&block, Some(&block_hash)),
        uncles: uncles(&block),
        total_difficulty: U256::zero(),
        transactions,
        base_fee_per_gas: prices.base(),
    };
    serde_json::value::to_raw_value(&answer).map(Some).map_err(RpcError::Encode)
}

fn header<'block>(block: &'block BlockV3, hash: Option<&'block H256>) -> HeaderRow<'block> {
    HeaderRow::new(&block.header, hash, rlp::encode(block).len())
}

fn uncles(block: &BlockV3) -> Vec<H256> {
    block.ommers.iter().map(ethereum::Header::hash).collect()
}

/// Samples the best block and pool when the pending request is admitted.
pub(crate) async fn speculative(
    simulation: &Simulation,
    extensions: &Extensions,
    detail: Transactions,
) -> Result<Option<Box<RawValue>>, RpcError> {
    let permits = concurrency::admit_runtime(
        extensions,
        &simulation.serving,
        simulation.calls.memo.runtime_slots(),
    )
    .await;
    let calls = simulation.calls.clone();
    let pool = Arc::clone(&simulation.pool);
    let response = extensions.get::<crate::rpc::answer::Response>().cloned();
    crate::blocking::run(move || {
        let _permits_guard = permits;
        if response.as_ref().is_some_and(|response| !response.is_awaited()) {
            return Err(RpcError::Busy);
        }
        let best = calls.client.info().best_hash;
        let inventory = pool.inventory().map_err(crate::rpc::pool_boundary_error)?;
        pending_at(&calls, &best, &inventory, detail, response)
    })
    .await
    .map_err(RpcError::Task)?
}

const PENDING_BLOCK: &str = "EthereumRuntimeRPCApi_pending_block";

fn pending_at(
    calls: &RuntimeCalls,
    best: &H256,
    inventory: &PoolInventory,
    detail: Transactions,
    response: Option<crate::rpc::answer::Response>,
) -> Result<Option<Box<RawValue>>, RpcError> {
    let mut state = Execution::try_new(calls, best, response)?;
    let Ok(count) = u32::try_from(inventory.ready.len() + inventory.future.len()) else {
        return Err(RpcError::from(EthError::Internal(
            "Pending Ethereum block has too many extrinsics",
        )));
    };
    let count = Compact(count);
    let mut input = Vec::with_capacity(count.encoded_size());
    count.encode_to(&mut input);
    for transaction in inventory.ready.iter().chain(&inventory.future) {
        transaction.data().encode_to(&mut input);
    }
    let (block, statuses): (Option<BlockV3>, Option<Vec<Status>>) =
        state.execute(PENDING_BLOCK, &input).map_err(pending_block_error)?;
    let quote: Option<U256> = state.execute("EthereumRuntimeRPCApi_gas_price", &[]).ok();
    let (Some(block), Some(statuses)) = (block, statuses) else { return Ok(None) };
    let answer = pending(&block, statuses, quote.as_ref(), detail);
    serde_json::value::to_raw_value(&answer).map(Some).map_err(RpcError::Encode)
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

fn transactions<'block, F: Fn(&TransactionV3) -> U256>(
    block: &'block BlockV3,
    hash: &H256,
    statuses: Option<Vec<Status>>,
    price: F,
) -> Rows<'block> {
    let Some(statuses) = statuses else {
        return Rows::Hashes(block.transactions.iter().map(TransactionV3::hash).collect());
    };
    let mut rows = Vec::with_capacity(statuses.len());
    // reason: pallet-ethereum writes one status per transaction in block order.
    for (transaction, status) in block.transactions.iter().zip(statuses) {
        rows.push(status.transaction(transaction, hash, &block.header.number, &price(transaction)));
    }
    Rows::Full(rows)
}

fn pending<'block>(
    block: &'block BlockV3,
    statuses: Vec<Status>,
    quote: Option<&U256>,
    detail: Transactions,
) -> Pending<'block> {
    let hash = block.header.hash();
    let base = quote.copied().unwrap_or(U256::zero());
    let statuses = if matches!(detail, Transactions::Full) { Some(statuses) } else { None };
    let transactions = transactions(block, &hash, statuses, |transaction| match transaction {
        TransactionV3::Legacy(bid) => bid.gas_price,
        TransactionV3::EIP2930(bid) => bid.gas_price,
        TransactionV3::EIP1559(bid) => {
            base.saturating_add(bid.max_priority_fee_per_gas).min(bid.max_fee_per_gas)
        }
        TransactionV3::EIP7702(bid) => bid.max_fee_per_gas,
    });
    Pending {
        header: header(block, None),
        uncles: uncles(block),
        total_difficulty: None,
        base_fee_per_gas: quote.copied(),
        transactions,
    }
}
