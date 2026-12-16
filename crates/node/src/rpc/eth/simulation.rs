//! Execute the selected Finney runtime on a request-local overlay. Pending estimation checks
//! the initialized state and tests each gas allowance independently at the captured best block.
use std::sync::Arc;

use evm_core::{ExitError, ExitReason};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::{Decode as _, Encode as _};
use serde::Deserialize;
use serde_json::value::RawValue;
use shukuzo_core::memory::Budget;
use sp_blockchain::HeaderBackend as _;
use sp_core::{Bytes, U256};
use sp_state_machine::{Backend as _, OverlayedChanges};

use crate::pool::Ready;
use crate::rpc::concurrency::{Connection, Permits};
use crate::rpc::eth::pending;
use crate::rpc::eth::read::block;
use crate::rpc::eth::runtime::{self, Execution};
use crate::rpc::eth::wire::{BlockNumberOrHash, TransactionRequest};
use crate::rpc::{RpcError, RuntimeCalls};
use crate::service::TransactionPool;

mod abi;
mod overrides;

use abi::{Fees, Invocation, Mode};

const ACCESS_LIST: u32 = 4;

#[derive(Deserialize)]
struct Call<'input> {
    request: TransactionRequest,
    #[serde(alias = "numberOrHash")]
    number_or_hash: Option<BlockNumberOrHash>,
    #[serde(borrow, alias = "stateOverrides")]
    state_overrides: Option<&'input RawValue>,
}

#[derive(Deserialize)]
struct Estimate {
    request: TransactionRequest,
    #[serde(alias = "numberOrHash")]
    number_or_hash: Option<BlockNumberOrHash>,
}

fn with_data(message: String, data: Vec<u8>) -> RpcError {
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(-32603, message, Some(Bytes(data)))))
}

pub(crate) struct Simulation {
    pub calls: RuntimeCalls,
    pub pool: Arc<TransactionPool>,
    pub serving: Arc<tokio::sync::Semaphore>,
    pub input: Arc<Budget>,
    pub timestamp: fn() -> u64,
}

impl Simulation {
    pub(crate) fn module(self: &Arc<Self>) -> Result<RpcModule<()>, RegisterMethodError> {
        let mut module = RpcModule::from_arc(Arc::clone(self));
        let _ = module.register_async_method("eth_call", async |params, context, ext| {
            let named: Call<'_> = crate::rpc::parameters(&params, |seq| {
                Ok(Call {
                    request: seq.next().map_err(Box::new)?,
                    number_or_hash: seq.optional_next().map_err(Box::new)?,
                    state_overrides: seq.optional_next().map_err(Box::new)?,
                })
            })?;
            let overrides = named
                .state_overrides
                .map(|raw| overrides::Accounts::decode(raw, &context.input))
                .transpose()?;
            let fees = Fees::try_new(&named.request)?;
            let is_pending = matches!(named.number_or_hash, Some(BlockNumberOrHash::Pending));
            context
                .with_state(&ext, named.number_or_hash.as_ref(), move |state| {
                    let invocation =
                        Invocation { request: &named.request, version: version(state)?, fees };
                    let limit =
                        gas_limit(state.storage(&shukuzo_core::block::ethereum::CURRENT_BLOCK)?)?;
                    let (high, _) = gas_allowances(state, &named.request, &limit)?;
                    if is_pending && invocation.version >= ACCESS_LIST && named.request.to.is_some()
                    {
                        *state.changes() = OverlayedChanges::default();
                    }
                    if let Some(overrides) = overrides {
                        overrides.apply(state)?;
                    }
                    invocation.run(state, &high, Mode::Execute)?.success()
                })
                .await
        })?;
        let _ = module.register_async_method("eth_estimateGas", async |params, context, ext| {
            let named: Estimate = crate::rpc::parameters(&params, |seq| {
                Ok(Estimate {
                    request: seq.next().map_err(Box::new)?,
                    number_or_hash: seq.optional_next().map_err(Box::new)?,
                })
            })?;
            context
                .with_state(&ext, named.number_or_hash.as_ref(), move |state| {
                    estimate(state, &named.request)
                })
                .await
        })?;
        Ok(module.remove_context())
    }

    pub(crate) async fn permits(&self, ext: &Extensions) -> Result<Permits, RpcError> {
        Ok(match (ext.get::<Permits>(), ext.get::<Connection>()) {
            (Some(permits), _) => Arc::clone(permits),
            (None, Some(connection)) => connection.acquire().await,
            (None, None) => {
                let Ok(permit) = Arc::clone(&self.serving).try_acquire_owned() else {
                    return Err(RpcError::Call(crate::rpc::memo::Failure::Busy));
                };
                Arc::new((None, permit))
            }
        })
    }

    pub(crate) async fn with_state<
        T: Send + 'static,
        F: FnOnce(&mut Execution<'_>) -> Result<T, RpcError> + Send + 'static,
    >(
        self: &Arc<Self>,
        ext: &Extensions,
        selector: Option<&BlockNumberOrHash>,
        action: F,
    ) -> Result<T, RpcError> {
        let permits = self.permits(ext).await?;
        let is_pending = matches!(selector, Some(BlockNumberOrHash::Pending));
        let hash = if is_pending {
            self.calls.client.info().best_hash
        } else {
            self.calls
                .client
                .block_hash_from_id(&block(&self.calls, selector)?)
                .map_err(runtime::error)?
                .ok_or(crate::rpc::eth::EthError::MissingHeader)?
        };
        let captured =
            crate::rpc::eth::read::capture(&self.calls, &hash, "fetch simulation state failed")?;
        let ready = if is_pending {
            let Some(ready) = self.pool.ready_for_block(&hash).await else {
                return Err(runtime::error(format!(
                    "pending transaction view unavailable at {hash:#x}"
                )));
            };
            Some((Arc::clone(&self.pool), ready, (self.timestamp)()))
        } else {
            None
        };
        let calls = self.calls.clone();
        tokio::task::spawn_blocking(move || {
            let _permits_guard = permits;
            let mut state = Execution::try_new(&calls, captured)?;
            if let Some((pool, ready, timestamp)) = ready {
                prepare_pending(&mut state, &calls, &pool, &ready, timestamp)?;
            }
            action(&mut state)
        })
        .await
        .map_err(|cause| RpcError::Call(crate::rpc::memo::Failure::Join(Arc::new(cause))))?
    }
}

fn prepare_pending(
    state: &mut Execution<'_>,
    calls: &RuntimeCalls,
    pool: &TransactionPool,
    ready: &Arc<Ready>,
    timestamp: u64,
) -> Result<(), RpcError> {
    let parent_header = calls
        .client
        .header(state.captured().block)
        .map_err(|source| crate::rpc::eth::EthError::Read {
            message: "Fetch pending parent header failed",
            source: Box::new(source),
        })?
        .ok_or(crate::rpc::eth::EthError::MissingHeader)?;
    let timing = pending::timing(state, &parent_header, timestamp)?;
    let parent = state.captured().block;
    let revision =
        if calls.client.info().best_hash == parent { pool.pending_revision(ready) } else { None };
    *state.changes() = match (timing.reusable_slot(), revision) {
        (Some(slot), Some(revision)) => {
            let key = crate::rpc::memo::PendingKey { parent, revision, slot };
            calls.memo.pending_prefix(key, || build_pending(state, calls, &timing, ready))
        }
        (None, _) | (_, None) => build_pending(state, calls, &timing, ready),
    }?;
    Ok(())
}

fn build_pending(
    state: &mut Execution<'_>,
    calls: &RuntimeCalls,
    timing: &pending::Timing,
    ready: &Arc<Ready>,
) -> Result<OverlayedChanges<sp_runtime::traits::BlakeTwo256>, RpcError> {
    calls.memo.count_pending();
    pending::apply(state, timing, ready)?;
    Ok(core::mem::take(state.changes()))
}

fn version(state: &Execution<'_>) -> Result<u32, RpcError> {
    let Some(version) = state.api(b"EthereumRuntimeRPCApi") else {
        return Err(runtime::error("failed to retrieve Runtime Api version"));
    };
    if !(1..=6).contains(&version) {
        return Err(RpcError::from(crate::rpc::eth::EthError::UnavailableApi { version }));
    }
    Ok(version)
}

/// The gas limit of the stored Ethereum `block`'s leading header, as the runtime's current block
/// answers it.
fn gas_limit(block: Option<Vec<u8>>) -> Result<U256, RpcError> {
    let Some(block) = block else {
        return Err(runtime::error("block unavailable, cannot query gas limit"));
    };
    Ok(ethereum::Header::decode(&mut block.as_slice()).map_err(runtime::error)?.gas_limit)
}

const MULTIPLIER: u64 = 10;
/// The initial allowance and the block maximum, both bounded by any requested gas.
fn gas_allowances(
    state: &mut Execution<'_>,
    request: &TransactionRequest,
    limit: &U256,
) -> Result<(U256, U256), RpcError> {
    let Some(maximum) = limit.checked_mul(U256::from(MULTIPLIER)) else {
        return Err(runtime::error("block gas limit overflows"));
    };
    if let Some(gas) = request.gas {
        if gas > maximum {
            return Err(runtime::error(
                "provided gas limit is too high (can be up to 10x the block gas limit)",
            ));
        }
        return Ok((gas, gas));
    }
    let supported = state.exports("EthereumRuntimeRPCApi_gas_limit_multiplier_support")?;
    let allowance = if supported { maximum } else { *limit };
    Ok((allowance, maximum))
}

const MAX_REFINEMENTS: usize = 6;
fn estimate(state: &mut Execution<'_>, request: &TransactionRequest) -> Result<U256, RpcError> {
    let version = version(state)?;
    let limit = gas_limit(
        state
            .captured()
            .state
            .storage(&shukuzo_core::block::ethereum::CURRENT_BLOCK)
            .map_err(runtime::error)?,
    )?;
    let (mut high, maximum) = gas_allowances(state, request, &limit)?;
    let fees = Fees::try_new(request)?;
    let cap = fees.cap();
    if let Some(sender) = request.from
        && !cap.is_zero()
    {
        let (balance, _nonce): (U256, U256) =
            state.execute("EthereumRuntimeRPCApi_account_basic", &sender.encode())?;
        let zero = U256::zero();
        let Some(available) = balance.checked_sub(request.value.unwrap_or(zero)) else {
            return Err(runtime::error("insufficient funds for transfer"));
        };
        high = high.min(available / cap);
    }
    *state.changes() = OverlayedChanges::default();
    let invocation = Invocation { request, version, fees };
    let first = invocation.probe(state, &high)?;
    if matches!(first.reason, ExitReason::Error(ExitError::OutOfGas)) {
        return Err(runtime::error(format!("gas required exceeds allowance {high}")));
    }
    if matches!(first.reason, ExitReason::Revert(_)) {
        let supplied_allowance = request.gas.is_some() || request.gas_price.is_some();
        if supplied_allowance && high < maximum {
            let _ = invocation.probe(state, &maximum)?.success()?;
            return Err(runtime::error(format!("gas required exceeds allowance {high}")));
        }
    }
    let gas = first.gas.min(high);
    let _ = first.success()?;
    if gas == high || invocation.probe(state, &gas)?.reason.is_succeed() {
        return Ok(gas);
    }
    // EIP-150 forwarding can require more gas than the runtime consumed. The first
    // probe established a sufficient upper bound, which every refinement preserves.
    let mut low = gas;
    for _ in 0..MAX_REFINEMENTS {
        if high - low <= (high / 100_u64).max(U256::one()) {
            break;
        }
        let guess = low + (high - low) / 2_u64;
        if invocation.probe(state, &guess)?.reason.is_succeed() {
            high = guess;
        } else {
            low = guess;
        }
    }
    Ok(high)
}
