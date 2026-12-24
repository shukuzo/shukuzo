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

use crate::rpc::concurrency::Connection;
use crate::rpc::eth::pending;
use crate::rpc::eth::runtime::{self, Execution};
use crate::rpc::eth::wire::{BlockNumberOrHash, TransactionRequest};
use crate::rpc::memo::{PendingKey, PendingPrefix};
use crate::rpc::remote::services::{PoolInventory, RemotePool};
use crate::rpc::{RpcError, RuntimeCalls};

mod abi;
mod overrides;

use abi::{Fees, Invocation, Mode};

/// Versions two and three use the same call and return formats.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Abi {
    Legacy,
    Dynamic,
    AccessList,
    EffectiveGas,
    Authorization,
}

impl TryFrom<u32> for Abi {
    type Error = crate::rpc::eth::EthError;

    fn try_from(version: u32) -> Result<Self, Self::Error> {
        match version {
            1 => Ok(Self::Legacy),
            2 | 3 => Ok(Self::Dynamic),
            4 => Ok(Self::AccessList),
            5 => Ok(Self::EffectiveGas),
            6 => Ok(Self::Authorization),
            _ => Err(crate::rpc::eth::EthError::UnavailableApi { version }),
        }
    }
}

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
    pub pool: Arc<RemotePool>,
    pub serving: Arc<tokio::sync::Semaphore>,
    pub input: Arc<Budget>,
    pub shield: stp_shield::ShieldKeystorePtr,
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
            let overrides = match named.state_overrides {
                Some(raw) => Some(overrides::Accounts::decode_async(raw, &context.input).await?),
                None => None,
            };
            let fees = Fees::try_new(&named.request)?;
            let is_pending = matches!(named.number_or_hash, Some(BlockNumberOrHash::Pending));
            context
                .with_state(&ext, named.number_or_hash.as_ref(), move |state| {
                    let invocation =
                        Invocation { request: &named.request, version: version(state)?, fees };
                    let limit =
                        gas_limit(state.storage(&shukuzo_core::block::ethereum::CURRENT_BLOCK)?)?;
                    let (high, _) = gas_allowances(state, &named.request, &limit)?;
                    if is_pending
                        && invocation.version >= Abi::AccessList
                        && named.request.to.is_some()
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
        let names: Vec<_> = module.method_names().collect();
        Ok(crate::rpc::answer::pool_exempt(module.remove_context(), &names))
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
        let is_pending = matches!(selector, Some(BlockNumberOrHash::Pending));
        let hash = if is_pending {
            self.calls.client.info().best_hash
        } else {
            self.resolve_block_hash(ext, selector).await?
        };
        let connection = Connection::of(ext);
        let slot = connection.slot().await;
        let (ready, key) = if is_pending {
            let Some(ready) =
                self.pool.ready_for_block(&hash, None).await.map_err(runtime::error)?
            else {
                return Err(runtime::error(format!(
                    "pending transaction view unavailable at {hash:#x}"
                )));
            };
            let key = if self.calls.client.info().best_hash == hash {
                Some(PendingKey { parent: hash, revision: ready.ready_revision })
            } else {
                None
            };
            (Some((ready, (self.timestamp)(), Arc::clone(&self.shield))), key)
        } else {
            (None, None)
        };
        // Bound: re-elect only after a full-output pause.
        let (prefix, runtime, weight) = loop {
            let prefix = match &key {
                Some(key) => self.calls.memo.pending_prefix(key).await,
                None => None,
            };
            let Some(runtime) = connection.take_unpaused(self.calls.memo.runtime_slots()).await
            else {
                drop(prefix);
                connection.ready().await;
                continue;
            };
            if let Some(weight) = connection.take_unpaused(&self.serving).await {
                break (prefix, runtime, weight);
            }
            drop((runtime, prefix));
            connection.ready().await;
        };
        let calls = self.calls.clone();
        crate::blocking::run(move || {
            let _permits_guard = (slot, runtime, weight);
            let mut state = Execution::try_new(&calls, &hash)?;
            if let Some((ready, timestamp, shield)) = ready {
                prepare_pending(&mut state, &calls, prefix, &ready, timestamp, shield)?;
            }
            action(&mut state)
        })
        .await
        .map_err(|cause| RpcError::Call(crate::rpc::memo::Failure::Join(Arc::new(cause))))?
    }

    async fn resolve_block_hash(
        &self,
        ext: &Extensions,
        selector: Option<&BlockNumberOrHash>,
    ) -> Result<sp_core::H256, RpcError> {
        let selector = selector.copied();
        self.calls
            .read(ext, move |calls| {
                Ok(crate::rpc::eth::block::resolve(&calls, selector.as_ref(), runtime::error)?
                    .ok_or(crate::rpc::eth::EthError::MissingHeader)?)
            })
            .await
    }
}

fn prepare_pending(
    state: &mut Execution<'_>,
    calls: &RuntimeCalls,
    prefix: Option<PendingPrefix>,
    ready: &PoolInventory,
    timestamp: u64,
    shield: stp_shield::ShieldKeystorePtr,
) -> Result<(), RpcError> {
    let parent_header = calls
        .client
        .header(state.block())
        .map_err(|source| crate::rpc::eth::EthError::Read {
            message: "Fetch pending parent header failed",
            source: Box::new(source),
        })?
        .ok_or(crate::rpc::eth::EthError::MissingHeader)?;
    let timing = pending::timing(state, &parent_header, timestamp)?;
    let publish = match (timing.reusable_slot(), prefix) {
        (Some(slot), Some(prefix)) => match &*prefix {
            Some((kept, changes)) if *kept == slot => {
                *state.changes() = changes.clone();
                return Ok(());
            }
            Some((kept, _)) if *kept > slot => None,
            Some(_) | None => Some((slot, prefix)),
        },
        (None, _) | (_, None) => None,
    };
    calls.memo.count_pending();
    pending::apply(state, &parent_header, &timing, &ready.transactions, shield)?;
    if let Some((slot, mut target)) = publish {
        *target = Some((slot, state.changes().clone()));
    }
    Ok(())
}

fn version(state: &Execution<'_>) -> Result<Abi, RpcError> {
    let Some(version) = state.api(crate::rpc::eth::API) else {
        return Err(runtime::error("failed to retrieve Runtime Api version"));
    };
    Ok(Abi::try_from(version)?)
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
    state: &Execution<'_>,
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
    let supported = state.exports("EthereumRuntimeRPCApi_gas_limit_multiplier_support");
    let allowance = if supported { maximum } else { *limit };
    Ok((allowance, maximum))
}

const MAX_REFINEMENTS: usize = 6;
fn estimate(state: &mut Execution<'_>, request: &TransactionRequest) -> Result<U256, RpcError> {
    let version = version(state)?;
    let limit = gas_limit(
        state
            .base_state()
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
