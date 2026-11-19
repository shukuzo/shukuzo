use crate::rpc::RpcError;
use crate::rpc::eth::wire::TransactionRequest;
use evm_core::{ExitError, ExitReason};
use parity_scale_codec::{Decode, Encode as _};
use sp_core::{Bytes, H160, U256};
use sp_runtime::DispatchError;

use super::{ACCESS_LIST, error, with_data};
use crate::rpc::eth::runtime::Execution;

/// The fee fields passed to the runtime and used to cap gas estimates.
pub(crate) struct Fees {
    legacy: Option<U256>,
    max: Option<U256>,
    priority: Option<U256>,
}

impl Fees {
    pub(crate) fn new(request: &TransactionRequest) -> Result<Self, RpcError> {
        match (request.gas_price, request.max_fee_per_gas, request.max_priority_fee_per_gas) {
            (Some(_), Some(_), Some(_)) => {
                Err(error("both gasPrice and (maxFeePerGas or maxPriorityFeePerGas) specified"))
            }
            (Some(legacy), None, None) => {
                Ok(Self { legacy: Some(legacy), max: None, priority: None })
            }
            (None, Some(max), Some(priority)) => {
                if priority > max {
                    return Err(error(
                        "Invalid input: `max_priority_fee_per_gas` greater than `max_fee_per_gas`",
                    ));
                }
                Ok(Self { legacy: None, max: Some(max), priority: Some(priority) })
            }
            _ => Ok(Self { legacy: None, max: None, priority: Some(U256::zero()) }),
        }
    }

    pub(crate) fn cap(&self) -> U256 {
        let zero = U256::zero();
        self.legacy.or(self.max).unwrap_or(zero)
    }
}

#[derive(Decode)]
struct ProofUsage {
    _ref_time_limit: Option<u64>,
    _proof_size_limit: Option<u64>,
    _ref_time_usage: Option<u64>,
    _proof_size_usage: Option<u64>,
}

#[derive(Decode)]
struct Legacy<V> {
    reason: ExitReason,
    value: V,
    gas: U256,
    _logs: Vec<ethereum::Log>,
}

#[derive(Decode)]
struct Current<V> {
    reason: ExitReason,
    value: V,
    gas: (U256, U256),
    _weight: Option<ProofUsage>,
    _logs: Vec<ethereum::Log>,
}

pub(crate) struct Outcome {
    pub reason: ExitReason,
    pub data: Vec<u8>,
    pub gas: U256,
}

impl Outcome {
    pub(crate) fn success(self) -> Result<Bytes, RpcError> {
        match self.reason {
            ExitReason::Succeed(_) => Ok(Bytes(self.data)),
            ExitReason::Error(ExitError::OutOfGas) => Err(error("out of gas")),
            ExitReason::Error(cause) => Err(with_data(format!("evm error: {cause:?}"), Vec::new())),
            ExitReason::Fatal(cause) => Err(with_data(format!("evm fatal: {cause:?}"), Vec::new())),
            ExitReason::Revert(_) => {
                let mut message = String::from("VM Exception while processing transaction: revert");
                if let Some(reason) = revert_reason(&self.data).filter(|reason| !reason.is_empty())
                {
                    message.push(' ');
                    message.push_str(reason);
                }
                Err(with_data(message, self.data))
            }
        }
    }
}

/// Solidity Error(string). Custom errors and panic payloads retain their original data.
fn revert_reason(data: &[u8]) -> Option<&str> {
    const WORD_BYTES: usize = 32;
    if data.get(..4)? != [0x08, 0xC3, 0x79, 0xA0] {
        return None;
    }
    if U256::from_big_endian(data.get(4..36)?) != U256::from(WORD_BYTES) {
        return None;
    }
    let len = usize::try_from(U256::from_big_endian(data.get(36..68)?)).ok()?;
    let (text, padding) = data.get(68..)?.split_at_checked(len)?;
    if padding.len() != (WORD_BYTES - len % WORD_BYTES) % WORD_BYTES
        || padding.iter().any(|&byte| byte != 0)
    {
        return None;
    }
    core::str::from_utf8(text).ok()
}

pub(crate) struct Invocation<'request> {
    pub request: &'request TransactionRequest,
    pub version: u32,
    pub fees: Fees,
}

const EFFECTIVE_GAS: u32 = 5;
const AUTHORIZATION_LIST: u32 = 6;

#[derive(Clone, Copy)]
pub(crate) enum Mode {
    Execute,
    Verify,
}

impl Invocation<'_> {
    pub(crate) fn probe(&self, state: &mut Execution<'_>, gas: &U256) -> Result<Outcome, RpcError> {
        state.discard(|state| self.run(state, gas, Mode::Verify))
    }

    pub(crate) fn run(
        &self,
        state: &mut Execution<'_>,
        gas: &U256,
        mode: Mode,
    ) -> Result<Outcome, RpcError> {
        let input = self.arguments(gas, mode)?;
        if self.request.to.is_some() {
            let (reason, data, used) =
                self.execute::<Vec<u8>>(state, "EthereumRuntimeRPCApi_call", &input)?;
            Ok(Outcome { reason, data, gas: used })
        } else {
            let (reason, address, used) =
                self.execute::<H160>(state, "EthereumRuntimeRPCApi_create", &input)?;
            let data = if reason.is_succeed() && matches!(mode, Mode::Execute) {
                state.execute::<Vec<u8>>(
                    "EthereumRuntimeRPCApi_account_code_at",
                    address.as_bytes(),
                )?
            } else {
                Vec::new()
            };
            Ok(Outcome { reason, data, gas: used })
        }
    }

    fn arguments(&self, gas: &U256, mode: Mode) -> Result<Vec<u8>, RpcError> {
        let request = self.request;
        let mut input = Vec::new();
        let zero_address = H160::zero();
        request.from.unwrap_or(zero_address).encode_to(&mut input);
        if let Some(to) = request.to {
            to.encode_to(&mut input);
        }
        let zero = U256::zero();
        (&request.data, request.value.unwrap_or(zero), gas).encode_to(&mut input);
        match self.version {
            1 => self.fees.legacy.encode_to(&mut input),
            2..=6 => (self.fees.max, self.fees.priority).encode_to(&mut input),
            version => {
                return Err(error(format!("Unsupported EthereumRuntimeRPCApi version: {version}")));
            }
        }
        let nonce = if matches!(mode, Mode::Execute) { request.nonce } else { None };
        (nonce, false).encode_to(&mut input);
        if self.version >= ACCESS_LIST {
            Some(request.access_list.as_deref().unwrap_or(&[])).encode_to(&mut input);
        }
        if self.version == AUTHORIZATION_LIST {
            Some(request.authorization_list.as_deref().unwrap_or(&[])).encode_to(&mut input);
        }
        Ok(input)
    }

    fn execute<V: Decode>(
        &self,
        state: &mut Execution<'_>,
        method: &str,
        input: &[u8],
    ) -> Result<(ExitReason, V, U256), RpcError> {
        let result = if self.version >= EFFECTIVE_GAS {
            state
                .execute::<Result<Current<V>, DispatchError>>(method, input)?
                .map(|outcome| (outcome.reason, outcome.value, outcome.gas.1))
        } else {
            state
                .execute::<Result<Legacy<V>, DispatchError>>(method, input)?
                .map(|outcome| (outcome.reason, outcome.value, outcome.gas))
        };
        result.map_err(|cause| error(format!("execution fatal: {cause:?}")))
    }
}

#[cfg(test)]
mod tests;
