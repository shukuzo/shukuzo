//! Finney execution prices from the authenticated producing state.
use ethereum::TransactionV3;
use jsonrpsee::Extensions;
use sc_client_api::{CallExecutor as _, ExecutorProvider as _};
use shukuzo_core::block::Header;
use sp_blockchain::HeaderBackend as _;
use sp_core::{H256, U256};

use crate::rpc::eth::EthError;
use crate::rpc::eth::runtime::error;
use crate::rpc::{RpcError, RuntimeCalls};

pub(crate) mod history;

/// Deployed spec 373 first discards the tip, at Finney 7,435,434 after 7,435,433.
const LAST_TIP_SPEC: u32 = 372;

pub(crate) struct Prices {
    base: U256,
    charges_tip: bool,
}

/// Legacy and access-list transactions report their bid even when the runtime discards tips.
pub(crate) fn fixed(transaction: &TransactionV3) -> Option<U256> {
    match transaction {
        TransactionV3::Legacy(bid) => Some(bid.gas_price),
        TransactionV3::EIP2930(bid) => Some(bid.gas_price),
        TransactionV3::EIP1559(_) | TransactionV3::EIP7702(_) => None,
    }
}

impl Prices {
    pub(crate) fn new(base: &U256, spec: u32) -> Self {
        Self { base: *base, charges_tip: spec <= LAST_TIP_SPEC }
    }

    pub(crate) fn base(&self) -> U256 {
        self.base
    }

    /// The price charged for this included envelope.
    pub(crate) fn charged(&self, transaction: &TransactionV3) -> U256 {
        let (cap, tip) = match transaction {
            TransactionV3::Legacy(bid) => (&bid.gas_price, &bid.gas_price),
            TransactionV3::EIP2930(bid) => (&bid.gas_price, &bid.gas_price),
            TransactionV3::EIP1559(bid) => (&bid.max_fee_per_gas, &bid.max_priority_fee_per_gas),
            TransactionV3::EIP7702(bid) => (&bid.max_fee_per_gas, &bid.max_priority_fee_per_gas),
        };
        self.price(cap, tip)
    }

    /// The runner's price per gas for a bid of at most `cap` with priority `tip`.
    fn price(&self, cap: &U256, tip: &U256) -> U256 {
        if cap.is_zero() {
            U256::zero()
        } else if self.charges_tip {
            self.base.saturating_add(*tip).min(*cap)
        } else {
            self.base
        }
    }
}

pub(crate) async fn at(
    calls: &RuntimeCalls,
    ext: &Extensions,
    native: &H256,
) -> Result<Prices, RpcError> {
    let target = *native;
    let header = calls
        .read(ext, move |calls| {
            let Some(header) = calls.client.header(target).map_err(error)? else {
                return Err(RpcError::from(EthError::MissingHeader));
            };
            Ok(header)
        })
        .await?;
    producing(calls, ext, &header).await
}

/// Both the quote and runtime version come from the state that produced the block.
pub(crate) async fn producing(
    calls: &RuntimeCalls,
    ext: &Extensions,
    header: &Header,
) -> Result<Prices, RpcError> {
    let parent = if header.number == 0 { header.hash() } else { header.parent_hash };
    let spec_version = calls
        .read(ext, move |calls| {
            let version = calls
                .client
                .executor()
                .runtime_version(parent)
                .map_err(error)
                .map_err(unavailable)?;
            if version.api_version(&crate::rpc::eth::API).is_none() {
                return Err(unavailable(RpcError::from(EthError::Internal(
                    "Ethereum runtime API is unavailable",
                ))));
            }
            Ok(version.spec_version)
        })
        .await?;
    Ok(Prices::new(&quote(calls, ext, &parent).await?, spec_version))
}

pub(crate) async fn quote(
    calls: &RuntimeCalls,
    ext: &Extensions,
    at: &H256,
) -> Result<U256, RpcError> {
    crate::rpc::eth::read::call(
        calls,
        ext,
        "EthereumRuntimeRPCApi_gas_price",
        Vec::new(),
        at,
        "Fetch Ethereum gas price failed",
    )
    .await
    .map_err(unavailable)
}

pub(crate) fn unavailable(error: RpcError) -> RpcError {
    if matches!(error, RpcError::Eth(_) | RpcError::Refuse(_)) {
        RpcError::from(EthError::FeeSource(Box::new(error)))
    } else {
        error
    }
}
