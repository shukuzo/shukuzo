use crate::rpc::eth::EthError;
use crate::rpc::eth::block::{VERSION_FAILED, current, selected, version};
use crate::rpc::eth::read::{call, capture};
use crate::rpc::eth::wire::{BlockNumberOrHash, Index};
use crate::rpc::{Captured, RpcError, RuntimeCalls};
use either::Either;
use ethereum::{EnvelopedEncodable as _, Log, TransactionV3};
use jsonrpsee::Extensions;
use parity_scale_codec::Decode;
use serde_json::Value;
use shukuzo_store::ethereum::{Scope, Target};
use sp_core::{H160, H256, U256};

mod encoded;

/// Formats a pool transaction using its signed envelope and recovered sender.
pub(crate) fn pending(transaction: TransactionV3) -> Result<Value, RpcError> {
    encoded::pending(transaction)
}

#[derive(Decode)]
pub(crate) struct Status {
    hash: H256,
    position: u32,
    from: H160,
    to: Option<H160>,
    created: Option<H160>,
    _logs: Vec<Log>,
    _bloom: [u8; BLOOM_LEN],
}

/// Length in bytes of the logs bloom of a transaction status.
const BLOOM_LEN: usize = 256;

pub(crate) async fn by_number(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
    index: Index,
) -> Result<Option<Value>, RpcError> {
    let (block_hash, complete) = selected(calls, extensions, selector).await?;
    at(calls, extensions, &block_hash, complete, index.get(), None).await
}

/// A canonical included transaction, or conclusive absence before consulting the native pool.
pub(crate) async fn by_hash(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    hash: &H256,
) -> Result<Option<Value>, RpcError> {
    let Some((native, index)) = occurrence(calls, hash)? else { return Ok(None) };
    let answer =
        at(calls, extensions, &native, super::block::digest_at(calls, &native)?, index, Some(hash))
            .await?;
    let answer = answer
        .ok_or(EthError::Internal("Ethereum occurrence is missing its included transaction"))?;
    Ok(Some(answer))
}

pub(crate) async fn at(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    block_hash: &H256,
    complete: Option<super::block::digest::Block>,
    index: usize,
    expected: Option<&H256>,
) -> Result<Option<Value>, RpcError> {
    // reason: the block and its statuses come from one captured state, taken at the request's
    // first runtime call; a block its digest holds needs none for an absent position.
    let (block, captured) = match complete {
        Some(Either::Right(block)) => (Some(Either::Right(block)), None),
        Some(Either::Left(_)) | None => {
            let at = capture(calls, block_hash, VERSION_FAILED)?;
            (current(calls, extensions, &at).await?, Some(at))
        }
    };
    let Some(block) = block else { return Ok(None) };
    let block = block.either(ethereum::BlockV3::from, core::convert::identity);
    let transaction = block.transactions.get(index);
    let Some(transaction) = transaction else { return Ok(None) };
    let price = match transaction {
        TransactionV3::Legacy(bid) => bid.gas_price,
        TransactionV3::EIP2930(bid) => bid.gas_price,
        TransactionV3::EIP1559(_) | TransactionV3::EIP7702(_) => {
            super::fee::at(calls, extensions, block_hash).await?.charged(transaction)
        }
    };
    let at = match captured {
        Some(at) => at,
        None => {
            let at = capture(calls, block_hash, VERSION_FAILED)?;
            match version(calls, extensions, &at).await? {
                1..=6 => {}
                version @ (0 | 7..=u32::MAX) => {
                    return Err(RpcError::from(EthError::UnavailableStatuses { version }));
                }
            }
            at
        }
    };
    let statuses = statuses(calls, extensions, &at).await?;
    let status = statuses
        .get(index)
        .ok_or(EthError::Internal("Ethereum transaction status is unavailable"))?;
    status.check(transaction, index)?;
    if expected.is_some_and(|found| *found != status.hash) {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum occurrence does not match the included transaction",
        )));
    }
    Ok(Some(status.transaction(transaction, &block.header.hash(), &block.header.number, &price)))
}

pub(crate) async fn statuses(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    at: &Captured,
) -> Result<Vec<Status>, RpcError> {
    let statuses: Option<Vec<Status>> = call(
        calls,
        extensions,
        "EthereumRuntimeRPCApi_current_transaction_statuses",
        Vec::new(),
        at,
        "Fetch Ethereum transaction statuses failed",
    )
    .await?;
    Ok(statuses.ok_or(EthError::Internal("Ethereum transaction statuses are unavailable"))?)
}

impl Status {
    pub(crate) fn hash(&self) -> H256 {
        self.hash
    }

    pub(crate) fn position(&self) -> u32 {
        self.position
    }

    pub(crate) fn sender(&self) -> H160 {
        self.from
    }

    pub(crate) fn destination(&self) -> Option<H160> {
        self.to
    }

    pub(crate) fn created(&self) -> Option<H160> {
        self.created
    }

    pub(crate) fn check(&self, transaction: &TransactionV3, index: usize) -> Result<(), RpcError> {
        if self.hash != transaction.hash() || usize::try_from(self.position) != Ok(index) {
            return Err(RpcError::from(EthError::Internal(
                "Ethereum transaction status does not match the included transaction",
            )));
        }
        Ok(())
    }

    pub(crate) fn transaction(
        &self,
        transaction: &TransactionV3,
        block: &H256,
        number: &U256,
        charged: &U256,
    ) -> Value {
        let price = match transaction {
            TransactionV3::Legacy(bid) => bid.gas_price,
            TransactionV3::EIP2930(bid) => bid.gas_price,
            TransactionV3::EIP1559(_) | TransactionV3::EIP7702(_) => *charged,
        };
        let included = encoded::Inclusion {
            block: *block,
            number: *number,
            position: self.position,
            created: self.created,
        };
        let mut answer = encoded::fields(transaction, &self.hash, Some(included), &price);
        let fields = answer.as_object_mut().expect("transaction fields are an object");
        drop(fields.insert(String::from("from"), serde_json::json!(self.from)));
        answer
    }
}

/// The original envelope's position in its canonical native source.
pub(crate) fn occurrence(
    calls: &RuntimeCalls,
    hash: &H256,
) -> Result<Option<(H256, usize)>, RpcError> {
    let Some((native, index)) =
        super::block::occurrence(calls, Target::Transaction, hash, Scope::Canonical)?
    else {
        return Ok(None);
    };
    let index =
        index.ok_or(EthError::Internal("Ethereum occurrence is missing its transaction index"))?;
    Ok(Some((native, usize::try_from(index).expect("a runtime transaction position fits usize"))))
}

pub(crate) async fn raw(
    calls: &RuntimeCalls,
    ext: &Extensions,
    hash: &H256,
) -> Result<Option<sp_core::Bytes>, RpcError> {
    use shukuzo_core::block::ethereum::{Log, log};
    let Some((native, index)) = occurrence(calls, hash)? else { return Ok(None) };
    let header = calls
        .client
        .header(native)
        .map_err(super::runtime::error)?
        .ok_or(EthError::MissingHeader)?;
    let block = match log(&header.digest).map_err(EthError::DecodeDigest)? {
        Some(Log::PreBlock(block) | Log::Block(block)) => *block,
        _ => {
            let at = capture(calls, &native, VERSION_FAILED)?;
            current(calls, ext, &at)
                .await?
                .ok_or(EthError::Internal("included Ethereum transaction payload is unavailable"))?
                .either(ethereum::BlockV3::from, core::convert::identity)
        }
    };
    let payload = block
        .transactions
        .get(index)
        .filter(|transaction| transaction.hash() == *hash)
        .ok_or(EthError::Internal("Ethereum envelope does not match its occurrence"))?;
    Ok(Some(sp_core::Bytes(Vec::from(payload.encode()))))
}
