use ethereum::{BlockV3, EnvelopedEncodable as _, Log, TransactionV3};
use jsonrpsee::Extensions;
use parity_scale_codec::Decode;
use serde_json::Value;
use shukuzo_store::ethereum::{Scope, Target};
use sp_blockchain::HeaderBackend as _;
use sp_core::{H160, H256, U256};

use crate::rpc::eth::wire::{BlockNumberOrHash, Index};
use crate::rpc::eth::{EthError, block, stored};
use crate::rpc::{RpcError, RuntimeCalls};

mod encoded;

pub(crate) use encoded::pending;

#[derive(Decode)]
pub(crate) struct Status {
    pub hash: H256,
    pub position: u32,
    pub from: H160,
    pub to: Option<H160>,
    pub created: Option<H160>,
    #[expect(dead_code, reason = "SCALE includes the status logs before the bloom")]
    pub logs: Vec<Log>,
    #[expect(dead_code, reason = "SCALE includes the status bloom after the logs")]
    pub bloom: [u8; BLOOM_BYTES],
}

/// Length in bytes of the logs bloom of a transaction status.
const BLOOM_BYTES: usize = 256;

pub(crate) async fn by_number(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
    index: Index,
) -> Result<Option<Value>, RpcError> {
    let target = *selector;
    let (block_hash, complete) = calls
        .read(extensions, move |calls| {
            let at = block::hash(&calls, &target)?;
            Ok((at, block::included(&calls, &at)?))
        })
        .await?;
    at(calls, extensions, &block_hash, complete, index.get(), None).await
}

/// A canonical included transaction, or none before consulting the native pool.
pub(crate) async fn by_hash(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    hash: &H256,
) -> Result<Option<Value>, RpcError> {
    let tx_hash = *hash;
    let found = calls
        .read(extensions, move |calls| {
            let Some((native, index)) = occurrence(&calls, &tx_hash)? else { return Ok(None) };
            let included = block::included(&calls, &native)?;
            Ok(Some((native, index, included)))
        })
        .await?;
    let Some((native, index, included)) = found else { return Ok(None) };
    let answer = at(calls, extensions, &native, included, index, Some(hash)).await?;
    let answer = answer
        .ok_or(EthError::Internal("Ethereum occurrence is missing its included transaction"))?;
    Ok(Some(answer))
}

pub(crate) async fn at(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    block_hash: &H256,
    block: Option<BlockV3>,
    index: usize,
    expected: Option<&H256>,
) -> Result<Option<Value>, RpcError> {
    let target = *block_hash;
    let Some(block) = block else { return Ok(None) };
    let transaction = block.transactions.get(index);
    let Some(transaction) = transaction else { return Ok(None) };
    let price = match crate::rpc::eth::fee::fixed(transaction) {
        Some(price) => price,
        None => crate::rpc::eth::fee::at(calls, extensions, block_hash).await?.charged(transaction),
    };
    let statuses = calls.read(extensions, move |calls| stored::statuses(&calls, &target)).await?;
    let status = statuses
        .get(index)
        .ok_or(EthError::Internal("Ethereum transaction status is unavailable"))?;
    if expected.is_some_and(|found| *found != status.hash) {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum occurrence does not match the included transaction",
        )));
    }
    Ok(Some(status.transaction(transaction, &block.header.hash(), &block.header.number, &price)))
}

impl Status {
    pub(crate) fn transaction(
        &self,
        transaction: &TransactionV3,
        block: &H256,
        number: &U256,
        price: &U256,
    ) -> Value {
        let included = encoded::Inclusion {
            block: *block,
            number: *number,
            position: self.position,
            created: self.created,
        };
        let mut fields = encoded::fields(transaction, &self.hash, Some(included), price);
        drop(fields.insert(String::from("from"), serde_json::json!(self.from)));
        Value::Object(fields)
    }
}

/// The original envelope's position in its canonical native source.
pub(crate) fn occurrence(
    calls: &RuntimeCalls,
    hash: &H256,
) -> Result<Option<(H256, usize)>, RpcError> {
    let found = block::occurrence(calls, Target::Transaction, hash, Scope::Canonical);
    let Some((native, index)) = block::known(found.map_err(RpcError::from))? else {
        return Ok(None);
    };
    let index =
        index.ok_or(EthError::Internal("Ethereum occurrence is missing its transaction index"))?;
    Ok(Some((native, usize::try_from(index).expect("a runtime transaction position fits usize"))))
}

pub(crate) fn raw(calls: &RuntimeCalls, hash: &H256) -> Result<Option<sp_core::Bytes>, RpcError> {
    let Some((native, index)) = occurrence(calls, hash)? else { return Ok(None) };
    let header = calls
        .client
        .header(native)
        .map_err(crate::rpc::eth::runtime::error)?
        .ok_or(EthError::MissingHeader)?;
    let block = match block::source(&header)? {
        Some(
            shukuzo_core::block::ethereum::Log::PreBlock(block)
            | shukuzo_core::block::ethereum::Log::Block(block),
        ) => *block,
        _ => stored::block(calls, &native)?
            .ok_or(EthError::Internal("included Ethereum transaction payload is unavailable"))?,
    };
    let payload = block
        .transactions
        .get(index)
        .ok_or(EthError::Internal("Ethereum envelope does not match its occurrence"))?;
    Ok(Some(sp_core::Bytes(Vec::from(payload.encode()))))
}
