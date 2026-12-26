use ethereum::{BlockV3, EnvelopedEncodable as _, Log, TransactionV3};
use jsonrpsee::Extensions;
use parity_scale_codec::Decode;
use serde_json::value::RawValue;
use shukuzo_store::ethereum::{Scope, Target};
use sp_core::{H160, H256, U256};

use crate::rpc::eth::wire::{BlockNumberOrHash, Index};
use crate::rpc::eth::{EthError, block, stored};
use crate::rpc::{RpcError, RuntimeCalls};

mod encoded;

pub(crate) use encoded::{Row, pending};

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
    pub bloom: [u8; crate::rpc::eth::BLOOM_BYTES],
}

/// An included block with the statuses of its transactions, whose failure is the answer's only once
/// a status is used.
pub(crate) struct Transacted {
    pub block: BlockV3,
    pub statuses: Result<Vec<Status>, RpcError>,
}

pub(crate) async fn by_number(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
    index: Index,
) -> Result<Option<Box<RawValue>>, RpcError> {
    let target = *selector;
    let (block_hash, complete) = calls
        .read(extensions, move |calls| {
            let at = block::hash(&calls, &target)?;
            Ok((at, block::transacted(&calls, &at)?))
        })
        .await?;
    at(calls, extensions, &block_hash, complete, index.get(), None).await
}

/// A canonical included transaction, or none before consulting the native pool.
pub(crate) async fn by_hash(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    hash: &H256,
) -> Result<Option<Box<RawValue>>, RpcError> {
    let tx_hash = *hash;
    let found = calls
        .read(extensions, move |calls| {
            let Some((native, index)) = occurrence(&calls, &tx_hash)? else { return Ok(None) };
            let included = block::transacted(&calls, &native)?;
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
    included: Option<Transacted>,
    index: usize,
    expected: Option<&H256>,
) -> Result<Option<Box<RawValue>>, RpcError> {
    let Some(Transacted { block, statuses }) = included else { return Ok(None) };
    let transaction = block.transactions.get(index);
    let Some(transaction) = transaction else { return Ok(None) };
    let price = match crate::rpc::eth::fee::fixed(transaction) {
        Some(price) => price,
        None => {
            let (_, prices) = crate::rpc::eth::fee::at(calls, extensions, block_hash).await?;
            prices.charged(transaction)
        }
    };
    let statuses = statuses?;
    let status = statuses
        .get(index)
        .ok_or(EthError::Internal("Ethereum transaction status is unavailable"))?;
    if expected.is_some_and(|found| *found != status.hash) {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum occurrence does not match the included transaction",
        )));
    }
    let row = status.transaction(transaction, &block.header.hash(), &block.header.number, &price);
    serde_json::value::to_raw_value(&row).map(Some).map_err(RpcError::Encode)
}

impl Status {
    pub(crate) fn transaction<'envelope>(
        &self,
        transaction: &'envelope TransactionV3,
        block: &H256,
        number: &U256,
        price: &U256,
    ) -> Row<'envelope> {
        let included = encoded::Inclusion {
            block: *block,
            number: *number,
            position: self.position,
            created: self.created,
        };
        encoded::row(transaction, &self.hash, Some(included), price, &self.from)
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
    let header = block::runtime_header(calls, &native)?;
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
