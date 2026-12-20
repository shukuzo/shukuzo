use either::Either;
use ethereum::{EnvelopedEncodable as _, Log, TransactionV3};
use jsonrpsee::Extensions;
use parity_scale_codec::Decode;
use serde_json::Value;
use shukuzo_store::ethereum::{Scope, Target};
use sp_blockchain::HeaderBackend as _;
use sp_core::{H160, H256, U256};

use crate::rpc::eth::wire::{BlockNumberOrHash, Index};
use crate::rpc::eth::{EthError, stored};
use crate::rpc::{RpcError, RuntimeCalls};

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
    #[expect(dead_code, reason = "SCALE includes the status logs before the bloom")]
    logs: Vec<Log>,
    #[expect(dead_code, reason = "SCALE includes the status bloom after the logs")]
    bloom: [u8; BLOOM_BYTES],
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
    let (block_hash, complete) =
        calls.read(move |calls| crate::rpc::eth::block::selected(&calls, &target)).await?;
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
        .read(move |calls| {
            let Some((native, index)) = occurrence(&calls, &tx_hash)? else { return Ok(None) };
            let digest = crate::rpc::eth::block::digest_at(&calls, &native)?;
            Ok(Some((native, index, digest)))
        })
        .await?;
    let Some((native, index, digest)) = found else { return Ok(None) };
    let answer = at(calls, extensions, &native, digest, index, Some(hash)).await?;
    let answer = answer
        .ok_or(EthError::Internal("Ethereum occurrence is missing its included transaction"))?;
    Ok(Some(answer))
}

pub(crate) async fn at(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    block_hash: &H256,
    complete: Option<crate::rpc::eth::block::digest::Block>,
    index: usize,
    expected: Option<&H256>,
) -> Result<Option<Value>, RpcError> {
    let target = *block_hash;
    let block = match complete {
        Some(Either::Right(block)) => Some(block),
        Some(Either::Left(_)) | None => {
            calls.read(move |calls| stored::block(&calls, &target)).await?
        }
    };
    let Some(block) = block else { return Ok(None) };
    let transaction = block.transactions.get(index);
    let Some(transaction) = transaction else { return Ok(None) };
    let price = match transaction {
        TransactionV3::Legacy(bid) => bid.gas_price,
        TransactionV3::EIP2930(bid) => bid.gas_price,
        TransactionV3::EIP1559(_) | TransactionV3::EIP7702(_) => {
            crate::rpc::eth::fee::at(calls, extensions, block_hash).await?.charged(transaction)
        }
    };
    let statuses = calls.read(move |calls| stored::statuses(&calls, &target)).await?;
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
    let found =
        crate::rpc::eth::block::occurrence(calls, Target::Transaction, hash, Scope::Canonical);
    let Some((native, index)) = crate::rpc::eth::block::known(found.map_err(RpcError::from))?
    else {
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
    let block = match shukuzo_core::block::ethereum::log(&header.digest)
        .map_err(EthError::DecodeDigest)?
    {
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
        .filter(|transaction| transaction.hash() == *hash)
        .ok_or(EthError::Internal("Ethereum envelope does not match its occurrence"))?;
    Ok(Some(sp_core::Bytes(Vec::from(payload.encode()))))
}
