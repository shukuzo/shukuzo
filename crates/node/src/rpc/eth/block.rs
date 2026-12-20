use either::Either;
use ethereum::{BlockV3, EnvelopedEncodable as _};
use jsonrpsee::Extensions;
use rlp::Encodable;
use shukuzo_core::block::ethereum::Log;
use shukuzo_store::ethereum::{Lookup, Scope, Target};
use sp_blockchain::HeaderBackend as _;
use sp_core::{Bytes, H256, U256};

use crate::boundary::wire::EthLookupRequest;
use crate::rpc::concurrency::Connection;
use crate::rpc::eth::read::block;
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::eth::{EthError, stored};
use crate::rpc::{RpcError, RuntimeCalls};

pub(crate) mod digest;
pub(crate) mod format;
pub(crate) mod methods;

/// The message of a request's first read, which a refused state carries.
pub(crate) const VERSION_FAILED: &str = "Fetch runtime version failed";

pub(crate) fn transaction_count(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<Option<U256>, RpcError> {
    let (at, complete) = selected(calls, selector)?;
    count_at(calls, &at, complete)
}

pub(crate) fn count_at(
    calls: &RuntimeCalls,
    at: &H256,
    complete: Option<digest::Block>,
) -> Result<Option<U256>, RpcError> {
    Ok(match complete {
        Some(Either::Left(count)) => Some(count),
        Some(Either::Right(block)) => Some(count(&block)),
        None => stored::block(calls, at)?.map(|block| count(&block)),
    })
}

fn count(block: &BlockV3) -> U256 {
    U256::from(block.transactions.len())
}

fn encode<T: Encodable>(value: &T) -> Bytes {
    Bytes(Vec::from(&value.rlp_bytes()[..]))
}

pub(crate) fn raw_header(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<Option<Bytes>, RpcError> {
    if matches!(selector, BlockNumberOrHash::Pending) {
        return Ok(None);
    }
    let (at, complete) = selected(calls, selector)?;
    let header = match complete {
        Some(Either::Right(block)) => Some(block.header),
        Some(Either::Left(_)) | None => stored::header(calls, &at)?,
    };
    Ok(header.as_ref().map(encode))
}

pub(crate) fn raw(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<Option<Bytes>, RpcError> {
    if matches!(selector, BlockNumberOrHash::Pending) {
        return Ok(None);
    }
    Ok(included(calls, selector)?.as_ref().map(encode))
}

pub(crate) fn raw_receipts(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<Vec<Bytes>, RpcError> {
    if matches!(selector, BlockNumberOrHash::Pending) {
        return Ok(Vec::new());
    }
    let receipts = stored::receipts(calls, &hash(calls, selector)?)?;
    Ok(receipts.iter().map(|receipt| Bytes(Vec::from(receipt.encode()))).collect())
}

fn included(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<Option<BlockV3>, RpcError> {
    let (at, complete) = selected(calls, selector)?;
    match complete {
        Some(Either::Right(block)) => Ok(Some(block)),
        Some(Either::Left(_)) | None => stored::block(calls, &at),
    }
}

pub(crate) fn selected(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<(H256, Option<digest::Block>), RpcError> {
    let at = hash(calls, selector)?;
    Ok((at, digest_at(calls, &at)?))
}

/// The digest projection at an already resolved native identity.
pub(crate) fn digest_at(
    calls: &RuntimeCalls,
    at: &H256,
) -> Result<Option<digest::Block>, RpcError> {
    let header = calls.client.header(*at).map_err(|source| EthError::Read {
        message: "Fetch native header failed",
        source: Box::new(source),
    })?;
    let Some(header) = header else {
        return Err(RpcError::from(EthError::Internal("native header is unavailable")));
    };
    Ok(digest::read(&header.digest).map_err(EthError::DecodeDigest)?)
}

fn hash(calls: &RuntimeCalls, selector: &BlockNumberOrHash) -> Result<H256, RpcError> {
    let id = block(calls, Some(selector))?;
    let found = calls.client.block_hash_from_id(&id).map_err(|source| EthError::Read {
        message: "Fetch native block hash failed",
        source: Box::new(source),
    })?;
    match found {
        Some(found) => Ok(found),
        None => Err(RpcError::from(EthError::UnknownBlock { id })),
    }
}

/// The native occurrence of an Ethereum identity in the selected ancestry.
pub(crate) fn occurrence(
    calls: &RuntimeCalls,
    target: Target,
    hash: &H256,
    scope: Scope,
) -> Result<Option<(H256, Option<u32>)>, EthError> {
    let answer = calls
        .client
        .backend()
        .boundary()
        .call(EthLookupRequest { target, hash: *hash, scope })
        .map_err(|error| EthError::Read {
            message: "Fetch Ethereum occurrence failed",
            source: Box::new(error.into_blockchain_error()),
        })?;
    match answer {
        Lookup::Found { native, position } => Ok(Some((native, position))),
        Lookup::Absent => Ok(None),
        Lookup::Incomplete => {
            Err(EthError::HashLookup { hash: *hash, canonical: scope == Scope::Canonical })
        }
        Lookup::Ambiguous => Err(EthError::Ambiguous { hash: *hash }),
    }
}

/// The canonical native block carrying the given Ethereum header hash.
pub(crate) fn by_hash(calls: &RuntimeCalls, hash: &H256) -> Result<Option<H256>, RpcError> {
    let found = occurrence(calls, Target::Block, hash, Scope::Canonical).map_err(RpcError::from);
    Ok(known(found)?.map(|(native, _)| native))
}

/// A located answer whose unknown hash reads as null. A hash outside the kept history is unknown
/// to this node, as a hash Frontier's mapping lacks is to Frontier, which answers null for it.
pub(crate) fn known<T>(found: Result<Option<T>, RpcError>) -> Result<Option<T>, RpcError> {
    match found {
        Err(RpcError::Eth(EthError::HashLookup { hash: _, canonical: _ })) => Ok(None),
        answer => answer,
    }
}

/// The committed Ethereum hash at a native header, including when the digest holds only hashes.
pub(crate) async fn ethereum_hash(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
) -> Result<H256, RpcError> {
    let _guard = match extensions.get::<Connection>() {
        Some(connection) => Some(connection.acquire().await),
        None => None,
    };
    let calls = calls.clone();
    let target = *native;
    crate::rpc::concurrency::subscription_read(extensions, move || {
        let Some(header) = calls.client.header(target).map_err(|source| EthError::Read {
            message: "Fetch native header failed",
            source: Box::new(source),
        })?
        else {
            return Err(RpcError::from(EthError::MissingHeader));
        };
        match shukuzo_core::block::ethereum::log(&header.digest).map_err(EthError::DecodeDigest)? {
            Some(Log::Hashes { block, transactions: _ } | Log::Hash(block)) => Ok(block),
            Some(Log::Block(block)) => Ok(block.header.hash()),
            Some(Log::PreBlock(_)) | None => Ok(stored_header(&calls, &target)?.hash()),
        }
    })
    .await
}

fn stored_header(calls: &RuntimeCalls, native: &H256) -> Result<ethereum::Header, RpcError> {
    Ok(stored::header(calls, native)?.ok_or(EthError::Internal("Ethereum block is unavailable"))?)
}

/// The Ethereum header for a newHead notification. As in a block response, times are in seconds.
pub(crate) async fn header(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
) -> Result<serde_json::Value, RpcError> {
    let calls = calls.clone();
    let target = *native;
    crate::rpc::concurrency::subscription_read(extensions, move || {
        let header = match digest_at(&calls, &target)? {
            Some(Either::Right(block)) => block.header,
            Some(Either::Left(_)) | None => stored_header(&calls, &target)?,
        };
        let encoded = rlp::encode(&header);
        Ok(header_json(&header, &H256::from(sp_core::keccak_256(&encoded)), encoded.len()))
    })
    .await
}

fn header_json(header: &ethereum::Header, hash: &H256, size: usize) -> serde_json::Value {
    serde_json::json!({
        "hash":hash, "parentHash":header.parent_hash, "sha3Uncles":header.ommers_hash,
        "author":header.beneficiary,"miner":header.beneficiary,"stateRoot":header.state_root,
        "transactionsRoot":header.transactions_root,"receiptsRoot":header.receipts_root,
        "number":header.number,"gasUsed":header.gas_used,"gasLimit":header.gas_limit,
        "extraData":sp_core::bytes::to_hex(&header.extra_data,false),"logsBloom":header.logs_bloom,
        "timestamp":U256::from(header.timestamp/1000),"difficulty":header.difficulty,"nonce":header.nonce,
        "size":U256::from(size)
    })
}

/// The selected native identity. Only an absent height or conclusive hash miss returns none.
pub(crate) fn optional(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<Option<H256>, RpcError> {
    if let BlockNumberOrHash::Hash { hash, canonical } = selector {
        let scope = if *canonical { Scope::Canonical } else { Scope::Retained };
        return Ok(occurrence(calls, Target::Block, hash, scope)?.map(|(native, _)| native));
    }
    let id = block(calls, Some(selector))?;
    Ok(calls.client.block_hash_from_id(&id).map_err(|source| EthError::Read {
        message: "Fetch native block hash failed",
        source: Box::new(source),
    })?)
}
