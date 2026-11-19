use crate::rpc::concurrency::{Connection, subscription_read};
use crate::rpc::eth::EthError;
use crate::rpc::eth::read::{block, call, capture};
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::{Captured, RpcError, RuntimeCalls};
use either::Either;
use ethereum::{BlockV0, BlockV3};
use jsonrpsee::Extensions;
use rlp::Encodable;
use shukuzo_store::ethereum::{Lookup, Scope, Target, lookup};
use sp_blockchain::HeaderBackend as _;
use sp_core::hashing::blake2_64;
use sp_core::{Bytes, H256, U256};
use sp_version::RuntimeVersion;

pub(crate) mod digest;
pub(crate) mod format;
pub(crate) mod methods;

/// The message of a request's first call, its runtime version, which a refused capture carries.
pub(crate) const VERSION_FAILED: &str = "Fetch runtime version failed";

pub(crate) async fn current(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    at: &Captured,
) -> Result<Option<Either<BlockV0, BlockV3>>, RpcError> {
    match version(calls, extensions, at).await? {
        1 => call::<Option<BlockV0>>(
            calls,
            extensions,
            "EthereumRuntimeRPCApi_current_block",
            Vec::new(),
            at,
            "Fetch Ethereum block failed",
        )
        .await
        .map(|block| block.map(Either::Left)),
        2..=6 => call::<Option<BlockV3>>(
            calls,
            extensions,
            "EthereumRuntimeRPCApi_current_block",
            Vec::new(),
            at,
            "Fetch Ethereum block failed",
        )
        .await
        .map(|block| block.map(Either::Right)),
        version @ (0 | 7..=u32::MAX) => Err(RpcError::from(EthError::UnavailableApi { version })),
    }
}

pub(crate) async fn version(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    at: &Captured,
) -> Result<u32, RpcError> {
    let version: RuntimeVersion =
        call(calls, extensions, "Core_version", Vec::new(), at, VERSION_FAILED).await?;
    let api = blake2_64(b"EthereumRuntimeRPCApi");
    let found = version
        .apis
        .iter()
        .find_map(|(id, version)| if *id == api { Some(*version) } else { None });
    let Some(found) = found else {
        return Err(RpcError::from(EthError::Internal("Ethereum runtime API is unavailable")));
    };
    Ok(found)
}

pub(crate) async fn transaction_count(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
) -> Result<Option<U256>, RpcError> {
    let (at, complete) = selected(calls, extensions, selector).await?;
    count_at(calls, extensions, &at, complete).await
}

pub(crate) async fn count_at(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    at: &H256,
    complete: Option<digest::Block>,
) -> Result<Option<U256>, RpcError> {
    match complete {
        Some(Either::Left(count)) => Ok(Some(count)),
        Some(Either::Right(block)) => Ok(Some(count(&block))),
        None => current(calls, extensions, &capture(calls, at, VERSION_FAILED)?)
            .await
            .map(|block| block.map(|block| block.as_ref().either(count, count))),
    }
}

fn count<T>(block: &ethereum::Block<T>) -> U256 {
    U256::from(block.transactions.len())
}

fn encode<T: Encodable>(value: &T) -> Bytes {
    Bytes(Vec::from(&value.rlp_bytes()[..]))
}

pub(crate) async fn raw_header(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
) -> Result<Option<Bytes>, RpcError> {
    if matches!(selector, BlockNumberOrHash::Pending) {
        return Ok(None);
    }
    Ok(included(calls, extensions, selector)
        .await?
        .map(|block| block.either(|block| encode(&block.header), |block| encode(&block.header))))
}

pub(crate) async fn raw(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
) -> Result<Option<Bytes>, RpcError> {
    if matches!(selector, BlockNumberOrHash::Pending) {
        return Ok(None);
    }
    Ok(included(calls, extensions, selector)
        .await?
        .map(|block| block.as_ref().either(encode, encode)))
}

pub(crate) async fn raw_receipts(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
) -> Result<Vec<Bytes>, RpcError> {
    if matches!(selector, BlockNumberOrHash::Pending) {
        return Ok(Vec::new());
    }
    let at = {
        let _permits_guard = match extensions.get::<Connection>() {
            Some(connection) => Some(connection.acquire().await?),
            None => None,
        };
        hash(calls, selector)?
    };
    let at = capture(calls, &at, VERSION_FAILED)?;
    Ok(super::receipt::read(calls, extensions, &at).await?.encoded())
}

async fn included(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
) -> Result<Option<Either<BlockV0, BlockV3>>, RpcError> {
    let (at, complete) = selected(calls, extensions, selector).await?;
    match complete {
        Some(Either::Right(block)) => Ok(Some(Either::Right(block))),
        Some(Either::Left(_)) | None => {
            current(calls, extensions, &capture(calls, &at, VERSION_FAILED)?).await
        }
    }
}

pub(crate) async fn selected(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: &BlockNumberOrHash,
) -> Result<(H256, Option<digest::Block>), RpcError> {
    let _permits_guard = match extensions.get::<Connection>() {
        Some(connection) => Some(connection.acquire().await?),
        None => None,
    };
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
    let answer = lookup(&calls.store, target, hash, scope).map_err(|error| EthError::Read {
        message: "Fetch Ethereum occurrence failed",
        source: Box::new(sp_blockchain::Error::from(error)),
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
    Ok(occurrence(calls, Target::Block, hash, Scope::Canonical)?.map(|(native, _)| native))
}

/// The committed Ethereum hash at a native header, including when the digest holds only hashes.
pub(crate) async fn ethereum_hash(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
) -> Result<H256, RpcError> {
    use shukuzo_core::block::ethereum::{Log, log};
    {
        let _guard = match extensions.get::<Connection>() {
            Some(connection) => Some(connection.acquire().await?),
            None => None,
        };
        let native = subscription_read(extensions, || {
            let Some(header) = calls.client.header(*native).map_err(|source| EthError::Read {
                message: "Fetch native header failed",
                source: Box::new(source),
            })?
            else {
                return Err(RpcError::from(EthError::MissingHeader));
            };
            Ok(header)
        })
        .await?;
        match log(&native.digest).map_err(EthError::DecodeDigest)? {
            Some(Log::Hashes { block, transactions: _ } | Log::Hash(block)) => return Ok(block),
            Some(Log::Block(block)) => return Ok(block.header.hash()),
            Some(Log::PreBlock(_)) | None => {}
        }
    }
    Ok(runtime_header(calls, extensions, native).await?.hash())
}

async fn runtime_header(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
) -> Result<ethereum::Header, RpcError> {
    let at = subscription_read(extensions, || capture(calls, native, VERSION_FAILED)).await?;
    Ok(current(calls, extensions, &at)
        .await?
        .ok_or(EthError::Internal("Ethereum block is unavailable"))?
        .either(|block| block.header, |block| block.header))
}

/// The Ethereum header for a newHead notification. As in a block response, times are in seconds.
pub(crate) async fn header(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
) -> Result<serde_json::Value, RpcError> {
    let digest = subscription_read(extensions, || digest_at(calls, native)).await?;
    let header = match digest {
        Some(Either::Right(block)) => block.header,
        Some(Either::Left(_)) | None => runtime_header(calls, extensions, native).await?,
    };
    Ok(header_json(&header))
}

fn header_json(header: &ethereum::Header) -> serde_json::Value {
    let encoded = rlp::encode(header);
    let hash = H256::from(sp_core::keccak_256(&encoded));
    serde_json::json!({
        "hash":hash, "parentHash":header.parent_hash, "sha3Uncles":header.ommers_hash,
        "author":header.beneficiary,"miner":header.beneficiary,"stateRoot":header.state_root,
        "transactionsRoot":header.transactions_root,"receiptsRoot":header.receipts_root,
        "number":header.number,"gasUsed":header.gas_used,"gasLimit":header.gas_limit,
        "extraData":sp_core::bytes::to_hex(&header.extra_data,false),"logsBloom":header.logs_bloom,
        "timestamp":U256::from(header.timestamp/1000),"difficulty":header.difficulty,"nonce":header.nonce,
        "size":U256::from(encoded.len())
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
