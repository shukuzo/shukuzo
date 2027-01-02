use ethereum::{BlockV3, EnvelopedEncodable as _};
use jsonrpsee::Extensions;
use rlp::Encodable;
use serde::Serialize;
use serde_json::value::RawValue;
use shukuzo_core::block::Header;
use shukuzo_core::block::ethereum::Log;
use shukuzo_store::ethereum::{Lookup, Scope, Target};
use sp_blockchain::HeaderBackend as _;
use sp_core::{Bytes, H160, H256, U256};

use crate::boundary::wire::EthLookupRequest;
use crate::rpc::eth::block::format::Transactions;
use crate::rpc::eth::transaction::{Status, Transacted};
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::eth::{EthError, stored};
use crate::rpc::{Hex, RpcError, RuntimeCalls};

pub(crate) mod format;
pub(crate) mod methods;

pub(crate) fn count_at(calls: &RuntimeCalls, at: &H256) -> Result<Option<U256>, RpcError> {
    let header = native_header(calls, at)?;
    Ok(match source(&header)? {
        Some(Log::Hashes { block: _, transactions }) => Some(U256::from(transactions.len())),
        Some(Log::Block(block) | Log::PreBlock(block)) => Some(count(&block)),
        Some(Log::Hash(_)) | None => stored::block(calls, at)?.map(|block| count(&block)),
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
    let header = header_at(calls, &hash(calls, selector)?)?;
    Ok(header.as_ref().map(encode))
}

pub(crate) fn raw(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<Option<Bytes>, RpcError> {
    if matches!(selector, BlockNumberOrHash::Pending) {
        return Ok(None);
    }
    Ok(included(calls, &hash(calls, selector)?)?.as_ref().map(encode))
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

pub(crate) fn read_header(
    calls: &RuntimeCalls,
    at: &H256,
    message: &'static str,
) -> Result<Header, RpcError> {
    Ok(calls
        .client
        .header(*at)
        .map_err(|source| EthError::Read { message, source: Box::new(source) })?
        .ok_or(EthError::MissingHeader)?)
}

pub(crate) fn runtime_header(calls: &RuntimeCalls, at: &H256) -> Result<Header, RpcError> {
    Ok(calls
        .client
        .header(*at)
        .map_err(crate::rpc::eth::runtime::error)?
        .ok_or(EthError::MissingHeader)?)
}

fn native_header(calls: &RuntimeCalls, at: &H256) -> Result<Header, RpcError> {
    Ok(calls
        .client
        .header(*at)
        .map_err(|source| EthError::Read {
            message: "Fetch native header failed",
            source: Box::new(source),
        })?
        .ok_or(EthError::Internal("native header is unavailable"))?)
}

pub(crate) fn source(header: &Header) -> Result<Option<Log<'_>>, EthError> {
    shukuzo_core::block::ethereum::log(&header.digest).map_err(EthError::DecodeDigest)
}

/// A pre-runtime block supplies envelopes, but its header precedes execution.
pub(crate) fn included(calls: &RuntimeCalls, at: &H256) -> Result<Option<BlockV3>, RpcError> {
    match source(&native_header(calls, at)?)? {
        Some(Log::Block(block)) => Ok(Some(*block)),
        Some(Log::PreBlock(_) | Log::Hashes { block: _, transactions: _ } | Log::Hash(_))
        | None => stored::block(calls, at),
    }
}

/// The included block with the statuses of its transactions.
pub(crate) fn transacted(calls: &RuntimeCalls, at: &H256) -> Result<Option<Transacted>, RpcError> {
    match source(&native_header(calls, at)?)? {
        Some(Log::Block(block)) => {
            let statuses = stored::statuses(calls, at, &block);
            Ok(Some(Transacted { block: *block, statuses }))
        }
        Some(Log::PreBlock(_) | Log::Hashes { block: _, transactions: _ } | Log::Hash(_))
        | None => stored::block_and_statuses(calls, at),
    }
}

fn header_at(calls: &RuntimeCalls, at: &H256) -> Result<Option<ethereum::Header>, RpcError> {
    match source(&native_header(calls, at)?)? {
        Some(Log::Block(block)) => Ok(Some(block.header)),
        Some(Log::PreBlock(_) | Log::Hashes { block: _, transactions: _ } | Log::Hash(_))
        | None => stored::header(calls, at),
    }
}

pub(crate) fn height(number: u64) -> Result<u32, EthError> {
    let Ok(number) = u32::try_from(number) else { return Err(EthError::BlockNumberOverflow) };
    Ok(number)
}

pub(crate) fn hash(calls: &RuntimeCalls, selector: &BlockNumberOrHash) -> Result<H256, RpcError> {
    let found = optional(calls, selector)?;
    match (found, selector) {
        (Some(hash), _) => Ok(hash),
        (None, BlockNumberOrHash::Number(number)) => {
            let number = height(*number)?;
            Err(RpcError::from(EthError::UnknownBlock {
                id: sp_runtime::generic::BlockId::Number(number),
            }))
        }
        (None, _) => Err(RpcError::from(EthError::MissingHeader)),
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

/// The block a request names, with its transactions' statuses where the answer carries whole
/// transactions.
pub(crate) struct Selected {
    pub native: H256,
    pub block: BlockV3,
    pub statuses: Option<Result<Vec<Status>, RpcError>>,
}

pub(crate) fn selected(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
    detail: Transactions,
) -> Result<Option<Selected>, RpcError> {
    let Some(native) = known(optional(calls, selector))? else { return Ok(None) };
    Ok(match detail {
        Transactions::Hashes => {
            included(calls, &native)?.map(|block| Selected { native, block, statuses: None })
        }
        Transactions::Full => transacted(calls, &native)?.map(|Transacted { block, statuses }| {
            Selected { native, block, statuses: Some(statuses) }
        }),
    })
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
pub(crate) fn ethereum_hash(calls: &RuntimeCalls, native: &H256) -> Result<H256, RpcError> {
    let header = read_header(calls, native, "Fetch native header failed")?;
    match source(&header)? {
        Some(Log::Hashes { block, transactions: _ } | Log::Hash(block)) => Ok(block),
        Some(Log::Block(block)) => Ok(block.header.hash()),
        Some(Log::PreBlock(_)) | None => Ok(stored::header(calls, native)?
            .ok_or(EthError::Internal("Ethereum block is unavailable"))?
            .hash()),
    }
}

/// The Ethereum header for a newHead notification. As in a block response, times are in seconds.
pub(crate) async fn header(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    native: &H256,
) -> Result<Box<RawValue>, RpcError> {
    let calls = calls.clone();
    let target = *native;
    crate::rpc::concurrency::read(extensions, move || {
        let header = header_at(&calls, &target)?
            .ok_or(EthError::Internal("Ethereum block is unavailable"))?;
        let encoded = rlp::encode(&header);
        let hash = H256::from(sp_core::keccak_256(&encoded));
        serde_json::value::to_raw_value(&HeaderRow::new(&header, Some(&hash), encoded.len()))
            .map_err(RpcError::Encode)
    })
    .await
}

/// The header fields of a block answer. A pending block has no hash, miner or nonce yet.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct HeaderRow<'block> {
    hash: Option<&'block H256>,
    parent_hash: &'block H256,
    #[serde(rename = "sha3Uncles")]
    uncles_hash: &'block H256,
    author: &'block H160,
    miner: Option<&'block H160>,
    state_root: &'block H256,
    transactions_root: &'block H256,
    receipts_root: &'block H256,
    number: &'block U256,
    gas_used: &'block U256,
    gas_limit: &'block U256,
    extra_data: Hex<&'block [u8]>,
    logs_bloom: Hex<&'block [u8]>,
    timestamp: U256,
    difficulty: &'block U256,
    nonce: Option<Hex<&'block [u8]>>,
    size: U256,
}

impl<'block> HeaderRow<'block> {
    fn new(header: &'block ethereum::Header, hash: Option<&'block H256>, size: usize) -> Self {
        Self {
            hash,
            parent_hash: &header.parent_hash,
            uncles_hash: &header.ommers_hash,
            author: &header.beneficiary,
            miner: hash.map(|_| &header.beneficiary),
            state_root: &header.state_root,
            transactions_root: &header.transactions_root,
            receipts_root: &header.receipts_root,
            number: &header.number,
            gas_used: &header.gas_used,
            gas_limit: &header.gas_limit,
            extra_data: Hex(&header.extra_data),
            logs_bloom: Hex(&header.logs_bloom.0),
            timestamp: U256::from(header.timestamp / 1000),
            difficulty: &header.difficulty,
            nonce: hash.map(|_| Hex(header.nonce.0.as_slice())),
            size: U256::from(size),
        }
    }
}

/// The selected native identity. Only an absent height or conclusive hash miss returns none.
pub(crate) fn optional(
    calls: &RuntimeCalls,
    selector: &BlockNumberOrHash,
) -> Result<Option<H256>, RpcError> {
    resolve(calls, Some(selector), |source| {
        RpcError::from(EthError::Read {
            message: "Fetch native block hash failed",
            source: Box::new(source),
        })
    })
}

pub(crate) fn resolve(
    calls: &RuntimeCalls,
    selector: Option<&BlockNumberOrHash>,
    read_error: fn(sp_blockchain::Error) -> RpcError,
) -> Result<Option<H256>, RpcError> {
    match selector {
        None | Some(BlockNumberOrHash::Latest) => Ok(Some(calls.client.info().best_hash)),
        Some(BlockNumberOrHash::Earliest) => Ok(Some(calls.client.info().genesis_hash)),
        Some(BlockNumberOrHash::Safe | BlockNumberOrHash::Finalized) => {
            Ok(Some(calls.client.info().finalized_hash))
        }
        Some(BlockNumberOrHash::Number(number)) => {
            let number = height(*number)?;
            calls.client.hash(number).map_err(read_error)
        }
        Some(BlockNumberOrHash::Hash { hash, canonical }) => {
            let scope = if *canonical { Scope::Canonical } else { Scope::Retained };
            Ok(occurrence(calls, Target::Block, hash, scope)?.map(|(native, _)| native))
        }
        Some(BlockNumberOrHash::Pending) => Err(RpcError::from(EthError::PendingState)),
    }
}

/// The native block whose state `selector` names. Only a block the process does not know yet
/// leaves the caller's thread.
pub(crate) async fn state(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    selector: Option<&BlockNumberOrHash>,
    read_error: fn(sp_blockchain::Error) -> RpcError,
) -> Result<H256, RpcError> {
    let known = match selector {
        Some(BlockNumberOrHash::Number(number)) => {
            calls.client.backend().try_cached_block_hash(height(*number)?)
        }
        Some(BlockNumberOrHash::Hash { hash: _, canonical: _ }) => None,
        tag => resolve(calls, tag, read_error)?,
    };
    let found = match (known, selector.copied()) {
        (None, Some(unknown)) => {
            calls.read(extensions, move |calls| resolve(&calls, Some(&unknown), read_error)).await?
        }
        (known, _) => known,
    };
    Ok(found.ok_or(EthError::MissingHeader)?)
}
