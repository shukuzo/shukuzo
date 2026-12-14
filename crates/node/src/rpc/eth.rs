use std::sync::Arc;

use jsonrpsee::RpcModule;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::ErrorObjectOwned;
use sc_network::NetworkPeers;
use sc_network::service::traits::NetworkService;
use sc_network_sync::SyncingService;
use serde::{Deserialize, Serialize, Serializer};
use shukuzo_core::block::Block;
use sp_blockchain::HeaderBackend as _;
use sp_consensus::SyncOracle as _;
use sp_core::{H160, H256, U256};

use crate::rpc::eth::wire::{BlockNumberOrHash, Bytes, Index, TransactionRequest};
use crate::rpc::{self, RpcError};
use crate::service::Client;

mod block;
mod fee;
pub(crate) mod filters;
mod logs;
mod pending;
mod read;
mod receipt;
pub(crate) mod runtime;
pub(crate) mod simulation;
mod stored;
pub(crate) mod submit;
pub(crate) mod subscriptions;
mod transaction;
mod wire;

/// Reasons an Ethereum method fails.
#[derive(Debug)]
pub(crate) enum EthError {
    /// Several retained occurrences satisfy the selection.
    Ambiguous { hash: H256 },
    /// An Ethereum block number does not fit a native block number.
    BlockNumberOverflow,
    /// An Ethereum runtime call failed.
    Call {
        /// Frontier's message of the read.
        message: &'static str,
        source: Arc<sp_blockchain::Error>,
    },
    /// A block's Ethereum digest does not decode.
    DecodeDigest(parity_scale_codec::Error),
    /// The producing state's fee source could not be read.
    FeeSource(Box<RpcError>),
    /// The retained sources cannot conclusively answer a hash lookup.
    HashLookup { hash: H256, canonical: bool },
    /// An Ethereum read failed, answered as Frontier answers it: an internal error of this message.
    Internal(&'static str),
    /// An Ethereum runtime result does not decode.
    Malformed {
        /// Frontier's message of the read.
        message: &'static str,
        source: Box<sp_api::ApiError>,
    },
    /// The block an Ethereum read selects has no header.
    MissingHeader,
    /// The request's Ethereum overrides exceed the RPC input allowance.
    OverrideMemory(shukuzo_core::memory::MemoryError),
    /// An Ethereum read selected pending state that cannot be prepared.
    PendingState,
    /// A native read of an Ethereum method failed.
    Read {
        /// Frontier's message of the read.
        message: &'static str,
        source: Box<sp_blockchain::Error>,
    },
    /// A stored Ethereum value does not decode.
    Stored {
        /// Frontier's message of the read.
        message: &'static str,
        source: parity_scale_codec::Error,
    },
    /// The block's Ethereum runtime API has the unsupported `version`.
    UnavailableApi { version: u32 },
    /// No block of the native chain has the Ethereum read's `id`.
    UnknownBlock { id: sp_runtime::generic::BlockId<Block> },
}

impl From<EthError> for ErrorObjectOwned {
    fn from(failure: EthError) -> Self {
        match failure {
            EthError::BlockNumberOverflow => {
                Self::owned(-32602, "Invalid params", Some("block number exceeds u32"))
            }
            EthError::Call { message, source } => internal(message, &source),
            EthError::DecodeDigest(source) => internal("Decode Ethereum digest failed", &source),
            EthError::HashLookup { hash, canonical } => Self::owned(
                -32001,
                "Ethereum hash lookup has incomplete historical coverage",
                Some(serde_json::json!({"blockHash":hash,"requireCanonical":canonical})),
            ),
            EthError::Ambiguous { hash } => {
                Self::owned(-32001, "Ethereum hash has multiple retained occurrences", Some(hash))
            }
            EthError::Internal(message) => Self::owned(-32603, message, None::<()>),
            EthError::Malformed { message, source } => internal(message, &source),
            EthError::MissingHeader => Self::owned(-32000, "header not found", None::<()>),
            EthError::OverrideMemory(source) => {
                internal("Ethereum state override memory", &shukuzo_store::StoreError::from(source))
            }
            EthError::PendingState => Self::owned(
                -32001,
                "pending state is unavailable; select latest or finalized",
                None::<()>,
            ),
            EthError::Read { message, source } => internal(message, &source),
            EthError::Stored { message, source } => internal(message, &source),
            EthError::UnavailableApi { version } => Self::owned(
                -32001,
                format!("Ethereum runtime API version {version} is unavailable"),
                None::<()>,
            ),
            EthError::UnknownBlock { id } => {
                Self::owned(-32603, format!("Expect block number from id: {id}"), None::<()>)
            }
            EthError::FeeSource(source) => {
                Self::owned(-32001, "Ethereum fee source is unavailable", Some(Self::from(*source)))
            }
        }
    }
}

/// Frontier's internal error: the read's `message`, then its cause.
fn internal(message: &str, source: &dyn core::fmt::Display) -> ErrorObjectOwned {
    ErrorObjectOwned::owned(-32603, format!("{message}: {source}"), None::<()>)
}

/// The Ethereum runtime API's identifier, `blake2_64(b"EthereumRuntimeRPCApi")`.
const API: [u8; 8] = [0x58, 0x22, 0x11, 0xF6, 0x5B, 0xB1, 0x4B, 0x89];

/// Number of hashes in the work package that `eth_getWork` answers.
const WORK_PACKAGE_LEN: usize = 3;

#[derive(Deserialize)]
struct UncleCountByHashParams {
    #[serde(rename = "hash")]
    #[expect(dead_code, reason = "the uncle query must validate the block hash")]
    hash: H256,
}

#[derive(Deserialize)]
struct UncleCountByNumberParams {
    #[serde(rename = "number_or_hash", alias = "numberOrHash")]
    #[expect(dead_code, reason = "the uncle query must validate the selector")]
    number_or_hash: BlockNumberOrHash,
}

#[derive(Deserialize)]
struct UncleByHashParams {
    #[serde(rename = "hash")]
    #[expect(dead_code, reason = "the uncle query must validate the block hash")]
    hash: H256,
    #[serde(rename = "index")]
    #[expect(dead_code, reason = "the uncle query must validate the index")]
    index: Index,
}

#[derive(Deserialize)]
struct UncleByNumberParams {
    #[serde(rename = "number_or_hash", alias = "numberOrHash")]
    #[expect(dead_code, reason = "the uncle query must validate the selector")]
    number_or_hash: BlockNumberOrHash,
    #[serde(rename = "index")]
    #[expect(dead_code, reason = "the uncle query must validate the index")]
    index: Index,
}

#[derive(Deserialize)]
struct SubmitHashrateParams {
    #[serde(rename = "hashrate")]
    #[expect(dead_code, reason = "the node checks the rate before declining it")]
    hashrate: U256,
    #[serde(rename = "id")]
    #[expect(dead_code, reason = "the node checks the miner ID before declining the rate")]
    id: H256,
}

#[derive(Deserialize)]
struct SubmitWorkParams {
    #[serde(rename = "nonce")]
    #[expect(dead_code, reason = "a work submission must have a valid nonce")]
    nonce: wire::H64,
    #[serde(rename = "pow_hash", alias = "powHash")]
    #[expect(dead_code, reason = "a work submission must have a valid PoW hash")]
    pow_hash: H256,
    #[serde(rename = "mix_digest", alias = "mixDigest")]
    #[expect(dead_code, reason = "a work submission must have a valid mix digest")]
    mix_digest: H256,
}

#[derive(Deserialize)]
struct SendTransactionParams {
    #[serde(rename = "request")]
    #[expect(dead_code, reason = "the request must parse before reporting no signer")]
    request: TransactionRequest,
}

#[derive(Deserialize)]
struct BadBlocksParams {
    #[serde(rename = "number")]
    #[expect(dead_code, reason = "the block selector must parse even for an empty answer")]
    number: BlockNumberOrHash,
}

#[derive(Deserialize)]
struct Sha3Params {
    input: Bytes,
}

/// The Ethereum methods whose answers read no state. Each parses its parameters as Frontier's
/// declaration does, and refuses what does not parse, even where the answer does not use them.
fn stateless_module() -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(());
    let _ = module.register_method("eth_protocolVersion", |_, _, _| Ok::<u64, RpcError>(1))?;
    let _ =
        module.register_method("eth_accounts", |_, _, _| Ok::<Vec<H160>, RpcError>(Vec::new()))?;
    register_uncles(&mut module)?;
    let _ = module.register_method("eth_mining", |_, _, _| Ok::<bool, RpcError>(false))?;
    let _ = module.register_method("eth_hashrate", |_, _, _| Ok::<U256, RpcError>(U256::zero()))?;
    let _ = module.register_method("eth_getWork", |_, _, _| {
        Ok::<[H256; WORK_PACKAGE_LEN], RpcError>([H256::zero(); WORK_PACKAGE_LEN])
    })?;
    let _ = module.register_method("eth_submitHashrate", |params, _, _| {
        let _: SubmitHashrateParams = rpc::parameters(&params, |sequence| {
            Ok(SubmitHashrateParams {
                hashrate: sequence.next().map_err(Box::new)?,
                id: sequence.next().map_err(Box::new)?,
            })
        })?;
        Ok::<bool, RpcError>(false)
    })?;
    let _ = module.register_method("eth_submitWork", |params, _, _| {
        let _: SubmitWorkParams = rpc::parameters(&params, |sequence| {
            Ok(SubmitWorkParams {
                nonce: sequence.next().map_err(Box::new)?,
                pow_hash: sequence.next().map_err(Box::new)?,
                mix_digest: sequence.next().map_err(Box::new)?,
            })
        })?;
        Ok::<bool, RpcError>(false)
    })?;
    let _ = module.register_method("eth_sendTransaction", |params, _, _| {
        let _: SendTransactionParams = rpc::parameters(&params, |sequence| {
            Ok(SendTransactionParams { request: sequence.next().map_err(Box::new)? })
        })?;
        Err::<H256, RpcError>(RpcError::from(EthError::Internal("no signer available")))
    })?;
    let _ = module.register_method("debug_getBadBlocks", |params, _, _| {
        let _: BadBlocksParams = rpc::parameters(&params, |sequence| {
            Ok(BadBlocksParams { number: sequence.next().map_err(Box::new)? })
        })?;
        Ok::<Vec<()>, RpcError>(Vec::new())
    })?;
    let _ = module.register_method("web3_sha3", |params, _, _| {
        let named = rpc::parameters(&params, |sequence| {
            Ok(Sha3Params { input: sequence.next().map_err(Box::new)? })
        })?;
        Ok::<H256, RpcError>(H256::from(sp_core::keccak_256(&named.input.into_vec())))
    })?;
    Ok(module)
}

/// The uncle reads of `stateless_module`: a Substrate block has no uncles.
fn register_uncles(module: &mut RpcModule<()>) -> Result<(), RegisterMethodError> {
    let _ = module.register_method("eth_getUncleCountByBlockHash", |params, _, _| {
        let _: UncleCountByHashParams = rpc::parameters(&params, |sequence| {
            Ok(UncleCountByHashParams { hash: sequence.next().map_err(Box::new)? })
        })?;
        Ok::<U256, RpcError>(U256::zero())
    })?;
    let _ = module.register_method("eth_getUncleCountByBlockNumber", |params, _, _| {
        let _: UncleCountByNumberParams = rpc::parameters(&params, |sequence| {
            Ok(UncleCountByNumberParams { number_or_hash: sequence.next().map_err(Box::new)? })
        })?;
        Ok::<U256, RpcError>(U256::zero())
    })?;
    let _ = module.register_method("eth_getUncleByBlockHashAndIndex", |params, _, _| {
        let _: UncleByHashParams = rpc::parameters(&params, |sequence| {
            Ok(UncleByHashParams {
                hash: sequence.next().map_err(Box::new)?,
                index: sequence.next().map_err(Box::new)?,
            })
        })?;
        Ok::<Option<()>, RpcError>(None)
    })?;
    let _ = module.register_method("eth_getUncleByBlockNumberAndIndex", |params, _, _| {
        let _: UncleByNumberParams = rpc::parameters(&params, |sequence| {
            Ok(UncleByNumberParams {
                number_or_hash: sequence.next().map_err(Box::new)?,
                index: sequence.next().map_err(Box::new)?,
            })
        })?;
        Ok::<Option<()>, RpcError>(None)
    })?;
    Ok(())
}

fn peers_module(
    context: Arc<dyn NetworkPeers + Send + Sync>,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context);
    let _ = module.register_method("net_peerCount", |_, peers, _| {
        Ok::<String, RpcError>(format!("0x{:x}", peers.sync_num_connected()))
    })?;
    Ok(module.remove_context())
}

struct Native {
    client: Arc<Client>,
    network: Arc<dyn NetworkService>,
    sync: Arc<SyncingService<Block>>,
    version: String,
}

#[derive(Clone)]
pub(crate) enum SyncStatus {
    None,
    Info(Box<SyncProgress>),
}

impl Serialize for SyncStatus {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::None => serializer.serialize_bool(false),
            Self::Info(info) => info.serialize(serializer),
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SyncProgress {
    starting_block: U256,
    current_block: U256,
    highest_block: U256,
    warp_chunks_amount: Option<U256>,
    warp_chunks_processed: Option<U256>,
}

fn native_module(context: Native) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context);
    let _ =
        module.register_async_method("eth_syncing", async |_, native, _| native.syncing().await)?;
    let _ = module.register_method("eth_blockNumber", |_, native, _| {
        Ok::<U256, RpcError>(U256::from(native.client.info().best_number))
    })?;
    let _ = module.register_method("net_listening", |_, native, _| {
        Ok::<bool, RpcError>(!native.network.listen_addresses().is_empty())
    })?;
    let _ = module.register_method("web3_clientVersion", |_, native, _| {
        Ok::<String, RpcError>(native.version.clone())
    })?;
    Ok(module.remove_context())
}

impl Native {
    async fn syncing(&self) -> Result<SyncStatus, RpcError> {
        if !self.sync.is_major_syncing() {
            return Ok(SyncStatus::None);
        }
        let current = self.client.info().best_number;
        let Ok(status) = self.sync.status().await else {
            return Err(RpcError::from(EthError::Internal("fetch best_seen_block failed")));
        };
        let highest = status.best_seen_block.unwrap_or(current);
        Ok(SyncStatus::Info(Box::new(SyncProgress {
            starting_block: U256::zero(),
            current_block: U256::from(current),
            highest_block: U256::from(highest),
            warp_chunks_amount: None,
            warp_chunks_processed: None,
        })))
    }
}

/// The Ethereum methods, those reading through the runtime-call memo marked as the memo's
/// (`answer::memo`), so a merge must carry the module's extensions (`crate::rpc::replace`).
pub(crate) fn module(
    context: &Arc<simulation::Simulation>,
    network: Arc<dyn NetworkService>,
    sync: Arc<SyncingService<Block>>,
    version: String,
    clock: fn() -> std::time::Instant,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let client = Arc::clone(&context.calls.client);
    let read = read::module(Arc::clone(context))?;
    let memoized: Vec<_> = read.method_names().collect();
    let mut module = rpc::answer::memo(read, &memoized);
    module.merge(read::stored(Arc::clone(context), clock)?)?;
    module.merge(context.module()?)?;
    module.merge(stateless_module()?)?;
    let peers: Arc<dyn NetworkPeers + Send + Sync> = Arc::<dyn NetworkService>::clone(&network);
    module.merge(peers_module(peers)?)?;
    module.merge(native_module(Native { client, network, sync, version })?)?;
    Ok(module)
}

#[cfg(test)]
mod tests;
