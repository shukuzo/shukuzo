use crate::rpc::eth::EthError;
use crate::rpc::eth::block::{
    VERSION_FAILED, current, raw_header, raw_receipts, transaction_count,
};
use crate::rpc::eth::simulation::Simulation;
use crate::rpc::eth::transaction::by_number;
use crate::rpc::eth::wire::{BlockNumberOrHash, Index};
use crate::rpc::{Captured, RpcError, RuntimeCalls, memo, parameters};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::{ErrorObjectOwned, Params};
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::{DecodeAll, Encode as _};
use sc_transaction_pool_api::{InPoolTransaction as _, TransactionPool as _};
use serde::Deserialize;
use shukuzo_core::block::Block;
use shukuzo_store::ethereum::{Scope, Target};
use sp_blockchain::HeaderBackend as _;
use sp_core::{Bytes, H160, H256, U256};
use sp_runtime::generic::BlockId;
use std::sync::Arc;

#[derive(Deserialize)]
struct TransactionByNumberParams {
    #[serde(alias = "numberOrHash")]
    number_or_hash: BlockNumberOrHash,
    index: Index,
}

#[derive(Deserialize)]
pub(crate) struct HashParams {
    pub hash: H256,
}

#[derive(Deserialize)]
struct TransactionByHashParams {
    hash: H256,
    index: Index,
}

#[derive(Deserialize)]
struct NumberParams {
    number: BlockNumberOrHash,
}

#[derive(Deserialize)]
struct NumberOrHashParams {
    #[serde(alias = "numberOrHash")]
    number_or_hash: BlockNumberOrHash,
}

#[derive(Deserialize)]
struct AccountParams {
    address: H160,
    #[serde(alias = "numberOrHash")]
    number_or_hash: Option<BlockNumberOrHash>,
}

#[derive(Deserialize)]
struct StorageAtParams {
    address: H160,
    index: U256,
    #[serde(alias = "numberOrHash")]
    number_or_hash: Option<BlockNumberOrHash>,
}

/// The Ethereum chain, pool and account reads.
pub(crate) fn module(
    context: Arc<Simulation>,
    clock: fn() -> std::time::Instant,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context.calls.clone());
    register_blocks(&mut module)?;
    super::block::methods::register(&mut module)?;
    super::fee::history::register(&mut module)?;
    module.merge(crate::rpc::eth::logs::module(context.calls.clone(), clock)?)?;
    register_chain(&mut module)?;
    let mut selected = RpcModule::from_arc(context);
    register_accounts(&mut selected)?;
    register_pending_blocks(&mut selected)?;
    super::block::methods::by_number(&mut selected)?;
    module.merge(selected.remove_context())?;
    Ok(module.remove_context())
}

/// The reads of a block and of its transactions.
fn register_blocks(module: &mut RpcModule<RuntimeCalls>) -> Result<(), RegisterMethodError> {
    let _ = module.register_async_method(
        "eth_getBlockTransactionCountByHash",
        async |params, calls, ext| {
            let named =
                parameters(&params, |seq| Ok(HashParams { hash: seq.next().map_err(Box::new)? }))?;
            let Some(native) = super::block::by_hash(&calls, &named.hash)? else { return Ok(None) };
            super::block::count_at(&calls, &ext, &native, super::block::digest_at(&calls, &native)?)
                .await
        },
    )?;
    let _ = module.register_async_method(
        "eth_getTransactionByBlockHashAndIndex",
        async |params, calls, ext| {
            let named = parameters(&params, |seq| {
                Ok(TransactionByHashParams {
                    hash: seq.next().map_err(Box::new)?,
                    index: seq.next().map_err(Box::new)?,
                })
            })?;
            let Some(native) = super::block::by_hash(&calls, &named.hash)? else { return Ok(None) };
            super::transaction::at(
                &calls,
                &ext,
                &native,
                super::block::digest_at(&calls, &native)?,
                named.index.get(),
                None,
            )
            .await
        },
    )?;
    let _ = module.register_async_method("debug_getRawHeader", async |params, calls, ext| {
        let named = parameters(&params, |sequence| {
            Ok(NumberParams { number: sequence.next().map_err(Box::new)? })
        })?;
        raw_header(&calls, &ext, &named.number).await
    })?;
    let _ = module.register_async_method("debug_getRawBlock", async |params, calls, ext| {
        let named = parameters(&params, |sequence| {
            Ok(NumberParams { number: sequence.next().map_err(Box::new)? })
        })?;
        crate::rpc::eth::block::raw(&calls, &ext, &named.number).await
    })?;
    let _ = module.register_async_method("debug_getRawReceipts", async |params, calls, ext| {
        let named = parameters(&params, |sequence| {
            Ok(NumberParams { number: sequence.next().map_err(Box::new)? })
        })?;
        raw_receipts(&calls, &ext, &named.number).await
    })?;
    Ok(())
}

fn register_pending_blocks(module: &mut RpcModule<Simulation>) -> Result<(), RegisterMethodError> {
    let _ = module.register_async_method(
        "eth_getTransactionByBlockNumberAndIndex",
        async |params, context, ext| {
            let named = parameters(&params, |sequence| {
                Ok(TransactionByNumberParams {
                    number_or_hash: sequence.next().map_err(Box::new)?,
                    index: sequence.next().map_err(Box::new)?,
                })
            })?;
            if matches!(named.number_or_hash, BlockNumberOrHash::Pending) {
                return Ok(None);
            }
            by_number(&context.calls, &ext, &named.number_or_hash, named.index).await
        },
    )?;
    let _ = module.register_async_method(
        "eth_getBlockTransactionCountByNumber",
        async |params, context, ext| {
            let named = parameters(&params, |sequence| {
                Ok(NumberOrHashParams { number_or_hash: sequence.next().map_err(Box::new)? })
            })?;
            if matches!(named.number_or_hash, BlockNumberOrHash::Pending) {
                return Ok(Some(U256::from(context.pool.status().ready)));
            }
            transaction_count(&context.calls, &ext, &named.number_or_hash).await
        },
    )?;
    Ok(())
}

/// The reads of the chain's runtime configuration and of the best block's author.
fn register_chain(module: &mut RpcModule<RuntimeCalls>) -> Result<(), RegisterMethodError> {
    let _ = module.register_async_method("eth_coinbase", async |_, calls, ext| {
        let at = capture(&calls, &calls.client.info().best_hash, VERSION_FAILED)?;
        let block = current(&calls, &ext, &at).await?;
        let message = "fetching author through override failed";
        let Some(block) = block else { return Err(RpcError::from(EthError::Internal(message))) };
        Ok::<H160, RpcError>(
            block.either(|block| block.header.beneficiary, |block| block.header.beneficiary),
        )
    })?;
    let _ = module.register_async_method("eth_chainId", async |_, calls, ext| {
        let id: u64 = query(
            &calls,
            &ext,
            "EthereumRuntimeRPCApi_chain_id",
            Vec::new(),
            None,
            "fetch runtime chain id failed",
        )
        .await?;
        Ok::<String, RpcError>(format!("0x{id:x}"))
    })?;
    let _ = module.register_async_method("net_version", async |_, calls, ext| {
        const FAILURE: &str = "fetch runtime chain id failed";
        let id: u64 =
            query(&calls, &ext, "EthereumRuntimeRPCApi_chain_id", Vec::new(), None, FAILURE)
                .await
                // reason: the stock method uses one internal-error message for runtime failure.
                .map_err(|fault| network_version_error(fault, FAILURE))?;
        Ok::<String, RpcError>(format!("{id}"))
    })?;
    let _ = module.register_async_method("eth_gasPrice", async |_, calls, ext| {
        query::<U256>(
            &calls,
            &ext,
            "EthereumRuntimeRPCApi_gas_price",
            Vec::new(),
            None,
            "fetch runtime chain id failed",
        )
        .await
    })?;
    Ok(())
}

/// The reads of an account's balance, nonce, code and storage.
fn register_accounts(module: &mut RpcModule<Simulation>) -> Result<(), RegisterMethodError> {
    let _ = module.register_async_method("eth_getBalance", async |params, context, ext| {
        let named = account(&params)?;
        let (balance, _nonce): (U256, U256) = account_query(
            context,
            &ext,
            "EthereumRuntimeRPCApi_account_basic",
            named.address.encode(),
            named.number_or_hash.as_ref(),
            "Fetch account balances failed",
        )
        .await?;
        Ok::<U256, RpcError>(balance)
    })?;
    let _ =
        module.register_async_method("eth_getTransactionCount", async |params, context, ext| {
            let named = account(&params)?;
            if matches!(named.number_or_hash, Some(BlockNumberOrHash::Pending)) {
                return pending_nonce(&context, &ext, &named.address).await;
            }
            let (_balance, nonce): (U256, U256) = account_query(
                context,
                &ext,
                "EthereumRuntimeRPCApi_account_basic",
                named.address.encode(),
                named.number_or_hash.as_ref(),
                "Fetch account nonce failed",
            )
            .await?;
            Ok::<U256, RpcError>(nonce)
        })?;
    let _ = module.register_async_method("eth_getCode", async |params, context, ext| {
        let named = account(&params)?;
        account_query::<Vec<u8>>(
            context,
            &ext,
            "EthereumRuntimeRPCApi_account_code_at",
            named.address.encode(),
            named.number_or_hash.as_ref(),
            "Fetch account code failed",
        )
        .await
        .map(Bytes)
    })?;
    let _ = module.register_async_method("eth_getStorageAt", async |params, context, ext| {
        let named = parameters(&params, |sequence| {
            Ok(StorageAtParams {
                address: sequence.next().map_err(Box::new)?,
                index: sequence.next().map_err(Box::new)?,
                number_or_hash: sequence.optional_next().map_err(Box::new)?,
            })
        })?;
        account_query::<H256>(
            context,
            &ext,
            "EthereumRuntimeRPCApi_storage_at",
            (named.address, named.index).encode(),
            named.number_or_hash.as_ref(),
            "Fetch account storage failed",
        )
        .await
    })?;
    Ok(())
}

async fn pending_nonce(
    context: &Arc<Simulation>,
    ext: &Extensions,
    address: &H160,
) -> Result<U256, RpcError> {
    let account = *address;
    let pool = Arc::clone(&context.pool);
    context
        .with_state(ext, None, move |state| {
            let (_balance, mut nonce): (U256, U256) =
                state.execute("EthereumRuntimeRPCApi_account_basic", account.as_bytes())?;
            let snapshot = pool.snapshot();
            let Some(ready) = snapshot.ready() else { return Ok(nonce) };
            let mut tag = (account, nonce).encode();
            for transaction in ready.transactions() {
                if transaction.provides().first() == Some(&tag) {
                    nonce = nonce.saturating_add(U256::one());
                    tag.clear();
                    (account, nonce).encode_to(&mut tag);
                }
            }
            Ok(nonce)
        })
        .await
}

async fn account_query<R: DecodeAll + Send + 'static>(
    context: Arc<Simulation>,
    ext: &Extensions,
    method: &'static str,
    args: Vec<u8>,
    selector: Option<&BlockNumberOrHash>,
    message: &'static str,
) -> Result<R, RpcError> {
    if matches!(selector, Some(BlockNumberOrHash::Pending)) {
        context.with_state(ext, selector, move |state| state.execute(method, &args)).await
    } else {
        query(&context.calls, ext, method, args, selector, message).await
    }
}

/// The parameters of the account reads: an address and an optional block.
fn account(params: &Params<'_>) -> Result<AccountParams, Box<ErrorObjectOwned>> {
    parameters(params, |sequence| {
        Ok(AccountParams {
            address: sequence.next().map_err(Box::new)?,
            number_or_hash: sequence.optional_next().map_err(Box::new)?,
        })
    })
}

pub(crate) fn block(
    calls: &RuntimeCalls,
    selector: Option<&BlockNumberOrHash>,
) -> Result<BlockId<Block>, EthError> {
    match selector {
        None | Some(BlockNumberOrHash::Latest) => Ok(BlockId::Hash(calls.client.info().best_hash)),
        Some(BlockNumberOrHash::Earliest) => Ok(BlockId::Hash(calls.client.info().genesis_hash)),
        Some(BlockNumberOrHash::Safe | BlockNumberOrHash::Finalized) => {
            Ok(BlockId::Hash(calls.client.info().finalized_hash))
        }
        Some(BlockNumberOrHash::Number(number)) => {
            let Ok(number) = u32::try_from(*number) else {
                return Err(EthError::BlockNumberOverflow);
            };
            Ok(BlockId::Number(number))
        }
        Some(BlockNumberOrHash::Hash { hash, canonical }) => {
            let scope = if *canonical { Scope::Canonical } else { Scope::Retained };
            crate::rpc::eth::block::occurrence(calls, Target::Block, hash, scope)?
                .map(|(native, _)| BlockId::Hash(native))
                .ok_or(EthError::MissingHeader)
        }
        Some(BlockNumberOrHash::Pending) => Err(EthError::PendingState),
    }
}

fn network_version_error(fault: RpcError, message: &'static str) -> RpcError {
    let runtime_failure = matches!(
        fault,
        RpcError::Eth(
            EthError::Call { message: _, source: _ }
                | EthError::Malformed { message: _, source: _ }
        )
    );
    if runtime_failure { RpcError::from(EthError::Internal(message)) } else { fault }
}

async fn query<R: DecodeAll>(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    function: &'static str,
    arguments: Vec<u8>,
    selector: Option<&BlockNumberOrHash>,
    message: &'static str,
) -> Result<R, RpcError> {
    let found = calls.client.block_hash_from_id(&block(calls, selector)?).map_err(|source| {
        EthError::Read { message: "Fetch block hash failed", source: Box::new(source) }
    })?;
    let Some(at) = found else { return Err(RpcError::from(EthError::MissingHeader)) };
    let answer = calls
        .execute(extensions, String::from(function), Bytes(arguments), Some(&at))
        .await
        .map_err(|cause| failure(cause, message))?;
    decode(function, answer, message)
}

/// The state of block `at` that each runtime call of one request answers from; a refusal is
/// the error of the request's first call, whose `message` it carries.
pub(crate) fn capture(
    calls: &RuntimeCalls,
    at: &H256,
    message: &'static str,
) -> Result<Captured, RpcError> {
    calls.captured(Some(at)).map_err(|cause| failure(cause, message))
}

pub(crate) async fn call<R: DecodeAll>(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    function: &'static str,
    arguments: Vec<u8>,
    at: &Captured,
    message: &'static str,
) -> Result<R, RpcError> {
    let answer = calls
        .execute_at(extensions, String::from(function), Bytes(arguments), at)
        .await
        .map_err(|cause| failure(cause, message))?;
    decode(function, answer, message)
}

/// The runtime's answer to `function`, decoded.
fn decode<R: DecodeAll>(
    function: &'static str,
    answer: memo::Answer,
    message: &'static str,
) -> Result<R, RpcError> {
    let bytes = match answer {
        memo::Answer::Bytes(bytes) => bytes,
        memo::Answer::Rendered(rendered) => bytes::Bytes::from(
            serde_json::from_str::<Bytes>(rendered.get())
                .map_err(|source| EthError::Render { message, source })?
                .0,
        ),
    };
    decode_bytes(function, &bytes, message)
}

pub(crate) fn decode_bytes<R: DecodeAll>(
    function: &'static str,
    bytes: &[u8],
    message: &'static str,
) -> Result<R, RpcError> {
    let mut input = bytes;
    let decoded = R::decode_all(&mut input).map_err(|error| EthError::Malformed {
        message,
        source: Box::new(sp_api::ApiError::FailedToDecodeReturnValue {
            function,
            error,
            raw: Vec::from(bytes),
        }),
    })?;
    Ok(decoded)
}

fn failure(cause: memo::Failure, message: &'static str) -> RpcError {
    match cause {
        memo::Failure::Execution(source) => RpcError::from(EthError::Call { message, source }),
        failure @ (memo::Failure::Busy
        | memo::Failure::Exceeded { maximum: _ }
        | memo::Failure::Join(_)) => RpcError::Call(failure),
    }
}
