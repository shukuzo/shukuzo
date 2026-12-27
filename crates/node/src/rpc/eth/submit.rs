use std::sync::Arc;

use ethereum::{EnvelopedDecodable, EnvelopedEncodable, LegacyTransaction, TransactionV3};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::Encode;
use sc_transaction_pool_api::error::{Error, IntoPoolError};
use sc_transaction_pool_api::{InPoolTransaction as _, TransactionPool as _};
use serde::Deserialize;
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::transaction_validity::{InvalidTransaction, TransactionSource};

use crate::rpc::eth::simulation::Abi;
use crate::rpc::eth::wire::{Bytes, HashParams};
use crate::rpc::eth::{EthError, read, transaction};
use crate::rpc::remote::services::RemotePool;
use crate::rpc::{RpcError, RuntimeCalls, concurrency};

#[derive(Deserialize)]
struct RawTransaction {
    bytes: Bytes,
}

/// Submits signed Ethereum envelopes through the same pool as native extrinsics.
pub(crate) fn module(
    runtime_calls: RuntimeCalls,
    transaction_pool: Arc<RemotePool>,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new((runtime_calls, transaction_pool));
    let _ =
        module.register_async_method("eth_sendRawTransaction", async |params, context, ext| {
            let named = crate::rpc::parameters(&params, |sequence| {
                Ok(RawTransaction { bytes: sequence.next().map_err(Box::new)? })
            })?;
            let (transaction, hash) = envelope(&named.bytes.into_vec())?;
            let (calls, pool) = context.as_ref();
            let best = calls.client.info().best_hash;
            let message = "cannot access `ConvertTransactionRuntimeApi`";
            let native = convert(calls, &ext, &best, transaction, message).await?;
            let _permit_guard = concurrency::admit(&ext).await;
            let _ = pool
                .submit_one(best, TransactionSource::Local, native)
                .await
                .map_err(submission_error)?;
            Ok::<H256, RpcError>(hash)
        })?;
    let _ = module.register_async_method("eth_pendingTransactions", async |_, context, ext| {
        let (calls, pool) = context.as_ref();
        let filtered = transactions(calls, pool, &ext).await?;
        filtered.iter().map(transaction::pending).collect::<Result<Vec<_>, RpcError>>()
    })?;
    let _ = module.register_async_method(
        "eth_getTransactionByHash",
        async |params, context, ext| {
            let named = crate::rpc::parameters(&params, |seq| {
                Ok(HashParams { hash: seq.next().map_err(Box::new)? })
            })?;
            let (calls, pool) = context.as_ref();
            if let Some(found) = transaction::by_hash(calls, &ext, &named.hash).await? {
                return Ok(Some(found));
            }
            let pending = transactions(calls, pool, &ext).await?;
            pending
                .iter()
                .find(|candidate| candidate.hash() == named.hash)
                .map(transaction::pending)
                .transpose()
        },
    )?;
    let names: Vec<_> = module.method_names().collect();
    Ok(crate::rpc::answer::pool_exempt(module.remove_context(), &names))
}

/// The ready and queued Ethereum transactions at one native pool publication.
async fn transactions(
    calls: &RuntimeCalls,
    pool: &Arc<RemotePool>,
    ext: &Extensions,
) -> Result<Vec<TransactionV3>, RpcError> {
    let pool = Arc::clone(pool);
    let inventory = calls
        .read(ext, move |_calls| pool.inventory().map_err(crate::rpc::pool_boundary_error))
        .await?;
    let Some(at) = inventory.at else { return Ok(Vec::new()) };
    let native: Vec<_> = inventory
        .ready
        .iter()
        .chain(&inventory.future)
        .map(|transaction| transaction.data().as_ref())
        .collect();
    filtered(calls, ext, &at, &native).await
}

/// Extracts signed Ethereum envelopes using the runtime that validated these native extrinsics.
pub(crate) async fn filtered(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    at: &H256,
    extrinsics: &[&OpaqueExtrinsic],
) -> Result<Vec<TransactionV3>, RpcError> {
    let method = "EthereumRuntimeRPCApi_extrinsic_filter";
    let message = "Runtime call failed";
    let target = *at;
    let version =
        calls.read(extensions, move |calls| crate::rpc::eth::stored::api(&calls, &target)).await?;
    match Abi::try_from(version)? {
        Abi::Legacy => {
            let legacy: Vec<LegacyTransaction> =
                read::call(calls, extensions, method, extrinsics.encode(), at, message).await?;
            Ok(legacy.into_iter().map(TransactionV3::Legacy).collect())
        }
        Abi::Dynamic | Abi::AccessList | Abi::EffectiveGas | Abi::Authorization => {
            read::call(calls, extensions, method, extrinsics.encode(), at, message).await
        }
    }
}

/// The runtime API identifier, `blake2_64(b"ConvertTransactionRuntimeApi")`.
const CONVERT: sp_version::ApiId = [0xE6, 0x5B, 0x00, 0xE4, 0x6C, 0xED, 0xD0, 0xAA];

/// Converts at the same best block at which the pool validates the signed transaction.
async fn convert(
    calls: &RuntimeCalls,
    ext: &Extensions,
    at: &H256,
    transaction: TransactionV3,
    message: &'static str,
) -> Result<OpaqueExtrinsic, RpcError> {
    let target = *at;
    let version = calls
        .read(ext, move |calls| {
            crate::rpc::eth::stored::api_version(&calls, &target, CONVERT, message)
        })
        .await?;
    let arguments = match version {
        Some(2) => Encode::encode(&transaction),
        Some(1) => match transaction {
            TransactionV3::Legacy(legacy) => Encode::encode(&legacy),
            TransactionV3::EIP2930(_) | TransactionV3::EIP1559(_) | TransactionV3::EIP7702(_) => {
                return Err(RpcError::from(EthError::Internal(
                    "Ethereum transactions v2 is not supported by the runtime",
                )));
            }
        },
        None => {
            return Err(RpcError::from(EthError::Internal(
                "`ConvertTransactionRuntimeApi` is not found and no `TransactionConverter` is provided",
            )));
        }
        Some(_) => {
            return Err(RpcError::from(EthError::Internal(
                "`ConvertTransactionRuntimeApi` is not supported",
            )));
        }
    };
    read::call(
        calls,
        ext,
        "ConvertTransactionRuntimeApi_convert_transaction",
        arguments,
        at,
        message,
    )
    .await
}

/// The hash identifies exactly the canonical envelope supplied by the caller.
fn envelope(bytes: &[u8]) -> Result<(TransactionV3, H256), EthError> {
    if bytes.is_empty() {
        return Err(EthError::Internal("transaction data is empty"));
    }
    let Ok(transaction) = <TransactionV3 as EnvelopedDecodable>::decode(bytes) else {
        return Err(EthError::Internal("decode transaction failed"));
    };
    if EnvelopedEncodable::encode(&transaction).as_ref() != bytes {
        return Err(EthError::Internal("decode transaction failed"));
    }
    Ok((transaction, H256::from(sp_core::hashing::keccak_256(bytes))))
}

fn submission_error<E: IntoPoolError>(error: E) -> RpcError {
    let message = match error.into_pool_error() {
        Ok(Error::AlreadyImported(_) | Error::TemporarilyBanned) => "already known",
        Ok(Error::TooLowPriority { old: _, new: _ }) => "replacement transaction underpriced",
        Ok(Error::InvalidTransaction(invalid)) => match invalid {
            InvalidTransaction::Stale => "nonce too low",
            InvalidTransaction::Payment => "insufficient funds for gas * price + value",
            InvalidTransaction::ExhaustsResources => "exceeds block gas limit",
            InvalidTransaction::Custom(code) => validation_message(code),
            InvalidTransaction::Call
            | InvalidTransaction::Future
            | InvalidTransaction::BadProof
            | InvalidTransaction::AncientBirthBlock
            | InvalidTransaction::BadMandatory
            | InvalidTransaction::MandatoryValidation
            | InvalidTransaction::BadSigner
            | InvalidTransaction::IndeterminateImplicit
            | InvalidTransaction::UnknownOrigin => "unknown error",
        },
        other => {
            return RpcError::Refuse(Box::new(ErrorObjectOwned::owned(
                -32603,
                format!("submit transaction to pool failed: {other:?}"),
                None::<()>,
            )));
        }
    };
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(-32603, message, None::<()>)))
}

/// Error codes assigned by Frontier's `TransactionValidationError` in the Finney runtime.
fn validation_message(code: u8) -> &'static str {
    match code {
        0 => "intrinsic gas too low",
        1 => "exceeds block gas limit",
        2 => "gas price less than block base fee",
        3 => "max priority fee per gas higher than max fee per gas",
        4..=6 => "transaction validation error",
        7 => "invalid fee input",
        8 => "invalid chain id",
        9 => "invalid sender",
        10 => "authorization list cannot be empty",
        11 => "authorization list too large",
        _ => "unknown error",
    }
}
