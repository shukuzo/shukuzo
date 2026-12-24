use jsonrpsee::RpcModule;
use jsonrpsee::core::RegisterMethodError;
use serde::Deserialize;
use sp_core::H256;

use crate::rpc::eth::block::{self, format};
use crate::rpc::eth::read::HashParams;
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::eth::{EthError, receipt};
use crate::rpc::{RpcError, RuntimeCalls};

#[derive(Deserialize)]
struct ByHash {
    hash: H256,
    full: format::Transactions,
}

#[derive(Deserialize)]
struct ByNumber {
    #[serde(alias = "numberOrHash")]
    number_or_hash: BlockNumberOrHash,
    full: format::Transactions,
}

#[derive(Deserialize)]
struct Receipts {
    #[serde(alias = "numberOrHash")]
    number_or_hash: BlockNumberOrHash,
}

pub(crate) fn register(module: &mut RpcModule<RuntimeCalls>) -> Result<(), RegisterMethodError> {
    let _ = module.register_async_method("eth_getBlockByHash", async |params, calls, ext| {
        let request = crate::rpc::parameters(&params, |sequence| {
            Ok(ByHash {
                hash: sequence.next().map_err(Box::new)?,
                full: sequence.next().map_err(Box::new)?,
            })
        })?;
        let selector = BlockNumberOrHash::Hash { hash: request.hash, canonical: true };
        let found = calls.read(&ext, move |calls| block::selected(&calls, &selector)).await?;
        let Some((native, included)) = found else { return Ok(None) };
        format::included(&calls, &ext, &native, included, request.full).await
    })?;
    let _ = module.register_async_method("eth_getBlockReceipts", async |params, calls, ext| {
        let request = crate::rpc::parameters(&params, |sequence| {
            Ok(Receipts { number_or_hash: sequence.next().map_err(Box::new)? })
        })?;
        if matches!(request.number_or_hash, BlockNumberOrHash::Pending) {
            return Ok(None);
        }
        let selector = request.number_or_hash;
        let Some(native) =
            calls.read(&ext, move |calls| block::known(block::optional(&calls, &selector))).await?
        else {
            return Ok(None);
        };
        receipt::format::at(&calls, &ext, &native, None).await
    })?;
    let _ =
        module.register_async_method("eth_getTransactionReceipt", async |params, calls, ext| {
            let request = crate::rpc::parameters(&params, |sequence| {
                Ok(HashParams { hash: sequence.next().map_err(Box::new)? })
            })?;
            let hash = request.hash;
            let Some((native, index)) = calls
                .read(&ext, move |calls| crate::rpc::eth::transaction::occurrence(&calls, &hash))
                .await?
            else {
                return Ok::<_, RpcError>(None);
            };
            let answer = receipt::format::at(&calls, &ext, &native, Some((index, &hash))).await?;
            let receipt = answer
                .and_then(|mut receipts| receipts.pop())
                .ok_or(EthError::Internal("Ethereum receipt occurrence is missing"))?;
            Ok(Some(receipt))
        })?;
    Ok(())
}

pub(crate) fn by_number(
    module: &mut RpcModule<crate::rpc::eth::simulation::Simulation>,
) -> Result<(), RegisterMethodError> {
    let _ =
        module.register_async_method("eth_getBlockByNumber", async |params, context, ext| {
            let request = crate::rpc::parameters(&params, |sequence| {
                Ok(ByNumber {
                    number_or_hash: sequence.next().map_err(Box::new)?,
                    full: sequence.next().map_err(Box::new)?,
                })
            })?;
            if matches!(request.number_or_hash, BlockNumberOrHash::Pending) {
                return format::speculative(&context, &ext, request.full).await;
            }
            let selector = request.number_or_hash;
            let found =
                context.calls.read(&ext, move |calls| block::selected(&calls, &selector)).await?;
            let Some((native, included)) = found else { return Ok(None) };
            format::included(&context.calls, &ext, &native, included, request.full).await
        })?;
    Ok(())
}
