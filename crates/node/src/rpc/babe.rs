use std::collections::BTreeMap;
use std::sync::Arc;

use jsonrpsee::types::{ErrorCode, ErrorObjectOwned};
use jsonrpsee::{Extensions, RpcModule};
use sc_consensus::LongestChain;
use serde::Serialize;
use shukuzo_core::block::Block;
use sp_api::ProvideRuntimeApi as _;
use sp_consensus::SelectChain as _;
use sp_consensus_babe::{AuthorityId, BabeApi as _};
use tokio::sync::Semaphore;

use crate::boundary::BoundaryError;
use crate::boundary::wire::{BabeEpochAuthorshipRequest, WireBabeError, WireError};
use crate::rpc::RpcError;
use crate::rpc::remote::backend::RemoteBackend;
use crate::rpc::remote::client::RemoteClient;

type Claims = BTreeMap<AuthorityId, EpochAuthorship>;

/// Reasons `babe_epochAuthorship` fails.
#[derive(Debug)]
pub(crate) enum BabeError {
    /// The blocking task that claims the epoch's slots failed.
    Join(tokio::task::JoinError),
    /// The epoch data could not be read.
    MissingEpoch,
    /// The best chain could not be selected.
    SelectChain(Box<sp_consensus::Error>),
    /// The slot range of the epoch overflows `u64`.
    SlotOverflow,
    /// The method is called on a chain that BABE does not author.
    UnsupportedConsensus,
}

impl From<BabeError> for ErrorObjectOwned {
    fn from(failure: BabeError) -> Self {
        match failure {
            BabeError::Join(source) => {
                // reason: the SDK answers a failed blocking task with the bare internal error.
                drop(source);
                Self::from(ErrorCode::InternalError)
            }
            BabeError::MissingEpoch => Self::owned(9002, "Failed to fetch epoch data", None::<()>),
            BabeError::SelectChain(source) => Self::owned(9001, format!("{source}"), None::<()>),
            BabeError::SlotOverflow => {
                Self::owned(9004, "babe_epochAuthorship epoch slot range overflows u64", None::<()>)
            }
            BabeError::UnsupportedConsensus => Self::from(ErrorCode::MethodNotFound),
        }
    }
}

pub(crate) fn module(
    client: Arc<RemoteClient>,
    pool: Arc<Semaphore>,
    runtime: Arc<Semaphore>,
) -> RpcModule<()> {
    let select_chain = LongestChain::new(Arc::clone(client.backend()));
    let babe = Babe { client, select_chain, pool, runtime };
    let mut module = RpcModule::new(babe);
    let _ = module
        .register_async_method("babe_epochAuthorship", async |_, context, ext| {
            context.epoch_authorship(&ext).await
        })
        .expect("the method name is registered once on a new module");
    crate::rpc::answer::pool_exempt(module.remove_context(), &["babe_epochAuthorship"])
}

#[derive(Clone)]
struct Babe {
    client: Arc<RemoteClient>,
    select_chain: LongestChain<RemoteBackend, Block>,
    pool: Arc<Semaphore>,
    runtime: Arc<Semaphore>,
}

#[derive(Clone, Default, Serialize)]
pub(crate) struct EpochAuthorship {
    primary: Vec<u64>,
    secondary: Vec<u64>,
    secondary_vrf: Vec<u64>,
}

impl Babe {
    async fn epoch_authorship(&self, ext: &Extensions) -> Result<Claims, RpcError> {
        if !self.client.shared_page().snapshot().is_babe() {
            return Err(RpcError::from(BabeError::UnsupportedConsensus));
        }
        sc_rpc_api::check_if_safe(ext)?;
        let babe = self.clone();
        let permits = crate::rpc::concurrency::admit_runtime(ext, &self.pool, &self.runtime).await;
        // reason: a cancelled call retains its admission until the signing work ends.
        crate::blocking::run(move || {
            let _permits_guard = permits;
            babe.authorship()
        })
        .await
        .map_err(BabeError::Join)?
    }

    fn authorship(&self) -> Result<Claims, RpcError> {
        let best = futures::executor::block_on(self.select_chain.best_chain())
            .map_err(|error| BabeError::SelectChain(Box::new(error)))?;
        let Ok(start) = self.client.runtime_api().current_epoch_start(best.hash()) else {
            return Err(RpcError::from(BabeError::MissingEpoch));
        };
        let rows = self
            .client
            .backend()
            .boundary()
            .call(BabeEpochAuthorshipRequest { best: best.hash(), epoch_start: u64::from(start) })
            .map_err(map_boundary_error)?;
        let mut claims = Claims::new();
        for (authority, claim) in rows {
            let _ = claims.insert(
                authority,
                EpochAuthorship {
                    primary: claim.primary,
                    secondary: claim.secondary,
                    secondary_vrf: claim.secondary_vrf,
                },
            );
        }
        Ok(claims)
    }
}

fn map_boundary_error(error: BoundaryError) -> RpcError {
    match error {
        BoundaryError::Remote(WireError::Babe(WireBabeError::MissingEpoch)) => {
            RpcError::from(BabeError::MissingEpoch)
        }
        BoundaryError::Remote(WireError::Babe(WireBabeError::SlotOverflow)) => {
            RpcError::from(BabeError::SlotOverflow)
        }
        BoundaryError::Remote(WireError::Babe(WireBabeError::UnsupportedConsensus)) => {
            RpcError::from(BabeError::UnsupportedConsensus)
        }
        BoundaryError::Remote(WireError::UnsafeDenied) => {
            RpcError::from(sc_rpc_api::UnsafeRpcError)
        }
        BoundaryError::Frame(_)
        | BoundaryError::ReadOnly
        | BoundaryError::Remote(_)
        | BoundaryError::Unsupported => RpcError::Boundary(Box::new(error)),
    }
}
