use std::collections::BTreeMap;
use std::sync::Arc;

use jsonrpsee::types::{ErrorCode, ErrorObjectOwned};
use jsonrpsee::{Extensions, RpcModule};
use sc_consensus::LongestChain;
use sc_consensus_babe::Epoch;
use sc_consensus_epochs::ViableEpochDescriptor;
use serde::Serialize;
use shukuzo_core::block::{Block, Header};
use shukuzo_store::Store;
use sp_api::ProvideRuntimeApi as _;
use sp_consensus::SelectChain as _;
use sp_consensus_babe::digests::PreDigest;
use sp_consensus_babe::{AuthorityId, BabeApi as _, Slot};
use sp_core::crypto::{ByteArray as _, key_types};
use sp_keystore::KeystorePtr;
use tokio::sync::Semaphore;

use crate::rpc::RpcError;
use crate::service::Client;
use crate::service::consensus::ConsensusMode;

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
    client: Arc<Client>,
    backend: Arc<Store>,
    keystore: KeystorePtr,
    state: tokio::sync::watch::Receiver<Arc<ConsensusMode>>,
    pool: Arc<Semaphore>,
    runtime: Arc<Semaphore>,
) -> RpcModule<()> {
    let babe =
        Babe { client, select_chain: LongestChain::new(backend), keystore, state, pool, runtime };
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
    client: Arc<Client>,
    select_chain: LongestChain<Store, Block>,
    keystore: KeystorePtr,
    state: tokio::sync::watch::Receiver<Arc<ConsensusMode>>,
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
        let selected = Arc::clone(&*self.state.borrow());
        let link = match selected.as_ref() {
            ConsensusMode::Aura => return Err(RpcError::from(BabeError::UnsupportedConsensus)),
            ConsensusMode::Babe(link) => {
                sc_rpc_api::check_if_safe(ext)?;
                link.clone()
            }
        };
        let best = self
            .select_chain
            .best_chain()
            .await
            .map_err(|error| BabeError::SelectChain(Box::new(error)))?;
        let babe = self.clone();
        let permits = crate::rpc::concurrency::admit_runtime(ext, &self.pool, &self.runtime).await;
        // reason: a cancelled call retains its admission until the signing work ends.
        crate::blocking::run(move || {
            let _permits_guard = permits;
            babe.authorship(&best, &link)
        })
        .await
        .map_err(BabeError::Join)?
    }

    fn authorship(
        &self,
        best: &Header,
        link: &sc_consensus_babe::BabeLink<Block>,
    ) -> Result<Claims, RpcError> {
        let Ok(start) = self.client.runtime_api().current_epoch_start(best.hash()) else {
            return Err(RpcError::from(BabeError::MissingEpoch));
        };
        let epoch = {
            let changes = link.epoch_changes().shared_data();
            let Ok(Some(descriptor)) = changes.epoch_descriptor_for_child_of(
                sc_consensus_epochs::descendent_query(&*self.client),
                &best.hash(),
                best.number,
                start,
            ) else {
                return Err(RpcError::from(BabeError::MissingEpoch));
            };
            match descriptor {
                ViableEpochDescriptor::UnimportedGenesis(slot) => {
                    Epoch::genesis(link.config(), slot)
                }
                ViableEpochDescriptor::Signaled(identifier, _) => {
                    let Some(epoch) = changes.epoch(&identifier) else {
                        return Err(RpcError::from(BabeError::MissingEpoch));
                    };
                    epoch.clone()
                }
            }
        };
        let keys = &self.keystore;
        let local: Vec<(AuthorityId, usize)> = epoch
            .authorities
            .iter()
            .enumerate()
            .filter(|(_, authority)| keys.has_keys(&[(authority.0.to_raw_vec(), key_types::BABE)]))
            .map(|(index, authority)| (authority.0.clone(), index))
            .collect();
        let mut claims = Claims::new();
        if !local.is_empty() {
            let first = u64::from(epoch.start_slot);
            let Some(end) = first.checked_add(epoch.duration) else {
                return Err(RpcError::from(BabeError::SlotOverflow));
            };
            for slot in first..end {
                if let Some((claim, key)) = sc_consensus_babe::authorship::claim_slot_using_keys(
                    Slot::from(slot),
                    &epoch,
                    keys,
                    &local,
                ) {
                    let entry = claims.entry(key).or_insert(EpochAuthorship::default());
                    match claim {
                        PreDigest::Primary { 0: _ } => entry.primary.push(slot),
                        PreDigest::SecondaryPlain { 0: _ } => entry.secondary.push(slot),
                        PreDigest::SecondaryVRF { 0: _ } => entry.secondary_vrf.push(slot),
                    }
                }
            }
        }
        Ok(claims)
    }
}
