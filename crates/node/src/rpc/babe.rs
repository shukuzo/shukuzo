use std::collections::BTreeMap;
use std::sync::Arc;

use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::{ErrorCode, ErrorObjectOwned};
use jsonrpsee::{Extensions, RpcModule};
use sc_consensus::LongestChain;
use sc_consensus_babe::Epoch;
use sc_consensus_epochs::ViableEpochDescriptor;
use serde::Serialize;
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use sp_api::ProvideRuntimeApi as _;
use sp_consensus::SelectChain as _;
use sp_consensus_babe::digests::PreDigest;
use sp_consensus_babe::{AuthorityId, BabeApi as _, Slot};
use sp_core::crypto::{ByteArray as _, key_types};
use sp_keystore::KeystorePtr;
use tokio::sync::watch;

use crate::service::Client;
use crate::service::consensus::ConsensusMode;

type Claims = BTreeMap<AuthorityId, EpochAuthorship>;

/// Reasons `babe_epochAuthorship` fails.
#[derive(Debug)]
enum BabeError {
    /// The epoch data could not be read.
    MissingEpoch,
    /// The best chain could not be selected.
    SelectChain(Box<sp_consensus::Error>),
    /// The slot range of the epoch overflows `u64`.
    SlotOverflow,
    /// The caller was refused by the unsafe RPC policy.
    Unsafe(sc_rpc_api::UnsafeRpcError),
    /// The method is called on a chain that BABE does not author.
    UnsupportedConsensus,
}

impl From<BabeError> for ErrorObjectOwned {
    fn from(failure: BabeError) -> Self {
        match failure {
            BabeError::MissingEpoch => Self::owned(9002, "Failed to fetch epoch data", None::<()>),
            BabeError::SelectChain(source) => Self::owned(9001, format!("{source}"), None::<()>),
            BabeError::SlotOverflow => {
                Self::owned(9004, "babe_epochAuthorship epoch slot range overflows u64", None::<()>)
            }
            BabeError::Unsafe(source) => Self::from(source),
            BabeError::UnsupportedConsensus => Self::from(ErrorCode::MethodNotFound),
        }
    }
}

pub(crate) fn module(
    client: Arc<Client>,
    store: Arc<Store>,
    keystore: KeystorePtr,
    consensus: watch::Receiver<Arc<ConsensusMode>>,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let select_chain = LongestChain::new(Arc::clone(&store));
    let mut module = RpcModule::new(Babe { client, store, select_chain, keystore, consensus });
    let _ = module
        .register_method("babe_epochAuthorship", |_, context, ext| context.epoch_authorship(ext))?;
    Ok(module.remove_context())
}

struct Babe {
    client: Arc<Client>,
    store: Arc<Store>,
    select_chain: LongestChain<Store, Block>,
    keystore: KeystorePtr,
    consensus: watch::Receiver<Arc<ConsensusMode>>,
}

#[derive(Clone, Serialize)]
struct EpochAuthorship {
    primary: Vec<u64>,
    secondary: Vec<u64>,
    secondary_vrf: Vec<u64>,
}

impl Babe {
    fn current_epoch(&self, link: &sc_consensus_babe::BabeLink<Block>) -> Result<Epoch, BabeError> {
        let best = futures::executor::block_on(self.select_chain.best_chain())
            .map_err(|error| BabeError::SelectChain(Box::new(error)))?;
        let Ok(start) = self.client.runtime_api().current_epoch_start(best.hash()) else {
            return Err(BabeError::MissingEpoch);
        };
        let changes = link.epoch_changes().shared_data();
        let Ok(Some(descriptor)) = changes.epoch_descriptor_for_child_of(
            sc_consensus_epochs::descendent_query(self.store.as_ref()),
            &best.hash(),
            best.number,
            start,
        ) else {
            return Err(BabeError::MissingEpoch);
        };
        match descriptor {
            ViableEpochDescriptor::UnimportedGenesis(slot) => {
                Ok(Epoch::genesis(link.config(), slot))
            }
            ViableEpochDescriptor::Signaled(identifier, _) => {
                changes.epoch(&identifier).cloned().ok_or(BabeError::MissingEpoch)
            }
        }
    }

    fn epoch_authorship(&self, ext: &Extensions) -> Result<Claims, BabeError> {
        let selected = Arc::clone(&*self.consensus.borrow());
        let link = match selected.as_ref() {
            ConsensusMode::Aura => return Err(BabeError::UnsupportedConsensus),
            ConsensusMode::Babe(link) => {
                sc_rpc_api::check_if_safe(ext).map_err(BabeError::Unsafe)?;
                link.clone()
            }
        };
        let epoch = self.current_epoch(&link)?;
        let local: Vec<(AuthorityId, usize)> = epoch
            .authorities
            .iter()
            .enumerate()
            .filter(|(_, authority)| {
                self.keystore.has_keys(&[(authority.0.to_raw_vec(), key_types::BABE)])
            })
            .map(|(index, authority)| (authority.0.clone(), index))
            .collect();
        let mut claims = Claims::new();
        if local.is_empty() {
            return Ok(claims);
        }
        let first = u64::from(epoch.start_slot);
        let end = first.checked_add(epoch.duration).ok_or(BabeError::SlotOverflow)?;
        for slot in first..end {
            if let Some((claim, key)) = sc_consensus_babe::authorship::claim_slot_using_keys(
                Slot::from(slot),
                &epoch,
                &self.keystore,
                &local,
            ) {
                let entry = claims.entry(key).or_insert(EpochAuthorship {
                    primary: Vec::new(),
                    secondary: Vec::new(),
                    secondary_vrf: Vec::new(),
                });
                match claim {
                    PreDigest::Primary(_) => entry.primary.push(slot),
                    PreDigest::SecondaryPlain(_) => entry.secondary.push(slot),
                    PreDigest::SecondaryVRF(_) => entry.secondary_vrf.push(slot),
                }
            }
        }
        Ok(claims)
    }
}
