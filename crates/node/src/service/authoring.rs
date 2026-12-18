//! A proposal keeps its checked trie update until the trigger imports the signed block.

use core::time::Duration;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::{self, BoxFuture};
use sc_client_api::HeaderBackend as _;
use sc_consensus_aura::{PqAuraPair, SlotProportion, StartAuraParams};
use sc_consensus_slots::BackoffAuthoringOnFinalizedHeadLagging;
use sc_service::{Configuration, SpawnTaskHandle};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::prepare;
use sp_consensus::{DisableProofRecording, Environment, Proposal, Proposer};
use stp_shield::ShieldKeystorePtr;

use crate::prepared::{Handoff, RuntimeCalls};
use crate::service::consensus::Consensus;
use crate::service::{Client, TransactionPool, engines};

pub(crate) struct Builder {
    factory:
        sc_basic_authorship::ProposerFactory<TransactionPool, RuntimeCalls, DisableProofRecording>,
    backend: Arc<prepare::Backend>,
    spawn: SpawnTaskHandle,
    handoff: Handoff,
}

pub(crate) struct Authoring<'service> {
    pub config: &'service Configuration,
    pub client: &'service Arc<Client>,
    pub store: &'service Arc<shukuzo_store::Store>,
    pub pool: &'service Arc<TransactionPool>,
    pub consensus: &'service Consensus,
    pub spawn: SpawnTaskHandle,
}

impl Authoring<'_> {
    #[expect(clippy::result_large_err, reason = "the service uses the SDK error type")]
    pub(crate) fn builder(
        &self,
        shield: ShieldKeystorePtr,
    ) -> Result<(Builder, Consensus, Handoff), sc_service::Error> {
        let calls = RuntimeCalls::try_new(
            crate::service::client_config(self.config, self.store.chain()),
            self.store,
            Arc::clone(self.client),
        )?;
        let backend = calls.backend();
        let factory = sc_basic_authorship::ProposerFactory::new(
            self.spawn.clone(),
            calls,
            Arc::clone(self.pool),
            self.config.prometheus_registry(),
            None,
            shield,
        );
        let handoff = Handoff::default();
        let import = self.consensus.authoring(Arc::clone(&handoff));
        Ok((
            Builder { factory, backend, spawn: self.spawn.clone(), handoff: Arc::clone(&handoff) },
            import,
            handoff,
        ))
    }

    #[expect(clippy::result_large_err, reason = "the service uses the SDK error type")]
    pub(crate) fn aura(
        &self,
        sync: Arc<sc_network_sync::SyncingService<Block>>,
        keystore: sp_keystore::KeystorePtr,
    ) -> Result<Trigger, sc_service::Error> {
        let shield: ShieldKeystorePtr = Arc::new(stc_shield::MemoryShieldKeystore::new());
        let slot_duration = if self.client.info().finalized_state.is_none() {
            // A fresh warp sync has the chain's code but no committed state.
            self.store
                .chain()
                .code()
                .aura_slot_duration()
                .map_err(|error| sc_service::Error::Application(Box::new(error)))?
        } else {
            sc_consensus_aura::slot_duration(&**self.client)?
        };
        let (proposer_factory, block_import, handoff) = self.builder(Arc::clone(&shield))?;
        let rotation = Arc::clone(&shield);
        let run = sc_consensus_aura::start_aura::<PqAuraPair, Block, _, _, _, _, _, _, _, _, _>(
            StartAuraParams {
                slot_duration,
                client: Arc::clone(self.client),
                select_chain: sc_consensus::LongestChain::new(Arc::clone(self.store)),
                block_import,
                proposer_factory,
                sync_oracle: Arc::clone(&sync),
                justification_sync_link: sync,
                create_inherent_data_providers: move |_, ()| {
                    let shield = Arc::clone(&shield);
                    async move {
                        let (slot, timestamp) = engines::inherent_data(slot_duration)?;
                        Ok((slot, timestamp, stc_shield::InherentDataProvider::new(shield)))
                    }
                },
                force_authoring: self.config.force_authoring,
                backoff_authoring_blocks: Some(BackoffAuthoringOnFinalizedHeadLagging {
                    unfinalized_slack: 6,
                    ..Default::default()
                }),
                keystore,
                block_proposal_slot_portion: SlotProportion::new(2.0 / 3.0),
                max_block_proposal_slot_portion: None,
                telemetry: None,
                compatibility_mode: sc_consensus_aura::CompatibilityMode::None,
            },
        )?;
        stc_shield::spawn_key_rotation_on_own_import(
            &self.spawn,
            Arc::clone(self.client),
            rotation,
        );
        Ok(Trigger { run: run.boxed(), handoff })
    }
}

impl Environment<Block> for Builder {
    type Error = sp_blockchain::Error;
    type Proposer = Building;
    type CreateProposer = future::Ready<Result<Building, Self::Error>>;

    fn init(&mut self, parent_header: &Header) -> Self::CreateProposer {
        let Ok(mut guard) = Arc::clone(&self.handoff).try_lock_owned() else {
            return future::ready(Err(sp_blockchain::Error::Backend(String::from(
                "the previous proposal is still draining",
            ))));
        };
        // A signing failure can leave the last proposal unclaimed.
        *guard = None;
        let proposer = self.factory.init(parent_header).into_inner();
        let backend = Arc::clone(&self.backend);
        let spawn = self.spawn.clone();
        future::ready(proposer.map(|proposer| Building { proposer, backend, spawn, guard }))
    }
}

pub(crate) struct Building {
    proposer:
        sc_basic_authorship::Proposer<Block, RuntimeCalls, TransactionPool, DisableProofRecording>,
    backend: Arc<prepare::Backend>,
    spawn: SpawnTaskHandle,
    guard: tokio::sync::OwnedMutexGuard<crate::prepared::Proposal>,
}

impl Proposer<Block> for Building {
    type Error = sp_blockchain::Error;
    type ProofRecording = DisableProofRecording;
    type Proof = ();
    type Proposal = BoxFuture<'static, Result<Proposal<Block, ()>, Self::Error>>;

    fn propose(
        self,
        inherent_data: sp_inherents::InherentData,
        inherent_digests: sp_runtime::Digest,
        max_duration: Duration,
        block_size_limit: Option<usize>,
    ) -> Self::Proposal {
        let Self { proposer, backend, spawn, guard } = self;
        let (send, receive) = futures::channel::oneshot::channel();
        // The SDK spawns a blocking job. A slot timeout drops only its receiver, so the
        // scope and the exclusive right to use this backend must follow the job.
        spawn.spawn("block-proposal", None, async move {
            let proposal = async {
                let scope = backend.scope();
                let block = proposer
                    .propose(inherent_data, inherent_digests, max_duration, block_size_limit)
                    .await?;
                let prepared = scope
                    .finish()
                    .map_err(|error| sp_blockchain::Error::Application(Box::new(error)))?;
                Ok::<_, Self::Error>((block, prepared))
            }
            .await;
            // reason: a timed-out slot has no receiver and must leave no proposal.
            send.send((guard, proposal)).unwrap_or(());
        });
        async move {
            let (mut handoff, result) = receive.await?;
            let (proposal, prepared) = result?;
            *handoff = Some((proposal.block.header.hash(), prepared));
            Ok(proposal)
        }
        .boxed()
    }
}

pub(crate) struct Trigger {
    pub run: BoxFuture<'static, ()>,
    pub handoff: Handoff,
}

impl Trigger {
    pub(crate) fn spawn(
        self,
        essential: &dyn sp_core::traits::SpawnEssentialNamed,
    ) -> tokio::sync::watch::Sender<()> {
        let (stop, mut stopping) = tokio::sync::watch::channel(());
        // Import can wait on a peer's execution lock. Keep the voter on its own worker.
        essential.spawn_essential_blocking(
            "block-authoring",
            None,
            async move {
                tokio::select! {
                    biased;
                    Ok(()) = stopping.changed() => (),
                    () = self.run => return,
                }
                drop(self.handoff.lock().await.take());
                drop(stopping);
                // A deliberate stop must not signal an essential task failure.
                core::future::pending::<()>().await;
            }
            .boxed(),
        );
        stop
    }
}
