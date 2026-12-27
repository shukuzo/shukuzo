//! The live importer, gated by the store's next hard fork, and the order in which the voter stops.

use core::ops::ControlFlow;
use std::borrow::Cow;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use sc_client_api::HeaderBackend as _;
use sc_consensus::{
    BlockCheckParams, BlockImport, BlockImportParams, ImportResult, JustificationImport, Verifier,
};
use sc_service::TaskManager;
use shukuzo_core::block::Block;
use shukuzo_store::{End, Store, StoreError, finality};
use sp_core::H256;
use sp_core::traits::SpawnEssentialNamed;

use crate::service::GrandpaBlockImport;
use crate::service::engines::Engines;

/// Transfers task ownership to the voter, which drains the proposer before stopping the network.
///
/// Calling this sends the request immediately. Acknowledgement waits for the current voter poll
/// and the sync engine to drop. Dropping the returned wait does not cancel the request.
pub type Shutdown = Box<
    dyn FnOnce(TaskManager) -> BoxFuture<'static, std::io::Result<sc_service::TaskRegistry>> + Send,
>;

/// The best chain's consensus mode and BABE's SDK epoch link, without a client or importer.
#[derive(Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "the state is published behind an `Arc`, so a box would add an allocation and change every caller that builds the variant"
)]
pub enum ConsensusMode {
    Aura,
    Babe(sc_consensus_babe::BabeLink<Block>),
}

/// The live importer: the engines' verification and block import and GRANDPA's justification
/// import, admitted by the store's next hard fork, and the consensus mode its imports select.
///
/// A fork ready to cross ends the store's progress with `End::Crossed` and refuses every later
/// import; the next start records the fork before any importer or voter exists. An earlier
/// authority enactment holding the fork makes a block wait while justifications still import.
#[derive(Clone)]
pub struct Consensus {
    store: Arc<Store>,
    engines: Engines,
    grandpa: GrandpaBlockImport,
    published: tokio::sync::watch::Sender<Arc<ConsensusMode>>,
    /// The state the warp target's import carries.
    received: Option<shukuzo_store::prepare::Target>,
    /// The pin receiver must outlive even an import still running on the blocking pool.
    pinning: Arc<crate::service::StartupTasks>,
}

impl Consensus {
    /// Restores the engines' live state from the store's best block.
    pub(crate) fn try_new(
        store: Arc<Store>,
        engines: Engines,
        grandpa: GrandpaBlockImport,
        pinning: Arc<crate::service::StartupTasks>,
    ) -> Result<Self, Box<sp_blockchain::Error>> {
        let (published, _) = tokio::sync::watch::channel(engines.restore(&store)?);
        Ok(Self { store, engines, grandpa, published, received: None, pinning })
    }

    /// Reads the selection without constructing consensus or admitting SDK work.
    pub fn state(&self) -> tokio::sync::watch::Receiver<Arc<ConsensusMode>> {
        self.published.subscribe()
    }

    /// The runtime calls the importer executes blocks with.
    pub(crate) fn calls(&self) -> Arc<crate::prepared::RuntimeCalls> {
        self.engines.calls()
    }

    pub(crate) fn authoring(&self, handoff: crate::prepared::Handoff) -> Self {
        let mut import = self.clone();
        import.engines.authoring(handoff);
        import
    }

    /// This importer for the warp target, whose state `target` holds.
    pub(crate) fn receiving(&self, target: shukuzo_store::prepare::Target) -> Self {
        Self {
            store: Arc::clone(&self.store),
            engines: self.engines.clone(),
            grandpa: self.grandpa.clone(),
            published: self.published.clone(),
            received: Some(target),
            pinning: Arc::clone(&self.pinning),
        }
    }

    fn engines(&self) -> Cow<'_, Engines> {
        match &self.received {
            Some(target) => Cow::Owned(self.engines.receiving(target.clone())),
            None => Cow::Borrowed(&self.engines),
        }
    }

    async fn import(
        &self,
        mut block: BlockImportParams<Block>,
    ) -> Result<ImportResult, sp_consensus::Error> {
        let with_state = block.with_state();
        // reason: GRANDPA reads the justification of no other block it imports.
        let malformed = !with_state
            && block.header.number > self.store.info().finalized_number
            && block
                .justifications
                .as_ref()
                .and_then(|proofs| proofs.get(sp_consensus_grandpa::GRANDPA_ENGINE_ID))
                .is_some_and(|proof| finality::well_formed(proof).is_err());
        if malformed {
            block.justifications = None;
        }
        let mut imported = self.engines().import_block(block).await;
        if let Ok(ImportResult::Imported(aux)) = &mut imported {
            aux.bad_justification |= malformed && aux.needs_justification;
        }
        if let Ok(ImportResult::Imported(aux)) = &imported
            && (with_state || aux.is_new_best)
        {
            let previous = Arc::clone(&*self.published.borrow());
            let selected = if with_state {
                self.engines.restore(&self.store)
            } else {
                self.engines.selected(&previous)
            };
            let selected = selected
                .map_err(|failure| sp_consensus::Error::ClientImport(format!("{failure}")))?;
            if !Arc::ptr_eq(&selected, &previous) {
                let _ = self.published.send_replace(selected);
            }
        }
        // reason: a fork this import makes ready ends the run before the reply, whatever the
        // import's result; a failed read refuses the next import.
        held(&self.store).map(|_held| ()).unwrap_or(());
        imported
    }
}

/// Whether an earlier authority enactment holds the store's next hard fork. A fork ready to cross
/// ends the store's progress and is refused.
fn held(store: &Store) -> Result<bool, StoreError> {
    let crossing = store.crossing()?;
    if let Some(ControlFlow::Continue((set, block))) = crossing {
        let _ = store.end(End::Crossed { set, block });
        return Err(StoreError::AuthoritySetExpired { block, set });
    }
    Ok(crossing.is_some())
}

/// Waits while an earlier authority enactment holds the store's next hard fork.
async fn admitted(store: &Store) -> Result<(), StoreError> {
    // Bound: each pass awaits a store change and stops once the holding enactment finishes, the fork expires, or the store ends.
    while held(store)? {
        // reason: registered before the check that follows, so the commit of the justification
        // releasing the hold wakes it.
        let changed = store.changed()?;
        if held(store)? {
            changed.await?;
        }
    }
    Ok(())
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Consensus {
    type Error = sp_consensus::Error;

    async fn check_block(
        &self,
        block: BlockCheckParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        self.engines.check_block(block).await
    }

    async fn import_block(
        &self,
        block: BlockImportParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        admitted(&self.store)
            .await
            .map_err(|failure| sp_consensus::Error::ClientImport(format!("{failure}")))?;
        shukuzo_executor::importing(self.import(block)).await
    }
}

#[jsonrpsee::core::async_trait]
impl Verifier<Block> for Consensus {
    async fn verify(
        &self,
        block: BlockImportParams<Block>,
        // plainstyle-allow(erased-error): the SDK's `Verifier::verify` returns a `String` error.
    ) -> Result<BlockImportParams<Block>, String> {
        shukuzo_executor::importing(self.engines().verify(block)).await
    }
}

#[jsonrpsee::core::async_trait]
impl JustificationImport<Block> for Consensus {
    type Error = sp_consensus::Error;

    async fn on_start(&mut self) -> Vec<(H256, u32)> {
        self.grandpa.on_start().await
    }

    async fn import_justification(
        &mut self,
        hash: H256,
        number: u32,
        justification: sp_runtime::Justification,
    ) -> Result<(), Self::Error> {
        // reason: a held fork waits for the justification that releases it.
        let _ = held(&self.store)
            .map_err(|failure| sp_consensus::Error::ClientImport(format!("{failure}")))?;
        if justification.0 == sp_consensus_grandpa::GRANDPA_ENGINE_ID {
            let _ = finality::well_formed(&justification.1)
                .map_err(|failure| sp_consensus::Error::ClientImport(format!("{failure}")))?;
        }
        let imported = JustificationImport::import_justification(
            &mut self.grandpa,
            hash,
            number,
            justification,
        )
        .await;
        // reason: a fork this justification makes ready ends the run before the reply, whatever
        // the import's result; a failed read refuses the next import.
        held(&self.store).map(|_held| ()).unwrap_or(());
        imported
    }
}

/// The SDK task name shared by spawning and the shutdown wait.
pub const GRANDPA_VOTER: &str = "grandpa-voter";

// SDK cancellation is simultaneous. Neither the voter nor the sync engine may still be
// polling its notification service when the network drops the senders.
pub(crate) fn spawn_voter(
    essential: &dyn SpawnEssentialNamed,
    trigger: Option<crate::service::authoring::Trigger>,
    mut voter: BoxFuture<'static, ()>,
    syncing: tokio::sync::watch::Sender<()>,
) -> Shutdown {
    let authoring = trigger.map(|active| active.spawn(essential));
    let (stop, mut stopping) = tokio::sync::oneshot::channel::<TaskManager>();
    let (ended, stopped) = tokio::sync::oneshot::channel();
    essential.spawn_essential_blocking(
        GRANDPA_VOTER,
        None,
        async move {
            let stopping_wait = async {
                match (&mut stopping).await {
                    Ok(manager) => manager,
                    Err(_) => core::future::pending().await,
                }
            };
            let manager = tokio::select! {
                biased;
                manager = stopping_wait => Some(manager),
                () = &mut voter => None,
            };
            if let Some(active) = authoring {
                active.send_replace(());
                active.closed().await;
            }
            drop(voter);
            syncing.send_replace(());
            syncing.closed().await;
            let manager = match manager {
                Some(manager) => Some(manager),
                None => {
                    // Closing after both drops also orders a stop sent during the final poll
                    // or after this task ends.
                    stopping.close();
                    stopping.try_recv().ok()
                }
            };
            if let Some(manager) = manager {
                // reason: a dropped receiver means no shutdown waits for the registry.
                ended.send(manager.into_task_registry()).unwrap_or(());
                // reason: a deliberate stop is not an SDK essential-task failure.
                core::future::pending::<()>().await;
            }
        }
        .boxed(),
    );
    Box::new(move |manager| match stop.send(manager) {
        // plainstyle-allow(io-error-constructor): `Shutdown` is a public type fixing `io::Result`; closing this would change its public signature or turn a lost acknowledgement into success
        Ok(()) => async move { stopped.await.map_err(std::io::Error::other) }.boxed(),
        // reason: the receiver drops after both tasks, so a failed send also establishes order.
        Err(manager) => futures::future::ready(Ok(manager.into_task_registry())).boxed(),
    })
}

#[cfg(test)]
mod tests;
