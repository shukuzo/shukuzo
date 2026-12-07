//! Live consensus and the order in which imports, finality and the voter stop.

use core::pin::Pin;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use sc_consensus::{
    BlockCheckParams, BlockImport, BlockImportParams, ImportResult, JustificationImport, Verifier,
};
use sc_service::TaskManager;
use shukuzo_core::block::Block;
use shukuzo_store::{End, Store};
use sp_core::H256;
use sp_core::traits::{SpawnEssentialNamed, SpawnNamed};

use crate::service::engines::{EngineError, Engines, Selection};
use crate::service::{GrandpaBlockImport, supervised};

/// Transfers task ownership to the voter, which drops itself before stopping the network.
///
/// Calling this sends the request immediately. Acknowledgement waits for the current voter poll
/// and its future's drop; dropping the returned wait does not cancel the request.
pub type Shutdown = Box<
    dyn FnOnce(TaskManager) -> BoxFuture<'static, std::io::Result<sc_service::TaskRegistry>> + Send,
>;

const CONSENSUS_REQUESTS: usize = 1;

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

/// Requests to live consensus through bounded block-import and finality channels.
#[derive(Clone)]
pub struct Consensus {
    requests: tokio::sync::mpsc::Sender<ConsensusRequest>,
    finality: tokio::sync::mpsc::Sender<FinalityRequest>,
    state: tokio::sync::watch::Receiver<Arc<ConsensusMode>>,
    best: tokio::sync::watch::Receiver<(H256, u32)>,
    received: Option<Arc<shukuzo_store::execution::Completed>>,
    #[expect(
        clippy::disallowed_types,
        reason = "the context owns the handle that holds it, so the handle holds it weakly"
    )]
    context: std::sync::Weak<crate::prepared::RuntimeCalls>,
    /// The counts of the live engines, which the tests read.
    counts: crate::Counted,
}

impl core::fmt::Debug for Consensus {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Consensus").field("context", &self.context).finish_non_exhaustive()
    }
}

enum ConsensusRequest {
    Check {
        block: BlockCheckParams<Block>,
        reply: tokio::sync::oneshot::Sender<Result<ImportResult, sp_consensus::Error>>,
    },
    Verify {
        block: Box<BlockImportParams<Block>>,
        received: Option<Arc<shukuzo_store::execution::Completed>>,
        // plainstyle-allow(erased-error): carries the answer of the SDK's `Verifier::verify`, whose error is a `String`.
        reply: tokio::sync::oneshot::Sender<Result<BlockImportParams<Block>, String>>,
    },
    Import {
        block: Box<BlockImportParams<Block>>,
        received: Option<Arc<shukuzo_store::execution::Completed>>,
        reply: tokio::sync::oneshot::Sender<Result<ImportResult, sp_consensus::Error>>,
    },
}

enum FinalityRequest {
    Pending(tokio::sync::oneshot::Sender<Vec<(H256, u32)>>),
    Justification {
        hash: H256,
        number: u32,
        justification: sp_runtime::Justification,
        reply: tokio::sync::oneshot::Sender<Result<(), sp_consensus::Error>>,
    },
    /// Finalizes a held block whose descendant's proof the store verified.
    Ancestor {
        hash: H256,
        reply: tokio::sync::oneshot::Sender<Result<(), sp_consensus::Error>>,
    },
}

enum ConsensusReply {
    Import {
        reply: tokio::sync::oneshot::Sender<Result<ImportResult, sp_consensus::Error>>,
        result: Result<ImportResult, sp_consensus::Error>,
    },
    Justification {
        reply: tokio::sync::oneshot::Sender<Result<(), sp_consensus::Error>>,
        result: Result<(), sp_consensus::Error>,
    },
}

impl ConsensusReply {
    fn send(self) {
        match self {
            Self::Import { reply, result } => {
                // reason: a dropped receiver means the caller no longer waits for the answer.
                reply.send(result).unwrap_or(());
            }
            Self::Justification { reply, result } => {
                // reason: a dropped receiver means the caller no longer waits for the answer.
                reply.send(result).unwrap_or(());
            }
        }
    }
}

impl Consensus {
    /// Finalizes held block `hash`, an ancestor of a block whose proof the store verified, after
    /// every import and justification before it.
    pub(crate) async fn finalize(&self, hash: &H256) -> Result<(), sp_consensus::Error> {
        let (reply, result) = tokio::sync::oneshot::channel();
        let sent = self.finality.send(FinalityRequest::Ancestor { hash: *hash, reply }).await;
        let Ok(()) = sent else { return Err(closed()) };
        let Ok(answer) = result.await else { return Err(closed()) };
        answer
    }

    /// Reads the owner's selection without constructing consensus or admitting SDK work.
    pub fn state(&self) -> tokio::sync::watch::Receiver<Arc<ConsensusMode>> {
        self.state.clone()
    }

    /// Follows the best block, hash and number, as live consensus publishes each block an import
    /// or a store change moves it to.
    pub(crate) fn best(&self) -> tokio::sync::watch::Receiver<(H256, u32)> {
        self.best.clone()
    }

    /// The table a copy of this handle reads the engines' counts from: this one's, under test.
    fn shared_counts(&self) -> crate::Counted {
        cfg_select! {
            test => self.counts.clone(),
            _ => {
                let _ = (&self.counts,);
            }
        }
    }

    pub(crate) fn receiving(&self, completed: Arc<shukuzo_store::execution::Completed>) -> Self {
        Self {
            requests: self.requests.clone(),
            finality: self.finality.clone(),
            state: self.state.clone(),
            best: self.best.clone(),
            received: Some(completed),
            #[expect(
                clippy::disallowed_types,
                reason = "the copy holds the context as weakly as the handle it copies"
            )]
            context: std::sync::Weak::<crate::prepared::RuntimeCalls>::clone(&self.context),
            counts: self.shared_counts(),
        }
    }
}

/// Transfers GRANDPA's stop request and completion to the live consensus receiver once.
pub struct Voter {
    register: tokio::sync::oneshot::Sender<VoterControl>,
}

impl core::fmt::Debug for Voter {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Voter").finish_non_exhaustive()
    }
}

struct VoterControl {
    stop: tokio::sync::oneshot::Sender<()>,
    stopped: tokio::sync::oneshot::Receiver<Result<(), sc_service::Error>>,
}

#[clippy::has_significant_drop]
struct Voting {
    future: Option<BoxFuture<'static, ()>>,
    ended: Option<tokio::sync::oneshot::Sender<Result<(), sc_service::Error>>>,
}

impl Future for Voting {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut core::task::Context<'_>) -> core::task::Poll<()> {
        let voting = self.get_mut();
        // reason: construction supplies the future until it returns Ready or is dropped.
        let ready = voting.future.as_mut().expect("a pending voter is present").as_mut().poll(cx);
        if ready.is_ready() {
            drop(voting.future.take());
            if let Some(ended) = voting.ended.take() {
                // reason: a dropped receiver means live consensus no longer waits for the end.
                ended
                    .send(Err(sc_service::Error::Other(String::from(
                        "GRANDPA ended before live consensus stopped",
                    ))))
                    .unwrap_or(());
            }
        }
        ready
    }
}

impl Drop for Voting {
    fn drop(&mut self) {
        self.future = None;
        if let Some(ended) = self.ended.take() {
            // reason: a dropped receiver means live consensus no longer waits for the end.
            ended.send(Ok(())).unwrap_or(());
        }
    }
}

impl Voter {
    /// Starts GRANDPA inside the live consensus lifetime and returns its orderly shutdown.
    pub fn start(
        self,
        essential: &dyn SpawnEssentialNamed,
        future: BoxFuture<'static, ()>,
    ) -> Shutdown {
        let (stop, stopping) = tokio::sync::oneshot::channel();
        let (ended, stopped) = tokio::sync::oneshot::channel();
        drop(self.register.send(VoterControl { stop, stopped }));
        let mut voting = Voting { future: Some(future), ended: Some(ended) };
        spawn_voter(
            essential,
            async move {
                tokio::select! {
                    biased;
                    _ = stopping => {
                        drop(voting);
                        // reason: stopping live consensus deliberately keeps the SDK task alive
                        // until the normal shutdown drops it and then its network.
                        core::future::pending::<()>().await;
                    }
                    () = &mut voting => {}
                }
            }
            .boxed(),
        )
    }
}

/// Reasons the live consensus worker ends with a failure.
#[derive(Debug)]
enum ConsensusError {
    /// The GRANDPA voter refused to stop before a hard fork was crossed.
    StopVoter(Box<sc_service::Error>),
    /// The store failed; the inner error says why.
    Store(shukuzo_store::StoreError),
    /// The GRANDPA voter ended without reporting its stop.
    VoterClosed,
}

impl core::fmt::Display for ConsensusError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match *self {
            Self::StopVoter(_) => f.write_str("stop GRANDPA before crossing a hard fork"),
            Self::Store(_) => f.write_str("live consensus failed in the store"),
            Self::VoterClosed => f.write_str("GRANDPA voter ended without reporting its stop"),
        }
    }
}

impl core::error::Error for ConsensusError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::StopVoter(source) => Some(source.as_ref()),
            Self::Store(source) => Some(source),
            Self::VoterClosed => None,
        }
    }
}

impl From<shukuzo_store::StoreError> for ConsensusError {
    fn from(source: shukuzo_store::StoreError) -> Self {
        Self::Store(source)
    }
}

/// The channel ends the live consensus task reads.
struct Receivers {
    /// Block import and authoring requests.
    requests: tokio::sync::mpsc::Receiver<ConsensusRequest>,
    /// Finality requests.
    finality: tokio::sync::mpsc::Receiver<FinalityRequest>,
    /// The GRANDPA voter's registration.
    registering: tokio::sync::oneshot::Receiver<VoterControl>,
}

/// The consensus state the live consensus task publishes, and the best block it was taken at.
struct Publishing {
    /// The best block of the state last published, which the network announces to its peers.
    best: tokio::sync::watch::Sender<(H256, u32)>,
    /// The channel the state is published on.
    published: tokio::sync::watch::Sender<Arc<ConsensusMode>>,
}

/// Runs consensus over `store`, publishing its state on `publishing`.
async fn live(
    store: Arc<Store>,
    mut engines: Engines,
    mut grandpa: GrandpaBlockImport,
    receivers: Receivers,
    publishing: Publishing,
) -> Result<(), ConsensusError> {
    let Publishing { best, published } = publishing;
    let Receivers { requests: mut receiving, mut finality, registering } = receivers;
    let mut registration = Some(registering);
    let mut voter = None;
    let mut reply = None;
    let crossing = loop {
        // reason: an end returned here is already the store's recorded result.
        let Ok(changed) = store.changed() else { break None };
        engines.publish(&store, &best, &published, Selection::Imported)?;
        let importing = match store.crossing()? {
            Some(core::ops::ControlFlow::Break(_)) => false,
            Some(core::ops::ControlFlow::Continue(crossing)) => break Some(crossing),
            None => true,
        };
        if let Some(reply) = reply.take() {
            ConsensusReply::send(reply);
        }
        tokio::select! {
            biased;
            registered = async {
                match &mut registration {
                    Some(pending) => pending.await,
                    None => core::future::pending().await,
                }
            } => {
                registration = None;
                voter = registered.ok();
            }
            waited = changed => {
                if waited.is_err() {
                    break None;
                }
            }
            incoming = receiving.recv(), if importing => {
                let Some(received) = incoming else {
                    break None;
                };
                reply = request(&store, &mut engines, &published, &best, received).await?;
            }
            request = finality.recv() => {
                let Some(request) = request else {
                    break None;
                };
                reply = finality_request(&mut grandpa, &engines, request).await;
            }
        }
    };
    drop((receiving, finality));
    stop_voter(registration, voter).await?;
    drop((engines, grandpa));
    if let Some((set, block)) = crossing {
        let _import_guard = store.import_lock().write();
        store.cross()?;
        let _ = store.end(End::Crossed { set, block });
    }
    if let Some(reply) = reply {
        reply.send();
    }
    core::future::pending::<()>().await;
    Ok(())
}

/// Stops the voter that registered, or that registers before `registration` closes, and waits for
/// it to end.
async fn stop_voter(
    registration: Option<tokio::sync::oneshot::Receiver<VoterControl>>,
    mut voter: Option<VoterControl>,
) -> Result<(), ConsensusError> {
    if let Some(mut registered) = registration {
        // reason: closing refuses later starts while retaining a voter already registered.
        registered.close();
        if let Ok(control) = registered.try_recv() {
            voter = Some(control);
        }
    }
    if let Some(VoterControl { stop, stopped }) = voter {
        // reason: a stopped voter has already ended, so nothing is left to stop.
        stop.send(()).unwrap_or(());
        let Ok(stopped) = stopped.await else { return Err(ConsensusError::VoterClosed) };
        stopped.map_err(|error| ConsensusError::StopVoter(Box::new(error)))?;
    }
    Ok(())
}

fn closed() -> sp_consensus::Error {
    sp_consensus::Error::ClientImport(String::from("the live consensus importer has stopped"))
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Consensus {
    type Error = sp_consensus::Error;

    async fn check_block(
        &self,
        block: BlockCheckParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        let (reply, result) = tokio::sync::oneshot::channel();
        let sent = self.requests.send(ConsensusRequest::Check { block, reply }).await;
        let Ok(()) = sent else { return Err(closed()) };
        let Ok(answer) = result.await else { return Err(closed()) };
        answer
    }

    async fn import_block(
        &self,
        block: BlockImportParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        let (reply, result) = tokio::sync::oneshot::channel();
        let sent = self
            .requests
            .send(ConsensusRequest::Import {
                block: Box::new(block),
                received: self.received.clone(),
                reply,
            })
            .await;
        let Ok(()) = sent else { return Err(closed()) };
        let Ok(answer) = result.await else { return Err(closed()) };
        answer
    }
}

#[jsonrpsee::core::async_trait]
impl Verifier<Block> for Consensus {
    async fn verify(
        &self,
        block: BlockImportParams<Block>,
        // plainstyle-allow(erased-error): the SDK's `Verifier::verify` returns a `String` error.
    ) -> Result<BlockImportParams<Block>, String> {
        let (reply, result) = tokio::sync::oneshot::channel();
        let sent = self
            .requests
            .send(ConsensusRequest::Verify {
                block: Box::new(block),
                received: self.received.clone(),
                reply,
            })
            .await;
        let Ok(()) = sent else { return Err(format!("{}", closed())) };
        let Ok(answer) = result.await else { return Err(format!("{}", closed())) };
        answer
    }
}

#[jsonrpsee::core::async_trait]
impl JustificationImport<Block> for Consensus {
    type Error = sp_consensus::Error;

    async fn on_start(&mut self) -> Vec<(H256, u32)> {
        let (reply, result) = tokio::sync::oneshot::channel();
        if self.finality.send(FinalityRequest::Pending(reply)).await.is_err() {
            return Vec::new();
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "the SDK's on_start returns a list without an error; a dropped importer requests no justifications"
        )]
        result.await.unwrap_or_default()
    }

    async fn import_justification(
        &mut self,
        hash: H256,
        number: u32,
        justification: sp_runtime::Justification,
    ) -> Result<(), Self::Error> {
        let (reply, result) = tokio::sync::oneshot::channel();
        let sent = self
            .finality
            .send(FinalityRequest::Justification { hash, number, justification, reply })
            .await;
        let Ok(()) = sent else { return Err(closed()) };
        let Ok(answer) = result.await else { return Err(closed()) };
        answer
    }
}

async fn request(
    store: &Store,
    engines: &mut Engines,
    published: &tokio::sync::watch::Sender<Arc<ConsensusMode>>,
    best: &tokio::sync::watch::Sender<(H256, u32)>,
    request: ConsensusRequest,
) -> Result<Option<ConsensusReply>, shukuzo_store::StoreError> {
    match request {
        ConsensusRequest::Check { block, reply } => {
            // reason: a dropped receiver means the caller no longer waits for the answer.
            reply.send(engines.check_block(block).await).unwrap_or(());
        }
        ConsensusRequest::Verify { block, received, reply } => {
            let engines = match received {
                Some(completed) => engines.receiving(completed),
                None => engines.clone(),
            };
            // reason: a dropped receiver means the caller no longer waits for the answer.
            reply.send(engines.verify(*block).await).unwrap_or(());
        }
        ConsensusRequest::Import { block, received, reply } => {
            let with_state = block.with_state();
            let imported = match received {
                Some(completed) => engines.receiving(completed).import_block(*block).await,
                None => engines.import_block(*block).await,
            };
            if let Ok(ImportResult::Imported(aux)) = &imported
                && (with_state || aux.is_new_best)
            {
                let selection = if with_state { Selection::Restored } else { Selection::Imported };
                engines.publish(store, best, published, selection)?;
            }
            return Ok(Some(ConsensusReply::Import { reply, result: imported }));
        }
    }
    Ok(None)
}

async fn finality_request(
    grandpa: &mut GrandpaBlockImport,
    engines: &Engines,
    request: FinalityRequest,
) -> Option<ConsensusReply> {
    match request {
        FinalityRequest::Ancestor { hash, reply } => {
            // reason: a dropped receiver means the caller no longer waits for the answer.
            reply.send(engines.finalize(&hash)).unwrap_or(());
            None
        }
        FinalityRequest::Pending(reply) => {
            // reason: a dropped receiver means the caller no longer waits for the answer.
            reply.send(grandpa.on_start().await).unwrap_or(());
            None
        }
        FinalityRequest::Justification { hash, number, justification, reply } => {
            Some(ConsensusReply::Justification {
                reply,
                result: JustificationImport::import_justification(
                    grandpa,
                    hash,
                    number,
                    justification,
                )
                .await,
            })
        }
    }
}

/// Restores the engines' live state and starts the live-consensus task over them, returning the
/// handle that reaches it and the voter's registration.
pub(crate) fn start(
    spawn: &dyn SpawnNamed,
    store: &Arc<Store>,
    mut engines: Engines,
    grandpa: GrandpaBlockImport,
) -> Result<(Consensus, Voter), EngineError> {
    let context = engines.importer().context();
    let (requests, receiving) = tokio::sync::mpsc::channel(CONSENSUS_REQUESTS);
    let (finality, finalizing) = tokio::sync::mpsc::channel(CONSENSUS_REQUESTS);
    let (register, registered) = tokio::sync::oneshot::channel();
    let (head, restored) = engines.initial(store)?;
    let (published, state) = tokio::sync::watch::channel(restored);
    let (best, announced) = tokio::sync::watch::channel(head);
    let consensus = Consensus {
        requests,
        finality,
        state,
        best: announced,
        received: None,
        context,
        counts: engines.shared_counts(),
    };
    spawn.spawn_blocking(
        "live-consensus",
        Some("block-import"),
        supervised(
            Arc::downgrade(store),
            "live-consensus",
            live(
                Arc::clone(store),
                engines,
                grandpa,
                Receivers { requests: receiving, finality: finalizing, registering: registered },
                Publishing { best, published },
            ),
        )
        .boxed(),
    );
    Ok((consensus, Voter { register }))
}

/// The SDK task name shared by spawning and the shutdown wait.
pub const GRANDPA_VOTER: &str = "grandpa-voter";

// reason: SDK task cancellation is simultaneous; a voter poll already under way can observe
// its gossip network ending before it next polls the manager's exit. A normal stop waits for
// the voter future to drop before cancelling the network tasks.
pub(crate) fn spawn_voter(
    essential: &dyn SpawnEssentialNamed,
    mut voter: BoxFuture<'static, ()>,
) -> Shutdown {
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
            drop(voter);
            let manager = match manager {
                Some(manager) => Some(manager),
                None => {
                    // A request sent during the final voter poll is queued here. Closing after
                    // the voter drops makes a later sender consume its manager in the same order.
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
        Ok(()) => async move { stopped.await.map_err(std::io::Error::other) }.boxed(),
        // reason: the receiver drops after the voter, so a failed send also establishes order.
        Err(manager) => futures::future::ready(Ok(manager.into_task_registry())).boxed(),
    })
}

#[cfg(test)]
mod tests;
