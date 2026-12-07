//! Aura and BABE engine selection, restoration and block import.

use std::sync::{Arc, OnceLock};

use parity_scale_codec::{DecodeAll as _, Encode as _};
use parking_lot::Mutex;
use sc_client_api::HeaderBackend as _;
use sc_consensus::{
    BlockCheckParams, BlockImport, BlockImportParams, ImportResult, LongestChain, StateAction,
    StorageChanges, Verifier,
};
use sc_consensus_aura::{BuildVerifierParams, CheckForEquivocation, CompatibilityMode};
use sc_consensus_babe::{BabeBlockImport, BabeVerifier};
use sc_executor::error::WasmError;
use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_transaction_pool_api::OffchainTransactionPoolFactory;
use shukuzo_core::block::Block;
use shukuzo_executor::Executor;
use shukuzo_store::Store;
use shukuzo_store::runtime::HostFunctions;
use sp_api::{ApiExt as _, ProvideRuntimeApi as _};
use sp_consensus_aura::sr25519;
use sp_consensus_babe::{BABE_ENGINE_ID, BabeApi, BabeConfiguration};
use sp_core::H256;
use sp_runtime::DigestItem;
use sp_runtime::traits::Header as _;
use sp_storage::well_known_keys::CODE;

use crate::service::{Client, ConsensusMode, Import, TransactionPool};

/// Where the engines' published consensus selection comes from.
#[derive(Clone, Copy)]
pub(crate) enum Selection {
    /// The verified state of a state import, which BABE restores.
    Restored,
    /// The best block the importer holds.
    Imported,
}

/// The Aura and BABE verifiers and block imports of Subtensor's import queue.
///
/// Each is selected by the header's pre-runtime digest; live BABE is restored from verified state,
/// otherwise built at the first BABE header.
#[derive(Clone)]
pub struct Engines {
    client: Arc<Client>,
    executor: Executor<HostFunctions>,
    select_chain: LongestChain<Store, Block>,
    grandpa: Import,
    offchain_tx_pool_factory: OffchainTransactionPoolFactory<Block>,
    aura: Arc<dyn Verifier<Block>>,
    babe: Arc<Babes>,
    /// The completed reception one warp target import carries, bound to its header's hash.
    received: Option<Arc<shukuzo_store::execution::Completed>>,
    /// The BABE engines these engines built and selected, which the tests count.
    counts: crate::Counted,
}

struct Babe {
    verifier: Box<dyn Verifier<Block>>,
    block_import: BabeBlockImport<Block, Client, Import>,
    state: Arc<ConsensusMode>,
}

/// BABE's verifiers and block imports. A peer's header chooses only which imported parent's state
/// BABE's configuration is read from, so one is built per distinct configuration, keyed by its
/// encoding, however many headers name it; the live chain's is restored from verified state or
/// selected after import.
struct Babes {
    #[expect(
        clippy::disallowed_types,
        reason = "the live chain's engine is selected at its first BABE header, after the importer exists"
    )]
    chain: OnceLock<Arc<Babe>>,
    built: Mutex<Built>,
}

/// BABE's engines by the encoding of the configuration they were built under.
type Built = std::collections::HashMap<
    Vec<u8>,
    Arc<Babe>,
    core::hash::BuildHasherDefault<std::hash::DefaultHasher>,
>;

/// Reasons a consensus engine is not built or restored.
#[derive(Debug)]
pub(crate) enum EngineError {
    /// A blockchain call of the SDK client failed.
    CallClient(Box<sp_blockchain::Error>),
    /// `BabeApi_configuration` failed in the received state's runtime.
    CallRuntime(Box<sc_executor::error::Error>),
    /// A runtime API call failed.
    CallRuntimeApi(Box<sp_api::ApiError>),
    /// The received state's `:code` does not decompress to a runtime.
    DecompressCode(WasmError),
    /// The runtime authors no BABE blocks under the configuration it answered.
    InvalidBabeConfiguration {
        /// The slot duration, in milliseconds.
        slot_duration: u64,
        /// The epoch length, in slots.
        epoch_length: u64,
        /// The number of authorities.
        authorities: usize,
    },
    /// The BABE configuration the received state's runtime answered does not decode.
    MalformedConfiguration(parity_scale_codec::Error),
    /// The received state has no `:code`.
    MissingCode,
    /// The state import of `hash` carries no received state.
    MissingReceivedState {
        /// The imported block.
        hash: H256,
    },
    /// The received state refused to read its `:code`; its message is attached, the only form
    /// the state's backend gives it in.
    ReadCode(String),
    /// The client holds no header of the consensus head `hash`.
    UnknownHead {
        /// The head's hash.
        hash: H256,
    },
}

impl From<Box<sp_blockchain::Error>> for EngineError {
    fn from(source: Box<sp_blockchain::Error>) -> Self {
        Self::CallClient(source)
    }
}

impl From<Box<sp_api::ApiError>> for EngineError {
    fn from(source: Box<sp_api::ApiError>) -> Self {
        Self::CallRuntimeApi(source)
    }
}

/// The SDK client's error for `failure`, as the SDK's own engines and executor report it: the
/// block import and the verifiers read this form.
pub(crate) fn client_error(failure: EngineError) -> sp_blockchain::Error {
    match failure {
        EngineError::CallClient(source) => *source,
        EngineError::CallRuntime(source) => sp_blockchain::Error::Application(source),
        EngineError::CallRuntimeApi(source) => sp_blockchain::Error::RuntimeApiError(*source),
        EngineError::DecompressCode(source) => sp_blockchain::Error::Application(Box::new(source)),
        EngineError::InvalidBabeConfiguration { slot_duration, epoch_length, authorities } => {
            sp_blockchain::Error::Consensus(sp_consensus::Error::Other(Box::<
                dyn core::error::Error + Send + Sync,
            >::from(
                format!(
                "the runtime authors no BABE blocks: slot duration {slot_duration} ms, epoch \
                     length {epoch_length} slots, {authorities} authorities"
            )
            )))
        }
        EngineError::MalformedConfiguration(source) => {
            sp_blockchain::Error::CallResultDecode("failed to decode BABE configuration", source)
        }
        EngineError::MissingCode => sp_blockchain::Error::Backend(String::from(
            "BabeApi_configuration over a state without :code",
        )),
        EngineError::MissingReceivedState { hash } => sp_blockchain::Error::Backend(format!(
            "the state import of {hash:#x} carries no received state"
        )),
        EngineError::ReadCode(message) => sp_blockchain::Error::Storage(message),
        EngineError::UnknownHead { hash } => {
            sp_blockchain::Error::UnknownBlock(format!("consensus head {hash:#x}"))
        }
    }
}

/// `config` if the runtime that answered it authors BABE blocks: a slot and an epoch that last,
/// and authorities to author them. Subtensor's runtime answers BABE's configuration with zero
/// durations and no authorities before it does, and a header naming BABE there is no BABE block.
fn authoring(config: BabeConfiguration) -> Result<BabeConfiguration, EngineError> {
    if config.slot_duration == 0 || config.epoch_length == 0 || config.authorities.is_empty() {
        return Err(EngineError::InvalidBabeConfiguration {
            slot_duration: config.slot_duration,
            epoch_length: config.epoch_length,
            authorities: config.authorities.len(),
        });
    }
    Ok(config)
}

impl Engines {
    /// Adds `amount` to the count of `site`, which the tests read through the consensus.
    fn count(&self, site: crate::probe::Site, amount: usize) {
        cfg_select! {
            test => self.counts.count(site, amount),
            _ => {
                let _ = (&self.counts, site, amount);
            }
        }
    }

    /// The table the consensus reads these engines' counts from: theirs, under test.
    pub(crate) fn shared_counts(&self) -> crate::Counted {
        cfg_select! {
            test => self.counts.clone(),
            _ => {
                let _ = (&self.counts,);
            }
        }
    }

    /// Finalizes `hash` through the client without a justification of its own: the block is an
    /// ancestor of a block whose proof the store verified under the set in force.
    pub(crate) fn finalize(&self, hash: &H256) -> Result<(), sp_consensus::Error> {
        sc_client_api::Finalizer::finalize_block(&*self.client, *hash, None, true)
            .map_err(|error| sp_consensus::Error::Other(Box::new(error)))
    }

    pub(crate) const fn importer(&self) -> &Import {
        &self.grandpa
    }

    pub(crate) fn initial(
        &mut self,
        store: &Store,
    ) -> Result<((H256, u32), Arc<ConsensusMode>), EngineError> {
        let _import_guard = store.import_lock().read();
        let info = self.client.info();
        Ok(((info.best_hash, info.best_number), self.restore()?))
    }

    fn babe_configuration(&self) -> Result<Option<BabeConfiguration>, EngineError> {
        let info = self.client.info();
        if info.finalized_state.is_none() {
            return Ok(None);
        }
        let head = self.client.header(info.best_hash).map_err(Box::new)?;
        let Some(header) = head else {
            return Err(EngineError::UnknownHead { hash: info.best_hash });
        };
        if !is_babe_digest(&header)
            || self
                .client
                .runtime_api()
                .api_version::<dyn BabeApi<Block>>(info.best_hash)
                .map_err(Box::new)?
                .is_none()
        {
            return Ok(None);
        }
        let config = sc_consensus_babe::configuration(&*self.client).map_err(Box::new)?;
        if config.slot_duration == 0 && config.epoch_length == 0 && config.authorities.is_empty() {
            return Ok(None);
        }
        Ok(Some(authoring(config)?))
    }

    fn restore(&mut self) -> Result<Arc<ConsensusMode>, EngineError> {
        let Some(config) = self.babe_configuration()? else {
            #[expect(clippy::disallowed_types, reason = "the empty cell of the `chain` field")]
            let babe = Babes { chain: OnceLock::new(), built: Mutex::new(Built::default()) };
            self.babe = Arc::new(babe);
            return Ok(Arc::new(ConsensusMode::Aura));
        };
        let (block_import, link) = sc_consensus_babe::block_import(
            config.clone(),
            self.grandpa.clone(),
            Arc::clone(&self.client),
        )
        .map_err(Box::new)?;
        let babe = Arc::new(Babe {
            verifier: self.babe_verifier(config, &link),
            block_import,
            state: Arc::new(ConsensusMode::Babe(link)),
        });
        let selected = Arc::clone(&babe.state);
        #[expect(
            clippy::disallowed_types,
            reason = "the cell holds the engine restored from verified state"
        )]
        let chain = OnceLock::from(babe);
        self.babe = Arc::new(Babes { chain, built: Mutex::new(Built::default()) });
        self.count(crate::probe::Site::BabeChained, 1);
        Ok(selected)
    }

    fn selected(&self, previous: &Arc<ConsensusMode>) -> Result<Arc<ConsensusMode>, EngineError> {
        if self.babe_configuration()?.is_some() {
            // reason: a successful BABE import or restoration selects its ordinary live engine.
            let babe = self.babe.chain.get().expect("a successful import selected the BABE engine");
            return Ok(Arc::clone(&babe.state));
        }
        Ok(match previous.as_ref() {
            ConsensusMode::Aura => Arc::clone(previous),
            ConsensusMode::Babe(_) => Arc::new(ConsensusMode::Aura),
        })
    }

    pub(crate) fn publish(
        &mut self,
        store: &Store,
        best: &tokio::sync::watch::Sender<(H256, u32)>,
        published: &tokio::sync::watch::Sender<Arc<ConsensusMode>>,
        selection: Selection,
    ) -> Result<(), shukuzo_store::StoreError> {
        let _import_guard = store.import_lock().read();
        let info = self.client.info();
        let head = (info.best_hash, info.best_number);
        // reason: a best block binds its state; closing cannot change its consensus selection.
        if matches!(selection, Selection::Imported) && *best.borrow() == head {
            return Ok(());
        }
        let previous = Arc::clone(&*published.borrow());
        let selected = match selection {
            Selection::Restored => self.restore().map_err(client_error)?,
            Selection::Imported => self.selected(&previous).map_err(client_error)?,
        };
        if !Arc::ptr_eq(&selected, &previous) {
            let _ = published.send_replace(selected);
        }
        let _ = best.send_if_modified(|announced| core::mem::replace(announced, head) != head);
        Ok(())
    }

    /// The engines of one warp target import: its received state is this call's input, so BABE's
    /// configuration and the preparation handoff read it, and BABE's import, built over this
    /// call's GRANDPA import, stays with the call.
    pub(crate) fn receiving(&self, completed: Arc<shukuzo_store::execution::Completed>) -> Self {
        #[expect(clippy::disallowed_types, reason = "the empty cell of the `chain` field")]
        let babe = Arc::new(Babes { chain: OnceLock::new(), built: Mutex::new(Built::default()) });
        Self {
            client: Arc::clone(&self.client),
            executor: self.executor.clone(),
            select_chain: self.select_chain.clone(),
            grandpa: self.grandpa.receiving(Arc::clone(&completed)),
            offchain_tx_pool_factory: self.offchain_tx_pool_factory.clone(),
            aura: Arc::clone(&self.aura),
            babe,
            received: Some(completed),
            counts: crate::Counted::default(),
        }
    }

    /// BABE's verifier and block import under the `BabeApi` configuration at the first BABE
    /// block's parent, the first state whose code authors BABE blocks, so a runtime upgrade
    /// switches engines with no release and no restart; a configuration under which no BABE block
    /// can be authored refuses the header before anything is built from it. At a warp sync's
    /// target, whose state is the only one the store will hold, the configuration is that
    /// state's, and BABE's own state import reads its epochs from it; they are kept once the
    /// client has checked that state against the header. The configuration supplies only BABE's first `Epoch`; later ones come
    /// from headers and BABE's own auxiliary data.
    fn babe(&self, block: &BlockImportParams<Block>) -> Result<Arc<Babe>, EngineError> {
        if let Some(babe) = self.babe.chain.get() {
            return Ok(Arc::clone(babe));
        }
        let config =
            if let StateAction::ApplyChanges(StorageChanges::Import(_)) = &block.state_action {
                let configuration = self.configuration(&block.post_hash())?;
                BabeConfiguration::decode_all(&mut configuration.as_slice())
                    .map_err(EngineError::MalformedConfiguration)?
            } else {
                self.client
                    .runtime_api()
                    .configuration(*block.header.parent_hash())
                    .map_err(Box::new)?
            };
        let config = authoring(config)?;
        let key = config.encode();
        if !block.with_state()
            && let Some(babe) = self.babe.built.lock().get(&key)
        {
            return Ok(Arc::clone(babe));
        }
        let (block_import, link) = sc_consensus_babe::block_import(
            config.clone(),
            self.grandpa.clone(),
            Arc::clone(&self.client),
        )
        .map_err(Box::new)?;
        let babe = Arc::new(Babe {
            verifier: self.babe_verifier(config, &link),
            block_import,
            state: Arc::new(ConsensusMode::Babe(link)),
        });
        if block.with_state() {
            return Ok(babe);
        }
        let mut built = self.babe.built.lock();
        let kept = match built.entry(key) {
            std::collections::hash_map::Entry::Occupied(kept) => kept.into_mut(),
            std::collections::hash_map::Entry::Vacant(vacant) => {
                self.count(crate::probe::Site::BabeBuilt, 1);
                vacant.insert(babe)
            }
        };
        Ok(Arc::clone(kept))
    }

    fn babe_verifier(
        &self,
        config: BabeConfiguration,
        link: &sc_consensus_babe::BabeLink<Block>,
    ) -> Box<dyn Verifier<Block>> {
        let duration = config.slot_duration();
        #[expect(
            closure_returning_async_block,
            reason = "the verifier's provider bound is `Fn` returning a future, which an async closure that borrows its capture does not satisfy"
        )]
        let verifier = BabeVerifier::new(
            Arc::clone(&self.client),
            self.select_chain.clone(),
            move |_, ()| async move { inherent_data(duration) },
            config,
            link.epoch_changes().clone(),
            None,
            self.offchain_tx_pool_factory.clone(),
        );
        Box::new(verifier)
    }

    /// `BabeApi_configuration` executed by the received state's own `:code` over that state, bound
    /// to the imported block `hash`, before the client imports it.
    fn configuration(&self, hash: &H256) -> Result<Vec<u8>, EngineError> {
        let received =
            self.received.as_ref().filter(|completed| completed.header().hash() == *hash);
        let Some(completed) = received else {
            return Err(EngineError::MissingReceivedState { hash: *hash });
        };
        let state: &shukuzo_store::execution::Completed = completed;
        let Some(code) =
            sp_state_machine::Backend::storage(state, CODE).map_err(EngineError::ReadCode)?
        else {
            return Err(EngineError::MissingCode);
        };
        let blob = RuntimeBlob::uncompress_if_needed(&code).map_err(EngineError::DecompressCode)?;
        let mut overlay =
            sp_state_machine::OverlayedChanges::<sp_runtime::traits::BlakeTwo256>::default();
        self.executor
            .uncached_call(
                blob,
                &mut sp_state_machine::Ext::new(&mut overlay, state, None),
                shukuzo_executor::MissingImports::Reject,
                "BabeApi_configuration",
                &[],
            )
            .map_err(EngineError::CallRuntime)
    }
}

/// The slot and timestamp a verifier checks a header and its inherents against, now, in slots of
/// `duration`; every verifier's slot comes from here, so a runtime answering a zero duration,
/// which divides no time into slots, refuses the header.
pub(crate) fn inherent_data(
    duration: sp_consensus_aura::SlotDuration,
    // plainstyle-allow(erased-error): the verifiers' inherent data providers take a boxed error.
) -> Result<
    (sp_consensus_aura::inherents::InherentDataProvider, sp_timestamp::InherentDataProvider),
    Box<dyn core::error::Error + Send + Sync>,
> {
    if duration.as_millis() == 0 {
        return Err(Box::<dyn core::error::Error + Send + Sync>::from(
            "the runtime's slot duration is 0 ms",
        ));
    }
    let timestamp = sp_timestamp::InherentDataProvider::from_system_time();
    let slot = sp_consensus_aura::inherents::InherentDataProvider::from_timestamp_and_slot_duration(
        *timestamp, duration,
    );
    Ok((slot, timestamp))
}

/// Whether `header` carries a BABE pre-runtime digest, as Subtensor's `is_babe_digest` selects.
pub(crate) fn is_babe_digest(header: &shukuzo_core::block::Header) -> bool {
    header
        .digest()
        .logs()
        .iter()
        .any(|item| matches!(item, DigestItem::PreRuntime(BABE_ENGINE_ID, _)))
}

#[jsonrpsee::core::async_trait]
impl Verifier<Block> for Engines {
    async fn verify(
        &self,
        block: BlockImportParams<Block>,
        // plainstyle-allow(erased-error): the SDK's `Verifier::verify` returns a `String` error.
    ) -> Result<BlockImportParams<Block>, String> {
        // reason: the store reports no block gap, so no SDK sync imports a block without
        // execution, which the SDK's verifiers would accept unchecked
        // (`aura/src/import_queue.rs:180-190`, `babe/src/lib.rs:1176-1190`); every block below
        // the finalized head enters only through backfill's `Store::import_ancestors`, which
        // authenticates its ancestry, body and justification.
        if block.state_action.skip_execution_checks() {
            Err(format!(
                "block {} {:?} arrives without execution outside backfill",
                block.header.number,
                block.post_hash()
            ))
        } else if is_babe_digest(&block.header) {
            match self.babe(&block) {
                Ok(babe) => babe.verifier.verify(block).await,
                Err(failure) => Err(shukuzo_core::error::report(&client_error(failure))),
            }
        } else {
            self.aura.verify(block).await
        }
    }
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Engines {
    type Error = sp_consensus::Error;

    async fn check_block(
        &self,
        block: BlockCheckParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        self.grandpa.check_block(block).await
    }

    async fn import_block(
        &self,
        block: BlockImportParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        // reason: BABE's import of a block without execution only defers to GRANDPA's
        // (`babe/src/lib.rs:1463-1473`).
        if is_babe_digest(&block.header) && !block.state_action.skip_execution_checks() {
            let babe = self.babe(&block).map_err(|failure| {
                sp_consensus::Error::ClientImport(format!("{}", client_error(failure)))
            })?;
            let imported = babe.block_import.import_block(block).await?;
            if matches!(imported, ImportResult::Imported(_)) {
                // reason: only an imported block selects an engine for subsequent live imports.
                let _ = self.babe.chain.get_or_init(|| {
                    self.count(crate::probe::Site::BabeChained, 1);
                    babe
                });
            }
            Ok(imported)
        } else {
            self.grandpa.import_block(block).await
        }
    }
}

/// The live engines over `client`, with Aura's verifier and no BABE or received state yet.
pub(crate) fn live(
    client: &Arc<Client>,
    store: &Store,
    select_chain: LongestChain<Store, Block>,
    grandpa: Import,
    pool: &Arc<TransactionPool>,
) -> Engines {
    #[expect(clippy::disallowed_types, reason = "the empty cell of the `chain` field")]
    let babe = Arc::new(Babes { chain: OnceLock::new(), built: Mutex::new(Built::default()) });
    Engines {
        client: Arc::clone(client),
        executor: store.chain().executor().clone(),
        select_chain,
        grandpa,
        offchain_tx_pool_factory: OffchainTransactionPoolFactory::new(Arc::clone(pool)),
        aura: aura_verifier(client),
        babe,
        received: None,
        counts: crate::Counted::default(),
    }
}

/// The Aura verifier, whose slot duration is the one the runtime at the parent's state selects.
fn aura_verifier(client: &Arc<Client>) -> Arc<dyn Verifier<Block>> {
    Arc::new(sc_consensus_aura::build_verifier::<sr25519::AuthorityPair, _, _, _>(
        BuildVerifierParams {
            client: Arc::clone(client),
            create_inherent_data_providers: {
                let client = Arc::clone(client);
                move |parent, ()| {
                    let slot_duration = client.state_at(parent).map(|state| {
                        state
                            .execution_code(sp_core::traits::CallContext::Offchain)
                            .and_then(|selected| selected.code().aura_slot_duration())
                    });
                    async move {
                        let duration = slot_duration?
                            .map_err(|error| sp_blockchain::Error::Application(Box::new(error)))?;
                        inherent_data(duration)
                    }
                }
            },
            check_for_equivocation: CheckForEquivocation::No,
            telemetry: None,
            compatibility_mode: CompatibilityMode::None,
        },
    ))
}

#[cfg(test)]
mod tests;
