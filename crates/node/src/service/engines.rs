//! Aura and BABE engine selection, restoration and block import.

use std::sync::{Arc, OnceLock};

use parity_scale_codec::{DecodeAll as _, Encode as _};
use parking_lot::Mutex;
use sc_client_api::HeaderBackend;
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

use crate::execution::{ExecutionError, scratch};
use crate::service::{Client, ClientOf, ConsensusMode, Import, TransactionPool};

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
pub struct Engines<B: sc_client_api::Backend<Block>, I, E> {
    client: Arc<ClientOf<B, E>>,
    executor: Executor<HostFunctions>,
    select_chain: LongestChain<B, Block>,
    grandpa: I,
    offchain_tx_pool_factory: OffchainTransactionPoolFactory<Block>,
    aura: Option<Arc<dyn Verifier<Block>>>,
    babe: Arc<Babes<B, I, E>>,
    execution: Option<crate::execution::Import>,
    /// The completed reception one warp target import carries, bound to its header's hash.
    received: Option<Arc<shukuzo_store::execution::Completed>>,
}

pub(crate) type LiveEngines = Engines<Store, Import, Executor<HostFunctions>>;

struct Babe<B: sc_client_api::Backend<Block>, I, E> {
    verifier: Box<dyn Verifier<Block>>,
    block_import: BabeBlockImport<Block, ClientOf<B, E>, I>,
    state: Arc<ConsensusMode>,
}

/// BABE's verifiers and block imports. A peer's header chooses only which imported parent's state
/// BABE's configuration is read from, so one is built per distinct configuration, keyed by its
/// encoding, however many headers name it; the live chain's is restored from verified state or
/// selected after import, and historical execution selects after header verification.
struct Babes<B: sc_client_api::Backend<Block>, I, E> {
    #[expect(
        clippy::disallowed_types,
        reason = "the live chain's engine is selected at its first BABE header, after the importer exists"
    )]
    chain: OnceLock<Arc<Babe<B, I, E>>>,
    built: Mutex<Built<B, I, E>>,
}

/// BABE's engines by the encoding of the configuration they were built under.
type Built<B, I, E> = std::collections::HashMap<
    Vec<u8>,
    Arc<Babe<B, I, E>>,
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
    /// The execution scratch cannot be resumed from; the inner error says what it lacks.
    Scratch(Box<ExecutionError>),
    /// The client holds no header of the consensus head `hash`.
    UnknownHead {
        /// The head's hash.
        hash: H256,
    },
    /// The client holds no header of the BABE parent `hash`.
    UnknownParent {
        /// The parent's hash.
        hash: H256,
    },
}

impl From<Box<sp_blockchain::Error>> for EngineError {
    fn from(source: Box<sp_blockchain::Error>) -> Self {
        Self::CallClient(source)
    }
}

impl From<ExecutionError> for EngineError {
    fn from(source: ExecutionError) -> Self {
        Self::Scratch(Box::new(source))
    }
}

impl From<Box<sp_api::ApiError>> for EngineError {
    fn from(source: Box<sp_api::ApiError>) -> Self {
        Self::CallRuntimeApi(source)
    }
}

/// The SDK client's error for `failure`, as the SDK's own engines and executor report it: the
/// block import, the verifiers and the historical execution's classification read this form.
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
        EngineError::Scratch(source) => sp_blockchain::Error::Application(source),
        EngineError::UnknownHead { hash } => {
            sp_blockchain::Error::UnknownBlock(format!("consensus head {hash:#x}"))
        }
        EngineError::UnknownParent { hash } => {
            sp_blockchain::Error::UnknownBlock(format!("BABE parent {hash:#x}"))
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

impl<
    B: sc_client_api::Backend<Block> + 'static,
    I: Clone,
    E: sp_core::traits::CodeExecutor + sc_executor::RuntimeVersionOf,
> Clone for Engines<B, I, E>
{
    fn clone(&self) -> Self {
        Self {
            client: Arc::clone(&self.client),
            executor: self.executor.clone(),
            select_chain: self.select_chain.clone(),
            grandpa: self.grandpa.clone(),
            offchain_tx_pool_factory: self.offchain_tx_pool_factory.clone(),
            aura: self.aura.as_ref().map(Arc::clone),
            babe: Arc::clone(&self.babe),
            execution: self.execution.clone(),
            received: self.received.clone(),
        }
    }
}

impl LiveEngines {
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
            aura: self.aura.as_ref().map(Arc::clone),
            babe,
            execution: self.execution.clone(),
            received: Some(completed),
        }
    }
}

/// The BABE configuration and epochs that a scratch backend saved.
struct Saved {
    configuration: Option<Vec<u8>>,
    epochs: Option<Vec<u8>>,
}

impl<
    B: sc_client_api::Backend<Block> + 'static,
    I: Clone,
    E: sp_core::traits::CodeExecutor + sc_executor::RuntimeVersionOf,
> Engines<B, I, E>
{
    /// BABE's verifier and block import under the `BabeApi` configuration at the first BABE
    /// block's parent, the first state whose code authors BABE blocks, so a runtime upgrade
    /// switches engines with no release and no restart; a configuration under which no BABE block
    /// can be authored refuses the header before anything is built from it. At a warp sync's
    /// target, whose state is the only one the store will hold, the configuration is that
    /// state's, and BABE's own state import reads its epochs from it; they are kept once the
    /// client has checked that state against the header. The configuration supplies only BABE's first `Epoch`; later ones come
    /// from headers and BABE's own auxiliary data.
    fn babe(&self, block: &BlockImportParams<Block>) -> Result<Arc<Babe<B, I, E>>, EngineError> {
        if let Some(babe) = self.babe.chain.get() {
            return Ok(Arc::clone(babe));
        }
        let saved = if let Some(recording) = &self.execution {
            let (configuration, epochs) = recording.backend().metadata();
            Some(Saved { configuration, epochs })
        } else {
            None
        };
        let parent_header = if let Some(recording) = &self.execution {
            let backend = recording.backend();
            let parent = *block.header.parent_hash();
            let kept = self.client.header(parent).map_err(Box::new)?;
            let Some(header) = kept else {
                return Err(EngineError::UnknownParent { hash: parent });
            };
            if is_babe_digest(&header)
                && backend.scratch_directory().is_some()
                && saved.as_ref().is_some_and(|saved| saved.configuration.is_none())
            {
                let lacking = ExecutionError::lacking(header.number, scratch::CONFIGURATION);
                return Err(EngineError::from(lacking));
            }
            Some(header)
        } else {
            None
        };
        let config = if let Some(Saved { configuration: Some(configuration), epochs: _ }) = &saved {
            let end = block.header.number.saturating_sub(1);
            BabeConfiguration::decode_all(&mut configuration.as_slice())
                .map_err(|source| ExecutionError::unread(end, scratch::UNDECODABLE, source))?
        } else if let StateAction::ApplyChanges(StorageChanges::Import(_)) = &block.state_action {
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
        if let Some(recording) = &self.execution {
            self.seed(recording, block, saved, parent_header.as_ref(), &link, &config)?;
        }
        let babe = Arc::new(Babe {
            verifier: self.babe_verifier(config, &link),
            block_import,
            state: Arc::new(ConsensusMode::Babe(link)),
        });
        if block.with_state() {
            return Ok(babe);
        }
        Ok(Arc::clone(self.babe.built.lock().entry(key).or_insert(babe)))
    }

    /// Records in the historical execution's backend the BABE configuration and epochs it starts
    /// from, and refuses a scratch that lacks the epoch tree or weight of a BABE parent.
    fn seed(
        &self,
        recording: &crate::execution::Import,
        block: &BlockImportParams<Block>,
        saved: Option<Saved>,
        parent_header: Option<&shukuzo_core::block::Header>,
        link: &sc_consensus_babe::BabeLink<Block>,
        config: &BabeConfiguration,
    ) -> Result<(), EngineError> {
        let backend = recording.backend();
        let parent = *block.header.parent_hash();
        // reason: historical assembly captured this parent before reading configuration.
        let parent_header = parent_header.expect("a historical execution captured the BABE parent");
        let initial = match saved {
            Some(Saved { configuration: _, epochs: Some(bytes) }) => {
                *link.epoch_changes().shared_data() = parity_scale_codec::DecodeAll::decode_all(
                    &mut bytes.as_slice(),
                )
                .map_err(|source| {
                    ExecutionError::unread(parent_header.number, scratch::UNDECODABLE, source)
                })?;
                Some(bytes)
            }
            Some(Saved { configuration: None, epochs: None }) if is_babe_digest(parent_header) => {
                // A window seed uses its target runtime, exactly as SDK warp target import.
                let current = self.client.runtime_api().current_epoch(parent).map_err(Box::new)?;
                let next = self.client.runtime_api().next_epoch(parent).map_err(Box::new)?;
                link.epoch_changes().shared_data().reset(
                    parent_header.parent_hash,
                    parent,
                    parent_header.number,
                    sc_consensus_babe::Epoch::from(current),
                    sc_consensus_babe::Epoch::from(next),
                );
                backend.seed_aux(
                    sc_consensus_babe::aux_schema::block_weight_key(parent),
                    sc_consensus_babe::BabeBlockWeight::default().encode(),
                );
                Some(link.epoch_changes().shared_data().encode())
            }
            _ => None,
        };
        if is_babe_digest(parent_header) {
            let epochs = link.epoch_changes().clone();
            if epochs.shared_data().tree().roots().next().is_none() {
                return Err(EngineError::from(ExecutionError::lacking(
                    parent_header.number,
                    scratch::EPOCHS,
                )));
            }
            if sc_consensus_babe::block_weight(&**backend, parent).map_err(Box::new)?.is_none() {
                return Err(EngineError::from(ExecutionError::lacking(
                    parent_header.number,
                    scratch::WEIGHT,
                )));
            }
        }
        backend.record_metadata(config.encode(), initial);
        Ok(())
    }

    fn babe_verifier(
        &self,
        config: BabeConfiguration,
        link: &sc_consensus_babe::BabeLink<Block>,
    ) -> Box<dyn Verifier<Block>> {
        if let Some(recording) = &self.execution {
            crate::execution::api::babe(recording, link, self.offchain_tx_pool_factory.clone())
        } else {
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
    // claim(erased-error): the verifiers' inherent data providers take a boxed error.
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
impl<
    B: sc_client_api::Backend<Block> + 'static,
    I: Clone + Send + Sync,
    E: sp_core::traits::CodeExecutor + sc_executor::RuntimeVersionOf,
> Verifier<Block> for Engines<B, I, E>
{
    async fn verify(
        &self,
        block: BlockImportParams<Block>,
        // claim(erased-error): the SDK's `Verifier::verify` returns a `String` error.
    ) -> Result<BlockImportParams<Block>, String> {
        let number = block.header.number;
        if let Some(recording) = &self.execution {
            *recording.backend().errors().lock() = shukuzo_store::execution::Errors::default();
            *recording.failure().lock() = None;
        }
        // reason: the store reports no block gap, so no SDK sync imports a block without
        // execution, which the SDK's verifiers would accept unchecked
        // (`aura/src/import_queue.rs:180-190`, `babe/src/lib.rs:1176-1190`); every block below
        // the finalized head enters only through backfill's `Store::import_ancestors`, which
        // authenticates its ancestry, body and justification.
        let result = if block.state_action.skip_execution_checks() {
            Err(format!(
                "block {} {:?} arrives without execution outside backfill",
                block.header.number,
                block.post_hash()
            ))
        } else if is_babe_digest(&block.header) {
            match self.babe(&block) {
                Ok(babe) => {
                    let with_state = block.with_state();
                    let verified = babe.verifier.verify(block).await;
                    // reason: state-import verification skips header checks
                    // (`babe/src/lib.rs:1176-1190`); historical execution selects a verified
                    // header, while live selection waits for import.
                    if verified.is_ok() && !with_state && self.execution.is_some() {
                        let _ = self.babe.chain.get_or_init(|| babe);
                    }
                    verified
                }
                Err(failure) => {
                    let error = client_error(failure);
                    let message = shukuzo_core::error::report(&error);
                    if let Some(recording) = &self.execution {
                        *recording.failure().lock() = Some(crate::execution::error(
                            &recording.backend().errors(),
                            number,
                            error,
                        ));
                    }
                    Err(message)
                }
            }
        } else {
            // reason: head assembly supplies the live Aura verifier.
            self.aura
                .as_ref()
                .expect("head assembly supplied the Aura verifier")
                .verify(block)
                .await
        };
        if let (Err(message), Some(recording)) = (&result, &self.execution) {
            let failure = recording.failure();
            let errors = recording.backend().errors();
            let captured = {
                let captured = errors.lock();
                captured.storage.is_some() || captured.executor.is_some()
            };
            if captured {
                *failure.lock() = Some(crate::execution::error(
                    &errors,
                    number,
                    sp_blockchain::Error::Backend(message.clone()),
                ));
            }
        }
        if result.is_ok()
            && let Some(recording) = &self.execution
        {
            *recording.failure().lock() = None;
        }
        result
    }
}

#[jsonrpsee::core::async_trait]
impl<
    B: sc_client_api::Backend<Block> + 'static,
    I: BlockImport<Block, Error = sp_consensus::Error> + Clone + Send + Sync,
    E: sp_core::traits::CodeExecutor + sc_executor::RuntimeVersionOf,
> BlockImport<Block> for Engines<B, I, E>
{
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
                let _ = self.babe.chain.get_or_init(|| babe);
            }
            Ok(imported)
        } else {
            self.grandpa.import_block(block).await
        }
    }
}

/// The live engines over `client`, with Aura's verifier and no BABE, execution or received state yet.
pub(crate) fn live(
    client: &Arc<Client>,
    store: &Store,
    select_chain: LongestChain<Store, Block>,
    grandpa: Import,
    pool: &Arc<TransactionPool>,
) -> LiveEngines {
    #[expect(clippy::disallowed_types, reason = "the empty cell of the `chain` field")]
    let babe = Arc::new(Babes { chain: OnceLock::new(), built: Mutex::new(Built::default()) });
    Engines {
        client: Arc::clone(client),
        executor: store.chain().executor().clone(),
        select_chain,
        grandpa,
        offchain_tx_pool_factory: OffchainTransactionPoolFactory::new(Arc::clone(pool)),
        aura: Some(aura_verifier(client)),
        babe,
        execution: None,
        received: None,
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

/// Selects the live queue's SDK verifier over an independent execution.
#[expect(clippy::result_large_err, reason = "The service uses the SDK error type.")]
pub(crate) fn historical_parts(
    store: &Arc<Store>,
    client: Arc<ClientOf<shukuzo_store::execution::Backend, crate::execution::executor::Executor>>,
    backend: &Arc<shukuzo_store::execution::Backend>,
    offchain_tx_pool_factory: OffchainTransactionPoolFactory<Block>,
    cache: usize,
) -> Result<
    (
        Engines<
            shukuzo_store::execution::Backend,
            crate::execution::Import,
            crate::execution::executor::Executor,
        >,
        crate::execution::Import,
    ),
    sc_service::Error,
> {
    let importer = crate::execution::Import::new(
        Arc::clone(&client),
        Arc::clone(backend),
        Arc::clone(store.chain()),
    );
    #[expect(clippy::disallowed_types, reason = "the empty cell of the `chain` field")]
    let babe = Arc::new(Babes { chain: OnceLock::new(), built: Mutex::new(Built::default()) });
    let engines = Engines {
        client,
        executor: store.chain().executor().clone(),
        select_chain: LongestChain::new(Arc::clone(backend)),
        grandpa: importer.clone(),
        offchain_tx_pool_factory,
        aura: Some(crate::execution::api::aura(importer.clone())),
        babe,
        execution: Some(importer.clone()),
        received: None,
    };
    let parent = engines.client.info().best_number;
    if let Some(next) = parent.checked_add(1)
        && next <= HeaderBackend::info(&**store).finalized_number
        && let Some(point) = store
            .finalized(Some(&sp_runtime::generic::BlockId::Number(next)))
            .map_err(|error| sc_service::Error::Other(shukuzo_core::error::report(&error)))?
        && is_babe_digest(point.header())
    {
        let block = BlockImportParams::new(
            sp_consensus::BlockOrigin::NetworkInitialSync,
            point.header().clone(),
        );
        if let Err(failure) = engines.babe(&block) {
            // reason: a scratch's own refusal already names the remedy.
            let lacking = matches!(failure, EngineError::Scratch(_));
            let error = client_error(failure);
            if let (Some(directory), false) = (backend.scratch_directory(), lacking) {
                return Err(sc_service::Error::Other(format!(
                    "open execution scratch {}. {}: {}",
                    directory.display(),
                    crate::execution::RESEED,
                    shukuzo_core::error::report(&error),
                )));
            }
            return Err(sc_service::Error::from(error));
        }
    }
    importer
        .initialize(cache)
        .map_err(|error| sc_service::Error::Other(shukuzo_core::error::report(&error)))?;
    Ok((engines, importer))
}

#[cfg(test)]
mod tests;
