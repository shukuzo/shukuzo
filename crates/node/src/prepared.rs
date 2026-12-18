//! Preparation precedes GRANDPA; its checked result stays owned until the Client commits.
use std::sync::Arc;
use std::time::Instant;

use parity_scale_codec::Encode as _;
use sc_client_api::CallExecutor as _;
use sc_client_api::backend::Backend as _;
use sc_client_api::execution_extensions::ExecutionExtensions;
use sc_consensus::{BlockCheckParams, BlockImport, BlockImportParams, ImportResult, StateAction};
use sc_service::ClientConfig;
use sc_service::client::LocalCallExecutor;
use shukuzo_core::block::{Block, Header};
use shukuzo_store::{BlockTrie, Materialized, Store, prepare};
use sp_api::{CallApiAt, CallApiAtParams, ConstructRuntimeApi as _};
use sp_blockchain::HeaderBackend;
use sp_consensus::BlockStatus;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_runtime::{DigestItem, OpaqueExtrinsic, StateVersion};
use sp_state_machine::OverlayedChanges;
use tokio::sync::watch;

use crate::service::{Client, GrandpaBlockImport};

type Executor = LocalCallExecutor<Block, prepare::Backend, shukuzo_executor::Executor>;
/// The head block currently executing and when execution started, absent when idle.
pub type HeadExecuting = watch::Receiver<Option<(u32, Instant)>>;
pub(crate) struct RuntimeCalls {
    store: Arc<Store>,
    backend: Arc<prepare::Backend>,
    executor: Executor,
    client: Arc<Client>,
}
impl RuntimeCalls {
    #[expect(clippy::result_large_err, reason = "the service uses the SDK error type")]
    pub(crate) fn try_new(
        config: ClientConfig<Block>,
        store: &Arc<Store>,
        client: Arc<Client>,
    ) -> Result<Arc<Self>, sc_service::Error> {
        let backend = prepare::Backend::new(Arc::clone(store));
        let wasm = store.chain().executor().clone();
        let executor = LocalCallExecutor::new(
            Arc::clone(&backend),
            wasm.clone(),
            config,
            ExecutionExtensions::new(None, Arc::new(wasm)),
        )?;
        Ok(Arc::new(Self { store: Arc::clone(store), backend, executor, client }))
    }

    pub(crate) fn backend(&self) -> Arc<prepare::Backend> {
        Arc::clone(&self.backend)
    }

    /// Block `header` executed with its `body` over its parent, the committed head whose state is
    /// `state`, and materialized. Finality authenticates the header with its seal, so the block
    /// runs as its author built it, before sealing.
    pub(crate) fn materialize(
        &self,
        header: Header,
        body: &[OpaqueExtrinsic],
        state: &BlockTrie,
    ) -> Result<Materialized, PrepareError> {
        let mut built = header.clone();
        if matches!(built.digest.logs().last(), Some(DigestItem::Seal(..))) {
            let _ = built.digest.pop();
        }
        let _preparing_guard = self.backend.lock();
        let (_, prepared) =
            execute(self, &built, body, self.backend.scope(), |changes, parent, version| {
                Ok(changes.storage_root(parent, version))
            })?;
        let hash = header.hash();
        Materialized::prepared(state, header, &hash, prepared).map_err(PrepareError::Finish)
    }
}
impl sp_api::ProvideRuntimeApi<Block> for RuntimeCalls {
    type Api = <crate::service::runtime_apis::RuntimeApi as sp_api::ConstructRuntimeApi<
        Block,
        Self,
    >>::RuntimeApi;

    fn runtime_api(&self) -> sp_api::ApiRef<'_, Self::Api> {
        crate::service::runtime_apis::RuntimeApi::construct_runtime_api(self)
    }
}

impl HeaderBackend<Block> for RuntimeCalls {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        self.client.header(hash)
    }

    fn info(&self) -> sp_blockchain::Info<Block> {
        self.client.info()
    }

    fn status(&self, hash: H256) -> sp_blockchain::Result<sp_blockchain::BlockStatus> {
        self.client.status(hash)
    }

    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        self.client.number(hash)
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.client.hash(number)
    }
}

impl CallApiAt<Block> for RuntimeCalls {
    type StateBackend = BlockTrie;
    fn call_api_at(&self, params: CallApiAtParams<'_, Block>) -> Result<Vec<u8>, sp_api::ApiError> {
        self.executor
            .contextual_call(
                params.at,
                params.function,
                &params.arguments,
                params.overlayed_changes,
                params.recorder,
                params.call_context,
                params.extensions,
            )
            .map_err(sp_api::ApiError::from)
    }
    fn runtime_version_at(
        &self,
        at_hash: H256,
    ) -> Result<sp_version::RuntimeVersion, sp_api::ApiError> {
        self.executor.runtime_version(at_hash).map_err(sp_api::ApiError::from)
    }
    fn state_at(&self, at: H256) -> Result<Self::StateBackend, sp_api::ApiError> {
        self.backend
            .state_at(at, sc_client_api::TrieCacheContext::Untrusted)
            .map_err(sp_api::ApiError::from)
    }
    fn initialize_extensions(
        &self,
        at: H256,
        extensions: &mut sp_externalities::Extensions,
    ) -> Result<(), sp_api::ApiError> {
        CallApiAt::initialize_extensions(&*self.client, at, extensions)
    }
}

/// The trigger signs the proposal after building it, before it knows the sealed hash.
pub(crate) type Proposal = Option<(H256, prepare::Prepared)>;
pub(crate) type Handoff = Arc<tokio::sync::Mutex<Proposal>>;

#[derive(Clone)]
enum Source {
    Queue,
    Warp(prepare::Target),
    Author(Handoff),
}

/// The live import keeps one private execution context; all clones serialize on the Store.
#[derive(Clone)]
pub struct Import {
    context: Arc<RuntimeCalls>,
    inner: GrandpaBlockImport,
    executing: watch::Sender<Option<(u32, Instant)>>,
    source: Source,
}
impl Import {
    #[expect(clippy::result_large_err, reason = "the service uses the SDK error type")]
    pub(crate) fn try_new(
        config: ClientConfig<Block>,
        store: &Arc<Store>,
        client: Arc<Client>,
        inner: GrandpaBlockImport,
    ) -> Result<(Self, HeadExecuting), sc_service::Error> {
        let context = RuntimeCalls::try_new(config, store, client)?;
        let (executing, head_executing) = watch::channel(None);
        Ok((Self { context, inner, executing, source: Source::Queue }, head_executing))
    }

    /// The runtime calls this import executes blocks with.
    pub(crate) fn calls(&self) -> Arc<RuntimeCalls> {
        Arc::clone(&self.context)
    }

    /// This import for one warp target, carrying its state.
    pub(crate) fn receiving(&self, target: prepare::Target) -> Self {
        let mut import = self.clone();
        import.source = Source::Warp(target);
        import
    }

    pub(crate) fn authoring(&mut self, handoff: Handoff) {
        self.source = Source::Author(handoff);
    }

    fn prepare(
        &self,
        header: &Header,
        body: &[OpaqueExtrinsic],
    ) -> Result<
        (sp_state_machine::StorageChanges<BlakeTwo256>, prepare::Prepared),
        sp_consensus::Error,
    > {
        let _ = self
            .executing
            .send_replace(Some((header.number, crate::informant::Moment::now().instant)));
        let executed = execute(
            &*self.context,
            header,
            body,
            self.context.backend.scope(),
            |changes, state, version| {
                changes.drain_storage_changes(state, version).map_err(PrepareError::ReadChanges)
            },
        );
        let _ = self.executing.send_replace(None);
        executed
            .map_err(|failure| sp_consensus::Error::ClientImport(format!("{}", api_error(failure))))
    }

    fn proposed(
        &self,
        block: &BlockImportParams<Block>,
    ) -> Result<Option<prepare::Prepared>, sp_consensus::Error> {
        let Source::Author(handoff) = &self.source else { return Ok(None) };
        let proposal = handoff
            .try_lock()
            .map_err(|_busy| {
                sp_consensus::Error::ClientImport(String::from("block proposal still running"))
            })?
            .take();
        if let Some((hash, prepared)) = proposal
            && block.origin == sp_consensus::BlockOrigin::Own
            && block.body.is_some()
            && let StateAction::ApplyChanges(sc_consensus::StorageChanges::Changes(changes)) =
                &block.state_action
            && hash == block.header.hash()
            && changes.transaction_storage_root == block.header.state_root
        {
            return Ok(Some(prepared));
        }
        Err(sp_consensus::Error::ClientImport(format!(
            "no matching proposal for {:?}",
            block.header.hash()
        )))
    }
}
/// Reasons a block's preparation fails.
#[derive(Debug)]
pub(crate) enum PrepareError {
    /// A runtime API call failed.
    CallRuntimeApi(Box<sp_api::ApiError>),
    /// The store refused the prepared state.
    Finish(shukuzo_store::StoreError),
    /// The executed block's storage changes were not collected; the backend's message is
    /// attached, the only form it gives it in.
    ReadChanges(String),
}

impl From<Box<sp_api::ApiError>> for PrepareError {
    fn from(source: Box<sp_api::ApiError>) -> Self {
        Self::CallRuntimeApi(source)
    }
}

/// The runtime API error the SDK's own preparation answers `failure` with.
pub(crate) fn api_error(failure: PrepareError) -> sp_api::ApiError {
    match failure {
        PrepareError::CallRuntimeApi(source) => *source,
        PrepareError::Finish(source) => sp_api::ApiError::from(sp_blockchain::Error::from(source)),
        PrepareError::ReadChanges(message) => {
            sp_api::ApiError::from(sp_blockchain::Error::Storage(message))
        }
    }
}

/// `Core_execute_block` at the parent as sp-api calls it, less its version lookup; `collect` reads
/// the changes over the parent state while `scope` is live, so `scope` keeps the root it requests.
#[expect(clippy::disallowed_types, reason = "the SDK's `CallApiAtParams` takes `RefCell`s")]
pub(crate) fn execute<
    C: CallApiAt<Block>,
    T,
    F: FnOnce(
        &mut OverlayedChanges<BlakeTwo256>,
        &C::StateBackend,
        StateVersion,
    ) -> Result<T, PrepareError>,
>(
    call: &C,
    header: &Header,
    body: &[OpaqueExtrinsic],
    scope: prepare::Scope<'_>,
    collect: F,
) -> Result<(T, prepare::Prepared), PrepareError> {
    let parent = header.parent_hash;
    let mut extensions = sp_externalities::Extensions::new();
    call.initialize_extensions(parent, &mut extensions).map_err(Box::new)?;
    let mut changes = core::cell::RefCell::new(OverlayedChanges::default());
    let _ = call
        .call_api_at(CallApiAtParams {
            at: parent,
            function: "Core_execute_block",
            arguments: (header, body).encode(),
            overlayed_changes: &changes,
            call_context: CallContext::Onchain,
            recorder: &None,
            extensions: &core::cell::RefCell::new(extensions),
        })
        .map_err(Box::new)?;
    let state = call.state_at(parent).map_err(Box::new)?;
    let version = call.runtime_version_at(parent).map_err(Box::new)?.state_version();
    let collected = collect(changes.get_mut(), &state, version)?;
    Ok((collected, scope.finish().map_err(PrepareError::Finish)?))
}

/// Refuses a reception that completed another block than `hash`.
fn check_received(target: &prepare::Target, hash: &H256) -> Result<(), sp_consensus::Error> {
    let found = target.header().hash();
    if found != *hash {
        return Err(sp_consensus::Error::ClientImport(format!(
            "the state of {found:?} cannot import block {hash:?}"
        )));
    }
    Ok(())
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Import {
    type Error = sp_consensus::Error;
    /// The Client's check, then missing state for a block branching below the committed head,
    /// which sync drops without penalty where import would fail.
    async fn check_block(
        &self,
        block: BlockCheckParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        let (parent, number) = (block.parent_hash, block.number);
        let checked = self.context.client.check_block(block).await?;
        if !matches!(checked, ImportResult::Imported(_)) {
            return Ok(checked);
        }
        match self.context.store.below_committed(&parent, number) {
            Ok(Some(_)) => Ok(ImportResult::MissingState),
            Ok(None) => Ok(checked),
            Err(failure) => Err(sp_consensus::Error::ClientImport(format!("{failure}"))),
        }
    }
    #[expect(
        clippy::await_holding_lock,
        reason = "one prepared result stays owned until GRANDPA and the Client return; queue, warp and authoring imports run on blocking workers"
    )]
    async fn import_block(
        &self,
        mut block: BlockImportParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        let _preparing_guard = self.context.backend.lock();
        if let (
            StateAction::ApplyChanges(sc_consensus::StorageChanges::Import(_)),
            Source::Warp(target),
        ) = (&block.state_action, &self.source)
        {
            let hash = block.post_hash();
            check_received(target, &hash)?;
            let _handed_guard = self.context.backend.hand_target(&hash, target.clone());
            return self.inner.import_block(block).await;
        }
        let proposal = self.proposed(&block)?;
        if proposal.is_none()
            && !matches!(block.state_action, StateAction::Execute | StateAction::ExecuteIfPossible)
        {
            return self.inner.import_block(block).await;
        }
        let hash = block.post_hash();
        let checked = self
            .check_block(BlockCheckParams {
                hash,
                number: block.header.number,
                parent_hash: block.header.parent_hash,
                import_existing: block.import_existing,
                allow_missing_parent: false,
                allow_missing_state: matches!(block.state_action, StateAction::ExecuteIfPossible),
            })
            .await?;
        match checked {
            ImportResult::AlreadyInChain if !block.import_existing => return Ok(checked),
            ImportResult::KnownBad | ImportResult::UnknownParent | ImportResult::MissingState => {
                return Ok(checked);
            }
            ImportResult::AlreadyInChain | ImportResult::Imported(_) => {}
        }
        let parent = self
            .context
            .client
            .block_status(block.header.parent_hash)
            .map_err(|failure| sp_consensus::Error::ClientImport(format!("{failure}")))?;
        match parent {
            BlockStatus::KnownBad => return Ok(ImportResult::KnownBad),
            BlockStatus::Unknown => return Ok(ImportResult::UnknownParent),
            BlockStatus::InChainPruned
                if matches!(block.state_action, StateAction::ExecuteIfPossible) =>
            {
                return self.inner.import_block(block).await;
            }
            BlockStatus::InChainPruned => return Ok(ImportResult::MissingState),
            BlockStatus::InChainWithState | BlockStatus::Queued => {}
        }
        let result = if let Some(proposed) = proposal {
            proposed
        } else {
            let Some(body) = &block.body else { return self.inner.import_block(block).await };
            let (changes, result) = self.prepare(&block.header, body)?;
            block.state_action =
                StateAction::ApplyChanges(sc_consensus::StorageChanges::Changes(changes));
            result
        };
        let _published_guard = self.context.backend.publish(&hash, result);
        self.inner.import_block(block).await
    }
}
