//! Preparation precedes GRANDPA; its checked result stays owned until the Client commits.
use crate::service::{Client, GrandpaBlockImport, RuntimeApi};
use sc_client_api::{CallExecutor as _, execution_extensions::ExecutionExtensions};
use sc_consensus::{BlockCheckParams, BlockImport, BlockImportParams, ImportResult, StateAction};
use sc_service::{ClientConfig, client::LocalCallExecutor};
use shukuzo_core::block::Block;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_store::{Store, prepare};
use sp_api::{ApiExt as _, CallApiAt, CallApiAtParams, ConstructRuntimeApi, Core as _};
use sp_consensus::BlockStatus;
use sp_core::{H256, traits::CallContext};
use sp_state_machine::backend::AsTrieBackend as _;
use std::sync::Arc;

type Executor =
    LocalCallExecutor<Block, prepare::Backend, shukuzo_executor::Executor<HostFunctions>>;
pub(crate) struct RuntimeCalls {
    backend: Arc<prepare::Backend>,
    executor: Executor,
    client: Arc<Client>,
}
impl CallApiAt<Block> for RuntimeCalls {
    type StateBackend = shukuzo_store::BlockTrie<shukuzo_store::FlatStorage>;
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
        use sc_client_api::backend::Backend as _;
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

/// A verified first successor handed from the bound's proof task to the prepared import.
pub(crate) const PROVEN_SUCCESSOR: &[u8] = b"shukuzo-proven-successor";

/// The live import keeps one private execution context; all clones serialize on the Store.
#[derive(Clone)]
pub struct Import {
    context: Arc<RuntimeCalls>,
    inner: GrandpaBlockImport,
    /// The completed reception one warp target import hands to the Store's state import.
    received: Option<Arc<shukuzo_store::execution::Completed>>,
}
impl Import {
    #[expect(
        clippy::disallowed_types,
        reason = "a weak handle is the observation: it must not keep the context alive"
    )]
    pub(crate) fn context(&self) -> std::sync::Weak<RuntimeCalls> {
        Arc::downgrade(&self.context)
    }

    #[expect(clippy::result_large_err, reason = "the service uses the SDK error type")]
    pub(crate) fn new(
        config: ClientConfig<Block>,
        store: &Arc<Store>,
        client: Arc<Client>,
        inner: GrandpaBlockImport,
    ) -> Result<Self, sc_service::Error> {
        let backend = prepare::Backend::new(Arc::clone(store));
        let wasm = store.chain().executor().clone();
        let executor = LocalCallExecutor::new(
            Arc::clone(&backend),
            wasm.clone(),
            config,
            ExecutionExtensions::new(None, Arc::new(wasm)),
        )?;
        Ok(Self {
            context: Arc::new(RuntimeCalls { backend, executor, client }),
            inner,
            received: None,
        })
    }

    /// This import for one warp target, carrying its completed reception.
    pub(crate) fn receiving(&self, completed: Arc<shukuzo_store::execution::Completed>) -> Self {
        Self {
            context: Arc::clone(&self.context),
            inner: self.inner.clone(),
            received: Some(completed),
        }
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

/// The same SDK runtime API preparation supplies the live head and each historical execution.
pub(crate) fn execute<C: CallApiAt<Block> + Sync + 'static>(
    call: &C,
    block: Block,
    scope: prepare::Scope<'_>,
) -> Result<
    (
        sp_state_machine::StorageChanges<sp_runtime::traits::BlakeTwo256>,
        sp_storage::StateVersion,
        prepare::Prepared,
    ),
    PrepareError,
> {
    let parent = block.header.parent_hash;
    let mut api = <RuntimeApi as ConstructRuntimeApi<Block, C>>::construct_runtime_api(call);
    api.set_call_context(CallContext::Onchain);
    let version = call.runtime_version_at(parent).map_err(Box::new)?.state_version();
    api.execute_block(parent, block).map_err(Box::new)?;
    let state = call.state_at(parent).map_err(Box::new)?;
    let changes = api.into_storage_changes(&state, parent).map_err(PrepareError::ReadChanges)?;
    let result = scope
        .finish(state.as_trie_backend().root(), &changes, version)
        .map_err(PrepareError::Finish)?;
    Ok((changes, version, result))
}
/// Refuses a reception that completed another block than `hash`.
fn check_received(
    completed: &shukuzo_store::execution::Completed,
    hash: &H256,
) -> Result<(), sp_consensus::Error> {
    if completed.header().hash() != *hash {
        return Err(sp_consensus::Error::ClientImport(format!(
            "the received state of {:?} cannot import block {hash:?}",
            completed.header().hash()
        )));
    }
    Ok(())
}

/// Refuses a block whose executed state root is not the one its header declares.
fn check_state_root(executed: &H256, declared: &H256) -> Result<(), sp_consensus::Error> {
    if executed != declared {
        return Err(sp_consensus::Error::ClientImport(format!(
            "{}",
            sp_blockchain::Error::InvalidStateRoot
        )));
    }
    Ok(())
}

/// Hands `result` to the import of `hash`, as the proven first successor when the bound's proof
/// task handed one.
fn publish<'backend>(
    backend: &'backend prepare::Backend,
    block: &mut BlockImportParams<Block>,
    hash: &H256,
    result: prepare::Prepared,
) -> Result<prepare::Handed<'backend>, sp_consensus::Error> {
    if !block.intermediates.contains_key(PROVEN_SUCCESSOR) {
        return Ok(backend.publish(hash, result));
    }
    let target =
        block.remove_intermediate::<shukuzo_store::finality::Finalized>(PROVEN_SUCCESSOR)?;
    if target.hash() != *hash {
        return Err(sp_consensus::Error::InvalidIntermediate);
    }
    Ok(backend.publish_successor(result, target))
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Import {
    type Error = sp_consensus::Error;
    async fn check_block(
        &self,
        block: BlockCheckParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        self.context.client.check_block(block).await
    }
    #[expect(
        clippy::await_holding_lock,
        reason = "one prepared result stays owned until GRANDPA and the Client return; BasicQueue and the warp target's `import_single_block` run this import on blocking workers"
    )]
    async fn import_block(
        &self,
        mut block: BlockImportParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        let _preparing_guard = self.context.backend.lock();
        if let (
            StateAction::ApplyChanges(sc_consensus::StorageChanges::Import(_)),
            Some(completed),
        ) = (&block.state_action, &self.received)
        {
            let hash = block.post_hash();
            check_received(completed, &hash)?;
            let _handed_guard = self.context.backend.hand_received(&hash, Arc::clone(completed));
            return self.inner.import_block(block).await;
        }
        if !matches!(block.state_action, StateAction::Execute | StateAction::ExecuteIfPossible) {
            return self.inner.import_block(block).await;
        }
        let hash = block.post_hash();
        let checked = self
            .context
            .client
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
        let Some(body) = &block.body else { return self.inner.import_block(block).await };
        let (changes, _version, result) = execute(
            &*self.context,
            Block { header: block.header.clone(), extrinsics: body.clone() },
            self.context.backend.scope(),
        )
        .map_err(|failure| sp_consensus::Error::ClientImport(format!("{}", api_error(failure))))?;
        check_state_root(&changes.transaction_storage_root, &block.header.state_root)?;
        let _published_guard = publish(&self.context.backend, &mut block, &hash, result)?;
        block.state_action =
            StateAction::ApplyChanges(sc_consensus::StorageChanges::Changes(changes));
        self.inner.import_block(block).await
    }
}
