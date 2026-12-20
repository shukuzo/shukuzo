//! Compiler-less serving-process `CallExecutor` with a bounded compiled `FormFile` cache.

use core::fmt;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::File;
use std::sync::Arc;

use frame_metadata::RuntimeMetadataPrefixed;
use parity_scale_codec::Decode as _;
use parking_lot::{Condvar, Mutex};
use sc_client_api::execution_extensions::ExecutionExtensions;
use sc_client_api::{Backend as _, CallExecutor};
use sc_executor::error::WasmError;
use sc_executor::{RuntimeVersion, RuntimeVersionOf};
use schnellru::{ByLength, LruMap};
use serde_json::value::RawValue;
use shukuzo_core::block::Block;
use shukuzo_executor::{Failure, Linked, Worker};
use shukuzo_store::runtime::{self, RecordedVersion};
use shukuzo_wasm_form::FormFile;
use sp_api::ProofRecorder;
use sp_core::traits::{
    CallContext, CodeExecutor, Externalities, FetchRuntimeCode, ReadRuntimeVersion, RuntimeCode,
};
use sp_core::{Bytes, H256, OpaqueMetadata};
use sp_externalities::Extensions;
use sp_runtime::generic::BlockId;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{OverlayedChanges, StateMachine, StorageProof, TrieBackendBuilder};

use crate::boundary::BoundaryError;
use crate::boundary::wire::{self, StateCodeRequest, StateFormRequest, WireError};
use crate::rpc::remote::backend::{RemoteBackend, RemoteTrie};

/// Trusted converter wrapping a read-only `SCM_RIGHTS` form file descriptor into a `FormFile`.
pub type FormReceiver = Arc<dyn Fn(&[u8; wire::CODE_HASH_BYTES], File) -> FormFile + Send + Sync>;

/// Resolved linked runtime form, code hash, version, and state root for a block.
pub struct ResolvedCode {
    /// Linked compiler-less runtime form ready to invoke.
    pub linked: Arc<Linked>,
    /// BLAKE2-256 content hash of the runtime code blob.
    pub code_hash: [u8; wire::CODE_HASH_BYTES],
    /// Recorded runtime version at the block.
    pub version: RecordedVersion,
    /// Committed state root of the block.
    pub root: H256,
}

#[derive(Clone)]
struct CachedMetadata {
    opaque: Arc<[u8]>,
    serialized: Option<Arc<RawValue>>,
    decoded: Option<Arc<RuntimeMetadataPrefixed>>,
}

impl fmt::Debug for ResolvedCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedCode")
            .field("root", &self.root)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
enum FormLoadError {
    Backend(String),
}

#[derive(Default)]
enum LoadOutcome {
    #[default]
    Pending,
    Done(Result<Arc<Linked>, FormLoadError>),
}

#[derive(Default)]
struct FormLoad {
    outcome: Mutex<LoadOutcome>,
    done: Condvar,
}

impl FormLoad {
    fn complete(&self, result: Result<Arc<Linked>, FormLoadError>) {
        let mut outcome = self.outcome.lock();
        *outcome = LoadOutcome::Done(result);
        let _ = self.done.notify_all();
    }

    fn wait(&self) -> Result<Arc<Linked>, Box<sp_blockchain::Error>> {
        let mut outcome = self.outcome.lock();
        // Bound: exits once the single-flight leader records Done and notifies all waiters.
        loop {
            match &*outcome {
                LoadOutcome::Pending => self.done.wait(&mut outcome),
                LoadOutcome::Done(Ok(linked)) => return Ok(Arc::clone(linked)),
                LoadOutcome::Done(Err(FormLoadError::Backend(message))) => {
                    return Err(Box::new(sp_blockchain::Error::Backend(message.clone())));
                }
            }
        }
    }
}

#[clippy::has_significant_drop]
struct LoadCleanup<'executor> {
    in_flight: &'executor Mutex<BTreeMap<[u8; wire::CODE_HASH_BYTES], Arc<FormLoad>>>,
    code_hash: [u8; wire::CODE_HASH_BYTES],
    load: Arc<FormLoad>,
    completed: bool,
}

impl LoadCleanup<'_> {
    fn finish(mut self, result: Result<Arc<Linked>, FormLoadError>) {
        let _ = self.in_flight.lock().remove(&self.code_hash);
        self.load.complete(result);
        self.completed = true;
    }
}

impl Drop for LoadCleanup<'_> {
    fn drop(&mut self) {
        if !self.completed {
            let _ = self.in_flight.lock().remove(&self.code_hash);
            self.load.complete(Err(FormLoadError::Backend(String::from(
                "runtime form fetch aborted before completion",
            ))));
        }
    }
}

struct PrelinkedCode;

impl FetchRuntimeCode for PrelinkedCode {
    fn fetch_runtime_code(&self) -> Option<Cow<'_, [u8]>> {
        None
    }
}

const PRELINKED_CODE: PrelinkedCode = PrelinkedCode;

const fn prelinked_runtime_code() -> RuntimeCode<'static> {
    RuntimeCode { code_fetcher: &PRELINKED_CODE, hash: Vec::new(), heap_pages: None }
}

#[derive(Clone)]
struct LinkedExecutor {
    worker: Arc<Worker>,
    linked: Arc<Linked>,
}

impl ReadRuntimeVersion for LinkedExecutor {
    fn read_runtime_version(
        &self,
        wasm_code: &[u8],
        ext: &mut dyn Externalities,
    ) -> sc_executor::sp_wasm_interface::Result<Vec<u8>> {
        self.worker.read_runtime_version(wasm_code, ext)
    }
}

impl CodeExecutor for LinkedExecutor {
    type Error = sc_executor::error::Error;

    fn call(
        &self,
        ext: &mut dyn Externalities,
        _runtime_code: &RuntimeCode<'_>,
        method: &str,
        data: &[u8],
        _context: CallContext,
    ) -> (Result<Vec<u8>, Self::Error>, bool) {
        let outcome = self.worker.call(&self.linked, ext, method, data).map_err(Failure::sdk);
        (outcome, false)
    }
}

fn map_execution_error(
    state: &RemoteTrie,
    error: Box<dyn sp_state_machine::Error>,
) -> sp_blockchain::Error {
    match state.take_blockchain_error() {
        Some(blockchain_error) => blockchain_error,
        None => sp_blockchain::Error::Execution(error),
    }
}

/// Executes client runtime calls in the serving process on the compiler-less `Worker` over `RemoteBackend`.
pub struct RemoteCallExecutor {
    backend: Arc<RemoteBackend>,
    worker: Arc<Worker>,
    receive_form: FormReceiver,
    forms: Mutex<LruMap<[u8; wire::CODE_HASH_BYTES], Arc<Linked>, ByLength>>,
    metadata: Mutex<LruMap<[u8; wire::CODE_HASH_BYTES], CachedMetadata, ByLength>>,
    in_flight: Mutex<BTreeMap<[u8; wire::CODE_HASH_BYTES], Arc<FormLoad>>>,
    forms_seq: Mutex<u64>,
    forms_ready: Condvar,
    execution_extensions: ExecutionExtensions<Block>,
}

impl RemoteCallExecutor {
    /// Creates a compiler-less in-process worker and remote call executor over `backend`.
    pub fn try_new(
        backend: Arc<RemoteBackend>,
        receive_form: FormReceiver,
    ) -> Result<Self, WasmError> {
        let worker = Arc::new(Worker::in_process(None)?);
        let version_reader: Arc<dyn ReadRuntimeVersion> = Arc::<Worker>::clone(&worker);
        let execution_extensions = ExecutionExtensions::new(None, version_reader);
        Ok(Self::new(backend, worker, receive_form, execution_extensions))
    }

    /// Creates a remote call executor sharing `worker`, bounded to `shukuzo_store::runtime::RUNTIMES` linked forms.
    pub fn new(
        backend: Arc<RemoteBackend>,
        worker: Arc<Worker>,
        receive_form: FormReceiver,
        execution_extensions: ExecutionExtensions<Block>,
    ) -> Self {
        let initial_seq = backend.blockchain().snapshot().forms_seq;
        Self {
            backend,
            worker,
            receive_form,
            forms: Mutex::new(LruMap::new(ByLength::new(runtime::RUNTIMES))),
            metadata: Mutex::new(LruMap::new(ByLength::new(runtime::RUNTIMES))),
            in_flight: Mutex::new(BTreeMap::new()),
            forms_seq: Mutex::new(initial_seq),
            forms_ready: Condvar::new(),
            execution_extensions,
        }
    }

    /// Borrows the compiler-less Wasmtime worker shared by this executor.
    pub const fn worker(&self) -> &Arc<Worker> {
        &self.worker
    }

    /// Returns the number of dynamically linked runtime forms currently cached (excluding `worker.head()`).
    pub fn cached_form_count(&self) -> usize {
        self.forms.lock().len()
    }

    /// Records a `forms_seq` advance from the shared status page and wakes callers awaiting `FormPending`.
    pub fn notify_forms_ready(&self, forms_seq: u64) {
        let mut current = self.forms_seq.lock();
        if forms_seq > *current {
            *current = forms_seq;
            let _ = self.forms_ready.notify_all();
        }
    }

    /// Resolves the linked runtime form, version, and state root for `at_hash`.
    ///
    /// Reuses `worker.head()` directly on head-code hits, hits the bounded form LRU for cached
    /// historical/upgraded code, and deduplicates concurrent `StateForm` fetches per `code_hash`.
    pub fn resolve_code(&self, at_hash: &H256) -> Result<ResolvedCode, Box<sp_blockchain::Error>> {
        let code = self
            .backend
            .boundary()
            .call(StateCodeRequest { block: BlockId::Hash(*at_hash) })
            .map_err(|error| Box::new(error.into_blockchain_error()))?;

        if let Some((head_hash, linked)) = self.worker.head_linked()
            && code.code_hash == *head_hash
        {
            return Ok(ResolvedCode {
                linked: Arc::clone(linked),
                code_hash: code.code_hash,
                version: code.version,
                root: code.root,
            });
        }

        let linked = self.load_form(&code.code_hash)?;
        Ok(ResolvedCode {
            linked,
            code_hash: code.code_hash,
            version: code.version,
            root: code.root,
        })
    }

    /// Returns the JSON-serialized `state_getMetadata` payload for `at_hash`, cached per `code_hash`.
    pub fn serialized_metadata(
        &self,
        at_hash: &H256,
    ) -> Result<Arc<RawValue>, Box<sp_blockchain::Error>> {
        let resolved = self.resolve_code(at_hash)?;
        let cached = self
            .metadata
            .lock()
            .get(&resolved.code_hash)
            .and_then(|entry| entry.serialized.clone());
        if let Some(serialized) = cached {
            return Ok(serialized);
        }
        let opaque = self.opaque_metadata(at_hash, &resolved)?;
        let raw = serde_json::value::to_raw_value(&Bytes(Vec::from(&*opaque)))
            .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))?;
        let serialized: Arc<RawValue> = Arc::from(raw);
        let mut cache = self.metadata.lock();
        if let Some(entry) = cache.get(&resolved.code_hash) {
            if let Some(existing) = &entry.serialized {
                return Ok(Arc::clone(existing));
            }
            entry.serialized = Some(Arc::clone(&serialized));
        } else {
            let _ = cache.insert(
                resolved.code_hash,
                CachedMetadata { opaque, serialized: Some(Arc::clone(&serialized)), decoded: None },
            );
        }
        Ok(serialized)
    }

    /// Returns the decoded `RuntimeMetadataPrefixed` for `at_hash`, cached per `code_hash`.
    pub fn decoded_metadata(
        &self,
        at_hash: &H256,
        resolved: &ResolvedCode,
    ) -> Result<Arc<RuntimeMetadataPrefixed>, Box<sp_blockchain::Error>> {
        let cached =
            self.metadata.lock().get(&resolved.code_hash).and_then(|entry| entry.decoded.clone());
        if let Some(decoded) = cached {
            return Ok(decoded);
        }
        let opaque = self.opaque_metadata(at_hash, resolved)?;
        let prefixed = Arc::new(
            RuntimeMetadataPrefixed::decode(&mut &*opaque)
                .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))?,
        );
        let mut cache = self.metadata.lock();
        if let Some(entry) = cache.get(&resolved.code_hash) {
            if let Some(existing) = &entry.decoded {
                return Ok(Arc::clone(existing));
            }
            entry.decoded = Some(Arc::clone(&prefixed));
        } else {
            let _ = cache.insert(
                resolved.code_hash,
                CachedMetadata { opaque, serialized: None, decoded: Some(Arc::clone(&prefixed)) },
            );
        }
        Ok(prefixed)
    }

    /// Runs `method` at `at_hash` on the compiler-less worker, returning `Ok(None)` when unexported.
    pub fn call_if_present(
        &self,
        at_hash: &H256,
        method: &str,
        call_data: &[u8],
    ) -> Result<Option<Vec<u8>>, Box<sp_blockchain::Error>> {
        let mut extensions = self.extensions_for(at_hash)?;
        let (state, exec) = self.prepare_call(at_hash)?;
        if !exec.linked.exports(method) {
            return Ok(None);
        }
        let mut changes = OverlayedChanges::default();
        let runtime_code = prelinked_runtime_code();
        StateMachine::new(
            &state,
            &mut changes,
            &exec,
            method,
            call_data,
            &mut extensions,
            &runtime_code,
            CallContext::Offchain,
        )
        .set_parent_hash(*at_hash)
        .execute()
        .map(Some)
        .map_err(|error| Box::new(map_execution_error(&state, error)))
    }

    /// Borrows the underlying `RemoteBackend`.
    pub const fn backend(&self) -> &Arc<RemoteBackend> {
        &self.backend
    }

    pub(crate) fn extensions_for(
        &self,
        at_hash: &H256,
    ) -> Result<Extensions, Box<sp_blockchain::Error>> {
        let number = match sp_blockchain::HeaderBackend::number(self.backend.blockchain(), *at_hash)
        {
            Ok(Some(number)) => number,
            Ok(None) => {
                return Err(Box::new(sp_blockchain::Error::UnknownBlock(format!(
                    "Expect block number from id: {}",
                    BlockId::<Block>::Hash(*at_hash)
                ))));
            }
            Err(error) => return Err(Box::new(error)),
        };
        Ok(self.execution_extensions.extensions(*at_hash, number))
    }

    fn opaque_metadata(
        &self,
        at_hash: &H256,
        resolved: &ResolvedCode,
    ) -> Result<Arc<[u8]>, Box<sp_blockchain::Error>> {
        let cached =
            self.metadata.lock().get(&resolved.code_hash).map(|entry| Arc::clone(&entry.opaque));
        if let Some(opaque) = cached {
            return Ok(opaque);
        }
        let state = RemoteTrie::new(self.backend.boundary().clone(), at_hash, &resolved.root);
        let exec = LinkedExecutor {
            worker: Arc::clone(&self.worker),
            linked: Arc::clone(&resolved.linked),
        };
        let mut changes = OverlayedChanges::default();
        let mut extensions = self.extensions_for(at_hash)?;
        let runtime_code = prelinked_runtime_code();
        let raw = StateMachine::new(
            &state,
            &mut changes,
            &exec,
            "Metadata_metadata",
            &[],
            &mut extensions,
            &runtime_code,
            CallContext::Offchain,
        )
        .set_parent_hash(*at_hash)
        .execute()
        .map_err(|error| Box::new(map_execution_error(&state, error)))?;
        let opaque = OpaqueMetadata::decode(&mut raw.as_slice())
            .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))?;
        Ok(Arc::<[u8]>::from(opaque.as_slice()))
    }

    fn load_form(
        &self,
        code_hash: &[u8; wire::CODE_HASH_BYTES],
    ) -> Result<Arc<Linked>, Box<sp_blockchain::Error>> {
        let cached = self.forms.lock().get(code_hash).cloned();
        if let Some(linked) = cached {
            return Ok(linked);
        }

        let flight = {
            let mut in_flight = self.in_flight.lock();
            let cached_after = self.forms.lock().get(code_hash).cloned();
            if let Some(linked) = cached_after {
                return Ok(linked);
            }
            match in_flight.entry(*code_hash) {
                Entry::Occupied(entry) => Err(Arc::clone(entry.get())),
                Entry::Vacant(slot) => {
                    let leader = Arc::new(FormLoad::default());
                    let _ = slot.insert(Arc::clone(&leader));
                    Ok(leader)
                }
            }
        };

        let leader = match flight {
            Ok(leader) => leader,
            Err(existing) => return existing.wait(),
        };

        let cleanup = LoadCleanup {
            in_flight: &self.in_flight,
            code_hash: *code_hash,
            load: leader,
            completed: false,
        };
        match self.fetch_and_link_form(code_hash) {
            Ok(linked) => {
                let _ = self.forms.lock().insert(*code_hash, Arc::clone(&linked));
                cleanup.finish(Ok(Arc::clone(&linked)));
                Ok(linked)
            }
            Err(error) => {
                cleanup.finish(Err(FormLoadError::Backend(format!("{error}"))));
                Err(error)
            }
        }
    }

    fn fetch_and_link_form(
        &self,
        code_hash: &[u8; wire::CODE_HASH_BYTES],
    ) -> Result<Arc<Linked>, Box<sp_blockchain::Error>> {
        // Bound: each FormPending iteration waits for a strictly higher forms_seq until compiled or failed.
        loop {
            let seen_seq = self.backend.blockchain().snapshot().forms_seq;
            match self.backend.boundary().call_with_fd(StateFormRequest { code_hash: *code_hash }) {
                Ok(((), passed)) => {
                    let form = (self.receive_form)(code_hash, File::from(passed));
                    let linked = self.worker.link(form).map_err(|error| {
                        Box::new(sp_blockchain::Error::Backend(format!("{error}")))
                    })?;
                    return Ok(Arc::new(linked));
                }
                Err(BoundaryError::Remote(WireError::FormPending)) => {
                    self.wait_for_forms_seq(seen_seq);
                }
                Err(error) => return Err(Box::new(error.into_blockchain_error())),
            }
        }
    }

    fn wait_for_forms_seq(&self, seen_seq: u64) {
        let mut current = self.forms_seq.lock();
        // Bound: exits when the node bumps forms_seq on form completion or compilation failure.
        loop {
            if *current > seen_seq || self.backend.blockchain().snapshot().forms_seq > seen_seq {
                return;
            }
            self.forms_ready.wait(&mut current);
        }
    }

    fn prepare_call(
        &self,
        at_hash: &H256,
    ) -> Result<(RemoteTrie, LinkedExecutor), Box<sp_blockchain::Error>> {
        let resolved = self.resolve_code(at_hash)?;
        let state = RemoteTrie::new(self.backend.boundary().clone(), at_hash, &resolved.root);
        let exec = LinkedExecutor { worker: Arc::clone(&self.worker), linked: resolved.linked };
        Ok((state, exec))
    }
}

impl fmt::Debug for RemoteCallExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteCallExecutor")
            .field("cached_forms", &self.cached_form_count())
            .finish_non_exhaustive()
    }
}

impl RuntimeVersionOf for RemoteCallExecutor {
    fn runtime_version(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
    ) -> Result<RuntimeVersion, sc_executor::error::Error> {
        let Some(code) = runtime_code.fetch_runtime_code() else {
            return Err(sc_executor::error::Error::ApiError(Box::new(BoundaryError::Unsupported)));
        };
        let encoded = self
            .worker
            .read_runtime_version(code.as_ref(), ext)
            .map_err(sc_executor::error::Error::Other)?;
        RuntimeVersion::decode(&mut encoded.as_slice())
            .map_err(|error| sc_executor::error::Error::Other(format!("{error}")))
    }
}

impl CallExecutor<Block> for RemoteCallExecutor {
    type Error = sp_blockchain::Error;
    type Backend = RemoteBackend;

    fn execution_extensions(&self) -> &ExecutionExtensions<Block> {
        &self.execution_extensions
    }

    fn call(
        &self,
        at_hash: H256,
        method: &str,
        call_data: &[u8],
        context: CallContext,
    ) -> Result<Vec<u8>, sp_blockchain::Error> {
        let mut extensions = self.extensions_for(&at_hash).map_err(|error| *error)?;
        let (state, exec) = self.prepare_call(&at_hash).map_err(|error| *error)?;
        let mut changes = OverlayedChanges::default();
        let runtime_code = prelinked_runtime_code();
        StateMachine::new(
            &state,
            &mut changes,
            &exec,
            method,
            call_data,
            &mut extensions,
            &runtime_code,
            context,
        )
        .set_parent_hash(at_hash)
        .execute()
        .map_err(|error| map_execution_error(&state, error))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "CallExecutor::contextual_call is a foreign SDK trait requiring RefCell"
    )]
    fn contextual_call(
        &self,
        at_hash: H256,
        method: &str,
        call_data: &[u8],
        changes: &core::cell::RefCell<OverlayedChanges<BlakeTwo256>>,
        proof_recorder: &Option<ProofRecorder<Block>>,
        call_context: CallContext,
        extensions: &core::cell::RefCell<Extensions>,
    ) -> sp_blockchain::Result<Vec<u8>> {
        let (state, exec) = self.prepare_call(&at_hash).map_err(|error| *error)?;
        let mut changes_guard = changes.borrow_mut();
        let mut extensions_guard = extensions.borrow_mut();
        let runtime_code = prelinked_runtime_code();
        match proof_recorder {
            Some(recorder) => {
                let recorded = TrieBackendBuilder::wrap(state.as_trie_backend())
                    .with_recorder(recorder.clone())
                    .build();
                StateMachine::new(
                    &recorded,
                    &mut changes_guard,
                    &exec,
                    method,
                    call_data,
                    &mut extensions_guard,
                    &runtime_code,
                    call_context,
                )
                .set_parent_hash(at_hash)
                .execute()
                .map_err(|error| map_execution_error(&state, error))
            }
            None => StateMachine::new(
                &state,
                &mut changes_guard,
                &exec,
                method,
                call_data,
                &mut extensions_guard,
                &runtime_code,
                call_context,
            )
            .set_parent_hash(at_hash)
            .execute()
            .map_err(|error| map_execution_error(&state, error)),
        }
    }

    fn runtime_version(&self, at_hash: H256) -> Result<RuntimeVersion, sp_blockchain::Error> {
        let code = self
            .backend
            .boundary()
            .call(StateCodeRequest { block: BlockId::Hash(at_hash) })
            .map_err(BoundaryError::into_blockchain_error)?;
        Ok(code.version.0)
    }

    fn prove_execution(
        &self,
        at_hash: H256,
        method: &str,
        call_data: &[u8],
    ) -> Result<(Vec<u8>, StorageProof), sp_blockchain::Error> {
        let (state, exec) = self.prepare_call(&at_hash).map_err(|error| *error)?;
        let mut changes = OverlayedChanges::default();
        let mut extensions = self.extensions_for(&at_hash).map_err(|error| *error)?;
        let runtime_code = prelinked_runtime_code();
        sp_state_machine::prove_execution_on_trie_backend(
            state.as_trie_backend(),
            &mut changes,
            &exec,
            method,
            call_data,
            &runtime_code,
            &mut extensions,
        )
        .map_err(|error| map_execution_error(&state, error))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn form_load_refs(
        executor: &RemoteCallExecutor,
        code_hash: &[u8; wire::CODE_HASH_BYTES],
    ) -> usize {
        executor.in_flight.lock().get(code_hash).map(Arc::strong_count).unwrap_or(0)
    }
}
