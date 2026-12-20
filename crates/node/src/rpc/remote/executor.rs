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
use crate::boundary::wire::{self, StateCodeRequest, WireError};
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

#[derive(Default)]
enum LoadProgress {
    #[default]
    Pending,
    Ready(Arc<Linked>),
    Failed(String),
}

#[derive(Default)]
struct FormLoad {
    state: Mutex<LoadProgress>,
    done: Condvar,
}

impl FormLoad {
    fn complete(&self, state: LoadProgress) {
        *self.state.lock() = state;
        let _ = self.done.notify_all();
    }

    fn wait(&self) -> Result<Arc<Linked>, Box<sp_blockchain::Error>> {
        let mut state = self.state.lock();
        // Bound: exits once the single-flight leader transitions state from Pending and notifies all waiters.
        loop {
            match &*state {
                LoadProgress::Pending => self.done.wait(&mut state),
                LoadProgress::Ready(linked) => return Ok(Arc::clone(linked)),
                LoadProgress::Failed(message) => {
                    return Err(Box::new(sp_blockchain::Error::Backend(message.clone())));
                }
            }
        }
    }
}

struct FormCache {
    completed: LruMap<[u8; wire::CODE_HASH_BYTES], Arc<Linked>, ByLength>,
    in_flight: BTreeMap<[u8; wire::CODE_HASH_BYTES], Arc<FormLoad>>,
}

#[clippy::has_significant_drop]
struct LoadCleanup<'executor> {
    forms: &'executor Mutex<FormCache>,
    code_hash: [u8; wire::CODE_HASH_BYTES],
    load: Arc<FormLoad>,
    completed: bool,
}

impl LoadCleanup<'_> {
    fn finish(mut self, state: LoadProgress) {
        {
            let mut cache = self.forms.lock();
            if let LoadProgress::Ready(linked) = &state {
                let _ = cache.completed.insert(self.code_hash, Arc::clone(linked));
            }
            let _ = cache.in_flight.remove(&self.code_hash);
        }
        self.load.complete(state);
        self.completed = true;
    }
}

impl Drop for LoadCleanup<'_> {
    fn drop(&mut self) {
        if !self.completed {
            let _ = self.forms.lock().in_flight.remove(&self.code_hash);
            self.load.complete(LoadProgress::Failed(String::from(
                "runtime form fetch aborted before completion",
            )));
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

struct RuntimeCall<'call> {
    at_hash: &'call H256,
    method: &'call str,
    data: &'call [u8],
    context: CallContext,
}

fn execute_on(
    state: &RemoteTrie,
    exec: &LinkedExecutor,
    call: &RuntimeCall<'_>,
    changes: &mut OverlayedChanges<BlakeTwo256>,
    extensions: &mut Extensions,
) -> Result<Vec<u8>, Box<sp_blockchain::Error>> {
    let runtime_code = prelinked_runtime_code();
    StateMachine::new(
        state,
        changes,
        exec,
        call.method,
        call.data,
        extensions,
        &runtime_code,
        call.context,
    )
    .set_parent_hash(*call.at_hash)
    .execute()
    .map_err(|error| Box::new(map_execution_error(state, error)))
}

/// Executes client runtime calls in the serving process on the compiler-less `Worker` over `RemoteBackend`.
pub struct RemoteCallExecutor {
    backend: Arc<RemoteBackend>,
    worker: Arc<Worker>,
    receive_form: FormReceiver,
    forms: Mutex<FormCache>,
    metadata: Mutex<LruMap<[u8; wire::CODE_HASH_BYTES], CachedMetadata, ByLength>>,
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
            forms: Mutex::new(FormCache {
                completed: LruMap::new(ByLength::new(runtime::RUNTIMES)),
                in_flight: BTreeMap::new(),
            }),
            metadata: Mutex::new(LruMap::new(ByLength::new(runtime::RUNTIMES))),
            forms_seq: Mutex::new(initial_seq),
            forms_ready: Condvar::new(),
            execution_extensions,
        }
    }

    /// Borrows the compiler-less Wasmtime worker shared by this executor.
    pub const fn worker(&self) -> &Arc<Worker> {
        &self.worker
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
            .call(StateCodeRequest { block: *at_hash })
            .map_err(|error| Box::new(error.into_blockchain_error()))?;

        if let Some((head_hash, linked)) = self.worker.head()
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
        self.cached_metadata(
            at_hash,
            &resolved,
            |entry| &mut entry.serialized,
            |opaque| {
                serde_json::value::to_raw_value(&Bytes(Vec::from(opaque)))
                    .map(Arc::<RawValue>::from)
                    .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))
            },
        )
    }

    /// Returns the decoded `RuntimeMetadataPrefixed` for `at_hash`, cached per `code_hash`.
    pub fn decoded_metadata(
        &self,
        at_hash: &H256,
        resolved: &ResolvedCode,
    ) -> Result<Arc<RuntimeMetadataPrefixed>, Box<sp_blockchain::Error>> {
        self.cached_metadata(
            at_hash,
            resolved,
            |entry| &mut entry.decoded,
            |opaque| {
                RuntimeMetadataPrefixed::decode(&mut &*opaque)
                    .map(Arc::new)
                    .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))
            },
        )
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

    fn cached_metadata<T: ?Sized, F: FnOnce(&[u8]) -> Result<Arc<T>, Box<sp_blockchain::Error>>>(
        &self,
        at_hash: &H256,
        resolved: &ResolvedCode,
        slot: fn(&mut CachedMetadata) -> &mut Option<Arc<T>>,
        parse: F,
    ) -> Result<Arc<T>, Box<sp_blockchain::Error>> {
        let existing_opaque = {
            let mut cache = self.metadata.lock();
            if let Some(entry) = cache.get(&resolved.code_hash) {
                if let Some(value) = slot(entry) {
                    return Ok(Arc::clone(value));
                }
                Some(Arc::clone(&entry.opaque))
            } else {
                None
            }
        };
        let opaque = match existing_opaque {
            Some(opaque) => opaque,
            None => self.fetch_opaque_metadata(at_hash, resolved)?,
        };
        let value = parse(&opaque)?;
        let mut cache = self.metadata.lock();
        if let Some(entry) = cache.get(&resolved.code_hash) {
            let field = slot(entry);
            if let Some(existing) = field {
                return Ok(Arc::clone(existing));
            }
            *field = Some(Arc::clone(&value));
        } else {
            let mut entry = CachedMetadata { opaque, serialized: None, decoded: None };
            *slot(&mut entry) = Some(Arc::clone(&value));
            let _ = cache.insert(resolved.code_hash, entry);
        }
        Ok(value)
    }

    fn fetch_opaque_metadata(
        &self,
        at_hash: &H256,
        resolved: &ResolvedCode,
    ) -> Result<Arc<[u8]>, Box<sp_blockchain::Error>> {
        let state = RemoteTrie::new(self.backend.boundary().clone(), at_hash, &resolved.root);
        let exec = LinkedExecutor {
            worker: Arc::clone(&self.worker),
            linked: Arc::clone(&resolved.linked),
        };
        let mut changes = OverlayedChanges::default();
        let mut extensions = self.extensions_for(at_hash)?;
        let call = RuntimeCall {
            at_hash,
            method: "Metadata_metadata",
            data: &[],
            context: CallContext::Offchain,
        };
        let raw = execute_on(&state, &exec, &call, &mut changes, &mut extensions)?;
        let opaque = OpaqueMetadata::decode(&mut raw.as_slice())
            .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))?;
        Ok(Arc::<[u8]>::from(opaque.as_slice()))
    }

    fn load_form(
        &self,
        code_hash: &[u8; wire::CODE_HASH_BYTES],
    ) -> Result<Arc<Linked>, Box<sp_blockchain::Error>> {
        let flight = {
            let mut cache = self.forms.lock();
            if let Some(linked) = cache.completed.get(code_hash) {
                return Ok(Arc::clone(linked));
            }
            match cache.in_flight.entry(*code_hash) {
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
            forms: &self.forms,
            code_hash: *code_hash,
            load: leader,
            completed: false,
        };
        match self.fetch_and_link_form(code_hash) {
            Ok(linked) => {
                cleanup.finish(LoadProgress::Ready(Arc::clone(&linked)));
                Ok(linked)
            }
            Err(error) => {
                cleanup.finish(LoadProgress::Failed(format!("{error}")));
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
            match self.backend.boundary().state_form(code_hash) {
                Ok(passed) => {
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
            .field("cached_forms", &self.forms.lock().completed.len())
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
        let call = RuntimeCall { at_hash: &at_hash, method, data: call_data, context };
        execute_on(&state, &exec, &call, &mut changes, &mut extensions).map_err(|error| *error)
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
        match proof_recorder {
            Some(recorder) => {
                let recorded = TrieBackendBuilder::wrap(state.as_trie_backend())
                    .with_recorder(recorder.clone())
                    .build();
                let runtime_code = prelinked_runtime_code();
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
            None => {
                let call = RuntimeCall {
                    at_hash: &at_hash,
                    method,
                    data: call_data,
                    context: call_context,
                };
                execute_on(&state, &exec, &call, &mut changes_guard, &mut extensions_guard)
                    .map_err(|error| *error)
            }
        }
    }

    fn runtime_version(&self, at_hash: H256) -> Result<RuntimeVersion, sp_blockchain::Error> {
        let code = self
            .backend
            .boundary()
            .call(StateCodeRequest { block: at_hash })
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
