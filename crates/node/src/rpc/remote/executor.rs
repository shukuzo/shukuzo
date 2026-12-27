//! Compiler-less serving-process `CallExecutor` with a bounded compiled `FormFile` cache.

use core::fmt;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::File;
use std::sync::Arc;

use frame_metadata::RuntimeMetadataPrefixed;
use jsonrpsee::types::ErrorObjectOwned;
use parity_scale_codec::Decode as _;
use parking_lot::{Condvar, Mutex};
use sc_client_api::execution_extensions::ExecutionExtensions;
use sc_client_api::{Backend as _, CallExecutor};
use sc_executor::error::WasmError;
use sc_executor::{RuntimeVersion, RuntimeVersionOf};
use schnellru::{ByLength, LruMap};
use serde_json::value::RawValue;
use shukuzo_core::block::Block;
use shukuzo_core::memory::Budget;
use shukuzo_executor::{Linked, Worker};
use shukuzo_store::runtime;
use shukuzo_workers::serve::FormReceiver;
use sp_api::ProofRecorder;
use sp_core::traits::{
    CallContext, CodeExecutor, Externalities, FetchRuntimeCode, ReadRuntimeVersion, RuntimeCode,
};
use sp_core::{Bytes, H256};
use sp_externalities::Extensions;
use sp_runtime::generic::BlockId;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{OverlayedChanges, StateMachine, StorageProof, TrieBackendBuilder};

use crate::boundary::BoundaryError;
use crate::boundary::wire::{self, StateCodeReply, WireBlockchainError, WireError};
use crate::rpc::RpcError;
use crate::rpc::memo::Failure;
use crate::rpc::remote::backend::{RemoteBackend, RemoteTrie};
use crate::rpc::remote::cache::FlightError;
use crate::rpc::remote::metadata::{Form, Metadata};

/// One runtime call's heap holds at most this part of the process's budget, so that a call which
/// grows without end fails while the others keep room.
const HEAP_SHARE: usize = 2;

/// Serialized metadata takes this part of the metadata's room, near its weight beside the decoded.
const SERIALIZED_SHARE: usize = 8;

/// Estimated bytes of decoded metadata for each byte of its encoding: a type registry of many
/// small vectors and strings.
const DECODED_FACTOR: usize = 16;

/// Resolved linked runtime form and state-code reply for a block.
pub struct ResolvedCode {
    /// Linked compiler-less runtime form ready to invoke.
    pub linked: Arc<Linked>,
    /// Shared state-code reply holding the code hash, recorded runtime version, and state root.
    pub code: Arc<StateCodeReply>,
}

impl fmt::Debug for ResolvedCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedCode")
            .field("root", &self.code.root)
            .field("version", &self.code.version)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
enum LoadProgress {
    #[default]
    Pending,
    Ready(Arc<Linked>),
    Failed(FlightError),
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
                LoadProgress::Failed(error) => {
                    return Err(Box::new(error.clone().into_blockchain_error()));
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
            self.load.complete(LoadProgress::Failed(FlightError::Aborted));
        }
    }
}

tokio::task_local! {
    /// The memo's answer to the one call that the running task makes.
    pub(crate) static ANSWER: Result<bytes::Bytes, Failure>;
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

/// Admits one call's heap against `memory`, which holds the bytes until the instance is gone.
fn admit_heap(memory: &Arc<Budget>) -> impl FnMut(usize) -> bool + Send + use<> {
    let most = memory.limit() / HEAP_SHARE;
    let mut charge = memory.charge(0).expect("a budget admits an empty charge");
    move |bytes| bytes <= most && charge.resize(bytes).is_ok()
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
        let outcome = self
            .worker
            .call(&self.linked, ext, method, data)
            .map_err(shukuzo_executor::Failure::sdk);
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
    serialized: Metadata<RawValue>,
    decoded: Metadata<RuntimeMetadataPrefixed>,
    backend: Arc<RemoteBackend>,
    worker: Arc<Worker>,
    receive_form: FormReceiver,
    forms: Mutex<FormCache>,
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
        let memory = Arc::clone(backend.memory());
        let worker = Worker::in_process()?.with_admission(move || admit_heap(&memory));
        let worker = Arc::new(worker);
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
        let serialized = backend.metadata_bytes() / SERIALIZED_SHARE;
        let decoded = backend.metadata_bytes() - serialized;
        Self {
            serialized: Metadata::within(backend.memory(), serialized),
            decoded: Metadata::within(backend.memory(), decoded),
            backend,
            worker,
            receive_form,
            forms: Mutex::new(FormCache {
                completed: LruMap::new(ByLength::new(runtime::RUNTIMES)),
                in_flight: BTreeMap::new(),
            }),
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
        let code = self.backend.state_code_sync(at_hash)?;

        if let Some((head_hash, linked)) = self.worker.head()
            && code.code_hash == *head_hash
        {
            return Ok(ResolvedCode { linked: Arc::clone(linked), code });
        }

        let linked = self.load_form(&code.code_hash)?;
        Ok(ResolvedCode { linked, code })
    }

    /// Returns the JSON-serialized `state_getMetadata` payload for `at_hash`, cached per `code_hash`.
    pub fn serialized_metadata(
        &self,
        at_hash: &H256,
    ) -> Result<Arc<RawValue>, Box<sp_blockchain::Error>> {
        let resolved = self.resolve_code(at_hash)?;
        self.serialized.shared(&H256(resolved.code.code_hash), || {
            let opaque = self.opaque_metadata(at_hash, &resolved)?;
            let value = serde_json::value::to_raw_value(&Bytes(opaque))
                .map(Arc::<RawValue>::from)
                .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))?;
            let bytes = value.get().len();
            Ok(Form { value, bytes })
        })
    }

    /// The kept `state_getMetadata` payload for `at_hash`, without a call to the store or runtime.
    pub(crate) fn kept_metadata(&self, at_hash: &H256) -> Option<Arc<RawValue>> {
        let code = self.backend.try_cached_state_code(at_hash)?;
        self.serialized.get(&H256(code.code_hash))
    }

    /// Returns the decoded `RuntimeMetadataPrefixed` for `at_hash`, cached per `code_hash`.
    pub fn decoded_metadata(
        &self,
        at_hash: &H256,
        resolved: &ResolvedCode,
    ) -> Result<Arc<RuntimeMetadataPrefixed>, Box<sp_blockchain::Error>> {
        self.decoded.shared(&H256(resolved.code.code_hash), || {
            let opaque = self.opaque_metadata(at_hash, resolved)?;
            let value = RuntimeMetadataPrefixed::decode(&mut opaque.as_slice())
                .map(Arc::new)
                .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))?;
            Ok(Form { value, bytes: opaque.len().saturating_mul(DECODED_FACTOR) })
        })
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
    ) -> Result<Vec<u8>, Box<sp_blockchain::Error>> {
        let state = self.backend.trie(at_hash, &resolved.code.root);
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
        Vec::<u8>::decode(&mut raw.as_slice())
            .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))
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
                let error = FlightError::Boundary(Arc::new(error));
                cleanup.finish(LoadProgress::Failed(error.clone()));
                Err(Box::new(error.into_blockchain_error()))
            }
        }
    }

    fn fetch_and_link_form(
        &self,
        code_hash: &[u8; wire::CODE_HASH_BYTES],
    ) -> Result<Arc<Linked>, BoundaryError> {
        // Bound: each FormPending iteration waits for a strictly higher forms_seq until compiled or failed.
        loop {
            let seen_seq = self.backend.blockchain().snapshot().forms_seq;
            match self.backend.boundary().state_form(code_hash) {
                Ok(passed) => {
                    let form = (self.receive_form)(code_hash, File::from(passed));
                    let linked = self.worker.link(form).map_err(|error| {
                        BoundaryError::Remote(WireError::Blockchain(WireBlockchainError::Backend(
                            format!("{error}"),
                        )))
                    })?;
                    return Ok(Arc::new(linked));
                }
                Err(BoundaryError::Remote(WireError::FormPending)) => {
                    self.wait_for_forms_seq(seen_seq);
                }
                Err(error) => return Err(error),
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
        let state = self.backend.trie(at_hash, &resolved.code.root);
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
        if let Ok(answer) = ANSWER.try_with(Clone::clone) {
            return answer.map(Vec::from).map_err(|failure| {
                sp_blockchain::Error::Application(match failure {
                    Failure::Execution(source) => Box::new(source),
                    Failure::Busy | Failure::Exceeded { maximum: _ } | Failure::Join(_) => {
                        Box::new(ErrorObjectOwned::from(RpcError::Call(failure)))
                    }
                })
            });
        }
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
        let code = self.backend.state_code_sync(&at_hash).map_err(|error| *error)?;
        Ok(code.version.0.clone())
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
mod tests {
    use super::*;

    #[test]
    fn heaps_leave_the_budget_room_for_other_work() {
        let memory = Arc::new(Budget::try_new(1 << 20).unwrap());
        let limit = memory.limit();
        let mut first = admit_heap(&memory);
        assert!(first(limit / HEAP_SHARE));
        assert!(!first(limit / HEAP_SHARE + 1), "one heap stops at its share");
        let other = memory.charge(limit / 4).unwrap();
        let mut second = admit_heap(&memory);
        assert!(!second(limit / 2), "a heap is refused what other work holds");
        assert!(second(limit / 4));
        drop((first, second, other));
        assert_eq!(memory.remaining(), limit);
    }
}
