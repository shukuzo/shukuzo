//! Compiler-less serving-process `CallExecutor` with a bounded compiled `FormFile` cache.

use core::fmt;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::File;
use std::sync::Arc;

use parking_lot::{Condvar, Mutex};
use sc_client_api::execution_extensions::ExecutionExtensions;
use sc_client_api::{Backend as _, CallExecutor};
use sc_executor::{RuntimeVersion, RuntimeVersionOf};
use schnellru::{ByLength, LruMap};
use shukuzo_core::block::Block;
use shukuzo_executor::{Linked, Worker};
use shukuzo_store::runtime::{self, RecordedVersion};
use shukuzo_wasm_form::FormFile;
use sp_api::ProofRecorder;
use sp_core::H256;
use sp_core::traits::{CallContext, Externalities, RuntimeCode};
use sp_externalities::Extensions;
use sp_runtime::generic::BlockId;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{OverlayedChanges, StorageProof};

use crate::boundary::BoundaryError;
use crate::boundary::wire::{self, StateCodeRequest, StateFormRequest, WireError};
use crate::rpc::remote::backend::RemoteBackend;

/// Trusted converter wrapping a read-only `SCM_RIGHTS` form file descriptor into a `FormFile`.
pub type FormReceiver = Arc<dyn Fn(File) -> FormFile + Send + Sync>;

/// Linked runtime form resolved either from the worker's pre-linked head or the dynamic form LRU.
pub enum LinkedForm {
    /// The worker's inherited head form, reused directly without fetching or re-linking.
    Head(Arc<Worker>),
    /// A runtime form fetched via `StateForm` and linked into the bounded form cache.
    Cached(Arc<Linked>),
}

impl LinkedForm {
    /// Borrows the underlying linked runtime form ready to invoke on the worker.
    pub fn as_linked(&self) -> &Linked {
        match self {
            Self::Head(worker) => worker.head().1,
            Self::Cached(linked) => linked,
        }
    }
}

/// Resolved linked runtime form, version, and state root for a block.
pub struct ResolvedCode {
    /// Linked compiler-less runtime form ready to invoke.
    pub linked: LinkedForm,
    /// Recorded runtime version at the block.
    pub version: RecordedVersion,
    /// Committed state root of the block.
    pub root: H256,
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

/// Executes client runtime calls in the serving process on the compiler-less `Worker` over `RemoteBackend`.
pub struct RemoteCallExecutor {
    backend: Arc<RemoteBackend>,
    worker: Arc<Worker>,
    receive_form: FormReceiver,
    forms: Mutex<LruMap<[u8; wire::CODE_HASH_BYTES], Arc<Linked>, ByLength>>,
    in_flight: Mutex<BTreeMap<[u8; wire::CODE_HASH_BYTES], Arc<FormLoad>>>,
    forms_seq: Mutex<u64>,
    forms_ready: Condvar,
    execution_extensions: ExecutionExtensions<Block>,
}

impl RemoteCallExecutor {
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
            in_flight: Mutex::new(BTreeMap::new()),
            forms_seq: Mutex::new(initial_seq),
            forms_ready: Condvar::new(),
            execution_extensions,
        }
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

        if code.code_hash == *self.worker.head().0 {
            return Ok(ResolvedCode {
                linked: LinkedForm::Head(Arc::clone(&self.worker)),
                version: code.version,
                root: code.root,
            });
        }

        let linked = self.load_form(&code.code_hash)?;
        Ok(ResolvedCode {
            linked: LinkedForm::Cached(linked),
            version: code.version,
            root: code.root,
        })
    }

    /// Borrows the underlying `RemoteBackend`.
    pub const fn backend(&self) -> &Arc<RemoteBackend> {
        &self.backend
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
                    let form = (self.receive_form)(File::from(passed));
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
        _ext: &mut dyn Externalities,
        _runtime_code: &RuntimeCode<'_>,
    ) -> Result<RuntimeVersion, sc_executor::error::Error> {
        Err(sc_executor::error::Error::ApiError(Box::new(BoundaryError::Unsupported)))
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
        _at_hash: H256,
        _method: &str,
        _call_data: &[u8],
        _context: CallContext,
    ) -> Result<Vec<u8>, sp_blockchain::Error> {
        Err(sp_blockchain::Error::Backend(String::from("runtime worker dispatch unattached")))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "CallExecutor::contextual_call is a foreign SDK trait requiring RefCell"
    )]
    fn contextual_call(
        &self,
        _at_hash: H256,
        _method: &str,
        _call_data: &[u8],
        _changes: &core::cell::RefCell<OverlayedChanges<BlakeTwo256>>,
        _proof_recorder: &Option<ProofRecorder<Block>>,
        _call_context: CallContext,
        _extensions: &core::cell::RefCell<Extensions>,
    ) -> sp_blockchain::Result<Vec<u8>> {
        Err(sp_blockchain::Error::Backend(String::from("runtime worker dispatch unattached")))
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
        _at_hash: H256,
        _method: &str,
        _call_data: &[u8],
    ) -> Result<(Vec<u8>, StorageProof), sp_blockchain::Error> {
        Err(sp_blockchain::Error::Backend(String::from("runtime worker dispatch unattached")))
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
