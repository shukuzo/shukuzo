//! Compiled runtimes and the versions that commit them.

use core::hash::{BuildHasher as _, BuildHasherDefault};
use std::collections::VecDeque;
use std::collections::btree_map::{BTreeMap, Entry};
use std::hash::DefaultHasher;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use std::{fs, io, thread};

use parity_scale_codec::{Decode as _, Encode as _};
use parking_lot::{Condvar, Mutex};
use sc_executor::error::WasmError;
use shukuzo_wasm_form::{Directory, FormFile};
use sp_version::RuntimeVersion;
use wasmparser::{Parser, Payload, TypeRef};
use wasmtime::{Engine, Module};

use crate::{PendingForm, Walk};

/// The size of the Blake2-256 identity of a stored blob.
pub(crate) const HASH_BYTES: usize = size_of::<sp_core::H256>();

/// Changes when the binary handed to Wasmtime changes.
pub(crate) const FORM: u8 = 1;

pub(crate) fn directory(root: &Path, engine: &Engine, worker: &Engine) -> Directory {
    let digest = BuildHasherDefault::<DefaultHasher>::new().hash_one((
        engine.precompile_compatibility_hash(),
        worker.precompile_compatibility_hash(),
        FORM,
    ));
    Directory::new(root.join(format!("{digest:016x}")))
}

pub(crate) struct Form<'engine> {
    directory: &'engine Directory,
    name: String,
}

impl<'engine> Form<'engine> {
    pub(crate) fn new(directory: &'engine Directory, hash: &[u8; HASH_BYTES], pages: u32) -> Self {
        Self { directory, name: format!("{}-{pages}", hex::encode(hash)) }
    }

    #[expect(
        clippy::option_option,
        reason = "a missing file is distinct from a module without a version"
    )]
    pub(crate) fn version(&self) -> Result<Option<Option<RuntimeVersion>>, WasmError> {
        let path = self.directory.path().join(&self.name).with_extension("version");
        let file = match fs::File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(access(error)),
        };
        // Encode writes both trailing fields even when a legacy Core API would omit them.
        let mut input = parity_scale_codec::IoReader(io::BufReader::new(file));
        let version = if bool::decode(&mut input).map_err(invalid)? {
            Some(RuntimeVersion::decode_with_version_hint(&mut input, Some(4)).map_err(invalid)?)
        } else {
            None
        };
        Ok(Some(version))
    }

    pub(crate) fn compile(&self, engine: &Engine, binary: &[u8]) -> Result<Module, WasmError> {
        self.directory
            .compile(engine, &self.name, binary)
            .map_err(|error| crate::format_module_error(&error))
    }

    pub(crate) fn link(&self, engine: &Engine) -> Result<Module, WasmError> {
        self.directory.link(engine, &self.name).map_err(|error| crate::format_module_error(&error))
    }

    pub(crate) fn complete(&self, version: Option<&RuntimeVersion>) -> Result<(), WasmError> {
        self.directory.complete(&self.name, &version.encode()).map_err(access)
    }
}

pub(crate) fn access<E: core::fmt::Display>(error: E) -> WasmError {
    WasmError::Other(format!("cannot access compiled runtime: {error}"))
}

fn invalid<E: core::fmt::Display>(error: E) -> WasmError {
    WasmError::Other(format!("cannot decode compiled runtime version: {error}"))
}

impl Walk<'_> {
    /// Retains every heap form of a code the store holds.
    pub fn retain(&mut self, hash: &[u8; HASH_BYTES]) {
        let _ = self.kept.insert(hex::encode(hash));
    }

    /// Retains this runtime and returns its version if the form is complete.
    pub fn keep(
        &mut self,
        hash: &[u8; HASH_BYTES],
        pages: Option<u64>,
    ) -> Result<Option<RuntimeVersion>, WasmError> {
        let form = Form::new(self.directory, hash, self.executor.pages(pages));
        self.retain(hash);
        match form.version()? {
            Some(version) => Ok(version),
            None => Ok(None),
        }
    }

    /// Removes earlier engines, interrupted writes and runtimes the store no longer holds.
    pub fn finish(self) -> Result<(), WasmError> {
        let engine = self.directory.path();
        // reason: directory always joins the engine digest onto the executor root.
        let root = engine.parent().expect("the engine is under the executor directory");
        for path in [root, engine] {
            let entries = match fs::read_dir(path) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(access(error)),
            };
            for entry in entries {
                let entry = entry.map_err(access)?;
                let name = entry.path();
                let hash = name
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .and_then(|stem| stem.split_once('-'));
                if name == engine
                    || (path == engine && hash.is_some_and(|(hash, _)| self.kept.contains(hash)))
                {
                    continue;
                }
                if entry.file_type().map_err(access)?.is_dir() {
                    fs::remove_dir_all(name).map_err(access)?;
                } else {
                    fs::remove_file(name).map_err(access)?;
                }
            }
        }
        Ok(())
    }
}

pub(crate) struct Completion {
    directory: Arc<Directory>,
    name: String,
    state: Mutex<Option<Outcome>>,
    ready: Condvar,
}

enum Outcome {
    Ready,
    Refused(Arc<WasmError>),
    Failed(Arc<WasmError>),
}

impl PendingForm {
    /// Waits outside the read gate until this caller's deadline.
    pub fn open(&self, deadline: Instant) -> Result<FormFile, Arc<WasmError>> {
        self.receive(Some(deadline))
    }

    /// Waits for a form on a local connection without a deadline.
    pub fn wait(&self) -> Result<FormFile, Arc<WasmError>> {
        self.receive(None)
    }

    fn receive(&self, deadline: Option<Instant>) -> Result<FormFile, Arc<WasmError>> {
        let mut state = self.0.state.lock();
        if let Some(deadline) = deadline {
            let _ = self.0.ready.wait_while_until(&mut state, |result| result.is_none(), deadline);
        } else {
            self.0.ready.wait_while(&mut state, |result| result.is_none());
        }
        match &*state {
            Some(Outcome::Ready) => {}
            Some(Outcome::Refused(error) | Outcome::Failed(error)) => {
                return Err(Arc::clone(error));
            }
            None => {
                return Err(Arc::new(WasmError::Other(String::from(
                    "runtime compilation timed out",
                ))));
            }
        }
        drop(state);
        self.0.directory.open(&self.0.name).map_err(|error| Arc::new(access(error)))
    }
}

struct Job {
    announce: bool,
    form: Arc<Completion>,
    load: Box<dyn FnOnce() -> Result<Arc<[u8]>, WasmError> + Send>,
}

struct Queue {
    jobs: Mutex<Option<VecDeque<Job>>>,
    ready: Condvar,
}

impl Queue {
    fn next(&self) -> Option<Job> {
        let mut jobs = self.jobs.lock();
        self.ready.wait_while(&mut jobs, |jobs| jobs.as_ref().is_some_and(VecDeque::is_empty));
        jobs.as_mut()?.pop_front()
    }

    fn stop(&self) {
        let jobs = self.jobs.lock().take();
        let _ = self.ready.notify_one();
        let stopped = Arc::new(WasmError::Other(String::from("runtime compiler stopped")));
        for job in jobs.into_iter().flatten() {
            job.form.finish(Outcome::Failed(Arc::clone(&stopped)));
        }
    }
}

/// The first form of either heap announces the code. A fixed form needs no worker handle.
/// Submission takes either the completion or the queue lock under the forms lock.
#[derive(Default)]
pub(crate) struct Forms {
    compiler: Option<Compiler>,
    codes: BTreeMap<[u8; HASH_BYTES], Option<PendingForm>>,
}

impl Forms {
    pub(crate) fn announce(&mut self, hash: &[u8; HASH_BYTES]) -> bool {
        if let Entry::Vacant(entry) = self.codes.entry(*hash) {
            let _ = entry.insert(None);
            return true;
        }
        false
    }

    pub(crate) fn submit<F: FnOnce() -> Result<Arc<[u8]>, WasmError> + Send + 'static>(
        &mut self,
        shared: &crate::Shared,
        hash: &[u8; HASH_BYTES],
        load: F,
    ) -> Result<PendingForm, WasmError> {
        let existing = self.codes.get(hash);
        if let Some(Some(form)) = existing
            && !matches!(*form.0.state.lock(), Some(Outcome::Failed(_)))
        {
            return Ok(form.clone());
        }
        let compiler = match &self.compiler {
            Some(compiler) => compiler,
            None => self.compiler.insert(Compiler::start(shared)?),
        };
        let name = format!("{}-d{}", hex::encode(hash), shared.heap_pages);
        let present = match compiler.directory.open(&name) {
            Ok(_) => true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(access(error)),
        };
        let form = Arc::new(Completion {
            directory: Arc::clone(&compiler.directory),
            name,
            state: Mutex::new(if present { Some(Outcome::Ready) } else { None }),
            ready: Condvar::new(),
        });
        if !present {
            let job =
                Job { announce: existing.is_none(), form: Arc::clone(&form), load: Box::new(load) };
            // reason: only dropping the compiler closes the queue.
            compiler.queue.jobs.lock().as_mut().expect("the queue is open").push_back(job);
            let _ = compiler.queue.ready.notify_one();
        }
        let handle = PendingForm(form);
        let _ = self.codes.insert(*hash, Some(handle.clone()));
        Ok(handle)
    }
}

#[clippy::has_significant_drop]
struct Compiler {
    directory: Arc<Directory>,
    queue: Arc<Queue>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Compiler {
    fn start(shared: &crate::Shared) -> Result<Self, WasmError> {
        let directory = match &shared.directory {
            Some(directory) => Arc::clone(directory),
            None => Arc::new(Directory::temporary().map_err(access)?),
        };
        let pages = shared.heap_pages;
        let queue =
            Arc::new(Queue { jobs: Mutex::new(Some(VecDeque::new())), ready: Condvar::new() });
        let jobs = Arc::clone(&queue);
        let engine = shared.worker.clone();
        #[expect(
            clippy::disallowed_methods,
            reason = "the executor owns and joins its compiler across calls"
        )]
        let thread = thread::Builder::new()
            .name(String::from("runtime-forms"))
            .spawn(move || compile(&jobs, &engine, pages))
            .map_err(access)?;
        Ok(Self { directory, queue, thread: Some(thread) })
    }
}

impl Drop for Compiler {
    fn drop(&mut self) {
        self.queue.stop();
        // A read can release the last store and its executor on the compiler thread.
        if let Some(thread) = self.thread.take()
            && thread.thread().id() != thread::current().id()
            && thread.join().is_err()
        {
            tracing::error!(target: "shukuzo::executor", "Runtime compiler panicked");
        }
    }
}

fn compile(queue: &Queue, engine: &Engine, pages: u32) {
    let idle = shukuzo_wasm_form::idle();
    // Bound: each pass takes one queued code until the executor closes the queue.
    while let Some(Job { announce, form, load }) = queue.next() {
        let result = idle.as_ref().map_err(access).and_then(|()| load());
        let state = match result {
            Ok(blob) => form.prepare(engine, &blob, pages),
            Err(error) => Outcome::Failed(Arc::new(error)),
        };
        match &state {
            Outcome::Ready if announce => tracing::info!(
                name: "compile_worker_form", target: "shukuzo::executor",
                form = %form.name, "Compiled worker runtime"
            ),
            Outcome::Refused(error) => tracing::warn!(
                name: "refuse_worker_form", target: "shukuzo::executor",
                form = %form.name, %error, "Runtime refused"
            ),
            Outcome::Failed(error) if announce => tracing::warn!(
                name: "fail_worker_form", target: "shukuzo::executor",
                form = %form.name, %error, "Cannot prepare worker runtime"
            ),
            Outcome::Ready | Outcome::Failed(_) => {}
        }
        form.finish(state);
    }
}

impl Completion {
    fn finish(&self, state: Outcome) {
        *self.state.lock() = Some(state);
        let _ = self.ready.notify_all();
    }

    fn prepare(&self, engine: &Engine, blob: &[u8], pages: u32) -> Outcome {
        let binary = match growable(blob, pages) {
            Ok(binary) => binary,
            Err(error) => return Outcome::Refused(Arc::new(error)),
        };
        match self.directory.install(engine, &self.name, &binary) {
            Ok(()) => Outcome::Ready,
            Err(error) if error.is::<io::Error>() => Outcome::Failed(Arc::new(access(error))),
            Err(error) => Outcome::Refused(Arc::new(crate::format_module_error(&error))),
        }
    }
}

fn growable(blob: &[u8], pages: u32) -> Result<Vec<u8>, WasmError> {
    let bytes =
        sp_maybe_compressed_blob::decompress(blob, sp_maybe_compressed_blob::CODE_BLOB_BOMB_LIMIT)
            .map_err(|error| WasmError::Other(format!("cannot decompress runtime: {error}")))?;
    let max = initial(&bytes)?.saturating_add(pages);
    crate::sized(crate::RuntimeBlob::new(&bytes)?, crate::Heap::Growable(max))
}

/// `RuntimeBlob` takes an absolute maximum for dynamic heaps but exposes no memory type.
fn initial(bytes: &[u8]) -> Result<u32, WasmError> {
    for part in Parser::new(0).parse_all(bytes) {
        let part = part.map_err(invalid_binary)?;
        if let Payload::ImportSection(section) = &part
            && let Some(memory) = imported(section.clone())?
        {
            return u32::try_from(memory.initial).map_err(invalid_binary);
        } else if let Payload::MemorySection(section) = part
            && let Some(memory) = section.into_iter().next()
        {
            return u32::try_from(memory.map_err(invalid_binary)?.initial).map_err(invalid_binary);
        }
    }
    Err(WasmError::Other(String::from("no memory section found")))
}

fn imported(
    section: wasmparser::ImportSectionReader<'_>,
) -> Result<Option<wasmparser::MemoryType>, WasmError> {
    for import in section.into_imports() {
        if let TypeRef::Memory(memory) = import.map_err(invalid_binary)?.ty {
            return Ok(Some(memory));
        }
    }
    Ok(None)
}

fn invalid_binary<E: core::fmt::Display>(error: E) -> WasmError {
    WasmError::Other(format!("cannot read runtime memory: {error}"))
}
