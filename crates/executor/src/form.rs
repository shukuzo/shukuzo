//! Compiled runtimes and the versions that commit them.

use core::hash::{BuildHasher as _, BuildHasherDefault};
use core::mem;
use std::collections::VecDeque;
use std::collections::btree_map::{BTreeMap, Entry};
use std::hash::DefaultHasher;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fs, io, thread};

use parity_scale_codec::{Decode as _, Encode as _};
use parking_lot::{Condvar, Mutex};
use rayon::{ThreadPool, ThreadPoolBuilder};
use rustix::event::{self, PollFd, PollFlags, Timespec};
use sc_executor::error::WasmError;
use shukuzo_wasm_form::{Directory, FormFile, PeerWeight};
use shukuzo_wasm_memory::{Bound, Growing};
use sp_version::RuntimeVersion;
use wasmparser::{Parser, Payload, TypeRef};
use wasmtime::{Engine, Linker, Module};

use crate::{FormError, Guest, MissingImports, PendingForm, Walk};

/// The size of the Blake2-256 identity of a stored blob.
pub(crate) const HASH_BYTES: usize = size_of::<sp_core::H256>();

/// Changes when the binary handed to Wasmtime changes.
pub(crate) const FORM: u8 = 2;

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
        let bytes =
            engine.precompile_module(binary).map_err(|error| crate::format_module_error(&error))?;
        self.directory
            .install(&self.name, &bytes)
            .map_err(|error| crate::format_module_error(&wasmtime::Error::from(error)))?;
        self.link(engine)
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

    /// Removes earlier engines, interrupted writes and runtimes the store no longer holds.
    ///
    /// Only what predates this executor goes, so its compiler can write forms meanwhile.
    pub fn finish(self) -> Result<(), WasmError> {
        let found = mem::take(&mut *self.found.lock());
        for Found { path, directory } in found {
            let hash = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.split_once('-'));
            if path.parent() == Some(self.directory.path())
                && hash.is_some_and(|(hash, _)| self.kept.contains(hash))
            {
                continue;
            }
            let removed =
                if directory { fs::remove_dir_all(&path) } else { fs::remove_file(&path) };
            if let Err(error) = removed
                && error.kind() != io::ErrorKind::NotFound
            {
                return Err(access(error));
            }
        }
        Ok(())
    }
}

/// An entry of the compile cache.
pub(crate) struct Found {
    path: PathBuf,
    directory: bool,
}

/// Every entry of the executor's root and of this engine's `directory`, except that directory.
pub(crate) fn found(directory: &Directory) -> Result<Vec<Found>, WasmError> {
    let engine = directory.path();
    // reason: directory always joins the engine digest onto the executor root.
    let root = engine.parent().expect("the engine is under the executor directory");
    let mut found = Vec::new();
    for at in [root, engine] {
        let entries = match fs::read_dir(at) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(error) => return Err(access(error)),
        };
        for entry in entries {
            let entry = entry.map_err(access)?;
            let path = entry.path();
            if path != engine {
                found.push(Found { path, directory: entry.file_type().map_err(access)?.is_dir() });
            }
        }
    }
    Ok(found)
}

pub(crate) struct Completion {
    directory: Arc<Directory>,
    name: String,
    state: Mutex<Status>,
}

enum Status {
    Pending {
        signal: Option<(Arc<UnixStream>, UnixStream)>,
        notifiers: Vec<Box<dyn FnOnce() + Send>>,
    },
    Complete(Result<(), Outcome>),
}

#[derive(Clone)]
enum Outcome {
    MissingForm(Arc<WasmError>),
    Refused(Arc<WasmError>),
    Unpreparable(Arc<crate::Unpreparable>),
}

impl Outcome {
    fn form_error(self) -> FormError {
        match self {
            Self::MissingForm(error) => FormError::MissingForm(error),
            Self::Refused(error) => FormError::Refused(error),
            Self::Unpreparable(code) => FormError::Refused(Arc::new(code.wasm())),
        }
    }

    fn call_error(self) -> crate::CallError {
        match self {
            Self::MissingForm(error) | Self::Refused(error) => {
                crate::CallError::Prepare(WasmError::Other(format!("{error}")))
            }
            Self::Unpreparable(code) => crate::CallError::Unpreparable(code),
        }
    }
}

fn failed(error: WasmError) -> Outcome {
    Outcome::MissingForm(Arc::new(error))
}

/// Whether a compilation wait honors the surrounding call stop.
#[derive(Clone, Copy)]
enum WaitMode {
    Unbounded,
    StopAware,
}

fn poll_completion(events: &mut [PollFd<'_>], mode: WaitMode) -> Option<Result<(), Outcome>> {
    if matches!(mode, WaitMode::StopAware) && crate::STOP.try_with(|_| ()).is_ok() {
        let timeout = Timespec { tv_sec: 0, tv_nsec: 20_000_000 };
        // Bound: stops once compilation finishes or the surrounding call is stopped.
        loop {
            if crate::is_stopped() {
                return None;
            }
            if let Err(error) = rustix::io::retry_on_intr(|| event::poll(events, Some(&timeout))) {
                return Some(Err(failed(access(error))));
            }
            if !events.first().expect("always polls the completion socket").revents().is_empty() {
                return Some(Ok(()));
            }
        }
    }
    if let Err(error) = rustix::io::retry_on_intr(|| event::poll(events, None)) {
        return Some(Err(failed(access(error))));
    }
    if events.first().expect("always polls the completion socket").revents().is_empty() {
        return Some(Err(failed(access(io::ErrorKind::BrokenPipe))));
    }
    Some(Ok(()))
}

impl PendingForm {
    /// Returns the compiled form if ready, `Some(Err(..))` if compilation failed or was refused,
    /// or `None` if compilation is still running on the background thread.
    pub fn try_ready(&self) -> Option<Result<FormFile, FormError>> {
        self.try_outcome().map(|result| result.map_err(Outcome::form_error))
    }

    /// Returns the completed outcome if ready; otherwise registers `on_complete` under the
    /// completion lock to run once compilation finishes (including compiler shutdown) and returns
    /// `None`.
    pub fn ready_or_notify<F: FnOnce() + Send + 'static>(
        &self,
        on_complete: F,
    ) -> Option<Result<FormFile, FormError>> {
        let outcome = {
            let mut state = self.0.state.lock();
            match &mut *state {
                Status::Pending { signal: _, notifiers } => {
                    notifiers.push(Box::new(on_complete));
                    return None;
                }
                Status::Complete(result) => result.clone(),
            }
        };
        Some(self.open_outcome(outcome).map_err(Outcome::form_error))
    }

    /// Wait for compilation or the end of the requesting connection.
    pub fn wait(&self, peer: Option<&UnixStream>) -> Result<FormFile, FormError> {
        self.wait_outcome(peer, WaitMode::Unbounded)
            .expect("a non-stop wait never returns stopped")
            .map_err(Outcome::form_error)
    }

    /// Waits for compilation, preserving [`crate::CallError::Unpreparable`] for missing imports.
    pub(crate) fn wait_call(&self) -> Result<FormFile, crate::CallError> {
        match self.wait_outcome(None, WaitMode::StopAware) {
            Some(result) => result.map_err(Outcome::call_error),
            None => Err(crate::stopped_trap()),
        }
    }

    fn try_outcome(&self) -> Option<Result<FormFile, Outcome>> {
        let outcome = {
            let state = self.0.state.lock();
            let Status::Complete(result) = &*state else { return None };
            result.clone()
        };
        Some(self.open_outcome(outcome))
    }

    fn wait_outcome(
        &self,
        peer: Option<&UnixStream>,
        mode: WaitMode,
    ) -> Option<Result<FormFile, Outcome>> {
        let mut state = self.0.state.lock();
        if let Status::Pending { signal, notifiers: _ } = &mut *state {
            // Publishing the result closes the writer and wakes every waiter.
            let ready = match signal {
                Some((reader, _)) => Arc::clone(reader),
                None => {
                    let (reader, writer) = match UnixStream::pair() {
                        Ok(pair) => pair,
                        Err(error) => return Some(Err(failed(access(error)))),
                    };
                    let reader = Arc::new(reader);
                    *signal = Some((Arc::clone(&reader), writer));
                    reader
                }
            };
            drop(state);
            let mut completion = PollFd::new(&*ready, PollFlags::IN);
            let mut both;
            let events = if let Some(socket) = peer {
                both = [completion, PollFd::new(socket, PollFlags::IN)];
                both.as_mut_slice()
            } else {
                core::slice::from_mut(&mut completion)
            };
            match poll_completion(events, mode)? {
                Ok(()) => {}
                Err(error) => return Some(Err(error)),
            }
        } else {
            drop(state);
        }
        Some(self.try_outcome().expect("publication closes the completion socket"))
    }

    fn open_outcome(&self, outcome: Result<(), Outcome>) -> Result<FormFile, Outcome> {
        outcome?;
        self.0.directory.open(&self.0.name).map_err(|error| failed(access(error)))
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

    fn close(&self, current: Option<Arc<Completion>>) {
        let jobs = self.jobs.lock().take();
        let _ = self.ready.notify_one();
        let stopped = failed(WasmError::Other(String::from("runtime compiler stopped")));
        if let Some(form) = current {
            form.finish(Err(stopped.clone()));
        }
        for job in jobs.into_iter().flatten() {
            job.form.finish(Err(stopped.clone()));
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
    /// Puts `form` before every other form that waits for its compile.
    pub(crate) fn advance(&self, form: &PendingForm) {
        let Some(compiler) = &self.compiler else { return };
        if let Some(jobs) = compiler.queue.jobs.lock().as_mut()
            && let Some(at) = jobs.iter().position(|job| Arc::ptr_eq(&job.form, &form.0))
            && let Some(job) = jobs.remove(at)
        {
            jobs.push_front(job);
        }
    }

    /// The form of `hash`, unless it is to be compiled again.
    pub(crate) fn get(&self, hash: &[u8; HASH_BYTES]) -> Option<PendingForm> {
        self.codes.get(hash)?.clone().filter(|form| {
            !matches!(*form.0.state.lock(), Status::Complete(Err(Outcome::MissingForm(_))))
        })
    }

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
        if let Some(form) = self.get(hash) {
            return Ok(form);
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
            state: Mutex::new(if present {
                Status::Complete(Ok(()))
            } else {
                Status::Pending { signal: None, notifiers: Vec::new() }
            }),
        });
        if !present {
            let mut jobs = compiler.queue.jobs.lock();
            let Some(queue) = jobs.as_mut() else {
                return Err(WasmError::Other(String::from("runtime compiler stopped")));
            };
            queue.push_back(Job {
                announce: !self.codes.contains_key(hash),
                form: Arc::clone(&form),
                load: Box::new(load),
            });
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
}

impl Compiler {
    fn start(shared: &crate::Shared) -> Result<Self, WasmError> {
        let directory = match &shared.directory {
            Some(directory) => Arc::clone(directory),
            None => Arc::new(Directory::temporary().map_err(access)?),
        };
        let pages = shared.heap_pages;
        let weight = shared.compiler_weight;
        let pool = pool(rayon::current_num_threads(), weight).map_err(access)?;
        let queue =
            Arc::new(Queue { jobs: Mutex::new(Some(VecDeque::new())), ready: Condvar::new() });
        let jobs = Arc::clone(&queue);
        let worker = Arc::clone(&shared.worker);
        #[expect(
            clippy::disallowed_methods,
            reason = "no stop waits for a compile: its form is installed whole or not at all"
        )]
        let _ = thread::Builder::new()
            .name(String::from("runtime-forms"))
            .spawn(move || {
                let mut guard = FinishOnUnwind { queue: &jobs, current: None };
                lower(weight);
                compile(&mut guard, worker.linker(), pages, pool.as_ref());
            })
            .map_err(access)?;
        Ok(Self { directory, queue })
    }
}

impl Drop for Compiler {
    fn drop(&mut self) {
        self.queue.close(None);
    }
}

#[clippy::has_significant_drop]
struct FinishOnUnwind<'queue> {
    queue: &'queue Queue,
    current: Option<Arc<Completion>>,
}

impl Drop for FinishOnUnwind<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.queue.close(self.current.take());
        }
    }
}

/// The threads of the background compiles; one CPU compiles on the queue's own thread.
pub(crate) fn pool(
    threads: usize,
    weight: PeerWeight,
) -> Result<Option<ThreadPool>, rayon::ThreadPoolBuildError> {
    if threads == 1 {
        return Ok(None);
    }
    ThreadPoolBuilder::new()
        .num_threads(threads)
        .start_handler(move |_| lower(weight))
        .build()
        .map(Some)
}

fn lower(weight: PeerWeight) {
    if let Err(error) = weight.take() {
        tracing::warn!(
            target: "shukuzo::executor",
            %error,
            "Cannot lower runtime compiler priority; compiling at default priority"
        );
    }
}

fn compile(
    guard: &mut FinishOnUnwind<'_>,
    linker: &Linker<Bound<Guest, Growing>>,
    pages: u32,
    pool: Option<&ThreadPool>,
) {
    // Bound: each pass takes one queued code until the executor closes the queue.
    while let Some(Job { announce, form, load }) = guard.queue.next() {
        guard.current = Some(Arc::clone(&form));
        let state = match load() {
            Ok(blob) => match pool {
                Some(threads) => threads.install(|| form.prepare(linker, &blob, pages)),
                None => form.prepare(linker, &blob, pages),
            },
            Err(error) => Err(failed(error)),
        };
        match &state {
            Ok(()) if announce => tracing::info!(
                name: "compile_worker_form", target: "shukuzo::executor",
                form = %form.name, "Compiled worker runtime"
            ),
            Err(Outcome::Refused(error)) => tracing::warn!(
                name: "refuse_worker_form", target: "shukuzo::executor",
                form = %form.name, %error, "Runtime refused"
            ),
            Err(Outcome::Unpreparable(code)) => tracing::warn!(
                name: "refuse_worker_form", target: "shukuzo::executor",
                form = %form.name, error = %code.wasm(), "Runtime refused"
            ),
            Err(Outcome::MissingForm(error)) if announce => tracing::warn!(
                name: "fail_worker_form", target: "shukuzo::executor",
                form = %form.name, %error, "Cannot prepare worker runtime"
            ),
            Ok(()) | Err(Outcome::MissingForm(_)) => {}
        }
        let _ = guard.current.take();
        form.finish(state);
    }
}

impl Completion {
    fn finish(&self, state: Result<(), Outcome>) {
        let previous = mem::replace(&mut *self.state.lock(), Status::Complete(state));
        if let Status::Pending { signal, notifiers } = previous {
            for notify in notifiers {
                notify();
            }
            drop(signal);
        }
    }

    fn prepare(
        &self,
        linker: &Linker<Bound<Guest, Growing>>,
        blob: &[u8],
        pages: u32,
    ) -> Result<(), Outcome> {
        let bytes = compiled(linker, blob, pages).map_err(|refused| match refused {
            crate::Refused::Imports(names) => {
                Outcome::Unpreparable(Arc::new(crate::Unpreparable::new(names)))
            }
            crate::Refused::Wasm(error) => Outcome::Refused(Arc::new(error)),
        })?;
        self.directory.install(&self.name, &bytes).map_err(|error| failed(access(error)))
    }
}

/// The form of `blob` for the workers, refused where the host lacks a function it imports.
fn compiled(
    linker: &Linker<Bound<Guest, Growing>>,
    blob: &[u8],
    pages: u32,
) -> Result<Vec<u8>, crate::Refused> {
    let module = Module::new(linker.engine(), growable(blob, pages)?)
        .map_err(|error| crate::format_module_error(&error))?;
    let _ = crate::instance_pre(linker, &module, MissingImports::Reject)?;
    Ok(module.serialize().map_err(|error| crate::format_module_error(&error))?)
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
