//! Shukuzo's executor of Substrate runtimes: the pinned SDK's engine, allocator, host functions and
//! call protocol, with the allocator borrowed in place beside the instance's memory.
//!
//! Each step names the line of `sc-executor` or `sc-executor-wasmtime` at the pinned revision that it
//! equals; `tests/executor` compares every answer with `sc_executor::WasmExecutor`'s.

#![forbid(unsafe_code)]

mod allocator;
mod form;
#[expect(
    dead_code,
    reason = "runtimes call the interface through `HostFunctions`; its native functions have no caller"
)]
mod host;
mod wide_multiply;
mod worker;

use core::fmt;
use core::hash::BuildHasherDefault;
use core::num::NonZeroU32;
use core::panic::AssertUnwindSafe;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::DefaultHasher;
use std::path::Path;
use std::sync::Arc;

use allocator::HeapAllocator;
use parity_scale_codec::{Decode as _, Encode as _};
use parking_lot::{Condvar, Mutex};
use sc_executor::RuntimeVersionOf;
use sc_executor::error::{Backtrace, Error, MessageWithBacktrace, WasmError};
use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_executor_common::util;
use sc_executor_common::wasm_runtime::HeapAllocStrategy;
use schnellru::{ByLength, LruMap};
use shukuzo_wasm_form::{Directory, PeerWeight};
use shukuzo_wasm_memory::{
    Access, Bound, BoundStore, FixedView, Growing, InstantiateError, Stop, View,
};
use sp_core::traits::{
    CallContext, CodeExecutor, Externalities, FetchRuntimeCode as _, ReadRuntimeVersion,
    RuntimeCode,
};
use sp_version::RuntimeVersion;
use sp_wasm_interface::{
    Function, FunctionContext, HostFunctions as _, Pointer, Value, ValueType, WordSize,
};
use wasmtime::{
    Caller, Engine, ExternType, FuncType, InstanceAllocationStrategy, InstancePre, Linker, Module,
    OptLevel, PoolingAllocationConfig, Store, Val, ValType, WasmFeatures,
};

/// The wasm page, in bytes.
const PAGE_BYTES: usize = 65536;

/// sc-executor-wasmtime's engine values for a static heap (`runtime.rs:232-330`): the native stack
/// it restores, and the pooling allocator's warm slots, table elements and memory pages.
const NATIVE_STACK: usize = 1024 * 1024;
const WARM_SLOTS: u32 = 4;
const TABLE_ELEMENTS: usize = 8192;
const MEMORY_BYTES: usize = 0x10000 * PAGE_BYTES;

/// Wasmtime 50's limit on an instance's bytes. It only checks, and must not refuse what the SDK's
/// 128 KiB admits: Wasmtime 50 lays out an entity in at most four times the bytes Wasmtime 8 counts
/// (an imported function: 64 against 16), so an instance within that limit takes at most 523,504
/// bytes here, as 8,177 imported functions. Above it the SDK refuses and Shukuzo accepts.
const POOL_INSTANCE_BYTES: usize = 1024 * 1024;

/// The WebAssembly features `sc-executor-wasmtime` at the pinned SDK revision keeps enabled after
/// disabling reference types, SIMD, bulk memory, multi-value, multi-memory, threads and memory64
/// (`runtime.rs:270-296`).
///
/// [`Stop`] revokes linear memory with `mprotect(PROT_NONE)` and relies on every guest
/// linear-memory access trapping through Wasmtime's signal handler: bulk memory (`memory.copy`,
/// `memory.fill`, `memory.init`), threads, and GC must stay disabled while `Stop` is in use.
const WASM_FEATURES: WasmFeatures = WasmFeatures::FLOATS
    .union(WasmFeatures::MUTABLE_GLOBAL)
    .union(WasmFeatures::SIGN_EXTENSION)
    .union(WasmFeatures::SATURATING_FLOAT_TO_INT);

const _: () = assert!(
    !WASM_FEATURES
        .intersects(WasmFeatures::BULK_MEMORY.union(WasmFeatures::THREADS).union(WasmFeatures::GC)),
    "Stop requires every guest linear-memory access to trap through Wasmtime's signal handler",
);

/// A host call made while no heap exists, which only a start function can make.
const NO_HEAP: &str = "the runtime called the host before its instance existed";

/// The engine self-test's module: two pages of memory, exported, and one data byte at 0.
///
/// `(module (memory (export "memory") 2 2) (data (i32.const 0) "\2a"))`.
const PROBE: [u8; 35] = [
    0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00, // magic, version 1
    0x05, 0x04, 0x01, 0x01, 0x02, 0x02, // memory section: one memory, 2..=2 pages
    0x07, 0x0A, 0x01, 0x06, b'm', b'e', b'm', b'o', b'r', b'y', 0x02, 0x00, // export "memory"
    0x0B, 0x07, 0x01, 0x00, 0x41, 0x00, 0x0B, 0x01, PROBE_BYTE, // data: 0x2a at 0
];
const PROBE_BYTE: u8 = 0x2A;

/// The host functions every runtime runs with: Subtensor's tuple (`node/src/client.rs`), including
/// the `frame-benchmarking` interface, which Finney's genesis code imports.
// plainstyle-allow(type-alias): the SDK registers host functions as a tuple type, which no struct can stand in for.
pub type HostFunctions = (
    (sp_io::SubstrateHostFunctions, host::benchmarking::HostFunctions),
    (
        sp_crypto_ec_utils::bls12_381::host_calls::HostFunctions,
        cumulus_primitives_proof_size_hostfunction::storage_proof_size::HostFunctions,
    ),
);

/// Runs runtimes of one chain with [`HostFunctions`].
#[derive(Clone)]
pub struct Executor {
    shared: Arc<Shared>,
}

/// The files retained by one importing store at open.
pub struct Walk<'engine> {
    directory: &'engine Directory,
    found: &'engine Mutex<Vec<form::Found>>,
    kept: BTreeSet<String>,
}

/// The engine and host functions of the calls that decide no block: the zygote's in a worker, and
/// those of the calls that can be stopped in the node.
pub struct Worker {
    linker: Linker<Bound<Guest, Growing>>,
    head: Option<([u8; form::HASH_BYTES], Arc<Linked>)>,
    /// Makes the empty linear memory of each instance.
    heap: Box<dyn Fn(&Linked) -> Growing + Send + Sync>,
}

/// A runtime ready for calls in this worker.
#[clippy::has_significant_drop]
pub struct Linked {
    instance: InstancePre<Bound<Guest, Growing>>,
    /// It ends after the file's mapping.
    apart: shukuzo_allocator::Apart,
}

impl Drop for Linked {
    fn drop(&mut self) {
        self.apart.unmap();
    }
}

/// One shared completion per authenticated code, including a refusal.
#[derive(Clone)]
pub struct PendingForm(Arc<form::Completion>);

/// Why a code has no form for the workers.
#[derive(Debug, Clone)]
pub enum FormError {
    /// The form could not be made or read; a later request makes it again.
    MissingForm(Arc<WasmError>),
    /// The workers cannot run the code.
    Refused(Arc<WasmError>),
}

impl fmt::Display for FormError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (Self::MissingForm(source) | Self::Refused(source)) = self;
        fmt::Display::fmt(source, f)
    }
}

impl core::error::Error for FormError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        let (Self::MissingForm(source) | Self::Refused(source)) = self;
        source.source()
    }
}

struct Shared {
    /// One engine for every runtime: under a static heap no engine value depends on the runtime.
    linker: Linker<Bound<Guest, FixedView>>,
    directory: Option<Arc<Directory>>,
    /// What earlier processes left beside this engine's directory and in it, until a walk ends.
    found: Mutex<Vec<form::Found>>,
    /// Runs the calls that a [`Stop`] ends, and its engine compiles the workers' forms.
    worker: Arc<Worker>,
    compiler_weight: PeerWeight,
    forms: Mutex<form::Forms>,
    runtimes: Mutex<Runtimes>,
    instances: Instances,
    /// `HeapAllocStrategy::Static { extra_pages }`.
    heap_pages: u32,
}

/// Code this binary cannot prepare: the host functions it imports that the binary lacks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unpreparable {
    imports: Vec<String>,
}

impl Unpreparable {
    /// Code refused for the `imports` the host lacks.
    pub const fn new(imports: Vec<String>) -> Self {
        Self { imports }
    }

    /// The imports the host lacks, each `module:function`.
    pub fn imports(&self) -> &[String] {
        &self.imports
    }

    /// The refusal as the SDK states it.
    fn wasm(&self) -> WasmError {
        missing(&self.imports)
    }
}

/// A call's failure: code this binary cannot prepare, or any other failure as the SDK states it.
#[derive(Debug)]
pub enum Failure {
    /// The code needs host functions this binary lacks.
    Unpreparable(Arc<Unpreparable>),
    /// Any other failure.
    Sdk(Box<Error>),
}

impl Failure {
    /// The failure as the SDK states it.
    pub fn sdk(self) -> Error {
        match self {
            Self::Unpreparable(code) => Error::RuntimeConstruction(code.wasm()),
            Self::Sdk(source) => *source,
        }
    }

    fn of(failure: CallError, method: &str) -> Self {
        if let CallError::Unpreparable(code) = failure {
            return Self::Unpreparable(code);
        }
        Self::Sdk(Box::new(sdk(failure, method)))
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unpreparable(code) => {
                fmt::Display::fmt(&Error::RuntimeConstruction(code.wasm()), f)
            }
            Self::Sdk(source) => fmt::Display::fmt(source, f),
        }
    }
}

impl core::error::Error for Failure {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Unpreparable(_) => None,
            Self::Sdk(source) => core::error::Error::source(source),
        }
    }
}

/// The SDK's refusal of a module whose function `imports` no host function provides.
fn missing(imports: &[String]) -> WasmError {
    let quoted: Vec<_> = imports.iter().map(|name| format!("'{name}'")).collect();
    WasmError::Other(format!(
        "runtime requires function imports which are not present on the host: {}",
        quoted.join(", ")
    ))
}

/// Why a module was refused: imports the host lacks, or another fault of the module.
enum Refused {
    /// The function imports, each `module:function`, that no host function provides.
    Imports(Vec<String>),
    /// Any other fault, as the SDK states it.
    Wasm(WasmError),
}

impl From<WasmError> for Refused {
    fn from(source: WasmError) -> Self {
        Self::Wasm(source)
    }
}

impl Refused {
    /// The refusal as the SDK states it.
    fn wasm(self) -> WasmError {
        match self {
            Self::Imports(names) => missing(&names),
            Self::Wasm(source) => source,
        }
    }
}

/// Prepared runtimes by code hash and heap pages, and those being prepared, which eviction never
/// reaches: one runtime compiles once however small the cache is.
struct Runtimes {
    ready: LruMap<Id<Vec<u8>>, Arc<Runtime>, ByLength, BuildHasherDefault<DefaultHasher>>,
    worker:
        LruMap<[u8; form::HASH_BYTES], Arc<Linked>, ByLength, BuildHasherDefault<DefaultHasher>>,
    preparing: HashMap<Id<Vec<u8>>, Preparing, BuildHasherDefault<DefaultHasher>>,
    /// The code refused for imports the host lacks, by code hash, in place of its runtime under
    /// any heap; never evicted, so the refusal answers every later call in this process, and a
    /// newer binary prepares the code again.
    refused: HashMap<Vec<u8>, Arc<Unpreparable>, BuildHasherDefault<DefaultHasher>>,
}

struct Preparing {
    prepared: Arc<Prepared>,
    waiters: usize,
}

impl Runtimes {
    fn new(kept: NonZeroU32) -> Self {
        Self {
            ready: LruMap::with_hasher(ByLength::new(kept.get()), BuildHasherDefault::new()),
            worker: LruMap::with_hasher(ByLength::new(kept.get()), BuildHasherDefault::new()),
            preparing: HashMap::with_hasher(BuildHasherDefault::new()),
            refused: HashMap::with_hasher(BuildHasherDefault::new()),
        }
    }

    /// Records what ended the preparation of `id`, for later calls and in `state` for the callers
    /// already waiting on it.
    fn settle(
        &mut self,
        id: &Id<Vec<u8>>,
        state: &mut Option<Result<Arc<Runtime>, Arc<Unpreparable>>>,
        result: Result<Arc<Runtime>, Refused>,
    ) -> Result<Arc<Runtime>, CallError> {
        let settled = match result {
            Ok(runtime) => {
                let _ = self.ready.insert(id.clone(), Arc::clone(&runtime));
                Ok(runtime)
            }
            // reason: the refused code is held in place of its runtime, so its preparation ends
            // with it, and every later caller reads the refusal.
            Err(Refused::Imports(imports)) => {
                let refusal = Arc::new(Unpreparable::new(imports));
                let _ = self.refused.insert(id.code_hash.clone(), Arc::clone(&refusal));
                Err(refusal)
            }
            // Every caller holding this preparation tries it again in turn, as each SDK caller
            // does after a failure; the last removes it, so no second one exists beside it.
            Err(Refused::Wasm(error)) => return Err(CallError::Prepare(error)),
        };
        let _ = self.preparing.remove(id);
        state.insert(settled).clone().map_err(CallError::Unpreparable)
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Id<T> {
    code_hash: T,
    heap_pages: u32,
}

impl PartialEq<Id<Vec<u8>>> for Id<&[u8]> {
    fn eq(&self, other: &Id<Vec<u8>>) -> bool {
        self.code_hash == other.code_hash && self.heap_pages == other.heap_pages
    }
}

/// A runtime being prepared. Its first caller holds `state` while it prepares, and the others wait
/// on it and read how the preparation ended; nobody waits on the cache's lock.
struct Prepared {
    state: Mutex<Option<Result<Arc<Runtime>, Arc<Unpreparable>>>>,
}

/// One caller of a preparation. The last to leave an unsettled one removes it, also by unwinding.
#[clippy::has_significant_drop]
struct Waiter<'exec> {
    runtimes: &'exec Mutex<Runtimes>,
    id: &'exec Id<Vec<u8>>,
    prepared: &'exec Arc<Prepared>,
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        let mut runtimes = self.runtimes.lock();
        // A settled preparation has left the map, where another of the same code may follow it.
        if let Some(entry) = runtimes.preparing.get_mut(self.id)
            && Arc::ptr_eq(&entry.prepared, self.prepared)
        {
            entry.waiters -= 1;
            if entry.waiters == 0 {
                let _ = runtimes.preparing.remove(self.id);
            }
        }
    }
}

struct Runtime {
    instance_pre: InstancePre<Bound<Guest, FixedView>>,
    version: Option<RuntimeVersion>,
}

tokio::task_local! {
    static IMPORT: ();
    static STOP: Arc<Stop>;
}

/// Let verification and import use the on-chain reserve. The SDK calls runtime APIs with
/// off-chain heaps even during consensus checks, so admission must leave their context intact.
pub async fn importing<F: Future>(work: F) -> F::Output {
    IMPORT.scope((), work).await
}

/// Runs `work`, whose runtime calls end when `stop` says so. What decides a block has no such end,
/// so these calls run in the workers' engine and never in the one that executes blocks.
pub fn stopped_by<T, F: FnOnce() -> T>(stop: Arc<Stop>, work: F) -> T {
    STOP.sync_scope(stop, work)
}

/// Whether the surrounding [`stopped_by`] scope has been asked to stop.
#[must_use]
pub fn is_stopped() -> bool {
    STOP.try_with(|stop| stop.is_stopped()).unwrap_or(false)
}

/// Marks the surrounding [`stopped_by`] scope as running if no start time has been recorded yet.
pub fn mark_began() {
    // reason: calls outside a stopped_by scope have no preemption clock to start.
    STOP.try_with(|stop| stop.begin()).unwrap_or(());
}

/// The engine's pooling slots (`runtime.rs:109-131`). A lone slot is shared. In larger pools
/// the last slot is reserved for on-chain calls and block import.
struct Instances {
    count: u32,
    taken: Mutex<u32>,
    onchain: Condvar,
    offchain: Condvar,
}

/// Reasons a runtime call fails. The SDK's error for each, which `CodeExecutor` returns, is
/// built by `sdk` at the trait's boundary.
#[derive(Debug)]
enum CallError {
    /// The instance's allocator refused to place the input.
    Allocate(sc_allocator::Error),
    /// The legacy version read's engine or module was not created.
    CreateModule(WasmError),
    /// The input is longer than a wasm word counts.
    InputTooLarge,
    /// The module did not instantiate.
    Instantiate(wasmtime::Error),
    /// The called export is not a function.
    InvalidExport,
    /// The called export does not take two `u32`s and return a `u64`.
    InvalidExportSignature,
    /// `__heap_base` is not a global.
    InvalidHeapBaseKind,
    /// `__heap_base` is not an `i32`.
    InvalidHeapBaseType,
    /// The input's allocation lies outside the memory.
    InvalidInputRange,
    /// The `memory` export is not a memory.
    InvalidMemory,
    /// The output the runtime returned lies outside the memory.
    InvalidOutputRange,
    /// The called method is not exported.
    MissingExport,
    /// The module exports no `__heap_base`.
    MissingHeapBase,
    /// The module exports no `memory`.
    MissingMemory,
    /// The runtime trapped after it registered a panic message, attached.
    Panic(Box<MessageWithBacktrace>),
    /// The runtime was not prepared.
    Prepare(WasmError),
    /// The runtime trapped; the trap's message is attached.
    Trap(Box<MessageWithBacktrace>),
    /// The code needs host functions this binary lacks.
    Unpreparable(Arc<Unpreparable>),
    /// The call unwound out of its externalities scope.
    Unwind(Box<Error>),
}

/// Reasons a host function fails. Each reads as the trap the SDK's generated host function
/// raises for it, which is all the runtime sees.
#[derive(Debug)]
enum HostError {
    /// The allocator refused an allocation; its error is attached.
    Allocate(sc_allocator::Error),
    /// The allocator refused to release an allocation; its error is attached.
    Deallocate(sc_allocator::Error),
    /// An argument could not be read from the runtime's memory.
    InvalidArgument(Box<Argument>),
    /// A read lies outside the runtime's memory.
    InvalidReadRange,
    /// A write lies outside the runtime's memory.
    InvalidWriteRange,
    /// The runtime called the host before its instance existed.
    MissingHeap,
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allocate(source) | Self::Deallocate(source) => write!(f, "{source}"),
            Self::InvalidArgument(argument) => {
                let Argument { source, name, function, interface } = &**argument;
                write!(
                    f,
                    "{source}: could not marshal the '{name}' argument through the WASM FFI boundary while executing '{function}' from interface '{interface}'"
                )
            }
            Self::InvalidReadRange => f.write_str("Other: memory read is out of bounds"),
            Self::InvalidWriteRange => f.write_str("Other: memory write is out of bounds"),
            Self::MissingHeap => f.write_str(NO_HEAP),
        }
    }
}

impl core::error::Error for HostError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Allocate(source) | Self::Deallocate(source) => Some(source),
            Self::InvalidArgument(argument) => Some(&argument.source),
            Self::InvalidReadRange | Self::InvalidWriteRange | Self::MissingHeap => None,
        }
    }
}

/// An argument of a host function that could not be read from the runtime's memory.
#[derive(Debug)]
struct Argument {
    /// Why the read failed.
    source: HostError,
    /// The argument, as the SDK's interface names it.
    name: &'static str,
    /// The host function, as the SDK's interface names it.
    function: &'static str,
    /// The SDK's interface that declares the function.
    interface: &'static str,
}

/// `source`, the failure to read the argument `name` of `function` in `interface`.
fn argument(
    source: HostError,
    name: &'static str,
    function: &'static str,
    interface: &'static str,
) -> HostError {
    HostError::InvalidArgument(Box::new(Argument { source, name, function, interface }))
}

/// What becomes of a module's import that the host functions lack.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MissingImports {
    /// The module is refused.
    Reject,
    /// The import is stubbed with a function that traps when called.
    Stub,
}

/// A taken slot, released when dropped.
#[clippy::has_significant_drop]
pub struct Slot<'instances>(&'instances Instances);

/// The store's data for one call.
#[derive(Default)]
struct Guest {
    /// Present once the instance exists.
    heap: Option<HeapAllocator>,
    panic_message: Option<String>,
}

/// One host borrow. A growth ends before any slice of the new extent is taken.
struct HostCall<'caller, V: View>(Access<'caller, Guest, V>);

fn config() -> wasmtime::Config {
    let mut config = wasmtime::Config::new();
    let _ = config.memory_reservation(u64::try_from(MEMORY_BYTES).expect("wasm32 fits in u64"));
    let _ = config.max_wasm_stack(NATIVE_STACK);
    let _ = config.wasm_features(WasmFeatures::all(), false);
    let _ = config.wasm_features(WASM_FEATURES, true);
    // RuntimeBlob admits chain input before the executor lowers known integer products.
    let _ = config.wasm_wide_arithmetic(true);
    let _ = config.memory_guaranteed_dense_image_size(u64::MAX);
    // Mach ports need a thread, which a forked worker does not have.
    let _ = config.macos_use_mach_ports(false);
    // Wasmtime names and walks frames without the tables that debuggers and unwinders read.
    let _ = config.debug_symbols(false);
    let _ = config.native_unwind_info(false);

    config
}

fn compiler() -> wasmtime::Config {
    let mut config = config();
    let _ = config.cranelift_opt_level(OptLevel::SpeedAndSize);
    let _ = config.cranelift_nan_canonicalization(false);
    config
}

impl Executor {
    /// An executor whose runtimes have `heap_pages` beyond their own, `instances` running at once and
    /// `runtimes` kept linked, compiled code kept under `cache_path`.
    pub fn try_new(
        heap_pages: u32,
        instances: NonZeroU32,
        runtimes: NonZeroU32,
        cache_path: Option<&Path>,
    ) -> Result<Self, WasmError> {
        // sc-executor-wasmtime's `common_config` (`runtime.rs:232-330`) before the choice of pooling
        // and copy-on-write initialization.
        let mut config = compiler();
        let copy_on_write = reuse_restores_memory(&config)?;
        if !copy_on_write {
            tracing::warn!(
                "You're running on a system with a broken `madvise(MADV_DONTNEED)` implementation. This will result in lower performance."
            );
        }
        let _ = config.memory_init_cow(copy_on_write);
        let _ = config.allocation_strategy(pooling(instances.get()));
        let worker = Worker::compiling(
            compiler().parallel_compilation(rayon::current_num_threads() > 1),
            heap_pages,
        )?;
        let engine = engine(&config)?;
        let compiler_weight = PeerWeight::below_caller();
        let directory = cache_path
            .map(|path| Arc::new(form::directory(path, &engine, worker.linker().engine())));
        let found = match &directory {
            Some(directory) => form::found(directory)?,
            None => Vec::new(),
        };
        Ok(Self {
            shared: Arc::new(Shared {
                linker: linker(&engine)?,
                directory,
                found: Mutex::new(found),
                worker: Arc::new(worker),
                compiler_weight,
                forms: Mutex::default(),
                runtimes: Mutex::new(Runtimes::new(runtimes)),
                instances: Instances::new(instances),
                heap_pages,
            }),
        })
    }

    /// An executor for one code that no block runs yet: it keeps that one module in memory and
    /// writes no file.
    pub fn in_memory(&self) -> Result<Self, WasmError> {
        let mut config = compiler();
        let _ = config.memory_init_cow(false);
        let _ = config.allocation_strategy(pooling(1));
        let shared = &*self.shared;
        Ok(Self {
            shared: Arc::new(Shared {
                linker: linker(&engine(&config)?)?,
                directory: None,
                found: Mutex::default(),
                worker: Arc::clone(&shared.worker),
                compiler_weight: shared.compiler_weight,
                forms: Mutex::default(),
                runtimes: Mutex::new(Runtimes::new(NonZeroU32::MIN)),
                instances: Instances::new(NonZeroU32::MIN),
                heap_pages: shared.heap_pages,
            }),
        })
    }

    /// Whether the runtime `hash` names is compiled for this executor's own heap.
    pub fn holds(&self, hash: &[u8; form::HASH_BYTES]) -> Result<bool, WasmError> {
        let shared = &*self.shared;
        let id = Id { code_hash: hash.as_slice(), heap_pages: shared.heap_pages };
        if shared.runtimes.lock().ready.peek(&id).is_some() {
            return Ok(true);
        }
        match &shared.directory {
            Some(directory) => {
                Ok(form::Form::new(directory, hash, shared.heap_pages).version()?.is_some())
            }
            None => Ok(false),
        }
    }

    /// Whether the workers' heap holds what the SDK gives a call under the state's `heap_pages`.
    pub fn heap_suffices(&self, heap_pages: Option<u64>) -> bool {
        self.pages(heap_pages) <= self.shared.heap_pages
    }

    /// The form of `hash` that waits, was compiled or was refused.
    pub fn form(&self, hash: &[u8; form::HASH_BYTES]) -> Option<PendingForm> {
        self.shared.forms.lock().get(hash)
    }

    /// Queues an authenticated runtime once, leaving the caller free to release its read permit.
    pub fn worker_form<F: FnOnce() -> Result<Arc<[u8]>, WasmError> + Send + 'static>(
        &self,
        hash: &[u8; form::HASH_BYTES],
        load: F,
    ) -> Result<PendingForm, WasmError> {
        self.shared.forms.lock().submit(&self.shared, hash, load)
    }

    /// Compiles `form` before every other form that waits.
    pub fn advance(&self, form: &PendingForm) {
        self.shared.forms.lock().advance(form);
    }

    /// Concurrent off-chain calls the executor admits, leaving one instance reserved for on-chain work.
    pub fn offchain_limit(&self) -> usize {
        usize::try_from(self.shared.instances.offchain_limit())
            .expect("instance count fits in usize")
    }

    /// Starts the importing store's walk of its compiled runtimes.
    pub fn walk(&self) -> Option<Walk<'_>> {
        let shared = &*self.shared;
        shared.directory.as_ref().map(|directory| Walk {
            directory,
            found: &shared.found,
            kept: BTreeSet::new(),
        })
    }

    /// `CodeExecutor::call`, failing with the refusal of code this binary cannot prepare as its
    /// own value.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the code, or any other failure as the SDK states it.
    pub fn execute_call(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
        method: &str,
        data: &[u8],
        context: CallContext,
    ) -> Result<Vec<u8>, Failure> {
        self.contextual_call(ext, runtime_code, method, data, context)
            .map_err(|failure| Failure::of(failure, method))
    }

    /// `RuntimeVersionOf::runtime_version`, failing with the refusal of code this binary cannot
    /// prepare as its own value.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the code, or any other failure as the SDK states it.
    pub fn version(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
    ) -> Result<RuntimeVersion, Failure> {
        let heap_pages = self.pages(runtime_code.heap_pages);
        let runtime = self
            .runtime(ext, runtime_code, heap_pages)
            .map_err(|failure| Failure::of(failure, "Core_version"))?;
        let Some(version) = runtime.version.clone() else {
            return Err(Failure::Sdk(Box::new(Error::ApiError(Box::<
                dyn core::error::Error + Send + Sync,
            >::from(
                "Unknown version"
            )))));
        };
        Ok(version)
    }

    /// The engine every runtime is compiled and instantiated in.
    #[cfg(feature = "testing")]
    pub fn engine(&self) -> &Engine {
        self.shared.linker.engine()
    }

    /// Holds an off-chain instance while an import test advances the chain.
    #[cfg(any(test, feature = "testing"))]
    pub fn occupy_offchain(&self) -> Slot<'_> {
        self.shared.instances.take(CallContext::Offchain)
    }

    /// `WasmExecutor::uncached_call` (`executor.rs:378-449`): `export_name` of `runtime_blob`,
    /// compiled for this one call with the executor's heap in an engine of its own, whose instance
    /// takes no shared slot, and with stubs for the imports the host lacks where
    /// `missing` is `Stub`. No version is read and nothing is cached. It fails with the SDK's
    /// error, as `WasmExecutor::uncached_call` does, boxed, since that error is over 48 bytes.
    pub fn uncached_call(
        &self,
        runtime_blob: RuntimeBlob,
        ext: &mut dyn Externalities,
        missing: MissingImports,
        export_name: &str,
        call_data: &[u8],
    ) -> Result<Vec<u8>, Box<Error>> {
        self.uncached(runtime_blob, ext, missing, export_name, call_data)
            .map_err(|failure| Box::new(sdk(failure, export_name)))
    }

    /// The execution heap for a stored SDK heap setting.
    fn pages(&self, pages: Option<u64>) -> u32 {
        match pages {
            // reason: the SDK reads `:heappages` into `Static { extra_pages: h as _ }`.
            Some(pages) => allocator::low_u32(pages),
            None => self.shared.heap_pages,
        }
    }

    fn context_heap_pages(&self, runtime_code: &RuntimeCode<'_>, context: CallContext) -> u32 {
        match context {
            CallContext::Offchain => self.shared.heap_pages,
            CallContext::Onchain => self.pages(runtime_code.heap_pages),
        }
    }

    fn contextual_call(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
        method: &str,
        data: &[u8],
        context: CallContext,
    ) -> Result<Vec<u8>, CallError> {
        tracing::trace!(target: "executor", %method, "Executing function");
        if let Ok(stopped) = STOP.try_with(|stop| stop.is_stopped()) {
            if stopped {
                return Err(stopped_trap());
            }
            let form = self.worker_runtime(runtime_code)?;
            return self.shared.worker.invoke(&form, ext, method, data);
        }
        let heap_pages = self.context_heap_pages(runtime_code, context);
        let runtime = self.runtime(ext, runtime_code, heap_pages)?;
        match sc_executor::with_externalities_safe(
            ext,
            AssertUnwindSafe(|| runtime.call(&self.shared, method, data, context)),
        ) {
            Ok(result) => result,
            Err(unwound) => Err(CallError::Unwind(Box::new(unwound))),
        }
    }

    /// `uncached_call`, failing with this crate's error.
    fn uncached(
        &self,
        runtime_blob: RuntimeBlob,
        ext: &mut dyn Externalities,
        missing: MissingImports,
        export_name: &str,
        call_data: &[u8],
    ) -> Result<Vec<u8>, CallError> {
        let executor = self.in_memory().map_err(CallError::CreateModule)?;
        let linker = &executor.shared.linker;
        let binary = sized(runtime_blob, Heap::Fixed(self.shared.heap_pages))
            .map_err(CallError::CreateModule)?;
        let module = Module::new(linker.engine(), binary)
            .map_err(|error| CallError::CreateModule(format_module_error(&error)))?;
        let instance_pre = instance_pre(linker, &module, missing)
            .map_err(|refused| CallError::CreateModule(refused.wasm()))?;
        match sc_executor::with_externalities_safe(
            ext,
            AssertUnwindSafe(|| {
                invoke(&instance_pre, FixedView::default(), export_name, call_data)
            }),
        ) {
            Ok(result) => result,
            Err(unwound) => Err(CallError::Unwind(Box::new(unwound))),
        }
    }

    /// `code` for the workers' engine, compiled and linked there once.
    fn worker_runtime(&self, code: &RuntimeCode<'_>) -> Result<Arc<Linked>, CallError> {
        let mut fetched = None;
        let hash = match <[u8; form::HASH_BYTES]>::try_from(code.hash.as_slice()) {
            Ok(hash) => hash,
            Err(_) => {
                // reason: the SDK names substitutes by a process-local 64-bit hash.
                let bytes =
                    code.fetch_runtime_code().ok_or(CallError::Prepare(WasmError::CodeNotFound))?;
                let hash = sp_crypto_hashing::blake2_256(&bytes);
                fetched = Some(bytes);
                hash
            }
        };
        {
            let mut runtimes = self.shared.runtimes.lock();
            if let Some(refused) = runtimes.refused.get(code.hash.as_slice()) {
                return Err(CallError::Unpreparable(Arc::clone(refused)));
            }
            if let Some(linked) = runtimes.worker.get(&hash) {
                return Ok(Arc::clone(linked));
            }
        }
        let bytes = match fetched {
            Some(bytes) => bytes,
            None => code.fetch_runtime_code().ok_or(CallError::Prepare(WasmError::CodeNotFound))?,
        };
        let bytes = Arc::<[u8]>::from(bytes);
        let form = self.worker_form(&hash, move || Ok(bytes)).map_err(CallError::Prepare)?;
        self.advance(&form);
        let file = match form.wait_call() {
            Ok(file) => file,
            Err(CallError::Unpreparable(refusal)) => {
                let _ = self
                    .shared
                    .runtimes
                    .lock()
                    .refused
                    .insert(code.hash.clone(), Arc::clone(&refusal));
                return Err(CallError::Unpreparable(refusal));
            }
            Err(error) => return Err(error),
        };
        let linked = Arc::new(self.shared.worker.link(file).map_err(CallError::Prepare)?);
        let _ = self.shared.runtimes.lock().worker.insert(hash, Arc::clone(&linked));
        Ok(linked)
    }

    /// `code`'s runtime with `heap_pages`, prepared once by its first caller while the cache stays
    /// free (`wasm_runtime.rs:236-285`).
    fn runtime(
        &self,
        ext: &mut dyn Externalities,
        code: &RuntimeCode<'_>,
        heap_pages: u32,
    ) -> Result<Arc<Runtime>, CallError> {
        let (id, prepared) = {
            let mut runtimes = self.shared.runtimes.lock();
            if let Some(refused) = runtimes.refused.get(code.hash.as_slice()) {
                return Err(CallError::Unpreparable(Arc::clone(refused)));
            }
            if let Some(runtime) =
                runtimes.ready.get(&Id { code_hash: code.hash.as_slice(), heap_pages })
            {
                return Ok(Arc::clone(runtime));
            }
            let id = Id { code_hash: code.hash.clone(), heap_pages };
            let prepared = match runtimes.preparing.entry(id.clone()) {
                Entry::Occupied(mut entry) => {
                    entry.get_mut().waiters += 1;
                    Arc::clone(&entry.get().prepared)
                }
                Entry::Vacant(entry) => {
                    let prepared = Arc::new(Prepared { state: Mutex::new(None) });
                    let _ = entry.insert(Preparing { prepared: Arc::clone(&prepared), waiters: 1 });
                    prepared
                }
            };
            (id, prepared)
        };
        // Declared before `state`, so `state` is released before the waiter locks `runtimes`.
        let _waiter_guard =
            Waiter { runtimes: &self.shared.runtimes, id: &id, prepared: &prepared };
        let mut state = prepared.state.lock();
        if let Some(settled) = state.as_ref() {
            return settled.clone().map_err(CallError::Unpreparable);
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "the SDK's preparation event states its duration (`wasm_runtime.rs:247-267`)"
        )]
        let time = std::time::Instant::now();
        let result = Runtime::prepare(&self.shared, ext, code, heap_pages).map(Arc::new);
        #[expect(
            clippy::disallowed_methods,
            reason = "the SDK's preparation event states its duration (`wasm_runtime.rs:247-267`)"
        )]
        let milliseconds = time.elapsed().as_millis();
        match &result {
            Ok(runtime) => tracing::debug!(
                target: "wasm-runtime",
                "Prepared new runtime version {:?} in {milliseconds} ms.",
                runtime.version,
            ),
            Err(Refused::Imports(imports)) => {
                tracing::warn!(target: "wasm-runtime", ?imports, "Cannot create a runtime");
            }
            Err(Refused::Wasm(error)) => {
                tracing::warn!(target: "wasm-runtime", ?error, "Cannot create a runtime");
            }
        }
        self.shared.runtimes.lock().settle(&id, &mut state, result)
    }
}

impl Runtime {
    /// `create_versioned_wasm_runtime` (`wasm_runtime.rs:384-440`): the version the blob embeds, else
    /// what its `Core_version` answers.
    fn prepare(
        shared: &Shared,
        ext: &mut dyn Externalities,
        code: &RuntimeCode<'_>,
        heap_pages: u32,
    ) -> Result<Self, Refused> {
        let engine = shared.linker.engine();
        let mut fetched = None;
        let form = if let Some(directory) = &shared.directory {
            let hash = match <[u8; form::HASH_BYTES]>::try_from(code.hash.as_slice()) {
                Ok(hash) => hash,
                Err(_) => {
                    // The SDK names substitutes by a process-local 64-bit hash.
                    let bytes = code.fetch_runtime_code().ok_or(WasmError::CodeNotFound)?;
                    let hash = sp_crypto_hashing::blake2_256(&bytes);
                    fetched = Some(bytes);
                    hash
                }
            };
            Some((form::Form::new(directory, &hash, heap_pages), sp_core::H256(hash)))
        } else {
            None
        };
        if let Some((form, _)) = &form
            && let Some(version) = form.version()?
        {
            let module = form.link(engine)?;
            let instance_pre = instance_pre(&shared.linker, &module, MissingImports::Reject)?;
            return Ok(Self { instance_pre, version });
        }
        let code = match fetched {
            Some(bytes) => bytes,
            None => code.fetch_runtime_code().ok_or(WasmError::CodeNotFound)?,
        };
        let blob = RuntimeBlob::uncompress_if_needed(&code)?;
        let version = sc_executor::read_embedded_version(&blob)?;
        let binary = sized(blob, Heap::Fixed(heap_pages))?;
        let module = match &form {
            Some((form, hash)) => {
                if shared.forms.lock().announce(&hash.0) {
                    tracing::info!(
                        name: "compile_runtime", target: "shukuzo::executor",
                        { heap_pages }, "Compiling runtime {hash:#x}"
                    );
                }
                form.compile(engine, &binary)?
            }
            None => Module::new(engine, binary).map_err(|error| format_module_error(&error))?,
        };
        let instance_pre = instance_pre(&shared.linker, &module, MissingImports::Reject)?;
        let mut runtime = Self { instance_pre, version };
        if runtime.version.is_none() {
            // Preparation is shared with import even when a query reaches this code first.
            let Ok(answer) = sc_executor::with_externalities_safe(
                ext,
                AssertUnwindSafe(|| {
                    runtime.call(shared, "Core_version", &[], CallContext::Onchain)
                }),
            ) else {
                return Err(Refused::Wasm(WasmError::Instantiation(String::from(
                    "panic in call to get runtime version",
                ))));
            };
            if let Ok(bytes) = answer {
                let Ok(answered) = RuntimeVersion::decode(&mut bytes.as_slice()) else {
                    return Err(Refused::Wasm(WasmError::Instantiation(String::from(
                        "failed to decode \"Core_version\" result using old runtime version",
                    ))));
                };
                runtime.version = Some(answered);
            }
        }
        if let Some((form, _)) = form {
            form.complete(runtime.version.as_ref())?;
        }
        Ok(runtime)
    }

    /// One call in a fresh instance of a taken slot; the store drops before the slot is released,
    /// as the SDK's `InstanceWrapper` orders them (`instance_wrapper.rs:115-122`).
    fn call(
        &self,
        shared: &Shared,
        method: &str,
        data: &[u8],
        context: CallContext,
    ) -> Result<Vec<u8>, CallError> {
        let _slot_guard = shared.instances.take(context);
        invoke(&self.instance_pre, FixedView::default(), method, data)
    }
}

impl Instances {
    fn new(count: NonZeroU32) -> Self {
        Self {
            count: count.get(),
            taken: Mutex::new(0),
            onchain: Condvar::new(),
            offchain: Condvar::new(),
        }
    }

    fn offchain_limit(&self) -> u32 {
        (self.count - 1).max(1)
    }

    fn take(&self, context: CallContext) -> Slot<'_> {
        let (limit, released) = if context == CallContext::Onchain || IMPORT.try_get().is_ok() {
            (self.count, &self.onchain)
        } else {
            (self.offchain_limit(), &self.offchain)
        };
        let mut taken = self.taken.lock();
        // Bound: consume one slot release notification per pass until a slot is free.
        while *taken >= limit {
            released.wait(&mut taken);
        }
        *taken += 1;
        Slot(self)
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        let offchain_available = {
            let mut taken = self.0.taken.lock();
            *taken -= 1;
            *taken < self.0.offchain_limit()
        };
        if !self.0.onchain.notify_one() && offchain_available {
            let _ = self.0.offchain.notify_one();
        }
    }
}

/// One call of `method` with `data` in a new instance (`runtime.rs:163-176,679-742`).
fn invoke<V: View>(
    instance_pre: &InstancePre<Bound<Guest, V>>,
    view: V,
    method: &str,
    data: &[u8],
) -> Result<Vec<u8>, CallError> {
    let mut store = match BoundStore::instantiate(instance_pre, "memory", view, Guest::default()) {
        Ok(store) => store,
        Err(InstantiateError::Instantiate(error)) => return Err(CallError::Instantiate(error)),
        Err(InstantiateError::MissingMemory) => return Err(CallError::MissingMemory),
        Err(InstantiateError::InvalidMemory) => return Err(CallError::InvalidMemory),
        Err(InstantiateError::MemoryNotFixed) => {
            unreachable!("static heap memory must keep its initial page count")
        }
    };
    let Some(heap_base) = store.export("__heap_base") else {
        return Err(CallError::MissingHeapBase);
    };
    let Some(heap_base) = heap_base.into_global() else {
        return Err(CallError::InvalidHeapBaseKind);
    };
    let Some(heap_base) = store.global_get(&heap_base).i32() else {
        return Err(CallError::InvalidHeapBaseType);
    };
    let Some(entry) = store.export(method) else { return Err(CallError::MissingExport) };
    let Some(entry) = entry.into_func() else { return Err(CallError::InvalidExport) };
    let Ok(entry) = store.func_typed::<(u32, u32), u64>(entry) else {
        return Err(CallError::InvalidExportSignature);
    };
    // reason: the SDK reads `__heap_base` as `heap_base as u32` (`instance_wrapper.rs:182`).
    let mut allocator = HeapAllocator::new(heap_base.cast_unsigned());
    let Ok(length) = WordSize::try_from(data.len()) else {
        return Err(CallError::InputTooLarge);
    };
    V::grow(&mut store.context(), |_| allocator.required_end(length));
    let Some(bytes) = store.memory_mut() else { return Err(stopped_trap()) };
    let allocated = allocator.allocate(bytes, length);
    // reason: the SDK places the input before its host state holds the allocator, so an overflowing
    // bump panics there as Rust's own overflow (`freeing_bump.rs:561`, `runtime.rs:686`).
    assert!(!allocator.overflowed(), "attempt to add with overflow");
    let pointer = allocated.map_err(CallError::Allocate)?;
    let Some(slot) = util::checked_range(usize::from(pointer), data.len(), bytes.len())
        .and_then(|range| bytes.get_mut(range))
    else {
        return Err(CallError::InvalidInputRange);
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "slot has data.len() bytes: checked_range cut it to that length"
    )]
    slot.copy_from_slice(data);
    store.data_mut().heap = Some(allocator);
    let result = call_entry(&mut store, &entry, (u32::from(pointer), length))?;
    let (output, output_length) = sp_runtime_interface::unpack_ptr_and_len(result);
    let Some(output_bytes) = store.memory() else { return Err(stopped_trap()) };
    let output = usize::try_from(output).expect("a usize holds every u32 pointer");
    let output_length = usize::try_from(output_length).expect("a usize holds every u32 length");
    let Some(slice) = util::checked_range(output, output_length, output_bytes.len())
        .and_then(|range| output_bytes.get(range))
    else {
        return Err(CallError::InvalidOutputRange);
    };
    Ok(Vec::from(slice))
}

/// The error returned when a call was already stopped before entering Wasm.
pub(crate) fn stopped_trap() -> CallError {
    CallError::Trap(Box::new(MessageWithBacktrace {
        message: String::from("the call was stopped"),
        backtrace: None,
    }))
}

/// Calls `entry` once and asserts the allocator did not overflow during it.
fn call_entry<V: View>(
    store: &mut BoundStore<Guest, V>,
    entry: &wasmtime::TypedFunc<(u32, u32), u64>,
    input: (u32, u32),
) -> Result<u64, CallError> {
    let result = store.call(entry, input);
    // reason: an allocation that overflows the bumper panics inside the SDK's allocator, which it
    // has moved out of the host state, and reading its statistics after the call panics with this
    // message (`host.rs:89-122`, `runtime.rs:697-701`); the version paths map that panic, not an error.
    assert!(
        !store.data().heap.as_ref().is_some_and(HeapAllocator::overflowed),
        "Allocator is always set and only unavailable when doing an allocation/deallocation; qed"
    );
    result.map_err(|trap| trapped(store, &trap))
}

/// The error a trapped call answers with: the runtime's panic message when it registered one.
fn trapped<V: View>(store: &mut BoundStore<Guest, V>, trap: &wasmtime::Error) -> CallError {
    let backtrace = trap
        .downcast_ref::<wasmtime::WasmBacktrace>()
        .map(|backtrace| Backtrace { backtrace_string: format_backtrace(backtrace) });
    match store.data_mut().panic_message.take() {
        Some(message) => CallError::Panic(Box::new(MessageWithBacktrace { message, backtrace })),
        None => CallError::Trap(Box::new(MessageWithBacktrace {
            message: format!("{}", trap.root_cause()),
            backtrace,
        })),
    }
}

/// A Wasmtime backtrace formatted with the six-character hex offset column and Rust demangling
/// `sc-executor-wasmtime` emits, keeping trap text byte-identical.
struct FormattedBacktrace<'trace>(&'trace wasmtime::WasmBacktrace);

impl fmt::Display for FormattedBacktrace<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "error while executing at wasm backtrace:")?;
        for (index, frame) in self.0.frames().iter().enumerate() {
            if index > 0 {
                writeln!(f)?;
            }
            let module = frame.module().name().unwrap_or("<unknown>");
            write!(f, "  {index:>3}: ")?;
            if let Some(offset) = frame.module_offset() {
                write!(f, "{offset:#6x} - ")?;
            }
            write!(f, "{module}!")?;
            match frame.func_name() {
                Some(name) => match rustc_demangle::try_demangle(name) {
                    Ok(demangled) => write!(f, "{demangled}")?,
                    Err(_) => f.write_str(name)?,
                },
                None => write!(f, "<wasm function {}>", frame.func_index())?,
            }
        }
        Ok(())
    }
}

fn format_backtrace(backtrace: &wasmtime::WasmBacktrace) -> String {
    format!("{}", FormattedBacktrace(backtrace))
}

/// The SDK's error for `failure` of a call of `method`, in `sc-executor`'s words.
fn sdk(failure: CallError, method: &str) -> Error {
    match failure {
        CallError::Allocate(source) => Error::Allocator(source),
        CallError::CreateModule(source) => {
            Error::Other(format!("Failed to create module: {source}"))
        }
        CallError::InputTooLarge => Error::Other(String::from("the input exceeds the word size")),
        CallError::Instantiate(source) => Error::RuntimeConstruction(WasmError::Other(format!(
            "failed to instantiate a new WASM module instance: {source:#}",
        ))),
        CallError::InvalidExport => Error::from(format!("Export {method} is not a function")),
        CallError::InvalidExportSignature => {
            Error::from(format!("Exported function '{method}' has invalid signature."))
        }
        CallError::InvalidHeapBaseKind => Error::from("__heap_base is not a global"),
        CallError::InvalidHeapBaseType => Error::from("__heap_base is not a i32"),
        CallError::InvalidInputRange => Error::Other(String::from("memory write is out of bounds")),
        CallError::InvalidMemory => Error::from("the `memory` export should have memory type"),
        CallError::InvalidOutputRange => Error::OutputExceedsBounds,
        CallError::MissingExport => Error::from(format!("Exported method {method} is not found")),
        CallError::MissingHeapBase => Error::from("__heap_base is not found"),
        CallError::MissingMemory => Error::from("memory is not exported under `memory` name"),
        CallError::Panic(message) => Error::AbortedDueToPanic(*message),
        CallError::Prepare(source) => Error::RuntimeConstruction(source),
        CallError::Unpreparable(code) => Error::RuntimeConstruction(code.wasm()),
        CallError::Trap(message) => Error::AbortedDueToTrap(*message),
        CallError::Unwind(source) => *source,
    }
}

/// The function imports of `module`, which must all come from `env`.
fn function_imports(module: &Module) -> Result<BTreeMap<&str, FuncType>, WasmError> {
    let mut pending = BTreeMap::new();
    for import in module.imports() {
        let name = import.name();
        if import.module() != "env" {
            return Err(WasmError::Other(format!(
                "host doesn't provide any imports from non-env module: {}:{name}",
                import.module(),
            )));
        }
        match import.ty() {
            ExternType::Func(function) => {
                let _ = pending.insert(name, function);
            }
            ExternType::Global(_)
            | ExternType::Table(_)
            | ExternType::Memory(_)
            | ExternType::Tag(_) => {
                return Err(WasmError::Other(format!(
                    "host doesn't provide any non function imports: {}:{name}",
                    import.module(),
                )));
            }
        }
    }
    Ok(pending)
}

#[derive(Clone, Copy)]
enum Heap {
    Fixed(u32),
    Growable(u32),
}

fn sized(mut blob: RuntimeBlob, heap: Heap) -> Result<Vec<u8>, WasmError> {
    blob.convert_memory_import_into_export()?;
    blob.setup_memory_according_to_heap_alloc_strategy(match heap {
        Heap::Fixed(extra_pages) => HeapAllocStrategy::Static { extra_pages },
        Heap::Growable(max) => HeapAllocStrategy::Dynamic { maximum_pages: Some(max) },
    })?;
    Ok(wide_multiply::lower(blob.serialize()))
}

fn linker<V: View>(engine: &Engine) -> Result<Linker<Bound<Guest, V>>, WasmError> {
    let mut linker = Linker::new(engine);
    for function in HostFunctions::host_functions() {
        let name = function.name();
        let registered = match name {
            "ext_allocator_malloc_version_1" => linker.func_wrap("env", name, malloc).map(drop),
            "ext_allocator_free_version_1" => linker.func_wrap("env", name, free).map(drop),
            "ext_hashing_keccak_256_version_1" => {
                linker.func_wrap("env", name, keccak_256).map(drop)
            }
            "ext_hashing_keccak_512_version_1" => {
                linker.func_wrap("env", name, keccak_512).map(drop)
            }
            "ext_hashing_sha2_256_version_1" => linker.func_wrap("env", name, sha2_256).map(drop),
            "ext_hashing_blake2_128_version_1" => {
                linker.func_wrap("env", name, blake2_128).map(drop)
            }
            "ext_hashing_blake2_256_version_1" => {
                linker.func_wrap("env", name, blake2_256).map(drop)
            }
            "ext_hashing_twox_64_version_1" => linker.func_wrap("env", name, twox_64).map(drop),
            "ext_hashing_twox_128_version_1" => linker.func_wrap("env", name, twox_128).map(drop),
            "ext_hashing_twox_256_version_1" => linker.func_wrap("env", name, twox_256).map(drop),
            "ext_crypto_ed25519_verify_version_1" => {
                linker.func_wrap("env", name, ed25519_verify_version_1).map(drop)
            }
            "ext_crypto_sr25519_verify_version_1" => {
                linker.func_wrap("env", name, sr25519_verify_version_1).map(drop)
            }
            "ext_crypto_sr25519_verify_version_2" => {
                linker.func_wrap("env", name, sr25519_verify_version_2).map(drop)
            }
            "ext_crypto_ecdsa_verify_version_1" => {
                linker.func_wrap("env", name, ecdsa_verify_version_1).map(drop)
            }
            "ext_crypto_ecdsa_verify_version_2" => {
                linker.func_wrap("env", name, ecdsa_verify_version_2).map(drop)
            }
            "ext_crypto_secp256k1_ecdsa_recover_version_2" => {
                linker.func_wrap("env", name, secp256k1_ecdsa_recover_version_2).map(drop)
            }
            "ext_crypto_secp256k1_ecdsa_recover_compressed_version_2" => linker
                .func_wrap("env", name, secp256k1_ecdsa_recover_compressed_version_2)
                .map(drop),
            "ext_storage_get_version_1" => linker.func_wrap("env", name, storage_get).map(drop),
            "ext_storage_set_version_1" => linker.func_wrap("env", name, storage_set).map(drop),
            _ => register_dynamic(engine, &mut linker, function),
        };
        registered.map_err(|error| register_error(name, &error))?;
    }
    Ok(linker)
}

fn preinstantiate_error(error: &wasmtime::Error) -> Refused {
    Refused::Wasm(WasmError::Other(format!("cannot preinstantiate module: {error:#}")))
}

/// Report the SDK's ordered refusals only when Wasmtime cannot resolve the imports.
fn instance_pre<V: View>(
    linker: &Linker<Bound<Guest, V>>,
    module: &Module,
    missing_imports: MissingImports,
) -> Result<InstancePre<Bound<Guest, V>>, Refused> {
    let failure = match linker.instantiate_pre(module) {
        Ok(instance) => return Ok(instance),
        Err(error) => error,
    };
    let mut missing = function_imports(module)?;
    for function in HostFunctions::host_functions() {
        let _ = missing.remove(function.name());
    }
    if missing.is_empty() {
        return Err(preinstantiate_error(&failure));
    }
    if missing_imports == MissingImports::Reject {
        return Err(Refused::Imports(missing.keys().map(|name| format!("env:{name}")).collect()));
    }
    let mut linker = linker.clone();
    for (name, function) in missing {
        let error = format!("call to a missing function env:{name}");
        let _ = linker
            .func_new("env", name, function, move |_, _, _| {
                Err(wasmtime::Error::msg(error.clone()))
            })
            // reason: only imports no host function registered remain, each name once.
            .expect("a missing import is not yet defined");
    }
    linker.instantiate_pre(module).map_err(|error| preinstantiate_error(&error))
}

const MARKER: &str = "failed to parse WebAssembly module: ";
const SUFFIX: &str = " (at offset 0x";
/// Formats a `Module::new` error, mapping Wasmtime 50's `wasmparser` offset suffix back to
/// `sc-executor-wasmtime`'s prefix wording so module-construction refusals stay byte-identical.
fn format_module_error(error: &wasmtime::Error) -> WasmError {
    let rendered = format!("{error:#}");
    if let Some((before, after)) = rendered.split_once(MARKER)
        && let Some((message, offset_hex)) = after.rsplit_once(SUFFIX)
        && let Some(hex_digits) = offset_hex.strip_suffix(')')
        && let Ok(offset) = usize::from_str_radix(hex_digits, 16)
    {
        // reason: a chain's `:heappages` reaches this limit; Wasmtime 8's validator, which the SDK
        // executor runs, words it this way.
        let message = match message {
            "memory size must be at most 0x10000 65536-byte pages" => {
                "memory size must be at most 65536 pages (4GiB)"
            }
            other => other,
        };
        return WasmError::Other(format!(
            "cannot create module: {before}{MARKER}Invalid input WebAssembly code at offset {offset}: {message}"
        ));
    }
    WasmError::Other(format!("cannot create module: {rendered}"))
}

fn register_error(fn_name: &str, error: &wasmtime::Error) -> WasmError {
    WasmError::Other(format!(
        "failed to register host function '{fn_name}' with the WASM linker: {error:#}"
    ))
}

fn val_type(value_type: ValueType) -> ValType {
    match value_type {
        ValueType::I32 => ValType::I32,
        ValueType::I64 => ValType::I64,
        ValueType::F32 => ValType::F32,
        ValueType::F64 => ValType::F64,
    }
}

fn to_interface_value(value: &Val) -> Option<Value> {
    match *value {
        Val::I32(inner) => Some(Value::I32(inner)),
        Val::I64(inner) => Some(Value::I64(inner)),
        Val::F32(inner) => Some(Value::F32(inner)),
        Val::F64(inner) => Some(Value::F64(inner)),
        Val::V128(_)
        | Val::FuncRef(_)
        | Val::ExternRef(_)
        | Val::AnyRef(_)
        | Val::ExnRef(_)
        | Val::ContRef(_) => None,
    }
}

fn from_interface_value(value: Value) -> Val {
    match value {
        Value::I32(inner) => Val::I32(inner),
        Value::I64(inner) => Val::I64(inner),
        Value::F32(inner) => Val::F32(inner),
        Value::F64(inner) => Val::F64(inner),
    }
}

fn register_dynamic<V: View>(
    engine: &Engine,
    linker: &mut Linker<Bound<Guest, V>>,
    function: &'static dyn Function,
) -> wasmtime::Result<()> {
    let signature = function.signature();
    let func_type = FuncType::new(
        engine,
        signature.args.iter().copied().map(val_type),
        signature.return_value.into_iter().map(val_type),
    );
    let _ = linker.func_new(
        "env",
        function.name(),
        func_type,
        move |mut caller, params, results| {
            dynamic_host_call(function, &mut caller, params, results)
        },
    )?;
    Ok(())
}

/// The most arguments a dynamically registered host function is called with.
const HOST_ARGUMENTS: usize = 16;

fn dynamic_host_call<V: View>(
    function: &'static dyn Function,
    caller: &mut Caller<'_, Bound<Guest, V>>,
    params: &[Val],
    results: &mut [Val],
) -> wasmtime::Result<()> {
    let mut context = HostCall(Access::new(caller));
    let returned = catch_host_panic(|| {
        let mut converted = [Value::I32(0); HOST_ARGUMENTS];
        let count = params.len();
        let Some(target) = converted.get_mut(..count) else {
            return Err(String::from("host function called with too many arguments"));
        };
        // reason: `target` was cut to `params.len()` above.
        for (slot, param) in target.iter_mut().zip(params) {
            let Some(value) = to_interface_value(param) else {
                return Err(String::from("unsupported WebAssembly value type at host boundary"));
            };
            *slot = value;
        }
        let mut args = target.iter().copied();
        function.execute(&mut context, &mut args)
    })?
    .map_err(wasmtime::Error::msg)?;
    if let Some(value) = returned
        && let Some(slot) = results.first_mut()
    {
        *slot = from_interface_value(value);
    }
    context.0.hold()
}

// reason: keeps refusal off the untraced allocation path (2,015,975 vs 2,025,978 instructions for 10,000 pairs).
#[cold]
fn refused<R, F: FnOnce(Result<R, HostError>) -> R>(
    error: HostError,
    expect: F,
) -> wasmtime::Result<R> {
    catch_host_panic(|| expect(Err(error)))
}

/// On the untraced path only a refusal needs the SDK's panic hook.
fn allocator_call<R, S: FnOnce() -> tracing::Span, F: FnOnce() -> wasmtime::Result<R>>(
    span: S,
    call: F,
) -> wasmtime::Result<R> {
    if tracing_enabled() { traced_allocator(span, call) } else { call() }
}

fn traced_allocator<R, S: FnOnce() -> tracing::Span, F: FnOnce() -> wasmtime::Result<R>>(
    span: S,
    call: F,
) -> wasmtime::Result<R> {
    catch_host_panic(|| span().in_scope(call))?
}

fn malloc<V: View>(mut caller: Caller<'_, Bound<Guest, V>>, size: u32) -> wasmtime::Result<u32> {
    allocator_call(
        || tracing::trace_span!(target: "sp_io::allocator", "malloc_version_1"),
        || match HostCall(Access::new(&mut caller)).allocate(size) {
            Ok((pointer, _)) => Ok(u32::from(pointer)),
            Err(HostError::MissingHeap) => Err(wasmtime::Error::msg(NO_HEAP)),
            Err(error) => refused(error, |result| {
                result.map_err(|cause| format!("{cause}")).expect("Failed to allocate memory")
            }),
        },
    )
}

fn free<V: View>(mut caller: Caller<'_, Bound<Guest, V>>, pointer: u32) -> wasmtime::Result<()> {
    allocator_call(
        || tracing::trace_span!(target: "sp_io::allocator", "free_version_1"),
        || {
            let freed = HostCall(Access::new(&mut caller)).deallocate(Pointer::new(pointer));
            match freed {
                Ok(()) => Ok(()),
                Err(HostError::MissingHeap) => Err(wasmtime::Error::msg(NO_HEAP)),
                Err(error) => refused(error, |result| {
                    result.map_err(|cause| format!("{cause}")).expect("Failed to deallocate memory")
                }),
            }
        },
    )
}

macro_rules! hashing {
    ($($hash:ident),+ $(,)?) => {$(
        fn $hash<V: View>(mut caller: Caller<'_, Bound<Guest, V>>, data: u64) -> wasmtime::Result<u32> {
            let mut context = HostCall(Access::new(&mut caller));
            host_call(|| {
                let (pointer, length) = sp_runtime_interface::unpack_ptr_and_len(data);
                let digest = {
                    let length = usize::try_from(length).expect("a usize holds every u32 length");
                    let input = context.read(Pointer::new(pointer), length).map_err(|source| {
                        argument(source, "data", stringify!($hash), "Hashing")
                    })?;
                    within(
                        || tracing::trace_span!(target: "sp_io::hashing", concat!(stringify!($hash), "_version_1")),
                        || sp_crypto_hashing::$hash(input),
                    )
                };
                let word = WordSize::try_from(digest.len()).expect("a digest length fits a word size");
                let (address, slot) = context.allocate_slice(word)?;
                #[expect(
                    clippy::disallowed_methods,
                    reason = "allocate_slice returns exactly digest.len() bytes"
                )]
                slot.copy_from_slice(&digest);
                Ok(u32::from(address))
            })
        }
    )+};
}

hashing!(keccak_256, keccak_512, sha2_256, blake2_128, blake2_256, twox_64, twox_128, twox_256,);

macro_rules! verification {
    ($function:ident, $method:literal, $public_arg:literal, $scheme:ident, $signature_len:literal, $public_len:literal, $verify:path) => {
        fn $function<V: View>(
            mut caller: Caller<'_, Bound<Guest, V>>,
            signature: u32,
            message: u64,
            public: u32,
        ) -> wasmtime::Result<u32> {
            let context = HostCall(Access::new(&mut caller));
            host_call(|| {
                let error = |source, name| argument(source, name, $method, "Crypto");
                let signature = context
                    .read_array::<$signature_len>(Pointer::new(signature))
                    .map_err(|cause| error(cause, "sig"))?;
                let signature = sp_core::$scheme::Signature::from(*signature);
                let (pointer, length) = sp_runtime_interface::unpack_ptr_and_len(message);
                let length = usize::try_from(length).expect("a usize holds every u32 length");
                let message = context
                    .read(Pointer::new(pointer), length)
                    .map_err(|cause| error(cause, "msg"))?;
                let bytes = context
                    .read_array::<$public_len>(Pointer::new(public))
                    .map_err(|cause| error(cause, $public_arg))?;
                let public = sp_core::$scheme::Public::from(*bytes);
                Ok(u32::from($verify(&signature, message, &public)))
            })
        }
    };
}

fn sr25519_verify_deprecated(
    signature: &sp_core::sr25519::Signature,
    message: &[u8],
    public: &sp_core::sr25519::Public,
) -> bool {
    within(
        || tracing::trace_span!(target: "sp_io::crypto", "sr25519_verify_version_1"),
        || sp_core::sr25519::Pair::verify_deprecated(signature, message, public),
    )
}

#[expect(deprecated, reason = "version 1 accepts overflowing signatures, as the SDK does")]
fn ecdsa_verify_deprecated(
    signature: &sp_core::ecdsa::Signature,
    message: &[u8],
    public: &sp_core::ecdsa::Public,
) -> bool {
    within(
        || tracing::trace_span!(target: "sp_io::crypto", "ecdsa_verify_version_1"),
        || sp_core::ecdsa::Pair::verify_deprecated(signature, message, public),
    )
}

verification!(
    ed25519_verify_version_1,
    "ed25519_verify",
    "pub_key",
    ed25519,
    64,
    32,
    sp_io::crypto::ed25519_verify
);
verification!(
    sr25519_verify_version_1,
    "sr25519_verify",
    "pubkey",
    sr25519,
    64,
    32,
    sr25519_verify_deprecated
);
verification!(
    sr25519_verify_version_2,
    "sr25519_verify",
    "pub_key",
    sr25519,
    64,
    32,
    sp_io::crypto::sr25519_verify
);
verification!(
    ecdsa_verify_version_1,
    "ecdsa_verify",
    "pub_key",
    ecdsa,
    65,
    33,
    ecdsa_verify_deprecated
);
verification!(
    ecdsa_verify_version_2,
    "ecdsa_verify",
    "pub_key",
    ecdsa,
    65,
    33,
    sp_io::crypto::ecdsa_verify
);

macro_rules! recovery {
    ($function:ident, $method:ident) => {
        fn $function<V: View>(
            mut caller: Caller<'_, Bound<Guest, V>>,
            signature: u32,
            message: u32,
        ) -> wasmtime::Result<u64> {
            let mut context = HostCall(Access::new(&mut caller));
            host_call(|| {
                let error = |source, name| argument(source, name, stringify!($method), "Crypto");
                let signature = context
                    .read_array(Pointer::new(signature))
                    .map_err(|cause| error(cause, "sig"))?;
                let message = context
                    .read_array(Pointer::new(message))
                    .map_err(|cause| error(cause, "msg"))?;
                let result = sp_io::crypto::$method(signature, message);
                let word = WordSize::try_from(result.encoded_size())
                    .expect("an encoded result fits a word size");
                let (address, mut output) = context.allocate_slice(word)?;
                result.encode_to(&mut output);
                Ok(sp_runtime_interface::pack_ptr_and_len(u32::from(address), word))
            })
        }
    };
}

recovery!(secp256k1_ecdsa_recover_version_2, secp256k1_ecdsa_recover);
recovery!(secp256k1_ecdsa_recover_compressed_version_2, secp256k1_ecdsa_recover_compressed);

fn storage_get<V: View>(
    mut caller: Caller<'_, Bound<Guest, V>>,
    key: u64,
) -> wasmtime::Result<u64> {
    let mut context = HostCall(Access::new(&mut caller));
    let packed = host_call(|| {
        let (pointer, length) = sp_runtime_interface::unpack_ptr_and_len(key);
        let length = usize::try_from(length).expect("a usize holds every u32 length");
        let key_bytes = context
            .read(Pointer::new(pointer), length)
            .map_err(|source| argument(source, "key", "get", "Storage"))?;
        let value = within(
            || tracing::trace_span!(target: "sp_io::storage", "get_version_1"),
            || {
                sp_runtime_interface::with_externalities(|ext| ext.storage(key_bytes)).expect(
                    "`get_version_1` called outside of an Externalities-provided environment.",
                )
            },
        );
        let word =
            WordSize::try_from(value.encoded_size()).expect("an encoded value fits a word size");
        let (address, mut output) = context.allocate_slice(word)?;
        value.encode_to(&mut output);
        Ok(sp_runtime_interface::pack_ptr_and_len(u32::from(address), word))
    })?;
    context.0.hold()?;
    Ok(packed)
}

fn storage_set<V: View>(
    mut caller: Caller<'_, Bound<Guest, V>>,
    key: u64,
    value: u64,
) -> wasmtime::Result<()> {
    let mut context = HostCall(Access::new(&mut caller));
    host_call(|| {
        let (key_pointer, key_length) = sp_runtime_interface::unpack_ptr_and_len(key);
        let key_length = usize::try_from(key_length).expect("a usize holds every u32 length");
        let key_bytes = context
            .read(Pointer::new(key_pointer), key_length)
            .map_err(|source| argument(source, "key", "set", "Storage"))?;
        let (value_pointer, value_length) = sp_runtime_interface::unpack_ptr_and_len(value);
        let value_length = usize::try_from(value_length).expect("a usize holds every u32 length");
        let value_bytes = context
            .read(Pointer::new(value_pointer), value_length)
            .map_err(|source| argument(source, "value", "set", "Storage"))?;
        within(
            || tracing::trace_span!(target: "sp_io::storage", "set_version_1"),
            || {
                sp_runtime_interface::with_externalities(|ext| {
                    ext.set_storage(Vec::from(key_bytes), Vec::from(value_bytes));
                })
                .expect("`set_version_1` called outside of an Externalities-provided environment.");
            },
        );
        Ok(())
    })?;
    context.0.hold()
}

/// Avoid constructing and entering disabled spans on every host call.
fn tracing_enabled() -> bool {
    tracing::Level::TRACE <= tracing::level_filters::STATIC_MAX_LEVEL
        && tracing::Level::TRACE <= tracing::level_filters::LevelFilter::current()
}

fn within<R, S: FnOnce() -> tracing::Span, F: FnOnce() -> R>(span: S, call: F) -> R {
    if tracing_enabled() { span().in_scope(call) } else { call() }
}

/// The generated host function's wrapper (`host_function_interface.rs:403-432` of
/// sp-runtime-interface's macros): an error's text is the trap's, and so is a panic's message after
/// the SDK's prefix.
fn host_call<R, F: FnOnce() -> Result<R, HostError>>(call: F) -> wasmtime::Result<R> {
    catch_host_panic(call)?.map_err(wasmtime::Error::msg)
}

#[expect(
    clippy::disallowed_methods,
    reason = "a host panic becomes the runtime's trap, as the SDK's generated host function does"
)]
fn catch_host_panic<R, F: FnOnce() -> R>(call: F) -> wasmtime::Result<R> {
    std::panic::catch_unwind(AssertUnwindSafe(call)).map_err(|panic| {
        host_panic(
            panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&'static str>().copied()),
        )
    })
}

/// The error a host panic traps with, carrying the panic message when it has one.
fn host_panic(message: Option<&str>) -> wasmtime::Error {
    match message {
        Some(message) => wasmtime::Error::msg(format!(
            "host code panicked while being called by the runtime: {message}"
        )),
        None => wasmtime::Error::msg("host code panicked while being called by the runtime"),
    }
}

impl<V: View> HostCall<'_, V> {
    #[inline]
    fn heap(&mut self) -> Result<(&mut [u8], &mut HeapAllocator), HostError> {
        let (bytes, state) = V::parts(&mut self.0);
        Ok((
            bytes.ok_or(HostError::MissingHeap)?,
            state.heap.as_mut().ok_or(HostError::MissingHeap)?,
        ))
    }

    #[inline]
    fn read(&self, address: Pointer<u8>, length: usize) -> Result<&[u8], HostError> {
        let bytes = V::read(&self.0).ok_or(HostError::MissingHeap)?;
        let slice = util::checked_range(usize::from(address), length, bytes.len())
            .and_then(|range| bytes.get(range))
            .ok_or(HostError::InvalidReadRange)?;
        Ok(slice)
    }

    fn read_array<const N: usize>(&self, address: Pointer<u8>) -> Result<&[u8; N], HostError> {
        self.read(address, N)?.first_chunk().ok_or(HostError::InvalidReadRange)
    }

    /// Allocates `size` bytes and returns their address with the whole memory.
    #[inline]
    fn allocate(&mut self, size: WordSize) -> Result<(Pointer<u8>, &mut [u8]), HostError> {
        V::grow(&mut self.0, |state| {
            state.heap.as_ref().map(|heap| heap.required_end(size)).unwrap_or(0)
        });
        let (bytes, heap) = self.heap()?;
        let address = heap.allocate(bytes, size).map_err(HostError::Allocate)?;
        Ok((address, bytes))
    }

    #[inline]
    fn allocate_slice(&mut self, size: WordSize) -> Result<(Pointer<u8>, &mut [u8]), HostError> {
        let (address, bytes) = self.allocate(size)?;
        let start = usize::from(address);
        let length = usize::try_from(size).expect("a usize holds every u32 length");
        let slice = start
            .checked_add(length)
            .and_then(|end| bytes.get_mut(start..end))
            .ok_or(HostError::InvalidWriteRange)?;
        Ok((address, slice))
    }

    #[inline]
    fn deallocate(&mut self, pointer: Pointer<u8>) -> Result<(), HostError> {
        let (bytes, heap) = self.heap()?;
        heap.deallocate(bytes, pointer).map_err(HostError::Deallocate)
    }
}

impl<V: View> FunctionContext for HostCall<'_, V> {
    /// The default method's answer, without filling the buffer before copying into it.
    // plainstyle-allow(erased-error): `FunctionContext` declares `String` errors.
    fn read_memory(&self, address: Pointer<u8>, size: WordSize) -> Result<Vec<u8>, String> {
        let length = usize::try_from(size).map_err(|error| format!("{error}"))?;
        Ok(Vec::from(self.read(address, length).map_err(|error| format!("{error}"))?))
    }

    // plainstyle-allow(erased-error): `FunctionContext` declares `String` errors.
    fn read_memory_into(&self, address: Pointer<u8>, dest: &mut [u8]) -> Result<(), String> {
        let source = self.read(address, dest.len()).map_err(|error| format!("{error}"))?;
        #[expect(clippy::disallowed_methods, reason = "read returns exactly dest.len() bytes")]
        dest.copy_from_slice(source);
        Ok(())
    }

    // plainstyle-allow(erased-error): `FunctionContext` declares `String` errors.
    fn write_memory(&mut self, address: Pointer<u8>, data: &[u8]) -> Result<(), String> {
        let (bytes, _) = self.heap().map_err(|error| format!("{error}"))?;
        let Some(slot) = util::checked_range(usize::from(address), data.len(), bytes.len())
            .and_then(move |range| bytes.get_mut(range))
        else {
            return Err(format!("{}", HostError::InvalidWriteRange));
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "checked_range returns exactly data.len() bytes"
        )]
        slot.copy_from_slice(data);
        Ok(())
    }

    // plainstyle-allow(erased-error): `FunctionContext` declares `String` errors.
    fn allocate_memory(&mut self, size: WordSize) -> Result<Pointer<u8>, String> {
        self.allocate(size).map(|(address, _)| address).map_err(|error| format!("{error}"))
    }

    // plainstyle-allow(erased-error): `FunctionContext` declares `String` errors.
    fn deallocate_memory(&mut self, ptr: Pointer<u8>) -> Result<(), String> {
        self.deallocate(ptr).map_err(|error| format!("{error}"))
    }

    fn register_panic_error_message(&mut self, message: &str) {
        self.0.data_mut().panic_message = Some(String::from(message));
    }
}

impl CodeExecutor for Executor {
    type Error = Error;

    /// `WasmExecutor::call` (`executor.rs:497-535`).
    fn call(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
        method: &str,
        data: &[u8],
        context: CallContext,
    ) -> (Result<Vec<u8>, Error>, bool) {
        (self.execute_call(ext, runtime_code, method, data, context).map_err(Failure::sdk), false)
    }
}

impl RuntimeVersionOf for Executor {
    /// `WasmExecutor::runtime_version` (`executor.rs:538-565`).
    fn runtime_version(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
    ) -> Result<RuntimeVersion, Error> {
        self.version(ext, runtime_code).map_err(Failure::sdk)
    }
}

impl ReadRuntimeVersion for Executor {
    /// `WasmExecutor::read_runtime_version` (`executor.rs:453-489`): the embedded version, else
    /// `Core_version` of a module prepared for this one call in an engine of its own, whose instance
    /// takes no shared slot: `sp_io::misc::runtime_version` reaches here from a live call.
    fn read_runtime_version(
        &self,
        wasm_code: &[u8],
        ext: &mut dyn Externalities,
        // plainstyle-allow(erased-error): `ReadRuntimeVersion` declares `String` errors.
    ) -> Result<Vec<u8>, String> {
        let (blob, version) = embedded(wasm_code)?;
        if let Some(version) = version {
            return Ok(version.encode());
        }
        self.uncached(blob, ext, MissingImports::Stub, "Core_version", &[])
            .map_err(|failure| format!("{}", sdk(failure, "Core_version")))
    }
}

fn embedded(wasm_code: &[u8]) -> sp_wasm_interface::Result<(RuntimeBlob, Option<RuntimeVersion>)> {
    let blob = RuntimeBlob::uncompress_if_needed(wasm_code)
        .map_err(|error| format!("Failed to create runtime blob: {error:?}"))?;
    let version = sc_executor::read_embedded_version(&blob)
        .map_err(|error| format!("Failed to read the static section: {error:?}"))?;
    Ok((blob, version))
}

fn pooling(count: u32) -> InstanceAllocationStrategy {
    let mut pooling = PoolingAllocationConfig::default();
    let _ = pooling
        .max_unused_warm_slots(WARM_SLOTS)
        .max_core_instance_size(POOL_INSTANCE_BYTES)
        .table_elements(TABLE_ELEMENTS)
        .max_memory_size(MEMORY_BYTES);
    let _ = pooling.max_tables_per_module(1).max_memories_per_module(1);
    let _ = pooling
        .total_core_instances(count)
        .total_tables(count)
        .total_memories(count)
        .total_component_instances(0);
    InstanceAllocationStrategy::Pooling(pooling)
}

fn engine(config: &wasmtime::Config) -> Result<Engine, WasmError> {
    Engine::new(config)
        .map_err(|error| WasmError::Other(format!("cannot create the wasmtime engine: {error:#}")))
}

/// Whether a reused pooling slot presents a module's initial memory again under copy-on-write
/// initialization, which the SDK asks of `madvise` (`util.rs:60-146`): one slot, so the second
/// instance reuses the first's; the first overwrites its data byte and its empty second page.
fn reuse_restores_memory(config: &wasmtime::Config) -> Result<bool, WasmError> {
    let mut probe = config.clone();
    let _ = probe.memory_init_cow(true);
    let _ = probe.allocation_strategy(pooling(1));
    let engine = engine(&probe)?;
    let module = Module::new(&engine, PROBE).map_err(|error| format_module_error(&error))?;
    {
        let mut store = Store::new(&engine, ());
        let memory = instantiate(&module, &mut store)?;
        let (low, high) = memory
            .data_mut(&mut store)
            .split_at_mut_checked(PAGE_BYTES)
            .expect("the probe memory has two pages");
        let ([first, ..], [second, ..]) = (low, high) else {
            unreachable!("each page of the probe memory has bytes")
        };
        *first = !PROBE_BYTE;
        *second = PROBE_BYTE;
    }
    let mut store = Store::new(&engine, ());
    let memory = instantiate(&module, &mut store)?;
    let (low, high) =
        memory.data(&store).split_at_checked(PAGE_BYTES).expect("the probe memory has two pages");
    let ([first, ..], [second, ..]) = (low, high) else {
        unreachable!("each page of the probe memory has bytes")
    };
    Ok(*first == PROBE_BYTE && *second == 0)
}

/// The probe module's memory in a new instance.
fn instantiate(module: &Module, store: &mut Store<()>) -> Result<wasmtime::Memory, WasmError> {
    let memory = wasmtime::Instance::new(&mut *store, module, &[])
        .map_err(|error| {
            WasmError::Other(format!("failed to instantiate a new WASM module instance: {error:#}"))
        })?
        .get_memory(&mut *store, "memory")
        // reason: `PROBE` exports its one memory as `memory`.
        .expect("the probe exports its memory");
    Ok(memory)
}

#[cfg(test)]
mod tests;
