//! Shukuzo's executor of Substrate runtimes: the pinned SDK's engine, allocator, host functions and
//! call protocol, with the allocator borrowed in place beside the instance's memory.
//!
//! Each step names the line of `sc-executor` or `sc-executor-wasmtime` at the pinned revision that it
//! equals; `tests/executor` compares every answer with `sc_executor::WasmExecutor`'s.

#![forbid(unsafe_code)]

mod wide_multiply;

use core::any::TypeId;
use core::fmt;
use core::hash::BuildHasherDefault;
use core::marker::PhantomData;
use core::num::NonZeroU32;
use core::panic::AssertUnwindSafe;
use parity_scale_codec::{Decode as _, Encode as _};
use parking_lot::{Condvar, Mutex};
use sc_allocator::FreeingBumpHeapAllocator;
use sc_executor::RuntimeVersionOf;
use sc_executor::error::{Backtrace, Error, MessageWithBacktrace, WasmError};
use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_executor_common::util::checked_range;
use sc_executor_common::wasm_runtime::HeapAllocStrategy;
use schnellru::{ByLength, LruMap};
use sp_core::traits::{
    CallContext, CodeExecutor, Externalities, ExternalitiesExt as _, FetchRuntimeCode as _,
    ReadRuntimeVersion, RuntimeCode,
};
use sp_version::RuntimeVersion;
use sp_wasm_interface::{
    Function, FunctionContext, HostFunctions, Pointer, Value, ValueType, WordSize,
};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::hash::DefaultHasher;
use std::path::Path;
use std::sync::Arc;
use wasmtime::{
    Cache, CacheConfig, Caller, Engine, ExternType, FuncType, InstanceAllocationStrategy,
    InstancePre, Linker, Module, OptLevel, PoolingAllocationConfig, ProfilingStrategy, Store, Val,
    ValType, WasmFeatures,
};

type AdmitOutput = Box<dyn FnOnce(usize) -> bool + Send>;

/// A caller's one-shot reservation before the native executor copies a validated return.
pub struct OutputAdmission(Option<AdmitOutput>);

impl OutputAdmission {
    /// Returns an extension that reserves the encoded length, or refuses the call.
    pub fn new<F: FnOnce(usize) -> bool + Send + 'static>(admit: F) -> Self {
        Self(Some(Box::new(admit)))
    }
}

impl sp_externalities::Extension for OutputAdmission {
    #[expect(
        clippy::disallowed_types,
        reason = "type erasure is required by the SDK extension trait"
    )]
    fn as_mut_any(&mut self) -> &mut dyn core::any::Any {
        self
    }

    fn type_id(&self) -> TypeId {
        TypeId::of::<Self>()
    }
}

/// The wasm page, in bytes.
const PAGE_SIZE: usize = 65536;

/// sc-executor-wasmtime's engine values for a static heap (`runtime.rs:232-330`): the native stack
/// it restores, and the pooling allocator's warm slots, instance bytes, table elements and memory
/// pages.
const NATIVE_STACK: usize = 1024 * 1024;
const WARM_SLOTS: u32 = 4;
const INSTANCE_BYTES: usize = 128 * 1024;
const TABLE_ELEMENTS: usize = 8192;
const MEMORY_BYTES: usize = 0x10000 * PAGE_SIZE;

/// The WebAssembly features `sc-executor-wasmtime` at the pinned SDK revision keeps enabled after
/// disabling reference types, SIMD, bulk memory, multi-value, multi-memory, threads and memory64
/// (`runtime.rs:270-296`).
const WASM_FEATURES: WasmFeatures = WasmFeatures::FLOATS
    .union(WasmFeatures::MUTABLE_GLOBAL)
    .union(WasmFeatures::SIGN_EXTENSION)
    .union(WasmFeatures::SATURATING_FLOAT_TO_INT);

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

/// Runs runtimes of one chain. Generic over the host functions, as `sc_executor::WasmExecutor` is.
pub struct Executor<H> {
    shared: Arc<Shared>,
    output_admission: bool,
    /// An importer's hold on the runtime it ran last, which it runs again without the cache.
    importer: Option<Arc<Held>>,
    host_functions: PhantomData<fn() -> H>,
}

/// The runtime one importer ran last. The importer finds it here first, so a reader's preparation
/// that evicts it from the cache never makes the importer prepare it again.
#[derive(Default)]
struct Held(Mutex<Option<Hold>>);

/// A held runtime with the code hash and heap pages it was prepared for.
struct Hold {
    id: Id<Vec<u8>>,
    runtime: Arc<Runtime>,
}

struct Shared {
    /// One engine for every runtime: under a static heap no engine value depends on the runtime.
    engine: Engine,
    /// The legacy version read's engine: the same values, with one pooling slot.
    uncached: wasmtime::Config,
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
    preparing: HashMap<Id<Vec<u8>>, Arc<Prepared>, BuildHasherDefault<DefaultHasher>>,
    /// The code refused for imports the host lacks, by code hash, in place of its runtime under
    /// any heap; never evicted, so the refusal answers every later call in this process, and a
    /// newer binary prepares the code again.
    refused: HashMap<Vec<u8>, Arc<Unpreparable>, BuildHasherDefault<DefaultHasher>>,
}

impl Runtimes {
    /// Ends `prepared`, the preparation of `id`, with its `result`.
    fn settle(
        &mut self,
        id: Id<Vec<u8>>,
        prepared: &Arc<Prepared>,
        result: Result<Arc<Runtime>, Refused>,
    ) -> Result<Arc<Runtime>, CallError> {
        match result {
            Ok(runtime) => {
                let _ = self.preparing.remove(&id);
                let _ = self.ready.insert(id, Arc::clone(&runtime));
                let _ = prepared.runtime.get_or_init(|| Arc::clone(&runtime));
                Ok(runtime)
            }
            // reason: the refused code is held in place of its runtime, so its preparation ends
            // with it, and every later caller reads the refusal.
            Err(Refused::Imports(imports)) => {
                let _ = self.preparing.remove(&id);
                let refusal = Arc::new(Unpreparable::new(imports));
                let _ = self.refused.insert(id.code_hash, Arc::clone(&refusal));
                Err(CallError::Unpreparable(refusal))
            }
            // Every caller holding this preparation tries it again in turn, as each SDK caller
            // does after a failure; the last removes it, so no second one exists beside it.
            Err(Refused::Wasm(error)) => {
                if Arc::strong_count(prepared) == 2 {
                    let _ = self.preparing.remove(&id);
                }
                Err(CallError::Prepare(error))
            }
        }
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

/// A runtime being prepared. Its first caller holds `preparing` while it prepares, and the others
/// wait on it and read the runtime again; nobody waits on the cache's lock.
struct Prepared {
    #[expect(
        clippy::disallowed_types,
        reason = "the callers that join one preparation share the runtime its first caller prepares"
    )]
    runtime: std::sync::OnceLock<Arc<Runtime>>,
    /// Held while the runtime is prepared, so one runtime compiles once.
    preparing: Mutex<()>,
}

struct Runtime {
    instance_pre: InstancePre<Guest>,
    version: Option<RuntimeVersion>,
}

/// The engine's pooling slots: a call takes one before it instantiates, and waits while all are
/// taken (`runtime.rs:109-131`).
struct Instances {
    count: u32,
    taken: Mutex<u32>,
    released: Condvar,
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
    /// The caller refused memory for a validated return.
    OutputRefused,
    /// The runtime trapped after it registered a panic message, attached.
    Panic(Box<MessageWithBacktrace>),
    /// The runtime was not prepared.
    Prepare(WasmError),
    /// The code needs host functions this binary lacks.
    Unpreparable(Arc<Unpreparable>),
    /// The runtime trapped; the trap's message is attached.
    Trap(Box<MessageWithBacktrace>),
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
struct Slot<'instances>(&'instances Instances);

/// The store's data for one call.
#[derive(Default)]
struct Guest {
    /// Present once the instance exists.
    heap: Option<Heap>,
    panic_message: Option<String>,
}

struct Heap {
    memory: wasmtime::Memory,
    /// Fixed page count of `memory`, validated once at instantiation: a static heap's minimum
    /// equals its maximum (`runtime_blob.rs:169-172`).
    pages: u32,
    allocator: FreeingBumpHeapAllocator,
    /// Set while the allocator runs, so an allocation that unwinds leaves it set.
    allocating: bool,
}

/// One host call's context: the memory's bytes and the heap, borrowed from the caller together
/// once, so no access within the call borrows the store again; no heap exists in a start function.
struct HostCall<'caller> {
    heap: Option<(&'caller mut [u8], &'caller mut Heap)>,
    panic_message: &'caller mut Option<String>,
}

/// The instance's linear memory as the allocator sees it: fixed, because a static heap's minimum is
/// its maximum (`runtime_blob.rs:169-172`).
struct Linear<'memory> {
    bytes: &'memory mut [u8],
    pages: u32,
}

impl<H> Clone for Executor<H> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            output_admission: self.output_admission,
            importer: self.importer.as_ref().map(Arc::clone),
            host_functions: PhantomData,
        }
    }
}

impl<H: HostFunctions> Executor<H> {
    /// An executor whose runtimes have `heap_pages` beyond their own, `instances` running at once and
    /// `runtimes` kept compiled, compiled code cached under `cache_path`.
    pub fn new(
        heap_pages: u32,
        instances: NonZeroU32,
        runtimes: NonZeroU32,
        cache_path: Option<&Path>,
    ) -> Result<Self, WasmError> {
        let mut config = config(cache_path)?;
        let copy_on_write = reuse_restores_memory(&config)?;
        if !copy_on_write {
            tracing::warn!(
                "You're running on a system with a broken `madvise(MADV_DONTNEED)` implementation. This will result in lower performance."
            );
        }
        let _ = config.memory_init_cow(copy_on_write);
        let mut uncached = config.clone();
        let _ = uncached.allocation_strategy(pooling(1));
        let _ = config.allocation_strategy(pooling(instances.get()));
        Ok(Self {
            shared: Arc::new(Shared {
                engine: engine(&config)?,
                uncached,
                runtimes: Mutex::new(Runtimes {
                    ready: LruMap::with_hasher(
                        ByLength::new(runtimes.get()),
                        BuildHasherDefault::new(),
                    ),
                    preparing: HashMap::with_hasher(BuildHasherDefault::new()),
                    refused: HashMap::with_hasher(BuildHasherDefault::new()),
                }),
                instances: Instances {
                    count: instances.get(),
                    taken: Mutex::new(0),
                    released: Condvar::new(),
                },
                heap_pages,
            }),
            output_admission: false,
            importer: None,
            host_functions: PhantomData,
        })
    }

    /// This executor for one importer: it runs the runtime it ran last again without the cache, so
    /// preparations of other runtimes, a reader's above all, never make it prepare that runtime
    /// again. Clones of the returned executor are the same importer.
    pub fn importing(&self) -> Self {
        let mut executor = self.clone();
        executor.importer = Some(Arc::new(Held::default()));
        executor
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
        let heap_pages = self.onchain_heap_pages(runtime_code);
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

    /// Shares this executor's runtimes with an SDK state machine, whose externalities support
    /// output admission extensions.
    pub fn for_state_machine(&self) -> Self {
        let mut executor = self.clone();
        executor.output_admission = true;
        executor
    }

    /// Executes a runtime export, returning absence only if the selected module does not export
    /// the method. Invalid signatures, runtime traps, and storage/compilation faults are errors.
    pub fn call_if_present(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
        method: &str,
        data: &[u8],
        context: CallContext,
    ) -> Result<Option<Vec<u8>>, Box<Error>> {
        match self.contextual_call(ext, runtime_code, method, data, context) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(CallError::MissingExport) => Ok(None),
            Err(source) => Err(Box::new(sdk(source, method))),
        }
    }

    /// Whether the module `runtime_code` selects exports `method`, read from the prepared module
    /// without instantiating it.
    pub fn exports(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
        method: &str,
        context: CallContext,
    ) -> Result<bool, Box<Error>> {
        let runtime = self
            .runtime(ext, runtime_code, self.context_heap_pages(runtime_code, context))
            .map_err(|source| Box::new(sdk(source, method)))?;
        Ok(runtime.instance_pre.module().get_export(method).is_some())
    }

    fn context_heap_pages(&self, runtime_code: &RuntimeCode<'_>, context: CallContext) -> u32 {
        match context {
            CallContext::Offchain => self.shared.heap_pages,
            CallContext::Onchain => self.onchain_heap_pages(runtime_code),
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
        count(&Site::Called(method), 1);
        self.execute(
            ext,
            runtime_code,
            self.context_heap_pages(runtime_code, context),
            method,
            data,
        )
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

    /// `uncached_call`, failing with this crate's error.
    fn uncached(
        &self,
        runtime_blob: RuntimeBlob,
        ext: &mut dyn Externalities,
        missing: MissingImports,
        export_name: &str,
        call_data: &[u8],
    ) -> Result<Vec<u8>, CallError> {
        let engine = engine(&self.shared.uncached).map_err(CallError::CreateModule)?;
        let instance_pre =
            instance_pre::<H>(&engine, runtime_blob, self.shared.heap_pages, missing)
                .map_err(|refused| CallError::CreateModule(refused.wasm()))?;
        match sc_executor::with_externalities_safe(
            ext,
            AssertUnwindSafe(|| invoke(&engine, &instance_pre, export_name, call_data, None)),
        ) {
            Ok(result) => result,
            Err(unwound) => Err(CallError::Unwind(Box::new(unwound))),
        }
    }

    /// `code`'s runtime with `heap_pages`: an importer's held runtime where it is that one, else the
    /// cache's, which an importer then holds.
    fn runtime(
        &self,
        ext: &mut dyn Externalities,
        code: &RuntimeCode<'_>,
        heap_pages: u32,
    ) -> Result<Arc<Runtime>, CallError> {
        let Some(importer) = &self.importer else { return self.cached(ext, code, heap_pages) };
        let wanted = Id { code_hash: code.hash.as_slice(), heap_pages };
        if let Some(hold) = importer.0.lock().as_ref()
            && wanted == hold.id
        {
            return Ok(Arc::clone(&hold.runtime));
        }
        let runtime = self.cached(ext, code, heap_pages)?;
        let id = Id { code_hash: code.hash.clone(), heap_pages };
        let previous = importer.0.lock().replace(Hold { id, runtime: Arc::clone(&runtime) });
        drop(previous);
        Ok(runtime)
    }

    /// `code`'s runtime with `heap_pages`, prepared once by its first caller while the cache stays
    /// free (`wasm_runtime.rs:236-285`).
    fn cached(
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
                Entry::Occupied(entry) => Arc::clone(entry.get()),
                Entry::Vacant(entry) => {
                    #[expect(
                        clippy::disallowed_types,
                        reason = "the cell that the `runtime` field of `Prepared` declares"
                    )]
                    let runtime = std::sync::OnceLock::new();
                    Arc::clone(
                        entry.insert(Arc::new(Prepared { runtime, preparing: Mutex::new(()) })),
                    )
                }
            };
            (id, prepared)
        };
        if let Some(runtime) = prepared.runtime.get() {
            return Ok(Arc::clone(runtime));
        }
        let preparing = prepared.preparing.lock();
        if let Some(runtime) = prepared.runtime.get() {
            return Ok(Arc::clone(runtime));
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "the SDK's preparation event states its duration (`wasm_runtime.rs:247-267`)"
        )]
        let time = std::time::Instant::now();
        let result = Runtime::prepare::<H>(&self.shared, ext, code, heap_pages).map(Arc::new);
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
                tracing::warn!(target: "wasm-runtime", error = ?error, "Cannot create a runtime");
            }
        }
        let result = self.shared.runtimes.lock().settle(id, &prepared, result);
        drop(preparing);
        result
    }

    /// The on-chain heap: `:heappages` when the code carries it, else the executor's
    /// (`executor.rs:511-518`).
    fn onchain_heap_pages(&self, code: &RuntimeCode<'_>) -> u32 {
        match code.heap_pages {
            // reason: the SDK reads `:heappages` into `Static { extra_pages: h as _ }`.
            Some(pages) => {
                let [first, second, third, fourth, ..] = pages.to_le_bytes();
                u32::from_le_bytes([first, second, third, fourth])
            }
            None => self.shared.heap_pages,
        }
    }

    /// `method` of `runtime_code`'s runtime with `heap_pages`, run in an externalities scope.
    fn execute(
        &self,
        mut ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
        heap_pages: u32,
        method: &str,
        data: &[u8],
    ) -> Result<Vec<u8>, CallError> {
        let admission = if self.output_admission {
            ext.extension::<OutputAdmission>().and_then(|output| output.0.take())
        } else {
            None
        };
        let runtime = self.runtime(ext, runtime_code, heap_pages)?;
        match sc_executor::with_externalities_safe(
            ext,
            AssertUnwindSafe(|| runtime.call(&self.shared, method, data, admission)),
        ) {
            Ok(result) => result,
            Err(unwound) => Err(CallError::Unwind(Box::new(unwound))),
        }
    }
}

impl Runtime {
    /// `create_versioned_wasm_runtime` (`wasm_runtime.rs:384-440`): the version the blob embeds, else
    /// what its `Core_version` answers.
    fn prepare<H: HostFunctions>(
        shared: &Shared,
        ext: &mut dyn Externalities,
        code: &RuntimeCode<'_>,
        heap_pages: u32,
    ) -> Result<Self, Refused> {
        let code = code.fetch_runtime_code().ok_or(WasmError::CodeNotFound)?;
        let blob = RuntimeBlob::uncompress_if_needed(&code)?;
        let version = sc_executor::read_embedded_version(&blob)?;
        let mut runtime = Self {
            instance_pre: instance_pre::<H>(
                &shared.engine,
                blob,
                heap_pages,
                MissingImports::Reject,
            )?,
            version,
        };
        if runtime.version.is_none() {
            let Ok(answer) = sc_executor::with_externalities_safe(
                ext,
                AssertUnwindSafe(|| runtime.call(shared, "Core_version", &[], None)),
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
        Ok(runtime)
    }

    /// One call in a fresh instance of a taken slot; the store drops before the slot is released,
    /// as the SDK's `InstanceWrapper` orders them (`instance_wrapper.rs:115-122`).
    fn call(
        &self,
        shared: &Shared,
        method: &str,
        data: &[u8],
        admission: Option<AdmitOutput>,
    ) -> Result<Vec<u8>, CallError> {
        let _slot_guard = shared.instances.take();
        invoke(&shared.engine, &self.instance_pre, method, data, admission)
    }
}

impl Instances {
    fn take(&self) -> Slot<'_> {
        let mut taken = self.taken.lock();
        while *taken >= self.count {
            self.released.wait(&mut taken);
        }
        *taken += 1;
        Slot(self)
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        *self.0.taken.lock() -= 1;
        let _ = self.0.released.notify_one();
    }
}

/// One call of `method` with `data` in a new instance (`runtime.rs:163-176,679-742`).
fn invoke(
    engine: &Engine,
    instance_pre: &InstancePre<Guest>,
    method: &str,
    data: &[u8],
    admission: Option<AdmitOutput>,
) -> Result<Vec<u8>, CallError> {
    let mut store = Store::new(engine, Guest::default());
    let instance = instance_pre.instantiate(&mut store).map_err(CallError::Instantiate)?;
    let Some(memory) = instance.get_export(&mut store, "memory") else {
        return Err(CallError::MissingMemory);
    };
    let Some(memory) = memory.into_memory() else { return Err(CallError::InvalidMemory) };
    let Some(heap_base) = instance.get_export(&mut store, "__heap_base") else {
        return Err(CallError::MissingHeapBase);
    };
    let Some(heap_base) = heap_base.into_global() else {
        return Err(CallError::InvalidHeapBaseKind);
    };
    let Some(heap_base) = heap_base.get(&mut store).i32() else {
        return Err(CallError::InvalidHeapBaseType);
    };
    let Some(entry) = instance.get_export(&mut store, method) else {
        return Err(CallError::MissingExport);
    };
    let Some(entry) = entry.into_func() else { return Err(CallError::InvalidExport) };
    let Ok(entry) = entry.typed::<(u32, u32), u64>(&store) else {
        return Err(CallError::InvalidExportSignature);
    };
    // reason: the SDK reads `__heap_base` as `heap_base as u32` (`instance_wrapper.rs:182`).
    let mut allocator = FreeingBumpHeapAllocator::new(heap_base.cast_unsigned());
    let memory_type = memory.ty(&store);
    let bytes = memory.data_mut(&mut store);
    let pages =
        u32::try_from(bytes.len() / PAGE_SIZE).expect("a wasm32 memory holds at most 65536 pages");
    assert_eq!(
        memory_type.maximum(),
        Some(u64::from(pages)),
        "static heap memory must keep its initial page count"
    );
    let Ok(length) = WordSize::try_from(data.len()) else {
        return Err(CallError::InputTooLarge);
    };
    let pointer =
        allocator.allocate(&mut Linear { bytes, pages }, length).map_err(CallError::Allocate)?;
    let Some(slot) = checked_range(usize::from(pointer), data.len(), bytes.len())
        .and_then(|range| bytes.get_mut(range))
    else {
        return Err(CallError::InvalidInputRange);
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "slot has data.len() bytes: checked_range cut it to that length"
    )]
    slot.copy_from_slice(data);
    store.data_mut().heap = Some(Heap { memory, pages, allocator, allocating: false });
    let result = call_entry(&mut store, &entry, (u32::from(pointer), length))?;
    let (output, output_length) = sp_runtime_interface::unpack_ptr_and_len(result);
    let output_bytes = memory.data(&store);
    let output = usize::try_from(output).expect("a usize holds every u32 pointer");
    let output_length = usize::try_from(output_length).expect("a usize holds every u32 length");
    let Some(slice) = checked_range(output, output_length, output_bytes.len())
        .and_then(|range| output_bytes.get(range))
    else {
        return Err(CallError::InvalidOutputRange);
    };
    if admission.is_some_and(|admit| !admit(output_length)) {
        return Err(CallError::OutputRefused);
    }
    Ok(Box::<[u8]>::from(slice).into_vec())
}

/// Calls `entry` once and asserts the allocator did not unwind out of an active operation.
fn call_entry(
    store: &mut Store<Guest>,
    entry: &wasmtime::TypedFunc<(u32, u32), u64>,
    input: (u32, u32),
) -> Result<u64, CallError> {
    #[expect(
        clippy::disallowed_methods,
        reason = "an unwinding allocator panics out of the host call and must still trigger the SDK's post-call allocator assertion"
    )]
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| entry.call(&mut *store, input)));
    // reason: the SDK moves its allocator out of the host state for each host allocation, so one
    // that unwinds leaves none, and reading its statistics after the call panics with this message
    // (`host.rs:89-122`, `runtime.rs:697-701`); the version paths map that panic, not an error.
    assert!(
        !store.data().heap.as_ref().is_some_and(|heap| heap.allocating),
        "Allocator is always set and only unavailable when doing an allocation/deallocation; qed"
    );
    #[expect(
        clippy::disallowed_methods,
        reason = "rethrows any non-allocator unwind from entry.call unchanged"
    )]
    let result = match result {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    result.map_err(|trap| trapped(store, &trap))
}

/// The error a trapped call answers with: the runtime's panic message when it registered one.
fn trapped(store: &mut Store<Guest>, trap: &wasmtime::Error) -> CallError {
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

/// The width Wasmtime pads the offset column of its backtrace lines to.
const RAW_OFFSET_WIDTH: usize = 8;

/// Formats a Wasmtime backtrace with the six-character hex offset column and fourteen-space
/// inlined-frame indent `sc-executor-wasmtime` emits, keeping trap text byte-identical.
fn format_backtrace(backtrace: &wasmtime::WasmBacktrace) -> String {
    let raw = format!("{backtrace}");
    let mut formatted = String::with_capacity(raw.len());
    for (index, line) in raw.split('\n').enumerate() {
        if index > 0 {
            formatted.push('\n');
        }
        if let Some(rest) = line.strip_prefix("                - ") {
            formatted.push_str("              - ");
            formatted.push_str(rest);
        } else if let Some((prefix, rest)) = line.split_once(": ")
            && let Some((offset, tail)) = rest.split_once(" - ")
            && offset.len() == RAW_OFFSET_WIDTH
            && offset.trim_ascii_start().starts_with("0x")
        {
            let trimmed =
                offset.strip_prefix("  ").or_else(|| offset.strip_prefix(' ')).unwrap_or(offset);
            formatted.push_str(prefix);
            formatted.push_str(": ");
            formatted.push_str(trimmed);
            formatted.push_str(" - ");
            formatted.push_str(tail);
        } else {
            formatted.push_str(line);
        }
    }
    formatted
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
        CallError::OutputRefused => Error::from("the caller refused the runtime result"),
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

/// The binary a module is created from: `blob` with its memory exported and sized for a static
/// heap of `heap_pages`.
fn sized(mut blob: RuntimeBlob, heap_pages: u32) -> Result<Vec<u8>, WasmError> {
    blob.convert_memory_import_into_export()?;
    blob.setup_memory_according_to_heap_alloc_strategy(HeapAllocStrategy::Static {
        extra_pages: heap_pages,
    })?;
    Ok(blob.serialize())
}

/// `blob` compiled for a static heap of `heap_pages` and linked to the host functions `H`
/// (`runtime.rs:567-658`); with `Stub`, an import the host lacks traps only when called.
fn instance_pre<H: HostFunctions>(
    engine: &Engine,
    blob: RuntimeBlob,
    heap_pages: u32,
    missing_imports: MissingImports,
) -> Result<InstancePre<Guest>, Refused> {
    let mut binary = sized(blob, heap_pages)?;
    count(&Site::Created(&binary), 1);
    wide_multiply::lower(&mut binary);
    let module = Module::new(engine, binary).map_err(|error| format_module_error(&error))?;
    let mut linker = Linker::new(engine);
    let mut pending = function_imports(&module)?;
    let sdk = sdk_specialized();
    for function in H::host_functions() {
        let name = function.name();
        if pending.remove(name).is_none() {
            continue;
        }
        // reason: `sdk_specialized` returns one slot for each entry of `SPECIALIZED`.
        let own = SPECIALIZED
            .iter()
            .zip(sdk)
            .find(|((specialized, _), _)| *specialized == name)
            .filter(|(_, expected)| {
                expected.is_some_and(|sdk_function| same_function(function, sdk_function))
            })
            .map(|((_, register), _)| register);
        let registered = match own {
            Some(register) => register(&mut linker, name),
            None => register_dynamic(engine, &mut linker, function),
        };
        registered.map_err(|error| register_error(name, &error))?;
    }
    let missing = pending;
    if missing_imports == MissingImports::Stub {
        for (name, function) in missing {
            let error = format!("call to a missing function env:{name}");
            let _ = linker
                .func_new("env", name, function, move |_, _, _| {
                    Err(wasmtime::Error::msg(error.clone()))
                })
                // reason: only imports no host function registered remain, each name once.
                .expect("a missing import is not yet defined");
        }
    } else if !missing.is_empty() {
        return Err(Refused::Imports(missing.keys().map(|name| format!("env:{name}")).collect()));
    }
    Ok(linker
        .instantiate_pre(&module)
        .map_err(|error| WasmError::Other(format!("cannot preinstantiate module: {error:#}")))?)
}

/// Formats a `Module::new` error, mapping Wasmtime 50's `wasmparser` offset suffix back to
/// `sc-executor-wasmtime`'s prefix wording so module-construction refusals stay byte-identical.
fn format_module_error(error: &wasmtime::Error) -> WasmError {
    const MARKER: &str = "failed to parse WebAssembly module: ";
    const SUFFIX: &str = " (at offset 0x";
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

/// The SDK host functions this executor specializes, each with the registration of its own
/// implementation, which replaces the SDK's where the SDK's is the one registered.
type Register = fn(&mut Linker<Guest>, &str) -> wasmtime::Result<()>;

const SPECIALIZED: [(&str, Register); 19] = [
    ("ext_allocator_malloc_version_1", |linker, name| {
        linker.func_wrap("env", name, malloc).map(drop)
    }),
    ("ext_allocator_free_version_1", |linker, name| linker.func_wrap("env", name, free).map(drop)),
    ("ext_hashing_keccak_256_version_1", |linker, name| {
        linker.func_wrap("env", name, keccak_256).map(drop)
    }),
    ("ext_hashing_keccak_512_version_1", |linker, name| {
        linker.func_wrap("env", name, keccak_512).map(drop)
    }),
    ("ext_hashing_sha2_256_version_1", |linker, name| {
        linker.func_wrap("env", name, sha2_256).map(drop)
    }),
    ("ext_hashing_blake2_128_version_1", |linker, name| {
        linker.func_wrap("env", name, blake2_128).map(drop)
    }),
    ("ext_hashing_blake2_256_version_1", |linker, name| {
        linker.func_wrap("env", name, blake2_256).map(drop)
    }),
    ("ext_hashing_twox_64_version_1", |linker, name| {
        linker.func_wrap("env", name, twox_64).map(drop)
    }),
    ("ext_hashing_twox_128_version_1", |linker, name| {
        linker.func_wrap("env", name, twox_128).map(drop)
    }),
    ("ext_hashing_twox_256_version_1", |linker, name| {
        linker.func_wrap("env", name, twox_256).map(drop)
    }),
    ("ext_crypto_ed25519_verify_version_1", |linker, name| {
        linker.func_wrap("env", name, ed25519_verify_version_1).map(drop)
    }),
    ("ext_crypto_sr25519_verify_version_1", |linker, name| {
        linker.func_wrap("env", name, sr25519_verify_version_1).map(drop)
    }),
    ("ext_crypto_sr25519_verify_version_2", |linker, name| {
        linker.func_wrap("env", name, sr25519_verify_version_2).map(drop)
    }),
    ("ext_crypto_ecdsa_verify_version_1", |linker, name| {
        linker.func_wrap("env", name, ecdsa_verify_version_1).map(drop)
    }),
    ("ext_crypto_ecdsa_verify_version_2", |linker, name| {
        linker.func_wrap("env", name, ecdsa_verify_version_2).map(drop)
    }),
    ("ext_crypto_secp256k1_ecdsa_recover_version_2", |linker, name| {
        linker.func_wrap("env", name, secp256k1_ecdsa_recover_version_2).map(drop)
    }),
    ("ext_crypto_secp256k1_ecdsa_recover_compressed_version_2", |linker, name| {
        linker.func_wrap("env", name, secp256k1_ecdsa_recover_compressed_version_2).map(drop)
    }),
    ("ext_storage_get_version_1", |linker, name| {
        linker.func_wrap("env", name, storage_get).map(drop)
    }),
    ("ext_storage_set_version_1", |linker, name| {
        linker.func_wrap("env", name, storage_set).map(drop)
    }),
];

fn register_error(fn_name: &str, error: &wasmtime::Error) -> WasmError {
    WasmError::Other(format!(
        "failed to register host function '{fn_name}' with the WASM linker: {error:#}"
    ))
}

/// The SDK implementations of [`SPECIALIZED`], used to tell un-overridden SDK host functions from
/// caller overrides in [`instance_pre`].
fn sdk_specialized() -> [Option<&'static dyn Function>; SPECIALIZED.len()] {
    let mut sdk = [None; SPECIALIZED.len()];
    // plainstyle-allow(wide-tuple): the SDK registers its host functions as one tuple of interfaces
    let functions = <(
        sp_io::allocator::HostFunctions,
        sp_io::hashing::HostFunctions,
        sp_io::crypto::HostFunctions,
        sp_io::storage::HostFunctions,
    )>::host_functions();
    for function in functions {
        let name = function.name();
        if let Some(slot) = SPECIALIZED.iter().position(|(specialized, _)| *specialized == name)
            && let Some(entry) = sdk.get_mut(slot)
        {
            let _ = entry.get_or_insert(function);
        }
    }
    sdk
}

fn same_function(left: &'static dyn Function, right: &'static dyn Function) -> bool {
    core::ptr::eq(left, right)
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

fn register_dynamic(
    engine: &Engine,
    linker: &mut Linker<Guest>,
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

fn dynamic_host_call(
    function: &'static dyn Function,
    caller: &mut Caller<'_, Guest>,
    params: &[Val],
    results: &mut [Val],
) -> wasmtime::Result<()> {
    let mut context = HostCall::of(caller);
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
    Ok(())
}

/// Borrows linear memory and the heap directly from `caller` without touching `panic_message`.
fn borrow_heap<'caller>(
    caller: &'caller mut Caller<'_, Guest>,
) -> Option<(&'caller mut [u8], &'caller mut Heap)> {
    let memory = caller.data().heap.as_ref()?.memory;
    let (bytes, state) = memory.data_and_store_mut(caller);
    let heap = state.heap.as_mut()?;
    Some((bytes, heap))
}

/// Out-of-line refusal path for [`malloc`], preserving sp-io's panic hook and trap text.
// reason: allocator refusal ends execution; keeping panic formatting out of line removes the
// `Result<_, String>` stack frame and `format!` cold path from every hot `malloc` call.
#[cold]
#[inline(never)]
fn refused_malloc(result: Result<Pointer<u8>, HostError>) -> wasmtime::Result<u32> {
    catch_host_call(|| {
        // reason: sp-io's `malloc` panics on a refusal with this message (`io/src/lib.rs:1775`).
        Ok(u32::from(
            result.map_err(|error| format!("{error}")).expect("Failed to allocate memory"),
        ))
    })
}

/// Out-of-line refusal path for [`free`], as [`refused_malloc`] is for [`malloc`].
// reason: allocator refusal ends execution; keeping panic formatting out of line removes the
// `Result<_, String>` stack frame and `format!` cold path from every hot `free` call.
#[cold]
#[inline(never)]
fn refused_free(result: Result<(), HostError>) -> wasmtime::Result<()> {
    catch_host_call(|| {
        // reason: sp-io's `free` panics on a refusal with this message (`io/src/lib.rs:1780`).
        result.map_err(|error| format!("{error}")).expect("Failed to deallocate memory");
        Ok(())
    })
}

/// sp-io's `Allocator::malloc` as its generated host function runs it, within the same span: a
/// refused allocation panics with sp-io's message, which the panic hook reports, and the panic's
/// message is the trap's.
fn malloc(mut caller: Caller<'_, Guest>, size: u32) -> wasmtime::Result<u32> {
    count(&Site::HostCall, 1);
    within_host_call(
        || tracing::trace_span!(target: "sp_io::allocator", "malloc_version_1"),
        || {
            let Some((bytes, heap)) = borrow_heap(&mut caller) else {
                return refused_malloc(Err(HostError::MissingHeap));
            };
            heap.allocating = true;
            let pointer = heap.allocator.allocate(&mut Linear { bytes, pages: heap.pages }, size);
            heap.allocating = false;
            match pointer {
                Ok(pointer) => Ok(u32::from(pointer)),
                Err(error) => refused_malloc(Err(HostError::Allocate(error))),
            }
        },
    )
}

/// sp-io's `Allocator::free`, as [`malloc`] is its `malloc`.
fn free(mut caller: Caller<'_, Guest>, pointer: u32) -> wasmtime::Result<()> {
    count(&Site::HostCall, 1);
    within_host_call(
        || tracing::trace_span!(target: "sp_io::allocator", "free_version_1"),
        || {
            let Some((bytes, heap)) = borrow_heap(&mut caller) else {
                return refused_free(Err(HostError::MissingHeap));
            };
            heap.allocating = true;
            let freed = heap
                .allocator
                .deallocate(&mut Linear { bytes, pages: heap.pages }, Pointer::new(pointer));
            heap.allocating = false;
            match freed {
                Ok(()) => Ok(()),
                Err(error) => refused_free(Err(HostError::Deallocate(error))),
            }
        },
    )
}

macro_rules! hashing {
    ($($hash:ident),+ $(,)?) => {$(
        fn $hash(mut caller: Caller<'_, Guest>, data: u64) -> wasmtime::Result<u32> {
            let mut context = HostCall::of(&mut caller);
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
                let address = context.allocate(word)?;
                context.write_bytes(address, &digest)?;
                Ok(u32::from(address))
            })
        }
    )+};
}

hashing!(keccak_256, keccak_512, sha2_256, blake2_128, blake2_256, twox_64, twox_128, twox_256,);

macro_rules! verification {
    ($function:ident, $method:literal, $public_arg:literal, $scheme:ident, $signature_len:literal, $public_len:literal, $verify:path) => {
        fn $function(
            mut caller: Caller<'_, Guest>,
            signature: u32,
            message: u64,
            public: u32,
        ) -> wasmtime::Result<u32> {
            let context = HostCall::of(&mut caller);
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
        fn $function(
            mut caller: Caller<'_, Guest>,
            signature: u32,
            message: u32,
        ) -> wasmtime::Result<u64> {
            let mut context = HostCall::of(&mut caller);
            host_call(|| {
                let error = |source, name| argument(source, name, stringify!($method), "Crypto");
                let signature = context
                    .read_array(Pointer::new(signature))
                    .map_err(|cause| error(cause, "sig"))?;
                let message = context
                    .read_array(Pointer::new(message))
                    .map_err(|cause| error(cause, "msg"))?;
                let result = sp_io::crypto::$method(signature, message);
                let length = result.encoded_size();
                let word = WordSize::try_from(length).expect("an encoded result fits a word size");
                let address = context.allocate(word)?;
                result.encode_to(&mut context.write(address, length)?);
                Ok(sp_runtime_interface::pack_ptr_and_len(u32::from(address), word))
            })
        }
    };
}

recovery!(secp256k1_ecdsa_recover_version_2, secp256k1_ecdsa_recover);
recovery!(secp256k1_ecdsa_recover_compressed_version_2, secp256k1_ecdsa_recover_compressed);

fn storage_get(mut caller: Caller<'_, Guest>, key: u64) -> wasmtime::Result<u64> {
    let mut context = HostCall::of(&mut caller);
    host_call(|| {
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
        let encoded_length = value.encoded_size();
        let word = WordSize::try_from(encoded_length).expect("an encoded value fits a word size");
        let address = context.allocate(word)?;
        let mut output = context.write(address, encoded_length)?;
        value.encode_to(&mut output);
        Ok(sp_runtime_interface::pack_ptr_and_len(u32::from(address), word))
    })
}

fn storage_set(mut caller: Caller<'_, Guest>, key: u64, value: u64) -> wasmtime::Result<()> {
    let context = HostCall::of(&mut caller);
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
    })
}

/// `call` within the span sp-runtime-interface's generated host function enters, which exists only
/// where some target enables the trace level: below it the SDK's disabled span reaches no
/// subscriber, and `tracing` hands it to `log` only while no subscriber has been set, which the node
/// always sets.
fn within<R>(span: impl Fn() -> tracing::Span, call: impl FnOnce() -> R) -> R {
    spanned(&span);
    if tracing::Level::TRACE <= tracing::level_filters::STATIC_MAX_LEVEL
        && tracing::Level::TRACE <= tracing::level_filters::LevelFilter::current()
    {
        traced(span, call)
    } else {
        call()
    }
}

/// Out of line, so a host call's frame holds no span where the trace level is off.
// reason: the trace level is off in a node's runs, so this branch is never taken and the host
// call's frame stays free of the span's storage.
#[cold]
#[inline(never)]
fn traced<R>(span: impl FnOnce() -> tracing::Span, call: impl FnOnce() -> R) -> R {
    span().in_scope(call)
}

/// `call` within the span sp-runtime-interface's generated host function enters, catching panics
/// on the cold traced path so allocator calls without an outer `catch_unwind` still turn tracing
/// subscriber panics into the SDK's host-panic trap.
fn within_host_call<R>(
    span: impl Fn() -> tracing::Span,
    call: impl FnOnce() -> wasmtime::Result<R>,
) -> wasmtime::Result<R> {
    spanned(&span);
    if tracing::Level::TRACE <= tracing::level_filters::STATIC_MAX_LEVEL
        && tracing::Level::TRACE <= tracing::level_filters::LevelFilter::current()
    {
        traced_host_call(span, call)
    } else {
        call()
    }
}

/// Out of line, so an allocator host call's hot path holds neither span storage nor `catch_unwind`.
// reason: the trace level is off in a node's runs, so this branch is never taken and the
// allocator host call's frame stays free of both the span's storage and `catch_unwind`.
#[cold]
#[inline(never)]
fn traced_host_call<R>(
    span: impl FnOnce() -> tracing::Span,
    call: impl FnOnce() -> wasmtime::Result<R>,
) -> wasmtime::Result<R> {
    catch_wasmtime_call(|| span().in_scope(call))
}

/// The generated host function's wrapper (`host_function_interface.rs:403-432` of
/// sp-runtime-interface's macros): an error's text is the trap's, and so is a panic's message after
/// the SDK's prefix.
fn host_call<R>(call: impl FnOnce() -> Result<R, HostError>) -> wasmtime::Result<R> {
    count(&Site::HostCall, 1);
    catch_host_call(call)
}

fn catch_host_call<R>(call: impl FnOnce() -> Result<R, HostError>) -> wasmtime::Result<R> {
    catch_host_panic(call)?.map_err(wasmtime::Error::msg)
}

fn catch_wasmtime_call<R>(call: impl FnOnce() -> wasmtime::Result<R>) -> wasmtime::Result<R> {
    catch_host_panic(call)?
}

#[expect(
    clippy::disallowed_methods,
    reason = "a host panic becomes the runtime's trap, as the SDK's generated host function does"
)]
fn catch_host_panic<R>(call: impl FnOnce() -> R) -> wasmtime::Result<R> {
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

impl<'caller> HostCall<'caller> {
    #[inline]
    fn of(caller: &'caller mut Caller<'_, Guest>) -> Self {
        let memory = caller.data().heap.as_ref().map(|heap| heap.memory);
        match memory {
            Some(memory) => {
                let (bytes, state) = memory.data_and_store_mut(caller);
                HostCall {
                    heap: state.heap.as_mut().map(|heap| (bytes, heap)),
                    panic_message: &mut state.panic_message,
                }
            }
            None => HostCall { heap: None, panic_message: &mut caller.data_mut().panic_message },
        }
    }
}

impl HostCall<'_> {
    fn heap(&mut self) -> Result<(&mut [u8], &mut Heap), HostError> {
        let (bytes, heap) = self.heap.as_mut().ok_or(HostError::MissingHeap)?;
        Ok((bytes, heap))
    }

    #[inline]
    fn read(&self, address: Pointer<u8>, length: usize) -> Result<&[u8], HostError> {
        let bytes: &[u8] = self.heap.as_ref().ok_or(HostError::MissingHeap)?.0;
        let slice = checked_range(usize::from(address), length, bytes.len())
            .and_then(|range| bytes.get(range))
            .ok_or(HostError::InvalidReadRange)?;
        Ok(slice)
    }

    fn read_array<const N: usize>(&self, address: Pointer<u8>) -> Result<&[u8; N], HostError> {
        let bytes = self.read(address, N)?;
        // reason: read returns exactly the requested N bytes after checking the memory bounds.
        Ok(<&[u8; N]>::try_from(bytes).expect("a fixed-size read has N bytes"))
    }

    #[inline]
    fn write(&mut self, address: Pointer<u8>, length: usize) -> Result<&mut [u8], HostError> {
        let (bytes, _) = self.heap()?;
        let slice = checked_range(usize::from(address), length, bytes.len())
            .and_then(move |range| bytes.get_mut(range))
            .ok_or(HostError::InvalidWriteRange)?;
        Ok(slice)
    }

    /// Writes `data` at `address`.
    fn write_bytes(&mut self, address: Pointer<u8>, data: &[u8]) -> Result<(), HostError> {
        let slot = self.write(address, data.len())?;
        #[expect(clippy::disallowed_methods, reason = "write returns exactly data.len() bytes")]
        slot.copy_from_slice(data);
        Ok(())
    }

    #[inline]
    fn allocate(&mut self, size: WordSize) -> Result<Pointer<u8>, HostError> {
        let (bytes, heap) = self.heap()?;
        heap.allocating = true;
        let pointer = heap.allocator.allocate(&mut Linear { bytes, pages: heap.pages }, size);
        heap.allocating = false;
        pointer.map_err(HostError::Allocate)
    }

    #[inline]
    fn deallocate(&mut self, pointer: Pointer<u8>) -> Result<(), HostError> {
        let (bytes, heap) = self.heap()?;
        heap.allocating = true;
        let freed = heap.allocator.deallocate(&mut Linear { bytes, pages: heap.pages }, pointer);
        heap.allocating = false;
        freed.map_err(HostError::Deallocate)
    }
}

impl FunctionContext for HostCall<'_> {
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
        self.write_bytes(address, data).map_err(|error| format!("{error}"))
    }

    // plainstyle-allow(erased-error): `FunctionContext` declares `String` errors.
    fn allocate_memory(&mut self, size: WordSize) -> Result<Pointer<u8>, String> {
        self.allocate(size).map_err(|error| format!("{error}"))
    }

    // plainstyle-allow(erased-error): `FunctionContext` declares `String` errors.
    fn deallocate_memory(&mut self, ptr: Pointer<u8>) -> Result<(), String> {
        self.deallocate(ptr).map_err(|error| format!("{error}"))
    }

    fn register_panic_error_message(&mut self, message: &str) {
        *self.panic_message = Some(String::from(message));
    }
}

impl sc_allocator::Memory for Linear<'_> {
    fn with_access_mut<R>(&mut self, run: impl FnOnce(&mut [u8]) -> R) -> R {
        run(self.bytes)
    }

    fn with_access<R>(&self, run: impl FnOnce(&[u8]) -> R) -> R {
        run(self.bytes)
    }

    // plainstyle-allow(erased-error): the allocator's `Memory` trait declares `Result<(), ()>`.
    fn grow(&mut self, _: u32) -> Result<(), ()> {
        Err(())
    }

    fn pages(&self) -> u32 {
        self.pages
    }

    fn max_pages(&self) -> Option<u32> {
        Some(self.pages)
    }
}

impl<H: HostFunctions> CodeExecutor for Executor<H> {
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

impl<H: HostFunctions> RuntimeVersionOf for Executor<H> {
    /// `WasmExecutor::runtime_version` (`executor.rs:538-565`).
    fn runtime_version(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
    ) -> Result<RuntimeVersion, Error> {
        self.version(ext, runtime_code).map_err(Failure::sdk)
    }
}

impl<H: HostFunctions> ReadRuntimeVersion for Executor<H> {
    /// `WasmExecutor::read_runtime_version` (`executor.rs:453-489`): the embedded version, else
    /// `Core_version` of a module prepared for this one call in an engine of its own, whose instance
    /// takes no shared slot: `sp_io::misc::runtime_version` reaches here from a live call.
    fn read_runtime_version(
        &self,
        wasm_code: &[u8],
        ext: &mut dyn Externalities,
        // plainstyle-allow(erased-error): `ReadRuntimeVersion` declares `String` errors.
    ) -> Result<Vec<u8>, String> {
        let blob = RuntimeBlob::uncompress_if_needed(wasm_code)
            .map_err(|error| format!("Failed to create runtime blob: {error:?}"))?;
        if let Some(version) = sc_executor::read_embedded_version(&blob)
            .map_err(|error| format!("Failed to read the static section: {error:?}"))?
        {
            return Ok(version.encode());
        }
        self.uncached(blob, ext, MissingImports::Stub, "Core_version", &[])
            .map_err(|failure| format!("{}", sdk(failure, "Core_version")))
    }
}

/// sc-executor-wasmtime's `common_config` (`runtime.rs:232-330`) for the node's semantics, before
/// its copy-on-write and allocation choices, with the SDK's cache under `cache_path`.
#[expect(
    clippy::disallowed_methods,
    reason = "the SDK reads this variable in the same builder, and every caller of `Executor::new` expects that"
)]
fn config(cache_path: Option<&Path>) -> Result<wasmtime::Config, WasmError> {
    let mut config = wasmtime::Config::new();
    let _ = config.cranelift_opt_level(OptLevel::SpeedAndSize);
    let _ = config.cranelift_nan_canonicalization(false);
    let _ = config.profiler(match std::env::var_os("WASMTIME_PROFILING_STRATEGY") {
        None => ProfilingStrategy::None,
        Some(value) if value == "jitdump" => ProfilingStrategy::JitDump,
        Some(value) => {
            return Err(WasmError::Other(format!(
                "WASMTIME_PROFILING_STRATEGY is {value:?}; the executor knows only `jitdump`"
            )));
        }
    });
    let _ = config.max_wasm_stack(NATIVE_STACK);
    let _ = config.parallel_compilation(true);
    let _ = config.wasm_features(WasmFeatures::all(), false);
    let _ = config.wasm_features(WASM_FEATURES, true);
    // RuntimeBlob admits chain input before the executor lowers known integer products.
    let _ = config.wasm_wide_arithmetic(true);
    let _ = config.memory_guaranteed_dense_image_size(u64::MAX);
    if let Some(path) = cache_path {
        cache(path, &mut config)?;
    }
    Ok(config)
}

/// Create the executor cache directory after the store accepts a fresh start.
pub fn create_cache_directory(path: &Path) -> Result<std::path::PathBuf, WasmError> {
    let root = path.join("wasmtime");
    std::fs::create_dir_all(&root)
        .map_err(|error| refused(&format!("cannot create the dirs to cache: {error}")))?;
    Ok(root)
}

/// The on-disk cache of compiled modules under `path/wasmtime`.
fn cache(path: &Path, config: &mut wasmtime::Config) -> Result<(), WasmError> {
    let root = create_cache_directory(path)?;
    let root = root
        .canonicalize()
        .map_err(|error| refused(&format!("failed to canonicalize the path: {error}")))?;
    let mut cache_config = CacheConfig::new();
    let _ = cache_config.with_directory(root);
    let cache = Cache::new(cache_config)
        .map_err(|error| refused(&format!("failed to initialize the cache: {error:#}")))?;
    let _ = config.cache(Some(cache));
    Ok(())
}

fn refused(reason: &str) -> WasmError {
    WasmError::Other(format!("cannot set up the wasmtime cache: {reason}"))
}

fn pooling(count: u32) -> InstanceAllocationStrategy {
    let mut pooling = PoolingAllocationConfig::default();
    let _ = pooling
        .max_unused_warm_slots(WARM_SLOTS)
        .max_core_instance_size(INSTANCE_BYTES)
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
    count(&Site::Created(&PROBE), 1);
    let module = Module::new(&engine, PROBE).map_err(|error| format_module_error(&error))?;
    {
        let mut store = Store::new(&engine, ());
        let memory = instantiate(&module, &mut store)?;
        let (low, high) = memory
            .data_mut(&mut store)
            .split_at_mut_checked(PAGE_SIZE)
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
        memory.data(&store).split_at_checked(PAGE_SIZE).expect("the probe memory has two pages");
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

/// A point of the executor that its tests observe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Site<'at> {
    /// A call of the method through `CodeExecutor::call`, including one that fails before it
    /// enters Wasm.
    Called(&'at str),
    /// A module created from the binary: with a cache configured, each creation is one lookup in
    /// it.
    Created(&'at [u8]),
    /// A specialized host function entered.
    HostCall,
}

/// Adds `amount` to the count of `site` on this thread, for the tests that count the executor's
/// work.
fn count(site: &Site<'_>, amount: usize) {
    cfg_select! {
        test => tests::count(site, amount),
        _ => {
            let _ = (site, amount);
        }
    }
}

/// Records the span a host function opens as sp-io's generated host function does, for the tests
/// that compare the spans with the SDK's.
fn spanned(span: &impl Fn() -> tracing::Span) {
    cfg_select! {
        test => tests::spanned(span),
        _ => {
            let _ = span;
        }
    }
}

#[cfg(test)]
mod tests;
